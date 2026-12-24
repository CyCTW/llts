#pragma once

// "Paper trading over real sockets" with a deterministic answer.
//
// run_socket_lockstep() runs the SAME exogenous tape and the SAME strategy as
// run_closed_loop_reference(), but every byte between the exchange and the TradingPipeline goes
// through the kernel: MoldUDP64/ITCH as UDP datagrams, SoupBinTCP/OUCH as a TCP stream (both on
// 127.0.0.1, PosixLoopbackTransport / PosixLoopbackExchangeSocket). The loop is lock-stepped in
// one thread - send one message, poll the pipeline until it has consumed exactly that message,
// then forward the orders it produced - so the result must equal the closed loop and the
// zero-latency ExchangeVenue backtest bit-for-bit. Any difference points at the transport /
// framing layer (fragmented TCP reads, datagram boundaries, socket buffering), not the strategy.
//
// Setup / test code: allocates (std::deque / std::vector), spins on non-blocking sockets.

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <limits>
#include <memory>
#include <vector>

#include "llts/backtest/market_recording.hpp"
#include "llts/core/trading_pipeline.hpp"

namespace llts::backtest {

template <typename StrategyT>
struct SocketLockstepResult {
    bool ok{false};               // false = socket setup failed or a message was not delivered in time
    RunDigest digest{};
    std::vector<FillRecord> fills;
    uint64_t udp_datagrams{0};
    uint64_t tcp_exec_bytes{0};
    uint64_t tcp_order_bytes{0};
    uint64_t tcp_exec_reads{0};   // recv() calls that returned exec bytes (> frames = fragmentation)
};

template <typename StrategyT>
[[nodiscard]] SocketLockstepResult<StrategyT> run_socket_lockstep(const MarketRecording& rec,
                                                                   const core::PipelineConfig& pcfg,
                                                                   const StrategyT& proto,
                                                                   uint64_t per_message_timeout_ms = 2'000) {
    using Pipe = core::TradingPipeline<common::SimulatedClock, StrategyT, core::PosixLoopbackTransport>;
    SocketLockstepResult<StrategyT> res{};
    auto client = std::make_unique<core::PosixLoopbackTransport>();
    auto server = std::make_unique<core::PosixLoopbackExchangeSocket>();
    uint16_t udp_port = 0;
    uint16_t tcp_port = 0;
    if (!client->bind_udp_receiver(udp_port) || !server->init_server(udp_port, tcp_port) ||
        !client->connect_tcp(tcp_port) || !server->accept_client()) {
        return res;
    }

    struct Msg {
        bool is_exec;
        std::vector<uint8_t> bytes;
    };
    std::deque<Msg> fifo;
    sim::ExchangeSimulator ex(rec.instrument_id);
    ExecFillTap tap;
    uint64_t now = rec.first_ts();
    ex.set_sinks([&](const uint8_t* d, std::size_t n) { fifo.push_back(Msg{false, {d, d + n}}); },
                 [&](const uint8_t* d, std::size_t n) {
                     tap.on_exec_frame(now, d, n, pcfg.strategy_id, res.fills);
                     fifo.push_back(Msg{true, {d, d + n}});
                 });

    common::SimulatedClock clock(now);
    StrategyT strat = proto;
    auto pipe = std::make_unique<Pipe>(clock, strat, *client, pcfg);
    common::Sha256 tx_sha;
    std::vector<uint8_t> order_stream;
    std::size_t order_consumed = 0;
    uint64_t exec_expected = 0;
    uint64_t udp_expected = 0;
    uint64_t order_received = 0;
    uint8_t buf[4096];

    auto spin_until = [&](auto&& done) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(per_message_timeout_ms);
        while (!done()) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
        }
        return true;
    };
    auto forward_orders = [&]() {
        const uint64_t want = client->tx_tcp_bytes();
        const bool got = spin_until([&] {
            const std::size_t n = server->poll_order_tcp(buf, sizeof(buf));
            if (n > 0) {
                order_stream.insert(order_stream.end(), buf, buf + n);
                order_received += n;
            }
            return order_received >= want;
        });
        if (!got) {
            return false;
        }
        // SoupBinTCP framing: 2-byte big-endian length (excluding itself), then payload.
        while (order_stream.size() - order_consumed >= 2) {
            const std::size_t flen = 2U + common::load_be16(order_stream.data() + order_consumed);
            if (order_stream.size() - order_consumed < flen) {
                break;
            }
            const uint8_t* f = order_stream.data() + order_consumed;
            tx_sha.update(f, flen);
            tap.begin_client_op(f, flen);
            (void)ex.on_client_wire_bytes(f, flen, now);
            tap.end_client_op();
            order_consumed += flen;
        }
        return true;
    };

    std::size_t i = 0;
    bool ok = true;
    while (ok) {
        const uint64_t next_ts = i < rec.tape.size() ? rec.tape[i].ts_ns : std::numeric_limits<uint64_t>::max();
        const uint64_t wake = wakeup_at(*pipe, clock);  // held-back actions
        now = std::min(next_ts, wake);
        if (now == std::numeric_limits<uint64_t>::max()) {
            break;
        }
        clock.set_ns(now);
        if (wake < next_ts) {
            (void)pipe->on_wakeup();
            ok = forward_orders();
        }
        while (i < rec.tape.size() && rec.tape[i].ts_ns == now) {
            apply_flow_op(ex, rec.tape[i], rec.instrument_id);
            ++i;
        }
        while (ok && !fifo.empty()) {
            Msg m = std::move(fifo.front());
            fifo.pop_front();
            if (m.is_exec) {
                ok = server->send_exec_tcp(m.bytes.data(), m.bytes.size());
                exec_expected += m.bytes.size();
                ok = ok && spin_until([&] {
                    const uint64_t before = client->rx_tcp_bytes();
                    (void)pipe->poll_once();
                    if (client->rx_tcp_bytes() != before) {
                        ++res.tcp_exec_reads;
                    }
                    return client->rx_tcp_bytes() >= exec_expected;
                });
            } else {
                ok = server->send_md_udp(m.bytes.data(), m.bytes.size());
                ++udp_expected;
                ok = ok && spin_until([&] {
                    (void)pipe->poll_once();
                    return client->rx_udp_packets() >= udp_expected;
                });
            }
            ok = ok && forward_orders();
        }
    }
    res.ok = ok && order_consumed == order_stream.size();
    res.udp_datagrams = client->rx_udp_packets();
    res.tcp_exec_bytes = client->rx_tcp_bytes();
    res.tcp_order_bytes = order_received;
    res.digest = finalize_run_digest(*pipe, tx_sha, res.fills);
    return res;
}

}  // namespace llts::backtest
