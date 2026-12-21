#pragma once

// Recorded closed-loop workload shared by Phase 4 tests and benchmarks.
//
// record_closed_loop() runs the Phase 1 single-core loop (SyntheticFlowGenerator ->
// ExchangeSimulator -> InMemoryWireTransport -> TradingPipeline -> exchange) on a SimulatedClock
// and records every ingress frame exactly as the trading core saw it (MD datagram or exec bytes,
// with its timestamp). replay_digest() feeds that frame sequence into a fresh pipeline of any
// type (any tuning variant, any transport) and returns a SHA-256 over every transmitted order
// byte plus the final book / OMS state. Two pipeline variants are bit-identical iff their
// digests match.
//
// Recording allocates (std::vector); it is setup code, never on a measured path.

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/common/sha256.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "llts/strategy/market_maker_mvp.hpp"

namespace llts::loadgen {

struct RecordedFrame {
    uint64_t ts_ns{0};
    uint32_t offset{0};
    uint16_t len{0};
    bool is_exec{false};
};

struct RecordedWorkload {
    std::vector<uint8_t> bytes;
    std::vector<RecordedFrame> frames;
    uint64_t md_frames{0};
    uint64_t exec_frames{0};
    uint64_t live_orders_sent{0};

    [[nodiscard]] const uint8_t* data(const RecordedFrame& f) const noexcept { return bytes.data() + f.offset; }
};

[[nodiscard]] inline strategy::MarketMakerConfig golden_mm_config() noexcept {
    return strategy::MarketMakerConfig{
        .half_spread_ticks = 2,
        .quote_qty = 10,
        .skew_ticks_per_unit = 1,
        .skew_unit_qty = 20,
        .max_skew_ticks = 6,
        .requote_threshold_ticks = 1,
        .soft_position_limit = 80,
    };
}

[[nodiscard]] inline core::PipelineConfig golden_pipeline_config() noexcept {
    core::PipelineConfig pcfg{};
    pcfg.instrument_id = 1;
    pcfg.risk.max_long_pos = 150;
    pcfg.risk.max_short_pos = -150;
    pcfg.risk.trading_armed = true;  // recorded replay workload explicitly arms trading
    return pcfg;
}

// Live closed loop; records the exact ingress sequence. `steps` flow events, `step_ns` apart.
[[nodiscard]] inline RecordedWorkload record_closed_loop(std::size_t steps, uint64_t seed, uint64_t step_ns = 250) {
    RecordedWorkload w{};
    w.bytes.reserve(steps * 96U);
    w.frames.reserve(steps * 2U);

    common::SimulatedClock clock(1'000'000);
    sim::ExchangeSimulator exchange(1);
    sim::SyntheticFlowGenerator flow({1, 100'000, 1, seed});
    auto transport = std::make_unique<core::InMemoryWireTransport<1024>>();
    transport->reset();
    exchange.set_sinks([&](const uint8_t* d, std::size_t n) { (void)transport->push_md_datagram(d, n); },
                       [&](const uint8_t* d, std::size_t n) { (void)transport->push_exec_bytes(d, n); });
    strategy::InventorySkewedMarketMaker strat(golden_mm_config());
    using Pipe = core::TradingPipeline<common::SimulatedClock, strategy::InventorySkewedMarketMaker,
                                       core::InMemoryWireTransport<1024>>;
    auto pipe = std::make_unique<Pipe>(clock, strat, *transport, golden_pipeline_config());

    uint64_t t = clock.now_ns();
    flow.seed_initial_book(exchange, t);
    clock.set_ns(t);

    auto record = [&](bool is_exec, uint64_t ts, const uint8_t* d, std::size_t n) noexcept {
        RecordedFrame f{ts, static_cast<uint32_t>(w.bytes.size()), static_cast<uint16_t>(n), is_exec};
        w.bytes.insert(w.bytes.end(), d, d + n);
        w.frames.push_back(f);
        if (is_exec) {
            ++w.exec_frames;
        } else {
            ++w.md_frames;
        }
    };
    uint8_t order_buf[256];
    for (std::size_t i = 0; i < steps; ++i) {
        clock.advance_ns(step_ns);
        flow.step(exchange, clock.now_ns());
        while (pipe->poll_once(record) > 0) {
        }
        while (const std::size_t n = transport->pop_client_order_wire(order_buf, sizeof(order_buf))) {
            (void)exchange.on_client_wire_bytes(order_buf, n, clock.now_ns());
        }
    }
    while (pipe->poll_once(record) > 0) {
    }
    w.live_orders_sent = pipe->orders_sent();
    return w;
}

// Representative warm-up datagram for TradingPipeline::dry_run(): one MoldUDP64 packet holding
// Add + Executed + Cancel + Delete for order `ref`, so every hot decode branch and the book's
// order-lookup path are exercised. Returns the datagram length (0 if `cap` is too small).
[[nodiscard]] inline std::size_t build_warmup_datagram(uint8_t* buf, std::size_t cap, uint32_t instrument,
                                                       uint64_t ref, int64_t price_ticks) noexcept {
    static constexpr char kSession[10] = {'W', 'A', 'R', 'M', 'U', 'P', '0', '0', '0', '1'};
    md::MoldUdp64PacketBuilder b(buf, cap, kSession, 1);
    uint8_t m[64];
    std::size_t n = md::ItchEncoder::encode_add_order(
        md::ItchAddOrder{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = 0, .order_ref = ref,
                         .side = protocol::Side::BUY, .shares = 1, .instrument_id = instrument,
                         .price_ticks = price_ticks},
        m, sizeof(m));
    bool ok = b.append_message(m, static_cast<uint16_t>(n));
    n = md::ItchEncoder::encode_order_executed(
        md::ItchOrderExecuted{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = 0, .order_ref = ref,
                              .executed_shares = 1, .match_number = 1},
        m, sizeof(m));
    ok = ok && b.append_message(m, static_cast<uint16_t>(n));
    n = md::ItchEncoder::encode_order_cancel(
        md::ItchOrderCancel{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = 0, .order_ref = ref,
                            .canceled_shares = 1},
        m, sizeof(m));
    ok = ok && b.append_message(m, static_cast<uint16_t>(n));
    n = md::ItchEncoder::encode_order_delete(
        md::ItchOrderDelete{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = 0, .order_ref = ref}, m,
        sizeof(m));
    ok = ok && b.append_message(m, static_cast<uint16_t>(n));
    return ok ? b.finalize() : 0;
}

struct ReplayDigest {
    common::Sha256::Digest sha{};
    uint64_t orders_sent{0};
    uint64_t book_hash{0};
    int64_t position{0};
    int64_t cash_ticks{0};
};

// Fold the final pipeline state into the transport's TX SHA-256.
template <typename Pipe>
[[nodiscard]] ReplayDigest finalize_digest(Pipe& pipe, common::Sha256& sha) noexcept {
    ReplayDigest d{};
    d.orders_sent = pipe.orders_sent();
    d.book_hash = pipe.book().top5_hash();
    d.position = pipe.oms().net_position();
    d.cash_ticks = pipe.oms().cash_ticks();
    sha.update_u64(d.orders_sent);
    sha.update_u64(d.book_hash);
    sha.update_i64(d.position);
    sha.update_i64(d.cash_ticks);
    d.sha = sha.finalize();
    return d;
}

// Feed one recorded frame into a pipeline whose clock is a SimulatedClock.
template <typename Pipe>
inline void feed_frame(Pipe& pipe, common::SimulatedClock& clock, const RecordedWorkload& w,
                       const RecordedFrame& f) noexcept {
    clock.set_ns(f.ts_ns);
    if (f.is_exec) {
        (void)pipe.on_exec_wire_bytes(w.data(f), f.len);
    } else {
        (void)pipe.on_md_datagram(w.data(f), f.len);
    }
}

// Replay through the default pipeline type parameterised by `Pipe` (must use SimulatedClock,
// InventorySkewedMarketMaker and InMemoryWireTransport<1024>).
template <typename Pipe>
[[nodiscard]] ReplayDigest replay_digest(const RecordedWorkload& w) {
    common::SimulatedClock clock(1'000'000);
    auto transport = std::make_unique<core::InMemoryWireTransport<1024>>();
    transport->reset();
    transport->enable_tx_sha256(true);
    transport->set_discard_outbound(true);
    strategy::InventorySkewedMarketMaker strat(golden_mm_config());
    auto pipe = std::make_unique<Pipe>(clock, strat, *transport, golden_pipeline_config());
    for (const auto& f : w.frames) {
        feed_frame(*pipe, clock, w, f);
    }
    return finalize_digest(*pipe, transport->tx_sha256());
}

}  // namespace llts::loadgen
