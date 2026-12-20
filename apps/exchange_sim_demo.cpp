#include <cstdint>
#include <cstdio>
#include <memory>

#include "llts/common/clock.hpp"
#include "llts/common/sha256.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/persistence/event_journal.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "llts/strategy/market_maker_mvp.hpp"

int main() {
    llts::common::SimulatedClock clock(1'000'000);
    llts::sim::ExchangeSimulator exchange(1);
    llts::sim::SyntheticFlowGenerator flow({
        .instrument_id = 1,
        .initial_mid_ticks = 100'000,
        .tick_size = 1,
        .seed = 20260101ULL,
    });

    llts::core::InMemoryWireTransport<1024> transport;
    transport.reset();
    transport.enable_tx_sha256(true);

    llts::persistence::BinaryEventJournalWriter journal;
    journal.open_memory(2 * 1024 * 1024, clock.now_ns());
    uint64_t jseq = 1;

    exchange.set_sinks(
        [&](const uint8_t* data, std::size_t len) {
            (void)transport.push_md_datagram(data, len);
        },
        [&](const uint8_t* data, std::size_t len) {
            (void)transport.push_exec_bytes(data, len);
        });

    llts::strategy::InventorySkewedMarketMaker strat({
        .half_spread_ticks = 2,
        .quote_qty = 10,
        .skew_ticks_per_unit = 1,
        .skew_unit_qty = 20,
        .max_skew_ticks = 6,
        .requote_threshold_ticks = 1,
        .soft_position_limit = 100,
    });

    llts::core::PipelineConfig pcfg{};
    pcfg.instrument_id = 1;
    pcfg.risk.max_long_pos = 200;
    pcfg.risk.max_short_pos = -200;
    pcfg.risk.trading_armed = true;

    auto pipeline = std::make_unique<
        llts::core::TradingPipeline<llts::common::SimulatedClock,
                                    llts::strategy::InventorySkewedMarketMaker,
                                    llts::core::InMemoryWireTransport<1024>>>(
        clock, strat, transport, pcfg);

    uint64_t now_ns = clock.now_ns();
    flow.seed_initial_book(exchange, now_ns);
    clock.set_ns(now_ns);

    auto record_ingress = [&](bool is_exec, uint64_t ts_ns, const uint8_t* data,
                              std::size_t len) noexcept {
        (void)journal.append(jseq++, ts_ns,
                             is_exec ? llts::persistence::JournalRecordKind::EXEC_WIRE_FRAME
                                     : llts::persistence::JournalRecordKind::MD_WIRE_DATAGRAM,
                             data, static_cast<uint16_t>(len));
    };

    uint8_t order_buf[256];
    for (int step = 0; step < 5000; ++step) {
        clock.advance_ns(500);
        flow.step(exchange, clock.now_ns());

        // Drain all MD & Exec frames in sequenced core-ingress order, then route this step's client
        // orders to the venue (one step of venue latency, as in the Phase 1 closed loop). Routing
        // inside the drain loop would be a zero-latency loop: every accepted REPLACE echoes back
        // as ITCH in the same instant, moves the microprice the strategy quotes off, and triggers
        // the next REPLACE without the clock advancing (it only terminated before because the OMS
        // let chained REPLACEs through and the venue rejected them).
        while (pipeline->poll_once(record_ingress) > 0) {
        }
        while (const std::size_t n = transport.pop_client_order_wire(order_buf, sizeof(order_buf))) {
            (void)exchange.on_client_wire_bytes(order_buf, n, clock.now_ns());
        }
    }

    (void)journal.flush_and_finalize();
    const auto tob = pipeline->book().top_of_book();
    const int64_t mark_px = tob.mid_price_ticks();

    // Compute live SHA-256 matching DeterministicReplayRunner
    auto& live_sha = transport.tx_sha256();
    live_sha.update_u64(pipeline->orders_sent());
    live_sha.update_u64(pipeline->book().top5_hash());
    live_sha.update_i64(pipeline->oms().net_position());
    live_sha.update_i64(pipeline->oms().cash_ticks());
    live_sha.update_i64(pipeline->oms().mark_to_market_pnl_ticks(mark_px));
    const auto live_digest = live_sha.finalize();

    const auto replay = llts::persistence::DeterministicReplayRunner::replay_buffer(
        journal.memory_buffer().data(), journal.memory_buffer().size(), pcfg,
        llts::strategy::InventorySkewedMarketMaker({
            .half_spread_ticks = 2,
            .quote_qty = 10,
            .skew_ticks_per_unit = 1,
            .skew_unit_qty = 20,
            .max_skew_ticks = 6,
            .requote_threshold_ticks = 1,
            .soft_position_limit = 100,
        }));

    char live_hex[65];
    char replay_hex[65];
    llts::common::Sha256::to_hex(live_digest, live_hex);
    llts::common::Sha256::to_hex(replay.sha256_digest, replay_hex);

    std::printf("LLTS Phase 1 Exchange Simulator Demo\n");
    std::printf("  MD Packets   : %llu (ITCH msgs=%llu)\n",
                static_cast<unsigned long long>(pipeline->md_packets_processed()),
                static_cast<unsigned long long>(pipeline->itch_msgs_processed()));
    std::printf("  Client Orders: %llu | Exec Reports: %llu | Exchange Trades: %llu\n",
                static_cast<unsigned long long>(pipeline->orders_sent()),
                static_cast<unsigned long long>(pipeline->exec_reports_processed()),
                static_cast<unsigned long long>(exchange.total_trades()));
    std::printf("  Final Pos    : %lld | MTM PnL (ticks): %lld\n",
                static_cast<long long>(pipeline->oms().net_position()),
                static_cast<long long>(pipeline->oms().mark_to_market_pnl_ticks(mark_px)));
    std::printf("  Live SHA-256 : %s\n", live_hex);
    std::printf("  Rply SHA-256 : %s (%s)\n", replay_hex,
                (live_digest == replay.sha256_digest) ? "BIT-IDENTICAL" : "MISMATCH");

    return (live_digest == replay.sha256_digest) ? 0 : 1;
}
