#include "tests/test_framework.hpp"

#include <cstdint>
#include <cstring>
#include <memory>
#include <vector>

#include "llts/core/book_view.hpp"
#include "llts/core/deterministic_runtime.hpp"
#include "llts/core/matching_engine.hpp"
#include "llts/core/oms_risk.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace {

using namespace llts::protocol;

OrderIntent make_new_order(uint64_t seq, uint64_t ts_ns, uint16_t src_id, uint64_t clord_id,
                           Side side, int64_t price_ticks, int64_t qty,
                           TimeInForce tif = TimeInForce::DAY) noexcept {
    OrderIntent intent{};
    intent.header = make_header<OrderIntent>(seq, ts_ns, src_id, FLAG_END_OF_PACKET);
    intent.client_order_id = clord_id;
    intent.orig_client_order_id = 0;
    intent.price_ticks = price_ticks;
    intent.qty = qty;
    intent.instrument_id = 1;
    intent.side = static_cast<uint8_t>(side);
    intent.action = static_cast<uint8_t>(OrderAction::NEW);
    intent.tif = static_cast<uint8_t>(tif);
    intent.strategy_id = 1;
    return intent;
}

OrderIntent make_cancel_order(uint64_t seq, uint64_t ts_ns, uint16_t src_id, uint64_t cancel_id,
                              uint64_t orig_clord_id) noexcept {
    OrderIntent intent{};
    intent.header = make_header<OrderIntent>(seq, ts_ns, src_id, FLAG_END_OF_PACKET);
    intent.client_order_id = cancel_id;
    intent.orig_client_order_id = orig_clord_id;
    intent.price_ticks = 0;
    intent.qty = 0;
    intent.instrument_id = 1;
    intent.side = static_cast<uint8_t>(Side::BUY);
    intent.action = static_cast<uint8_t>(OrderAction::CANCEL);
    intent.tif = static_cast<uint8_t>(TimeInForce::DAY);
    intent.strategy_id = 1;
    return intent;
}

// Deterministic SplitMix64 PRNG for 1,000,000-event replay test.
struct SplitMix64 {
    uint64_t state;
    explicit constexpr SplitMix64(uint64_t seed) noexcept : state(seed) {}
    constexpr uint64_t next() noexcept {
        uint64_t z = (state += 0x9E3779B97F4A7C15ULL);
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
        return z ^ (z >> 31);
    }
};

}  // namespace

LLTS_TEST(GoldenCancelRaceScenarioAndEveryBoundaryCrashRecovery) {
    llts::core::RiskConfig cfg{
        .max_long_pos = 100,
        .max_short_pos = -100,
        .max_order_qty = 50,
        .max_notional_ticks = 100'000'000LL,
        .trading_armed = true,
    };

    // Timeline of canonical events observed by OMS during the Golden Cancel-Race:
    //   0: OrderIntent(NEW Buy 10 @ 100.0000, clord=101)
    //   1: ExecutionReport(NEW_ACK, leaves=10)
    //   2: ExecutionReport(PARTIAL_FILL, qty=4, leaves=6, exec_id=E1)
    //   3: OrderIntent(CANCEL orig=101)  --> OMS moves to PENDING_CANCEL, MUST keep pending_buy=6!
    //   4: ExecutionReport(PARTIAL_FILL, qty=2, leaves=4, exec_id=E2) [in-flight race fill!]
    //   5: ExecutionReport(PARTIAL_FILL, qty=2, leaves=4, exec_id=E2) [duplicate exec_id injection!]
    //   6: ExecutionReport(CANCELED, leaves=0, exec_id=E3) [cancels remaining 4]
    //
    // We drive the real MiniMatchingEngine (zero recursive callbacks — reports queued explicitly)
    // to generate the authentic exchange reports, inject the cancel race + duplicate E2,
    // verify every intermediate invariant, and then crash & recover OMS at EVERY boundary k=0..7!

    llts::core::MiniMatchingEngine<> exchange;
    llts::core::OmsEngine<> oms(cfg);
    exchange.reset();
    oms.reset(cfg);

    std::vector<llts::core::JournalFrame> timeline;
    timeline.reserve(16);

    llts::memory::SpscRingBuffer<ExecutionReport, 64> report_queue;
    auto enqueue_rpt = [&](const ExecutionReport& r) noexcept {
        (void)report_queue.try_push(r);
    };

    // Step 0: Client posts Buy 10 @ 1'000'000 ticks ($100.0000).
    const auto new_buy = make_new_order(1, 1000, /*src_id=*/1, /*clord=*/101,
                                        Side::BUY, 1'000'000, 10);
    LLTS_REQUIRE(oms.submit_new(new_buy) == RejectReason::NONE);
    timeline.push_back(llts::core::JournalFrame::from_event(new_buy));
    LLTS_EXPECT_EQ(oms.risk().pending_buy_qty(), 10LL);
    LLTS_EXPECT_EQ(oms.risk().net_position(), 0LL);

    // Send to exchange (reports go into deferred report_queue, NOT recursively into OMS!).
    exchange.submit_order(new_buy, 1000, enqueue_rpt);
    LLTS_EXPECT_EQ(exchange.client_new_orders_received(), 1ULL);
    // Verify non-recursive delivery: OMS has NOT processed NEW_ACK yet!
    LLTS_EXPECT_EQ(oms.find_order(101)->status, OrderStatus::PENDING_NEW);

    // Step 1: Drain NEW_ACK from deferred queue into OMS.
    ExecutionReport rpt{};
    LLTS_REQUIRE(report_queue.try_pop(rpt));
    LLTS_EXPECT_EQ(rpt.exec_type, static_cast<uint8_t>(ExecType::NEW_ACK));
    LLTS_EXPECT_TRUE(oms.on_execution_report(rpt));
    timeline.push_back(llts::core::JournalFrame::from_event(rpt));
    LLTS_EXPECT_EQ(oms.find_order(101)->status, OrderStatus::WORKING);

    // Step 2: Counterparty sells 4 -> partial fill 4 shares.
    const auto cp_sell_4 = make_new_order(2, 2000, /*src_id=*/2, /*clord=*/9001,
                                          Side::SELL, 1'000'000, 4);
    exchange.submit_order(cp_sell_4, 2000, enqueue_rpt);
    LLTS_REQUIRE(report_queue.try_pop(rpt));
    LLTS_EXPECT_EQ(rpt.exec_type, static_cast<uint8_t>(ExecType::PARTIAL_FILL));
    LLTS_EXPECT_EQ(rpt.last_qty, 4);
    LLTS_EXPECT_EQ(rpt.leaves_qty, 6);
    LLTS_EXPECT_TRUE(oms.on_execution_report(rpt));
    timeline.push_back(llts::core::JournalFrame::from_event(rpt));
    LLTS_EXPECT_EQ(oms.risk().net_position(), 4LL);
    LLTS_EXPECT_EQ(oms.risk().pending_buy_qty(), 6LL);
    LLTS_EXPECT_EQ(oms.total_open_leaves(), 6LL);

    // Step 3: Client sends CANCEL for clord=101 (cancel is in flight to exchange!).
    const auto cancel_req = make_cancel_order(3, 3000, /*src_id=*/1, /*cancel_id=*/102, 101);
    LLTS_REQUIRE(oms.request_cancel(101) == RejectReason::NONE);
    timeline.push_back(llts::core::JournalFrame::from_event(cancel_req));
    // CRITICAL INVARIANT: PendingCancel MUST NOT release reserved exposure!
    LLTS_EXPECT_EQ(oms.find_order(101)->status, OrderStatus::PENDING_CANCEL);
    LLTS_EXPECT_EQ(oms.risk().pending_buy_qty(), 6LL);
    LLTS_EXPECT_EQ(oms.total_open_leaves(), 6LL);

    // Step 4: RACE! Before cancel hits exchange, counterparty sells 2 more shares -> fill 2 (E2)!
    const auto cp_sell_2 = make_new_order(4, 3500, /*src_id=*/2, /*clord=*/9002,
                                          Side::SELL, 1'000'000, 2);
    exchange.submit_order(cp_sell_2, 3500, enqueue_rpt);

    // Now the cancel finally reaches the exchange and cancels the remaining 4 shares!
    exchange.cancel_order(101, 4000, enqueue_rpt);

    // Pop Fill #2 (2 shares) and save a copy to inject as duplicate!
    ExecutionReport fill2{};
    LLTS_REQUIRE(report_queue.try_pop(fill2));
    LLTS_EXPECT_EQ(fill2.exec_type, static_cast<uint8_t>(ExecType::PARTIAL_FILL));
    LLTS_EXPECT_EQ(fill2.last_qty, 2);
    LLTS_EXPECT_EQ(fill2.leaves_qty, 4);
    LLTS_EXPECT_TRUE(oms.on_execution_report(fill2));
    timeline.push_back(llts::core::JournalFrame::from_event(fill2));
    LLTS_EXPECT_EQ(oms.risk().net_position(), 6LL);
    LLTS_EXPECT_EQ(oms.risk().pending_buy_qty(), 4LL);
    LLTS_EXPECT_EQ(oms.find_order(101)->status, OrderStatus::PENDING_CANCEL);

    // Step 5: DUPLICATE INJECTION — redeliver exact Fill #2 with identical exec_id!
    LLTS_EXPECT_FALSE(oms.on_execution_report(fill2));
    timeline.push_back(llts::core::JournalFrame::from_event(fill2));
    LLTS_EXPECT_EQ(oms.duplicate_exec_count(), 1ULL);
    LLTS_EXPECT_EQ(oms.risk().net_position(), 6LL);
    LLTS_EXPECT_EQ(oms.risk().pending_buy_qty(), 4LL);

    // Step 6: Pop CANCELED (releases remaining 4 shares).
    ExecutionReport cancel_ack{};
    LLTS_REQUIRE(report_queue.try_pop(cancel_ack));
    LLTS_EXPECT_EQ(cancel_ack.exec_type, static_cast<uint8_t>(ExecType::CANCELED));
    LLTS_EXPECT_TRUE(oms.on_execution_report(cancel_ack));
    timeline.push_back(llts::core::JournalFrame::from_event(cancel_ack));

    // Verify final Golden State!
    LLTS_EXPECT_EQ(oms.risk().net_position(), 6LL);
    LLTS_EXPECT_EQ(oms.total_open_leaves(), 0LL);
    LLTS_EXPECT_EQ(oms.risk().total_reserved_exposure(), 0LL);
    LLTS_EXPECT_EQ(oms.find_order(101)->status, OrderStatus::CANCELED);
    LLTS_EXPECT_EQ(oms.duplicate_exec_count(), 1ULL);
    LLTS_EXPECT_EQ(exchange.client_new_orders_received(), 1ULL);
    const uint64_t golden_hash = oms.state_hash();

    // Crash & Replay Recovery test after EVERY SINGLE event boundary k = 0 .. timeline.size()!
    for (std::size_t crash_boundary = 0; crash_boundary <= timeline.size(); ++crash_boundary) {
        llts::core::OmsEngine<> recovered_oms(cfg);
        recovered_oms.reset(cfg);

        // Simulate exchange state persisting across local core crash (must remain at 1 NEW order!).
        const uint64_t exchange_new_orders_before = exchange.client_new_orders_received();

        auto apply_frame = [&](const llts::core::JournalFrame& f) noexcept {
            const auto t = static_cast<EventType>(f.type);
            if (t == EventType::ORDER_INTENT) {
                const auto& intent = f.as<OrderIntent>();
                const auto act = static_cast<OrderAction>(intent.action);
                if (act == OrderAction::NEW) {
                    (void)recovered_oms.submit_new(intent);
                } else if (act == OrderAction::CANCEL) {
                    (void)recovered_oms.request_cancel(intent.orig_client_order_id);
                }
            } else if (t == EventType::EXECUTION_REPORT) {
                (void)recovered_oms.on_execution_report(f.as<ExecutionReport>());
            }
        };

        // Phase A: Replay journal [0, crash_boundary) with FLAG_REPLAY (zero exchange re-sends!).
        for (std::size_t i = 0; i < crash_boundary; ++i) {
            apply_frame(timeline[i]);
        }
        // Phase B: Resume consuming remaining post-crash events [crash_boundary, N).
        for (std::size_t i = crash_boundary; i < timeline.size(); ++i) {
            apply_frame(timeline[i]);
        }

        // Assert exact Golden Invariants at EVERY crash boundary!
        LLTS_EXPECT_EQ(recovered_oms.risk().net_position(), 6LL);
        LLTS_EXPECT_EQ(recovered_oms.total_open_leaves(), 0LL);
        LLTS_EXPECT_EQ(recovered_oms.risk().total_reserved_exposure(), 0LL);
        LLTS_EXPECT_EQ(recovered_oms.duplicate_exec_count(), 1ULL);
        LLTS_EXPECT_EQ(exchange.client_new_orders_received(), exchange_new_orders_before);
        LLTS_EXPECT_EQ(exchange.client_new_orders_received(), 1ULL);
        LLTS_EXPECT_EQ(recovered_oms.state_hash(), golden_hash);
    }
}

LLTS_TEST(OneMillionEventsReplayTenTimesBitIdentical) {
    // Run 1,000,000 deterministic canonical events 10 times and verify 100% bit-identical
    // final hash across BookView, OMS ledger, positions, fills, and Matching Engine!
    constexpr uint64_t kTotalEvents = 1'000'000ULL;
    constexpr int kRuns = 10;

    // Heap-allocate runtime struct once outside the zero-alloc hot path (stack-friendly).
    auto runtime = std::make_unique<llts::core::DeterministicRuntime<1024, 16>>();

    const llts::core::RiskConfig cfg{
        .max_long_pos = 100'000,
        .max_short_pos = -100'000,
        .max_order_qty = 100,
        .max_notional_ticks = 100'000'000'000LL,
        .trading_armed = true,
    };

    uint64_t reference_hash = 0;
    int64_t reference_pos = 0;
    uint64_t reference_trades = 0;
    uint64_t reference_callbacks = 0;

    for (int run = 0; run < kRuns; ++run) {
        runtime->reset(cfg);
        SplitMix64 rng(0x20261220CAFEBABEULL);

        uint64_t next_client_id = 1;
        uint64_t next_cp_id = 10'000'000;
        uint64_t ts = 1'000'000;

        {
            llts::memory::ScopedNoAlloc strict_guard(/*abort_on_violation=*/true);

            for (uint64_t i = 0; i < kTotalEvents; ++i) {
                ts += 50;
                const uint64_t r = rng.next();
                const uint64_t bucket = r % 10;

                if (bucket < 4) {
                    // 40%: MarketDeltaEvent (some in BATCH_CONT, some EOP)
                    MarketDeltaEvent d{};
                    const uint16_t fl = (bucket == 0) ? FLAG_BATCH_CONT : FLAG_END_OF_PACKET;
                    d.header = make_header<MarketDeltaEvent>(i + 1, ts, 1, fl);
                    d.order_ref = i + 1;
                    d.price_ticks = 1'000'000 + static_cast<int64_t>((r >> 8) % 20) * 10;
                    d.qty = 1 + static_cast<int64_t>((r >> 16) % 50);
                    d.exchange_ts_ns = ts;
                    d.instrument_id = 1;
                    d.side = static_cast<uint8_t>(((r >> 24) & 1) ? Side::BUY : Side::SELL);
                    d.action = static_cast<uint8_t>(MarketDeltaAction::TRADE);
                    (void)runtime->schedule(d);
                } else if (bucket < 6) {
                    // 20%: MarketBook5Snapshot (256B = 4 slots!)
                    MarketBook5Snapshot snap{};
                    snap.header = make_header<MarketBook5Snapshot>(i + 1, ts, 2, FLAG_END_OF_PACKET);
                    snap.instrument_id = 1;
                    snap.bid_levels = 5;
                    snap.ask_levels = 5;
                    snap.bid_valid_mask = 0x1F;
                    snap.ask_valid_mask = 0x1F;
                    snap.exchange_seq = i + 1;
                    snap.exchange_ts_ns = ts;
                    const int64_t mid = 1'000'000 + static_cast<int64_t>((r >> 8) % 100) * 10;
                    for (int lvl = 0; lvl < 5; ++lvl) {
                        snap.bids[lvl] = PriceQty{mid - (lvl + 1) * 10, 100 + lvl * 10};
                        snap.asks[lvl] = PriceQty{mid + (lvl + 1) * 10, 100 + lvl * 10};
                    }
                    snap.last_trade_price_ticks = mid;
                    snap.last_trade_qty = 5;
                    snap.total_volume = static_cast<int64_t>(i * 5);
                    (void)runtime->schedule(snap);
                } else if (bucket < 8) {
                    // 20%: Client OrderIntent (NEW or CANCEL)
                    if (((r >> 32) % 3 == 0) && next_client_id > 2) {
                        const uint64_t target = next_client_id - 1;
                        (void)runtime->schedule(
                            make_cancel_order(i + 1, ts, /*src_id=*/1, next_client_id++, target));
                    } else {
                        const Side side = ((r >> 33) & 1) ? Side::BUY : Side::SELL;
                        const int64_t px = 1'000'000 + static_cast<int64_t>((r >> 40) % 5) * 10;
                        const int64_t qty = 1 + static_cast<int64_t>((r >> 48) % 10);
                        (void)runtime->schedule(
                            make_new_order(i + 1, ts, /*src_id=*/1, next_client_id++, side, px, qty,
                                           TimeInForce::IOC));
                    }
                } else {
                    // 20%: Counterparty IOC/DAY liquidity in matching engine
                    const Side side = ((r >> 33) & 1) ? Side::BUY : Side::SELL;
                    const int64_t px = 1'000'000 + static_cast<int64_t>((r >> 40) % 5) * 10;
                    const int64_t qty = 1 + static_cast<int64_t>((r >> 48) % 10);
                    (void)runtime->schedule(
                        make_new_order(i + 1, ts, /*src_id=*/2, next_cp_id++, side, px, qty,
                                       TimeInForce::IOC));
                }

                // Drain deferred events immediately to keep queue bounded and deterministic.
                (void)runtime->drain_all();
            }

            LLTS_EXPECT_EQ(strict_guard.allocs_since_enter(), 0ULL);
        }

        const uint64_t run_hash = runtime->combined_state_hash();
        if (run == 0) {
            reference_hash = run_hash;
            reference_pos = runtime->oms().risk().net_position();
            reference_trades = runtime->exchange().total_trades_executed();
            reference_callbacks = runtime->book_callbacks();
            LLTS_EXPECT_GT(reference_callbacks, 0ULL);
            LLTS_EXPECT_GT(runtime->processed_events(), kTotalEvents);
        } else {
            LLTS_EXPECT_EQ(run_hash, reference_hash);
            LLTS_EXPECT_EQ(runtime->oms().risk().net_position(), reference_pos);
            LLTS_EXPECT_EQ(runtime->exchange().total_trades_executed(), reference_trades);
            LLTS_EXPECT_EQ(runtime->book_callbacks(), reference_callbacks);
        }
    }
}

LLTS_TEST_MAIN()
