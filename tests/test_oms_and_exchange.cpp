#include "tests/test_framework.hpp"

#include <cstdint>
#include <vector>

#include "llts/exec/order_id_codec.hpp"
#include "llts/exec/order_state_machine.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/sim/exchange_simulator.hpp"

using namespace llts::exec;
using namespace llts::sim;
using namespace llts::protocol;

LLTS_TEST(OrderIdCodecBitPackingRoundTrip) {
    constexpr uint64_t kMaxSeq = (1ULL << 44) - 1ULL;
    const uint64_t id = OrderIdCodec::encode(63U, 255U, 63U, kMaxSeq);
    LLTS_EXPECT_EQ(id, ~0ULL);
    LLTS_EXPECT_EQ(OrderIdCodec::session_epoch(id), 63U);
    LLTS_EXPECT_EQ(OrderIdCodec::strategy_id(id), 255U);
    LLTS_EXPECT_EQ(OrderIdCodec::gateway_id(id), 63U);
    LLTS_EXPECT_EQ(OrderIdCodec::sequence(id), kMaxSeq);

    OrderIdGenerator gen(/*epoch=*/5, /*strategy=*/42, /*gateway=*/7, /*start=*/100);
    const uint64_t id1 = gen.next();
    const uint64_t id2 = gen.next();
    const auto d1 = OrderIdCodec::decode(id1);
    const auto d2 = OrderIdCodec::decode(id2);
    LLTS_EXPECT_EQ(d1.session_epoch, 5U);
    LLTS_EXPECT_EQ(d1.strategy_id, 42U);
    LLTS_EXPECT_EQ(d1.gateway_id, 7U);
    LLTS_EXPECT_EQ(d1.sequence, 100ULL);
    LLTS_EXPECT_EQ(d2.sequence, 101ULL);
    LLTS_EXPECT_EQ(OrderIdCodec::slot_index<4096>(id1), 100U);
    LLTS_EXPECT_EQ(OrderIdCodec::slot_index<4096>(id2), 101U);
}

LLTS_TEST(OutOfOrderOmsRacesAndWorstCaseExposure) {
    PreTradeRiskConfig rcfg{};
    rcfg.max_long_pos = 100;
    rcfg.max_short_pos = -100;
    rcfg.max_order_qty = 50;
    rcfg.price_collar_bps = 500;  // 5%

    OrderStateMachine<1024, 4096> oms(rcfg);
    OrderIdGenerator gen(1, 1, 1, 1);

    {
        llts::memory::ScopedNoAlloc no_alloc(true);

        // 0. Pre-trade Risk Price Collar & Kill Flag check
        const uint64_t bad_px_id = gen.next();
        LLTS_EXPECT_EQ(oms.submit_new(bad_px_id, 1, Side::BUY, 110'000, 10, 100'000),
                       RejectReason::INVALID_PRICE);
        oms.trip_kill_flag();
        LLTS_EXPECT_EQ(oms.submit_new(gen.next(), 1, Side::BUY, 100'000, 10, 100'000),
                       RejectReason::KILL_SWITCH);
        oms.clear_kill_flag();

        // 1. Race A: FILL arrives BEFORE ACCEPTED!
        const uint64_t id_a = gen.next();
        LLTS_EXPECT_EQ(oms.submit_new(id_a, 1, Side::BUY, 100'000, 10, 100'000), RejectReason::NONE);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 10LL);

        // Partial fill arrives while still PENDING_NEW!
        LLTS_EXPECT_TRUE(oms.on_executed(OuchExecuted{10, id_a, 1001, 4, 100'000, 6, 1}));
        LLTS_EXPECT_EQ(oms.net_position(), 4LL);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 6LL);
        LLTS_EXPECT_EQ(oms.find_order(id_a)->state, OrderState::PARTIALLY_FILLED);

        // Late Accepted arrives -> absorbed cleanly without corrupting state/leaves!
        LLTS_EXPECT_TRUE(oms.on_accepted(OuchAccepted{11, id_a, 5001, Side::BUY, 10, 1, 100'000,
                                                      OuchTif::DAY, 1}));
        LLTS_EXPECT_EQ(oms.find_order(id_a)->state, OrderState::PARTIALLY_FILLED);
        LLTS_EXPECT_EQ(oms.find_order(id_a)->leaves_qty, 6LL);

        // Remaining fill completes order
        LLTS_EXPECT_TRUE(oms.on_executed(OuchExecuted{12, id_a, 1002, 6, 100'000, 0, 1}));
        LLTS_EXPECT_EQ(oms.find_order(id_a)->state, OrderState::FILLED);
        LLTS_EXPECT_EQ(oms.net_position(), 10LL);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 0LL);

        // 2. Race B: PendingCancel -> PartialFill + Duplicate ExecID + FullFill + CancelReject!
        const uint64_t id_b = gen.next();
        LLTS_EXPECT_EQ(oms.submit_new(id_b, 1, Side::BUY, 100'000, 10, 100'000), RejectReason::NONE);
        LLTS_EXPECT_TRUE(oms.on_accepted(OuchAccepted{20, id_b, 5002, Side::BUY, 10, 1, 100'000,
                                                      OuchTif::DAY, 1}));
        LLTS_EXPECT_EQ(oms.request_cancel(id_b), RejectReason::NONE);
        // Exposure MUST NOT be released on PendingCancel!
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 10LL);
        LLTS_EXPECT_EQ(oms.find_order(id_b)->state, OrderState::PENDING_CANCEL);

        // Fill 4 during PendingCancel
        LLTS_EXPECT_TRUE(oms.on_executed(OuchExecuted{21, id_b, 2001, 4, 100'000, 6, 1}));
        // Duplicate exec_id=2001 must be ignored idempotently!
        LLTS_EXPECT_FALSE(oms.on_executed(OuchExecuted{22, id_b, 2001, 4, 100'000, 6, 1}));
        LLTS_EXPECT_EQ(oms.duplicate_execs(), 1ULL);
        LLTS_EXPECT_EQ(oms.net_position(), 14LL);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 6LL);

        // Final 6 fills before Cancel reaches exchange -> FILLED
        LLTS_EXPECT_TRUE(oms.on_executed(OuchExecuted{23, id_b, 2002, 6, 100'000, 0, 1}));
        LLTS_EXPECT_EQ(oms.find_order(id_b)->state, OrderState::FILLED);
        LLTS_EXPECT_EQ(oms.net_position(), 20LL);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 0LL);

        // Late CancelReject arrives after FILLED -> absorbed without resurrecting order!
        LLTS_EXPECT_FALSE(oms.on_rejected(OuchRejected{
            24, id_b, RejectReason::UNKNOWN_ORDER,
            static_cast<uint8_t>(OuchInboundType::CANCEL_ORDER), 1}));
        LLTS_EXPECT_EQ(oms.find_order(id_b)->state, OrderState::FILLED);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 0LL);

        // 3. Race C: PendingReplace (qty increase 10 -> 25) + in-flight Fill 4 + Replaced!
        const uint64_t id_c1 = gen.next();
        const uint64_t id_c2 = gen.next();
        LLTS_EXPECT_EQ(oms.submit_new(id_c1, 1, Side::BUY, 100'000, 10, 100'000), RejectReason::NONE);
        LLTS_EXPECT_TRUE(oms.on_accepted(OuchAccepted{30, id_c1, 5003, Side::BUY, 10, 1, 100'000,
                                                      OuchTif::DAY, 1}));
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 10LL);

        // Request replace to qty=25 -> worst-case exposure must immediately reserve +15 (total 25)!
        LLTS_EXPECT_EQ(oms.request_replace(id_c1, id_c2, 100'005, 25, 100'000), RejectReason::NONE);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 25LL);
        LLTS_EXPECT_EQ(oms.find_order(id_c1)->state, OrderState::PENDING_REPLACE);

        // In-flight fill of 4 occurs BEFORE Replace executes at exchange!
        LLTS_EXPECT_TRUE(oms.on_executed(OuchExecuted{31, id_c1, 3001, 4, 100'000, 6, 1}));
        LLTS_EXPECT_EQ(oms.net_position(), 24LL);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 21LL);  // 25 - 4 = 21!

        // Replaced report arrives for new total qty=25 -> new leaves must be 25 - 4 = 21!
        LLTS_EXPECT_TRUE(oms.on_replaced(OuchReplaced{32, id_c1, id_c2, 5004, 25, 100'005, 21}));
        LLTS_EXPECT_EQ(oms.find_order(id_c1)->state, OrderState::REPLACED);
        const auto* c2 = oms.find_order(id_c2);
        LLTS_REQUIRE(c2 != nullptr);
        LLTS_EXPECT_EQ(c2->cum_qty, 4LL);
        LLTS_EXPECT_EQ(c2->leaves_qty, 21LL);
        LLTS_EXPECT_EQ(c2->reserved_qty, 21LL);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 21LL);

        // Cancel id_c2 -> releases all 21 pending buy exposure back to 0!
        LLTS_EXPECT_TRUE(oms.on_canceled(OuchCanceled{33, id_c2, 21, 0, 1, 1}));
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 0LL);

        // 4. Race D: PendingReplace (qty increase 10 -> 30) -> ReplaceRejected releases extra +20!
        const uint64_t id_d1 = gen.next();
        const uint64_t id_d2 = gen.next();
        LLTS_EXPECT_EQ(oms.submit_new(id_d1, 1, Side::SELL, 100'010, 10, 100'000), RejectReason::NONE);
        LLTS_EXPECT_TRUE(oms.on_accepted(OuchAccepted{40, id_d1, 5005, Side::SELL, 10, 1, 100'010,
                                                      OuchTif::DAY, 1}));
        LLTS_EXPECT_EQ(oms.request_replace(id_d1, id_d2, 100'012, 30, 100'000), RejectReason::NONE);
        LLTS_EXPECT_EQ(oms.pending_sell_qty(), 30LL);

        LLTS_EXPECT_TRUE(oms.on_rejected(OuchRejected{
            41, id_d1, RejectReason::INVALID_PRICE,
            static_cast<uint8_t>(OuchInboundType::REPLACE_ORDER), 1}));
        LLTS_EXPECT_EQ(oms.find_order(id_d1)->state, OrderState::WORKING);
        LLTS_EXPECT_EQ(oms.pending_sell_qty(), 10LL);  // Extra +20 cleanly released!

        LLTS_EXPECT_EQ(no_alloc.allocs_since_enter(), 0ULL);
    }

    LLTS_EXPECT_GE(oms.out_of_order_events(), 2ULL);
}

LLTS_TEST(ExchangeSimulatorFifoOrderTypesReplacePriorityAndStp) {
    ExchangeSimulator ex(1);
    std::vector<OuchOutboundDecoded> client_reports;
    SoupBinTcpStreamParser<16384> soup;
    uint64_t md_packets = 0;

    ex.set_sinks(
        [&](const uint8_t*, std::size_t) { ++md_packets; },
        [&](const uint8_t* data, std::size_t len) {
            (void)soup.feed(data, len,
                            [&](SoupPacketType pt, const uint8_t* p, std::size_t plen) {
                                if (pt == SoupPacketType::SEQUENCED_DATA) {
                                    OuchOutboundDecoded d{};
                                    if (OuchCodec::decode_outbound(p, plen, d) ==
                                        OuchDecodeStatus::OK) {
                                        client_reports.push_back(d);
                                    }
                                }
                            });
        });

    // 1. Seed two resting asks at 100'010 (id=10 then id=11) to test FIFO & Replace priority!
    ex.submit_enter(OuchEnterOrder{10, Side::SELL, 50, 1, 100'010, OuchTif::DAY,
                                   OuchOrderType::LIMIT, StpMode::NONE, 1, 100, 1},
                    1000, true);
    ex.submit_enter(OuchEnterOrder{11, Side::SELL, 50, 1, 100'010, OuchTif::DAY,
                                   OuchOrderType::LIMIT, StpMode::NONE, 1, 100, 1},
                    1001, true);
    auto fifo = ex.level_order_clord_ids(Side::SELL, 100'010);
    LLTS_REQUIRE(fifo.size() == 2U);
    LLTS_EXPECT_EQ(fifo[0], 10ULL);
    LLTS_EXPECT_EQ(fifo[1], 11ULL);

    // 2. Replace id=10 -> id=12 with DECREASED qty (50 -> 30) at SAME price: MUST KEEP FIFO #1!
    ex.submit_replace(OuchReplaceOrder{10, 12, 30, 100'010, OuchTif::DAY, 1}, 1002, true);
    fifo = ex.level_order_clord_ids(Side::SELL, 100'010);
    LLTS_REQUIRE(fifo.size() == 2U);
    LLTS_EXPECT_EQ(fifo[0], 12ULL);
    LLTS_EXPECT_EQ(fifo[1], 11ULL);

    // 3. Replace id=12 -> id=13 with INCREASED qty (30 -> 60) at SAME price: MUST LOSE FIFO priority!
    ex.submit_replace(OuchReplaceOrder{12, 13, 60, 100'010, OuchTif::DAY, 1}, 1003, true);
    fifo = ex.level_order_clord_ids(Side::SELL, 100'010);
    LLTS_REQUIRE(fifo.size() == 2U);
    LLTS_EXPECT_EQ(fifo[0], 11ULL);
    LLTS_EXPECT_EQ(fifo[1], 13ULL);

    // 4. Post-Only (GTX) crossing best ask (100'010) must be REJECTED with 0 trades!
    const uint64_t trades_before = ex.total_trades();
    ex.submit_enter(OuchEnterOrder{20, Side::BUY, 10, 1, 100'010, OuchTif::POST_ONLY,
                                   OuchOrderType::LIMIT, StpMode::NONE, 1, 200, 2},
                    1004, true);
    LLTS_EXPECT_EQ(ex.total_trades(), trades_before);
    LLTS_REQUIRE(!client_reports.empty());
    LLTS_EXPECT_EQ(client_reports.back().type, OuchOutboundType::REJECTED);

    // 5. FOK for 200 shares when only 110 available -> all-or-nothing CANCELED with 0 trades!
    ex.submit_enter(OuchEnterOrder{21, Side::BUY, 200, 1, 100'010, OuchTif::FOK,
                                   OuchOrderType::LIMIT, StpMode::NONE, 1, 200, 2},
                    1005, true);
    LLTS_EXPECT_EQ(ex.total_trades(), trades_before);
    LLTS_EXPECT_EQ(client_reports.back().type, OuchOutboundType::CANCELED);

    // 6. Self-Trade Prevention: CANCEL_NEWEST (same firm_id = 100)
    ex.submit_enter(OuchEnterOrder{30, Side::BUY, 40, 1, 100'010, OuchTif::DAY,
                                   OuchOrderType::LIMIT, StpMode::CANCEL_NEWEST, 1, 100, 1},
                    1006, true);
    LLTS_EXPECT_EQ(ex.stp_triggers(), 1ULL);
    LLTS_EXPECT_EQ(ex.total_trades(), trades_before);
    LLTS_EXPECT_EQ(ex.best_ask().qty, 110LL);  // Resting orders untouched

    // 7. Self-Trade Prevention: CANCEL_OLDEST (cancels resting id=11 & id=13 of firm 100, rests buy!)
    ex.submit_enter(OuchEnterOrder{31, Side::BUY, 25, 1, 100'010, OuchTif::DAY,
                                   OuchOrderType::LIMIT, StpMode::CANCEL_OLDEST, 1, 100, 1},
                    1007, true);
    LLTS_EXPECT_EQ(ex.stp_triggers(), 3ULL);
    LLTS_EXPECT_EQ(ex.total_trades(), trades_before);
    LLTS_EXPECT_EQ(ex.best_ask().qty, 0LL);
    LLTS_EXPECT_EQ(ex.best_bid().price_ticks, 100'010LL);
    LLTS_EXPECT_EQ(ex.best_bid().qty, 25LL);

    // 8. Market IOC order from counterparty firm 200 hits resting bid (25 shares)
    ex.submit_enter(OuchEnterOrder{40, Side::SELL, 40, 1, 0, OuchTif::IOC,
                                   OuchOrderType::MARKET, StpMode::NONE, 1, 200, 2},
                    1008, true);
    LLTS_EXPECT_EQ(ex.total_trades(), 1ULL);
    LLTS_EXPECT_EQ(ex.total_volume(), 25LL);
    LLTS_EXPECT_EQ(ex.resting_order_count(), 0U);
    LLTS_EXPECT_GT(md_packets, 0ULL);

    // 9. NetworkPipe delay & packet loss verification
    NetworkPipe pipe({.base_delay_ns = 500, .max_jitter_ns = 100, .drop_ppm = 100'000, .seed = 77});
    const uint8_t sample[4] = {1, 2, 3, 4};
    for (uint64_t t = 0; t < 1000; ++t) {
        (void)pipe.enqueue(t * 10, sample, sizeof(sample));
    }
    uint64_t delivered = 0;
    pipe.deliver_due(100'000, [&](const uint8_t*, std::size_t) { ++delivered; });
    LLTS_EXPECT_GT(pipe.dropped_count(), 50ULL);
    LLTS_EXPECT_LT(pipe.dropped_count(), 150ULL);
    LLTS_EXPECT_EQ(delivered + pipe.dropped_count(), 1000ULL);
}

LLTS_TEST_MAIN()
