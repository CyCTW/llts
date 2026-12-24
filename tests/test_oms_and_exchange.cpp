#include "tests/test_framework.hpp"

#include <cstdint>
#include <cstdio>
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
    rcfg.max_short_pos = 100;
    rcfg.max_order_qty = 50;
    rcfg.price_collar_bps = 500;  // 5%
    rcfg.trading_armed = true;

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

// Minimal reproduction of the Phase 6 "late UNKNOWN_ORDER after chained replaces" finding.
// One-way latency 400 us, strategy re-quotes every 20 us (the Phase 6 chaos/backtest timing):
//   t=   0  NEW A                       venue t= 400 ACCEPTED A       -> node t= 800
//   t=1000  REPLACE A->B                venue t=1400 REPLACED A->B    -> node t=1800
//   t=1020  REPLACE A->C (A still PENDING_REPLACE: the strategy only learns B at t=1800)
//                                       venue t=1420 A is gone -> REJECTED(A, UNKNOWN_ORDER)
// Root cause: the OMS admitted a second change while the first was unanswered; every link after
// the first of such a chain names an id the venue has already retired. Fixed: one cancel/replace
// in flight per order (THROTTLED = retry later against the surviving id).
LLTS_TEST(ChainedReplaceUnderLatencyOneChangeInFlight) {
    ExchangeSimulator ex(1);
    std::vector<OuchOutboundDecoded> to_node;
    SoupBinTcpStreamParser<16384> soup;
    ex.set_sinks([](const uint8_t*, std::size_t) {},
                 [&](const uint8_t* data, std::size_t len) {
                     (void)soup.feed(data, len, [&](SoupPacketType pt, const uint8_t* p, std::size_t plen) {
                         OuchOutboundDecoded d{};
                         if (pt == SoupPacketType::SEQUENCED_DATA &&
                             OuchCodec::decode_outbound(p, plen, d) == OuchDecodeStatus::OK) {
                             to_node.push_back(d);
                         }
                     });
                 });
    auto deliver_all = [&](OrderStateMachine<1024, 4096>& oms) {
        for (const auto& r : to_node) {
            (void)oms.on_ouch_outbound(r);
        }
        to_node.clear();
    };
    constexpr uint64_t kLat = 400'000;
    PreTradeRiskConfig armed_cfg{};
    armed_cfg.trading_armed = true;
    OrderStateMachine<1024, 4096> oms(armed_cfg);
    const uint64_t a = 0xA, b = 0xB, c = 0xC, d = 0xD;

    LLTS_EXPECT_EQ(oms.submit_new(a, 1, Side::BUY, 100'000, 10, 100'000), RejectReason::NONE);
    ex.submit_enter(OuchEnterOrder{a, Side::BUY, 10, 1, 100'000, OuchTif::DAY, OuchOrderType::LIMIT,
                                   StpMode::NONE, 1, 1, 1},
                    0 + kLat, true);
    deliver_all(oms);  // t=800: ACCEPTED
    LLTS_EXPECT_EQ(oms.find_order(a)->state, OrderState::WORKING);

    // t=1000: first replace goes out
    LLTS_EXPECT_EQ(oms.request_replace(a, b, 100'001, 10, 100'000), RejectReason::NONE);
    ex.submit_replace(OuchReplaceOrder{a, b, 10, 100'001, OuchTif::DAY, 1}, 1'000'000 + kLat, true);
    // t=1020: the strategy still quotes on A -> second change is refused locally (nothing on the wire)
    LLTS_EXPECT_EQ(oms.request_replace(a, c, 100'002, 10, 100'000), RejectReason::THROTTLED);
    LLTS_EXPECT_EQ(oms.request_cancel(a), RejectReason::THROTTLED);
    LLTS_EXPECT_EQ(oms.changes_deferred(), 2ULL);
    LLTS_EXPECT_EQ(oms.find_order(a)->pending_replace_clord_id, b);  // first request untouched

    LLTS_EXPECT_FALSE(oms.on_replaced(OuchReplaced{1, a, c, 501, 10, 100'002, 10}));
    LLTS_EXPECT_EQ(oms.find_order(a)->state, OrderState::PENDING_REPLACE);
    LLTS_EXPECT_EQ(oms.find_order(a)->pending_replace_clord_id, b);

    // What the venue does with the second link if it had been sent (pre-fix behaviour):
    ExchangeSimulator probe(1);
    std::vector<OuchOutboundDecoded> probe_out;
    probe.set_sinks([](const uint8_t*, std::size_t) {},
                    [&](const uint8_t* data, std::size_t len) {
                        OuchOutboundDecoded r{};
                        if (OuchCodec::decode_outbound(data + kSoupHeaderSize, len - kSoupHeaderSize, r) ==
                            OuchDecodeStatus::OK) {
                            probe_out.push_back(r);
                        }
                    });
    probe.submit_enter(OuchEnterOrder{a, Side::BUY, 10, 1, 100'000, OuchTif::DAY, OuchOrderType::LIMIT,
                                      StpMode::NONE, 1, 1, 1},
                       kLat, true);
    probe.submit_replace(OuchReplaceOrder{a, b, 10, 100'001, OuchTif::DAY, 1}, 1'000'000 + kLat, true);
    probe.submit_replace(OuchReplaceOrder{a, c, 10, 100'002, OuchTif::DAY, 1}, 1'020'000 + kLat, true);
    LLTS_REQUIRE(probe_out.size() == 3U);
    LLTS_EXPECT_EQ(probe_out[1].type, OuchOutboundType::REPLACED);
    LLTS_EXPECT_EQ(probe_out[2].type, OuchOutboundType::REJECTED);
    LLTS_EXPECT_EQ(probe_out[2].rejected.client_order_id, a);
    LLTS_EXPECT_EQ(probe_out[2].rejected.reason, RejectReason::UNKNOWN_ORDER);

    // t=1800: REPLACED A->B reaches the node; the next re-quote now targets B and goes out.
    LLTS_REQUIRE(to_node.size() == 1U);
    LLTS_EXPECT_EQ(to_node[0].type, OuchOutboundType::REPLACED);
    deliver_all(oms);
    LLTS_EXPECT_EQ(oms.find_order(a)->state, OrderState::REPLACED);
    LLTS_EXPECT_EQ(oms.find_order(b)->state, OrderState::WORKING);
    LLTS_EXPECT_EQ(oms.request_replace(b, c, 100'002, 10, 100'000), RejectReason::NONE);
    ex.submit_replace(OuchReplaceOrder{b, c, 10, 100'002, OuchTif::DAY, 1}, 1'820'000 + kLat, true);
    deliver_all(oms);
    LLTS_EXPECT_EQ(oms.find_order(c)->state, OrderState::WORKING);
    LLTS_EXPECT_EQ(oms.find_order(c)->price_ticks, 100'002LL);
    // The venue never saw a change for an id it had already retired.
    LLTS_EXPECT_EQ(oms.late_change_rejects() + oms.unattributed_rejects(), 0ULL);
    LLTS_EXPECT_EQ(oms.pending_buy_qty(), 10LL);
    LLTS_EXPECT_EQ(oms.active_order_count(), 1ULL);

    // A cancel/replace that genuinely crosses a fill is still answered with UNKNOWN_ORDER: the
    // OMS attributes it to the order it already holds as FILLED (benign), not as a business reject.
    LLTS_EXPECT_EQ(oms.request_replace(c, d, 100'003, 10, 100'000), RejectReason::NONE);
    LLTS_EXPECT_TRUE(oms.on_executed(OuchExecuted{1, c, 9001, 10, 100'002, 0, 1}));
    LLTS_EXPECT_FALSE(oms.on_rejected(OuchRejected{2, c, RejectReason::UNKNOWN_ORDER,
                                                   static_cast<uint8_t>(OuchInboundType::REPLACE_ORDER), 1}));
    LLTS_EXPECT_FALSE(oms.on_rejected(OuchRejected{3, c, RejectReason::INVALID_PRICE,
                                                   static_cast<uint8_t>(OuchInboundType::REPLACE_ORDER), 1}));
    LLTS_EXPECT_EQ(oms.late_change_rejects(), 1ULL);  // business rejection was not exempted
    LLTS_EXPECT_EQ(oms.unattributed_rejects(), 0ULL);
    // An order id the OMS never owned must still count towards the breaker.
    LLTS_EXPECT_FALSE(oms.on_rejected(OuchRejected{4, 0xFF, RejectReason::UNKNOWN_ORDER,
                                                   static_cast<uint8_t>(OuchInboundType::REPLACE_ORDER), 1}));
    LLTS_EXPECT_EQ(oms.unattributed_rejects(), 1ULL);
    LLTS_EXPECT_EQ(oms.late_change_rejects(), 1ULL);
    LLTS_EXPECT_EQ(oms.net_position(), 10LL);
    LLTS_EXPECT_EQ(oms.pending_buy_qty(), 0LL);
}

// With one change in flight, the remaining replace-link races come from a reordering exec path
// (Phase 6 chaos S06): reports about the two ClOrdIDs of one replace can arrive in either order.
LLTS_TEST(ReplaceLinkReportsAttributedAcrossReordering) {
    // (a) fill on the NEW id overtakes REPLACED: applied through an implicit replace, then the
    //     late REPLACED is absorbed.
    PreTradeRiskConfig armed_cfg{};
    armed_cfg.trading_armed = true;
    {
        OrderStateMachine<1024, 4096> oms(armed_cfg);
        LLTS_EXPECT_EQ(oms.submit_new(1, 1, Side::BUY, 100'000, 10, 100'000), RejectReason::NONE);
        LLTS_EXPECT_TRUE(oms.on_accepted(OuchAccepted{1, 1, 501, Side::BUY, 10, 1, 100'000, OuchTif::DAY, 1}));
        LLTS_EXPECT_EQ(oms.request_replace(1, 2, 100'001, 10, 100'000), RejectReason::NONE);
        LLTS_EXPECT_TRUE(oms.on_executed(OuchExecuted{2, 2, 7001, 10, 100'001, 0, 1}));  // venue: REPLACED, then fill
        LLTS_EXPECT_EQ(oms.implicit_replaces(), 1ULL);
        LLTS_EXPECT_EQ(oms.unattributed_reports(), 0ULL);
        LLTS_EXPECT_EQ(oms.find_order(1)->state, OrderState::REPLACED);
        LLTS_EXPECT_EQ(oms.find_order(2)->state, OrderState::FILLED);
        LLTS_EXPECT_EQ(oms.net_position(), 10LL);
        LLTS_EXPECT_EQ(oms.cash_ticks(), -1'000'010LL);
        LLTS_EXPECT_FALSE(oms.on_replaced(OuchReplaced{3, 1, 2, 502, 10, 100'001, 10}));  // absorbed
        LLTS_EXPECT_EQ(oms.active_order_count(), 0ULL);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 0LL);
        LLTS_EXPECT_EQ(oms.net_position(), 10LL);
    }
    // (b) partial fill on the OLD id (executed before the replace) arrives after REPLACED: booked
    //     and carried to the replacement, whose leaves the venue computed with that fill included.
    {
        OrderStateMachine<1024, 4096> oms(armed_cfg);
        LLTS_EXPECT_EQ(oms.submit_new(1, 1, Side::SELL, 100'010, 10, 100'000), RejectReason::NONE);
        LLTS_EXPECT_TRUE(oms.on_accepted(OuchAccepted{1, 1, 501, Side::SELL, 10, 1, 100'010, OuchTif::DAY, 1}));
        LLTS_EXPECT_EQ(oms.request_replace(1, 2, 100'009, 10, 100'000), RejectReason::NONE);
        // venue order: EXEC(1, 4) then REPLACED(1->2, leaves 6); node receives them swapped
        LLTS_EXPECT_TRUE(oms.on_replaced(OuchReplaced{3, 1, 2, 502, 10, 100'009, 6}));
        LLTS_EXPECT_EQ(oms.find_order(2)->leaves_qty, 10LL);  // fill not known yet
        LLTS_EXPECT_TRUE(oms.on_executed(OuchExecuted{2, 1, 7001, 4, 100'010, 6, 1}));
        const auto* r = oms.find_order(2);
        LLTS_REQUIRE(r != nullptr);
        LLTS_EXPECT_EQ(r->cum_qty, 4LL);
        LLTS_EXPECT_EQ(r->leaves_qty, 6LL);
        LLTS_EXPECT_EQ(r->reserved_qty, 6LL);
        LLTS_EXPECT_EQ(oms.pending_sell_qty(), 6LL);
        LLTS_EXPECT_EQ(oms.net_position(), -4LL);
        LLTS_EXPECT_TRUE(oms.on_executed(OuchExecuted{4, 2, 7002, 6, 100'009, 0, 1}));
        LLTS_EXPECT_EQ(oms.find_order(2)->state, OrderState::FILLED);
        LLTS_EXPECT_EQ(oms.net_position(), -10LL);
        LLTS_EXPECT_EQ(oms.pending_sell_qty(), 0LL);
        LLTS_EXPECT_EQ(oms.active_order_count(), 0ULL);
    }
    // A fill on A can also cross two successful replacements A -> B -> C.
    {
        OrderStateMachine<1024, 4096> oms(armed_cfg);
        LLTS_EXPECT_EQ(oms.submit_new(1, 1, Side::SELL, 100'010, 10), RejectReason::NONE);
        LLTS_EXPECT_EQ(oms.request_replace(1, 2, 100'009, 10), RejectReason::NONE);
        LLTS_EXPECT_TRUE(oms.on_replaced(OuchReplaced{3, 1, 2, 502, 10, 100'009, 6}));
        LLTS_EXPECT_EQ(oms.request_replace(2, 3, 100'008, 15), RejectReason::NONE);
        LLTS_EXPECT_TRUE(oms.on_replaced(OuchReplaced{4, 2, 3, 503, 15, 100'008, 11}));
        const OuchExecuted late{2, 1, 7001, 4, 100'010, 6, 1};
        LLTS_EXPECT_TRUE(oms.on_executed(late));
        LLTS_EXPECT_FALSE(oms.on_executed(late));
        LLTS_EXPECT_EQ(oms.find_order(3)->cum_qty, 4LL);
        LLTS_EXPECT_EQ(oms.find_order(3)->leaves_qty, 11LL);
        LLTS_EXPECT_EQ(oms.pending_sell_qty(), 11LL);
        LLTS_EXPECT_EQ(oms.cash_ticks(), 400'040LL);
        LLTS_EXPECT_EQ(oms.net_position(), -4LL);
        LLTS_EXPECT_EQ(oms.request_cancel(3), RejectReason::NONE);
        LLTS_EXPECT_EQ(oms.request_replace(3, 4, 100'011, 30), RejectReason::THROTTLED);
        LLTS_EXPECT_EQ(oms.request_cancel(3), RejectReason::THROTTLED);
        LLTS_EXPECT_EQ(oms.pending_sell_qty(), 11LL);
    }
    // (c) a cancel-on-disconnect of the new id overtakes REPLACED
    {
        OrderStateMachine<1024, 4096> oms(armed_cfg);
        LLTS_EXPECT_EQ(oms.submit_new(1, 1, Side::BUY, 100'000, 10, 100'000), RejectReason::NONE);
        LLTS_EXPECT_TRUE(oms.on_accepted(OuchAccepted{1, 1, 501, Side::BUY, 10, 1, 100'000, OuchTif::DAY, 1}));
        LLTS_EXPECT_EQ(oms.request_replace(1, 2, 100'001, 20, 100'000), RejectReason::NONE);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 20LL);
        LLTS_EXPECT_TRUE(oms.on_canceled(OuchCanceled{2, 2, 20, 0, 1, 1}));
        LLTS_EXPECT_EQ(oms.find_order(2)->state, OrderState::CANCELED);
        LLTS_EXPECT_EQ(oms.pending_buy_qty(), 0LL);
        LLTS_EXPECT_EQ(oms.active_order_count(), 0ULL);
        LLTS_EXPECT_EQ(oms.unattributed_reports(), 0ULL);
    }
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

// RSK-03: LinkDown / Timeout -> UNKNOWN (exposure kept); the UNKNOWN row resolves late reports.
// A refused replace leaves the original working. The drop copy must say so (CANCEL_REJECTED, like a
// refused cancel): whoever rebuilds the open orders from it would otherwise drop a live order.
LLTS_TEST(RefusedReplaceKeepsTheOriginalOpenInTheDropCopy) {
    struct Case {
        const char* why;
        OuchReplaceOrder req;
    };
    const Case cases[] = {
        {"post-only would cross", {1, 2, 10, 105, OuchTif::POST_ONLY, 1}},
        {"FOK cannot be filled", {1, 2, 10, 104, OuchTif::FOK, 1}},
        {"successor id in use", {1, 7, 10, 101, OuchTif::DAY, 1}},
        {"no quantity", {1, 2, 0, 101, OuchTif::DAY, 1}},
        {"other instrument", {1, 2, 10, 101, OuchTif::DAY, 9}},
    };
    for (const Case& c : cases) {
        ExchangeSimulator ex(1);
        ex.set_record_drop_copy(true);
        // the open client orders as the drop copy alone tells them
        const auto open_by_drop_copy = [&] {
            std::vector<uint64_t> open;
            for (const auto& r : ex.drop_copy_log()) {
                if (r.exec_type == ExecType::NEW_ACK) {
                    std::erase(open, r.orig_client_order_id);
                    open.push_back(r.client_order_id);
                } else if (r.leaves_qty == 0 && r.exec_type != ExecType::CANCEL_REJECTED) {
                    std::erase(open, r.client_order_id);
                }
            }
            return open;
        };
        ex.submit_enter(OuchEnterOrder{90, Side::SELL, 5, 1, 105, OuchTif::DAY, OuchOrderType::LIMIT, StpMode::NONE, 0,
                                       ExchangeSimulator::kBackgroundFirmId, 9999},
                        1, false);
        ex.submit_enter(OuchEnterOrder{7, Side::BUY, 3, 1, 90, OuchTif::DAY, OuchOrderType::LIMIT, StpMode::NONE, 1, 1, 1},
                        2, true);
        ex.submit_enter(OuchEnterOrder{1, Side::BUY, 10, 1, 100, OuchTif::DAY, OuchOrderType::LIMIT, StpMode::NONE, 1, 1, 1},
                        3, true);
        const std::size_t before = ex.drop_copy_log().size();
        ex.submit_replace(c.req, 4, true);
        LLTS_REQUIRE(ex.drop_copy_log().size() == before + 1U);
        const auto& refusal = ex.drop_copy_log().back();
        LLTS_EXPECT_EQ(refusal.client_order_id, 1ULL);
        LLTS_EXPECT_TRUE(refusal.exec_type == ExecType::CANCEL_REJECTED);
        LLTS_EXPECT_EQ(ex.query_open_orders().orders.size(), 2U);
        const bool same = open_by_drop_copy() == std::vector<uint64_t>{7, 1};
        if (!same) {
            std::printf("  %s: the drop copy lost the original\n", c.why);
        }
        LLTS_EXPECT_TRUE(same);
        // the original still trades
        ex.submit_enter(OuchEnterOrder{91, Side::SELL, 10, 1, 100, OuchTif::DAY, OuchOrderType::LIMIT, StpMode::NONE, 0,
                                       ExchangeSimulator::kBackgroundFirmId, 9999},
                        5, false);
        LLTS_EXPECT_TRUE(ex.drop_copy_log().back().exec_type == ExecType::FILL);
        LLTS_EXPECT_EQ(ex.drop_copy_log().back().client_order_id, 1ULL);
        LLTS_EXPECT_TRUE(open_by_drop_copy() == std::vector<uint64_t>{7});
    }
}

// A NEW refused while its client order id already works at the venue says nothing about the working
// order. The drop copy names orders by that id, so a REJECTED record would close the valid original.
LLTS_TEST(RefusedDuplicateNewKeepsTheOriginalOpenInTheDropCopy) {
    struct Case {
        const char* why;
        uint32_t qty;
        bool storm;  // the venue refuses every NEW (chaos S05)
        RejectReason reason;
    };
    const Case cases[] = {
        {"duplicate id", 3, false, RejectReason::DUPLICATE_ORDER},
        {"duplicate id without quantity", 0, false, RejectReason::INVALID_QTY},
        {"duplicate id in a reject storm", 3, true, RejectReason::THROTTLED},
    };
    const auto enter = [](uint64_t id, Side side, uint32_t qty, int64_t px, uint32_t firm) {
        return OuchEnterOrder{id, side, qty, 1, px, OuchTif::DAY, OuchOrderType::LIMIT, StpMode::NONE, 1, firm, 1};
    };
    for (const Case& c : cases) {
        ExchangeSimulator ex(1);
        ex.set_record_drop_copy(true);
        std::vector<uint8_t> wire;
        ex.set_sinks([](const uint8_t*, std::size_t) {}, [&](const uint8_t* p, std::size_t n) { wire.assign(p, p + n); });
        const auto open_by_drop_copy = [&] {
            std::vector<uint64_t> open;
            for (const auto& r : ex.drop_copy_log()) {
                if (r.exec_type == ExecType::NEW_ACK) {
                    open.push_back(r.client_order_id);
                } else if (r.leaves_qty == 0 && r.exec_type != ExecType::CANCEL_REJECTED) {
                    std::erase(open, r.client_order_id);
                }
            }
            return open;
        };
        ex.submit_enter(enter(1, Side::BUY, 10, 100, 1), 1, true);
        ex.set_reject_new(c.storm);
        wire.clear();
        ex.submit_enter(enter(1, Side::BUY, c.qty, 101, 1), 2, true);
        ex.set_reject_new(false);
        // the sender still gets the refusal on its own session
        OuchOutboundDecoded r{};
        LLTS_REQUIRE(wire.size() > kSoupHeaderSize);
        LLTS_REQUIRE(OuchCodec::decode_outbound(wire.data() + kSoupHeaderSize, wire.size() - kSoupHeaderSize, r) ==
                     OuchDecodeStatus::OK);
        LLTS_REQUIRE(r.type == OuchOutboundType::REJECTED);
        LLTS_EXPECT_EQ(r.rejected.client_order_id, 1ULL);
        LLTS_EXPECT_TRUE(r.rejected.reason == c.reason);
        LLTS_EXPECT_EQ(ex.query_open_orders().orders.size(), 1U);
        const bool same = open_by_drop_copy() == std::vector<uint64_t>{1};
        if (!same) {
            std::printf("  %s: the drop copy closed the original\n", c.why);
        }
        LLTS_EXPECT_TRUE(same);
        // the original still trades, and once it is done its id is an ordinary id again
        ex.submit_enter(enter(91, Side::SELL, 10, 100, ExchangeSimulator::kBackgroundFirmId), 3, false);
        LLTS_EXPECT_TRUE(ex.drop_copy_log().back().exec_type == ExecType::FILL);
        LLTS_EXPECT_EQ(ex.drop_copy_log().back().client_order_id, 1ULL);
        const std::size_t before = ex.drop_copy_log().size();
        ex.submit_enter(enter(1, Side::BUY, 0, 100, 1), 4, true);
        LLTS_REQUIRE(ex.drop_copy_log().size() == before + 1U);
        LLTS_EXPECT_TRUE(ex.drop_copy_log().back().exec_type == ExecType::REJECTED);
    }
}

LLTS_TEST(oms_link_down_and_ack_timeout_mark_unknown) {
    PreTradeRiskConfig rcfg{};
    rcfg.trading_armed = true;
    OrderStateMachine<1024, 4096> oms(rcfg);
    LLTS_REQUIRE(oms.submit_new(11, 1, Side::BUY, 100'000, 10) == RejectReason::NONE);
    LLTS_REQUIRE(oms.submit_new(12, 1, Side::SELL, 100'010, 4) == RejectReason::NONE);
    LLTS_REQUIRE(oms.submit_new(13, 1, Side::BUY, 99'990, 6) == RejectReason::NONE);
    LLTS_EXPECT_TRUE(oms.on_accepted(OuchAccepted{1, 11, 7001, Side::BUY, 10, 1, 100'000, OuchTif::DAY, 1}));
    // ack timeout on one order
    LLTS_EXPECT_TRUE(oms.on_ack_timeout(12));
    LLTS_EXPECT_FALSE(oms.on_ack_timeout(11));  // already WORKING: not an ack timeout
    LLTS_EXPECT_EQ(oms.unknown_order_count(), 1ULL);
    // link down: every remaining non-terminal order
    LLTS_EXPECT_EQ(oms.on_link_down(), 2U);
    LLTS_EXPECT_EQ(oms.unknown_order_count(), 3ULL);
    LLTS_EXPECT_EQ(oms.pending_buy_qty(), 16);  // exposure kept
    LLTS_EXPECT_EQ(oms.pending_sell_qty(), 4);
    // late reports resolve
    LLTS_EXPECT_TRUE(oms.on_executed(OuchExecuted{2, 11, 9001, 10, 100'000, 0, 1}));
    LLTS_EXPECT_TRUE(oms.on_canceled(OuchCanceled{3, 12, 4, 0, 0, 1}));
    LLTS_EXPECT_EQ(oms.unknown_order_count(), 1ULL);
    LLTS_EXPECT_EQ(oms.net_position(), 10);
    LLTS_EXPECT_EQ(oms.pending_sell_qty(), 0);
    LLTS_EXPECT_EQ(oms.pending_buy_qty(), 6);
}

LLTS_TEST(FailSafeDefaultsStartDisarmed) {
    // RSK-07: both PreTradeRiskConfig and core::RiskConfig must default to trading_armed=false.
    PreTradeRiskConfig pcfg{};
    LLTS_EXPECT_FALSE(pcfg.trading_armed);
    OrderStateMachine<64, 256> oms;
    LLTS_EXPECT_EQ(oms.submit_new(1, 1, Side::BUY, 100'000, 10, 100'000), RejectReason::TRADING_LOCKED);
    oms.set_trading_armed(true);
    LLTS_EXPECT_EQ(oms.submit_new(1, 1, Side::BUY, 100'000, 10, 100'000), RejectReason::NONE);

    llts::core::RiskConfig rcfg{};
    LLTS_EXPECT_FALSE(rcfg.trading_armed);
    llts::core::WorstCaseRiskManager rm;
    LLTS_EXPECT_EQ(rm.check_and_reserve(Side::BUY, 100'000, 10), RejectReason::TRADING_LOCKED);
    rm.set_trading_armed(true);
    LLTS_EXPECT_EQ(rm.check_and_reserve(Side::BUY, 100'000, 10), RejectReason::NONE);
}

LLTS_TEST_MAIN()
