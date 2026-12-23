// Held-back actions (strategy/order_queue.hpp) in StrategyHost: what waits, what the newest decision
// does to it, what a report does to it, when it goes out and when it is dropped - rule by rule, then
// against an independent model on random events, with an OwnOrderBook fed by the host alongside.
#include "tests/test_framework.hpp"

#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <list>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "examples/strategies/risk_guarded.hpp"
#include "llts/backtest/multi_leg.hpp"
#include "llts/backtest/node_lockstep.hpp"
#include "llts/backtest/socket_lockstep.hpp"
#include "llts/backtest/study.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/strategy/own_order_book.hpp"
#include "llts/strategy/strategy_group.hpp"
#include "llts/strategy/strategy_host.hpp"
#include "llts/supervisor/strategy_process.hpp"

using namespace llts;
using namespace llts::strategy;
using exec::OuchInboundType;
using exec::OuchOutboundType;
using protocol::ExecType;
using protocol::OrderAction;
using protocol::RejectReason;
using protocol::Side;

namespace {

constexpr uint64_t kTtl = 10'000'000;

struct Recorder {
    QueueConfig cfg{.enabled = true, .ttl_ns = kTtl, .max_queued_new = 4};
    OwnOrderBook<> book{};
    std::vector<OrderStateEvent> events;
    std::vector<exec::OuchOutboundDecoded> reports;
    std::vector<uint64_t> submitted;
    std::vector<RejectReason> refused;

    [[nodiscard]] QueueConfig queue_config() const noexcept { return cfg; }
    void reset() noexcept { book.reset(); }
    void on_book_update(const md::TopOfBook&, int64_t, uint64_t, DecisionBatch& out) noexcept { out.count = 0; }
    void on_order_submitted(Side s, uint64_t id, int64_t px, uint32_t q) noexcept {
        submitted.push_back(id);
        LLTS_EXPECT_TRUE(book.on_order_submitted(s, id, px, q));
    }
    void on_exec_report(const exec::OuchOutboundDecoded& r) noexcept {
        reports.push_back(r);
        (void)book.on_exec_report(r);
    }
    void on_order_state(const OrderStateEvent& e) noexcept {
        events.push_back(e);
        book.on_order_state(e);
    }
    void on_decision_rejected(const StrategyDecision&, RejectReason why) noexcept { refused.push_back(why); }
};
static_assert(StrategyConcept<Recorder> && HasQueueConfig<Recorder> && StrategyHost<Recorder>::kQueue);

struct Sink {
    std::vector<protocol::OrderIntent> out;
    bool full{false};
    bool push(const protocol::OrderIntent& in) {
        if (full) {
            return false;
        }
        out.push_back(in);
        return true;
    }
};

struct Rig {
    Recorder strat;
    Sink sink;
    StrategyHost<Recorder> host;
    uint64_t now{1'000'000};

    explicit Rig(QueueConfig cfg = Recorder{}.cfg) : strat{.cfg = cfg}, host(strat, {.instrument_id = 7}, {1, 0, 0, 1}) {
        market(100, 102);
    }
    void market(int64_t bid, int64_t ask) {
        protocol::MarketBook5Snapshot s{};
        s.header.ts_ns = now;
        s.bid_levels = s.ask_levels = 1;
        s.bids[0] = {bid, 50};
        s.asks[0] = {ask, 50};
        host.observe(s);
    }
    std::size_t decide(const StrategyDecision& d) {
        DecisionBatch b{};
        b.push(d);
        return host.submit(b, ++now, sink);
    }
    uint64_t send_new(int64_t px, uint32_t qty, QueuePolicy q = QueuePolicy::STRATEGY_DEFAULT,
                      exec::OuchTif tif = kDefaultTif) {
        const std::size_t before = strat.submitted.size();
        decide({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = px, .qty = qty, .tif = tif,
                .queue = q});
        return strat.submitted.size() > before ? strat.submitted.back() : 0;
    }
    std::size_t replace(uint64_t id, int64_t px, uint32_t qty, QueuePolicy q = QueuePolicy::STRATEGY_DEFAULT,
                        exec::OuchTif tif = kDefaultTif) {
        return decide({.action = QuoteActionKind::REPLACE_ORDER, .side = Side::BUY, .orig_clord_id = id,
                       .price_ticks = px, .qty = qty, .tif = tif, .queue = q});
    }
    std::size_t cancel(uint64_t id) {
        return decide({.action = QuoteActionKind::CANCEL_ORDER, .side = Side::BUY, .orig_clord_id = id});
    }
    void report(uint64_t id, ExecType t, int64_t px = 0, int32_t last = 0, int32_t leaves = 0, uint64_t exec_id = 0,
                RejectReason why = RejectReason::NONE) {
        auto r = exec::make_exec_report(id, exec_id, t, protocol::OrderStatus::NONE, px, last, leaves, 7, 0, ++now, 0);
        r.reject_reason = static_cast<uint8_t>(why);
        host.on_report(r, sink);
    }
    uint64_t working(int64_t px, int32_t qty) {
        const uint64_t id = send_new(px, static_cast<uint32_t>(qty));
        report(id, ExecType::NEW_ACK, px, 0, qty);
        return id;
    }
    std::size_t poll() { return host.poll(++now, sink); }
    [[nodiscard]] OrderStateEvent last(std::size_t back = 0) const { return strat.events.at(strat.events.size() - 1 - back); }
    [[nodiscard]] const protocol::OrderIntent& sent() const { return sink.out.back(); }
};

bool is(const OrderStateEvent& e, OrderPhase p, OrderAction a, OrderCause c = OrderCause::NONE) {
    return e.phase == p && e.action == a && e.cause == c;
}
bool rejected(const exec::OuchOutboundDecoded& r, uint64_t id, OuchInboundType what) {
    return r.type == OuchOutboundType::REJECTED && r.rejected.client_order_id == id &&
           r.rejected.orig_msg_type == static_cast<uint8_t>(what);
}

}  // namespace

// ---- a replace waits for the one in flight ----------------------------------------------------------

LLTS_TEST(queue_keeps_only_the_newest_replace_and_sends_it_when_the_first_is_answered) {
    Rig r;
    const uint64_t a = r.working(100, 10);
    LLTS_EXPECT_EQ(r.replace(a, 101, 10), 1U);
    const uint64_t b = r.sent().client_order_id;
    LLTS_EXPECT_EQ(r.replace(a, 102, 10), 0U);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::REPLACE, OrderCause::CHANGE_IN_FLIGHT));
    LLTS_EXPECT_EQ(r.last().deadline_ns, r.now + kTtl);
    const uint64_t c = r.last().op_clord_id;
    LLTS_EXPECT_EQ(r.replace(a, 103, 12), 0U);
    LLTS_EXPECT_TRUE(is(r.last(1), OrderPhase::SUPERSEDED, OrderAction::REPLACE, OrderCause::NEWER_DECISION));
    LLTS_EXPECT_EQ(r.last(1).op_clord_id, c);
    const uint64_t d = r.last().op_clord_id;
    LLTS_EXPECT_EQ(r.poll(), 0U);  // nothing may go yet
    LLTS_EXPECT_EQ(r.sink.out.size(), 2U);

    r.report(a, ExecType::REPLACED, 101, 0, 10, b);
    LLTS_EXPECT_EQ(r.host.next_wakeup_ns(), 0U);
    LLTS_EXPECT_EQ(r.poll(), 1U);
    LLTS_EXPECT_TRUE(r.sent().client_order_id == d && r.sent().orig_client_order_id == b);
    LLTS_EXPECT_TRUE(r.sent().price_ticks == 103 && r.sent().qty == 12);
    LLTS_EXPECT_EQ(r.sent().header.ts_ns, r.now);  // released now: the wait is not latency
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::SENT, OrderAction::REPLACE));
    LLTS_EXPECT_EQ(r.host.next_wakeup_ns(), UINT64_MAX);
    LLTS_EXPECT_TRUE(r.strat.refused.empty());
    LLTS_EXPECT_EQ(r.strat.book.find(b)->target_price(), 103);
}

LLTS_TEST(queue_sends_the_waiting_replace_for_the_original_when_the_first_is_refused) {
    Rig r;
    const uint64_t a = r.working(100, 10);
    r.replace(a, 101, 10);
    const uint64_t b = r.sent().client_order_id;
    r.replace(a, 102, 10);
    r.report(a, ExecType::CANCEL_REJECTED, 0, 0, 0, b, RejectReason::RISK_LIMIT);
    LLTS_EXPECT_EQ(r.poll(), 1U);
    LLTS_EXPECT_TRUE(r.sent().orig_client_order_id == a && r.sent().price_ticks == 102);
}

LLTS_TEST(queue_saves_a_message_when_the_order_is_already_where_it_should_go) {
    Rig r;
    const uint64_t a = r.working(100, 10);
    r.replace(a, 101, 10);
    const uint64_t b = r.sent().client_order_id;
    r.replace(a, 102, 10);
    r.replace(a, 101, 10);  // changed its mind back
    r.report(a, ExecType::REPLACED, 101, 0, 10, b);
    const std::size_t reports = r.strat.reports.size();
    LLTS_EXPECT_EQ(r.poll(), 0U);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::DROPPED, OrderAction::REPLACE, OrderCause::ALREADY_AT_TARGET));
    LLTS_EXPECT_EQ(r.strat.reports.size(), reports);  // not a refusal
    LLTS_EXPECT_TRUE(!r.strat.book.find(b)->changing());
}

// ---- cancels ----------------------------------------------------------------------------------------

LLTS_TEST(queue_hands_a_cancel_behind_a_replace_to_the_core_at_once) {
    Rig r;
    const uint64_t a = r.working(100, 10);
    r.replace(a, 101, 10);
    const uint64_t b = r.sent().client_order_id;
    r.replace(a, 102, 10);
    LLTS_EXPECT_EQ(r.cancel(a), 1U);
    LLTS_EXPECT_TRUE(r.sent().action == static_cast<uint8_t>(OrderAction::CANCEL) && r.sent().client_order_id == a);
    LLTS_EXPECT_TRUE(is(r.last(1), OrderPhase::SUPERSEDED, OrderAction::REPLACE, OrderCause::CANCELED_BY_STRATEGY));
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::CANCEL, OrderCause::CHANGE_IN_FLIGHT));
    LLTS_EXPECT_EQ(r.cancel(a), 0U);       // again: ignored
    LLTS_EXPECT_EQ(r.replace(a, 99, 10), 0U);  // a cancel is never taken back
    LLTS_EXPECT_TRUE(r.strat.refused == std::vector<RejectReason>{RejectReason::THROTTLED});
    r.report(a, ExecType::REPLACED, 101, 0, 10, b);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::SENT, OrderAction::CANCEL));
    LLTS_EXPECT_EQ(r.last().clord_id, b);
    LLTS_EXPECT_EQ(r.poll(), 0U);
    r.report(b, ExecType::CANCELED, 0, 10, 0);
    LLTS_EXPECT_EQ(r.host.live_orders(), 0U);
    LLTS_EXPECT_EQ(r.strat.book.size(), 0U);
}

LLTS_TEST(queue_never_drops_a_cancel_the_ring_had_no_room_for) {
    Rig r;
    const uint64_t a = r.working(100, 10);
    r.sink.full = true;
    LLTS_EXPECT_EQ(r.cancel(a), 0U);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::CANCEL, OrderCause::RING_FULL));
    LLTS_EXPECT_EQ(r.last().deadline_ns, 0U);
    r.now += 100 * kTtl;
    r.host.purge_queue(OrderCause::TRADING_LOCKED, r.now);
    LLTS_EXPECT_EQ(r.poll(), 0U);
    r.sink.full = false;
    LLTS_EXPECT_EQ(r.poll(), 1U);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::SENT, OrderAction::CANCEL));
}

// ---- new orders ---------------------------------------------------------------------------------------

LLTS_TEST(queue_holds_new_orders_while_the_ring_is_full_and_lets_nobody_pass) {
    Rig r;
    const uint64_t live = r.working(90, 5);
    r.sink.full = true;
    const uint64_t a = r.send_new(100, 10);
    const uint64_t b = r.send_new(101, 10);
    LLTS_EXPECT_TRUE(a != 0 && b != 0);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::NEW, OrderCause::RING_FULL));
    r.replace(live, 91, 5);
    r.sink.full = false;
    const uint64_t c = r.send_new(102, 10);  // there is room again, but others were first
    const std::size_t before = r.sink.out.size();
    LLTS_EXPECT_EQ(r.poll(), 4U);
    LLTS_EXPECT_EQ(r.sink.out[before].orig_client_order_id, live);  // replaces before new orders
    LLTS_EXPECT_EQ(r.sink.out[before + 1].client_order_id, a);
    LLTS_EXPECT_EQ(r.sink.out[before + 2].client_order_id, b);
    LLTS_EXPECT_EQ(r.sink.out[before + 3].client_order_id, c);
}

LLTS_TEST(queue_changes_and_cancels_an_order_that_was_never_sent_without_a_message) {
    Rig r;
    r.sink.full = true;
    const uint64_t a = r.send_new(100, 10);
    const uint64_t b = r.send_new(100, 10);
    r.replace(a, 101, 12);
    LLTS_EXPECT_EQ(r.strat.reports.back().type, OuchOutboundType::REPLACED);
    const uint64_t a2 = r.strat.reports.back().replaced.new_client_order_id;
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::NEW, OrderCause::RING_FULL));
    LLTS_EXPECT_TRUE(r.strat.book.find(a2)->new_queued);
    LLTS_EXPECT_EQ(r.cancel(b), 0U);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::DROPPED, OrderAction::NEW, OrderCause::CANCELED_BY_STRATEGY));
    LLTS_EXPECT_EQ(r.strat.reports.back().type, OuchOutboundType::CANCELED);
    r.sink.full = false;
    LLTS_EXPECT_EQ(r.poll(), 1U);
    LLTS_EXPECT_TRUE(r.sent().client_order_id == a2 && r.sent().price_ticks == 101 && r.sent().qty == 12);
    LLTS_EXPECT_EQ(r.host.live_orders(), 1U);
}

LLTS_TEST(queue_refuses_new_orders_beyond_its_limit) {
    Rig r;
    r.sink.full = true;
    for (int i = 0; i < 4; ++i) {
        LLTS_EXPECT_TRUE(r.send_new(100, 10) != 0);
    }
    LLTS_EXPECT_EQ(r.send_new(100, 10), 0U);
    LLTS_EXPECT_TRUE(r.strat.refused == std::vector<RejectReason>{RejectReason::THROTTLED});
    LLTS_EXPECT_EQ(r.host.live_orders(), 4U);
}

LLTS_TEST(queue_forgets_a_full_ring_when_nothing_waits_any_more) {
    for (const int how : {0, 1, 2}) {
        Rig r;
        const uint64_t a = r.working(100, 10);
        const uint64_t other = r.working(90, 10);
        r.replace(other, 91, 10);
        r.sink.full = true;
        if (how == 0) {
            r.send_new(99, 10);
            r.host.purge_queue(OrderCause::TRADING_LOCKED, r.now);
        } else if (how == 1) {
            LLTS_EXPECT_EQ(r.replace(a, 101, 10, QueuePolicy::NEVER), 0U);
        } else {
            r.replace(other, 92, 10);  // waits, but for its own first replace
            const uint64_t gone = r.send_new(99, 10);
            r.cancel(gone);
        }
        r.sink.full = false;
        LLTS_EXPECT_EQ(r.replace(a, 101, 10), 1U);  // sent at once, nothing to wait for
    }
}

// ---- which decisions may wait -------------------------------------------------------------------------

LLTS_TEST(queue_policy_decides_per_decision) {
    Rig r;
    const uint64_t a = r.working(100, 10);
    r.replace(a, 101, 10);
    r.replace(a, 102, 10, QueuePolicy::NEVER);
    r.replace(a, 102, 10, QueuePolicy::STRATEGY_DEFAULT, exec::OuchTif::IOC);
    LLTS_EXPECT_TRUE((r.strat.refused == std::vector<RejectReason>{RejectReason::THROTTLED, RejectReason::THROTTLED}));
    r.replace(a, 102, 10, QueuePolicy::ALLOW, exec::OuchTif::IOC);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::REPLACE, OrderCause::CHANGE_IN_FLIGHT));

    r.sink.full = true;
    LLTS_EXPECT_EQ(r.send_new(100, 10, QueuePolicy::STRATEGY_DEFAULT, exec::OuchTif::IOC), 0U);
    r.decide({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .qty = 3,
              .order_type = exec::OuchOrderType::MARKET, .queue = QueuePolicy::ALLOW});
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::NEW, OrderCause::RING_FULL));
    r.sink.full = false;
    r.market(105, 107);
    LLTS_EXPECT_EQ(r.poll(), 1U);
    LLTS_EXPECT_EQ(r.sent().price_ticks, 107);  // MARKET: priced against the book it is sent into
}

LLTS_TEST(queue_switched_off_refuses_as_before) {
    Rig r({.enabled = false});
    const uint64_t a = r.working(100, 10);
    r.replace(a, 101, 10);
    LLTS_EXPECT_EQ(r.replace(a, 102, 10), 0U);
    LLTS_EXPECT_EQ(r.cancel(a), 0U);
    LLTS_EXPECT_TRUE((r.strat.refused == std::vector<RejectReason>{RejectReason::THROTTLED, RejectReason::THROTTLED}));
    LLTS_EXPECT_EQ(r.host.stats().queued, 0U);
}

// ---- time -----------------------------------------------------------------------------------------------

LLTS_TEST(queue_drops_what_waited_too_long) {
    Rig r;
    const uint64_t a = r.working(100, 10);
    r.replace(a, 101, 10);
    const uint64_t b = r.sent().client_order_id;
    r.replace(a, 102, 10);
    const std::size_t reports = r.strat.reports.size();
    r.now = r.host.next_wakeup_ns() - 2;
    LLTS_EXPECT_EQ(r.poll(), 0U);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::REPLACE, OrderCause::CHANGE_IN_FLIGHT));
    LLTS_EXPECT_EQ(r.poll(), 0U);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::DROPPED, OrderAction::REPLACE, OrderCause::EXPIRED));
    // No REJECTED 'U' while the first replace is on its way: it would be taken for that one's answer.
    LLTS_EXPECT_EQ(r.strat.reports.size(), reports);
    LLTS_EXPECT_EQ(r.strat.book.find(a)->flying, OrderAction::REPLACE);
    r.report(a, ExecType::REPLACED, 101, 0, 10, b);
    LLTS_EXPECT_EQ(r.poll(), 0U);

    r.sink.full = true;
    r.replace(b, 103, 10);
    const uint64_t c = r.send_new(99, 10);
    r.now += kTtl;
    r.poll();
    LLTS_EXPECT_TRUE(rejected(r.strat.reports[r.strat.reports.size() - 2], b, OuchInboundType::REPLACE_ORDER));
    LLTS_EXPECT_TRUE(rejected(r.strat.reports.back(), c, OuchInboundType::ENTER_ORDER));
    LLTS_EXPECT_EQ(r.host.stats().expired, 3U);
    LLTS_EXPECT_EQ(r.host.live_orders(), 1U);
}

LLTS_TEST(queue_restarts_the_clock_with_every_decision_and_limits_it_to_a_second) {
    Rig r({.enabled = true, .ttl_ns = 60'000'000'000});
    const uint64_t a = r.working(100, 10);
    r.replace(a, 101, 10);
    r.replace(a, 102, 10);
    LLTS_EXPECT_EQ(r.last().deadline_ns, r.now + kMaxQueueTtlNs);
    r.now += 500;
    r.replace(a, 103, 10);
    LLTS_EXPECT_EQ(r.last().deadline_ns, r.now + kMaxQueueTtlNs);
}

LLTS_TEST(queue_drops_a_price_the_market_has_left_behind) {
    Rig r({.enabled = true, .ttl_ns = kTtl, .max_drift_ticks = 3});
    const uint64_t a = r.working(100, 10);
    r.sink.full = true;
    r.replace(a, 101, 10);
    r.send_new(100, 10);
    r.sink.full = false;
    r.market(103, 105);
    LLTS_EXPECT_EQ(r.host.poll(++r.now, r.sink, true), 0U);  // stale feed: openings are held
    LLTS_EXPECT_EQ(r.poll(), 2U);  // moved by 3: still fine
    r.sink.full = true;
    r.send_new(100, 10);
    r.sink.full = false;
    r.market(107, 109);
    LLTS_EXPECT_EQ(r.poll(), 0U);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::DROPPED, OrderAction::NEW, OrderCause::PRICE_DRIFT));
}

// ---- the order changes while something waits -------------------------------------------------------------

LLTS_TEST(queue_cancels_instead_when_the_order_filled_past_the_new_total) {
    Rig r;
    const uint64_t a = r.working(100, 10);
    r.replace(a, 101, 10);
    const uint64_t b = r.sent().client_order_id;
    r.replace(a, 102, 6);
    r.report(a, ExecType::PARTIAL_FILL, 100, 4, 6);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::REPLACE, OrderCause::CHANGE_IN_FLIGHT));
    r.report(a, ExecType::PARTIAL_FILL, 100, 2, 4);
    LLTS_EXPECT_TRUE(is(r.last(1), OrderPhase::DROPPED, OrderAction::REPLACE, OrderCause::FILLED_PAST_TOTAL));
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::CANCEL, OrderCause::FILLED_PAST_TOTAL));
    LLTS_EXPECT_EQ(r.poll(), 1U);
    LLTS_EXPECT_EQ(r.sent().action, static_cast<uint8_t>(OrderAction::CANCEL));
    r.report(a, ExecType::REPLACED, 101, 0, 4, b);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::SENT, OrderAction::CANCEL));
}

LLTS_TEST(queue_answers_a_waiting_replace_once_when_the_order_ends) {
    for (const bool in_flight : {true, false}) {
        Rig r;
        const uint64_t a = r.working(100, 10);
        if (in_flight) {
            r.replace(a, 101, 10);
        } else {
            r.sink.full = true;
        }
        r.replace(a, 102, 10);
        const std::size_t before = r.strat.reports.size();
        r.report(a, ExecType::FILL, 100, 10, 0);
        LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::DROPPED, OrderAction::REPLACE, OrderCause::ORDER_DONE));
        LLTS_EXPECT_EQ(r.strat.reports.size(), before + 2);
        LLTS_EXPECT_TRUE(rejected(r.strat.reports.back(), a, OuchInboundType::REPLACE_ORDER));
        LLTS_EXPECT_EQ(r.host.next_wakeup_ns(), UINT64_MAX);
        LLTS_EXPECT_EQ(r.host.live_orders(), 0U);
        LLTS_EXPECT_EQ(r.strat.book.untracked_reports(), 0U);
    }
}

LLTS_TEST(queue_goes_on_when_the_successor_reports_before_the_replaced) {
    Rig r;
    const uint64_t a = r.working(100, 10);
    r.replace(a, 101, 10);
    const uint64_t b = r.sent().client_order_id;
    r.replace(a, 102, 10);
    r.report(b, ExecType::PARTIAL_FILL, 101, 3, 7);  // overtakes REPLACED
    r.report(a, ExecType::REPLACED, 101, 0, 10, b);
    LLTS_EXPECT_EQ(r.poll(), 1U);
    LLTS_EXPECT_TRUE(r.sent().orig_client_order_id == b && r.sent().price_ticks == 102);
}

// ---- when trading stops ------------------------------------------------------------------------------------

LLTS_TEST(queue_is_emptied_when_the_core_refuses_for_a_kill_or_a_lock) {
    for (const auto why : {RejectReason::KILL_SWITCH, RejectReason::TRADING_LOCKED}) {
        Rig r;
        const uint64_t a = r.working(100, 10);
        r.replace(a, 101, 10);
        r.replace(a, 102, 10);
        const uint64_t b = r.send_new(99, 10);
        r.report(b, ExecType::REJECTED, 0, 0, 0, 0, why);
        LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::DROPPED, OrderAction::REPLACE,
                            why == RejectReason::KILL_SWITCH ? OrderCause::KILLED : OrderCause::TRADING_LOCKED));
        LLTS_EXPECT_EQ(r.host.stats().purged, 1U);
    }
}

LLTS_TEST(queue_asks_the_new_core_to_cancel_everything_unanswered) {
    Rig r;
    const uint64_t quiet = r.working(100, 10);      // nothing open
    const uint64_t canceling = r.working(101, 10);  // cancel sent, no answer
    r.cancel(canceling);
    const uint64_t replacing = r.working(102, 10);  // replace sent, no answer
    r.replace(replacing, 103, 10);
    r.replace(replacing, 104, 10);  // waits
    const uint64_t fresh = r.send_new(99, 10);  // no answer
    r.sink.out.clear();
    r.host.on_core_changed(++r.now);
    LLTS_EXPECT_EQ(r.poll(), 3U);
    std::vector<uint64_t> ids;
    for (const auto& in : r.sink.out) {
        LLTS_EXPECT_EQ(in.action, static_cast<uint8_t>(OrderAction::CANCEL));
        ids.push_back(in.client_order_id);
    }
    LLTS_EXPECT_TRUE((ids == std::vector<uint64_t>{canceling, replacing, fresh}));
    // The new core never saw `fresh`: its refusal frees the slot.
    r.report(fresh, ExecType::REJECTED, 0, 0, 0, 0, RejectReason::UNKNOWN_ORDER);
    LLTS_EXPECT_EQ(r.host.live_orders(), 3U);
    LLTS_EXPECT_TRUE(r.strat.book.find(quiet) != nullptr && !r.strat.book.find(quiet)->changing());
}

LLTS_TEST(queue_of_a_muted_strategy_is_emptied_silently_and_its_orders_are_canceled) {
    Rig r;
    const uint64_t a = r.working(100, 10);
    r.replace(a, 101, 10);
    r.replace(a, 102, 10);
    r.sink.full = true;
    r.send_new(99, 10);
    const std::size_t told = r.strat.events.size() + r.strat.reports.size();
    r.host.set_muted(true);
    LLTS_EXPECT_EQ(r.host.live_orders(), 1U);
    LLTS_EXPECT_EQ(r.host.cancel_all(++r.now, r.sink), 0U);  // no room yet ...
    r.sink.full = false;
    LLTS_EXPECT_EQ(r.poll(), 1U);  // ... so it waits instead of being lost
    LLTS_EXPECT_EQ(r.sent().client_order_id, a);
    LLTS_EXPECT_EQ(r.strat.events.size() + r.strat.reports.size(), told);
}

LLTS_TEST(queue_of_each_group_member_is_its_own) {
    StrategyGroup<Recorder, Recorder> g{};
    GroupHost<StrategyGroup<Recorder, Recorder>> host(g, {.instrument_id = 7}, {exec::OrderIdGenerator{1, 0, 0, 1},
                                                                                exec::OrderIdGenerator{1, 1, 0, 1}});
    static_assert(decltype(host)::kQueue);
    Sink sink{.full = true};
    DecisionBatch b{};
    b.push({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = 100, .qty = 5});
    (void)host.submit<0>(b, 10, sink);
    (void)host.submit<1>(b, 11, sink);
    LLTS_EXPECT_EQ(host.stats().queued, 2U);
    host.purge_if_killed(0b10, 12);
    LLTS_EXPECT_EQ(host.live_orders(), 1U);
    sink.full = false;
    LLTS_EXPECT_EQ(host.poll(13, sink), 1U);
    LLTS_EXPECT_EQ(sink.out.back().strategy_id, 0U);
    LLTS_EXPECT_EQ(host.next_wakeup_ns(), UINT64_MAX);
}

// ---- random events against an independent model --------------------------------------------------------------

namespace {

struct Rng {
    uint64_t s;
    uint32_t below(uint32_t n) {
        uint64_t z = (s += 0x9E37'79B9'7F4A'7C15ULL);
        z = (z ^ (z >> 30U)) * 0xBF58'476D'1CE4'E5B9ULL;
        z = (z ^ (z >> 27U)) * 0x94D0'49BB'1331'11EBULL;
        return static_cast<uint32_t>((z ^ (z >> 31U)) % n);
    }
};

// The rules again, written with plain containers and nothing shared with the host.
struct Model {
    enum Kind : uint8_t { NOTHING, NEW, REPLACE, CANCEL };
    struct Change {
        uint64_t id{0};
        int64_t px{0};
        int64_t total{0};
        uint64_t deadline{0};
    };
    struct Order {
        uint64_t id{0};
        int64_t px{0};
        int64_t total{0};
        int64_t filled{0};
        bool acked{false};
        bool cancel_sent{false};
        bool flying{false};
        Change fly{};
        Kind waits{NOTHING};
        Change wait{};
    };
    struct Sent {
        Kind kind;
        uint64_t id;
        uint64_t orig;
        int64_t px;
        int64_t total;
        bool operator==(const Sent&) const = default;
    };

    std::map<int, Order> orders;  // by birth
    std::list<int> cancels, replaces, news;
    std::vector<Sent> sent;
    bool room{true};
    bool blocked{false};
    int births{0};

    bool push(Sent s) {
        if (!room) {
            blocked = true;
            return false;
        }
        sent.push_back(s);
        return true;
    }
    void leave_line(int k) {
        cancels.remove(k);
        replaces.remove(k);
        news.remove(k);
        orders.at(k).waits = NOTHING;
        unblock();
    }
    void unblock() {
        blocked = blocked && !(cancels.empty() && replaces.empty() && news.empty());
    }
    void end(int k) {
        leave_line(k);
        orders.erase(k);
    }
    int find(uint64_t id) const {
        for (const auto& [k, o] : orders) {
            if (o.id == id) {
                return k;
            }
        }
        return -1;
    }
    void decide_new(uint64_t id, int64_t px, int64_t qty, uint64_t now) {
        const bool must_wait = blocked || !news.empty();
        if (!must_wait && push({NEW, id, 0, px, qty})) {
            orders[births++] = Order{.id = id, .px = px, .total = qty};
        } else if (news.size() < 4) {
            orders[births] = Order{.id = id, .px = px, .total = qty, .waits = NEW, .wait = {id, px, qty, now + kTtl}};
            news.push_back(births++);
        }
    }
    void decide_replace(int k, uint64_t id, int64_t px, int64_t qty, uint64_t now) {
        Order& o = orders.at(k);
        if (o.cancel_sent || o.waits == CANCEL) {
            return;
        }
        const Change c{id, px, qty, now + kTtl};
        if (o.waits == NEW) {
            o.id = id;
            o.px = px;
            o.total = qty;
            o.wait = c;
        } else if (!o.flying && !blocked && push({REPLACE, id, o.id, px, qty})) {
            leave_line(k);
            o.waits = NOTHING;
            o.flying = true;
            o.fly = c;
        } else {
            if (!o.flying && o.waits == NOTHING) {
                replaces.push_back(k);
            }
            o.waits = REPLACE;
            o.wait = c;
        }
    }
    void send_cancel(int k) {
        Order& o = orders.at(k);
        if (push({CANCEL, o.id, o.id, 0, 0})) {
            o.cancel_sent = true;
        } else {
            o.waits = CANCEL;
            cancels.push_back(k);
        }
    }
    void decide_cancel(int k) {
        Order& o = orders.at(k);
        if (o.waits == NEW) {
            end(k);
            return;
        }
        if (o.cancel_sent || o.waits == CANCEL) {
            return;
        }
        leave_line(k);
        o.waits = NOTHING;
        send_cancel(k);
    }
    void answered(int k) {
        if (const Order& o = orders.at(k); o.waits == REPLACE) {
            replaces.push_back(k);
        }
    }
    void poll(uint64_t now) {
        for (int k = 0; k < births; ++k) {
            if (const auto it = orders.find(k); it != orders.end() &&
                                                (it->second.waits == NEW || it->second.waits == REPLACE) &&
                                                it->second.wait.deadline <= now) {
                give_up(k);
            }
        }
        blocked = false;
        for (int n = 0; n < 8 && !blocked; ++n) {
            if (!cancels.empty()) {
                const int k = cancels.front();
                if (push({CANCEL, orders.at(k).id, orders.at(k).id, 0, 0})) {
                    cancels.pop_front();
                    orders.at(k).waits = NOTHING;
                    orders.at(k).cancel_sent = true;
                }
            } else if (!replaces.empty()) {
                Order& o = orders.at(replaces.front());
                if (o.wait.px == o.px && o.wait.total == o.total) {
                    o.waits = NOTHING;
                    replaces.pop_front();
                } else if (push({REPLACE, o.wait.id, o.id, o.wait.px, o.wait.total})) {
                    replaces.pop_front();
                    o.waits = NOTHING;
                    o.flying = true;
                    o.fly = o.wait;
                }
            } else if (!news.empty()) {
                Order& o = orders.at(news.front());
                if (push({NEW, o.id, 0, o.px, o.total})) {
                    news.pop_front();
                    o.waits = NOTHING;
                }
            } else {
                break;
            }
        }
    }
    void give_up(int k) {
        if (orders.at(k).waits == NEW) {
            end(k);
        } else if (orders.at(k).waits == REPLACE) {
            leave_line(k);
            orders.at(k).waits = NOTHING;
        }
    }
    void purge() {
        for (int k = 0; k < births; ++k) {
            if (orders.contains(k)) {
                give_up(k);
            }
        }
    }
};

bool same(const Rig& r, const Model& m) {
    const OwnOrderBook<>& book = r.strat.book;
    if (r.host.live_orders() != m.orders.size() || book.size() != m.orders.size() || book.untracked_reports() != 0 ||
        r.sink.out.size() != m.sent.size()) {
        return false;
    }
    for (std::size_t i = m.sent.size() < 8 ? 0 : m.sent.size() - 8; i < m.sent.size(); ++i) {
        const auto& in = r.sink.out[i];
        const auto a = static_cast<OrderAction>(in.action);
        const Model::Sent got{a == OrderAction::NEW ? Model::NEW : a == OrderAction::REPLACE ? Model::REPLACE : Model::CANCEL,
                              in.client_order_id, in.orig_client_order_id, a == OrderAction::CANCEL ? 0 : in.price_ticks,
                              in.qty};
        if (!(got == m.sent[i])) {
            return false;
        }
    }
    for (const auto& [k, o] : m.orders) {
        const OwnOrderView* const v = book.find(o.id);
        if (v == nullptr || v->price_ticks != o.px || v->leaves_qty != o.total - o.filled || v->cum_qty != o.filled ||
            v->new_queued != (o.waits == Model::NEW) || v->cancel_requested() != (o.cancel_sent || o.waits == Model::CANCEL) ||
            (v->flying == OrderAction::REPLACE) != o.flying || (o.flying && v->flying_id != o.fly.id) ||
            (v->queued == OrderAction::REPLACE) != (o.waits == Model::REPLACE) ||
            (o.waits == Model::REPLACE && v->queued_id != o.wait.id)) {
            return false;
        }
    }
    return true;
}

struct Seen {
    std::size_t superseded{0}, expired{0}, purged{0}, released{0}, ring_full{0};
};

std::size_t run_random(uint64_t seed, std::size_t steps, Seen& seen) {
    Rig r;
    Model m;
    Rng g{seed};
    for (std::size_t i = 0; i < steps; ++i) {
        const auto pick = [&](auto&& ok) {
            std::vector<int> v;
            for (const auto& [k, o] : m.orders) {
                if (ok(o)) {
                    v.push_back(k);
                }
            }
            return v.empty() ? -1 : v[g.below(static_cast<uint32_t>(v.size()))];
        };
        const int64_t px = 95 + g.below(8);
        const int64_t qty = 1 + g.below(12);
        const uint32_t what = g.below(100);
        if (what < 14 && m.orders.size() < 12) {
            const std::size_t n = r.strat.submitted.size();
            const uint64_t id = r.send_new(px, static_cast<uint32_t>(qty));
            // The id is spent also when the order is refused; the model then ignores it.
            m.decide_new(r.strat.submitted.size() > n ? id : 0, px, qty, r.now);
        } else if (what < 42) {
            const int k = pick([](const Model::Order&) { return true; });
            if (k >= 0) {
                const std::size_t events = r.strat.events.size();
                const uint64_t orig = m.orders.at(k).id;
                r.replace(orig, px, static_cast<uint32_t>(qty));
                uint64_t id = 0;
                for (std::size_t e = events; e < r.strat.events.size(); ++e) {
                    if (r.strat.events[e].phase != OrderPhase::SUPERSEDED) {
                        id = r.strat.events[e].op_clord_id;
                    }
                }
                m.decide_replace(k, id, px, qty, r.now);
            }
        } else if (what < 48) {
            const int k = pick([](const Model::Order&) { return true; });
            if (k >= 0) {
                r.cancel(m.orders.at(k).id);
                m.decide_cancel(k);
            }
        } else if (what < 56) {
            m.room = !m.room;
            r.sink.full = !m.room;
            seen.ring_full += m.room ? 0U : 1U;
        } else if (what < 58) {
            r.now += g.below(static_cast<uint32_t>(kTtl));
        } else if (what < 59) {
            r.host.purge_queue(OrderCause::TRADING_LOCKED, ++r.now);
            m.purge();
        } else if (what < 75) {
            r.poll();
            m.poll(r.now);
        } else {  // the venue answers something it has seen
            const int k = pick([](const Model::Order& o) { return o.waits != Model::NEW; });
            if (k < 0) {
                continue;
            }
            Model::Order& o = m.orders.at(k);
            if (!o.acked) {
                r.report(o.id, ExecType::NEW_ACK, o.px, 0, static_cast<int32_t>(o.total - o.filled));
                o.acked = true;
            } else if (g.below(4) == 0) {
                const int64_t q = 1 + g.below(static_cast<uint32_t>(o.total - o.filled));
                const bool done = o.filled + q == o.total;
                r.report(o.id, done ? ExecType::FILL : ExecType::PARTIAL_FILL, o.px, static_cast<int32_t>(q),
                         static_cast<int32_t>(o.total - o.filled - q));
                o.filled += q;
                if (done) {
                    m.end(k);
                } else if (o.waits == Model::REPLACE && o.wait.total <= o.filled) {
                    m.leave_line(k);
                    o.waits = Model::CANCEL;
                    m.cancels.push_back(k);
                }
            } else if (o.flying) {
                const uint64_t b = o.fly.id;
                o.flying = false;
                if (o.fly.total <= o.filled) {
                    r.report(o.id, ExecType::CANCELED);
                    m.end(k);
                } else if (g.below(4) == 0) {
                    r.report(o.id, ExecType::CANCEL_REJECTED, 0, 0, 0, b, RejectReason::RISK_LIMIT);
                    m.answered(k);
                } else {
                    r.report(o.id, ExecType::REPLACED, o.fly.px, 0, static_cast<int32_t>(o.fly.total - o.filled), b);
                    o.id = b;
                    o.px = o.fly.px;
                    o.total = o.fly.total;
                    m.answered(k);
                }
            } else if (o.cancel_sent) {
                if (g.below(5) == 0) {
                    r.report(o.id, ExecType::CANCEL_REJECTED, 0, 0, 0, 0, RejectReason::UNKNOWN_ORDER);
                    o.cancel_sent = false;
                } else {
                    r.report(o.id, ExecType::CANCELED);
                    m.end(k);
                }
            }
        }
        if (!same(r, m)) {
            return i;
        }
    }
    const HostStats& s = r.host.stats();
    seen.superseded += s.superseded;
    seen.expired += s.expired;
    seen.purged += s.purged;
    seen.released += s.released;

    // Every submitted order ends exactly once, and nothing is sent for an order after its cancel.
    std::map<uint64_t, int> ends;
    std::map<uint64_t, uint64_t> was;
    for (const auto& rep : r.strat.reports) {
        const auto root = [&](uint64_t id) { return was.contains(id) ? was.at(id) : id; };
        if (rep.type == OuchOutboundType::REPLACED) {
            was[rep.replaced.new_client_order_id] = root(rep.replaced.orig_client_order_id);
        } else if (rep.type == OuchOutboundType::CANCELED) {
            ++ends[root(rep.canceled.client_order_id)];
        } else if (rep.type == OuchOutboundType::EXECUTED && rep.executed.leaves_qty == 0) {
            ++ends[root(rep.executed.client_order_id)];
        } else if (rep.type == OuchOutboundType::REJECTED &&
                   rep.rejected.orig_msg_type == static_cast<uint8_t>(OuchInboundType::ENTER_ORDER)) {
            ++ends[root(rep.rejected.client_order_id)];
        }
    }
    std::size_t ended = 0;
    for (const auto& [id, n] : ends) {
        if (n != 1) {
            return steps + 1;
        }
        ++ended;
    }
    return ended + r.host.live_orders() == r.strat.submitted.size() ? steps : steps + 2;
}

}  // namespace

LLTS_TEST(queue_matches_an_independent_model_on_random_events) {
    Seen seen{};
    for (uint64_t seed = 1; seed <= 40; ++seed) {
        LLTS_EXPECT_EQ(run_random(seed, 3'000, seen), 3'000U);
    }
    LLTS_EXPECT_TRUE(seen.superseded > 1'000);
    LLTS_EXPECT_TRUE(seen.expired > 300);
    LLTS_EXPECT_TRUE(seen.purged > 300);
    LLTS_EXPECT_TRUE(seen.released > 3'000);
}

// ---- backtests and the node ------------------------------------------------------------------------------------

namespace {

// Quotes both sides at the touch and moves the quote with every touch, also while the last change
// is still on its way: what a strategy may do once its host holds actions back.
struct EagerMaker {
    bool queue{true};
    bool twice{false};  // one tick away first: without latency, only so does anything ever wait
    OwnOrderBook<8> book{};
    uint64_t next_ns{0};
    uint64_t queued{0}, dropped{0}, refused{0};

    [[nodiscard]] QueueConfig queue_config() const noexcept { return {.enabled = queue, .ttl_ns = kTtl}; }
    void reset() noexcept { book.reset(); }
    void on_book_update(const md::TopOfBook& tob, int64_t pos, uint64_t now, DecisionBatch& out) noexcept {
        out.count = 0;
        // Without latency its own quotes move the touch at once: do not chase them forever.
        if (tob.has_both() && now >= next_ns) {
            next_ns = now + 1'000;
            side(Side::BUY, pos < 60, tob.bid_price, out);
            side(Side::SELL, pos > -60, tob.ask_price, out);
        }
    }
    void side(Side s, bool want, int64_t px, DecisionBatch& out) noexcept {
        bool have = false;
        book.for_each_order(s, leg::kCurrent, [&](const OwnOrderView& o) noexcept {
            have = true;
            if (o.cancel_requested()) {
                return true;
            }
            if (!want) {
                out.push({.action = QuoteActionKind::CANCEL_ORDER, .side = s, .orig_clord_id = o.clord_id});
            } else if (o.target_price() != px) {
                if (twice) {
                    out.push({.action = QuoteActionKind::REPLACE_ORDER, .side = s, .orig_clord_id = o.clord_id,
                              .price_ticks = s == Side::BUY ? px - 1 : px + 1,
                              .qty = static_cast<uint32_t>(o.cum_qty + 10)});
                }
                out.push({.action = QuoteActionKind::REPLACE_ORDER, .side = s, .orig_clord_id = o.clord_id,
                          .price_ticks = px, .qty = static_cast<uint32_t>(o.cum_qty + 10)});
            }
            return true;
        });
        if (!have && want) {
            out.push({.action = QuoteActionKind::NEW_ORDER, .side = s, .price_ticks = px, .qty = 10});
        }
    }
    void on_order_submitted(Side s, uint64_t id, int64_t px, uint32_t q) noexcept {
        (void)book.on_order_submitted(s, id, px, q);
    }
    void on_exec_report(const exec::OuchOutboundDecoded& r) noexcept { (void)book.on_exec_report(r); }
    void on_order_state(const OrderStateEvent& e) noexcept {
        queued += e.phase == OrderPhase::QUEUED ? 1U : 0U;
        dropped += e.phase == OrderPhase::DROPPED ? 1U : 0U;
        book.on_order_state(e);
    }
    void on_decision_rejected(const StrategyDecision&, RejectReason) noexcept { ++refused; }
};

// The wrappers keep the queue exactly when the strategy inside asks for one.
struct Plain {
    void reset() noexcept {}
    void on_book_update(const md::TopOfBook&, int64_t, uint64_t, DecisionBatch& out) noexcept { out.count = 0; }
    void on_exec_report(const exec::OuchOutboundDecoded&) noexcept {}
    void on_order_submitted(Side, uint64_t, int64_t, uint32_t) noexcept {}
};
template <typename S>
constexpr bool kLegQueue = HasQueueConfig<backtest::LegStrategy<backtest::SingleStrategyCoordinator<S>>>;
static_assert(HasQueueConfig<examples::RiskGuarded<EagerMaker>> && !HasQueueConfig<examples::RiskGuarded<Plain>>);
static_assert(kLegQueue<EagerMaker> && kLegQueue<examples::RiskGuarded<EagerMaker>> && !kLegQueue<Plain>);
static_assert(!StrategyHost<Plain>::kQueue && !GroupHost<StrategyGroup<Plain, Plain>>::kQueue);

}  // namespace

LLTS_TEST(queue_gives_the_same_fills_in_the_backtest_and_on_the_node) {
    using namespace backtest;
    const auto rec = record_synthetic_market(phase6_recording(30'000, 0x0'0EE1ULL));
    const auto pc = phase6_pipeline_config(1);
    NodeLockstepConfig nc{};
    nc.budget = pc.risk;
    const auto cl = run_closed_loop_reference(rec, pc, EagerMaker{.twice = true});
    const auto nl = run_node_lockstep(rec, EagerMaker{.twice = true}, nc);
    LLTS_REQUIRE(cl.fills.size() == nl.fills.size());
    LLTS_EXPECT_TRUE(cl.fills.size() > 100);
    for (std::size_t i = 0; i < cl.fills.size(); ++i) {
        LLTS_EXPECT_TRUE(cl.fills[i].ts_ns == nl.fills[i].ts_ns && cl.fills[i].price_ticks == nl.fills[i].price_ticks &&
                         cl.fills[i].qty == nl.fills[i].qty && cl.fills[i].side == nl.fills[i].side);
    }
    LLTS_EXPECT_EQ(nl.core_position, cl.digest.position);
    LLTS_EXPECT_EQ(nl.host.untracked_reports, 0U);
    LLTS_EXPECT_EQ(nl.strategy.book.untracked_reports(), 0U);
    LLTS_EXPECT_TRUE(nl.strategy.queued > 500);
    const auto so = run_socket_lockstep(rec, pc, EagerMaker{.twice = true});
    LLTS_EXPECT_TRUE(so.ok && so.digest.sha == cl.digest.sha);
    std::printf("  fills %zu, queued on the node %llu\n", nl.fills.size(),
                static_cast<unsigned long long>(nl.strategy.queued));
}

LLTS_TEST(queue_works_with_real_latency_and_is_replayable) {
    using namespace backtest;
    const auto rec = record_synthetic_market(phase6_recording(30'000, 0x0'0EE2ULL));
    const auto pc = phase6_pipeline_config(1);
    const auto lat = latency_measured();
    const auto run = [&](EagerMaker m) {
        using C = SingleStrategyCoordinator<EagerMaker>;
        auto bt = std::make_unique<MultiLegBacktester<C, 1>>();
        bt->reset({LegConfig{&rec, pc, lat.cfg}}, C(m));
        bt->run();
        return bt;
    };
    const auto a = run({});
    const auto b = run({});
    LLTS_EXPECT_TRUE(a->leg_digest(0).sha == b->leg_digest(0).sha);
    const EagerMaker& on = a->coordinator().strategy();
    LLTS_EXPECT_TRUE(on.queued > 100);
    LLTS_EXPECT_EQ(on.book.untracked_reports(), 0U);
    // Without the queue the same strategy is refused instead, and has to ask again.
    const auto off = run({.queue = false});
    const EagerMaker& refused = off->coordinator().strategy();
    LLTS_EXPECT_EQ(refused.queued, 0U);
    LLTS_EXPECT_TRUE(refused.refused > on.refused + 100);
    std::printf("  queued %llu, dropped %llu, refused %llu; without a queue refused %llu\n",
                static_cast<unsigned long long>(on.queued), static_cast<unsigned long long>(on.dropped),
                static_cast<unsigned long long>(on.refused), static_cast<unsigned long long>(refused.refused));
}

LLTS_TEST(queue_never_allocates) {
    struct Room {
        bool full{false};
        uint64_t n{0};
        bool push(const protocol::OrderIntent&) noexcept { return !full && ++n != 0; }
    } sink;
    EagerMaker m;
    auto host = std::make_unique<StrategyHost<EagerMaker>>(m, HostConfig{.instrument_id = 7},
                                                           exec::OrderIdGenerator{1, 0, 0, 1});
    uint64_t allocs = 1;
    {
        const memory::ScopedNoAlloc guard{false};
        protocol::MarketBook5Snapshot s{};
        s.bid_levels = s.ask_levels = 1;
        for (uint64_t i = 1; i <= 5'000; ++i) {
            s.header.ts_ns = i * 1'000;
            s.bids[0] = {static_cast<int64_t>(100 + i % 7), 10};
            s.asks[0] = {static_cast<int64_t>(110 + i % 7), 10};
            sink.full = i % 11 < 3;
            (void)host->on_snapshot(s, sink);
            (void)host->poll(s.header.ts_ns, sink);
            if (i % 97 == 0) {
                host->purge_queue(OrderCause::TRADING_LOCKED, s.header.ts_ns);
            }
        }
        allocs = guard.allocs_since_enter();
    }
    LLTS_EXPECT_EQ(allocs, 0U);
    LLTS_EXPECT_TRUE(m.queued > 100 && m.dropped > 10);
}

// The process loop of a node strategy, one step per pass.
namespace {

struct Node {
    ipc::ShmSpmcRing market;
    ipc::ShmSpscRing intents, fills;
    sup::TradingEra era{};
    bool armed{true};
    int step{0};
    int snaps{0};
    uint64_t a{0}, b{0};
    std::vector<protocol::OrderIntent> out;
    std::vector<std::size_t> sent_by_step;
    void (*script)(Node&){nullptr};

    void snap(uint8_t flags = 0) {
        protocol::MarketBook5Snapshot s{};
        s.header = protocol::make_header<protocol::MarketBook5Snapshot>(static_cast<uint64_t>(++snaps), sup::xproc_now_ns(),
                                                                        0, flags);
        s.instrument_id = 7;
        s.bid_levels = s.ask_levels = 1;
        s.bids[0] = {100, 10};
        s.asks[0] = {102, 10};
        LLTS_EXPECT_TRUE(market.publish(s));
    }
    void report(uint64_t id, ExecType t, int32_t leaves = 0, uint64_t exec_id = 0) {
        LLTS_EXPECT_TRUE(fills.try_push(
            exec::make_exec_report(id, exec_id, t, protocol::OrderStatus::NONE, 100, 0, leaves, 7, 0, 1, 0)));
    }
};

// Decides what the test put in `next`, on the next snapshot.
struct Puppet {
    static inline DecisionBatch next{};
    static inline std::vector<OrderStateEvent> events{};
    static inline std::vector<uint64_t> ids{};
    [[nodiscard]] QueueConfig queue_config() const noexcept { return {.enabled = true, .ttl_ns = kMaxQueueTtlNs}; }
    void reset() noexcept {}
    void on_book_update(const md::TopOfBook&, int64_t, uint64_t, DecisionBatch& out) noexcept {
        out = next;
        next = {};
    }
    void on_exec_report(const exec::OuchOutboundDecoded&) noexcept {}
    void on_order_submitted(Side, uint64_t id, int64_t, uint32_t) noexcept { ids.push_back(id); }
    void on_order_state(const OrderStateEvent& e) noexcept { events.push_back(e); }
};

void run_node(Node& n, void (*script)(Node&)) {
    static int serial = 0;
    const std::string base = "/llts_oq_" + std::to_string(::getpid()) + "_" + std::to_string(++serial);
    LLTS_REQUIRE(n.market.create((base + "m").c_str(), 1024, 1) && n.intents.create((base + "i").c_str(), 1024, 1) &&
                 n.fills.create((base + "f").c_str(), 1024, 1));
    Puppet::next = {};
    Puppet::events.clear();
    Puppet::ids.clear();
    n.script = script;
    sup::StrategyProcessIo io{};
    io.market = &n.market;
    io.intents = &n.intents;
    io.fills = &n.fills;
    io.host = {.instrument_id = 7};
    io.ids = {1, 0, 0, 1};
    io.node = &n;
    io.stop = [](void* p) { return static_cast<Node*>(p)->step >= 40; };
    io.heartbeat = [](void*) {};
    io.set_ready = [](void*) {};
    io.may_trade = [](void* p) { return static_cast<Node*>(p)->armed; };
    io.era = [](void* p) { return static_cast<Node*>(p)->era; };
    io.stat = [](void*, std::size_t, uint64_t) {};
    io.loop_begin = [](void* p) {
        Node& node = *static_cast<Node*>(p);
        if (++node.step <= 20) {
            node.snap();  // warm-up: the loop is ready after 20 snapshots
        } else {
            node.script(node);
        }
    };
    io.idle = [](void* p, bool) {
        Node& node = *static_cast<Node*>(p);
        protocol::OrderIntent in{};
        while (node.intents.try_pop(in)) {
            node.out.push_back(in);
        }
        node.sent_by_step.push_back(node.out.size());
    };
    LLTS_EXPECT_EQ(sup::run_hosted_strategy(io, Puppet{}), 0);
    for (const char* k : {"m", "i", "f"}) {
        ipc::ShmRegion::unlink((base + k).c_str());
    }
}

// Steps 22-25: a working order whose first replace is out and whose second waits.
void one_waiting_replace(Node& n) {
    const auto change = [&](int64_t px) {
        Puppet::next.push({.action = QuoteActionKind::REPLACE_ORDER, .side = Side::BUY, .orig_clord_id = n.a,
                           .price_ticks = px, .qty = 10});
        n.snap();
    };
    if (n.step == 22) {
        Puppet::next.push({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = 100, .qty = 10});
        n.snap();
    } else if (n.step == 23) {
        n.a = Puppet::ids.at(0);
        n.report(n.a, ExecType::NEW_ACK, 10);
        change(99);
    } else if (n.step == 24) {
        n.b = n.out.at(1).client_order_id;
        change(98);
    }
}

}  // namespace

LLTS_TEST(queue_in_the_node_loop_goes_out_with_the_answer_but_not_on_a_stale_feed) {
    auto n = std::make_unique<Node>();
    run_node(*n, [](Node& s) {
        one_waiting_replace(s);
        if (s.step == 28) {
            s.snap(protocol::FLAG_STALE);
            s.report(s.a, ExecType::REPLACED, 10, s.b);
        } else if (s.step == 32) {
            s.snap();
        }
    });
    LLTS_REQUIRE(n->out.size() == 3U);
    LLTS_EXPECT_TRUE(n->out[2].orig_client_order_id == n->b && n->out[2].price_ticks == 98);
    LLTS_EXPECT_EQ(n->sent_by_step[30], 2U);  // step 31: held back
    LLTS_EXPECT_EQ(n->sent_by_step[31], 3U);  // step 32: the feed is back
}

LLTS_TEST(queue_in_the_node_loop_is_emptied_when_the_conditions_change) {
    struct Case {
        void (*change)(Node&);
        OrderCause cause;
        std::size_t intents;  // sent after it
    };
    const Case cases[] = {
        {[](Node& s) { s.armed = false; }, OrderCause::TRADING_LOCKED, 0},
        {[](Node& s) { ++s.era.arms; }, OrderCause::TRADING_LOCKED, 0},  // off and on between two passes
        {[](Node& s) { ++s.era.session_drops; }, OrderCause::SESSION_DROPPED, 0},
        {[](Node& s) { s.era.killed_mask = 1; }, OrderCause::KILLED, 0},
        {[](Node& s) { ++s.era.core_epoch; }, OrderCause::CORE_CHANGED, 1},  // the open order is canceled
    };
    for (const Case& c : cases) {
        auto n = std::make_unique<Node>();
        static void (*change)(Node&);
        static OrderCause seen;
        change = c.change;
        seen = OrderCause::NONE;
        run_node(*n, [](Node& s) {
            one_waiting_replace(s);
            if (s.step == 28) {
                change(s);
            } else if (s.step == 29) {
                for (const auto& e : Puppet::events) {
                    seen = e.phase == OrderPhase::DROPPED ? e.cause : seen;
                }
            } else if (s.step == 30) {
                s.report(s.a, ExecType::REPLACED, 10, s.b);
            }
        });
        LLTS_EXPECT_TRUE(seen == c.cause);
        LLTS_EXPECT_EQ(n->out.size(), 2U + c.intents);
        if (c.intents != 0) {
            LLTS_EXPECT_EQ(n->out.back().action, static_cast<uint8_t>(OrderAction::CANCEL));
        }
    }
}

LLTS_TEST_MAIN()
