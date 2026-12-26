// Held-back actions (strategy/order_queue.hpp) in StrategyHost: what waits, what the newest decision
// does to it, what a report does to it, when it goes out and when it is dropped - rule by rule, then
// against an independent model on random events, with an OwnOrderBook fed by the host alongside.
#include "tests/test_framework.hpp"

#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <list>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <utility>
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

    explicit Rig(QueueConfig cfg = Recorder{}.cfg, uint64_t per_sec = 0, uint64_t burst = 0)
        : strat{.cfg = cfg},
          host(strat, {.instrument_id = 7, .max_msgs_per_sec = per_sec, .burst = burst}, {1, 0, 0, 1}) {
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
    // The core refuses what it just read: over its rate limit until `retry`.
    void too_early(uint64_t id, uint64_t retry, uint64_t successor = 0) {
        auto r = exec::make_exec_report(id, successor, successor != 0 ? ExecType::CANCEL_REJECTED : ExecType::REJECTED,
                                        protocol::OrderStatus::NONE, 0, 0, 0, 7, 0, ++now, 0);
        r.reject_reason = static_cast<uint8_t>(RejectReason::THROTTLED);
        r.last_price_ticks = static_cast<int64_t>(retry);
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

// ---- a strategy for the backtests ----------------------------------------------------------------------------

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

// ---- the message rate ------------------------------------------------------------------------------------------

namespace {
constexpr uint64_t kPerSec = 1'000;  // one message per ms
constexpr uint64_t kMs = 1'000'000;
}  // namespace

LLTS_TEST(queue_waits_for_the_next_token_and_not_longer) {
    Rig r({.enabled = true, .ttl_ns = 100 * kMs, .max_queued_new = 4}, kPerSec, 2);
    const uint64_t a = r.working(100, 10);
    const uint64_t t0 = r.now;  // roughly: the first token was taken within the last few ns
    const uint64_t b = r.send_new(101, 10);  // the burst is used up
    LLTS_EXPECT_EQ(r.sink.out.size(), 2U);
    const uint64_t c = r.send_new(102, 10);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::NEW, OrderCause::RATE_LIMIT));
    r.replace(a, 99, 10);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::REPLACE, OrderCause::RATE_LIMIT));
    LLTS_EXPECT_EQ(r.cancel(b), 1U);  // cancels are free
    const uint64_t first = r.host.next_wakeup_ns();
    LLTS_EXPECT_TRUE(first > r.now && first <= t0 + kMs);
    LLTS_EXPECT_EQ(r.host.poll(first - 1, r.sink), 0U);
    LLTS_EXPECT_EQ(r.host.poll(first, r.sink), 1U);
    LLTS_EXPECT_EQ(r.sent().orig_client_order_id, a);  // the replace first, though it came later
    const uint64_t second = r.host.next_wakeup_ns();
    LLTS_EXPECT_EQ(second, first + kMs);
    LLTS_EXPECT_EQ(r.host.poll(second - 1, r.sink), 0U);
    LLTS_EXPECT_EQ(r.host.poll(second, r.sink), 1U);
    LLTS_EXPECT_EQ(r.sent().client_order_id, c);
    LLTS_EXPECT_TRUE(r.strat.refused.empty());
}

LLTS_TEST(queue_takes_back_what_the_core_refused_as_too_early_in_the_old_order) {
    Rig r;  // the host itself knows of no limit
    const uint64_t w = r.working(90, 10);
    const uint64_t a = r.send_new(100, 10);
    const uint64_t b = r.send_new(101, 10);
    r.replace(w, 91, 10);
    const uint64_t w2 = r.sent().client_order_id;
    const std::size_t reports = r.strat.reports.size();
    const uint64_t retry = r.now + kMs;
    r.too_early(a, retry);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::NEW, OrderCause::CORE_THROTTLED));
    const uint64_t c = r.send_new(102, 10);  // comes after them all
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::NEW, OrderCause::RATE_LIMIT));
    r.too_early(b, retry);
    r.too_early(w, retry, w2);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::REPLACE, OrderCause::CORE_THROTTLED));
    LLTS_EXPECT_EQ(r.strat.reports.size(), reports);  // no refusal for the strategy
    LLTS_EXPECT_EQ(r.host.next_wakeup_ns(), retry);
    LLTS_EXPECT_EQ(r.host.poll(retry - 1, r.sink), 0U);
    const std::size_t before = r.sink.out.size();
    LLTS_EXPECT_EQ(r.host.poll(retry, r.sink), 4U);
    LLTS_REQUIRE(r.sink.out.size() == before + 4);
    const uint64_t want[] = {w2, a, b, c};  // the same ids
    for (std::size_t i = 0; i < 4; ++i) {
        LLTS_EXPECT_EQ(r.sink.out[before + i].client_order_id, want[i]);
    }
    LLTS_EXPECT_EQ(r.host.stats().bounced, 3U);
}

LLTS_TEST(queue_never_sends_again_what_the_venue_throttled) {
    Rig r;
    const uint64_t a = r.send_new(100, 10);
    r.report(a, ExecType::REJECTED, 0, 0, 0, 0, RejectReason::THROTTLED);  // no time given: the id is spent
    LLTS_EXPECT_TRUE(rejected(r.strat.reports.back(), a, OuchInboundType::ENTER_ORDER));
    LLTS_EXPECT_EQ(r.host.live_orders(), 0U);
    const uint64_t b = r.working(100, 10);
    r.replace(b, 101, 10);
    r.report(b, ExecType::CANCEL_REJECTED, 0, 0, 0, r.sent().client_order_id, RejectReason::THROTTLED);
    LLTS_EXPECT_TRUE(rejected(r.strat.reports.back(), b, OuchInboundType::REPLACE_ORDER));
    LLTS_EXPECT_EQ(r.host.next_wakeup_ns(), UINT64_MAX);
    LLTS_EXPECT_EQ(r.host.stats().bounced, 0U);
}

LLTS_TEST(queue_does_not_take_back_what_is_no_longer_wanted) {
    // canceled since, emptied since (even if trading is on again), or never allowed to wait
    for (const int why : {0, 1, 2}) {
        Rig r;
        const uint64_t a = r.send_new(100, 10, why == 2 ? QueuePolicy::NEVER : QueuePolicy::STRATEGY_DEFAULT);
        if (why == 0) {
            r.cancel(a);
        } else if (why == 1) {
            r.host.purge_queue(OrderCause::TRADING_LOCKED, r.now);
        }
        r.too_early(a, r.now + kMs);
        LLTS_EXPECT_TRUE(rejected(r.strat.reports.back(), a, OuchInboundType::ENTER_ORDER));
        LLTS_EXPECT_EQ(r.host.live_orders(), 0U);
    }
}

LLTS_TEST(queue_prefers_the_newer_replace_over_the_one_that_came_back) {
    Rig r;
    const uint64_t a = r.working(100, 10);
    const uint64_t other = r.working(90, 10);
    r.replace(a, 101, 10);
    const uint64_t b = r.sent().client_order_id;
    r.replace(other, 91, 10);
    const uint64_t o2 = r.sent().client_order_id;
    r.replace(a, 102, 10);
    const uint64_t c = r.last().op_clord_id;
    const uint64_t retry = r.now + kMs;
    r.too_early(other, retry, o2);
    r.too_early(a, retry, b);
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::SUPERSEDED, OrderAction::REPLACE, OrderCause::NEWER_DECISION));
    LLTS_EXPECT_EQ(r.last().op_clord_id, b);
    LLTS_EXPECT_EQ(r.strat.book.find(a)->target_price(), 102);
    LLTS_EXPECT_EQ(r.host.poll(retry, r.sink), 2U);
    LLTS_EXPECT_EQ(r.sink.out[r.sink.out.size() - 2].client_order_id, c);  // in the place of the older one
    LLTS_EXPECT_EQ(r.sent().client_order_id, o2);
}

LLTS_TEST(queue_merges_a_waiting_replace_into_the_new_order_that_came_back) {
    Rig r({.enabled = true, .ttl_ns = 100 * kMs, .max_queued_new = 4}, kPerSec, 1);
    const uint64_t a = r.send_new(100, 10);
    r.replace(a, 101, 12);  // no token left
    LLTS_EXPECT_TRUE(is(r.last(), OrderPhase::QUEUED, OrderAction::REPLACE, OrderCause::RATE_LIMIT));
    const uint64_t b = r.last().op_clord_id;
    const uint64_t retry = r.now + 2 * kMs;
    r.too_early(a, retry);
    LLTS_EXPECT_EQ(r.strat.reports.back().type, OuchOutboundType::REPLACED);
    LLTS_EXPECT_TRUE(r.strat.book.find(b)->new_queued && !r.strat.book.find(b)->changing());
    LLTS_EXPECT_EQ(r.host.poll(retry, r.sink), 1U);
    LLTS_EXPECT_EQ(r.sent().action, static_cast<uint8_t>(OrderAction::NEW));  // the core never knew `a`
    LLTS_EXPECT_TRUE(r.sent().client_order_id == b && r.sent().price_ticks == 101 && r.sent().qty == 12);

    // With the replace already sent, the core refuses both: the order is over.
    Rig s;
    const uint64_t c = s.send_new(100, 10);
    s.replace(c, 101, 10);
    s.too_early(c, s.now + kMs);
    LLTS_EXPECT_EQ(s.host.live_orders(), 0U);
    LLTS_EXPECT_EQ(s.strat.book.size(), 0U);
}

LLTS_TEST(queue_counts_as_the_core_says_after_a_bounce) {
    Rig r({.enabled = true, .ttl_ns = 100 * kMs, .max_queued_new = 4}, kPerSec, 10);  // we think: plenty left
    const uint64_t a = r.send_new(100, 10);
    const uint64_t b = r.send_new(100, 10);
    const uint64_t retry = r.now + kMs / 2;
    r.too_early(a, retry);
    r.too_early(b, retry);
    LLTS_EXPECT_EQ(r.host.poll(retry, r.sink), 1U);  // the core has one token then, not nine
    LLTS_EXPECT_EQ(r.host.next_wakeup_ns(), retry + kMs);
}

LLTS_TEST(queue_and_the_real_core_agree_on_the_rate) {
    using namespace backtest;
    auto pc = phase6_pipeline_config(1);
    pc.risk.max_msgs_per_sec = 2'000;
    pc.risk.burst = 3;
    const auto rec = record_synthetic_market(phase6_recording(20'000, 0x0'0EE3ULL));
    NodeLockstepConfig nc{};
    nc.budget = pc.risk;
    const auto nl = run_node_lockstep(rec, EagerMaker{}, nc);
    LLTS_EXPECT_TRUE(nl.host.queued > 200);
    LLTS_EXPECT_EQ(nl.core_rejects, 0U);
    LLTS_EXPECT_EQ(nl.host.bounced, 0U);
    const auto cl = run_closed_loop_reference(rec, pc, EagerMaker{});
    LLTS_REQUIRE(cl.fills.size() == nl.fills.size());
    LLTS_EXPECT_TRUE(cl.fills.size() > 50);
    for (std::size_t i = 0; i < cl.fills.size(); ++i) {
        LLTS_EXPECT_TRUE(cl.fills[i].ts_ns == nl.fills[i].ts_ns && cl.fills[i].price_ticks == nl.fills[i].price_ticks);
    }
    std::printf("  %zu fills, queued %llu, released %llu, expired %llu\n", nl.fills.size(),
                static_cast<unsigned long long>(nl.host.queued), static_cast<unsigned long long>(nl.host.released),
                static_cast<unsigned long long>(nl.host.expired));

    // A host that does not know the rate is refused, waits as long as the core says, and in the end
    // trades the same.
    nc.host_knows_rate = false;
    const auto blind = run_node_lockstep(rec, EagerMaker{}, nc);
    LLTS_EXPECT_TRUE(blind.host.bounced > 200);
    LLTS_EXPECT_EQ(blind.host.bounced, blind.core_rejects);
    LLTS_EXPECT_EQ(blind.strategy.book.untracked_reports(), 0U);
    LLTS_EXPECT_EQ(blind.venue_frames, nl.venue_frames);
    LLTS_REQUIRE(blind.fills.size() == nl.fills.size());
    for (std::size_t i = 0; i < nl.fills.size(); ++i) {
        LLTS_EXPECT_TRUE(blind.fills[i].ts_ns == nl.fills[i].ts_ns &&
                         blind.fills[i].price_ticks == nl.fills[i].price_ticks &&
                         blind.fills[i].qty == nl.fills[i].qty && blind.fills[i].side == nl.fills[i].side);
    }
    std::printf("  without knowing the rate: %llu came back from the core\n",
                static_cast<unsigned long long>(blind.host.bounced));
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
        uint64_t turn{0};  // smaller goes first; 0 = not yet given
    };
    struct Order {
        uint64_t id{0};
        int64_t px{0};
        int64_t total{0};
        int64_t filled{0};
        bool acked{false};
        bool cancel_sent{false};
        bool flying{false};
        bool returnable{false};  // the last NEW / REPLACE sent may still come back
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
    // Rate limit as "theoretical arrival time" (GCRA), not as a bucket.
    uint64_t gap{0}, burst{0}, tat{0}, held_until{0};
    uint64_t turns{0};

    uint64_t from() const {
        const uint64_t slack = burst == 0 ? 0 : (burst - 1) * gap;
        return std::max(held_until, tat > slack ? tat - slack : 0);
    }
    bool scarce() const { return gap != 0 || held_until != 0; }
    void spend(uint64_t now) { tat = std::max(tat, now) + gap; }
    void join(std::list<int>& line, int k) {
        Change& c = orders.at(k).wait;
        if (c.turn == 0) {
            c.turn = ++turns;
        }
        line.push_back(k);
        line.sort([this](int a, int b) { return orders.at(a).wait.turn < orders.at(b).wait.turn; });
    }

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
        const bool must_wait = blocked || !news.empty() || from() > now || (scarce() && !replaces.empty());
        const Change c{id, px, qty, now + kTtl};
        if (!must_wait && push({NEW, id, 0, px, qty})) {
            spend(now);
            orders[births++] = Order{.id = id, .px = px, .total = qty, .returnable = true, .fly = c};
            orders.at(births - 1).fly.turn = ++turns;
        } else if (news.size() < 4) {
            orders[births] = Order{.id = id, .px = px, .total = qty, .waits = NEW, .wait = c};
            join(news, births++);
        }
    }
    void decide_replace(int k, uint64_t id, int64_t px, int64_t qty, uint64_t now) {
        Order& o = orders.at(k);
        if (o.cancel_sent || o.waits == CANCEL) {
            return;
        }
        Change c{id, px, qty, now + kTtl};
        const bool others = replaces.size() > (o.waits == REPLACE ? 1U : 0U);
        if (o.waits == NEW) {
            c.turn = o.wait.turn;
            o.id = id;
            o.px = px;
            o.total = qty;
            o.wait = c;
        } else if (!o.flying && !blocked && from() <= now && !(scarce() && others) &&
                   push({REPLACE, id, o.id, px, qty})) {
            leave_line(k);
            spend(now);
            o.flying = o.returnable = true;
            o.fly = c;
            o.fly.turn = ++turns;
        } else {
            const bool stays = o.waits == REPLACE;
            c.turn = stays ? o.wait.turn : 0;
            o.waits = REPLACE;
            o.wait = c;
            if (!o.flying && !stays) {
                join(replaces, k);
            }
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
            join(replaces, k);
        }
    }
    void enough(int k) {  // filled at least what the waiting replace asks for
        Order& o = orders.at(k);
        if (o.waits == REPLACE && o.wait.total <= o.filled) {
            leave_line(k);
            o.waits = CANCEL;
            cancels.push_back(k);
        }
    }
    // The core returned the last NEW / REPLACE of order k. False: it counts as refused.
    bool came_back(int k, uint64_t retry) {
        if (retry > held_until) {
            held_until = retry;
            if (gap != 0) {
                tat = retry + (burst - 1) * gap;
            }
        }
        Order& o = orders.at(k);
        const bool replace = o.acked;
        const bool back = o.returnable && !o.cancel_sent && o.waits != CANCEL && o.flying == replace;
        if (!back) {
            return false;
        }
        o.returnable = false;
        o.flying = false;
        if (o.waits == REPLACE) {
            leave_line(k);
            o.waits = replace ? REPLACE : NEW;
            o.wait.turn = o.fly.turn;
            if (!replace) {  // both become one waiting NEW
                o.id = o.wait.id;
                o.px = o.wait.px;
                o.total = o.wait.total;
            }
        } else {
            o.waits = replace ? REPLACE : NEW;
            o.wait = o.fly;
            join(replace ? replaces : news, k);
            if (replace) {
                enough(k);
            }
            return true;
        }
        join(replace ? replaces : news, k);
        return true;
    }
    void poll(uint64_t now) {
        for (int k = 0; k < births; ++k) {
            if (const auto it = orders.find(k); it != orders.end() &&
                                                (it->second.waits == NEW || it->second.waits == REPLACE) &&
                                                it->second.wait.deadline <= now) {
                give_up(k);
            }
        }
        // Asleep until the first thing to do: a full ring is not noticed before.
        uint64_t next = UINT64_MAX;
        for (const auto& [k, o] : orders) {
            next = o.waits == NEW || o.waits == REPLACE ? std::min(next, o.wait.deadline) : next;
        }
        if (!cancels.empty()) {
            next = 0;
        } else if (!replaces.empty() || !news.empty()) {
            next = std::min(next, from());
        }
        if (now < next) {
            return;
        }
        blocked = false;
        for (int n = 0; n < 8 && !blocked; ++n) {
            if (cancels.empty() && from() > now) {
                break;
            }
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
                    spend(now);
                    o.waits = NOTHING;
                    o.flying = o.returnable = true;
                    o.fly = o.wait;
                }
            } else if (!news.empty()) {
                Order& o = orders.at(news.front());
                if (push({NEW, o.id, 0, o.px, o.total})) {
                    news.pop_front();
                    spend(now);
                    o.waits = NOTHING;
                    o.returnable = true;
                    o.fly = o.wait;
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
                orders.at(k).returnable = false;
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
    int64_t qty = 0;
    for (const auto& [k, o] : m.orders) {  // each price the order may end up at
        qty += o.total - o.filled + (o.flying ? std::max<int64_t>(o.fly.total - o.filled, 0) : 0) +
               (o.waits == Model::REPLACE ? std::max<int64_t>(o.wait.total - o.filled, 0) : 0);
    }
    if (book.total(Side::BUY, leg::kAll).qty != qty) {
        return false;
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
    std::size_t superseded{0}, expired{0}, purged{0}, released{0}, bounced{0}, ring_full{0};
};

std::size_t run_random(uint64_t seed, std::size_t steps, uint64_t per_sec, uint64_t burst, Seen& seen) {
    Rig r(Recorder{}.cfg, per_sec, burst);
    Model m;
    m.gap = per_sec == 0 ? 0 : 1'000'000'000 / per_sec;
    m.burst = burst;
    const bool bounces = burst != 0;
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
            if (bounces && (o.flying || !o.acked) && g.below(4) == 0) {
                const uint64_t retry = r.now + 1 + g.below(2'000'000);
                const bool replace = o.acked;
                r.too_early(o.id, retry, replace ? o.fly.id : 0);
                if (!m.came_back(k, retry)) {
                    if (replace) {
                        o.flying = false;
                        m.answered(k);
                    } else {
                        m.end(k);
                    }
                }
            } else if (!o.acked) {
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
                } else {
                    m.enough(k);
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
    seen.bounced += s.bounced;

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
        LLTS_EXPECT_EQ(run_random(seed, 3'000, 0, 0, seen), 3'000U);
    }
    LLTS_EXPECT_EQ(seen.bounced, 0U);
    LLTS_EXPECT_TRUE(seen.superseded > 1'000);
    LLTS_EXPECT_TRUE(seen.expired > 300);
    LLTS_EXPECT_TRUE(seen.purged > 300);
    LLTS_EXPECT_TRUE(seen.released > 3'000);
}

LLTS_TEST(queue_matches_the_model_with_a_rate_limit_and_bounces) {
    for (const uint64_t per_sec : {uint64_t{0}, uint64_t{100'000}, uint64_t{2'000'000}}) {
        Seen seen{};
        for (uint64_t seed = 1; seed <= 30; ++seed) {
            LLTS_EXPECT_EQ(run_random(1'000 + seed, 3'000, per_sec, 1 + seed % 5, seen), 3'000U);
        }
        std::printf("  %7llu/s: bounced %zu, superseded %zu, released %zu, expired %zu\n",
                    static_cast<unsigned long long>(per_sec), seen.bounced, seen.superseded, seen.released, seen.expired);
        LLTS_EXPECT_TRUE(seen.bounced > 100 && seen.superseded > 100 && seen.released > 300 && seen.expired > 100);
    }
}

// ---- backtests and the node ------------------------------------------------------------------------------------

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
    bool market_down{false};
    int step{0};
    int snaps{0};
    int pauses{0};
    uint64_t a{0}, b{0};
    std::vector<protocol::OrderIntent> out;
    std::vector<std::size_t> sent_by_step;
    std::vector<std::pair<int, uint64_t>> waiting;  // published: step, number
    void (*script)(Node&){nullptr};

    void snap(uint8_t flags = 0, uint64_t ahead_ns = 0) {
        protocol::MarketBook5Snapshot s{};
        s.header = protocol::make_header<protocol::MarketBook5Snapshot>(static_cast<uint64_t>(++snaps),
                                                                        sup::xproc_now_ns() + ahead_ns, 0, flags);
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

// Notes what the timer shows it.
struct Clockwork {
    static inline std::vector<std::pair<int, bool>> timers{};  // step, had a price
    static inline const Node* node{nullptr};
    void reset() noexcept {}
    void on_book_update(const md::TopOfBook&, int64_t, uint64_t, DecisionBatch&) noexcept {}
    void on_exec_report(const exec::OuchOutboundDecoded&) noexcept {}
    void on_order_submitted(Side, uint64_t, int64_t, uint32_t) noexcept {}
    void on_timer(const md::TopOfBook& tob, int64_t, uint64_t, DecisionBatch&) noexcept {
        timers.emplace_back(node->step, tob.has_both() || tob.has_bid() || tob.has_ask());
    }
};

template <class S = Puppet>
void run_node(Node& n, void (*script)(Node&), uint64_t pause_limit_ns = 0) {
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
    io.host = {.instrument_id = 7, .timer_interval_ns = 0};
    io.market_down = [](void* p) { return static_cast<Node*>(p)->market_down; };
    io.ids = {1, 0, 0, 1};
    io.node = &n;
    io.stop = [](void* p) { return static_cast<Node*>(p)->step >= 40; };
    io.heartbeat = [](void*) {};
    io.set_ready = [](void*) {};
    io.may_trade = [](void* p) { return static_cast<Node*>(p)->armed; };
    io.era = [](void* p) { return static_cast<Node*>(p)->era; };
    io.stat = [](void*, std::size_t, uint64_t) {};
    io.orders_waiting = [](void* p, uint64_t w) {
        Node& node = *static_cast<Node*>(p);
        node.waiting.emplace_back(node.step, w);
    };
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
    io.pause_limit_ns = pause_limit_ns;
    io.paused = [](void* p, uint64_t) { ++static_cast<Node*>(p)->pauses; };
    LLTS_EXPECT_EQ(sup::run_hosted_strategy(io, S{}), 0);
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

namespace {

struct TimedPuppet : Puppet {
    static inline DecisionBatch on_time{};
    static inline int downs{0};
    void on_timer(const md::TopOfBook&, int64_t, uint64_t, DecisionBatch& out) noexcept {
        out = on_time;
        on_time = {};
    }
    void on_market_down(uint64_t, DecisionBatch&) noexcept { ++downs; }
};

constexpr uint64_t kPauseLimit = 100'000'000ULL;

}  // namespace

// The process is stopped with a snapshot in its ring. That one is not used, the strategy is told, and what it
// opens by its timer meanwhile carries a time the core refuses; a cancel does not. New data ends it.
LLTS_TEST(node_loop_that_stood_still_waits_for_market_data_received_afterwards) {
    auto n = std::make_unique<Node>();
    TimedPuppet::on_time = {};
    TimedPuppet::downs = 0;
    static uint64_t resumed;
    static int downs_before, downs_after;
    run_node<TimedPuppet>(*n, [](Node& s) {
        const auto open = [](DecisionBatch& b, int64_t px) {
            b.push({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = px, .qty = 10});
        };
        if (s.step == 22) {
            open(Puppet::next, 100);
            s.snap();
        } else if (s.step == 23) {
            s.a = Puppet::ids.at(0);
            s.report(s.a, ExecType::NEW_ACK, 10);
        } else if (s.step == 25) {
            downs_before = TimedPuppet::downs;
            open(Puppet::next, 99);  // on the next snapshot
            s.snap();
            std::this_thread::sleep_for(std::chrono::nanoseconds(kPauseLimit * 3 / 2));
            resumed = sup::xproc_now_ns();
        } else if (s.step == 28) {
            downs_after = TimedPuppet::downs;
            open(TimedPuppet::on_time, 98);
            TimedPuppet::on_time.push({.action = QuoteActionKind::CANCEL_ORDER, .side = Side::BUY, .orig_clord_id = s.a});
        } else if (s.step == 32) {
            s.snap();
        }
    }, kPauseLimit);
    LLTS_EXPECT_EQ(n->pauses, 1);
    LLTS_EXPECT_EQ(downs_after, downs_before + 1);
    LLTS_REQUIRE(n->out.size() == 4U);
    LLTS_EXPECT_EQ(n->sent_by_step[26], 1U);  // step 27: nothing on the snapshot from before
    std::size_t opened = 0, canceled = 0;
    for (std::size_t i = 1; i < 3; ++i) {
        const auto& o = n->out[i];
        if (o.action == static_cast<uint8_t>(protocol::OrderAction::CANCEL)) {
            ++canceled;
            LLTS_EXPECT_GE(o.header.ts_ns, resumed);
        } else {
            ++opened;
            LLTS_EXPECT_EQ(o.price_ticks, 98);
            LLTS_EXPECT_LT(o.header.ts_ns, sup::xproc_now_ns() - kPauseLimit);
            LLTS_EXPECT_LT(o.header.ts_ns, resumed);
        }
    }
    LLTS_EXPECT_EQ(opened, 1U);
    LLTS_EXPECT_EQ(canceled, 1U);
    LLTS_EXPECT_EQ(n->sent_by_step[30], 3U);
    LLTS_EXPECT_EQ(n->sent_by_step[31], 4U);  // step 32
    LLTS_EXPECT_EQ(n->out[3].price_ticks, 99);
    LLTS_EXPECT_GE(n->out[3].header.ts_ns, resumed);
}

// Market data with a time ahead of the clock does not show that it was received after the pause.
LLTS_TEST(node_loop_does_not_use_market_data_with_a_time_ahead) {
    auto n = std::make_unique<Node>();
    run_node(*n, [](Node& s) {
        const auto open = [](int64_t px) {
            Puppet::next.push({.action = QuoteActionKind::NEW_ORDER, .side = Side::BUY, .price_ticks = px, .qty = 10});
        };
        if (s.step == 25) {
            std::this_thread::sleep_for(std::chrono::nanoseconds(kPauseLimit * 3 / 2));
        } else if (s.step == 28) {
            open(99);  // on the next snapshot
            s.snap(0, 3'600'000'000'000ULL);
        } else if (s.step == 32) {
            s.snap();
        }
    }, kPauseLimit);
    LLTS_EXPECT_EQ(n->pauses, 1);
    LLTS_EXPECT_EQ(n->sent_by_step[30], 0U);
    LLTS_EXPECT_EQ(n->sent_by_step[31], 1U);  // step 32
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

LLTS_TEST(node_loop_publishes_how_many_orders_wait) {
    auto n = std::make_unique<Node>();
    run_node(*n, [](Node& s) {
        one_waiting_replace(s);
        if (s.step == 26 || s.step == 29) {
            std::this_thread::sleep_for(std::chrono::milliseconds(2));  // published every 1 ms: due in this pass
        } else if (s.step == 28) {
            ++s.era.session_drops;
        }
    });
    const auto at = [&](int step) {
        for (const auto& [published_in, number] : n->waiting) {
            if (published_in == step) {
                return static_cast<int64_t>(number);
            }
        }
        return int64_t{-1};
    };
    LLTS_EXPECT_EQ(at(0), 0);   // before the first pass: what a process before this one left is gone
    LLTS_EXPECT_EQ(at(26), 1);  // the second replace
    LLTS_EXPECT_EQ(at(29), 0);  // dropped with the session
}

// A gap in the market data (steps 24-26), then md-gw dies without a word (30-32).
LLTS_TEST(timer_in_the_node_loop_has_no_price_while_the_market_data_is_down) {
    auto n = std::make_unique<Node>();
    Clockwork::node = n.get();
    Clockwork::timers.clear();
    run_node<Clockwork>(*n, [](Node& node) {
        if (node.step == 24) {
            node.snap(protocol::FLAG_STALE);
        } else if (node.step == 27 || node.step == 33) {
            node.snap();
        }
        node.market_down = node.step >= 30 && node.step < 33;
    });
    LLTS_REQUIRE(Clockwork::timers.size() > 15U);
    for (const auto& [step, price] : Clockwork::timers) {
        LLTS_EXPECT_EQ(price, !((step >= 24 && step < 27) || (step >= 30 && step < 33)));
    }
}

LLTS_TEST_MAIN()
