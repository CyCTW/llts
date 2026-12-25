#pragma once

// StrategyHost<S>: runs an unmodified StrategyConcept strategy against the llts_node intent /
// fill rings (R2-5). It is the node-side twin of what TradingPipeline does around a strategy in
// a backtest, and it is deliberately transport free (no SHM, no clock, no allocation) so the
// same code runs inside the strategy process, in the deterministic node lockstep harness
// (backtest/node_lockstep.hpp) and in unit tests.
//
//   MarketBook5Snapshot ──► TopOfBook / BookDepth<5> ──► on_book_update / on_book_depth
//   DecisionBatch       ──► OrderIntent (intent ring, format: website architecture/intent-ring)
//   ExecutionReport     ──► OuchOutboundDecoded ──► on_exec_report
//   local refusals      ──► on_decision_rejected (optional hook, same reasons as the pipeline)
//   intents sent        ──► on_order_state (optional hook, order_state.hpp)
//
// What the strategy sees is the same contract as in TradingPipeline:
//   * net_pos = signed sum of this strategy's fills (the pipeline passes oms().net_position());
//   * on_order_submitted(side, clord, px, qty) after a NEW was accepted for sending; px is the
//     limit price, or the BBO mid for a MARKET order (as the pipeline's eval price);
//   * a REPLACE / NEW always consumes one client order id, also when it is refused locally, so
//     the id sequence matches a backtest of the same decisions;
//   * CANCEL / REPLACE of an order whose change is still in flight -> THROTTLED; of an unknown
//     order -> UNKNOWN_ORDER; both are local, nothing is sent. A strategy with a queue_config()
//     can have the host hold such decisions back instead (order_queue.hpp); poll() sends them.
//
// Translations (the same in the node and in TradingPipeline / backtests, which run this host):
//   * REPLACE_ORDER is a native replace (Group C, RSK-10): OrderIntent{REPLACE, orig -> new id,
//     price, qty = new TOTAL quantity}. The core answers REPLACED (forwarded as
//     OuchReplaced{orig -> new}) or CANCEL_REJECTED with exec_id = new id (forwarded as
//     OuchRejected{orig, reason, orig type 'U'}; exec_id 0 is a refused cancel). If orig fills
//     completely first, the strategy gets the fill and then OuchRejected{orig, 'U'} - what a
//     refused native replace looks like.
//   * OuchOrderType::MARKET becomes a marketable limit with protection: IOC (or FOK) at the
//     worst visible opposite level of the last snapshot +/- market_protection_ticks. With no
//     opposite level it is refused locally with INVALID_PRICE.
//   * Pre-trade risk is enforced by the core (TradingCore); its refusals arrive asynchronously
//     as OuchRejected{clord, reason} exec reports instead of a synchronous on_decision_rejected.

#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>

#include "llts/exec/order_id_codec.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/strategy/order_queue.hpp"
#include "llts/strategy/order_state.hpp"

namespace llts::strategy {

// Optional hook. A strategy that defines
//     void on_timer(const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns, DecisionBatch& out) noexcept;
// is called by the node every HostConfig::timer_interval_ns while trading is armed (in a
// backtest the harness drives it via Backtester::run_until() + submit_decisions()). While the book is
// not valid `tob` is empty (has_both() is false): there is no price to act on, only orders to cancel.
template <typename S>
concept HasTimerHook = requires(S& strat, const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns,
                                DecisionBatch& out) {
    { strat.on_timer(tob, net_pos, now_ns, out) } noexcept -> std::same_as<void>;
};

// Optional hook. A strategy that defines
//     void on_market_down(uint64_t now_ns, DecisionBatch& out) noexcept;
// is told once when its book stops being valid (messages missing, feed started over or silent), before
// it could act on it again. No book update follows until the book is rebuilt; meanwhile the core
// refuses new orders and replaces, cancels go through, and on_timer gets an empty book.
template <typename S>
concept HasMarketDownHook = requires(S& strat, uint64_t now_ns, DecisionBatch& out) {
    { strat.on_market_down(now_ns, out) } noexcept -> std::same_as<void>;
};

// Where intents go: the strategy's SPSC intent ring in the node, a queue in the lockstep harness.
template <typename T>
concept IntentSink = requires(T& sink, const protocol::OrderIntent& in) {
    { sink.push(in) } -> std::same_as<bool>;
};

struct HostConfig {
    uint32_t instrument_id{1};
    uint8_t strategy_id{0};
    exec::OuchTif default_tif{exec::OuchTif::DAY};  // resolves StrategyDecision::tif == kDefaultTif
    int64_t market_protection_ticks{0};              // MARKET -> limit beyond the worst visible level
    uint64_t timer_interval_ns{1'000'000};           // HasTimerHook cadence in the node loop
    // The core's rate limit of this strategy (risk::RiskLimits), 0 = off. Only read by a host that
    // holds actions back: it then waits instead of being refused.
    uint64_t max_msgs_per_sec{0};
    uint64_t burst{0};
};

struct HostStats {
    uint64_t snapshots{0};
    uint64_t decisions{0};
    uint64_t intents{0};
    uint64_t reports{0};
    uint64_t local_rejects{0};
    uint64_t ring_full{0};
    uint64_t replaces_sent{0};       // native REPLACE intents
    uint64_t replaces_done{0};       // REPLACED confirmed
    uint64_t replaces_refused{0};
    uint64_t markets_converted{0};
    uint64_t untracked_reports{0};
    uint64_t timer_calls{0};
    uint64_t changes_throttled{0};   // CANCEL / REPLACE refused locally: a change still in flight
    uint64_t out_of_order{0};        // fill / cancel before the ACK, late ACK, successor before REPLACED
    // Held-back actions (order_queue.hpp)
    uint64_t queued{0};      // had to wait
    uint64_t released{0};    // sent after waiting
    uint64_t bounced{0};     // came back from the core: over its rate limit
    uint64_t superseded{0};  // replaced by a newer decision while waiting
    uint64_t expired{0};
    uint64_t purged{0};      // dropped because trading stopped, a session dropped or the core changed
};

[[nodiscard]] inline md::BookDepth<5> book_depth_from_snapshot(const protocol::MarketBook5Snapshot& s) noexcept {
    md::BookDepth<5> d{};
    d.bid_levels = s.bid_levels > 5 ? 5 : s.bid_levels;
    d.ask_levels = s.ask_levels > 5 ? 5 : s.ask_levels;
    for (std::size_t i = 0; i < 5; ++i) {
        if (i < d.bid_levels) {
            d.bids[i] = s.bids[i];
        }
        if (i < d.ask_levels) {
            d.asks[i] = s.asks[i];
        }
    }
    if (d.bid_levels > 0) {
        d.tob.bid_price = d.bids[0].price_ticks;
        d.tob.bid_qty = d.bids[0].qty;
    }
    if (d.ask_levels > 0) {
        d.tob.ask_price = d.asks[0].price_ticks;
        d.tob.ask_qty = d.asks[0].qty;
    }
    // bid_order_count / ask_order_count are not carried by the snapshot: always 0 on the node.
    return d;
}

template <StrategyConcept S, std::size_t MaxOrders = kMaxOwnOrders>
class StrategyHost {
public:
    static constexpr bool kQueue = HasQueueConfig<S>;
    static_assert(!kQueue || HasOrderStateHook<S>,
                  "a strategy with queue_config() needs on_order_state: it is told there what is still waiting");

    StrategyHost(S& strat, HostConfig cfg, exec::OrderIdGenerator ids) noexcept
        : strat_(strat), cfg_(cfg), ids_(ids), q_(make_queue(strat)) {
        set_rate_limit(cfg.max_msgs_per_sec, cfg.burst);
    }

    // Every end-of-packet snapshot while trading is allowed. Returns intents pushed.
    template <IntentSink Sink>
    std::size_t on_snapshot(const protocol::MarketBook5Snapshot& snap, Sink& sink) noexcept {
        observe(snap);
        ++stats_.snapshots;
        DecisionBatch batch{};
        if constexpr (HasBookDepthHook<S>) {
            strat_.on_book_depth(depth_, position_, snap.header.ts_ns, batch);
        } else {
            strat_.on_book_update(depth_.tob, position_, snap.header.ts_ns, batch);
        }
        return dispatch(batch, snap.header, sink);
    }

    // In-process feed stage (TradingPipeline): the L3 book's own depth, which also carries the
    // order counts a MarketBook5Snapshot does not. Otherwise identical to on_snapshot.
    template <IntentSink Sink>
    std::size_t on_book(const md::BookDepth<5>& depth, const protocol::EventHeader& trig, Sink& sink) noexcept {
        depth_ = depth;
        trigger_ = trig;
        have_book_ = true;
        ++stats_.snapshots;
        DecisionBatch batch{};
        if constexpr (HasBookDepthHook<S>) {
            strat_.on_book_depth(depth_, position_, trig.ts_ns, batch);
        } else {
            strat_.on_book_update(depth_.tob, position_, trig.ts_ns, batch);
        }
        return dispatch(batch, trig, sink);
    }

    // Remember the book without asking the strategy (trading locked / stale feed).
    void observe(const protocol::MarketBook5Snapshot& snap) noexcept {
        depth_ = book_depth_from_snapshot(snap);
        trigger_ = snap.header;
        have_book_ = true;
        if ((snap.header.flags & protocol::FLAG_STALE) == 0) {
            market_down_ = book_gone_ = false;
        }
    }

    // A FLAG_STALE snapshot: the book is not valid. Without any level the feed has started over, so
    // what still waits was decided on a book that is gone. `trading`: may the strategy act?
    template <IntentSink Sink>
    std::size_t on_stale(const protocol::MarketBook5Snapshot& snap, bool trading, Sink& sink) noexcept {
        observe(snap);
        if (snap.bid_levels == 0 && snap.ask_levels == 0 && !book_gone_) {
            book_gone_ = true;
            purge_queue(OrderCause::MARKET_RESTARTED, snap.header.ts_ns);
        }
        if (market_down_) {
            return 0;
        }
        if constexpr (HasMarketDownHook<S>) {
            if (!trading) {
                return 0;
            }
            market_down_ = true;
            DecisionBatch batch{};
            strat_.on_market_down(snap.header.ts_ns, batch);
            return dispatch(batch, snap.header, sink);
        } else {
            (void)trading;
            (void)sink;
            return 0;
        }
    }

    // HasTimerHook strategies only; a no-op (0) otherwise. While the book is not valid (the last snapshot
    // says so, or `market_down`: nobody is left to say it) the strategy gets an empty one.
    template <IntentSink Sink>
    std::size_t on_timer(uint64_t now_ns, Sink& sink, bool market_down = false) noexcept {
        if constexpr (HasTimerHook<S>) {
            ++stats_.timer_calls;
            DecisionBatch batch{};
            const bool outdated = market_down || (trigger_.flags & protocol::FLAG_STALE) != 0;
            strat_.on_timer(outdated ? md::TopOfBook{} : depth_.tob, position_, now_ns, batch);
            protocol::EventHeader trig = trigger_;
            trig.ts_ns = now_ns;
            return dispatch(batch, trig, sink);
        } else {
            (void)now_ns;
            (void)sink;
            (void)market_down;
            return 0;
        }
    }

    // Decisions produced outside a market callback (operator / harness), same path as above.
    template <IntentSink Sink>
    std::size_t submit(const DecisionBatch& batch, uint64_t now_ns, Sink& sink) noexcept {
        protocol::EventHeader trig = trigger_;
        trig.ts_ns = now_ns;
        return dispatch(batch, trig, sink);
    }

    // One report from the fill ring (`sink` kept for interface stability: reports never push).
    template <IntentSink Sink>
    void on_report(const protocol::ExecutionReport& r, Sink& /*sink*/) noexcept {
        apply_report(r);
        if constexpr (kQueue) {
            const auto et = static_cast<protocol::ExecType>(r.exec_type);
            if (et == protocol::ExecType::REJECTED || et == protocol::ExecType::CANCEL_REJECTED) {
                // The core no longer trades for this strategy: whatever waits would be refused too.
                const auto why = static_cast<protocol::RejectReason>(r.reject_reason);
                if (why == protocol::RejectReason::KILL_SWITCH) {
                    purge_queue(OrderCause::KILLED, r.header.ts_ns);
                } else if (why == protocol::RejectReason::TRADING_LOCKED) {
                    purge_queue(OrderCause::TRADING_LOCKED, r.header.ts_ns);
                }
            }
        }
    }

    // ---- held-back actions (order_queue.hpp); no-ops for a strategy without queue_config() -----

    // Send what can go now and drop what waited too long. Call it once per loop, after the reports
    // and the market data, so the strategy had its say on the newest state. `hold_openings`: only
    // cancels may go (stale feed). Returns intents pushed.
    template <IntentSink Sink>
    std::size_t poll(uint64_t now_ns, Sink& sink, bool hold_openings = false) noexcept {
        if constexpr (kQueue) {
            if (now_ns < q_.wake_ns()) {
                return 0;
            }
            if (q_.deadline_passed(now_ns)) {
                expire(now_ns);
            }
            q_.ring_full = false;
            protocol::EventHeader trig = trigger_;
            trig.ts_ns = now_ns;  // sent now: the time it waited is not latency
            std::size_t pushed = 0;
            std::size_t budget = kMaxPerPoll;
            for (; budget != 0 && !q_.ring_full && q_.in_line(Queue::CANCELS) != 0; --budget) {
                pushed += release_cancel(q_.front(Queue::CANCELS), trig, sink);
            }
            if (!hold_openings) {
                const auto open = [&] { return budget != 0 && !q_.ring_full && q_.openings_from_ns() <= now_ns; };
                for (; open() && q_.in_line(Queue::REPLACES) != 0; --budget) {
                    pushed += release_replace(q_.front(Queue::REPLACES), trig, sink);
                }
                for (; open() && q_.in_line(Queue::NEWS) != 0; --budget) {
                    pushed += release_new(q_.front(Queue::NEWS), trig, sink);
                }
            }
            stats_.released += pushed;
            return pushed;
        } else {
            (void)now_ns;
            (void)sink;
            (void)hold_openings;
            return 0;
        }
    }

    // When poll() next has something to do: 0 = now, UINT64_MAX = nothing waits.
    [[nodiscard]] uint64_t next_wakeup_ns() const noexcept {
        if constexpr (kQueue) {
            return q_.wake_ns();
        } else {
            return std::numeric_limits<uint64_t>::max();
        }
    }

    // Drop every waiting NEW and REPLACE; the strategy is told and decides again. Cancels stay.
    void purge_queue(OrderCause why, uint64_t now_ns) noexcept {
        if constexpr (kQueue) {
            q_.new_era();
            for (std::size_t i = 0; q_.waiting() != 0 && i < MaxOrders; ++i) {
                const auto action = q_.at(i).action;
                if (action == protocol::OrderAction::NEW || action == protocol::OrderAction::REPLACE) {
                    ++stats_.purged;
                    drop(i, why, now_ns);
                }
            }
        } else {
            (void)why;
            (void)now_ns;
        }
    }

    // NEW and REPLACE waiting now: what purge_queue would drop.
    [[nodiscard]] std::size_t orders_waiting() const noexcept {
        std::size_t n = 0;
        if constexpr (kQueue) {
            for (std::size_t i = 0; q_.waiting() != 0 && i < MaxOrders; ++i) {
                const auto action = q_.at(i).action;
                n += action == protocol::OrderAction::NEW || action == protocol::OrderAction::REPLACE ? 1U : 0U;
            }
        }
        return n;
    }

    // The core changed (restart, HA takeover). What the old one read from the intent ring but never
    // recorded is lost without an answer, so every action still unanswered is followed by a cancel:
    // the new core cancels the order if it knows it and refuses the cancel (which frees the slot)
    // if it does not. Canceling twice is harmless.
    void on_core_changed(uint64_t now_ns) noexcept {
        if constexpr (kQueue) {
            purge_queue(OrderCause::CORE_CHANGED, now_ns);
            for (std::size_t i = 0; i < MaxOrders; ++i) {
                const Slot& o = slots_[i];
                if (o.used && (o.cancel_pending || o.replace_pending || !o.acked)) {
                    wait_cancel(i, OrderCause::CORE_CHANGED, now_ns);
                }
            }
        } else {
            (void)now_ns;
        }
    }

    // The core's limits changed.
    void set_rate_limit(uint64_t msgs_per_sec, uint64_t burst) noexcept {
        if constexpr (kQueue) {
            q_.set_rate(msgs_per_sec, burst);
        } else {
            (void)msgs_per_sec;
            (void)burst;
        }
    }

    // Purge if this strategy's bit is set in the core's mask of killed strategies.
    void purge_if_killed(uint32_t killed_mask, uint64_t now_ns) noexcept {
        if (cfg_.strategy_id < 32 && (killed_mask >> cfg_.strategy_id & 1U) != 0) {
            purge_queue(OrderCause::KILLED, now_ns);
        }
    }

private:
    void apply_report(const protocol::ExecutionReport& r) noexcept {
        ++stats_.reports;
        const auto et = static_cast<protocol::ExecType>(r.exec_type);
        Slot* o = find(r.client_order_id);
        if (o == nullptr && (et == protocol::ExecType::REJECTED || et == protocol::ExecType::CANCEL_REJECTED)) {
            if (Slot* orig = replacing(r.client_order_id); orig != nullptr) {
                refuse_replace(*orig, r);  // the replacement id was refused: the original keeps working
                return;
            }
        } else if (o == nullptr && et != protocol::ExecType::REPLACED) {
            if ((et == protocol::ExecType::NEW_ACK || et == protocol::ExecType::NONE) &&
                replacing(r.client_order_id) != nullptr) {
                return;  // proves nothing: the venue may still refuse the replacement (the core waits too)
            }
            o = adopt_successor(r);  // a successor's report that overtook the REPLACED
        }
        if (o == nullptr) {
            if (et == protocol::ExecType::REPLACED) {
                return;  // already completed by an overtaking successor report (or long gone)
            }
            ++stats_.untracked_reports;
            if (et == protocol::ExecType::CANCEL_REJECTED) {
                return;  // a cancel that raced the order's last fill: nothing left to tell
            }
            deliver_untracked(r);
            return;
        }
        switch (et) {
            case protocol::ExecType::NEW_ACK:
                if (o->acked) {
                    ++stats_.out_of_order;  // late ACK after a fill already established the order
                }
                o->acked = true;
                {
                    exec::OuchOutboundDecoded d{};
                    d.type = exec::OuchOutboundType::ACCEPTED;
                    d.accepted = exec::OuchAccepted{.timestamp_ns = r.header.ts_ns,
                                                    .client_order_id = o->clord,
                                                    .exchange_order_ref = 0,
                                                    .side = o->side,
                                                    .qty = static_cast<uint32_t>(o->leaves),
                                                    .instrument_id = r.instrument_id,
                                                    .price_ticks = o->price,
                                                    .tif = o->tif,
                                                    .order_state = 1};
                    deliver(d);
                }
                return;
            case protocol::ExecType::PARTIAL_FILL:
            case protocol::ExecType::FILL: {
                if (!o->acked) {
                    ++stats_.out_of_order;  // fill before the ACK
                }
                const int64_t q = r.last_qty;
                position_ += o->side == protocol::Side::BUY ? q : -q;
                o->leaves = r.leaves_qty;
                if constexpr (kQueue) {
                    q_.filled(index_of(*o)) += q;
                }
                o->acked = true;
                exec::OuchOutboundDecoded d{};
                d.type = exec::OuchOutboundType::EXECUTED;
                d.executed = exec::OuchExecuted{.timestamp_ns = r.header.ts_ns,
                                                .client_order_id = o->clord,
                                                .exec_id = r.exec_id,
                                                .exec_qty = static_cast<uint32_t>(r.last_qty),
                                                .exec_price_ticks = r.last_price_ticks,
                                                .leaves_qty = static_cast<uint32_t>(r.leaves_qty < 0 ? 0 : r.leaves_qty),
                                                .instrument_id = r.instrument_id};
                const uint64_t orig = o->clord;
                const protocol::Side side = o->side;
                const bool done = r.leaves_qty <= 0 || et == protocol::ExecType::FILL;
                const bool refused_replace = done && o->replace_pending;
                const WaitingAction left = done ? waiting_of(*o) : WaitingAction{};
                if (done) {
                    release(*o);
                }
                deliver(d);
                if (refused_replace) {
                    ++stats_.replaces_refused;
                    deliver_rejected(orig, protocol::RejectReason::UNKNOWN_ORDER, exec::OuchInboundType::REPLACE_ORDER,
                                     r);
                }
                if (done) {
                    order_done(left, orig, side, refused_replace, r);
                } else {
                    filled_past_total(*o, r.header.ts_ns);
                }
                return;
            }
            case protocol::ExecType::CANCELED:
            case protocol::ExecType::EXPIRED: {
                const bool refused_replace = o->replace_pending;
                const uint64_t orig = o->clord;
                exec::OuchOutboundDecoded d{};
                d.type = exec::OuchOutboundType::CANCELED;
                d.canceled = exec::OuchCanceled{.timestamp_ns = r.header.ts_ns,
                                                .client_order_id = o->clord,
                                                .canceled_qty = static_cast<uint32_t>(r.last_qty < 0 ? 0 : r.last_qty),
                                                .leaves_qty = 0,
                                                .reason = 0,
                                                .instrument_id = r.instrument_id};
                const WaitingAction left = waiting_of(*o);
                const protocol::Side side = o->side;
                release(*o);
                deliver(d);
                if (refused_replace) {
                    ++stats_.replaces_refused;
                    deliver_rejected(orig, protocol::RejectReason::UNKNOWN_ORDER, exec::OuchInboundType::REPLACE_ORDER,
                                     r);
                }
                order_done(left, orig, side, refused_replace, r);
                return;
            }
            case protocol::ExecType::REPLACED: {
                if (!o->replace_pending || (r.exec_id != 0 && r.exec_id != o->repl_clord)) {
                    ++stats_.untracked_reports;
                    return;
                }
                const uint64_t orig = o->clord;
                ++stats_.replaces_done;
                o->clord = o->repl_clord;
                o->price = r.last_price_ticks > 0 ? r.last_price_ticks : o->repl_price;
                o->leaves = r.leaves_qty;
                o->tif = o->repl_tif;
                o->replace_pending = false;
                o->acked = true;
                exec::OuchOutboundDecoded d{};
                d.type = exec::OuchOutboundType::REPLACED;
                d.replaced = exec::OuchReplaced{.timestamp_ns = r.header.ts_ns,
                                                .orig_client_order_id = orig,
                                                .new_client_order_id = o->clord,
                                                .exchange_order_ref = 0,
                                                .qty = o->repl_qty,
                                                .price_ticks = o->price,
                                                .leaves_qty = static_cast<uint32_t>(r.leaves_qty < 0 ? 0 : r.leaves_qty)};
                if (o->leaves <= 0) {
                    const WaitingAction left = waiting_of(*o);
                    const uint64_t id = o->clord;
                    const protocol::Side side = o->side;
                    release(*o);
                    deliver(d);
                    order_done(left, id, side, false, r);
                    return;
                }
                deliver(d);
                change_answered(*o, r.header.ts_ns);
                return;
            }
            case protocol::ExecType::REJECTED: {
                if (take_back(*o, protocol::OrderAction::NEW, r)) {
                    return;
                }
                const uint64_t id = o->clord;
                const WaitingAction left = waiting_of(*o);
                const protocol::Side side = o->side;
                const bool replacing = o->replace_pending;
                release(*o);
                deliver_rejected(id, reason_of(r), exec::OuchInboundType::ENTER_ORDER, r);
                order_done(left, id, side, replacing, r);
                return;
            }
            case protocol::ExecType::CANCEL_REJECTED: {
                if (r.exec_id != 0) {  // a refused replace names its successor
                    if (!o->replace_pending || r.exec_id != o->repl_clord) {
                        ++stats_.untracked_reports;
                        return;
                    }
                    if (!take_back(*o, protocol::OrderAction::REPLACE, r)) {
                        refuse_replace(*o, r);
                    }
                    return;
                }
                // A refused cancel - ours, or one the core sent on its own while our replace was on
                // its way: that replace is still in flight and there is nothing to tell.
                const bool asked = o->cancel_pending;
                o->cancel_pending = false;
                if (asked || !o->replace_pending) {
                    deliver_rejected(o->clord, reason_of(r), exec::OuchInboundType::CANCEL_ORDER, r);
                }
                return;
            }
            case protocol::ExecType::NONE:
                return;
        }
    }

public:
    // A restarted strategy process inherits the position the core holds for it.
    void set_position(int64_t pos) noexcept { position_ = pos; }

    // Group C watchdog (RSK-08): a muted host keeps tracking its orders from the reports but
    // never calls the strategy again (it overran its callback budget).
    void set_muted(bool m) noexcept {
        muted_ = m;
        if (m) {
            purge_queue(OrderCause::KILLED, trigger_.ts_ns);  // not told: it is muted
        }
    }
    [[nodiscard]] bool muted() const noexcept { return muted_; }

    // Cancel every live order without asking the strategy (watchdog isolation). An order being
    // replaced is canceled too, by the id we know: the core sends the cancel to whichever order
    // the replace leaves alive. Returns intents pushed.
    template <IntentSink Sink>
    std::size_t cancel_all(uint64_t now_ns, Sink& sink) noexcept {
        protocol::EventHeader trig = trigger_;
        trig.ts_ns = now_ns;
        std::size_t n = 0;
        if constexpr (kQueue) {
            purge_queue(OrderCause::KILLED, now_ns);
            for (std::size_t i = 0; i < MaxOrders; ++i) {
                if (slots_[i].used && !slots_[i].cancel_pending) {
                    n += send_or_wait_cancel(i, trig, sink);
                }
            }
            return n;
        }
        for (auto& o : slots_) {
            if (!o.used || o.cancel_pending) {
                continue;
            }
            const auto in = make_intent(trig, protocol::OrderAction::CANCEL, o.clord, o.clord, o.side, o.price, 0, o.tif);
            if (push(sink, in)) {
                o.cancel_pending = true;
                sent(in);
                ++n;
            }
        }
        return n;
    }

    [[nodiscard]] int64_t net_position() const noexcept { return position_; }
    [[nodiscard]] std::size_t live_orders() const noexcept { return live_; }
    [[nodiscard]] const HostStats& stats() const noexcept { return stats_; }
    [[nodiscard]] const md::BookDepth<5>& book() const noexcept { return depth_; }
    [[nodiscard]] bool has_book() const noexcept { return have_book_; }
    [[nodiscard]] const HostConfig& config() const noexcept { return cfg_; }

private:
    static constexpr std::size_t kMaxPerPoll = 8;  // bounds one loop
    using Queue = OrderQueue<MaxOrders>;
    struct NoQueue {
        explicit NoQueue(int) noexcept {}
    };
    [[nodiscard]] static auto make_queue(const S& strat) noexcept {
        if constexpr (kQueue) {
            return strat.queue_config();
        } else {
            (void)strat;
            return 0;
        }
    }

    struct Slot {
        uint64_t clord{0};
        int64_t price{0};
        int64_t leaves{0};
        protocol::Side side{protocol::Side::NONE};
        exec::OuchTif tif{exec::OuchTif::DAY};
        bool used{false};
        bool acked{false};
        bool cancel_pending{false};
        bool replace_pending{false};
        uint64_t repl_clord{0};
        int64_t repl_price{0};
        uint32_t repl_qty{0};
        exec::OuchTif repl_tif{exec::OuchTif::DAY};
    };

    [[nodiscard]] exec::OuchTif resolve_tif(exec::OuchTif t) const noexcept {
        return t == kDefaultTif ? cfg_.default_tif : t;
    }

    Slot* find(uint64_t clord) noexcept {
        if (clord == 0) {
            return nullptr;
        }
        for (auto& s : slots_) {
            if (s.used && s.clord == clord) {
                return &s;
            }
        }
        return nullptr;
    }

    Slot* alloc() noexcept {
        for (auto& s : slots_) {
            if (!s.used) {
                s = Slot{};
                s.used = true;
                ++live_;
                return &s;
            }
        }
        return nullptr;
    }

    // The order whose replace in flight has `successor` as its new id.
    Slot* replacing(uint64_t successor) noexcept {
        if (successor == 0) {
            return nullptr;
        }
        for (auto& s : slots_) {
            if (s.used && s.replace_pending && s.repl_clord == successor) {
                return &s;
            }
        }
        return nullptr;
    }

    void refuse_replace(Slot& o, const protocol::ExecutionReport& r) noexcept {
        o.replace_pending = false;
        ++stats_.replaces_refused;
        deliver_rejected(o.clord, reason_of(r), exec::OuchInboundType::REPLACE_ORDER, r);
        change_answered(o, r.header.ts_ns);
    }

    // The venue filled or closed the successor of an in-flight replace before (or instead of) the
    // REPLACED: the replace evidently happened. Switch the slot to the successor and tell the
    // strategy OuchReplaced first, so it sees the same sequence as in order; the late REPLACED
    // is then ignored. Leaves before this report: leaves + last for a fill, leaves otherwise.
    Slot* adopt_successor(const protocol::ExecutionReport& r) noexcept {
        Slot* const o = replacing(r.client_order_id);
        if (o == nullptr) {
            return nullptr;
        }
        const auto et = static_cast<protocol::ExecType>(r.exec_type);
        const bool fill = et == protocol::ExecType::FILL || et == protocol::ExecType::PARTIAL_FILL;
        const int64_t leaves = fill ? int64_t{r.leaves_qty} + r.last_qty : int64_t{r.leaves_qty};
        const uint64_t orig = o->clord;
        ++stats_.replaces_done;
        ++stats_.out_of_order;
        o->clord = o->repl_clord;
        o->price = o->repl_price;
        o->leaves = leaves;
        o->tif = o->repl_tif;
        o->replace_pending = false;
        o->acked = true;
        exec::OuchOutboundDecoded d{};
        d.type = exec::OuchOutboundType::REPLACED;
        d.replaced = exec::OuchReplaced{.timestamp_ns = r.header.ts_ns,
                                        .orig_client_order_id = orig,
                                        .new_client_order_id = o->clord,
                                        .exchange_order_ref = 0,
                                        .qty = o->repl_qty,
                                        .price_ticks = o->price,
                                        .leaves_qty = static_cast<uint32_t>(leaves < 0 ? 0 : leaves)};
        deliver(d);
        change_answered(*o, r.header.ts_ns);
        return o;
    }

    void release(Slot& s) noexcept {
        if constexpr (kQueue) {
            q_.forget(index_of(s));
        }
        s = Slot{};
        if (live_ > 0) {
            --live_;
        }
    }

    [[nodiscard]] protocol::OrderIntent make_intent(const protocol::EventHeader& trig, protocol::OrderAction action,
                                                    uint64_t clord, uint64_t orig, protocol::Side side, int64_t px,
                                                    int64_t qty, exec::OuchTif tif) const noexcept {
        protocol::OrderIntent in{};
        in.header = protocol::make_header<protocol::OrderIntent>(trig.seq, trig.ts_ns, 0);
        in.client_order_id = clord;
        in.orig_client_order_id = orig;
        in.price_ticks = px;
        in.qty = qty;
        in.instrument_id = cfg_.instrument_id;
        in.side = static_cast<uint8_t>(side);
        in.action = static_cast<uint8_t>(action);
        in.tif = static_cast<uint8_t>(tif);
        in.strategy_id = cfg_.strategy_id;
        return in;
    }

    void refuse(const StrategyDecision& d, protocol::RejectReason why) noexcept {
        ++stats_.local_rejects;
        if constexpr (HasDecisionRejectHook<S>) {
            if (!muted_) {
                strat_.on_decision_rejected(d, why);
            }
        }
    }

    // Tell a HasOrderStateHook strategy that `in` is on its way to the core.
    void sent(const protocol::OrderIntent& in) noexcept {
        if constexpr (HasOrderStateHook<S>) {
            if (muted_) {
                return;
            }
            const auto action = static_cast<protocol::OrderAction>(in.action);
            const bool cancel = action == protocol::OrderAction::CANCEL;
            const bool replace = action == protocol::OrderAction::REPLACE;
            strat_.on_order_state(OrderStateEvent{
                .ts_ns = in.header.ts_ns,
                .clord_id = replace ? in.orig_client_order_id : in.client_order_id,
                .op_clord_id = cancel ? 0 : in.client_order_id,
                .price_ticks = cancel ? 0 : in.price_ticks,
                .total_qty = cancel ? 0 : in.qty,
                .action = action,
                .phase = OrderPhase::SENT,
                .side = static_cast<protocol::Side>(in.side),
                .tif = static_cast<exec::OuchTif>(in.tif),
            });
        } else {
            (void)in;
        }
    }

    void deliver(const exec::OuchOutboundDecoded& d) noexcept {
        if (!muted_) {
            strat_.on_exec_report(d);
        }
    }

    template <IntentSink Sink>
    bool push(Sink& sink, const protocol::OrderIntent& in) noexcept {
        if (!sink.push(in)) {
            ++stats_.ring_full;
            return false;
        }
        ++stats_.intents;
        return true;
    }

    template <IntentSink Sink>
    std::size_t dispatch(const DecisionBatch& batch, const protocol::EventHeader& trig, Sink& sink) noexcept {
        std::size_t pushed = 0;
        for (std::size_t i = 0; i < batch.count; ++i) {
            const StrategyDecision& d = batch.items[i];
            if (d.action == QuoteActionKind::NONE) {
                continue;
            }
            ++stats_.decisions;
            switch (d.action) {
                case QuoteActionKind::NEW_ORDER:
                    pushed += send_new(d, trig, sink);
                    break;
                case QuoteActionKind::CANCEL_ORDER:
                    pushed += send_cancel(d, trig, sink);
                    break;
                case QuoteActionKind::REPLACE_ORDER:
                    pushed += send_replace(d, trig, sink);
                    break;
                case QuoteActionKind::NONE:
                    break;
            }
        }
        return pushed;
    }

    template <IntentSink Sink>
    std::size_t send_new(const StrategyDecision& d, const protocol::EventHeader& trig, Sink& sink) noexcept {
        const uint64_t id = ids_.next();  // consumed even when refused, as in TradingPipeline
        if ((d.side != protocol::Side::BUY && d.side != protocol::Side::SELL) || d.qty == 0) {
            refuse(d, protocol::RejectReason::INVALID_QTY);
            return 0;
        }
        exec::OuchTif tif = resolve_tif(d.tif);
        int64_t px = d.price_ticks;
        int64_t eval_px = px;
        if (d.order_type == exec::OuchOrderType::MARKET) {
            if (!protect(d.side, px, tif)) {
                refuse(d, protocol::RejectReason::INVALID_PRICE);
                return 0;
            }
            if (d.price_ticks <= 0) {
                eval_px = depth_.tob.mid_price_ticks();
            }
            ++stats_.markets_converted;
        }
        if constexpr (kQueue) {
            const bool rationed = q_.openings_from_ns() > trig.ts_ns || (q_.rationed() && q_.in_line(Queue::REPLACES) != 0);
            if ((rationed || q_.ring_full || q_.in_line(Queue::NEWS) != 0) && may_wait(d, tif)) {
                return wait_new(id, d, px, eval_px, tif, trig.ts_ns,  // nobody passes the line
                                q_.ring_full ? OrderCause::RING_FULL : OrderCause::RATE_LIMIT);
            }
        }
        Slot* s = alloc();
        if (s == nullptr) {
            refuse(d, protocol::RejectReason::RISK_LIMIT);
            return 0;
        }
        const auto in = make_intent(trig, protocol::OrderAction::NEW, id, 0, d.side, px, d.qty, tif);
        if (!push(sink, in)) {
            release(*s);
            if constexpr (kQueue) {
                if (may_wait(d, tif)) {
                    (void)wait_new(id, d, px, eval_px, tif, trig.ts_ns, OrderCause::RING_FULL);
                    q_.ring_full = q_.in_line(Queue::NEWS) != 0;
                    return 0;
                }
            }
            refuse(d, protocol::RejectReason::THROTTLED);
            return 0;
        }
        s->clord = id;
        s->price = px;
        s->leaves = d.qty;
        s->side = d.side;
        s->tif = tif;
        if constexpr (kQueue) {
            q_.consume(trig.ts_ns);
            if (may_wait(d, tif)) {
                q_.sent(index_of(*s), waiting_new(id, d, px, tif, trig.ts_ns, OrderCause::NONE));
            }
        }
        strat_.on_order_submitted(d.side, id, eval_px, d.qty);
        sent(in);
        return 1;
    }

    // MARKET -> limit at the worst visible opposite level plus protection, IOC unless FOK. False:
    // no opposite level.
    [[nodiscard]] bool protect(protocol::Side side, int64_t& px, exec::OuchTif& tif) const noexcept {
        const bool buy = side == protocol::Side::BUY;
        const uint8_t n = buy ? depth_.ask_levels : depth_.bid_levels;
        if (n == 0) {
            return false;
        }
        px = buy ? depth_.asks[n - 1U].price_ticks + cfg_.market_protection_ticks
                 : depth_.bids[n - 1U].price_ticks - cfg_.market_protection_ticks;
        if (px <= 0) {
            px = 1;
        }
        if (tif != exec::OuchTif::FOK) {
            tif = exec::OuchTif::IOC;
        }
        return true;
    }

    // Shared checks for CANCEL and REPLACE: the order must be ours and have no change in flight.
    Slot* changeable(const StrategyDecision& d) noexcept {
        Slot* o = find(d.orig_clord_id);
        if (o == nullptr) {
            refuse(d, protocol::RejectReason::UNKNOWN_ORDER);
            return nullptr;
        }
        if (o->cancel_pending || o->replace_pending) {
            ++stats_.changes_throttled;
            refuse(d, protocol::RejectReason::THROTTLED);
            return nullptr;
        }
        return o;
    }

    template <IntentSink Sink>
    std::size_t send_cancel(const StrategyDecision& d, const protocol::EventHeader& trig, Sink& sink) noexcept {
        if constexpr (kQueue) {
            const Slot* const w = find(d.orig_clord_id);
            if (w != nullptr && (may_wait(d, w->tif) || q_.at(index_of(*w)).action != protocol::OrderAction::NONE)) {
                return cancel_or_wait(index_of(*w), trig, sink);
            }
        }
        Slot* o = changeable(d);
        if (o == nullptr) {
            return 0;
        }
        const auto in =
            make_intent(trig, protocol::OrderAction::CANCEL, o->clord, o->clord, o->side, o->price, 0, o->tif);
        if (!push(sink, in)) {
            refuse(d, protocol::RejectReason::THROTTLED);
            return 0;
        }
        o->cancel_pending = true;
        sent(in);
        return 1;
    }

    template <IntentSink Sink>
    std::size_t send_replace(const StrategyDecision& d, const protocol::EventHeader& trig, Sink& sink) noexcept {
        const uint64_t new_id = ids_.next();  // consumed even when refused, as in TradingPipeline
        if constexpr (kQueue) {
            const Slot* const w = find(d.orig_clord_id);
            if (w != nullptr &&
                (may_wait(d, resolve_tif(d.tif)) || q_.at(index_of(*w)).action != protocol::OrderAction::NONE)) {
                return replace_or_wait(index_of(*w), new_id, d, trig, sink);
            }
        }
        Slot* o = changeable(d);
        if (o == nullptr) {
            return 0;
        }
        if (d.qty == 0) {
            refuse(d, protocol::RejectReason::INVALID_QTY);
            return 0;
        }
        const exec::OuchTif tif = resolve_tif(d.tif);
        const auto in =
            make_intent(trig, protocol::OrderAction::REPLACE, new_id, o->clord, o->side, d.price_ticks, d.qty, tif);
        if (!push(sink, in)) {
            refuse(d, protocol::RejectReason::THROTTLED);
            return 0;
        }
        if constexpr (kQueue) {
            q_.consume(trig.ts_ns);
            q_.sent_for_good(index_of(*o));
        }
        replace_sent(*o, in);
        return 1;
    }

    void replace_sent(Slot& o, const protocol::OrderIntent& in) noexcept {
        ++stats_.replaces_sent;
        o.replace_pending = true;
        o.repl_clord = in.client_order_id;
        o.repl_price = in.price_ticks;
        o.repl_qty = static_cast<uint32_t>(in.qty);
        o.repl_tif = static_cast<exec::OuchTif>(in.tif);
        sent(in);
    }

    // ---- held-back actions ------------------------------------------------------------------
    // Only instantiated with a queue, except the report hooks below, which do nothing without one.

    [[nodiscard]] std::size_t index_of(const Slot& s) const noexcept {
        return static_cast<std::size_t>(&s - slots_.data());
    }
    [[nodiscard]] WaitingAction waiting_of(const Slot& s) const noexcept {
        if constexpr (kQueue) {
            return q_.at(index_of(s));
        } else {
            (void)s;
            return {};
        }
    }
    [[nodiscard]] int64_t mid_x2() const noexcept {
        return depth_.tob.has_both() ? depth_.tob.bid_price + depth_.tob.ask_price : 0;
    }

    // Tell the strategy about a waiting action of order `clord`.
    void tell(OrderPhase phase, OrderCause cause, uint64_t clord, protocol::Side side, const WaitingAction& w,
              uint64_t ts_ns) noexcept {
        if constexpr (HasOrderStateHook<S>) {
            if (!muted_) {
                strat_.on_order_state(OrderStateEvent{.ts_ns = ts_ns,
                                                      .clord_id = clord,
                                                      .op_clord_id = w.op_id,
                                                      .price_ticks = w.price_ticks,
                                                      .total_qty = w.qty,
                                                      .deadline_ns = w.deadline_ns,
                                                      .action = w.action,
                                                      .phase = phase,
                                                      .cause = cause,
                                                      .side = side,
                                                      .tif = w.tif});
            }
        }
    }
    void tell_waiting(std::size_t i, uint64_t ts_ns) noexcept {
        ++stats_.queued;
        const WaitingAction& w = q_.at(i);
        tell(OrderPhase::QUEUED, w.cause, slots_[i].clord, slots_[i].side, w, ts_ns);
    }

    [[nodiscard]] bool may_wait(const StrategyDecision& d, exec::OuchTif tif) const noexcept {
        if (d.queue != QueuePolicy::STRATEGY_DEFAULT) {
            return d.queue == QueuePolicy::ALLOW;
        }
        if (d.action == QuoteActionKind::CANCEL_ORDER) {
            return q_.config().enabled;
        }
        return q_.config().enabled && d.order_type != exec::OuchOrderType::MARKET && tif != exec::OuchTif::IOC &&
               tif != exec::OuchTif::FOK;
    }

    [[nodiscard]] WaitingAction waiting_new(uint64_t id, const StrategyDecision& d, int64_t px, exec::OuchTif tif,
                                            uint64_t ts_ns, OrderCause why) const noexcept {
        return {.op_id = id, .price_ticks = px, .deadline_ns = ts_ns + q_.config().ttl_ns, .mid_x2 = mid_x2(),
                .qty = d.qty, .action = protocol::OrderAction::NEW, .cause = why, .tif = tif, .type = d.order_type};
    }

    std::size_t wait_new(uint64_t id, const StrategyDecision& d, int64_t px, int64_t eval_px, exec::OuchTif tif,
                         uint64_t ts_ns, OrderCause why) noexcept {
        if (q_.in_line(Queue::NEWS) >= q_.config().max_queued_new) {
            refuse(d, protocol::RejectReason::THROTTLED);
            return 0;
        }
        Slot* const s = alloc();
        if (s == nullptr) {
            refuse(d, protocol::RejectReason::RISK_LIMIT);
            return 0;
        }
        s->clord = id;
        s->price = px;
        s->leaves = d.qty;
        s->side = d.side;
        s->tif = tif;
        const std::size_t i = index_of(*s);
        q_.put(i, waiting_new(id, d, px, tif, ts_ns, why));
        q_.line_up(i);
        strat_.on_order_submitted(d.side, id, eval_px, d.qty);
        tell_waiting(i, ts_ns);
        return 0;
    }

    template <IntentSink Sink>
    std::size_t cancel_or_wait(std::size_t i, const protocol::EventHeader& trig, Sink& sink) noexcept {
        const Slot& o = slots_[i];
        const WaitingAction w = q_.at(i);
        if (w.action == protocol::OrderAction::NEW) {
            drop(i, OrderCause::CANCELED_BY_STRATEGY, trig.ts_ns);  // never sent: nothing to cancel
            return 0;
        }
        if (o.cancel_pending || w.action == protocol::OrderAction::CANCEL) {
            return 0;  // already being canceled
        }
        if (w.action == protocol::OrderAction::REPLACE) {
            ++stats_.superseded;
            q_.clear(i);
            tell(OrderPhase::SUPERSEDED, OrderCause::CANCELED_BY_STRATEGY, o.clord, o.side, w, trig.ts_ns);
        }
        return send_or_wait_cancel(i, trig, sink);
    }

    template <IntentSink Sink>
    std::size_t send_or_wait_cancel(std::size_t i, const protocol::EventHeader& trig, Sink& sink) noexcept {
        if (q_.at(i).action == protocol::OrderAction::CANCEL) {
            return 0;
        }
        if (!push_cancel(i, trig, sink)) {
            wait_cancel(i, OrderCause::RING_FULL, trig.ts_ns);
            q_.ring_full = true;
            return 0;
        }
        return 1;
    }
    void wait_cancel(std::size_t i, OrderCause why, uint64_t ts_ns) noexcept {
        q_.put(i, {.action = protocol::OrderAction::CANCEL, .cause = why});
        q_.line_up(i);
        if (!slots_[i].cancel_pending) {  // otherwise the strategy knows
            tell_waiting(i, ts_ns);
        }
    }

    // The core takes a cancel at once, also behind a replace: it sends it to whichever order is left.
    template <IntentSink Sink>
    bool push_cancel(std::size_t i, const protocol::EventHeader& trig, Sink& sink) noexcept {
        Slot& o = slots_[i];
        const auto in = make_intent(trig, protocol::OrderAction::CANCEL, o.clord, o.clord, o.side, o.price, 0, o.tif);
        if (!push(sink, in)) {
            return false;
        }
        if (o.cancel_pending) {
            return true;  // sent again after a core change
        }
        o.cancel_pending = true;
        q_.cancel_held(i) = o.replace_pending;
        if (o.replace_pending) {
            tell(OrderPhase::QUEUED, OrderCause::CHANGE_IN_FLIGHT, o.clord, o.side,
                 {.action = protocol::OrderAction::CANCEL}, trig.ts_ns);
        } else {
            sent(in);
        }
        return true;
    }

    template <IntentSink Sink>
    std::size_t replace_or_wait(std::size_t i, uint64_t new_id, const StrategyDecision& d,
                                const protocol::EventHeader& trig, Sink& sink) noexcept {
        Slot& o = slots_[i];
        const WaitingAction old = q_.at(i);
        const exec::OuchTif tif = resolve_tif(d.tif);
        const bool waits = may_wait(d, tif);
        if (o.cancel_pending || old.action == protocol::OrderAction::CANCEL ||
            (!waits && (o.replace_pending || old.action == protocol::OrderAction::NEW))) {
            ++stats_.changes_throttled;  // a cancel is never taken back
            refuse(d, protocol::RejectReason::THROTTLED);
            return 0;
        }
        if (d.qty == 0) {
            refuse(d, protocol::RejectReason::INVALID_QTY);
            return 0;
        }
        WaitingAction w{.op_id = new_id, .price_ticks = d.price_ticks, .deadline_ns = trig.ts_ns + q_.config().ttl_ns,
                        .mid_x2 = mid_x2(), .qty = d.qty, .action = protocol::OrderAction::REPLACE,
                        .cause = OrderCause::CHANGE_IN_FLIGHT, .tif = tif};
        if (old.action == protocol::OrderAction::NEW) {
            replace_waiting_new(i, w, trig.ts_ns);
            return 0;
        }
        bool ring_full = q_.ring_full;
        if (!o.replace_pending) {
            const std::size_t others = q_.in_line(Queue::REPLACES) - (old.action == protocol::OrderAction::REPLACE ? 1U : 0U);
            const bool rationed = q_.openings_from_ns() > trig.ts_ns || (q_.rationed() && others != 0);
            const auto in = make_intent(trig, protocol::OrderAction::REPLACE, new_id, o.clord, o.side, d.price_ticks,
                                        d.qty, tif);
            if (!waits || (!rationed && !ring_full)) {
                if (push(sink, in)) {
                    supersede(i, trig.ts_ns);
                    q_.consume(trig.ts_ns);
                    waits ? q_.sent(i, w) : q_.sent_for_good(i);
                    replace_sent(o, in);
                    return 1;
                }
                ring_full = true;
            }
            if (!waits) {
                refuse(d, protocol::RejectReason::THROTTLED);
                return 0;
            }
            w.cause = ring_full ? OrderCause::RING_FULL : OrderCause::RATE_LIMIT;
        }
        if (old.action == protocol::OrderAction::REPLACE) {
            ++stats_.superseded;
            tell(OrderPhase::SUPERSEDED, OrderCause::NEWER_DECISION, o.clord, o.side, old, trig.ts_ns);
        }
        q_.put(i, w);
        if (!o.replace_pending) {
            q_.line_up(i);
            q_.ring_full = ring_full;
        }
        tell_waiting(i, trig.ts_ns);
        return 0;
    }
    void supersede(std::size_t i, uint64_t ts_ns) noexcept {
        const WaitingAction old = q_.at(i);
        if (old.action != protocol::OrderAction::NONE) {
            ++stats_.superseded;
            q_.clear(i);
            tell(OrderPhase::SUPERSEDED, OrderCause::NEWER_DECISION, slots_[i].clord, slots_[i].side, old, ts_ns);
        }
    }

    // A replace of an order that was never sent changes it here. It keeps its place in line.
    void replace_waiting_new(std::size_t i, WaitingAction w, uint64_t ts_ns) noexcept {
        Slot& o = slots_[i];
        const uint64_t orig = o.clord;
        w.action = protocol::OrderAction::NEW;
        w.cause = q_.at(i).cause;
        ++stats_.superseded;
        o.clord = w.op_id;
        o.price = w.price_ticks;
        o.leaves = w.qty;
        o.tif = w.tif;
        q_.put(i, w);
        exec::OuchOutboundDecoded d{};
        d.type = exec::OuchOutboundType::REPLACED;
        d.replaced = exec::OuchReplaced{.timestamp_ns = ts_ns,
                                        .orig_client_order_id = orig,
                                        .new_client_order_id = o.clord,
                                        .exchange_order_ref = 0,
                                        .qty = w.qty,
                                        .price_ticks = o.price,
                                        .leaves_qty = w.qty};
        deliver(d);
        tell_waiting(i, ts_ns);
    }

    template <IntentSink Sink>
    std::size_t release_cancel(std::size_t i, const protocol::EventHeader& trig, Sink& sink) noexcept {
        if (!push_cancel(i, trig, sink)) {
            q_.ring_full = true;
            return 0;
        }
        q_.clear(i);
        return 1;
    }

    template <IntentSink Sink>
    std::size_t release_replace(std::size_t i, const protocol::EventHeader& trig, Sink& sink) noexcept {
        Slot& o = slots_[i];
        const WaitingAction w = q_.at(i);
        if (w.price_ticks == o.price && w.qty == q_.filled(i) + o.leaves && w.tif == o.tif) {
            drop(i, OrderCause::ALREADY_AT_TARGET, trig.ts_ns);
            return 0;
        }
        if (drifted(w)) {
            drop(i, OrderCause::PRICE_DRIFT, trig.ts_ns);
            return 0;
        }
        const auto in =
            make_intent(trig, protocol::OrderAction::REPLACE, w.op_id, o.clord, o.side, w.price_ticks, w.qty, w.tif);
        if (!push(sink, in)) {
            q_.ring_full = true;
            return 0;
        }
        q_.consume(trig.ts_ns);
        q_.sent(i, w);
        q_.clear(i);
        replace_sent(o, in);
        return 1;
    }

    template <IntentSink Sink>
    std::size_t release_new(std::size_t i, const protocol::EventHeader& trig, Sink& sink) noexcept {
        Slot& o = slots_[i];
        WaitingAction w = q_.at(i);
        if (drifted(w) || (w.type == exec::OuchOrderType::MARKET && !protect(o.side, w.price_ticks, w.tif))) {
            drop(i, OrderCause::PRICE_DRIFT, trig.ts_ns);
            return 0;
        }
        const auto in =
            make_intent(trig, protocol::OrderAction::NEW, o.clord, 0, o.side, w.price_ticks, w.qty, w.tif);
        if (!push(sink, in)) {
            q_.ring_full = true;
            return 0;
        }
        q_.consume(trig.ts_ns);
        q_.sent(i, w);
        q_.clear(i);
        o.price = w.price_ticks;
        o.tif = w.tif;
        sent(in);
        return 1;
    }

    [[nodiscard]] bool drifted(const WaitingAction& w) const noexcept {
        const int64_t limit = q_.config().max_drift_ticks;
        const int64_t mid = mid_x2();
        if (limit <= 0 || w.mid_x2 == 0 || mid == 0) {
            return false;
        }
        const int64_t moved = mid - w.mid_x2;
        return (moved < 0 ? -moved : moved) > 2 * limit;
    }

    void expire(uint64_t now_ns) noexcept {
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            const uint64_t deadline = q_.at(i).deadline_ns;
            if (deadline != 0 && deadline <= now_ns) {
                ++stats_.expired;
                drop(i, OrderCause::EXPIRED, now_ns);
            }
        }
        q_.rescan_deadlines();
    }

    // Give up a waiting NEW or REPLACE. The order of a NEW ends with it. A REPLACE is answered like
    // a refused one - unless another change of the order is in flight: that report names only the
    // order, so it would be taken for the answer to the other change.
    void drop(std::size_t i, OrderCause why, uint64_t ts_ns) noexcept {
        Slot& o = slots_[i];
        const WaitingAction w = q_.at(i);
        const uint64_t id = o.clord;
        const protocol::Side side = o.side;
        const bool is_new = w.action == protocol::OrderAction::NEW;
        const bool answer = is_new || (!o.replace_pending && why != OrderCause::ALREADY_AT_TARGET);
        if (is_new) {
            release(o);
        } else {
            q_.clear(i);
        }
        tell(OrderPhase::DROPPED, why, id, side, w, ts_ns);
        if (!answer) {
            return;
        }
        if (why == OrderCause::CANCELED_BY_STRATEGY) {
            exec::OuchOutboundDecoded d{};
            d.type = exec::OuchOutboundType::CANCELED;
            d.canceled = exec::OuchCanceled{.timestamp_ns = ts_ns,
                                            .client_order_id = id,
                                            .canceled_qty = w.qty,
                                            .leaves_qty = 0,
                                            .reason = 0,
                                            .instrument_id = cfg_.instrument_id};
            deliver(d);
            return;
        }
        const auto reason = why == OrderCause::KILLED ? protocol::RejectReason::KILL_SWITCH
                            : why == OrderCause::EXPIRED || why == OrderCause::PRICE_DRIFT
                                ? protocol::RejectReason::THROTTLED
                                : protocol::RejectReason::TRADING_LOCKED;
        deliver_rejected(id, reason, is_new ? exec::OuchInboundType::ENTER_ORDER : exec::OuchInboundType::REPLACE_ORDER,
                         ts_ns, cfg_.instrument_id);
    }

    // ---- what a report means for a waiting action ---------------------------------------------

    // The change in flight was answered and the order lives: the next one may go.
    void change_answered(Slot& o, uint64_t ts_ns) noexcept {
        if constexpr (kQueue) {
            const std::size_t i = index_of(o);
            if (q_.cancel_held(i)) {
                q_.cancel_held(i) = false;
                tell(OrderPhase::SENT, OrderCause::NONE, o.clord, o.side, {.action = protocol::OrderAction::CANCEL},
                     ts_ns);
            } else if (q_.at(i).action == protocol::OrderAction::REPLACE) {
                q_.line_up(i);
            }
        } else {
            (void)o;
            (void)ts_ns;
        }
    }

    // The core refused a NEW / REPLACE because it came too early, and said when to try again. The id
    // is still unused, so the action returns to its place in line. False: treat it as refused.
    bool take_back(Slot& o, protocol::OrderAction action, const protocol::ExecutionReport& r) noexcept {
        if constexpr (kQueue) {
            if (reason_of(r) != protocol::RejectReason::THROTTLED || r.last_price_ticks <= 0) {
                return false;
            }
            q_.hold(static_cast<uint64_t>(r.last_price_ticks));
            const std::size_t i = index_of(o);
            WaitingAction back = q_.flight(i);
            const WaitingAction newer = q_.at(i);
            // `flight` is the last action sent, so a NEW with a replace already behind it is not taken
            // back: the core refuses that replace as well, it never knew the order.
            if (back.action != action || muted_ || o.cancel_pending || newer.action == protocol::OrderAction::CANCEL) {
                return false;  // sent for good, dropped with everything else, or not wanted any more
            }
            ++stats_.bounced;
            q_.sent_for_good(i);
            o.replace_pending = false;
            if (action == protocol::OrderAction::REPLACE && newer.action == protocol::OrderAction::REPLACE) {
                ++stats_.superseded;
                tell(OrderPhase::SUPERSEDED, OrderCause::NEWER_DECISION, o.clord, o.side, back, r.header.ts_ns);
                q_.inherit_place(i, back.seq);
                q_.line_up(i);
                return true;
            }
            back.cause = OrderCause::CORE_THROTTLED;
            q_.put(i, back);
            q_.line_up(i);
            tell_waiting(i, r.header.ts_ns);
            if (action == protocol::OrderAction::REPLACE) {
                filled_past_total(o, r.header.ts_ns);
            } else if (newer.action == protocol::OrderAction::REPLACE) {
                replace_waiting_new(i, newer, r.header.ts_ns);  // it waited behind this NEW
            }
            return true;
        } else {
            (void)o;
            (void)action;
            (void)r;
            return false;
        }
    }

    // The order filled at least the total a waiting replace asks for: what is left is not wanted.
    void filled_past_total(Slot& o, uint64_t ts_ns) noexcept {
        if constexpr (kQueue) {
            const std::size_t i = index_of(o);
            const WaitingAction w = q_.at(i);
            if (w.action != protocol::OrderAction::REPLACE || w.qty > q_.filled(i)) {
                return;
            }
            q_.clear(i);
            tell(OrderPhase::DROPPED, OrderCause::FILLED_PAST_TOTAL, o.clord, o.side, w, ts_ns);
            wait_cancel(i, OrderCause::FILLED_PAST_TOTAL, ts_ns);
        } else {
            (void)o;
            (void)ts_ns;
        }
    }

    // The order ended with `left` still waiting. `answered`: a change in flight ended with it and
    // the strategy was told so.
    void order_done(const WaitingAction& left, uint64_t clord, protocol::Side side, bool answered,
                    const protocol::ExecutionReport& r) noexcept {
        if constexpr (kQueue) {
            if (left.action != protocol::OrderAction::REPLACE) {
                return;
            }
            tell(OrderPhase::DROPPED, OrderCause::ORDER_DONE, clord, side, left, r.header.ts_ns);
            if (!answered) {
                deliver_rejected(clord, protocol::RejectReason::UNKNOWN_ORDER, exec::OuchInboundType::REPLACE_ORDER, r);
            }
        } else {
            (void)left;
            (void)clord;
            (void)side;
            (void)answered;
            (void)r;
        }
    }

    [[nodiscard]] static protocol::RejectReason reason_of(const protocol::ExecutionReport& r) noexcept {
        const auto why = static_cast<protocol::RejectReason>(r.reject_reason);
        return why == protocol::RejectReason::NONE ? protocol::RejectReason::NO_ROUTE : why;
    }

    void deliver_rejected(uint64_t clord, protocol::RejectReason why, exec::OuchInboundType orig_msg,
                          const protocol::ExecutionReport& r) noexcept {
        deliver_rejected(clord, why, orig_msg, r.header.ts_ns, r.instrument_id);
    }
    void deliver_rejected(uint64_t clord, protocol::RejectReason why, exec::OuchInboundType orig_msg, uint64_t ts_ns,
                          uint32_t instrument) noexcept {
        exec::OuchOutboundDecoded d{};
        d.type = exec::OuchOutboundType::REJECTED;
        d.rejected = exec::OuchRejected{.timestamp_ns = ts_ns,
                                        .client_order_id = clord,
                                        .reason = why,
                                        .orig_msg_type = static_cast<uint8_t>(orig_msg),
                                        .instrument_id = instrument};
        deliver(d);
    }

    // Reports for ids the host does not track (e.g. a core refusal of a cancel it already
    // finished). Forwarded with the canonical meaning so the strategy's own tracker decides.
    void deliver_untracked(const protocol::ExecutionReport& r) noexcept {
        const auto et = static_cast<protocol::ExecType>(r.exec_type);
        if (et == protocol::ExecType::REJECTED) {
            deliver_rejected(r.client_order_id, reason_of(r), exec::OuchInboundType::ENTER_ORDER, r);
        } else if (et == protocol::ExecType::FILL || et == protocol::ExecType::PARTIAL_FILL) {
            // An order that ended here, but not at the venue. The core counted the fill (once).
            position_ += r.side == static_cast<uint8_t>(protocol::Side::BUY)    ? r.last_qty
                         : r.side == static_cast<uint8_t>(protocol::Side::SELL) ? -r.last_qty
                                                                                : 0;
        }
    }

    S& strat_;
    HostConfig cfg_{};
    exec::OrderIdGenerator ids_{};
    md::BookDepth<5> depth_{};
    protocol::EventHeader trigger_{};
    bool have_book_{false};
    bool market_down_{false};  // the strategy knows
    bool book_gone_{false};
    bool muted_{false};
    int64_t position_{0};
    std::array<Slot, MaxOrders> slots_{};
    std::size_t live_{0};
    HostStats stats_{};
    [[no_unique_address]] std::conditional_t<kQueue, Queue, NoQueue> q_;
};

}  // namespace llts::strategy
