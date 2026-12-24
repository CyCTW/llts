#pragma once

// Multi-leg backtester: several (instrument, venue) legs in ONE discrete-event loop.
//
// A TradingPipeline serves one instrument on one venue. Pairs trading (two instruments) or
// cross-venue arbitrage (one instrument, two venues) needs one strategy that sees every leg's
// book and can trade any leg. MultiLegBacktester<Coordinator, N, VenueT> gives each leg its own
// recording, venue, latency paths and real TradingPipeline (same decoder / L3 book / OMS / risk
// / OUCH path as the single-leg Backtester), all on one shared SimulatedClock, and drives them
// with the same event ordering rule: key (time, class, sequence), venue side (class 0) before
// strategy side (class 1), legs in index order on ties.
//
// The strategy is a Coordinator with these members (all noexcept):
//
//   void reset() noexcept;
//   void on_leg_book(std::size_t leg, const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns,
//                    strategy::DecisionBatch& out, LegRouter& router) noexcept;   // out = this leg
//   void on_leg_exec(std::size_t leg, const exec::OuchOutboundDecoded& rpt, LegRouter& router) noexcept;
//   void on_leg_submitted(std::size_t leg, protocol::Side, uint64_t id, int64_t px, uint32_t qty) noexcept;
//   void on_leg_rejected(std::size_t leg, const strategy::StrategyDecision&, protocol::RejectReason) noexcept;
//
// LegRouter::submit(leg, decision) queues a decision for ANY leg (typically the hedge leg). Queued
// decisions are dispatched right after the current event, at the same virtual time, through that
// leg's pipeline (TradingPipeline::submit_decisions) - risk, OMS and callbacks included.

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <memory>
#include <vector>

#include "llts/backtest/backtester.hpp"
#include "llts/backtest/exchange_venue.hpp"
#include "llts/backtest/queue_venue.hpp"
#include "llts/strategy/order_queue.hpp"
#include "llts/strategy/order_state.hpp"

namespace llts::backtest {

class LegRouter {
public:
    static constexpr std::size_t kMaxPending = 16;

    // Queue `d` for leg `leg`; returns false when the per-event queue is full (decision dropped).
    bool submit(std::size_t leg, const strategy::StrategyDecision& d) noexcept {
        if (n_ == pending_.size()) {
            ++dropped_;
            return false;
        }
        pending_[n_++] = Pending{leg, d};
        return true;
    }
    [[nodiscard]] uint64_t dropped() const noexcept { return dropped_; }

private:
    template <typename, std::size_t, typename>
    friend class MultiLegBacktester;
    struct Pending {
        std::size_t leg;
        strategy::StrategyDecision d;
    };
    std::array<Pending, kMaxPending> pending_{};
    std::size_t n_{0};
    uint64_t dropped_{0};
};

// Optional multi-leg depth hook: a Coordinator that defines
//     void on_leg_depth(std::size_t leg, const md::BookDepth<5>& depth, int64_t net_pos,
//                       uint64_t now_ns, strategy::DecisionBatch& out, LegRouter& router) noexcept;
// receives Top-5 bid/ask levels instead of TopOfBook only.
template <typename Coordinator>
concept HasLegDepthHook = requires(Coordinator& c,
                                   std::size_t leg,
                                   const md::BookDepth<5>& depth,
                                   int64_t net_pos,
                                   uint64_t now_ns,
                                   strategy::DecisionBatch& out,
                                   LegRouter& router) {
    { c.on_leg_depth(leg, depth, net_pos, now_ns, out, router) } noexcept -> std::same_as<void>;
};

// Optional: what the leg's host did with each action (strategy/order_state.hpp). A Coordinator
// that defines
//     void on_leg_order_state(std::size_t leg, const strategy::OrderStateEvent& e) noexcept;
// gets the on_order_state events of every leg.
template <typename Coordinator>
concept HasLegOrderStateHook = requires(Coordinator& c, std::size_t leg, const strategy::OrderStateEvent& e) {
    { c.on_leg_order_state(leg, e) } noexcept -> std::same_as<void>;
};

// Optional: let the hosts of the legs hold actions back (strategy/order_queue.hpp). Needs
// on_leg_order_state.
//     strategy::QueueConfig leg_queue_config(std::size_t leg) const noexcept;
template <typename Coordinator>
concept HasLegQueueConfig = requires(const Coordinator& c, std::size_t leg) {
    { c.leg_queue_config(leg) } noexcept -> std::same_as<strategy::QueueConfig>;
};

// Per-leg StrategyConcept adapter: forwards every callback to the coordinator with the leg index.
template <typename Coordinator>
class LegStrategy {
public:
    LegStrategy() noexcept = default;
    LegStrategy(Coordinator* c, LegRouter* r, std::size_t leg) noexcept : coord_(c), router_(r), leg_(leg) {}

    void reset() noexcept {}
    void on_book_update(const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns,
                        strategy::DecisionBatch& out) noexcept {
        out.count = 0;
        coord_->on_leg_book(leg_, tob, net_pos, now_ns, out, *router_);
    }
    void on_book_depth(const md::BookDepth<5>& depth, int64_t net_pos, uint64_t now_ns,
                       strategy::DecisionBatch& out) noexcept
        requires HasLegDepthHook<Coordinator>
    {
        out.count = 0;
        coord_->on_leg_depth(leg_, depth, net_pos, now_ns, out, *router_);
    }
    void on_exec_report(const exec::OuchOutboundDecoded& rpt) noexcept { coord_->on_leg_exec(leg_, rpt, *router_); }
    void on_order_submitted(protocol::Side s, uint64_t id, int64_t px, uint32_t qty) noexcept {
        coord_->on_leg_submitted(leg_, s, id, px, qty);
    }
    void on_decision_rejected(const strategy::StrategyDecision& d, protocol::RejectReason why) noexcept {
        coord_->on_leg_rejected(leg_, d, why);
    }
    void on_order_state(const strategy::OrderStateEvent& e) noexcept
        requires HasLegOrderStateHook<Coordinator>
    {
        coord_->on_leg_order_state(leg_, e);
    }
    [[nodiscard]] strategy::QueueConfig queue_config() const noexcept
        requires HasLegQueueConfig<Coordinator>
    {
        return coord_->leg_queue_config(leg_);
    }

private:
    Coordinator* coord_{nullptr};
    LegRouter* router_{nullptr};
    std::size_t leg_{0};
};

// Coordinator that runs one ordinary StrategyConcept on leg 0 (cross-check against Backtester).
template <typename S>
class SingleStrategyCoordinator {
public:
    SingleStrategyCoordinator() noexcept = default;
    explicit SingleStrategyCoordinator(S s) noexcept : s_(s) {}
    void reset() noexcept { s_.reset(); }
    void on_leg_book(std::size_t, const md::TopOfBook& tob, int64_t pos, uint64_t now, strategy::DecisionBatch& out,
                     LegRouter&) noexcept {
        s_.on_book_update(tob, pos, now, out);
    }
    void on_leg_exec(std::size_t, const exec::OuchOutboundDecoded& rpt, LegRouter&) noexcept { s_.on_exec_report(rpt); }
    void on_leg_submitted(std::size_t, protocol::Side side, uint64_t id, int64_t px, uint32_t qty) noexcept {
        s_.on_order_submitted(side, id, px, qty);
    }
    void on_leg_rejected(std::size_t, const strategy::StrategyDecision& d, protocol::RejectReason why) noexcept {
        if constexpr (strategy::HasDecisionRejectHook<S>) {
            s_.on_decision_rejected(d, why);
        }
    }
    void on_leg_order_state(std::size_t, const strategy::OrderStateEvent& e) noexcept
        requires strategy::HasOrderStateHook<S>
    {
        s_.on_order_state(e);
    }
    [[nodiscard]] strategy::QueueConfig leg_queue_config(std::size_t) const noexcept
        requires strategy::HasQueueConfig<S>
    {
        return s_.queue_config();
    }
    [[nodiscard]] const S& strategy() const noexcept { return s_; }

private:
    S s_{};
};

struct LegConfig {
    const MarketRecording* rec{nullptr};
    core::PipelineConfig pipeline{};
    LatencyConfig latency{};
    QueueVenueConfig queue{};  // used when VenueT is QueueVenue (ignored for ExchangeVenue)
};

template <typename Coordinator, std::size_t N, typename VenueT = QueueVenue>
class MultiLegBacktester {
public:
    using Strat = LegStrategy<Coordinator>;
    using Pipe = BtPipeline<Strat>;

    struct LegStats {
        uint64_t market_events{0};
        uint64_t md_delivered{0};
        uint64_t exec_delivered{0};
        uint64_t client_frames_at_venue{0};
    };

    MultiLegBacktester() = default;

    void reset(const std::array<LegConfig, N>& legs, const Coordinator& proto) {
        coord_ = std::make_unique<Coordinator>(proto);
        coord_->reset();
        router_ = LegRouter{};
        seq_ = 0;
        last_event_ts_ = 0;
        same_ts_events_ = 0;
        uint64_t t0 = std::numeric_limits<uint64_t>::max();
        for (std::size_t i = 0; i < N; ++i) {
            t0 = std::min(t0, legs[i].rec->first_ts());
        }
        clock_.set_ns(t0);
        for (std::size_t i = 0; i < N; ++i) {
            auto& L = legs_[i];
            L = std::make_unique<Leg>();
            L->owner = this;
            L->index = i;
            L->cfg = legs[i];
            L->strat = Strat(coord_.get(), &router_, i);
            L->transport.reset();
            L->transport.bind(&Leg::on_order_tx, L.get());
            L->pipe = std::make_unique<Pipe>(clock_, L->strat, L->transport, legs[i].pipeline);
            L->venue = std::make_unique<VenueT>();
            reset_venue(*L->venue, *legs[i].rec, legs[i]);
            L->md_path.reset(legs[i].latency.md, legs[i].latency.seed ^ (0x11ULL + 0x100ULL * i));
            L->order_path.reset(legs[i].latency.order, legs[i].latency.seed ^ (0x22ULL + 0x100ULL * i));
            L->exec_path.reset(legs[i].latency.exec, legs[i].latency.seed ^ (0x33ULL + 0x100ULL * i));
            L->fills.reserve(1U << 14);
        }
    }

    void run() noexcept { (void)run_until(std::numeric_limits<uint64_t>::max()); }

    bool run_until(uint64_t ts_ns) noexcept {
        constexpr uint64_t kInf = std::numeric_limits<uint64_t>::max();
        for (;;) {
            // earliest venue-side event (class 0) and strategy-side event (class 1) over all legs
            uint64_t best_v = kInf;
            std::size_t leg_v = 0;
            bool v_is_mkt = false;
            uint64_t best_s = kInf;
            uint64_t best_s_seq = kInf;
            std::size_t leg_s = 0;
            bool s_is_exec = false;
            uint64_t best_w = kInf;  // held-back actions of a leg's host: after everything else
            std::size_t leg_w = 0;
            for (std::size_t i = 0; i < N; ++i) {
                Leg& L = *legs_[i];
                const uint64_t t_mkt = L.venue->has_market_event() ? L.venue->next_market_ts() : kInf;
                const uint64_t t_ord = L.order_q.empty() ? kInf : L.order_q.front().ts;
                const uint64_t tv = std::min(t_mkt, t_ord);
                if (tv < best_v) {
                    best_v = tv;
                    leg_v = i;
                    v_is_mkt = t_mkt <= t_ord;
                }
                auto consider = [&](TimedByteQueue& q, bool is_exec) {
                    if (q.empty()) {
                        return;
                    }
                    const auto& h = q.front();
                    if (h.ts < best_s || (h.ts == best_s && h.seq < best_s_seq)) {
                        best_s = h.ts;
                        best_s_seq = h.seq;
                        leg_s = i;
                        s_is_exec = is_exec;
                    }
                };
                consider(L.md_q, false);
                consider(L.exec_q, true);
                if (const uint64_t t = wakeup_at(*L.pipe, clock_); t < best_w) {
                    best_w = t;
                    leg_w = i;
                }
            }
            if (best_v == kInf && best_s == kInf && best_w == kInf) {
                return false;
            }
            const uint64_t t_now = std::min({best_v, best_s, best_w});
            if (t_now > ts_ns) {
                if (ts_ns > clock_.now_ns()) {
                    clock_.set_ns(ts_ns);
                }
                return true;
            }
            guard_zeno(t_now);
            clock_.set_ns(t_now);
            if (best_w < std::min(best_v, best_s)) {
                (void)legs_[leg_w]->pipe->on_wakeup();
            } else if (best_v <= best_s) {
                Leg& L = *legs_[leg_v];
                if (v_is_mkt) {
                    ++L.stats.market_events;
                    L.venue->process_market_event(L);
                } else {
                    ++L.stats.client_frames_at_venue;
                    L.venue->process_client_frame(t_now, L.order_q.front_data(), L.order_q.front().len, L);
                    L.order_q.pop();
                }
            } else {
                Leg& L = *legs_[leg_s];
                if (s_is_exec) {
                    ++L.stats.exec_delivered;
                    (void)L.pipe->on_exec_wire_bytes(L.exec_q.front_data(), L.exec_q.front().len);
                    L.exec_q.pop();
                } else {
                    ++L.stats.md_delivered;
                    (void)L.pipe->on_md_datagram(L.md_q.front_data(), L.md_q.front().len);
                    L.md_q.pop();
                }
            }
            flush_router();
        }
    }

    // Per-leg digest, same fold as Backtester::digest() (a 1-leg run equals the single-leg
    // Backtester bit-for-bit).
    [[nodiscard]] RunDigest leg_digest(std::size_t leg) {
        common::Sha256 sha = legs_[leg]->transport.tx_sha256();
        return finalize_run_digest(*legs_[leg]->pipe, sha, legs_[leg]->fills);
    }

    // Combined digest: per-leg digests folded in leg order.
    [[nodiscard]] common::Sha256::Digest digest() {
        common::Sha256 all;
        for (std::size_t i = 0; i < N; ++i) {
            const RunDigest d = leg_digest(i);
            all.update(d.sha.data(), d.sha.size());
        }
        return all.finalize();
    }

    // Operational helpers across all legs simultaneously (e.g. kill all legs together so one
    // leg's halt never leaves another leg quoting unhedged).
    std::size_t trip_kill_switch_all(bool mass_cancel = true) noexcept {
        std::size_t sent = 0;
        for (std::size_t i = 0; i < N; ++i) {
            sent += legs_[i]->pipe->trip_kill_switch(mass_cancel);
        }
        return sent;
    }

    std::size_t cancel_all_open_all() noexcept {
        std::size_t sent = 0;
        for (std::size_t i = 0; i < N; ++i) {
            sent += legs_[i]->pipe->cancel_all_open();
        }
        return sent;
    }

    void clear_kill_switch_all() noexcept {
        for (std::size_t i = 0; i < N; ++i) {
            legs_[i]->pipe->clear_kill_switch();
        }
    }

    [[nodiscard]] Pipe& pipeline(std::size_t leg) noexcept { return *legs_[leg]->pipe; }
    [[nodiscard]] const Pipe& pipeline(std::size_t leg) const noexcept { return *legs_[leg]->pipe; }
    [[nodiscard]] const VenueT& venue(std::size_t leg) const noexcept { return *legs_[leg]->venue; }
    [[nodiscard]] const std::vector<FillRecord>& fills(std::size_t leg) const noexcept { return legs_[leg]->fills; }
    [[nodiscard]] const LegStats& stats(std::size_t leg) const noexcept { return legs_[leg]->stats; }
    [[nodiscard]] int64_t mid_x2(std::size_t leg) const noexcept { return legs_[leg]->venue->mid_x2(); }
    [[nodiscard]] Coordinator& coordinator() noexcept { return *coord_; }
    [[nodiscard]] const Coordinator& coordinator() const noexcept { return *coord_; }
    [[nodiscard]] const LegRouter& router() const noexcept { return router_; }
    [[nodiscard]] common::SimulatedClock& clock() noexcept { return clock_; }

private:
    struct Leg {
        MultiLegBacktester* owner{nullptr};
        std::size_t index{0};
        LegConfig cfg{};
        Strat strat{};
        BtTransport transport{};
        std::unique_ptr<Pipe> pipe;
        std::unique_ptr<VenueT> venue;
        TimedByteQueue md_q{1U << 22};
        TimedByteQueue exec_q{1U << 18};
        TimedByteQueue order_q{1U << 18};
        LatencyPath md_path{};
        LatencyPath order_path{};
        LatencyPath exec_path{};
        std::vector<FillRecord> fills;
        LegStats stats{};

        // venue sink interface
        void emit_md(uint64_t ts, const uint8_t* d, std::size_t n) noexcept {
            md_q.push(md_path.arrival(ts), ++owner->seq_, d, n);
        }
        void emit_exec(uint64_t ts, const uint8_t* d, std::size_t n) noexcept {
            exec_q.push(exec_path.arrival(ts), ++owner->seq_, d, n);
        }
        void on_fill(const FillRecord& f) noexcept { fills.push_back(f); }
        void on_mid(uint64_t, int64_t) noexcept {}

        static void on_order_tx(void* ctx, const uint8_t* d, std::size_t n) {
            auto* self = static_cast<Leg*>(ctx);
            self->order_q.push(self->order_path.arrival(self->owner->clock_.now_ns()), ++self->owner->seq_, d, n);
        }
    };

    static void reset_venue(QueueVenue& v, const MarketRecording& rec, const LegConfig& cfg) {
        QueueVenueConfig q = cfg.queue;
        q.strategy_id = cfg.pipeline.strategy_id;
        v.reset(rec, q);
    }
    static void reset_venue(ExchangeVenue& v, const MarketRecording& rec, const LegConfig& cfg) {
        v.reset(rec, ExchangeVenueConfig{.strategy_id = cfg.pipeline.strategy_id});
    }

    void flush_router() noexcept {
        // decisions queued while handling this event; dispatching may queue more (bounded rounds)
        for (int round = 0; round < 4 && router_.n_ != 0; ++round) {
            std::array<LegRouter::Pending, LegRouter::kMaxPending> batch = router_.pending_;
            const std::size_t n = router_.n_;
            router_.n_ = 0;
            for (std::size_t i = 0; i < n; ++i) {
                if (batch[i].leg >= N) {
                    continue;
                }
                strategy::DecisionBatch one{};
                one.push(batch[i].d);
                (void)legs_[batch[i].leg]->pipe->submit_decisions(one);
            }
        }
    }

    void guard_zeno(uint64_t t_now) noexcept {
        if (t_now == last_event_ts_) {
            if (++same_ts_events_ > 1'000'000) {
                std::fprintf(stderr, "MultiLegBacktester: >1M events at t=%llu ns without time advancing\n",
                             static_cast<unsigned long long>(t_now));
                std::abort();
            }
        } else {
            last_event_ts_ = t_now;
            same_ts_events_ = 0;
        }
    }

    common::SimulatedClock clock_{};
    std::unique_ptr<Coordinator> coord_;
    LegRouter router_{};
    std::array<std::unique_ptr<Leg>, N> legs_{};
    uint64_t seq_{0};
    uint64_t last_event_ts_{0};
    uint64_t same_ts_events_{0};
};

// ---- recording helpers for multi-leg studies ----

// Same exogenous flow as `rec`, every timestamp shifted by `delay_ns`: a venue that sees the same
// market `delay_ns` later (lead-lag / cross-venue arbitrage studies).
[[nodiscard]] inline MarketRecording delayed_copy(const MarketRecording& rec, uint64_t delay_ns) {
    MarketRecording out = rec;
    for (auto& op : out.tape) {
        op.ts_ns += delay_ns;
    }
    for (auto& m : out.md) {
        m.ts_ns += delay_ns;
    }
    return out;
}

}  // namespace llts::backtest
