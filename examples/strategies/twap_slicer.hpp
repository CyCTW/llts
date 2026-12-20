#pragma once

// RD example 6 - Execution / TWAP child-order slicer (passive-to-aggressive + MARKET fallback).
//
// Requirement: execute a parent order of `target_qty` shares (BUY or SELL) across `num_slices`
// uniform time slices over `duration_ns`.
//   * Start of each slice: post a passive DAY child order at the near touch (join bid / ask).
//   * After `passive_timeout_ns` with unfilled leaves: cross the spread via REPLACE_ORDER with
//     tif = IOC (leaves nothing resting if only partially filled), intentionally omitting
//     dec.side on the replace to verify local STP resolves side from the OMS record.
//   * On the final slice deadline (or urgency fallback): sweep remaining quantity with a true
//     OuchOrderType::MARKET order (price_ticks = 0; risk evaluates notional against BBO mid).
//   * Exposes `on_timer(now_ns, tob, net_pos, out)` so a harness can drive slices at exact wall /
//     virtual timestamps via Backtester::run_until() + pipeline().submit_decisions() even if market
//     data pauses.
//   * Hard invariant: executed + working quantity never overshoots `target_qty`.

#include <algorithm>
#include <cstdint>

#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/strategy/own_order_tracker.hpp"

namespace llts::examples {

struct TwapSlicerConfig {
    protocol::Side side{protocol::Side::BUY};
    int64_t target_qty{60};
    uint32_t num_slices{6};
    uint64_t duration_ns{600'000'000};       // 600 ms total schedule
    uint64_t passive_timeout_ns{40'000'000}; // 40 ms passive window before crossing IOC
    int64_t aggressive_slippage_ticks{2};
    bool market_sweep_on_deadline{true};
};

class TwapSlicer {
public:
    explicit TwapSlicer(TwapSlicerConfig cfg = {}) noexcept : cfg_(cfg) {}

    void reset() noexcept {
        orders_.reset();
        start_ns_ = 0;
        slice_posted_ns_ = 0;
        slice_idx_ = 0;
        filled_qty_ = 0;
        escalated_ = false;
        market_swept_ = false;
        stats_ = {};
    }

    void on_book_update(const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns,
                        strategy::DecisionBatch& out) noexcept {
        evaluate(tob, net_pos, now_ns, out);
    }

    // Timer-driven entry point for Backtester::run_until() + TradingPipeline::submit_decisions().
    void on_timer(const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns,
                  strategy::DecisionBatch& out) noexcept {
        ++stats_.timer_ticks;
        evaluate(tob, net_pos, now_ns, out);
    }

    void on_order_submitted(protocol::Side side, uint64_t id, int64_t px, uint32_t qty) noexcept {
        orders_.add(side, id, px, qty);
    }

    void on_exec_report(const exec::OuchOutboundDecoded& rpt) noexcept {
        strategy::OwnFill fill{};
        if (orders_.on_exec_report(rpt, &fill)) {
            filled_qty_ += fill.qty;
            ++stats_.fills;
        }
    }

    void on_decision_rejected(const strategy::StrategyDecision& d, protocol::RejectReason) noexcept {
        ++stats_.local_rejects;
        if (d.action != strategy::QuoteActionKind::NEW_ORDER) {
            orders_.on_local_reject(d.orig_clord_id);
        }
    }

    struct Stats {
        uint64_t passive_slices{0};
        uint64_t ioc_replaces{0};
        uint64_t market_sweeps{0};
        uint64_t fills{0};
        uint64_t local_rejects{0};
        uint64_t timer_ticks{0};
    };

    [[nodiscard]] const Stats& stats() const noexcept { return stats_; }
    [[nodiscard]] int64_t filled_qty() const noexcept { return filled_qty_; }
    [[nodiscard]] bool done() const noexcept { return filled_qty_ >= cfg_.target_qty; }
    [[nodiscard]] const strategy::OwnOrderTracker<>& tracker() const noexcept { return orders_; }

private:
    void evaluate(const md::TopOfBook& tob, int64_t /*net_pos*/, uint64_t now_ns,
                  strategy::DecisionBatch& out) noexcept {
        out.count = 0;
        if (!tob.has_both() || cfg_.target_qty <= 0 || cfg_.num_slices == 0 || done()) {
            return;
        }
        if (start_ns_ == 0) {
            start_ns_ = now_ns;
        }
        const uint64_t elapsed = now_ns >= start_ns_ ? (now_ns - start_ns_) : 0;
        const uint64_t slice_period = cfg_.duration_ns / cfg_.num_slices;
        const bool past_deadline = elapsed >= cfg_.duration_ns;
        const int64_t remaining_total = cfg_.target_qty - filled_qty_;
        const int64_t working = orders_.working_qty(cfg_.side);
        const strategy::OwnOrder* live = orders_.working(cfg_.side);

        // 1) Past parent deadline: cancel any resting child order, then sweep remaining with MARKET.
        if (past_deadline && cfg_.market_sweep_on_deadline) {
            if (live != nullptr) {
                if (!live->change_in_flight) {
                    out.push({.action = strategy::QuoteActionKind::CANCEL_ORDER,
                              .side = cfg_.side,
                              .orig_clord_id = live->clord_id});
                    orders_.mark_change_sent(live->clord_id);
                }
                return;
            }
            if (!market_swept_ && remaining_total > 0 && orders_.live_count() == 0) {
                out.push({.action = strategy::QuoteActionKind::NEW_ORDER,
                          .side = cfg_.side,
                          .orig_clord_id = 0,
                          .price_ticks = 0,  // MARKET order: risk evaluates notional via BBO mid
                          .qty = static_cast<uint32_t>(remaining_total),
                          .tif = exec::OuchTif::IOC,
                          .order_type = exec::OuchOrderType::MARKET});
                market_swept_ = true;
                ++stats_.market_sweeps;
            }
            return;
        }

        // 2) Active child order: if passive window expired, convert it to an aggressive IOC replace.
        if (live != nullptr) {
            if (!escalated_ && !live->change_in_flight &&
                now_ns >= slice_posted_ns_ && (now_ns - slice_posted_ns_) >= cfg_.passive_timeout_ns) {
                const int64_t agg_px = cfg_.side == protocol::Side::BUY
                                           ? (tob.ask_price + cfg_.aggressive_slippage_ticks)
                                           : (tob.bid_price - cfg_.aggressive_slippage_ticks);
                if (agg_px > 0) {
                    // Omit .side intentionally: OMS and PipelineRiskGuard::local_stp must resolve
                    // the order's side from orig_clord_id.
                    out.push({.action = strategy::QuoteActionKind::REPLACE_ORDER,
                              .orig_clord_id = live->clord_id,
                              .price_ticks = agg_px,
                              .qty = static_cast<uint32_t>(live->leaves_qty),
                              .tif = exec::OuchTif::IOC});
                    orders_.mark_change_sent(live->clord_id);
                    escalated_ = true;
                    ++stats_.ioc_replaces;
                }
            }
            return;
        }

        // 3) No working child order: check whether the schedule allows posting the next slice.
        if (working > 0 || orders_.live_count() != 0) {
            return;
        }
        const uint64_t due_slices =
            slice_period == 0 ? cfg_.num_slices : std::min<uint64_t>(cfg_.num_slices, 1 + elapsed / slice_period);
        const int64_t target_by_now =
            static_cast<int64_t>((static_cast<__int128>(cfg_.target_qty) * due_slices) / cfg_.num_slices);
        const int64_t deficit = std::min(remaining_total, target_by_now - filled_qty_);
        if (deficit <= 0) {
            return;
        }
        const int64_t passive_px = cfg_.side == protocol::Side::BUY ? tob.bid_price : tob.ask_price;
        if (passive_px <= 0) {
            return;
        }
        out.push({.action = strategy::QuoteActionKind::NEW_ORDER,
                  .side = cfg_.side,
                  .orig_clord_id = 0,
                  .price_ticks = passive_px,
                  .qty = static_cast<uint32_t>(deficit),
                  .tif = exec::OuchTif::DAY,
                  .order_type = exec::OuchOrderType::LIMIT});
        slice_posted_ns_ = now_ns;
        escalated_ = false;
        ++slice_idx_;
        ++stats_.passive_slices;
    }

    TwapSlicerConfig cfg_{};
    strategy::OwnOrderTracker<> orders_{};
    uint64_t start_ns_{0};
    uint64_t slice_posted_ns_{0};
    uint32_t slice_idx_{0};
    int64_t filled_qty_{0};
    bool escalated_{false};
    bool market_swept_{false};
    Stats stats_{};
};

static_assert(strategy::StrategyConcept<TwapSlicer>);
static_assert(strategy::HasDecisionRejectHook<TwapSlicer>);

}  // namespace llts::examples
