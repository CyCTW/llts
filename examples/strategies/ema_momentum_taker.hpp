#pragma once

// RD example 2 - active trend / momentum strategy.
//
// Requirement: integer fast/slow EMA crossover on the mid price. When the fast EMA leads the slow
// one by more than a threshold, cross the spread with an aggressive limit (touch + slippage
// ticks, IOC). While in a position, rest a passive DAY take-profit limit at avg +/- tp; on
// stop-loss or signal reversal cancel it and leave with an aggressive IOC. Never exceed
// max_position; cooldown between entries.
//
// Mixed time-in-force per order uses StrategyDecision::tif (the pipeline default stays DAY).
// With passive_take_profit = false every order is IOC (the round-1 version of this example).

#include <cstdint>

#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/strategy/own_order_tracker.hpp"

namespace llts::examples {

struct EmaMomentumConfig {
    uint32_t fast_shift{3};            // alpha = 1/8  (EMA in Q16 fixed point)
    uint32_t slow_shift{6};            // alpha = 1/64
    int64_t entry_threshold_q16{1 << 15};  // 0.5 tick of fast-slow divergence
    uint32_t qty{10};
    int64_t max_position{30};
    int64_t slippage_ticks{1};         // aggressive limit = touch +/- slippage
    int64_t take_profit_ticks{4};
    int64_t stop_loss_ticks{3};
    uint64_t cooldown_ns{1'000'000};
    uint64_t warmup_updates{64};
    bool passive_take_profit{true};
};

class EmaMomentumTaker {
public:
    explicit EmaMomentumTaker(EmaMomentumConfig cfg = {}) noexcept : cfg_(cfg) {}

    void reset() noexcept {
        orders_.reset();
        fast_q16_ = slow_q16_ = 0;
        updates_ = 0;
        last_entry_ns_ = 0;
        pos_ = 0;
        avg_px_ = 0;
        stats_ = {};
    }

    void on_book_update(const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns,
                        strategy::DecisionBatch& out) noexcept {
        out.count = 0;
        if (!tob.has_both()) {
            return;
        }
        const int64_t mid_q16 = (tob.bid_price + tob.ask_price) << 15;
        if (updates_ == 0) {
            fast_q16_ = slow_q16_ = mid_q16;
        } else {
            fast_q16_ += (mid_q16 - fast_q16_) >> cfg_.fast_shift;
            slow_q16_ += (mid_q16 - slow_q16_) >> cfg_.slow_shift;
        }
        ++updates_;
        if (updates_ < cfg_.warmup_updates) {
            return;
        }
        const int64_t signal = fast_q16_ - slow_q16_;

        // ---- in a position: stop / reversal -> IOC out; otherwise keep a passive take-profit
        if (net_pos != 0) {
            const bool is_long = net_pos > 0;
            const int64_t abs_pos = is_long ? net_pos : -net_pos;
            const protocol::Side exit_side = is_long ? protocol::Side::SELL : protocol::Side::BUY;
            const int64_t exit_px = is_long ? tob.bid_price : tob.ask_price;
            const int64_t pnl_ticks = is_long ? exit_px - avg_px_ : avg_px_ - exit_px;
            const bool reversal = is_long ? signal < -cfg_.entry_threshold_q16 : signal > cfg_.entry_threshold_q16;
            const bool stop = pnl_ticks <= -cfg_.stop_loss_ticks || reversal ||
                              (!cfg_.passive_take_profit && pnl_ticks >= cfg_.take_profit_ticks);
            const strategy::OwnOrder* tp = orders_.working(exit_side);
            if (stop) {
                if (tp != nullptr) {
                    if (!tp->change_in_flight) {
                        out.push({.action = strategy::QuoteActionKind::CANCEL_ORDER, .side = exit_side,
                                  .orig_clord_id = tp->clord_id, .price_ticks = 0, .qty = 0});
                        orders_.mark_change_sent(tp->clord_id);
                    }
                    return;  // IOC out once the take-profit is gone
                }
                if (orders_.live_count() != 0) {
                    return;
                }
                const int64_t px = is_long ? tob.bid_price - cfg_.slippage_ticks : tob.ask_price + cfg_.slippage_ticks;
                out.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = exit_side, .orig_clord_id = 0,
                          .price_ticks = px, .qty = static_cast<uint32_t>(abs_pos), .tif = exec::OuchTif::IOC});
                ++stats_.stop_exits;
                return;
            }
            if (cfg_.passive_take_profit && orders_.live_count() == 0) {
                const int64_t px = is_long ? avg_px_ + cfg_.take_profit_ticks : avg_px_ - cfg_.take_profit_ticks;
                out.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = exit_side, .orig_clord_id = 0,
                          .price_ticks = px, .qty = static_cast<uint32_t>(abs_pos), .tif = exec::OuchTif::DAY});
                ++stats_.take_profit_orders;
            }
            return;  // flat before the next entry
        }
        // ---- flat: entries
        if (orders_.live_count() != 0) {
            return;
        }
        if (last_entry_ns_ != 0 && now_ns - last_entry_ns_ < cfg_.cooldown_ns) {
            return;
        }
        if (signal > cfg_.entry_threshold_q16 && static_cast<int64_t>(cfg_.qty) <= cfg_.max_position) {
            out.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::BUY, .orig_clord_id = 0,
                      .price_ticks = tob.ask_price + cfg_.slippage_ticks, .qty = cfg_.qty, .tif = exec::OuchTif::IOC});
        } else if (signal < -cfg_.entry_threshold_q16 && static_cast<int64_t>(cfg_.qty) <= cfg_.max_position) {
            out.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = protocol::Side::SELL, .orig_clord_id = 0,
                      .price_ticks = tob.bid_price - cfg_.slippage_ticks, .qty = cfg_.qty, .tif = exec::OuchTif::IOC});
        }
        if (out.count != 0) {
            last_entry_ns_ = now_ns;
            ++stats_.entries;
        }
    }

    void on_decision_rejected(const strategy::StrategyDecision& d, protocol::RejectReason) noexcept {
        ++stats_.local_rejects;
        if (d.action != strategy::QuoteActionKind::NEW_ORDER) {
            orders_.on_local_reject(d.orig_clord_id);
        }
    }

    void on_order_submitted(protocol::Side side, uint64_t id, int64_t px, uint32_t qty) noexcept {
        orders_.add(side, id, px, qty);
    }

    void on_exec_report(const exec::OuchOutboundDecoded& rpt) noexcept {
        strategy::OwnFill f{};
        if (!orders_.on_exec_report(rpt, &f)) {
            return;
        }
        ++stats_.fills;
        // strategy-side position / average price (the pipeline only hands net_pos to on_book_update)
        const int64_t signed_qty = f.side == protocol::Side::BUY ? f.qty : -f.qty;
        const int64_t new_pos = pos_ + signed_qty;
        if (pos_ == 0 || (pos_ > 0) == (signed_qty > 0)) {
            const int64_t abs_old = pos_ >= 0 ? pos_ : -pos_;
            const int64_t abs_new = new_pos >= 0 ? new_pos : -new_pos;
            avg_px_ = abs_new == 0 ? 0 : (avg_px_ * abs_old + f.price_ticks * f.qty) / abs_new;
        } else if (new_pos != 0 && (new_pos > 0) != (pos_ > 0)) {
            avg_px_ = f.price_ticks;  // flipped through zero
        } else if (new_pos == 0) {
            avg_px_ = 0;
        }
        pos_ = new_pos;
    }

    struct Stats {
        uint64_t entries{0};
        uint64_t stop_exits{0};
        uint64_t take_profit_orders{0};
        uint64_t fills{0};
        uint64_t local_rejects{0};
    };
    [[nodiscard]] const Stats& stats() const noexcept { return stats_; }
    [[nodiscard]] const strategy::OwnOrderTracker<>& tracker() const noexcept { return orders_; }
    [[nodiscard]] int64_t strategy_position() const noexcept { return pos_; }

private:
    EmaMomentumConfig cfg_{};
    strategy::OwnOrderTracker<> orders_{};
    int64_t fast_q16_{0};
    int64_t slow_q16_{0};
    uint64_t updates_{0};
    uint64_t last_entry_ns_{0};
    int64_t pos_{0};
    int64_t avg_px_{0};
    Stats stats_{};
};

static_assert(strategy::StrategyConcept<EmaMomentumTaker>);
static_assert(strategy::HasDecisionRejectHook<EmaMomentumTaker>);

}  // namespace llts::examples
