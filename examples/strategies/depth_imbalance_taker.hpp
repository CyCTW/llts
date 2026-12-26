#pragma once

// RD example 7 - Multi-level (Top-5) Depth Imbalance & Sweep-Cost Taker.
//
// Requirement: read Top-5 bid/ask levels (not just Level-1 TopOfBook) via the optional
// HasBookDepthHook (`on_book_depth`). Enter when 5-level depth imbalance exceeds a threshold AND
// the estimated sweep VWAP across visible levels has acceptable slippage vs touch. Exit on
// take-profit (passive DAY) or stop-loss / imbalance reversal (MARKET order).

#include <cstdint>

#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/strategy/own_order_book.hpp"

namespace llts::examples {

struct DepthImbalanceConfig {
    std::size_t depth_levels{5};
    int64_t imbalance_threshold_bps{3000};  // 30% 5-level imbalance
    int64_t max_sweep_slippage_ticks{2};    // max VWAP slippage above/below touch
    uint32_t qty{10};
    int64_t max_position{30};
    int64_t take_profit_ticks{3};
    int64_t stop_loss_ticks{3};
    uint64_t cooldown_ns{1'000'000};
};

class DepthImbalanceTaker {
public:
    explicit DepthImbalanceTaker(DepthImbalanceConfig cfg = {}) noexcept : cfg_(cfg) {}

    void reset() noexcept {
        orders_.reset();
        last_entry_ns_ = 0;
        ioc_id_ = 0;
        pos_ = 0;
        avg_px_ = 0;
        stats_ = {};
    }

    // Fallback StrategyConcept entry point (wraps TopOfBook as a 1-level BookDepth).
    void on_book_update(const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns,
                        strategy::DecisionBatch& out) noexcept {
        md::BookDepth<5> d{};
        d.tob = tob;
        if (tob.has_bid()) {
            d.bids[0] = protocol::PriceQty{tob.bid_price, tob.bid_qty};
            d.bid_levels = 1;
        }
        if (tob.has_ask()) {
            d.asks[0] = protocol::PriceQty{tob.ask_price, tob.ask_qty};
            d.ask_levels = 1;
        }
        on_book_depth(d, net_pos, now_ns, out);
    }

    // Optional HasBookDepthHook: invoked directly by TradingPipeline with live Top-5 levels.
    void on_book_depth(const md::BookDepth<5>& depth, int64_t net_pos, uint64_t now_ns,
                       strategy::DecisionBatch& out) noexcept {
        out.count = 0;
        ++stats_.depth_callbacks;
        if (!depth.tob.has_both()) {
            return;
        }
        if (depth.bid_levels > 1 || depth.ask_levels > 1) {
            ++stats_.multi_level_ticks;
        }
        // Exclude our own resting orders within the visible top-N levels so our own passive TP
        // quote does not bias depth imbalance against itself (avoids self-echo cancel/repost).
        int64_t bq = depth.bid_depth_qty(cfg_.depth_levels);
        int64_t aq = depth.ask_depth_qty(cfg_.depth_levels);
        const std::size_t bl = cfg_.depth_levels < depth.bid_levels ? cfg_.depth_levels : depth.bid_levels;
        const std::size_t al = cfg_.depth_levels < depth.ask_levels ? cfg_.depth_levels : depth.ask_levels;
        const int64_t worst_bid = bl > 0 ? depth.bids[bl - 1].price_ticks : 0;
        const int64_t worst_ask = al > 0 ? depth.asks[al - 1].price_ticks : 0;
        orders_.for_each_order(protocol::Side::BUY, strategy::leg::kCurrent, [&](const auto& o) noexcept {
            if (bl == 0 || o.price_ticks < worst_bid) {
                return false;  // best price first: the rest is further out
            }
            bq = bq > o.leaves_qty ? (bq - o.leaves_qty) : 0;
            return true;
        });
        orders_.for_each_order(protocol::Side::SELL, strategy::leg::kCurrent, [&](const auto& o) noexcept {
            if (al == 0 || o.price_ticks > worst_ask) {
                return false;
            }
            aq = aq > o.leaves_qty ? (aq - o.leaves_qty) : 0;
            return true;
        });
        const int64_t total_q = bq + aq;
        const int64_t imb_bps =
            total_q > 0 ? static_cast<int64_t>((static_cast<__int128>(bq - aq) * 10'000) / total_q) : 0;

        // ---- manage open position ----
        if (net_pos != 0) {
            const bool is_long = net_pos > 0;
            const int64_t abs_pos = is_long ? net_pos : -net_pos;
            const protocol::Side exit_side = is_long ? protocol::Side::SELL : protocol::Side::BUY;
            const int64_t exit_touch = is_long ? depth.tob.bid_price : depth.tob.ask_price;
            const int64_t pnl_ticks = is_long ? (exit_touch - avg_px_) : (avg_px_ - exit_touch);
            const bool reversal = is_long ? (imb_bps < -cfg_.imbalance_threshold_bps)
                                          : (imb_bps > cfg_.imbalance_threshold_bps);
            const bool stop = pnl_ticks <= -cfg_.stop_loss_ticks || reversal;
            const strategy::OwnOrderView* tp = orders_.first(exit_side, strategy::leg::kAll);
            if (stop) {
                if (tp != nullptr) {
                    // The take-profit order makes room for the exit. The exit itself is an IOC order that
                    // ends on its own: canceling it would only send it again, later.
                    if (!tp->changing() && tp->clord_id != ioc_id_) {
                        out.push({.action = strategy::QuoteActionKind::CANCEL_ORDER,
                                  .side = exit_side,
                                  .orig_clord_id = tp->clord_id});
                    }
                    return;
                }
                if (orders_.size() != 0) {
                    return;
                }
                out.push({.action = strategy::QuoteActionKind::NEW_ORDER,
                          .side = exit_side,
                          .orig_clord_id = 0,
                          .price_ticks = 0,
                          .qty = static_cast<uint32_t>(abs_pos),
                          .tif = exec::OuchTif::IOC,
                          .order_type = exec::OuchOrderType::MARKET});
                ++stats_.market_exits;
                return;
            }
            if (orders_.size() == 0) {
                const int64_t tp_px = is_long ? (avg_px_ + cfg_.take_profit_ticks)
                                              : (avg_px_ - cfg_.take_profit_ticks);
                if (tp_px > 0) {
                    out.push({.action = strategy::QuoteActionKind::NEW_ORDER,
                              .side = exit_side,
                              .orig_clord_id = 0,
                              .price_ticks = tp_px,
                              .qty = static_cast<uint32_t>(abs_pos),
                              .tif = exec::OuchTif::DAY});
                    ++stats_.tp_orders;
                }
            }
            return;
        }

        // ---- flat: evaluate 5-level depth imbalance + sweep-VWAP cost ----
        if (orders_.size() != 0) {
            return;
        }
        if (last_entry_ns_ != 0 && now_ns >= last_entry_ns_ && (now_ns - last_entry_ns_) < cfg_.cooldown_ns) {
            return;
        }
        if (static_cast<int64_t>(cfg_.qty) > cfg_.max_position) {
            return;
        }
        if (imb_bps >= cfg_.imbalance_threshold_bps) {
            const int64_t vwap = depth.sweep_vwap_ticks(protocol::Side::BUY, cfg_.qty);
            if (vwap > 0 && (vwap - depth.tob.ask_price) <= cfg_.max_sweep_slippage_ticks) {
                out.push({.action = strategy::QuoteActionKind::NEW_ORDER,
                          .side = protocol::Side::BUY,
                          .orig_clord_id = 0,
                          .price_ticks = vwap + cfg_.max_sweep_slippage_ticks,
                          .qty = cfg_.qty,
                          .tif = exec::OuchTif::IOC});
                last_entry_ns_ = now_ns;
                ++stats_.entries;
            } else {
                ++stats_.sweep_skips;
            }
        } else if (imb_bps <= -cfg_.imbalance_threshold_bps) {
            const int64_t vwap = depth.sweep_vwap_ticks(protocol::Side::SELL, cfg_.qty);
            if (vwap > 0 && (depth.tob.bid_price - vwap) <= cfg_.max_sweep_slippage_ticks) {
                const int64_t px = vwap > cfg_.max_sweep_slippage_ticks ? (vwap - cfg_.max_sweep_slippage_ticks) : 1;
                out.push({.action = strategy::QuoteActionKind::NEW_ORDER,
                          .side = protocol::Side::SELL,
                          .orig_clord_id = 0,
                          .price_ticks = px,
                          .qty = cfg_.qty,
                          .tif = exec::OuchTif::IOC});
                last_entry_ns_ = now_ns;
                ++stats_.entries;
            } else {
                ++stats_.sweep_skips;
            }
        }
    }

    void on_order_submitted(protocol::Side side, uint64_t id, int64_t px, uint32_t qty) noexcept {
        (void)orders_.on_order_submitted(side, id, px, qty);
    }

    void on_order_state(const strategy::OrderStateEvent& e) noexcept {
        orders_.on_order_state(e);
        if (e.action == protocol::OrderAction::NEW && e.tif == exec::OuchTif::IOC) {
            ioc_id_ = e.clord_id;  // entries and exits; the take-profit order is a DAY order
        }
    }

    void on_exec_report(const exec::OuchOutboundDecoded& rpt) noexcept {
        strategy::OwnFill f{};
        if (!orders_.on_exec_report(rpt, &f)) {
            return;
        }
        ++stats_.fills;
        const int64_t signed_qty = f.side == protocol::Side::BUY ? f.qty : -f.qty;
        const int64_t new_pos = pos_ + signed_qty;
        if (pos_ == 0 || (pos_ > 0) == (signed_qty > 0)) {
            const int64_t abs_old = pos_ >= 0 ? pos_ : -pos_;
            const int64_t abs_new = new_pos >= 0 ? new_pos : -new_pos;
            avg_px_ = abs_new == 0 ? 0 : (avg_px_ * abs_old + f.price_ticks * f.qty) / abs_new;
        } else if (new_pos != 0 && (new_pos > 0) != (pos_ > 0)) {
            avg_px_ = f.price_ticks;
        } else if (new_pos == 0) {
            avg_px_ = 0;
        }
        pos_ = new_pos;
    }

    void on_decision_rejected(const strategy::StrategyDecision&, protocol::RejectReason) noexcept {
        ++stats_.local_rejects;
    }

    struct Stats {
        uint64_t depth_callbacks{0};
        uint64_t multi_level_ticks{0};
        uint64_t entries{0};
        uint64_t sweep_skips{0};
        uint64_t tp_orders{0};
        uint64_t market_exits{0};
        uint64_t fills{0};
        uint64_t local_rejects{0};
    };

    [[nodiscard]] const Stats& stats() const noexcept { return stats_; }
    [[nodiscard]] int64_t strategy_position() const noexcept { return pos_; }
    [[nodiscard]] const strategy::OwnOrderBook<16>& orders() const noexcept { return orders_; }

private:
    DepthImbalanceConfig cfg_{};
    strategy::OwnOrderBook<16> orders_{};
    uint64_t last_entry_ns_{0};
    uint64_t ioc_id_{0};  // the last order that does not rest: one at a time
    int64_t pos_{0};
    int64_t avg_px_{0};
    Stats stats_{};
};

static_assert(strategy::StrategyConcept<DepthImbalanceTaker>);
static_assert(strategy::HasOrderStateHook<DepthImbalanceTaker>);
static_assert(strategy::HasDecisionRejectHook<DepthImbalanceTaker>);
static_assert(strategy::HasBookDepthHook<DepthImbalanceTaker>);

}  // namespace llts::examples
