#pragma once

// RD example 3 - event / risk triggered controls around any strategy (spec kill-switch layer L1,
// "strategy-internal circuit breaker").
//
// RiskGuarded<Inner> wraps another StrategyConcept and filters its decisions:
//   * drawdown stop  : strategy-side PnL (fills + mid mark) falls max_drawdown_ticks below its peak
//                      -> halt: no new orders, cancel every working order (2 per tick), stay halted;
//   * position cap   : a NEW / up-sizing REPLACE is dropped if position + working qty on that side
//                      + qty would exceed max_position (counts in-flight quotes, unlike net_pos);
//   * self-trade     : a NEW / REPLACE priced through one of our own working orders on the other
//                      side is dropped (the venue's STP would otherwise cancel it - or self-trade).
//
// The framework-level counterparts (pipeline kill switch + mass cancel, risk::RiskLimits loss /
// rate / local STP) act below the strategy; this wrapper shows what a strategy can enforce itself.

#include <cstdint>

#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/strategy/order_queue.hpp"
#include "llts/strategy/order_state.hpp"
#include "llts/strategy/own_order_book.hpp"

namespace llts::examples {

struct RiskGuardConfig {
    int64_t max_drawdown_ticks{20'000};
    int64_t max_position{60};
};

template <typename Inner>
class RiskGuarded {
public:
    RiskGuarded() noexcept = default;
    explicit RiskGuarded(Inner inner, RiskGuardConfig cfg = {}) noexcept : inner_(inner), cfg_(cfg) {}

    void reset() noexcept {
        inner_.reset();
        orders_.reset();
        cash_ = 0;
        pos_ = 0;
        peak_ = 0;
        halted_ = false;
        stats_ = {};
    }

    void on_book_update(const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns,
                        strategy::DecisionBatch& out) noexcept {
        run_guarded(tob, net_pos, now_ns, out,
                    [&](strategy::DecisionBatch& inner_out) noexcept {
                        inner_.on_book_update(tob, net_pos, now_ns, inner_out);
                    });
    }

    // Preserve HasBookDepthHook when wrapping a Top-5 depth strategy (e.g. DepthImbalanceTaker).
    void on_book_depth(const md::BookDepth<5>& depth, int64_t net_pos, uint64_t now_ns,
                       strategy::DecisionBatch& out) noexcept
        requires strategy::HasBookDepthHook<Inner>
    {
        run_guarded(depth.tob, net_pos, now_ns, out,
                    [&](strategy::DecisionBatch& inner_out) noexcept {
                        inner_.on_book_depth(depth, net_pos, now_ns, inner_out);
                    });
    }

    void on_order_submitted(protocol::Side side, uint64_t id, int64_t px, uint32_t qty) noexcept {
        (void)orders_.on_order_submitted(side, id, px, qty);
        inner_.on_order_submitted(side, id, px, qty);
    }

    void on_exec_report(const exec::OuchOutboundDecoded& rpt) noexcept {
        strategy::OwnFill f{};
        if (orders_.on_exec_report(rpt, &f)) {
            const int64_t signed_qty = f.side == protocol::Side::BUY ? f.qty : -f.qty;
            pos_ += signed_qty;
            cash_ -= signed_qty * f.price_ticks;
        }
        inner_.on_exec_report(rpt);
    }

    void on_decision_rejected(const strategy::StrategyDecision& d, protocol::RejectReason why) noexcept {
        reject_to_inner(d, why);
    }

    void on_order_state(const strategy::OrderStateEvent& e) noexcept {
        orders_.on_order_state(e);
        if constexpr (strategy::HasOrderStateHook<Inner>) {
            inner_.on_order_state(e);
        }
    }

    // Preserve HasQueueConfig of the inner strategy.
    [[nodiscard]] strategy::QueueConfig queue_config() const noexcept
        requires strategy::HasQueueConfig<Inner>
    {
        return inner_.queue_config();
    }

    struct Stats {
        uint64_t halts{0};
        uint64_t cap_blocks{0};
        uint64_t stp_blocks{0};
    };
    [[nodiscard]] const Stats& stats() const noexcept { return stats_; }
    [[nodiscard]] bool halted() const noexcept { return halted_; }
    [[nodiscard]] int64_t strategy_position() const noexcept { return pos_; }
    [[nodiscard]] const strategy::OwnOrderBook<16>& orders() const noexcept { return orders_; }
    [[nodiscard]] const Inner& inner() const noexcept { return inner_; }

private:
    template <typename CallInnerFn>
    void run_guarded(const md::TopOfBook& tob, int64_t /*net_pos*/, uint64_t /*now_ns*/,
                     strategy::DecisionBatch& out, CallInnerFn&& call_inner) noexcept {
        out.count = 0;
        if (tob.has_both() && !halted_) {
            const int64_t pnl = cash_ + pos_ * tob.mid_price_ticks();
            peak_ = pnl > peak_ ? pnl : peak_;
            if (peak_ - pnl >= cfg_.max_drawdown_ticks) {
                halted_ = true;
                ++stats_.halts;
            }
        }
        if (halted_) {
            for (const protocol::Side side : {protocol::Side::BUY, protocol::Side::SELL}) {
                orders_.for_each_order(side, strategy::leg::kCurrent, [&](const strategy::OwnOrderView& o) noexcept {
                    if (!o.changing() && out.count < out.items.size()) {
                        out.push({.action = strategy::QuoteActionKind::CANCEL_ORDER, .side = o.side,
                                  .orig_clord_id = o.clord_id, .price_ticks = 0, .qty = 0});
                    }
                    return out.count < out.items.size();
                });
            }
            return;
        }
        strategy::DecisionBatch inner_out{};
        call_inner(inner_out);
        for (std::size_t i = 0; i < inner_out.count; ++i) {
            const auto& d = inner_out.items[i];
            if (d.action == strategy::QuoteActionKind::NEW_ORDER || d.action == strategy::QuoteActionKind::REPLACE_ORDER) {
                if (exceeds_cap(d)) {
                    ++stats_.cap_blocks;
                    reject_to_inner(d, protocol::RejectReason::RISK_LIMIT);
                    continue;
                }
                if (crosses_own(d)) {
                    ++stats_.stp_blocks;
                    reject_to_inner(d, protocol::RejectReason::SELF_TRADE);
                    continue;
                }
            }
            out.push(d);
        }
    }

    [[nodiscard]] protocol::Side resolve_side(const strategy::StrategyDecision& d) const noexcept {
        if (d.action == strategy::QuoteActionKind::REPLACE_ORDER) {
            if (const strategy::OwnOrderView* o = orders_.find(d.orig_clord_id)) {
                return o->side;
            }
        }
        return d.side;
    }

    void reject_to_inner(const strategy::StrategyDecision& d, protocol::RejectReason why) noexcept {
        if constexpr (strategy::HasDecisionRejectHook<Inner>) {
            inner_.on_decision_rejected(d, why);
        }
    }

    [[nodiscard]] bool exceeds_cap(const strategy::StrategyDecision& d) const noexcept {
        const protocol::Side side = resolve_side(d);
        if (side != protocol::Side::BUY && side != protocol::Side::SELL) {
            return false;
        }
        const int64_t working = orders_.total(side, strategy::leg::kCurrent).qty;
        int64_t add = d.qty;
        if (d.action == strategy::QuoteActionKind::REPLACE_ORDER) {
            const strategy::OwnOrderView* o = orders_.find(d.orig_clord_id);
            add -= o != nullptr ? o->leaves_qty : 0;  // only the up-sizing counts
        }
        return side == protocol::Side::BUY ? pos_ + working + add > cfg_.max_position
                                           : pos_ - working - add < -cfg_.max_position;
    }

    [[nodiscard]] bool crosses_own(const strategy::StrategyDecision& d) const noexcept {
        const protocol::Side side = resolve_side(d);
        if (side != protocol::Side::BUY && side != protocol::Side::SELL) {
            return false;
        }
        const bool is_market = d.action == strategy::QuoteActionKind::NEW_ORDER &&
                               d.order_type == exec::OuchOrderType::MARKET;
        bool hit = false;
        const protocol::Side other = side == protocol::Side::BUY ? protocol::Side::SELL : protocol::Side::BUY;
        orders_.for_each_order(other, strategy::leg::kCurrent, [&](const strategy::OwnOrderView& o) noexcept {
            hit = is_market || (side == protocol::Side::BUY ? o.price_ticks <= d.price_ticks
                                                            : o.price_ticks >= d.price_ticks);
            return false;  // best price first: the others cross only if this one does
        });
        return hit;
    }

    Inner inner_{};
    RiskGuardConfig cfg_{};
    strategy::OwnOrderBook<16> orders_{};
    int64_t cash_{0};
    int64_t pos_{0};
    int64_t peak_{0};
    bool halted_{false};
    Stats stats_{};
};

}  // namespace llts::examples
