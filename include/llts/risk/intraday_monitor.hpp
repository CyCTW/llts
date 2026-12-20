#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

#include "llts/common/platform.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::risk {

using IntradayBreachMask = uint32_t;

inline constexpr IntradayBreachMask kBreachNone = 0U;
inline constexpr IntradayBreachMask kBreachDailyLoss = 1U << 0;
inline constexpr IntradayBreachMask kBreachMaxDrawdown = 1U << 1;
inline constexpr IntradayBreachMask kBreachOtrExceeded = 1U << 2;
inline constexpr IntradayBreachMask kBreachConsecutiveRejects = 1U << 3;
inline constexpr IntradayBreachMask kBreachUnackedOrderAge = 1U << 4;

enum class EscalationAction : uint8_t {
    NONE = 0,
    STRATEGY_KILL = 1,
    LEVEL1_REDUCE_ONLY = 2,
    LEVEL2_HARD_FLATTEN = 3,
    LEVEL3_OOB_DISCONNECT = 4,
};

struct IntradayMonitorConfig {
    int64_t soft_loss_limit_ticks{500'000};      // -> LEVEL1_REDUCE_ONLY
    int64_t hard_loss_limit_ticks{1'000'000};    // -> LEVEL2_HARD_FLATTEN
    int64_t max_drawdown_ticks{750'000};         // -> LEVEL2_HARD_FLATTEN
    uint64_t max_otr_ratio{50};                  // Max order_msgs / max(1, trades)
    uint64_t min_orders_for_otr{100};            // Warmup floor before checking OTR
    uint32_t max_consecutive_rejects{10};        // -> STRATEGY_KILL
    uint64_t max_unacked_order_age_ns{500'000'000ULL};  // 500 ms -> LEVEL3_OOB_DISCONNECT
};

struct IntradaySnapshot {
    int64_t net_position{0};
    int64_t cash_ticks{0};
    int64_t realized_pnl_ticks{0};
    int64_t unrealized_pnl_ticks{0};
    int64_t total_mtm_pnl_ticks{0};
    int64_t peak_mtm_pnl_ticks{0};
    int64_t current_drawdown_ticks{0};
    int64_t max_drawdown_ticks{0};
    uint64_t total_order_msgs{0};
    uint64_t total_trades{0};
    uint32_t consecutive_rejects{0};
    uint64_t oldest_unacked_age_ns{0};
    IntradayBreachMask breach_mask{kBreachNone};
    EscalationAction recommended_action{EscalationAction::NONE};
};

// Tier 2 Warm-Path Intraday Risk Monitor (zero heap allocations, pure integer fixed-point PnL).
template <std::size_t MaxUnackedOrders = 256>
class IntradayRiskMonitor {
public:
    explicit IntradayRiskMonitor(IntradayMonitorConfig cfg = {}) noexcept { reset(cfg); }

    void reset(IntradayMonitorConfig cfg = {}) noexcept {
        cfg_ = cfg;
        net_position_ = 0;
        cash_ticks_ = 0;
        open_cost_ticks_ = 0;
        realized_pnl_ticks_ = 0;
        peak_mtm_pnl_ticks_ = 0;
        max_drawdown_ticks_ = 0;
        total_order_msgs_ = 0;
        total_trades_ = 0;
        consecutive_rejects_ = 0;
        unacked_.fill(UnackedSlot{});
        unacked_count_ = 0;
    }

    void update_config(const IntradayMonitorConfig& cfg) noexcept { cfg_ = cfg; }
    [[nodiscard]] const IntradayMonitorConfig& config() const noexcept { return cfg_; }

    // Record an outbound order message (New / Replace / Cancel) for OTR & unacked tracking.
    void on_order_sent(uint64_t clord_id, uint64_t now_ns, bool track_unacked = true) noexcept {
        ++total_order_msgs_;
        if (!track_unacked || clord_id == 0) {
            return;
        }
        for (auto& slot : unacked_) {
            if (!slot.active) {
                slot.client_order_id = clord_id;
                slot.submit_ts_ns = now_ns;
                slot.active = true;
                ++unacked_count_;
                return;
            }
        }
    }

    void on_order_acked(uint64_t clord_id) noexcept {
        consecutive_rejects_ = 0;
        remove_unacked(clord_id);
    }

    void on_order_rejected(uint64_t clord_id) noexcept {
        ++consecutive_rejects_;
        remove_unacked(clord_id);
    }

    void on_order_canceled(uint64_t clord_id) noexcept { remove_unacked(clord_id); }

    // Record a confirmed fill: updates exact realized PnL, open cost basis, cash, position & trades.
    void on_fill(uint64_t clord_id, protocol::Side side, int64_t fill_qty,
                 int64_t fill_price_ticks) noexcept {
        if (fill_qty <= 0 || fill_price_ticks <= 0) {
            return;
        }
        consecutive_rejects_ = 0;
        remove_unacked(clord_id);
        ++total_trades_;

        const int64_t signed_qty = (side == protocol::Side::BUY) ? fill_qty : -fill_qty;
        const __int128 notional =
            static_cast<__int128>(fill_qty) * static_cast<__int128>(fill_price_ticks);

        if (side == protocol::Side::BUY) {
            cash_ticks_ -= static_cast<int64_t>(notional);
        } else {
            cash_ticks_ += static_cast<int64_t>(notional);
        }

        // Exact average-cost realized PnL accounting (pure integer):
        //   - Same direction (or flat): add to open_cost_ticks_
        //   - Opposite direction: realize PnL on closed quantity; flip remainder if crossing zero
        if (net_position_ == 0 || (net_position_ > 0 && signed_qty > 0) ||
            (net_position_ < 0 && signed_qty < 0)) {
            net_position_ += signed_qty;
            open_cost_ticks_ += (signed_qty > 0) ? static_cast<int64_t>(notional)
                                                 : -static_cast<int64_t>(notional);
        } else {
            const int64_t abs_pos = (net_position_ > 0) ? net_position_ : -net_position_;
            const int64_t close_qty = (fill_qty < abs_pos) ? fill_qty : abs_pos;
            const int64_t remain_qty = fill_qty - close_qty;

            // Proportional cost of closed shares:
            //   open_cost_ticks_ is positive for long, negative for short.
            const __int128 closed_cost =
                (static_cast<__int128>(open_cost_ticks_) * static_cast<__int128>(close_qty)) /
                static_cast<__int128>(abs_pos);

            const __int128 close_notional =
                static_cast<__int128>(close_qty) * static_cast<__int128>(fill_price_ticks);
            if (net_position_ > 0) {
                // Closing long by selling: realized = sale_proceeds - cost_basis
                realized_pnl_ticks_ += static_cast<int64_t>(close_notional - closed_cost);
            } else {
                // Closing short by buying: closed_cost is negative (-short_proceeds),
                // realized = short_proceeds - buy_cost = (-closed_cost) - close_notional
                realized_pnl_ticks_ += static_cast<int64_t>((-closed_cost) - close_notional);
            }

            open_cost_ticks_ -= static_cast<int64_t>(closed_cost);
            net_position_ += signed_qty;

            if (remain_qty > 0) {
                // Crossed zero into opposite side: remaining shares establish new cost basis
                const __int128 new_open =
                    static_cast<__int128>(remain_qty) * static_cast<__int128>(fill_price_ticks);
                open_cost_ticks_ = (net_position_ > 0) ? static_cast<int64_t>(new_open)
                                                       : -static_cast<int64_t>(new_open);
            } else if (net_position_ == 0) {
                open_cost_ticks_ = 0;
            }
        }
    }

    // Restore persisted position & cash state (e.g. from Snapshot).
    void restore_ledger(int64_t net_pos, int64_t cash_ticks, int64_t realized_pnl_ticks,
                        int64_t open_cost_ticks) noexcept {
        net_position_ = net_pos;
        cash_ticks_ = cash_ticks;
        realized_pnl_ticks_ = realized_pnl_ticks;
        open_cost_ticks_ = open_cost_ticks;
    }

    [[nodiscard]] uint64_t oldest_unacked_age_ns(uint64_t now_ns) const noexcept {
        uint64_t oldest_age = 0;
        for (const auto& slot : unacked_) {
            if (slot.active && now_ns >= slot.submit_ts_ns) {
                const uint64_t age = now_ns - slot.submit_ts_ns;
                if (age > oldest_age) {
                    oldest_age = age;
                }
            }
        }
        return oldest_age;
    }

    // Evaluate all Tier 2 metrics against mark_price_ticks & now_ns and produce escalation action.
    [[nodiscard]] IntradaySnapshot evaluate(uint64_t now_ns, int64_t mark_price_ticks) noexcept {
        const __int128 mtm128 =
            static_cast<__int128>(cash_ticks_) +
            static_cast<__int128>(net_position_) * static_cast<__int128>(mark_price_ticks);
        const int64_t total_mtm = static_cast<int64_t>(mtm128);
        const int64_t unrealized = total_mtm - realized_pnl_ticks_;

        if (total_mtm > peak_mtm_pnl_ticks_) {
            peak_mtm_pnl_ticks_ = total_mtm;
        }
        const int64_t cur_dd = peak_mtm_pnl_ticks_ - total_mtm;
        if (cur_dd > max_drawdown_ticks_) {
            max_drawdown_ticks_ = cur_dd;
        }

        const uint64_t oldest_age = oldest_unacked_age_ns(now_ns);

        IntradayBreachMask mask = kBreachNone;
        EscalationAction action = EscalationAction::NONE;

        auto escalate_to = [&](EscalationAction candidate) noexcept {
            if (static_cast<uint8_t>(candidate) > static_cast<uint8_t>(action)) {
                action = candidate;
            }
        };

        // 1. Daily Loss (Soft -> ReduceOnly, Hard -> HardFlatten)
        if (cfg_.hard_loss_limit_ticks > 0 && total_mtm <= -cfg_.hard_loss_limit_ticks) {
            mask |= kBreachDailyLoss;
            escalate_to(EscalationAction::LEVEL2_HARD_FLATTEN);
        } else if (cfg_.soft_loss_limit_ticks > 0 && total_mtm <= -cfg_.soft_loss_limit_ticks) {
            mask |= kBreachDailyLoss;
            escalate_to(EscalationAction::LEVEL1_REDUCE_ONLY);
        }

        // 2. Max Drawdown
        if (cfg_.max_drawdown_ticks > 0 && cur_dd >= cfg_.max_drawdown_ticks) {
            mask |= kBreachMaxDrawdown;
            escalate_to(EscalationAction::LEVEL2_HARD_FLATTEN);
        }

        // 3. Order-to-Trade Ratio (OTR)
        if (cfg_.max_otr_ratio > 0 && total_order_msgs_ >= cfg_.min_orders_for_otr) {
            const uint64_t denom = (total_trades_ > 0) ? total_trades_ : 1ULL;
            const __uint128_t limit =
                static_cast<__uint128_t>(cfg_.max_otr_ratio) * static_cast<__uint128_t>(denom);
            if (static_cast<__uint128_t>(total_order_msgs_) > limit) {
                mask |= kBreachOtrExceeded;
                escalate_to(EscalationAction::STRATEGY_KILL);
            }
        }

        // 4. Consecutive Rejects
        if (cfg_.max_consecutive_rejects > 0 &&
            consecutive_rejects_ >= cfg_.max_consecutive_rejects) {
            mask |= kBreachConsecutiveRejects;
            escalate_to(EscalationAction::STRATEGY_KILL);
        }

        // 5. Oldest Unacked Order Age (venue/gateway hang -> Level 3 OOB Disconnect / COD!)
        if (cfg_.max_unacked_order_age_ns > 0 && oldest_age > cfg_.max_unacked_order_age_ns) {
            mask |= kBreachUnackedOrderAge;
            escalate_to(EscalationAction::LEVEL3_OOB_DISCONNECT);
        }

        return IntradaySnapshot{
            .net_position = net_position_,
            .cash_ticks = cash_ticks_,
            .realized_pnl_ticks = realized_pnl_ticks_,
            .unrealized_pnl_ticks = unrealized,
            .total_mtm_pnl_ticks = total_mtm,
            .peak_mtm_pnl_ticks = peak_mtm_pnl_ticks_,
            .current_drawdown_ticks = cur_dd,
            .max_drawdown_ticks = max_drawdown_ticks_,
            .total_order_msgs = total_order_msgs_,
            .total_trades = total_trades_,
            .consecutive_rejects = consecutive_rejects_,
            .oldest_unacked_age_ns = oldest_age,
            .breach_mask = mask,
            .recommended_action = action,
        };
    }

    [[nodiscard]] int64_t net_position() const noexcept { return net_position_; }
    [[nodiscard]] int64_t cash_ticks() const noexcept { return cash_ticks_; }
    [[nodiscard]] int64_t realized_pnl_ticks() const noexcept { return realized_pnl_ticks_; }
    [[nodiscard]] int64_t open_cost_ticks() const noexcept { return open_cost_ticks_; }
    [[nodiscard]] uint64_t total_order_msgs() const noexcept { return total_order_msgs_; }
    [[nodiscard]] uint64_t total_trades() const noexcept { return total_trades_; }
    [[nodiscard]] uint32_t consecutive_rejects() const noexcept { return consecutive_rejects_; }
    [[nodiscard]] std::size_t unacked_count() const noexcept { return unacked_count_; }

private:
    struct UnackedSlot {
        uint64_t client_order_id{0};
        uint64_t submit_ts_ns{0};
        bool active{false};
    };

    void remove_unacked(uint64_t clord_id) noexcept {
        if (clord_id == 0 || unacked_count_ == 0) {
            return;
        }
        for (auto& slot : unacked_) {
            if (slot.active && slot.client_order_id == clord_id) {
                slot.active = false;
                if (unacked_count_ > 0) {
                    --unacked_count_;
                }
                return;
            }
        }
    }

    IntradayMonitorConfig cfg_{};
    int64_t net_position_{0};
    int64_t cash_ticks_{0};
    int64_t open_cost_ticks_{0};
    int64_t realized_pnl_ticks_{0};
    int64_t peak_mtm_pnl_ticks_{0};
    int64_t max_drawdown_ticks_{0};
    uint64_t total_order_msgs_{0};
    uint64_t total_trades_{0};
    uint32_t consecutive_rejects_{0};
    std::array<UnackedSlot, MaxUnackedOrders> unacked_{};
    std::size_t unacked_count_{0};
};

}  // namespace llts::risk
