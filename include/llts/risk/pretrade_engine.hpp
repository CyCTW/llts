#pragma once

// One pre-trade risk engine for backtest and live (R2-3), one sign convention for short
// limits (R2-6).
//
//   risk::RiskLimits         the only limit / guard configuration. TradingPipeline
//                            (PipelineConfig::risk, enforced by its OMS) and the node core
//                            (MultiStrategyCore, one RiskLimits per strategy) take the same type.
//   risk::PreTradeRiskEngine the only implementation of the order checks, their priority, the
//                            NEW / REPLACE message-rate bucket, the kill / armed gates and the
//                            loss limit. The pipeline's OMS owns one; the core owns one per
//                            strategy. Ledgers stay where they are (OMS / core order table) and
//                            are passed in as an Exposure view.
//   risk::rules              the arithmetic shared with the Tier 1 InlinePreTradeRisk gate
//                            (collar, size / notional, worst-case position, STP crossing).
//
// Check order (first failure wins), identical in both places:
//    1 KILL_SWITCH      kill flag (operator, loss limit)
//    2 TRADING_LOCKED   not armed
//    3 DUPLICATE_ORDER  client order id already used (caller's id index)
//    4 INVALID_PRICE    price <= 0
//    5 INVALID_QTY      qty <= 0, qty > max_order_qty, side not BUY / SELL
//    6 INVALID_PRICE    |price - reference| > price_collar_bps (skipped without a reference)
//    7 RISK_LIMIT       price * qty > max_notional_ticks
//    8 RISK_LIMIT       open orders >= max_open_orders (NEW only)
//    9 RISK_LIMIT       worst-case position: pos + pending_buy + reserve <= max_long_pos,
//                       pos - pending_sell - reserve >= -max_short_pos; also the parent
//                       (account) limit when the caller has one
//   10 THROTTLED        NEW / REPLACE token bucket (cancels are never throttled)
//   11 SELF_TRADE       crosses one of the account's own opposite resting orders
//
// Short limits (R2-6): every short limit in LLTS is a non-negative MAGNITUDE, like the long
// limit: max_short_pos = 150 allows a worst-case position down to -150. A negative value is
// accepted as the legacy spelling of the same limit (-150 == 150), so configurations written
// for the old exec::PreTradeRiskConfig convention keep their meaning.

#include <cstdint>
#include <limits>

#include "llts/common/platform.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/risk_rules.hpp"

namespace llts::risk {

struct RiskLimits {
    int64_t max_long_pos{1000};                    // pos + pending_buy + qty <= max_long_pos
    int64_t max_short_pos{1000};                   // magnitude: pos - pending_sell - qty >= -max_short_pos
    int64_t max_order_qty{500};
    int64_t max_notional_ticks{100'000'000'000LL};
    int64_t price_collar_bps{500};                 // vs the BBO mid; 0 = off; skipped without a mid
    uint32_t max_open_orders{0};                   // 0 = unlimited
    uint64_t max_msgs_per_sec{0};                  // NEW + REPLACE token bucket; 0 = off
    uint64_t burst{0};
    int64_t max_loss_ticks{0};                     // cash + pos * mid <= -max_loss_ticks -> kill; 0 = off
    bool self_trade_prevention{false};             // refuse orders crossing own opposite resting orders
    bool trading_armed{false};                     // RSK-07 fail-safe default: LOCKED until explicitly armed
    bool kill_flag{false};
};

// Account-wide position limit above several strategies (node core).
struct AccountLimits {
    int64_t max_long_pos{10'000};
    int64_t max_short_pos{10'000};  // magnitude, see R2-6 above
};

struct NoSelfCross {
    constexpr bool operator()() const noexcept { return false; }
};

// One order as the engine sees it.
struct OrderCheck {
    protocol::Side side{protocol::Side::NONE};
    int64_t price_ticks{0};        // limit price (MARKET: the evaluation price, i.e. the BBO mid)
    int64_t qty{0};                // order quantity (REPLACE: the new quantity)
    int64_t reserve{0};            // additional worst-case exposure the order needs (>= 0)
    int64_t ref_price_ticks{0};    // BBO mid for the collar, 0 = unknown
    uint64_t open_orders{0};       // caller's open order count (NEW only, see count_open)
    bool count_open{false};        // apply max_open_orders (NEW)
    bool duplicate{false};         // client order id already in use (caller's index)
    bool parent_fits{true};        // caller's parent (account) position limit verdict
};

class PreTradeRiskEngine {
public:
    explicit PreTradeRiskEngine(const RiskLimits& l = {}) noexcept { configure(l); }

    // Full (re)configuration: limits, gates and a fresh rate bucket.
    void configure(const RiskLimits& l) noexcept {
        limits_ = l;
        bucket_.configure(l.max_msgs_per_sec, l.burst);
    }

    // Live update (control plane / RCU): keeps an active kill flag until clear_kill(), keeps the
    // bucket's tokens unless the rate parameters change.
    void update(const RiskLimits& l) noexcept {
        const bool keep_kill = limits_.kill_flag;
        const bool rate_changed = l.max_msgs_per_sec != limits_.max_msgs_per_sec || l.burst != limits_.burst;
        limits_ = l;
        limits_.kill_flag = keep_kill || l.kill_flag;
        if (rate_changed) {
            bucket_.configure(l.max_msgs_per_sec, l.burst);
        }
    }

    [[nodiscard]] const RiskLimits& limits() const noexcept { return limits_; }
    void trip_kill() noexcept { limits_.kill_flag = true; }
    void clear_kill() noexcept { limits_.kill_flag = false; }
    void set_armed(bool armed) noexcept { limits_.trading_armed = armed; }
    [[nodiscard]] bool killed() const noexcept { return limits_.kill_flag; }

    // Checks 1-2. Also used before a caller's own order-state checks (REPLACE / CANCEL paths).
    [[nodiscard]] LLTS_FORCE_INLINE protocol::RejectReason check_gates() const noexcept {
        if (limits_.kill_flag) {
            return protocol::RejectReason::KILL_SWITCH;
        }
        if (!limits_.trading_armed) {
            return protocol::RejectReason::TRADING_LOCKED;
        }
        return protocol::RejectReason::NONE;
    }

    // Checks 3-11 (call check_gates() first). Pure: nothing is reserved or consumed; call
    // on_accepted() once the order is actually taken. `crosses()` is evaluated only when
    // self_trade_prevention is on and every other check passed.
    template <bool Branchless = false, typename CrossesFn = NoSelfCross>
    [[nodiscard]] LLTS_FORCE_INLINE protocol::RejectReason check_order(const OrderCheck& c, const Exposure& own,
                                                                       uint64_t now_ns,
                                                                       CrossesFn&& crosses = CrossesFn{}) const noexcept {
        if constexpr (Branchless) {
            return check_order_branchless(c, own, now_ns, crosses);
        } else {
            if (c.duplicate) {
                return protocol::RejectReason::DUPLICATE_ORDER;
            }
            if (c.price_ticks <= 0) {
                return protocol::RejectReason::INVALID_PRICE;
            }
            if (c.qty <= 0 || c.qty > limits_.max_order_qty || !rules::valid_side(c.side)) {
                return protocol::RejectReason::INVALID_QTY;
            }
            if (rules::outside_collar(c.price_ticks, c.ref_price_ticks, limits_.price_collar_bps)) {
                return protocol::RejectReason::INVALID_PRICE;
            }
            if (rules::over_notional(c.price_ticks, c.qty, limits_.max_notional_ticks)) {
                return protocol::RejectReason::RISK_LIMIT;
            }
            if (c.count_open && limits_.max_open_orders != 0 && c.open_orders >= limits_.max_open_orders) {
                return protocol::RejectReason::RISK_LIMIT;
            }
            if ((c.reserve > 0 &&
                 !rules::position_fits(limits_.max_long_pos, limits_.max_short_pos, own, c.side, c.reserve)) ||
                !c.parent_fits) {
                return protocol::RejectReason::RISK_LIMIT;
            }
            if (!bucket_.can_consume(now_ns)) {
                return protocol::RejectReason::THROTTLED;
            }
            if (limits_.self_trade_prevention && crosses()) {
                return protocol::RejectReason::SELF_TRADE;
            }
            return protocol::RejectReason::NONE;
        }
    }

    // The order passed and is being sent (NEW or REPLACE): consume one rate token.
    LLTS_FORCE_INLINE void on_accepted(uint64_t now_ns) noexcept { bucket_.consume(now_ns); }

    // After THROTTLED: when the rate bucket has its next token.
    [[nodiscard]] uint64_t next_token_ns() const noexcept { return bucket_.next_available_ns(); }

    // Loss limit: realised + mark-to-market P&L at or below -max_loss_ticks.
    [[nodiscard]] bool loss_breached(int64_t pnl_ticks) const noexcept {
        return limits_.max_loss_ticks > 0 && pnl_ticks <= -limits_.max_loss_ticks;
    }

private:
    // Every check evaluated unconditionally into a priority-ordered bit mask (Phase 4 A/B
    // variant); the first failing check wins via countr_zero, exactly as above.
    template <typename CrossesFn>
    [[nodiscard]] protocol::RejectReason check_order_branchless(const OrderCheck& c, const Exposure& own,
                                                                uint64_t now_ns, CrossesFn& crosses) const noexcept {
        const bool side_ok = rules::valid_side(c.side);
        const bool pos_bad =
            ((c.reserve > 0) & !rules::position_fits(limits_.max_long_pos, limits_.max_short_pos, own, c.side, c.reserve)) |
            !c.parent_fits;
        const uint32_t m =
            (static_cast<uint32_t>(c.duplicate) << 0U) | (static_cast<uint32_t>(c.price_ticks <= 0) << 1U) |
            (static_cast<uint32_t>((c.qty <= 0) | (c.qty > limits_.max_order_qty) | !side_ok) << 2U) |
            (static_cast<uint32_t>(rules::outside_collar(c.price_ticks, c.ref_price_ticks, limits_.price_collar_bps))
             << 3U) |
            (static_cast<uint32_t>(rules::over_notional(c.price_ticks, c.qty, limits_.max_notional_ticks)) << 4U) |
            (static_cast<uint32_t>(c.count_open & (limits_.max_open_orders != 0) &
                                   (c.open_orders >= limits_.max_open_orders))
             << 5U) |
            (static_cast<uint32_t>(pos_bad) << 6U) | (static_cast<uint32_t>(!bucket_.can_consume(now_ns)) << 7U) |
            (1U << 9U);
        static constexpr protocol::RejectReason kByBit[10] = {
            protocol::RejectReason::DUPLICATE_ORDER, protocol::RejectReason::INVALID_PRICE,
            protocol::RejectReason::INVALID_QTY,     protocol::RejectReason::INVALID_PRICE,
            protocol::RejectReason::RISK_LIMIT,      protocol::RejectReason::RISK_LIMIT,
            protocol::RejectReason::RISK_LIMIT,      protocol::RejectReason::THROTTLED,
            protocol::RejectReason::SELF_TRADE,      protocol::RejectReason::NONE,
        };
        uint32_t mask = m;
        if ((mask & 0xFFU) == 0 && limits_.self_trade_prevention && crosses()) {
            mask |= 1U << 8U;
        }
        return kByBit[static_cast<std::size_t>(__builtin_ctz(mask))];
    }

    RiskLimits limits_{};
    IntegerTokenBucket bucket_{};
};

}  // namespace llts::risk
