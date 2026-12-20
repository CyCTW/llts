#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>

#include "llts/common/platform.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::risk {

// Multi-level trading gate state ordered by strictness (HALTED > REDUCE_ONLY > ACTIVE).
enum class TradingGateState : uint8_t {
    ACTIVE = 0,
    REDUCE_ONLY = 1,
    HALTED = 2,
};

// Market data validity state per instrument.
enum class MdHealthState : uint8_t {
    VALID = 0,
    STALE = 1,
    RECOVERING = 2,
};

// Bitmask summarizing all violated risk checks in a single synchronous evaluation.
using RiskRejectMask = uint32_t;

inline constexpr RiskRejectMask kRiskOk = 0U;
inline constexpr RiskRejectMask kRiskRejectHalted = 1U << 0;
inline constexpr RiskRejectMask kRiskRejectReduceOnly = 1U << 1;
inline constexpr RiskRejectMask kRiskRejectPriceCollar = 1U << 2;
inline constexpr RiskRejectMask kRiskRejectOrderSizeOrNotional = 1U << 3;
inline constexpr RiskRejectMask kRiskRejectPositionLimit = 1U << 4;
inline constexpr RiskRejectMask kRiskRejectThrottle = 1U << 5;
inline constexpr RiskRejectMask kRiskRejectSelfTrade = 1U << 6;
inline constexpr RiskRejectMask kRiskRejectStaleMd = 1U << 7;
inline constexpr RiskRejectMask kRiskRejectInvalidInput = 1U << 8;

// Pure-integer nanosecond Token Bucket (zero division on hot path, overflow-safe).
struct IntegerTokenBucket {
    uint64_t max_msgs_per_sec{0};  // 0 = disabled (unlimited)
    uint64_t max_burst{0};
    uint64_t cost_ns{0};
    uint64_t burst_ns{0};
    uint64_t tokens_ns{0};
    uint64_t last_ts_ns{0};
    bool initialized{false};

    void configure(uint64_t msgs_per_sec, uint64_t burst) noexcept {
        max_msgs_per_sec = msgs_per_sec;
        if (msgs_per_sec == 0) {
            max_burst = 0;
            cost_ns = 0;
            burst_ns = 0;
            tokens_ns = 0;
            last_ts_ns = 0;
            initialized = false;
            return;
        }
        max_burst = (burst > 0) ? burst : 1ULL;
        const uint64_t per_msg = 1'000'000'000ULL / msgs_per_sec;
        cost_ns = (per_msg > 0) ? per_msg : 1ULL;
        const __uint128_t b128 =
            static_cast<__uint128_t>(cost_ns) * static_cast<__uint128_t>(max_burst);
        burst_ns = (b128 > std::numeric_limits<uint64_t>::max())
                       ? std::numeric_limits<uint64_t>::max()
                       : static_cast<uint64_t>(b128);
        tokens_ns = burst_ns;
        last_ts_ns = 0;
        initialized = false;
    }

    [[nodiscard]] LLTS_FORCE_INLINE uint64_t available_ns(uint64_t now_ns) const noexcept {
        if (max_msgs_per_sec == 0) {
            return std::numeric_limits<uint64_t>::max();
        }
        if (LLTS_UNLIKELY(!initialized)) {
            return burst_ns;
        }
        const uint64_t elapsed = (now_ns > last_ts_ns) ? (now_ns - last_ts_ns) : 0ULL;
        const uint64_t headroom = burst_ns - tokens_ns;
        return (elapsed >= headroom) ? burst_ns : (tokens_ns + elapsed);
    }

    [[nodiscard]] LLTS_FORCE_INLINE bool can_consume(uint64_t now_ns) const noexcept {
        if (max_msgs_per_sec == 0) {
            return true;
        }
        return available_ns(now_ns) >= cost_ns;
    }

    LLTS_FORCE_INLINE void consume(uint64_t now_ns) noexcept {
        if (max_msgs_per_sec == 0) {
            return;
        }
        const uint64_t avail = available_ns(now_ns);
        tokens_ns = (avail >= cost_ns) ? (avail - cost_ns) : 0ULL;
        last_ts_ns = now_ns;
        initialized = true;
    }
};

// Per-instrument static & dynamic risk parameters (immutable/warm config subset).
struct InstrumentRiskConfig {
    int64_t lower_limit_ticks{0};        // Exchange circuit breaker floor (0 = disabled)
    int64_t upper_limit_ticks{0};        // Exchange circuit breaker ceiling (0 = disabled)
    int64_t max_collar_bps{500};         // Max deviation from ref_price in bps (0 = disabled)
    int64_t max_collar_ticks{0};         // Optional absolute max tick deviation (0 = disabled)
    int64_t max_order_qty{1000};
    int64_t max_order_notional_ticks{100'000'000'000LL};
    int64_t max_long_pos{5000};          // Positive bound: pos + pending_buy + hw_buy <= max_long_pos
    int64_t max_short_pos{5000};         // Positive magnitude: pos - pending_sell - hw_sell >= -max_short_pos
    uint64_t max_md_age_ns{5'000'000'000ULL};  // 5 seconds default stale threshold (0 = age check off)
    bool stp_enabled{true};
    bool atomic_replace{false};          // false = conservative non-atomic worst-case double-fill reserve
};

// Order check input passed on the hot path (zero pointers, register-friendly).
struct RiskOrderRequest {
    uint64_t client_order_id{0};
    uint64_t orig_client_order_id{0};
    uint64_t now_ns{0};
    int64_t price_ticks{0};
    int64_t qty{0};
    int64_t orig_order_leaves_qty{0};  // Used only when atomic_replace == true
    uint32_t instrument_id{0};
    uint16_t account_id{0};
    uint16_t strategy_id{0};
    protocol::Side side{protocol::Side::NONE};
    protocol::OrderAction action{protocol::OrderAction::NEW};
};

// Cache-line aligned contiguous per-instrument hot-path risk slot.
// Direct indexed by dense `instrument_id` (0 .. MaxInstruments - 1).
template <std::size_t MaxAccounts = 4>
struct alignas(kCacheLineSize) InstrumentRiskSlot {
    // --- Hot mutable state (Cache line 0) ---
    TradingGateState gate_state{TradingGateState::ACTIVE};
    MdHealthState md_state{MdHealthState::STALE};
    uint8_t stp_enabled{1};
    uint8_t atomic_replace{0};
    uint32_t pad0{0};

    int64_t confirmed_pos{0};
    int64_t pending_buy{0};
    int64_t pending_sell{0};
    int64_t hw_reserved_buy{0};
    int64_t hw_reserved_sell{0};
    int64_t ref_price_ticks{0};
    uint64_t last_md_ts_ns{0};

    // Per-account best resting own prices for O(1) internal STP check
    std::array<int64_t, MaxAccounts> best_own_bid_ticks{};
    std::array<int64_t, MaxAccounts> best_own_ask_ticks{};
    std::array<uint32_t, MaxAccounts> own_bid_count{};
    std::array<uint32_t, MaxAccounts> own_ask_count{};

    // --- Configured limits (Cache line 1) ---
    int64_t lower_limit_ticks{0};
    int64_t upper_limit_ticks{0};
    int64_t max_collar_bps{500};
    int64_t max_collar_ticks{0};
    int64_t max_order_qty{1000};
    int64_t max_order_notional_ticks{100'000'000'000LL};
    int64_t max_long_pos{5000};
    int64_t max_short_pos{5000};
    uint64_t max_md_age_ns{5'000'000'000ULL};

    void apply_config(const InstrumentRiskConfig& cfg) noexcept {
        lower_limit_ticks = cfg.lower_limit_ticks;
        upper_limit_ticks = cfg.upper_limit_ticks;
        max_collar_bps = cfg.max_collar_bps;
        max_collar_ticks = cfg.max_collar_ticks;
        max_order_qty = cfg.max_order_qty;
        max_order_notional_ticks = cfg.max_order_notional_ticks;
        max_long_pos = (cfg.max_long_pos >= 0) ? cfg.max_long_pos : 0;
        max_short_pos = (cfg.max_short_pos >= 0) ? cfg.max_short_pos : -cfg.max_short_pos;
        max_md_age_ns = cfg.max_md_age_ns;
        stp_enabled = cfg.stp_enabled ? 1U : 0U;
        atomic_replace = cfg.atomic_replace ? 1U : 0U;
    }

    void reset_dynamic_state() noexcept {
        gate_state = TradingGateState::ACTIVE;
        md_state = MdHealthState::STALE;
        confirmed_pos = 0;
        pending_buy = 0;
        pending_sell = 0;
        hw_reserved_buy = 0;
        hw_reserved_sell = 0;
        ref_price_ticks = 0;
        last_md_ts_ns = 0;
        best_own_bid_ticks.fill(0);
        best_own_ask_ticks.fill(std::numeric_limits<int64_t>::max());
        own_bid_count.fill(0);
        own_ask_count.fill(0);
    }
};

// Lightweight fixed-capacity tracker for own active resting orders so internal STP
// accurately maintains best_own_bid_ticks & best_own_ask_ticks across strategies on the same account.
template <std::size_t MaxOwnOrders = 256>
class OwnOrderStpRegistry {
public:
    struct Entry {
        uint64_t client_order_id{0};
        uint32_t instrument_id{0};
        uint16_t account_id{0};
        uint16_t strategy_id{0};
        protocol::Side side{protocol::Side::NONE};
        int64_t price_ticks{0};
        bool active{false};
    };

    void clear() noexcept {
        entries_.fill(Entry{});
        count_ = 0;
    }

    bool add(uint64_t clord_id, uint32_t inst_id, uint16_t acct_id, uint16_t strat_id,
             protocol::Side side, int64_t price_ticks) noexcept {
        if (clord_id == 0 || price_ticks <= 0) {
            return false;
        }
        std::size_t free_idx = MaxOwnOrders;
        for (std::size_t i = 0; i < MaxOwnOrders; ++i) {
            if (entries_[i].active && entries_[i].client_order_id == clord_id) {
                entries_[i].price_ticks = price_ticks;
                return true;
            }
            if (!entries_[i].active && free_idx == MaxOwnOrders) {
                free_idx = i;
            }
        }
        if (free_idx == MaxOwnOrders) {
            return false;
        }
        entries_[free_idx] = Entry{
            .client_order_id = clord_id,
            .instrument_id = inst_id,
            .account_id = acct_id,
            .strategy_id = strat_id,
            .side = side,
            .price_ticks = price_ticks,
            .active = true,
        };
        ++count_;
        return true;
    }

    bool remove(uint64_t clord_id, uint32_t& out_inst, uint16_t& out_acct,
                protocol::Side& out_side) noexcept {
        for (std::size_t i = 0; i < MaxOwnOrders; ++i) {
            if (entries_[i].active && entries_[i].client_order_id == clord_id) {
                out_inst = entries_[i].instrument_id;
                out_acct = entries_[i].account_id;
                out_side = entries_[i].side;
                entries_[i].active = false;
                if (count_ > 0) {
                    --count_;
                }
                return true;
            }
        }
        return false;
    }

    void recompute_best(uint32_t inst_id, uint16_t acct_id, int64_t& out_best_bid,
                        uint32_t& out_bid_cnt, int64_t& out_best_ask,
                        uint32_t& out_ask_cnt) const noexcept {
        int64_t b_bid = 0;
        uint32_t b_cnt = 0;
        int64_t b_ask = std::numeric_limits<int64_t>::max();
        uint32_t a_cnt = 0;
        for (std::size_t i = 0; i < MaxOwnOrders; ++i) {
            const auto& e = entries_[i];
            if (!e.active || e.instrument_id != inst_id || e.account_id != acct_id) {
                continue;
            }
            if (e.side == protocol::Side::BUY) {
                ++b_cnt;
                if (e.price_ticks > b_bid) {
                    b_bid = e.price_ticks;
                }
            } else if (e.side == protocol::Side::SELL) {
                ++a_cnt;
                if (e.price_ticks < b_ask) {
                    b_ask = e.price_ticks;
                }
            }
        }
        out_best_bid = b_bid;
        out_bid_cnt = b_cnt;
        out_best_ask = b_ask;
        out_ask_cnt = a_cnt;
    }

    [[nodiscard]] std::size_t count() const noexcept { return count_; }

private:
    std::array<Entry, MaxOwnOrders> entries_{};
    std::size_t count_{0};
};

// Tier 1 Synchronous Inline Pre-Trade Risk Engine:
//   - Zero dynamic allocations, dense instrument_id direct array indexing (alignas(128))
//   - Evaluates all 7 production risk checks synchronously in a single pass (~15-35 ns)
//   - Returns full violation bitmask (RiskRejectMask); reserves exposure & consumes throttle
//     ONLY when mask == kRiskOk!
template <std::size_t MaxInstruments = 64,
          std::size_t MaxAccounts = 4,
          std::size_t MaxStrategies = 64,
          std::size_t MaxOwnStpOrders = 256>
class InlinePreTradeRisk {
public:
    using Slot = InstrumentRiskSlot<MaxAccounts>;

    InlinePreTradeRisk() noexcept { reset(); }

    void reset() noexcept {
        // Safety iron law: default global state starts HALTED until explicitly activated!
        global_gate_ = TradingGateState::HALTED;
        account_gates_.fill(TradingGateState::ACTIVE);
        strategy_gates_.fill(TradingGateState::ACTIVE);
        for (auto& s : slots_) {
            s.reset_dynamic_state();
            s.apply_config(InstrumentRiskConfig{});
        }
        order_throttle_.configure(0, 0);
        cancel_throttle_.configure(0, 0);
        stp_registry_.clear();
        total_checked_ = 0;
        total_passed_ = 0;
        total_rejected_ = 0;
    }

    // ---------------- Configuration & Gate Controls ----------------

    void set_global_gate(TradingGateState st) noexcept { global_gate_ = st; }
    [[nodiscard]] TradingGateState global_gate() const noexcept { return global_gate_; }

    void set_account_gate(uint16_t acct_id, TradingGateState st) noexcept {
        if (acct_id < MaxAccounts) {
            account_gates_[acct_id] = st;
        }
    }
    [[nodiscard]] TradingGateState account_gate(uint16_t acct_id) const noexcept {
        return (acct_id < MaxAccounts) ? account_gates_[acct_id] : TradingGateState::HALTED;
    }

    void set_strategy_gate(uint16_t strat_id, TradingGateState st) noexcept {
        if (strat_id < MaxStrategies) {
            strategy_gates_[strat_id] = st;
        }
    }
    [[nodiscard]] TradingGateState strategy_gate(uint16_t strat_id) const noexcept {
        return (strat_id < MaxStrategies) ? strategy_gates_[strat_id] : TradingGateState::HALTED;
    }

    void set_instrument_gate(uint32_t inst_id, TradingGateState st) noexcept {
        if (inst_id < MaxInstruments) {
            slots_[inst_id].gate_state = st;
        }
    }
    [[nodiscard]] TradingGateState instrument_gate(uint32_t inst_id) const noexcept {
        return (inst_id < MaxInstruments) ? slots_[inst_id].gate_state : TradingGateState::HALTED;
    }

    void configure_instrument(uint32_t inst_id, const InstrumentRiskConfig& cfg) noexcept {
        if (inst_id < MaxInstruments) {
            slots_[inst_id].apply_config(cfg);
        }
    }

    // Configure separate new/replace throttle and dedicated reserved cancel throttle!
    void configure_throttle(uint64_t order_msgs_per_sec, uint64_t order_burst,
                            uint64_t cancel_reserved_msgs_per_sec,
                            uint64_t cancel_burst) noexcept {
        order_throttle_.configure(order_msgs_per_sec, order_burst);
        cancel_throttle_.configure(cancel_reserved_msgs_per_sec, cancel_burst);
    }

    // ---------------- Market Data & Exposure Updates ----------------

    void on_market_data(uint32_t inst_id, int64_t ref_price_ticks, uint64_t now_ns,
                        MdHealthState health = MdHealthState::VALID) noexcept {
        if (LLTS_LIKELY(inst_id < MaxInstruments)) {
            Slot& s = slots_[inst_id];
            if (ref_price_ticks > 0) {
                s.ref_price_ticks = ref_price_ticks;
            }
            s.last_md_ts_ns = now_ns;
            s.md_state = health;
        }
    }

    void set_md_health(uint32_t inst_id, MdHealthState health) noexcept {
        if (inst_id < MaxInstruments) {
            slots_[inst_id].md_state = health;
        }
    }

    void set_hw_reserved(uint32_t inst_id, int64_t hw_buy, int64_t hw_sell) noexcept {
        if (inst_id < MaxInstruments) {
            slots_[inst_id].hw_reserved_buy = (hw_buy >= 0) ? hw_buy : 0;
            slots_[inst_id].hw_reserved_sell = (hw_sell >= 0) ? hw_sell : 0;
        }
    }

    void set_position_state(uint32_t inst_id, int64_t confirmed_pos, int64_t pending_buy,
                            int64_t pending_sell) noexcept {
        if (inst_id < MaxInstruments) {
            slots_[inst_id].confirmed_pos = confirmed_pos;
            slots_[inst_id].pending_buy = (pending_buy >= 0) ? pending_buy : 0;
            slots_[inst_id].pending_sell = (pending_sell >= 0) ? pending_sell : 0;
        }
    }

    void on_fill(uint32_t inst_id, protocol::Side side, int64_t filled_qty,
                 int64_t released_pending_qty = -1) noexcept {
        if (inst_id >= MaxInstruments || filled_qty <= 0) {
            return;
        }
        Slot& s = slots_[inst_id];
        const int64_t rel = (released_pending_qty >= 0) ? released_pending_qty : filled_qty;
        if (side == protocol::Side::BUY) {
            s.confirmed_pos += filled_qty;
            s.pending_buy = (s.pending_buy >= rel) ? (s.pending_buy - rel) : 0;
        } else if (side == protocol::Side::SELL) {
            s.confirmed_pos -= filled_qty;
            s.pending_sell = (s.pending_sell >= rel) ? (s.pending_sell - rel) : 0;
        }
    }

    void on_release(uint32_t inst_id, protocol::Side side, int64_t released_qty) noexcept {
        if (inst_id >= MaxInstruments || released_qty <= 0) {
            return;
        }
        Slot& s = slots_[inst_id];
        if (side == protocol::Side::BUY) {
            s.pending_buy = (s.pending_buy >= released_qty) ? (s.pending_buy - released_qty) : 0;
        } else if (side == protocol::Side::SELL) {
            s.pending_sell = (s.pending_sell >= released_qty) ? (s.pending_sell - released_qty) : 0;
        }
    }

    // Track own active resting orders for internal cross-strategy STP.
    void on_own_order_resting(uint64_t clord_id, uint32_t inst_id, uint16_t acct_id,
                              uint16_t strat_id, protocol::Side side,
                              int64_t price_ticks) noexcept {
        if (inst_id >= MaxInstruments || acct_id >= MaxAccounts || price_ticks <= 0) {
            return;
        }
        if (!stp_registry_.add(clord_id, inst_id, acct_id, strat_id, side, price_ticks)) {
            return;
        }
        Slot& s = slots_[inst_id];
        if (side == protocol::Side::BUY) {
            ++s.own_bid_count[acct_id];
            if (price_ticks > s.best_own_bid_ticks[acct_id]) {
                s.best_own_bid_ticks[acct_id] = price_ticks;
            }
        } else if (side == protocol::Side::SELL) {
            ++s.own_ask_count[acct_id];
            if (price_ticks < s.best_own_ask_ticks[acct_id]) {
                s.best_own_ask_ticks[acct_id] = price_ticks;
            }
        }
    }

    void on_own_order_closed(uint64_t clord_id) noexcept {
        uint32_t inst_id = 0;
        uint16_t acct_id = 0;
        protocol::Side side = protocol::Side::NONE;
        if (!stp_registry_.remove(clord_id, inst_id, acct_id, side)) {
            return;
        }
        if (inst_id >= MaxInstruments || acct_id >= MaxAccounts) {
            return;
        }
        Slot& s = slots_[inst_id];
        stp_registry_.recompute_best(inst_id, acct_id, s.best_own_bid_ticks[acct_id],
                                     s.own_bid_count[acct_id], s.best_own_ask_ticks[acct_id],
                                     s.own_ask_count[acct_id]);
    }

    // ---------------- Hot Path: 7-Check Synchronous Pre-Trade Risk Gate ----------------

    // Pure evaluation (no mutation of pending exposure or throttle tokens).
    [[nodiscard]] LLTS_FORCE_INLINE RiskRejectMask evaluate(
        const RiskOrderRequest& req) const noexcept {
        if (LLTS_UNLIKELY(req.instrument_id >= MaxInstruments || req.account_id >= MaxAccounts ||
                          req.strategy_id >= MaxStrategies)) {
            return kRiskRejectInvalidInput;
        }

        // Cancels ALWAYS bypass opening/kill/stale/collar checks and use dedicated cancel bucket!
        if (req.action == protocol::OrderAction::CANCEL) {
            return cancel_throttle_.can_consume(req.now_ns) ? kRiskOk : kRiskRejectThrottle;
        }

        if (LLTS_UNLIKELY(req.action != protocol::OrderAction::NEW &&
                          req.action != protocol::OrderAction::REPLACE)) {
            return kRiskRejectInvalidInput;
        }

        const bool valid_side =
            (req.side == protocol::Side::BUY || req.side == protocol::Side::SELL);
        if (LLTS_UNLIKELY(!valid_side)) {
            return kRiskRejectInvalidInput;
        }

        const Slot& s = slots_[req.instrument_id];
        RiskRejectMask mask = kRiskOk;

        // Compute additional exposure delta for NEW vs REPLACE:
        //   - Non-atomic Replace: BOTH old order and new order could fill simultaneously -> full req.qty!
        //   - Atomic Replace: delta = max(0, req.qty - orig_order_leaves_qty).
        int64_t delta_qty = req.qty;
        if (req.action == protocol::OrderAction::REPLACE && s.atomic_replace != 0) {
            const int64_t orig_leaves =
                (req.orig_order_leaves_qty > 0) ? req.orig_order_leaves_qty : 0;
            delta_qty = (req.qty > orig_leaves) ? (req.qty - orig_leaves) : 0;
        }

        // -------------------------------------------------------------------------
        // Check 1: 4-Level Multi-Layer Kill / Halt / Reduce-Only Gate
        // -------------------------------------------------------------------------
        const TradingGateState eff_gate = effective_gate_unchecked(
            req.account_id, req.strategy_id, s.gate_state);
        if (LLTS_UNLIKELY(eff_gate == TradingGateState::HALTED)) {
            mask |= kRiskRejectHalted;
        } else if (LLTS_UNLIKELY(eff_gate == TradingGateState::REDUCE_ONLY)) {
            // Strictly reduce |confirmed_pos| AND NEVER cross zero even if all pending fills!
            bool valid_reduce = false;
            if (req.qty > 0) {
                if (s.confirmed_pos > 0 && req.side == protocol::Side::SELL) {
                    const __int128 worst_total_sell =
                        static_cast<__int128>(s.pending_sell) +
                        static_cast<__int128>(s.hw_reserved_sell) +
                        static_cast<__int128>(delta_qty);
                    valid_reduce = (worst_total_sell <= static_cast<__int128>(s.confirmed_pos));
                } else if (s.confirmed_pos < 0 && req.side == protocol::Side::BUY) {
                    const __int128 abs_pos = -static_cast<__int128>(s.confirmed_pos);
                    const __int128 worst_total_buy =
                        static_cast<__int128>(s.pending_buy) +
                        static_cast<__int128>(s.hw_reserved_buy) +
                        static_cast<__int128>(delta_qty);
                    valid_reduce = (worst_total_buy <= abs_pos);
                }
            }
            if (!valid_reduce) {
                mask |= kRiskRejectReduceOnly;
            }
        }

        // -------------------------------------------------------------------------
        // Check 2: Fat-Finger Price Collar & Exchange Limit Up/Down Band
        // -------------------------------------------------------------------------
        if (LLTS_UNLIKELY(req.price_ticks <= 0)) {
            mask |= kRiskRejectPriceCollar;
        } else {
            if (s.lower_limit_ticks > 0 && req.price_ticks < s.lower_limit_ticks) {
                mask |= kRiskRejectPriceCollar;
            }
            if (s.upper_limit_ticks > 0 && req.price_ticks > s.upper_limit_ticks) {
                mask |= kRiskRejectPriceCollar;
            }
            if (s.max_collar_bps > 0 || s.max_collar_ticks > 0) {
                if (LLTS_UNLIKELY(s.ref_price_ticks <= 0)) {
                    mask |= kRiskRejectPriceCollar;
                } else {
                    const __int128 diff =
                        (req.price_ticks >= s.ref_price_ticks)
                            ? (static_cast<__int128>(req.price_ticks) -
                               static_cast<__int128>(s.ref_price_ticks))
                            : (static_cast<__int128>(s.ref_price_ticks) -
                               static_cast<__int128>(req.price_ticks));
                    if (s.max_collar_bps > 0) {
                        const __int128 lhs = diff * static_cast<__int128>(10'000);
                        const __int128 rhs = static_cast<__int128>(s.ref_price_ticks) *
                                             static_cast<__int128>(s.max_collar_bps);
                        if (lhs > rhs) {
                            mask |= kRiskRejectPriceCollar;
                        }
                    }
                    if (s.max_collar_ticks > 0 &&
                        diff > static_cast<__int128>(s.max_collar_ticks)) {
                        mask |= kRiskRejectPriceCollar;
                    }
                }
            }
        }

        // -------------------------------------------------------------------------
        // Check 3: Max Order Size & Max Order Notional (__int128 overflow-safe!)
        // -------------------------------------------------------------------------
        if (LLTS_UNLIKELY(req.qty <= 0 || req.qty > s.max_order_qty)) {
            mask |= kRiskRejectOrderSizeOrNotional;
        } else if (LLTS_LIKELY(req.price_ticks > 0)) {
            const __int128 notional =
                static_cast<__int128>(req.price_ticks) * static_cast<__int128>(req.qty);
            if (LLTS_UNLIKELY(notional > static_cast<__int128>(s.max_order_notional_ticks))) {
                mask |= kRiskRejectOrderSizeOrNotional;
            }
        }

        // -------------------------------------------------------------------------
        // Check 4: Worst-Case Position & Exposure Limit (incl. HW + Non-Atomic Replace)
        // -------------------------------------------------------------------------
        if (LLTS_LIKELY(req.qty > 0)) {
            if (req.side == protocol::Side::BUY) {
                const __int128 worst_long =
                    static_cast<__int128>(s.confirmed_pos) +
                    static_cast<__int128>(s.pending_buy) +
                    static_cast<__int128>(s.hw_reserved_buy) +
                    static_cast<__int128>(delta_qty);
                if (LLTS_UNLIKELY(worst_long > static_cast<__int128>(s.max_long_pos))) {
                    mask |= kRiskRejectPositionLimit;
                }
            } else {
                const __int128 worst_short =
                    static_cast<__int128>(s.confirmed_pos) -
                    static_cast<__int128>(s.pending_sell) -
                    static_cast<__int128>(s.hw_reserved_sell) -
                    static_cast<__int128>(delta_qty);
                if (LLTS_UNLIKELY(worst_short < -static_cast<__int128>(s.max_short_pos))) {
                    mask |= kRiskRejectPositionLimit;
                }
            }
        }

        // -------------------------------------------------------------------------
        // Check 5: Sliding-Window / Token-Bucket Message Throttler
        // -------------------------------------------------------------------------
        if (LLTS_UNLIKELY(!order_throttle_.can_consume(req.now_ns))) {
            mask |= kRiskRejectThrottle;
        }

        // -------------------------------------------------------------------------
        // Check 6: Internal Self-Trade Prevention (Same-Account Cross-Strategy STP)
        // -------------------------------------------------------------------------
        if (s.stp_enabled != 0 && LLTS_LIKELY(req.price_ticks > 0)) {
            if (req.side == protocol::Side::BUY) {
                if (LLTS_UNLIKELY(s.own_ask_count[req.account_id] > 0 &&
                                  req.price_ticks >= s.best_own_ask_ticks[req.account_id])) {
                    mask |= kRiskRejectSelfTrade;
                }
            } else {
                if (LLTS_UNLIKELY(s.own_bid_count[req.account_id] > 0 &&
                                  req.price_ticks <= s.best_own_bid_ticks[req.account_id])) {
                    mask |= kRiskRejectSelfTrade;
                }
            }
        }

        // -------------------------------------------------------------------------
        // Check 7: Stale / Invalid Market Data Check
        // -------------------------------------------------------------------------
        if (LLTS_UNLIKELY(s.md_state != MdHealthState::VALID || s.last_md_ts_ns == 0)) {
            mask |= kRiskRejectStaleMd;
        } else if (s.max_md_age_ns > 0 && req.now_ns > s.last_md_ts_ns &&
                   (req.now_ns - s.last_md_ts_ns) > s.max_md_age_ns) {
            mask |= kRiskRejectStaleMd;
        }

        return mask;
    }

    // Synchronous Check + Commit (reserves worst-case exposure & consumes throttle token iff mask == 0).
    [[nodiscard]] LLTS_FORCE_INLINE RiskRejectMask check_and_reserve(
        const RiskOrderRequest& req) noexcept {
        ++total_checked_;
        const RiskRejectMask mask = evaluate(req);
        if (LLTS_UNLIKELY(mask != kRiskOk)) {
            ++total_rejected_;
            return mask;
        }

        if (req.action == protocol::OrderAction::CANCEL) {
            cancel_throttle_.consume(req.now_ns);
            ++total_passed_;
            return kRiskOk;
        }

        Slot& s = slots_[req.instrument_id];
        int64_t delta_qty = req.qty;
        if (req.action == protocol::OrderAction::REPLACE && s.atomic_replace != 0) {
            const int64_t orig_leaves =
                (req.orig_order_leaves_qty > 0) ? req.orig_order_leaves_qty : 0;
            delta_qty = (req.qty > orig_leaves) ? (req.qty - orig_leaves) : 0;
        }
        if (req.side == protocol::Side::BUY) {
            s.pending_buy += delta_qty;
        } else {
            s.pending_sell += delta_qty;
        }
        order_throttle_.consume(req.now_ns);
        ++total_passed_;
        return kRiskOk;
    }

    [[nodiscard]] const Slot& slot(uint32_t inst_id) const noexcept { return slots_[inst_id]; }
    [[nodiscard]] Slot& slot(uint32_t inst_id) noexcept { return slots_[inst_id]; }
    [[nodiscard]] uint64_t total_checked() const noexcept { return total_checked_; }
    [[nodiscard]] uint64_t total_passed() const noexcept { return total_passed_; }
    [[nodiscard]] uint64_t total_rejected() const noexcept { return total_rejected_; }

    [[nodiscard]] TradingGateState effective_gate(uint16_t acct_id, uint16_t strat_id,
                                                  uint32_t inst_id) const noexcept {
        if (acct_id >= MaxAccounts || strat_id >= MaxStrategies || inst_id >= MaxInstruments) {
            return TradingGateState::HALTED;
        }
        return effective_gate_unchecked(acct_id, strat_id, slots_[inst_id].gate_state);
    }

private:
    [[nodiscard]] LLTS_FORCE_INLINE TradingGateState effective_gate_unchecked(
        uint16_t acct_id, uint16_t strat_id, TradingGateState inst_gate) const noexcept {
        uint8_t eff = static_cast<uint8_t>(global_gate_);
        const uint8_t ag = static_cast<uint8_t>(account_gates_[acct_id]);
        const uint8_t sg = static_cast<uint8_t>(strategy_gates_[strat_id]);
        const uint8_t ig = static_cast<uint8_t>(inst_gate);
        eff = (ag > eff) ? ag : eff;
        eff = (sg > eff) ? sg : eff;
        eff = (ig > eff) ? ig : eff;
        return static_cast<TradingGateState>(eff);
    }

    alignas(kCacheLineSize) std::array<Slot, MaxInstruments> slots_{};
    TradingGateState global_gate_{TradingGateState::HALTED};
    std::array<TradingGateState, MaxAccounts> account_gates_{};
    std::array<TradingGateState, MaxStrategies> strategy_gates_{};
    IntegerTokenBucket order_throttle_{};
    IntegerTokenBucket cancel_throttle_{};
    OwnOrderStpRegistry<MaxOwnStpOrders> stp_registry_{};

    uint64_t total_checked_{0};
    uint64_t total_passed_{0};
    uint64_t total_rejected_{0};
};

}  // namespace llts::risk
