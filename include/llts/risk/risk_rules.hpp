#pragma once

// Pre-trade risk arithmetic shared by every LLTS risk gate (R2-3): the unified
// risk::PreTradeRiskEngine (TradingPipeline OMS + node core) and the Tier 1 / hardware-mirror
// InlinePreTradeRisk. One implementation of the collar, notional, worst-case position and
// self-trade crossing tests, one sign convention for short limits (R2-6: a magnitude).

#include <cstdint>

#include "llts/common/platform.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::risk {

struct Exposure {
    int64_t pos{0};
    int64_t pending_buy{0};
    int64_t pending_sell{0};
};

[[nodiscard]] LLTS_FORCE_INLINE constexpr int64_t short_limit(int64_t v) noexcept { return v < 0 ? -v : v; }

namespace rules {

[[nodiscard]] LLTS_FORCE_INLINE constexpr bool valid_side(protocol::Side s) noexcept {
    return s == protocol::Side::BUY || s == protocol::Side::SELL;
}

// |price - ref| * 10000 > ref * bps  (integer, exact; equals the old floor(ref * bps / 10000) test).
[[nodiscard]] LLTS_FORCE_INLINE constexpr bool outside_collar(int64_t price, int64_t ref, int64_t bps) noexcept {
    if (bps <= 0 || ref <= 0) {
        return false;
    }
    const __int128 diff = price >= ref ? static_cast<__int128>(price) - ref : static_cast<__int128>(ref) - price;
    return diff * 10'000 > static_cast<__int128>(ref) * bps;
}

[[nodiscard]] LLTS_FORCE_INLINE constexpr bool over_notional(int64_t price, int64_t qty, int64_t max_notional) noexcept {
    return static_cast<__int128>(price) * static_cast<__int128>(qty) > static_cast<__int128>(max_notional);
}

// Worst-case position after `reserve` more lots on `side` (pending exposure included).
[[nodiscard]] LLTS_FORCE_INLINE constexpr bool position_fits(int64_t max_long, int64_t max_short, const Exposure& e,
                                                             protocol::Side side, int64_t reserve) noexcept {
    if (side == protocol::Side::BUY) {
        return static_cast<__int128>(e.pos) + e.pending_buy + reserve <= static_cast<__int128>(max_long);
    }
    return static_cast<__int128>(e.pos) - e.pending_sell - reserve >= -static_cast<__int128>(short_limit(max_short));
}

// Would an incoming order trade against a resting order of ours? MARKET crosses anything.
[[nodiscard]] LLTS_FORCE_INLINE constexpr bool crosses(protocol::Side incoming, int64_t incoming_px, bool incoming_market,
                                                       protocol::Side resting, int64_t resting_px) noexcept {
    if (incoming == resting || !valid_side(incoming) || !valid_side(resting)) {
        return false;
    }
    if (incoming_market) {
        return true;
    }
    return incoming == protocol::Side::BUY ? resting_px <= incoming_px : resting_px >= incoming_px;
}

}  // namespace rules

}  // namespace llts::risk
