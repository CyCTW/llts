#pragma once

#include <compare>
#include <cstdint>
#include <limits>
#include <optional>
#include <type_traits>

namespace llts::common {

// Fixed-point integer tick price representation (no floating-point in hot path).
// Example: with kDefaultScale = 10'000, $123.4500 is stored as 1'234'500 ticks.
class FixedPointPrice {
public:
    static constexpr int64_t kDefaultScale = 10'000;

    constexpr FixedPointPrice() noexcept = default;
    explicit constexpr FixedPointPrice(int64_t ticks) noexcept : ticks_(ticks) {}

    [[nodiscard]] static constexpr FixedPointPrice from_ticks(int64_t ticks) noexcept {
        return FixedPointPrice(ticks);
    }

    // Construct from integer whole units and fractional ticks (e.g. dollars and 1/10000ths).
    [[nodiscard]] static constexpr std::optional<FixedPointPrice> from_parts(
        int64_t whole, int64_t frac_ticks, int64_t scale = kDefaultScale) noexcept {
        if (scale <= 0 || frac_ticks < 0 || frac_ticks >= scale) {
            return std::nullopt;
        }
        const __int128 prod = static_cast<__int128>(whole) * static_cast<__int128>(scale);
        const __int128 total = (whole >= 0) ? (prod + frac_ticks) : (prod - frac_ticks);
        if (total < std::numeric_limits<int64_t>::min() ||
            total > std::numeric_limits<int64_t>::max()) {
            return std::nullopt;
        }
        return FixedPointPrice(static_cast<int64_t>(total));
    }

    [[nodiscard]] constexpr int64_t ticks() const noexcept { return ticks_; }
    [[nodiscard]] constexpr bool is_valid() const noexcept { return ticks_ > 0; }

    [[nodiscard]] constexpr auto operator<=>(const FixedPointPrice&) const noexcept = default;

    [[nodiscard]] constexpr std::optional<FixedPointPrice> checked_add(
        FixedPointPrice rhs) const noexcept {
        int64_t out = 0;
        if (__builtin_add_overflow(ticks_, rhs.ticks_, &out)) {
            return std::nullopt;
        }
        return FixedPointPrice(out);
    }

    [[nodiscard]] constexpr std::optional<FixedPointPrice> checked_sub(
        FixedPointPrice rhs) const noexcept {
        int64_t out = 0;
        if (__builtin_sub_overflow(ticks_, rhs.ticks_, &out)) {
            return std::nullopt;
        }
        return FixedPointPrice(out);
    }

    // Exact 128-bit notional value in tick-shares: price_ticks * qty.
    [[nodiscard]] constexpr __int128 notional_ticks_i128(int64_t qty) const noexcept {
        return static_cast<__int128>(ticks_) * static_cast<__int128>(qty);
    }

    // Overflow-checked 64-bit notional value in tick-shares.
    [[nodiscard]] constexpr std::optional<int64_t> checked_notional_ticks(
        int64_t qty) const noexcept {
        const __int128 prod = notional_ticks_i128(qty);
        if (prod < std::numeric_limits<int64_t>::min() ||
            prod > std::numeric_limits<int64_t>::max()) {
            return std::nullopt;
        }
        return static_cast<int64_t>(prod);
    }

    // Overflow-checked notional divided by scale (e.g. integer currency units),
    // computing the product in __int128 before scaling to prevent intermediate overflow.
    [[nodiscard]] constexpr std::optional<int64_t> checked_notional_scaled(
        int64_t qty, int64_t scale = kDefaultScale) const noexcept {
        if (scale <= 0) {
            return std::nullopt;
        }
        const __int128 prod = notional_ticks_i128(qty);
        const __int128 scaled = prod / static_cast<__int128>(scale);
        if (scaled < std::numeric_limits<int64_t>::min() ||
            scaled > std::numeric_limits<int64_t>::max()) {
            return std::nullopt;
        }
        return static_cast<int64_t>(scaled);
    }

private:
    int64_t ticks_{0};
};

static_assert(sizeof(FixedPointPrice) == sizeof(int64_t));
static_assert(std::is_trivially_copyable_v<FixedPointPrice>);

}  // namespace llts::common
