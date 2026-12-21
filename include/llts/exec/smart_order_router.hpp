#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

#include "llts/common/platform.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::exec {

// Smart Order Router across venues (e.g. venue 0 = OUCH, venue 1 = FIX).
//
// Marketable orders: sweep venues by effective price (price +/- taker fee), taking at most the
// displayed quantity at each venue's top of book; any remainder goes to the best venue.
// Passive orders: lowest maker fee, then least outstanding orders (spreads session load),
// then lowest latency.
// Venues that are unhealthy (session down, CANCEL_ONLY, quote stale) are never chosen.
// Pure integer arithmetic; fees are in ticks per unit scaled by kFeeScale.

inline constexpr int64_t kFeeScale = 10'000;  // fee_ticks_x10000 per unit

struct VenueState {
    bool healthy{false};
    int64_t bid_px{0};
    int64_t bid_qty{0};
    int64_t ask_px{0};
    int64_t ask_qty{0};
    uint64_t quote_ts_ns{0};
    int64_t taker_fee_x{0};  // ticks * kFeeScale per unit
    int64_t maker_fee_x{0};
    uint64_t latency_ns{0};
    uint32_t outstanding{0};
};

struct RouteSlice {
    uint8_t venue{0};
    int64_t qty{0};
    int64_t price{0};
};

struct SorStats {
    uint64_t routed_marketable{0};
    uint64_t routed_passive{0};
    uint64_t split_orders{0};
    uint64_t no_route{0};
    std::array<uint64_t, 8> per_venue{};
};

template <std::size_t MaxVenues = 8>
class SmartOrderRouter {
    static_assert(MaxVenues <= 8);

public:
    void set_venue_count(std::size_t n) noexcept { n_ = n < MaxVenues ? n : MaxVenues; }
    [[nodiscard]] std::size_t venue_count() const noexcept { return n_; }
    [[nodiscard]] VenueState& venue(std::size_t v) noexcept { return venues_[v]; }
    [[nodiscard]] const VenueState& venue(std::size_t v) const noexcept { return venues_[v]; }
    void set_max_quote_age(uint64_t ns) noexcept { max_quote_age_ns_ = ns; }

    void update_quote(std::size_t v, int64_t bid_px, int64_t bid_qty, int64_t ask_px, int64_t ask_qty,
                      uint64_t ts_ns) noexcept {
        VenueState& s = venues_[v];
        s.bid_px = bid_px;
        s.bid_qty = bid_qty;
        s.ask_px = ask_px;
        s.ask_qty = ask_qty;
        s.quote_ts_ns = ts_ns;
    }

    // Splits a marketable order into at most n_ slices. Returns number of slices (0 = no route).
    std::size_t route_marketable(protocol::Side side, int64_t limit_px, int64_t qty, uint64_t now_ns,
                                 std::array<RouteSlice, MaxVenues>& out) noexcept {
        std::array<uint8_t, MaxVenues> order{};
        std::size_t m = 0;
        for (std::size_t v = 0; v < n_; ++v) {
            if (usable(v, now_ns)) {
                order[m++] = static_cast<uint8_t>(v);
            }
        }
        if (m == 0) {
            ++stats_.no_route;
            return 0;
        }
        const bool buy = side == protocol::Side::BUY;
        // insertion sort by effective price (m <= 8)
        for (std::size_t i = 1; i < m; ++i) {
            const uint8_t key = order[i];
            std::size_t j = i;
            while (j > 0 && better(key, order[j - 1U], buy)) {
                order[j] = order[j - 1U];
                --j;
            }
            order[j] = key;
        }
        std::size_t n = 0;
        int64_t left = qty;
        for (std::size_t i = 0; i < m && left > 0; ++i) {
            const VenueState& s = venues_[order[i]];
            const int64_t px = buy ? s.ask_px : s.bid_px;
            const int64_t avail = buy ? s.ask_qty : s.bid_qty;
            if (px <= 0 || avail <= 0 || (buy ? px > limit_px : px < limit_px)) {
                continue;
            }
            const int64_t take = avail < left ? avail : left;
            out[n++] = RouteSlice{order[i], take, limit_px};
            left -= take;
        }
        if (left > 0) {
            if (n > 0) {
                out[0].qty += left;  // remainder rests at the best venue
            } else {
                out[n++] = RouteSlice{order[0], left, limit_px};
            }
        }
        ++stats_.routed_marketable;
        if (n > 1) {
            ++stats_.split_orders;
        }
        for (std::size_t i = 0; i < n; ++i) {
            ++stats_.per_venue[out[i].venue];
        }
        return n;
    }

    // Returns venue id or -1 if none is usable.
    int route_passive(uint64_t now_ns) noexcept {
        int best = -1;
        for (std::size_t v = 0; v < n_; ++v) {
            if (!venues_[v].healthy) {
                continue;
            }
            (void)now_ns;
            if (best < 0 || passive_better(v, static_cast<std::size_t>(best))) {
                best = static_cast<int>(v);
            }
        }
        if (best < 0) {
            ++stats_.no_route;
            return -1;
        }
        ++stats_.routed_passive;
        ++stats_.per_venue[static_cast<std::size_t>(best)];
        return best;
    }

    [[nodiscard]] const SorStats& stats() const noexcept { return stats_; }

private:
    [[nodiscard]] bool usable(std::size_t v, uint64_t now_ns) const noexcept {
        const VenueState& s = venues_[v];
        if (!s.healthy) {
            return false;
        }
        return max_quote_age_ns_ == 0 || (now_ns >= s.quote_ts_ns && now_ns - s.quote_ts_ns <= max_quote_age_ns_);
    }

    // Effective price comparison in ticks * kFeeScale (fee makes buys dearer, sells cheaper).
    [[nodiscard]] bool better(uint8_t a, uint8_t b, bool buy) const noexcept {
        const VenueState& x = venues_[a];
        const VenueState& y = venues_[b];
        if (buy) {
            const __int128 ex = static_cast<__int128>(x.ask_px) * kFeeScale + x.taker_fee_x;
            const __int128 ey = static_cast<__int128>(y.ask_px) * kFeeScale + y.taker_fee_x;
            if (ex != ey) {
                return ex < ey;
            }
        } else {
            const __int128 ex = static_cast<__int128>(x.bid_px) * kFeeScale - x.taker_fee_x;
            const __int128 ey = static_cast<__int128>(y.bid_px) * kFeeScale - y.taker_fee_x;
            if (ex != ey) {
                return ex > ey;
            }
        }
        return x.latency_ns < y.latency_ns;
    }

    [[nodiscard]] bool passive_better(std::size_t a, std::size_t b) const noexcept {
        const VenueState& x = venues_[a];
        const VenueState& y = venues_[b];
        if (x.maker_fee_x != y.maker_fee_x) {
            return x.maker_fee_x < y.maker_fee_x;
        }
        if (x.outstanding != y.outstanding) {
            return x.outstanding < y.outstanding;
        }
        return x.latency_ns < y.latency_ns;
    }

    std::array<VenueState, MaxVenues> venues_{};
    std::size_t n_{0};
    uint64_t max_quote_age_ns_{0};
    SorStats stats_{};
};

}  // namespace llts::exec
