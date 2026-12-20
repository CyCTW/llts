#pragma once

// Phase 6: markout / adverse-selection analysis.
//
// For a fill of q shares at price p on side s (+1 buy, -1 sell) at exchange time t:
//   markout(h) = s * (mid(t + h) - p)            [ticks per share, positive = good for us]
//   edge       = s * (mid_pre(t) - p)            [spread captured vs the pre-trade mid]
// where mid(T) is the last public mid at or before T, and mid_pre(t) the last mid strictly before
// t. Everything is integer (mid kept as 2 x mid = bid + ask). A horizon is valid only if t + h is
// inside the recorded mid timeline (no extrapolation past the end of data).
//
// The computation is a single two-pointer sweep per horizon over fills and mids that are both in
// time order: O(F + M) per horizon, no allocation besides the output.

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#include "llts/backtest/backtester.hpp"
#include "llts/backtest/market_recording.hpp"

namespace llts::backtest {

inline constexpr std::size_t kMarkoutHorizons = 6;
inline constexpr std::array<uint64_t, kMarkoutHorizons> kHorizonNs = {
    0, 100'000, 1'000'000, 10'000'000, 100'000'000, 1'000'000'000};
inline constexpr std::array<const char*, kMarkoutHorizons> kHorizonNames = {"0", "100us", "1ms", "10ms", "100ms",
                                                                            "1s"};

struct FillMarkout {
    int64_t mid_pre_x2{0};
    std::array<int64_t, kMarkoutHorizons> mo_x2{};  // per share, x2
    uint8_t valid_mask{0};
};

// Fills and mids must be sorted by timestamp (the backtester produces them that way).
inline void compute_markouts(const std::vector<FillRecord>& fills, const std::vector<MidPoint>& mids,
                             std::vector<FillMarkout>& out) {
    out.assign(fills.size(), FillMarkout{});
    if (mids.empty() || fills.empty()) {
        return;
    }
    const uint64_t last_ts = mids.back().ts_ns;
    // pre-trade mid (strictly before t)
    std::size_t j = 0;
    for (std::size_t i = 0; i < fills.size(); ++i) {
        const uint64_t t = fills[i].ts_ns;
        while (j < mids.size() && mids[j].ts_ns < t) {
            ++j;
        }
        out[i].mid_pre_x2 = j == 0 ? mids[0].mid_x2 : mids[j - 1].mid_x2;
    }
    for (std::size_t h = 0; h < kMarkoutHorizons; ++h) {
        std::size_t k = 0;
        for (std::size_t i = 0; i < fills.size(); ++i) {
            const FillRecord& f = fills[i];
            const uint64_t target = f.ts_ns + kHorizonNs[h];
            if (target > last_ts) {
                continue;
            }
            while (k + 1 < mids.size() && mids[k + 1].ts_ns <= target) {
                ++k;
            }
            if (mids[k].ts_ns > target) {
                continue;
            }
            const int64_t s = f.side == protocol::Side::BUY ? 1 : -1;
            out[i].mo_x2[h] = s * (mids[k].mid_x2 - 2 * f.price_ticks);
            out[i].valid_mask = static_cast<uint8_t>(out[i].valid_mask | (1U << h));
        }
    }
}

struct MarkoutGroup {
    uint64_t fills{0};
    int64_t qty{0};
    __int128 edge_x2_qty{0};
    std::array<__int128, kMarkoutHorizons> mo_x2_qty{};
    std::array<int64_t, kMarkoutHorizons> qty_valid{};

    void add(const FillRecord& f, const FillMarkout& m) noexcept {
        ++fills;
        qty += f.qty;
        const int64_t s = f.side == protocol::Side::BUY ? 1 : -1;
        edge_x2_qty += static_cast<__int128>(s * (m.mid_pre_x2 - 2 * f.price_ticks)) * f.qty;
        for (std::size_t h = 0; h < kMarkoutHorizons; ++h) {
            if ((m.valid_mask & (1U << h)) != 0) {
                mo_x2_qty[h] += static_cast<__int128>(m.mo_x2[h]) * f.qty;
                qty_valid[h] += f.qty;
            }
        }
    }
    // volume-weighted mean, ticks per share
    [[nodiscard]] double edge_ticks() const noexcept {
        return qty == 0 ? 0.0 : static_cast<double>(edge_x2_qty) / (2.0 * static_cast<double>(qty));
    }
    [[nodiscard]] double markout_ticks(std::size_t h) const noexcept {
        return qty_valid[h] == 0 ? 0.0
                                 : static_cast<double>(mo_x2_qty[h]) / (2.0 * static_cast<double>(qty_valid[h]));
    }
    // total markout PnL in ticks (qty x ticks) at horizon h
    [[nodiscard]] double markout_pnl_ticks(std::size_t h) const noexcept {
        return static_cast<double>(mo_x2_qty[h]) / 2.0;
    }
};

// Groups: index = side(0 buy,1 sell)*2 + aggressive(0/1); [4] = all.
struct MarkoutSummary {
    std::array<MarkoutGroup, 5> g{};

    void build(const std::vector<FillRecord>& fills, const std::vector<FillMarkout>& m) noexcept {
        g = {};
        for (std::size_t i = 0; i < fills.size(); ++i) {
            const std::size_t side = fills[i].side == protocol::Side::BUY ? 0U : 1U;
            g[side * 2U + fills[i].aggressive].add(fills[i], m[i]);
            g[4].add(fills[i], m[i]);
        }
    }
    [[nodiscard]] static const char* name(std::size_t i) noexcept {
        static constexpr const char* kNames[] = {"buy/passive", "buy/aggressive", "sell/passive", "sell/aggressive",
                                                 "all"};
        return kNames[i];
    }
};

// Per-fill CSV (one row per fill) consumed by tools/markout/markout_report.py.
// `label_header` / `label_values` are caller-defined leading columns (e.g. "run,strategy,venue,latency").
inline bool write_markout_csv(const std::string& path, const char* label_header, const std::string& label_values,
                              const std::vector<FillRecord>& fills, const std::vector<FillMarkout>& m, bool append) {
    std::FILE* f = std::fopen(path.c_str(), append ? "ab" : "wb");
    if (f == nullptr) {
        return false;
    }
    if (!append) {
        std::fprintf(f, "%s,side,liquidity,ts_ns,price,qty,queue_ahead,edge", label_header);
        for (const char* h : kHorizonNames) {
            std::fprintf(f, ",mo_%s", h);
        }
        std::fprintf(f, "\n");
    }
    for (std::size_t i = 0; i < fills.size(); ++i) {
        const FillRecord& r = fills[i];
        const int64_t s = r.side == protocol::Side::BUY ? 1 : -1;
        std::fprintf(f, "%s,%s,%s,%llu,%lld,%u,%lld,%.1f", label_values.c_str(),
                     r.side == protocol::Side::BUY ? "buy" : "sell", r.aggressive != 0 ? "aggressive" : "passive",
                     static_cast<unsigned long long>(r.ts_ns), static_cast<long long>(r.price_ticks), r.qty,
                     static_cast<long long>(r.queue_ahead_at_entry),
                     static_cast<double>(s * (m[i].mid_pre_x2 - 2 * r.price_ticks)) / 2.0);
        for (std::size_t h = 0; h < kMarkoutHorizons; ++h) {
            if ((m[i].valid_mask & (1U << h)) != 0) {
                std::fprintf(f, ",%.1f", static_cast<double>(m[i].mo_x2[h]) / 2.0);
            } else {
                std::fprintf(f, ",");
            }
        }
        std::fprintf(f, "\n");
    }
    return std::fclose(f) == 0;
}

}  // namespace llts::backtest
