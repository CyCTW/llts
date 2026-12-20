#pragma once

// Phase 6: one backtest run = (recording, strategy, venue/queue model, latency) -> fills, mids,
// markouts, digest. Shared by apps/llts_backtest.cpp and benchmarks/bench_phase6.cpp.

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "llts/backtest/backtester.hpp"
#include "llts/backtest/exchange_venue.hpp"
#include "llts/backtest/latency_model.hpp"
#include "llts/backtest/markout.hpp"
#include "llts/backtest/queue_venue.hpp"
#include "llts/backtest/scenarios.hpp"

namespace llts::backtest {

enum class VenueModel : uint8_t { FULL = 0, L3 = 1, L2_FRONT = 2, L2_PRORATA = 3, L2_BACK = 4 };

[[nodiscard]] inline const char* to_string(VenueModel v) noexcept {
    switch (v) {
        case VenueModel::FULL:
            return "full";
        case VenueModel::L3:
            return "L3";
        case VenueModel::L2_FRONT:
            return "L2-front";
        case VenueModel::L2_PRORATA:
            return "L2-prorata";
        case VenueModel::L2_BACK:
            return "L2-back";
    }
    return "?";
}

struct LatencyScenario {
    const char* name;
    LatencyConfig cfg;
};

[[nodiscard]] inline LatencyScenario latency_constant(const char* name, uint64_t one_way_ns) noexcept {
    LatencyScenario s{name, {}};
    s.cfg.md = LatencyDistribution::constant(one_way_ns);
    s.cfg.order = LatencyDistribution::constant(one_way_ns);
    s.cfg.exec = LatencyDistribution::constant(one_way_ns);
    return s;
}

// Measured M3 distributions + a 5 us co-located wire each way.
[[nodiscard]] inline LatencyScenario latency_measured() noexcept {
    LatencyScenario s{"measured", {}};
    s.cfg.md = presets::md_phase4_open_loop(5'000);
    s.cfg.order = presets::t2t_phase3_default(5'000);
    s.cfg.exec = presets::md_phase4_open_loop(5'000);
    return s;
}

struct RunOutput {
    std::string strategy;
    std::string venue;
    std::string latency;
    BacktestStats stats{};
    RunDigest digest{};
    std::vector<FillRecord> fills;
    std::vector<MidPoint> mids;
    std::vector<FillMarkout> markouts;
    MarkoutSummary summary{};
    int64_t mtm_pnl_ticks{0};
    uint64_t orders_sent{0};
    uint64_t wall_ns{0};
    uint64_t markout_ns{0};
};

template <typename StrategyT, typename VenueT, typename VenueCfgT>
void run_backtest_into(RunOutput& out, const MarketRecording& rec, const BacktestConfig& cfg, const VenueCfgT& vcfg,
                       const StrategyT& proto) {
    auto bt = std::make_unique<Backtester<StrategyT, VenueT>>();
    bt->reset(rec, cfg, vcfg, proto, 1U << 18);
    const auto t0 = std::chrono::steady_clock::now();
    bt->run();
    const auto t1 = std::chrono::steady_clock::now();
    out.wall_ns = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
    out.stats = bt->stats();
    out.digest = bt->digest();
    out.fills = bt->fills();
    out.mids = bt->mids();
    out.orders_sent = bt->pipeline().orders_sent();
    out.mtm_pnl_ticks = bt->pipeline().oms().mark_to_market_pnl_ticks(bt->final_mid_x2() / 2);
    const auto m0 = std::chrono::steady_clock::now();
    compute_markouts(out.fills, out.mids, out.markouts);
    const auto m1 = std::chrono::steady_clock::now();
    out.markout_ns = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(m1 - m0).count());
    out.summary.build(out.fills, out.markouts);
}

template <typename StrategyT>
[[nodiscard]] inline RunOutput run_backtest(const MarketRecording& rec, const char* strategy_name,
                                            const StrategyT& proto, const core::PipelineConfig& pcfg, VenueModel vm,
                                            const LatencyScenario& lat) {
    RunOutput out{};
    out.strategy = strategy_name;
    out.venue = to_string(vm);
    out.latency = lat.name;
    BacktestConfig cfg{};
    cfg.pipeline = pcfg;
    cfg.latency = lat.cfg;
    if (vm == VenueModel::FULL) {
        run_backtest_into<StrategyT, ExchangeVenue>(out, rec, cfg, ExchangeVenueConfig{.strategy_id = pcfg.strategy_id},
                                                    proto);
        return out;
    }
    QueueVenueConfig q{};
    q.strategy_id = pcfg.strategy_id;
    q.visibility = vm == VenueModel::L3 ? QueueVisibility::L3_EXACT : QueueVisibility::L2_LEVEL;
    q.cancel = vm == VenueModel::L2_FRONT ? CancelAssumption::FRONT
                                          : (vm == VenueModel::L2_BACK ? CancelAssumption::BACK : CancelAssumption::PRORATA);
    run_backtest_into<StrategyT, QueueVenue>(out, rec, cfg, q, proto);
    return out;
}

}  // namespace llts::backtest
