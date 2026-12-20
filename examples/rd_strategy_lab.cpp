// rd_strategy_lab - run the RD example strategies (examples/strategies) through the backtester.
//
//   ./build-release/rd_strategy_lab [steps]
//
// For every latency scenario (0 ns, 10 us one-way, measured M3 distributions) each strategy runs
// on the L3 queue venue and on the full-visibility venue; one row per run. See
// docs/rd-user-validation.md for what each strategy tests and what the numbers mean.

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>

#include "examples/strategies/depth_imbalance_taker.hpp"
#include "examples/strategies/ema_momentum_taker.hpp"
#include "examples/strategies/join_touch_mm.hpp"
#include "examples/strategies/twap_slicer.hpp"
#include "llts/backtest/study.hpp"

using namespace llts;
using namespace llts::backtest;

namespace {

using ull = unsigned long long;
using ll = long long;

template <typename S, typename V, typename VC>
void run_one(const char* name, const MarketRecording& rec, const S& proto, const core::PipelineConfig& pcfg,
             const VC& vcfg, const LatencyScenario& lat) {
    BacktestConfig cfg{};
    cfg.pipeline = pcfg;
    cfg.latency = lat.cfg;
    auto bt = std::make_unique<Backtester<S, V>>();
    bt->reset(rec, cfg, vcfg, proto);
    bt->run();
    const auto& p = bt->pipeline();
    const auto& s = bt->stats();
    std::printf("%-9s %-9s fills=%6zu aggr=%5llu orders=%6llu risk_rej=%5llu pos=%4lld mtm=%8lld late_change_rej=%llu\n",
                name, lat.name, bt->fills().size(), static_cast<ull>(s.aggressive_fills),
                static_cast<ull>(p.orders_sent()), static_cast<ull>(p.risk_rejects()),
                static_cast<ll>(p.oms().net_position()),
                static_cast<ll>(p.oms().mark_to_market_pnl_ticks(bt->final_mid_x2() / 2)),
                static_cast<ull>(p.oms().late_change_rejects()));
}

}  // namespace

int main(int argc, char** argv) {
    const uint64_t steps = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 200'000;
    const auto rec = record_synthetic_market(phase6_recording(steps));
    const auto pc = phase6_pipeline_config(1);
    const LatencyScenario lats[] = {latency_constant("zero", 0), latency_constant("10us", 10'000), latency_measured()};
    for (const auto& lat : lats) {
        run_one<examples::JoinTouchMarketMaker, QueueVenue>("mm/L3", rec, examples::JoinTouchMarketMaker{}, pc,
                                                            QueueVenueConfig{}, lat);
        run_one<examples::JoinTouchMarketMaker, ExchangeVenue>("mm/full", rec, examples::JoinTouchMarketMaker{}, pc,
                                                               ExchangeVenueConfig{1}, lat);
        run_one<examples::EmaMomentumTaker, QueueVenue>("mom/L3", rec, examples::EmaMomentumTaker{}, pc,
                                                        QueueVenueConfig{}, lat);
        run_one<examples::EmaMomentumTaker, ExchangeVenue>("mom/full", rec, examples::EmaMomentumTaker{}, pc,
                                                           ExchangeVenueConfig{1}, lat);
        run_one<examples::TwapSlicer, QueueVenue>("twap/L3", rec, examples::TwapSlicer{}, pc,
                                                  QueueVenueConfig{}, lat);
        run_one<examples::TwapSlicer, ExchangeVenue>("twap/full", rec, examples::TwapSlicer{}, pc,
                                                     ExchangeVenueConfig{1}, lat);
        run_one<examples::DepthImbalanceTaker, QueueVenue>("dep/L3", rec, examples::DepthImbalanceTaker{}, pc,
                                                           QueueVenueConfig{}, lat);
        run_one<examples::DepthImbalanceTaker, ExchangeVenue>("dep/full", rec, examples::DepthImbalanceTaker{}, pc,
                                                              ExchangeVenueConfig{1}, lat);
    }
    return 0;
}
