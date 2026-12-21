// node_vs_backtest - the same StrategyConcept strategy in a backtest and on the llts_node code path.
//
//   ./build-release/node_vs_backtest [steps]
//
// For each example strategy (examples/strategies, unchanged):
//   backtest : Backtester<S, ExchangeVenue> at zero latency (TradingPipeline + full-visibility venue)
//   node     : run_node_lockstep - md-gw Market -> StrategyHost<S> -> intent queue -> core Decisions
//              (risk / STP / SOR / OMS) -> ord-gw OUCH adapter -> the same matching engine
// and prints whether the fill logs (time, id, price, qty, side, aggressor) are identical.
// Strategies that REPLACE (join_touch_mm) differ by the documented cancel-then-new emulation;
// for them the ledger checks (strategy == core == fills) are shown instead.
//
// Then run the very same types on the real multi-process node, e.g.
//   ./build-release/llts_node strategies
//   ./build-release/llts_node supervisor --duration-ms 3000 --strategy 0=ema_momentum --strategy 1=depth_imbalance --replay

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>

#include "examples/strategies/depth_imbalance_taker.hpp"
#include "examples/strategies/ema_momentum_taker.hpp"
#include "examples/strategies/join_touch_mm.hpp"
#include "examples/strategies/twap_slicer.hpp"
#include "llts/backtest/node_lockstep.hpp"
#include "llts/backtest/study.hpp"

using namespace llts;
using namespace llts::backtest;

namespace {

using ll = long long;
using ull = unsigned long long;

bool same_fills(const std::vector<FillRecord>& a, const std::vector<FillRecord>& b) {
    if (a.size() != b.size()) {
        return false;
    }
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (a[i].ts_ns != b[i].ts_ns || a[i].clord_id != b[i].clord_id || a[i].price_ticks != b[i].price_ticks ||
            a[i].qty != b[i].qty || a[i].side != b[i].side || a[i].aggressive != b[i].aggressive) {
            return false;
        }
    }
    return true;
}

template <typename S>
bool compare(const char* name, const MarketRecording& rec, const S& proto, const core::PipelineConfig& pc,
             const NodeLockstepConfig& nc, bool expect_identical) {
    BacktestConfig cfg{};
    cfg.pipeline = pc;
    cfg.latency = latency_constant("zero", 0).cfg;
    auto bt = std::make_unique<Backtester<S, ExchangeVenue>>();
    bt->reset(rec, cfg, ExchangeVenueConfig{1}, proto);
    bt->run();
    const auto node = run_node_lockstep(rec, proto, nc);
    const bool identical = same_fills(bt->fills(), node.fills);
    const int64_t bt_pos = bt->pipeline().oms().net_position();
    const bool ledgers = node.host_position == node.core_position;
    std::printf("%-16s backtest fills=%6zu pos=%4lld | node fills=%6zu pos=%4lld core=%4lld replace->cancel+new=%5llu "
                "market->limit=%4llu | %s\n",
                name, bt->fills().size(), static_cast<ll>(bt_pos), node.fills.size(),
                static_cast<ll>(node.host_position), static_cast<ll>(node.core_position),
                static_cast<ull>(node.host.replaces_emulated), static_cast<ull>(node.host.markets_converted),
                identical ? "IDENTICAL fills" : (ledgers ? "differs (replace emulation), ledgers agree" : "LEDGER MISMATCH"));
    return ledgers && (identical || !expect_identical);
}

}  // namespace

int main(int argc, char** argv) {
    const uint64_t steps = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 60'000;
    const auto rec = record_synthetic_market(phase6_recording(steps, 0xD5'0001ULL));
    const auto pc = phase6_pipeline_config(1);
    NodeLockstepConfig nc{};
    nc.budget.max_long = 150;  // the pipeline's PreTradeRiskConfig position limits
    nc.budget.max_short = 150;
    bool ok = true;
    ok = compare("ema_momentum", rec, examples::EmaMomentumTaker{}, pc, nc, true) && ok;
    ok = compare("depth_imbalance", rec, examples::DepthImbalanceTaker{}, pc, nc, true) && ok;
    ok = compare("twap", rec, examples::TwapSlicer{}, pc, nc, true) && ok;
    ok = compare("join_touch_mm", rec, examples::JoinTouchMarketMaker{}, pc, nc, false) && ok;
    std::printf("%s\n", ok ? "OK: backtest and node agree" : "FAIL");
    return ok ? 0 : 1;
}
