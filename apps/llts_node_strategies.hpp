#pragma once

// llts_node strategy registry (R2-5). Every entry here is compiled into llts_node; the
// supervisor selects one per strategy slot with `--strategy <sid>=<name>` (default: demo).
// `llts_node strategies` lists them.
//
// Adding your own StrategyConcept strategy:
//   1. include its header below;
//   2. add `sup::hosted<YourStrategy>("your_name", "one line")`, or, with a configuration,
//      `sup::hosted<YourStrategy, &make_your_strategy>(...)` where
//      `inline YourStrategy make_your_strategy() noexcept { return YourStrategy{cfg}; }`;
//   3. rebuild llts_node. The same type runs unchanged in Backtester / TradingPipeline.
// Several strategies in one process: `sup::hosted_group<strategy::StrategyGroup<A, B>, &make_ab>(...)`.
// To keep your registry outside this repository, configure with
//   -DLLTS_NODE_STRATEGIES_HEADER=/abs/path/my_registry.hpp
// and define `llts::node_registry::kNodeStrategies` there the same way.
//
// Configurations below keep every order <= 10 lots, the node core's per-order budget
// (capture::Decisions, StrategyBudget::max_order_qty).

#include <array>

#include "examples/strategies/depth_imbalance_taker.hpp"
#include "examples/strategies/ema_momentum_taker.hpp"
#include "examples/strategies/join_touch_mm.hpp"
#include "examples/strategies/queued_touch_mm.hpp"
#include "examples/strategies/risk_guarded.hpp"
#include "examples/strategies/twap_slicer.hpp"
#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/strategy/strategy_group.hpp"
#include "llts/supervisor/strategy_process.hpp"

namespace llts::node_registry {

inline examples::EmaMomentumTaker make_ema_momentum() noexcept {
    examples::EmaMomentumConfig c{};
    c.max_position = 10;  // exits are sent as one order of |position|
    return examples::EmaMomentumTaker{c};
}

inline examples::DepthImbalanceTaker make_depth_imbalance() noexcept {
    examples::DepthImbalanceConfig c{};
    c.max_position = 10;
    return examples::DepthImbalanceTaker{c};
}

inline examples::TwapSlicer make_twap() noexcept {
    examples::TwapSlicerConfig c{};
    c.target_qty = 10;  // the deadline MARKET sweep sends the whole remainder at once
    c.num_slices = 5;
    return examples::TwapSlicer{c};
}

inline examples::RiskGuarded<examples::JoinTouchMarketMaker> make_guarded_join_touch() noexcept {
    return examples::RiskGuarded<examples::JoinTouchMarketMaker>{examples::JoinTouchMarketMaker{}};
}

// Group C (RSK-08): two strategies in one strategy process. Member 0 trades as the slot's
// strategy id, member 1 as slot + kNumStrategies; each has its own core budget and kill flag,
// and a member that overruns its 5 ms callback budget is faulted alone.
using MomentumPair = strategy::StrategyGroup<examples::EmaMomentumTaker, examples::DepthImbalanceTaker>;
inline MomentumPair make_momentum_pair() noexcept { return MomentumPair{make_ema_momentum(), make_depth_imbalance()}; }

inline constexpr std::array kNodeStrategies{
    sup::demo_strategy("demo", "built-in demo: sid 0 quotes one tick behind the touch, sid 1 joins it and sweeps"),
    sup::hosted<examples::JoinTouchMarketMaker>("join_touch_mm", "examples: join/improve the touch, POST_ONLY, replace"),
    sup::hosted<examples::RiskGuarded<examples::JoinTouchMarketMaker>, &make_guarded_join_touch>(
        "guarded_join_touch_mm", "examples: join_touch_mm inside the RiskGuarded wrapper"),
    sup::hosted<examples::QueuedTouchMarketMaker>("queued_touch_mm",
                                                  "examples: follows the touch, quotes wait in the host (--strategy-rate)"),
    sup::hosted<examples::EmaMomentumTaker, &make_ema_momentum>("ema_momentum", "examples: EMA momentum IOC taker"),
    sup::hosted<examples::DepthImbalanceTaker, &make_depth_imbalance>(
        "depth_imbalance", "examples: 5-level imbalance taker (IOC + MARKET exits)"),
    sup::hosted<examples::TwapSlicer, &make_twap>("twap", "examples: TWAP slicer, passive -> IOC -> MARKET, on_timer"),
    sup::hosted<strategy::InventorySkewedMarketMaker>("inventory_mm", "framework: inventory-skewed market maker MVP"),
    sup::hosted_group<MomentumPair, &make_momentum_pair>(
        "momentum_pair", "group: ema_momentum + depth_imbalance in one process (two core strategy ids)"),
};

}  // namespace llts::node_registry
