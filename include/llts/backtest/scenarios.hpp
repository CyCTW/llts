#pragma once

// Phase 6 shared presets: recording, strategy and pipeline configs used by the tests, the
// llts_backtest CLI and bench_phase6, so every published number comes from the same setup.

#include <cstdint>

#include "llts/backtest/market_recording.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/strategy/imbalance_taker.hpp"
#include "llts/strategy/market_maker_mvp.hpp"

namespace llts::backtest {

// Golden Phase 1 market maker + a 20 us requote throttle. Without a throttle the MM re-quotes on
// its own quote's ITCH echo; at zero latency that is an unbounded loop at one instant (Phase 1's
// step-synchronous loop hid it by delaying our order responses to the next market step).
[[nodiscard]] inline strategy::MarketMakerConfig phase6_mm_config() noexcept {
    return strategy::MarketMakerConfig{
        .half_spread_ticks = 2,
        .quote_qty = 10,
        .skew_ticks_per_unit = 1,
        .skew_unit_qty = 20,
        .max_skew_ticks = 6,
        .requote_threshold_ticks = 1,
        .soft_position_limit = 80,
        .min_requote_interval_ns = 20'000,
    };
}

[[nodiscard]] inline core::PipelineConfig phase6_pipeline_config(uint8_t strategy_id = 1,
                                                                 exec::OuchTif tif = exec::OuchTif::DAY) noexcept {
    core::PipelineConfig p{};
    p.instrument_id = 1;
    p.strategy_id = strategy_id;
    p.default_tif = tif;
    p.risk.max_long_pos = 150;
    p.risk.max_short_pos = -150;
    p.risk.trading_armed = true;  // backtest harness explicitly arms trading
    return p;
}

[[nodiscard]] inline strategy::ImbalanceTakerConfig phase6_taker_config() noexcept {
    return strategy::ImbalanceTakerConfig{
        .imbalance_threshold_bps = 6'000, .qty = 10, .max_position = 60, .cooldown_ns = 2'000'000};
}

[[nodiscard]] inline RecordingConfig phase6_recording(uint64_t steps, uint64_t seed = 0x51A7'C0DE'0006ULL) noexcept {
    RecordingConfig rc{};
    rc.steps = steps;
    rc.flow.seed = seed;
    rc.timing_seed = seed ^ 0x7157'0000'0006ULL;
    return rc;
}

}  // namespace llts::backtest
