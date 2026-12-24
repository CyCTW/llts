#pragma once

// The llts_node core's decisions: core::TradingCore (the one trading core, see
// core/trading_core.hpp) in its node configuration. The live core and the offline replay run
// exactly this code; they differ only in the Sink (live: WAL + rings, replay: compare with the
// WAL). TradingPipeline / the backtester run the same class with a single-venue configuration.

#include "llts/core/trading_core.hpp"
#include "llts/persistence/node_wal.hpp"

namespace llts::capture {

using core::kHealthMdStale;
using Input = core::CoreInput;
using Output = core::CoreOutput;
template <class T>
using OnVenue = core::CoreOnVenue<T>;
using State = core::CoreState;
using NullSink = core::NullCoreSink;

template <typename T>
bool decode(const uint8_t* p, uint16_t n, T& out) {
    return core::decode_record(p, n, out);
}

inline bool is_output(Kind k) {
    return k == Kind::ORDER_INTENT_WAL || k == Kind::STRATEGY_OUTPUT || k == Kind::RECONCILE_CORRECTION ||
           k == Kind::ADOPT_ORDER;
}

// Node configuration of the trading core.
struct Decisions : core::TradingCore<core::NodeCoreTraits> {
    using Base = core::TradingCore<core::NodeCoreTraits>;
    static constexpr unsigned kVenues = 2;
    static constexpr uint64_t kAckTimeoutNs = 5'000'000'000ULL;
    static constexpr std::size_t kReconGwCap = core::NodeCoreTraits::kReconGwCap;
    static_assert(kReconGwCap >= 2 * sup::kGwOrderCap, "reconciliation table load must stay <= 50 %");
    static_assert(core::NodeCoreTraits::kStrategies >= sup::kCoreStrategySlots, "one core slot per group member");

    // Per-strategy limits of the node core: the unified risk::RiskLimits (R2-3), the same type a
    // TradingPipeline backtest takes as PipelineConfig::risk. Short limits are magnitudes (R2-6).
    static constexpr risk::RiskLimits kStrategyLimits{.max_long_pos = 200,
                                                      .max_short_pos = 200,
                                                      .max_order_qty = 10,
                                                      .max_notional_ticks = 1'000'000'000'000LL,
                                                      .price_collar_bps = 500,
                                                      .max_open_orders = 16,
                                                      .max_msgs_per_sec = 0,
                                                      .burst = 0,
                                                      .max_loss_ticks = 0,
                                                      .self_trade_prevention = true,
                                                      .trading_armed = false,  // follows ARM_TRADING (RSK-07)
                                                      .kill_flag = false};

    [[nodiscard]] static core::TradingCoreConfig node_config() noexcept {
        core::TradingCoreConfig c{};
        c.instrument_id = sup::kInstrument;
        c.strategy_slots = static_cast<uint16_t>(sup::kCoreStrategySlots);  // group members included
        c.rings = static_cast<uint16_t>(sup::kNumStrategies);
        c.strategy_limits = kStrategyLimits;
        c.account = risk::AccountLimits{.max_long_pos = 300, .max_short_pos = 300};
        c.stp_policy = core::StpPolicy::REJECT_INCOMING;
        // RSK-01/02: Tier 1 gate in front of every NEW / REPLACE (kill layers, collar, md
        // staleness, hw_reserved).
        c.tier1 = true;
        c.tier1_instrument = risk::InstrumentRiskConfig{
            .lower_limit_ticks = 0,
            .upper_limit_ticks = 0,
            .max_collar_bps = 500,
            .max_collar_ticks = 0,
            .max_order_qty = 1000,
            .max_order_notional_ticks = 1'000'000'000'000LL,
            .max_long_pos = 300,
            .max_short_pos = 300,
            .max_md_age_ns = 2'000'000'000ULL,
            .stp_enabled = false,
            .atomic_replace = false,
        };
        c.venues = 2;
        c.taker_fee_x = {3000, 2000};
        c.venue_latency_ns = {5'000, 20'000};
        c.atomic_replace = false;
        c.ack_timeout_ns = kAckTimeoutNs;
        return c;
    }

    Decisions() : Base(node_config()) {}

    bool restore(uint64_t ts, Kind k, const uint8_t* p, uint16_t n, uint64_t id) {
        return Base::restore(k, p, n, id, kVersion, ts);
    }
};

}  // namespace llts::capture
