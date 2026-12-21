#pragma once

// Pluggable strategy processes for llts_node (R2-5).
//
// A node strategy slot runs one entry of a compile-time registry (see apps/llts_node_strategies.hpp):
//
//   inline constexpr std::array kNodeStrategies{
//       sup::demo_strategy("demo", "..."),                               // legacy built-in demo
//       sup::hosted<examples::JoinTouchMarketMaker>("join_touch_mm", "..."),
//       sup::hosted<MyStrategy, &make_my_strategy>("my_strategy", "..."),   // custom config
//   };
//
// and the supervisor picks an entry per slot with `--strategy <sid>=<name>`. Every hosted
// entry instantiates run_hosted_strategy<S>() at compile time: no dlopen, no virtual calls on
// the hot path, the strategy is inlined into its own loop exactly as in TradingPipeline. A
// new strategy is one line in the registry (or a registry header of your own selected with
// -DLLTS_NODE_STRATEGIES_HEADER=...) and a rebuild of llts_node.
//
// The node side is reached through StrategyProcessIo: the three rings of the slot plus a few
// function pointers (stop / heartbeat / ready / trading gate / idle / stats), called once per
// loop iteration, so this header does not depend on llts_node internals and can be tested alone.

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>

#include "llts/common/platform.hpp"
#include "llts/exec/order_id_codec.hpp"
#include "llts/ipc/shm_ring.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/strategy/strategy_host.hpp"
#include "llts/supervisor/node_control.hpp"

namespace llts::sup {

struct StrategyProcessIo {
    ipc::ShmSpmcRing* market{nullptr};   // md-gw -> every strategy (MarketBook5Snapshot)
    ipc::ShmSpscRing* intents{nullptr};  // this strategy -> core (OrderIntent), producer bound
    ipc::ShmSpscRing* fills{nullptr};    // core -> this strategy (ExecutionReport), consumer bound
    strategy::HostConfig host{};
    exec::OrderIdGenerator ids{};
    void* node{nullptr};
    bool (*stop)(void* node){nullptr};
    void (*heartbeat)(void* node){nullptr};
    void (*set_ready)(void* node){nullptr};
    bool (*may_trade)(void* node){nullptr};          // exit gate open (ARMED) && !quiesce
    int64_t (*core_position)(void* node){nullptr};   // the core's ledger for this strategy
    void (*idle)(void* node, bool did_work){nullptr};
    void (*stat)(void* node, std::size_t idx, uint64_t v){nullptr};
    // Optional hot-path allocation guard hooks (ARC-04): armed once the node is ARMED, counts
    // published with the stats, disarmed when the loop ends.
    void (*loop_begin)(void* node){nullptr};
    void (*publish)(void* node){nullptr};
    void (*finish)(void* node){nullptr};
};

// Stat slots published by a hosted strategy (same indices as the legacy demo, see node_control.hpp).
struct StrategyStatIdx {
    std::size_t intents, snapshots, reports, live;
};

using StrategyMain = int (*)(StrategyProcessIo&);

struct StrategyRegistration {
    std::string_view name;
    std::string_view summary;
    StrategyMain main{nullptr};  // nullptr = the node's built-in legacy demo loop
};

namespace detail {
struct RingSink {
    ipc::ShmSpscRing* ring;
    bool push(const protocol::OrderIntent& in) noexcept { return ring->try_push(in); }
};
}  // namespace detail

// The strategy process main loop: fills first (so a decision sees every report already
// delivered), then every new snapshot in publication order, then the optional timer.
// `stat_idx` maps the four published counters onto ProcSlot::stat.
template <strategy::StrategyConcept S>
int run_hosted_strategy(StrategyProcessIo& io, S proto, StrategyStatIdx stat_idx = {0, 1, 2, 3}) {
    auto strat = std::make_unique<S>(proto);
    strat->reset();
    auto host = std::make_unique<strategy::StrategyHost<S>>(*strat, io.host, io.ids);
    detail::RingSink sink{io.intents};
    auto cur = io.market->cursor_at_latest();
    alignas(64) protocol::MarketBook5Snapshot snap{};
    bool ready = false, was_trading = false;
    uint32_t ready_snaps = 0;
    uint64_t next_pub = 0, next_timer = 0;
    while (!io.stop(io.node)) {
        if (io.loop_begin != nullptr) {
            io.loop_begin(io.node);
        }
        bool work = false;
        const uint64_t now = sup::xproc_now_ns();
        io.heartbeat(io.node);
        io.intents->heartbeat(now);
        const bool trading = ready && io.may_trade(io.node);
        if (trading && !was_trading && host->live_orders() == 0 && io.core_position != nullptr) {
            host->set_position(io.core_position(io.node));  // restart: inherit the core's ledger
        }
        was_trading = trading;
        protocol::ExecutionReport r{};
        while (io.fills->try_pop(r)) {
            host->on_report(r, sink);
            work = true;
        }
        for (int k = 0; k < 64; ++k) {
            std::size_t bytes = 0;
            const Status st = io.market->try_read(cur, &snap, sizeof(snap), bytes);
            if (st == Status::OK) {
                if (bytes != sizeof(snap)) {
                    continue;
                }
                work = true;
                ++ready_snaps;
                const bool stale = (snap.header.flags & protocol::FLAG_STALE) != 0;
                if (trading && !stale) {
                    (void)host->on_snapshot(snap, sink);
                } else {
                    host->observe(snap);
                }
                continue;
            }
            if (st == Status::OVERRUN || st == Status::EPOCH_CHANGED) {
                io.market->resync(cur);  // slow consumer / md-gw restarted: jump to latest
            }
            break;
        }
        if (!ready && ready_snaps >= 20) {
            ready = true;
            io.set_ready(io.node);
        }
        if constexpr (strategy::HasTimerHook<S>) {
            if (trading && host->has_book() && now >= next_timer) {
                next_timer = now + io.host.timer_interval_ns;
                work = host->on_timer(now, sink) > 0 || work;
            }
        }
        if (now >= next_pub) {
            const auto& st = host->stats();
            io.stat(io.node, stat_idx.intents, st.intents);
            io.stat(io.node, stat_idx.snapshots, st.snapshots);
            io.stat(io.node, stat_idx.reports, st.reports);
            io.stat(io.node, stat_idx.live, host->live_orders());
            if (io.publish != nullptr) {
                io.publish(io.node);
            }
            next_pub = now + 1'000'000;
        }
        io.idle(io.node, work);
    }
    if (io.finish != nullptr) {
        io.finish(io.node);
    }
    return 0;
}

template <typename S>
S default_make() noexcept {
    return S{};
}

template <strategy::StrategyConcept S, S (*Make)() = &default_make<S>>
int hosted_strategy_main(StrategyProcessIo& io) {
    return run_hosted_strategy<S>(io, Make());
}

// Register a StrategyConcept type. `Make` builds the prototype (configuration); the process
// copies it, calls reset() and hosts it.
template <strategy::StrategyConcept S, S (*Make)() = &default_make<S>>
constexpr StrategyRegistration hosted(std::string_view name, std::string_view summary) noexcept {
    return StrategyRegistration{name, summary, &hosted_strategy_main<S, Make>};
}

constexpr StrategyRegistration demo_strategy(std::string_view name, std::string_view summary) noexcept {
    return StrategyRegistration{name, summary, nullptr};
}

template <std::size_t N>
[[nodiscard]] constexpr const StrategyRegistration* find_strategy(const std::array<StrategyRegistration, N>& reg,
                                                                  std::string_view name) noexcept {
    for (const auto& e : reg) {
        if (e.name == name) {
            return &e;
        }
    }
    return nullptr;
}

}  // namespace llts::sup
