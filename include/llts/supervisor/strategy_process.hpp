#pragma once

// Pluggable strategy processes for llts_node (R2-5).
//
// A node strategy slot runs one entry of a compile-time registry (see apps/llts_node_strategies.hpp):
//
//   inline constexpr std::array kNodeStrategies{
//       sup::demo_strategy("demo", "..."),                               // legacy built-in demo
//       sup::hosted<examples::JoinTouchMarketMaker>("join_touch_mm", "..."),
//       sup::hosted<MyStrategy, &make_my_strategy>("my_strategy", "..."),   // custom config
//       sup::hosted_group<strategy::StrategyGroup<A, B>>("a_and_b", "..."),  // Group C: one process, two ids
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

#include "llts/common/pause_watch.hpp"
#include "llts/common/platform.hpp"
#include "llts/exec/order_id_codec.hpp"
#include "llts/ipc/shm_ring.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/strategy/strategy_group.hpp"
#include "llts/strategy/strategy_host.hpp"
#include "llts/supervisor/node_control.hpp"

namespace llts::sup {

// What makes the actions a host holds back obsolete (strategy/order_queue.hpp). The counters only
// grow, so a stop and a restart between two loops are noticed too.
struct TradingEra {
    uint64_t arms{0};
    uint64_t core_epoch{0};
    uint64_t session_drops{0};  // venue sessions lost, gateway crashes included
    uint32_t killed_mask{0};  // bit = core strategy id
};

struct MessageRate {
    uint64_t per_sec{0};  // 0 = no limit
    uint64_t burst{0};
};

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
    bool (*market_down)(void* node){nullptr};        // no valid book, also when md-gw cannot say so any more
    int64_t (*core_position)(void* node, uint8_t sid){nullptr};  // the core's ledger for one strategy id
    exec::OrderIdGenerator (*ids_for)(void* node, uint8_t sid){nullptr};  // group member id spaces
    MessageRate (*rate_for)(void* node, uint8_t sid){nullptr};             // group member rates
    TradingEra (*era)(void* node){nullptr};                      // only read for strategies with a queue
    void (*idle)(void* node, bool did_work){nullptr};
    void (*stat)(void* node, std::size_t idx, uint64_t v){nullptr};
    void (*orders_waiting)(void* node, uint64_t n){nullptr};  // only strategies with a queue
    void (*members_muted)(void* node, uint32_t mask){nullptr};  // only groups: who its watchdog has shut up
    // The loop did not run for this long: the market data it has, and what waits in the ring, is old. 0 = off.
    uint64_t pause_limit_ns{0};
    void (*paused)(void* node, uint64_t gap_ns){nullptr};
    // Optional hot-path allocation guard hooks (ARC-04): armed once the node is ARMED, counts
    // published with the stats, disarmed when the loop ends.
    void (*loop_begin)(void* node){nullptr};
    void (*publish)(void* node){nullptr};
    void (*finish)(void* node){nullptr};
};

// Stat slots published by a hosted strategy (same indices as the legacy demo, see node_control.hpp).
struct StrategyStatIdx {
    std::size_t intents, snapshots, reports, live;
    std::size_t queued{4}, released{5}, purged{6}, bounced{7};  // only with a queue
};

using StrategyMain = int (*)(StrategyProcessIo&);

struct StrategyRegistration {
    std::string_view name;
    std::string_view summary;
    StrategyMain main{nullptr};  // nullptr = the node's built-in legacy demo loop
    std::size_t members{1};      // strategy ids it trades (a group: one each)
};

namespace detail {
struct RingSink {
    ipc::ShmSpscRing* ring;
    // Not 0: the strategy was paused and has seen no new market data yet. Its openings carry this time, too long
    // ago for the core, which refuses them; cancels go through.
    uint64_t opening_ns{0};
    bool push(const protocol::OrderIntent& in) noexcept {
        if (LLTS_LIKELY(opening_ns == 0) || in.action == static_cast<uint8_t>(protocol::OrderAction::CANCEL)) {
            return ring->try_push(in);
        }
        protocol::OrderIntent old = in;
        old.header.ts_ns = opening_ns;
        return ring->try_push(old);
    }
};
}  // namespace detail

// The strategy process main loop: fills first (so a decision sees every report already
// delivered), then every new snapshot in publication order, then the optional timer.
// `stat_idx` maps the four published counters onto ProcSlot::stat.
// One strategy-process loop for any host (StrategyHost<S> or GroupHost<StrategyGroup<...>>):
// fills first, then market snapshots, timers, stats. `inherit` restores the core's positions
// when trading (re)starts with no live orders (process restart).
template <typename HostT, typename Inherit>
int run_host_loop(StrategyProcessIo& io, HostT& host, Inherit&& inherit, StrategyStatIdx stat_idx) {
    detail::RingSink sink{io.intents};
    auto cur = io.market->cursor_at_latest();
    alignas(64) protocol::MarketBook5Snapshot snap{};
    bool ready = false, was_trading = false;
    uint32_t ready_snaps = 0;
    uint64_t next_pub = 0, next_timer = 0;
    common::PauseWatch pause(io.pause_limit_ns, sup::xproc_now_ns());
    uint64_t md_from = 0;  // market data received by md-gw until then is not used
    [[maybe_unused]] TradingEra era{};
    [[maybe_unused]] bool stale_feed = false;
    if constexpr (HostT::kQueue) {
        era = io.era != nullptr ? io.era(io.node) : TradingEra{};
        if (io.orders_waiting != nullptr) {
            io.orders_waiting(io.node, 0);  // not what the process before this one left
        }
    }
    constexpr bool kGroup = requires { host.faulted_mask(); };
    [[maybe_unused]] uint32_t muted = 0;
    [[maybe_unused]] uint64_t next_fault_cancel = 0;
    if constexpr (kGroup) {
        if (io.members_muted != nullptr) {
            io.members_muted(io.node, 0);  // (the same: not what the process before this one left)
        }
    }
    while (!io.stop(io.node)) {
        if (io.loop_begin != nullptr) {
            io.loop_begin(io.node);
        }
        bool work = false;
        const uint64_t now = sup::xproc_now_ns();
        io.heartbeat(io.node);
        io.intents->heartbeat(now);
        if (LLTS_UNLIKELY(pause.due(now)) && pause.look(now)) {
            if (io.paused != nullptr) {
                io.paused(io.node, pause.gap_ns());
            }
            md_from = now;
            sink.opening_ns = now > io.pause_limit_ns + 1U ? now - io.pause_limit_ns - 1U : 1U;
            stale_feed = true;
            if (host.has_book()) {  // the same as if md-gw had said it
                protocol::MarketBook5Snapshot gone{};
                gone.header = snap.header;
                gone.header.ts_ns = now;
                gone.header.flags = protocol::FLAG_END_OF_PACKET | protocol::FLAG_STALE;
                gone.instrument_id = snap.instrument_id;
                (void)host.on_stale(gone, ready && io.may_trade(io.node), sink);
            }
        }
        // With a time further ahead than that, nobody can tell when it was received.
        const uint64_t md_until = io.pause_limit_ns != 0 ? now + io.pause_limit_ns : UINT64_MAX;
        const bool trading = ready && io.may_trade(io.node);
        if (trading && !was_trading && host.live_orders() == 0 && io.core_position != nullptr) {
            inherit();  // restart: inherit the core's ledger
        }
        was_trading = trading;
        if constexpr (HostT::kQueue) {
            // Before anything else: what waited under the old conditions must not go out under the new.
            const TradingEra e = io.era != nullptr ? io.era(io.node) : TradingEra{};
            if (e.core_epoch != era.core_epoch) {
                host.on_core_changed(now);
            }
            if (e.session_drops != era.session_drops) {
                host.purge_queue(strategy::OrderCause::SESSION_DROPPED, now);
            }
            if (!trading || e.arms != era.arms) {
                host.purge_queue(strategy::OrderCause::TRADING_LOCKED, now);
            }
            if (e.killed_mask != 0) {
                host.purge_if_killed(e.killed_mask, now);
            }
            era = e;
        }
        protocol::ExecutionReport r{};
        while (io.fills->try_pop(r)) {
            host.on_report(r, sink);
            work = true;
        }
        // Before the snapshots are read: when it is over, the new book is among them.
        const bool market_down = io.market_down != nullptr && io.market_down(io.node);
        for (int k = 0; k < 64; ++k) {
            std::size_t bytes = 0;
            const Status st = io.market->try_read(cur, &snap, sizeof(snap), bytes);
            if (st == Status::OK) {
                if (bytes != sizeof(snap)) {
                    continue;
                }
                work = true;
                if (LLTS_UNLIKELY(snap.header.ts_ns <= md_from || snap.header.ts_ns > md_until)) {
                    continue;  // from before the pause, or it cannot be told
                }
                ++ready_snaps;
                const bool stale = (snap.header.flags & protocol::FLAG_STALE) != 0;
                stale_feed = stale;
                if (!stale) {
                    sink.opening_ns = 0;
                }
                if (stale) {
                    (void)host.on_stale(snap, trading, sink);
                } else if (trading) {
                    (void)host.on_snapshot(snap, sink);
                } else {
                    host.observe(snap);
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
        if (trading && host.has_book() && now >= next_timer) {
            next_timer = now + io.host.timer_interval_ns;
            work = host.on_timer(now, sink, market_down) > 0 || work;  // 0 for strategies without HasTimerHook
        }
        if constexpr (HostT::kQueue) {
            // Last, so the strategy has seen everything new. Do not sleep past the next release.
            work = host.poll(now, sink, stale_feed) > 0 || work;
            work = work || host.next_wakeup_ns() <= now + 50'000;
        }
        if constexpr (kGroup) {
            if (const uint32_t m = host.faulted_mask(); m != muted && io.members_muted != nullptr) {
                muted = m;
                io.members_muted(io.node, m);
            }
            if (muted != 0 && now >= next_fault_cancel) {
                next_fault_cancel = now + 1'000'000'000;
                work = host.cancel_faulted(now, sink) > 0 || work;
            }
        }
        if (now >= next_pub) {
            const auto st = host.stats();
            io.stat(io.node, stat_idx.intents, st.intents);
            io.stat(io.node, stat_idx.snapshots, st.snapshots);
            io.stat(io.node, stat_idx.reports, st.reports);
            io.stat(io.node, stat_idx.live, host.live_orders());
            if constexpr (HostT::kQueue) {
                io.stat(io.node, stat_idx.queued, st.queued);
                io.stat(io.node, stat_idx.released, st.released);
                io.stat(io.node, stat_idx.purged, st.purged);
                io.stat(io.node, stat_idx.bounced, st.bounced);
                if (io.orders_waiting != nullptr) {
                    io.orders_waiting(io.node, host.orders_waiting());  // last: the counters belong to it
                }
            }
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

template <strategy::StrategyConcept S>
int run_hosted_strategy(StrategyProcessIo& io, S proto, StrategyStatIdx stat_idx = {0, 1, 2, 3}) {
    auto strat = std::make_unique<S>(proto);
    strat->reset();
    auto host = std::make_unique<strategy::StrategyHost<S>>(*strat, io.host, io.ids);
    return run_host_loop(
        io, *host, [&] { host->set_position(io.core_position(io.node, io.host.strategy_id)); }, stat_idx);
}

// Node watchdog for hosted groups (RSK-08): a member whose market / timer callback takes longer
// than 5 ms five times is faulted (muted, its orders canceled); the other members keep trading.
inline constexpr strategy::WatchdogConfig kNodeGroupWatchdog{.budget_ns = 5'000'000, .max_overruns = 5};

template <typename... S>
int run_hosted_group(StrategyProcessIo& io, strategy::StrategyGroup<S...> proto, StrategyStatIdx stat_idx = {0, 1, 2, 3}) {
    using G = strategy::StrategyGroup<S...>;
    static_assert(G::kSize <= kMaxGroupMembers, "a node strategy process hosts at most kMaxGroupMembers strategies");
    auto group = std::make_unique<G>(std::move(proto));
    group->reset();
    std::array<exec::OrderIdGenerator, G::kSize> ids{};
    for (std::size_t i = 0; i < G::kSize; ++i) {
        const auto sid = static_cast<uint8_t>(io.host.strategy_id + i * kNumStrategies);
        ids[i] = io.ids_for != nullptr ? io.ids_for(io.node, sid) : io.ids;
    }
    auto host = std::make_unique<strategy::GroupHost<G>>(*group, io.host, ids, static_cast<uint8_t>(kNumStrategies),
                                                          kNodeGroupWatchdog);
    for (std::size_t i = 0; i < G::kSize && io.rate_for != nullptr; ++i) {
        const MessageRate r = io.rate_for(io.node, host->member_strategy_id(i));
        host->set_rate_limit(i, r.per_sec, r.burst);
    }
    return run_host_loop(
        io, *host,
        [&] {
            for (std::size_t i = 0; i < G::kSize; ++i) {
                host->set_position(i, io.core_position(io.node, host->member_strategy_id(i)));
            }
        },
        stat_idx);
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

template <typename G, G (*Make)()>
int hosted_group_main(StrategyProcessIo& io) {
    return run_hosted_group(io, Make());
}

// Several StrategyConcept strategies in one strategy process (G = strategy::StrategyGroup<...>,
// optionally built by Make). Member i of process slot p trades as strategy id p + i * kNumStrategies.
template <typename G, G (*Make)() = &default_make<G>>
    requires strategy::is_strategy_group_v<G>
constexpr StrategyRegistration hosted_group(std::string_view name, std::string_view summary) noexcept {
    return StrategyRegistration{name, summary, &hosted_group_main<G, Make>, G::kSize};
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
