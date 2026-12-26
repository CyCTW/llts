#pragma once

// Single-process multi-strategy container (Group C, RSK-08).
//
//   StrategyGroup<A, B, ...>   std::tuple of StrategyConcept members. Every member is its own
//                              strategy for the core: its own strategy id (own budget, own kill
//                              flag, own client order id space), so the core isolates them
//                              exactly as if they ran in separate processes.
//   GroupHost<StrategyGroup>   one StrategyHost per member, dispatched with a fold expression
//                              (static dispatch, no virtual calls). Every callback into a member
//                              (book, timer) is timed with WatchClock; a member whose callback
//                              exceeds WatchdogConfig::budget_ns max_overruns times is FAULTED:
//                              it is never called again (its host is muted) and every live
//                              order it owns is canceled through the normal intent path. The
//                              other members keep trading.
//
// The node runs a group in one strategy process (registry entry sup::hosted_group<...>, member i
// in process slot p gets strategy id p + i * kNumStrategies); TradingPipeline / the backtester run
// it as StrategyT = StrategyGroup<...> (member i gets PipelineConfig::strategy_id + i). The
// watchdog is OFF by default (budget_ns = 0) so backtests stay deterministic; the node turns it on.

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <tuple>
#include <type_traits>
#include <utility>

#include "llts/common/clock.hpp"
#include "llts/strategy/strategy_host.hpp"

namespace llts::strategy {

template <StrategyConcept... S>
struct StrategyGroup {
    static_assert(sizeof...(S) >= 1, "a group needs at least one member");
    static constexpr std::size_t kSize = sizeof...(S);
    std::tuple<S...> members{};

    StrategyGroup() = default;
    explicit StrategyGroup(S... s) : members(std::move(s)...) {}

    template <std::size_t I>
    [[nodiscard]] auto& member() noexcept {
        return std::get<I>(members);
    }
    template <std::size_t I>
    [[nodiscard]] const auto& member() const noexcept {
        return std::get<I>(members);
    }
    void reset() noexcept {
        std::apply([](auto&... m) noexcept { (m.reset(), ...); }, members);
    }
};

template <typename T>
struct is_strategy_group : std::false_type {};
template <typename... S>
struct is_strategy_group<StrategyGroup<S...>> : std::true_type {};
template <typename T>
inline constexpr bool is_strategy_group_v = is_strategy_group<T>::value;

struct WatchdogConfig {
    uint64_t budget_ns{0};     // per callback; 0 = watchdog off
    uint32_t max_overruns{3};  // overruns before the member is faulted
};

struct MemberStats {
    uint64_t callbacks{0};
    uint64_t overruns{0};
    uint64_t max_ns{0};
    uint64_t total_ns{0};
    uint64_t fault_cancels{0};
    bool faulted{false};
};

template <typename Group, typename WatchClock = common::HardwareClock>
class GroupHost;

template <typename WatchClock, StrategyConcept... S>
class GroupHost<StrategyGroup<S...>, WatchClock> {
public:
    static constexpr std::size_t kSize = sizeof...(S);
    static constexpr bool kQueue = (HasQueueConfig<S> || ...);
    using Hosts = std::tuple<StrategyHost<S>...>;

    // Member i: strategy id base.strategy_id + i * sid_stride, client order ids from ids[i].
    GroupHost(StrategyGroup<S...>& g, HostConfig base, const std::array<exec::OrderIdGenerator, kSize>& ids,
              uint8_t sid_stride = 1, WatchdogConfig wd = {}, const WatchClock& clock = WatchClock{}) noexcept
        : hosts_(make_hosts(g, base, ids, sid_stride, std::index_sequence_for<S...>{})),
          base_sid_(base.strategy_id),
          stride_(sid_stride == 0 ? 1 : sid_stride),
          wd_(wd),
          clock_(clock) {}

    template <IntentSink Sink>
    std::size_t on_snapshot(const protocol::MarketBook5Snapshot& snap, Sink& sink) noexcept {
        std::size_t n = 0;
        for_each_member([&]<std::size_t I>(auto& h) noexcept {
            if (stats_[I].faulted) {
                h.observe(snap);
                return;
            }
            n += timed<I>(sink, snap.header.ts_ns, [&]() noexcept { return h.on_snapshot(snap, sink); });
        });
        return n;
    }

    template <IntentSink Sink>
    std::size_t on_book(const md::BookDepth<5>& depth, const protocol::EventHeader& trig, Sink& sink) noexcept {
        std::size_t n = 0;
        for_each_member([&]<std::size_t I>(auto& h) noexcept {
            if (!stats_[I].faulted) {
                n += timed<I>(sink, trig.ts_ns, [&]() noexcept { return h.on_book(depth, trig, sink); });
            }
        });
        return n;
    }

    void observe(const protocol::MarketBook5Snapshot& snap) noexcept {
        std::apply([&](auto&... h) noexcept { (h.observe(snap), ...); }, hosts_);
    }

    template <IntentSink Sink>
    std::size_t on_stale(const protocol::MarketBook5Snapshot& snap, bool trading, Sink& sink) noexcept {
        std::size_t n = 0;
        for_each_member([&]<std::size_t I>(auto& h) noexcept {
            if (stats_[I].faulted) {
                h.observe(snap);
                return;
            }
            n += timed<I>(sink, snap.header.ts_ns, [&]() noexcept { return h.on_stale(snap, trading, sink); });
        });
        return n;
    }

    template <IntentSink Sink>
    std::size_t on_timer(uint64_t now_ns, Sink& sink, bool market_down = false) noexcept {
        std::size_t n = 0;
        for_each_member([&]<std::size_t I>(auto& h) noexcept {
            if (!stats_[I].faulted) {
                n += timed<I>(sink, now_ns, [&]() noexcept { return h.on_timer(now_ns, sink, market_down); });
            }
        });
        return n;
    }

    // Held-back actions of the members (StrategyHost, order_queue.hpp). A faulted member still
    // sends the cancels that are waiting.
    template <IntentSink Sink>
    std::size_t poll(uint64_t now_ns, Sink& sink, bool hold_openings = false) noexcept {
        return std::apply([&](auto&... h) noexcept { return (h.poll(now_ns, sink, hold_openings) + ...); }, hosts_);
    }
    [[nodiscard]] uint64_t next_wakeup_ns() const noexcept {
        return std::apply([](const auto&... h) noexcept { return std::min({h.next_wakeup_ns()...}); }, hosts_);
    }
    void purge_queue(OrderCause why, uint64_t now_ns) noexcept {
        std::apply([&](auto&... h) noexcept { (h.purge_queue(why, now_ns), ...); }, hosts_);
    }
    void purge_if_killed(uint32_t killed_mask, uint64_t now_ns) noexcept {
        std::apply([&](auto&... h) noexcept { (h.purge_if_killed(killed_mask, now_ns), ...); }, hosts_);
    }
    void set_rate_limit(uint64_t msgs_per_sec, uint64_t burst) noexcept {
        std::apply([&](auto&... h) noexcept { (h.set_rate_limit(msgs_per_sec, burst), ...); }, hosts_);
    }
    void on_core_changed(uint64_t now_ns) noexcept {
        std::apply([&](auto&... h) noexcept { (h.on_core_changed(now_ns), ...); }, hosts_);
    }

    // Decisions produced outside a market callback, for member I.
    template <std::size_t I, IntentSink Sink>
    std::size_t submit(const DecisionBatch& batch, uint64_t now_ns, Sink& sink) noexcept {
        return stats_[I].faulted ? 0 : std::get<I>(hosts_).submit(batch, now_ns, sink);
    }

    // Reports are routed to the member whose id space the client order id belongs to.
    template <IntentSink Sink>
    void on_report(const protocol::ExecutionReport& r, Sink& sink) noexcept {
        const uint8_t sid = exec::OrderIdCodec::strategy_id(r.client_order_id);
        const std::size_t idx = sid >= base_sid_ ? static_cast<std::size_t>(sid - base_sid_) / stride_ : kSize;
        bool routed = false;
        for_each_member([&]<std::size_t I>(auto& h) noexcept {
            if (I == idx && (sid - base_sid_) % stride_ == 0) {
                h.on_report(r, sink);
                routed = true;
            }
        });
        if (!routed) {
            ++unrouted_;
        }
    }

    // Fault member I now (operator / test): mute it and cancel its live orders.
    template <IntentSink Sink>
    void fault(std::size_t i, uint64_t now_ns, Sink& sink) noexcept {
        for_each_member([&]<std::size_t I>(auto& h) noexcept {
            if (I == i && !stats_[I].faulted) {
                stats_[I].faulted = true;
                h.set_muted(true);
                stats_[I].fault_cancels += h.cancel_all(now_ns, sink);
                ++faults_;
            }
        });
    }

    // A faulted member decides nothing any more, so a cancel of it that was refused, or did not fit into
    // the ring, is sent again here. Call it now and then. Returns intents pushed.
    template <IntentSink Sink>
    std::size_t cancel_faulted(uint64_t now_ns, Sink& sink) noexcept {
        std::size_t n = 0;
        for_each_member([&]<std::size_t I>(auto& h) noexcept {
            if (stats_[I].faulted && h.live_orders() != 0) {
                n += h.cancel_all(now_ns, sink);
            }
        });
        return n;
    }

    void set_position(std::size_t i, int64_t pos) noexcept {
        for_each_member([&]<std::size_t I>(auto& h) noexcept {
            if (I == i) {
                h.set_position(pos);
            }
        });
    }

    void set_rate_limit(std::size_t i, uint64_t msgs_per_sec, uint64_t burst) noexcept {
        for_each_member([&]<std::size_t I>(auto& h) noexcept {
            if (I == i) {
                h.set_rate_limit(msgs_per_sec, burst);
            }
        });
    }

    [[nodiscard]] uint8_t member_strategy_id(std::size_t i) const noexcept {
        return static_cast<uint8_t>(base_sid_ + i * stride_);
    }
    [[nodiscard]] std::size_t live_orders() const noexcept {
        return std::apply([](const auto&... h) noexcept { return (h.live_orders() + ...); }, hosts_);
    }
    [[nodiscard]] std::size_t orders_waiting() const noexcept {
        return std::apply([](const auto&... h) noexcept { return (h.orders_waiting() + ...); }, hosts_);
    }
    [[nodiscard]] int64_t net_position() const noexcept {
        return std::apply([](const auto&... h) noexcept { return (h.net_position() + ...); }, hosts_);
    }
    [[nodiscard]] HostStats stats() const noexcept {
        HostStats t{};
        std::apply(
            [&](const auto&... h) noexcept {
                ((t.snapshots = h.stats().snapshots > t.snapshots ? h.stats().snapshots : t.snapshots,
                  t.decisions += h.stats().decisions, t.intents += h.stats().intents, t.reports += h.stats().reports,
                  t.local_rejects += h.stats().local_rejects, t.ring_full += h.stats().ring_full,
                  t.replaces_sent += h.stats().replaces_sent, t.replaces_done += h.stats().replaces_done,
                  t.replaces_refused += h.stats().replaces_refused,
                  t.markets_converted += h.stats().markets_converted,
                  t.untracked_reports += h.stats().untracked_reports, t.timer_calls += h.stats().timer_calls,
                  t.changes_throttled += h.stats().changes_throttled, t.out_of_order += h.stats().out_of_order,
                  t.queued += h.stats().queued, t.released += h.stats().released,
                  t.bounced += h.stats().bounced,
                  t.superseded += h.stats().superseded, t.expired += h.stats().expired, t.purged += h.stats().purged),
                 ...);
            },
            hosts_);
        return t;
    }
    [[nodiscard]] bool has_book() const noexcept { return std::get<0>(hosts_).has_book(); }
    [[nodiscard]] const md::BookDepth<5>& book() const noexcept { return std::get<0>(hosts_).book(); }
    [[nodiscard]] const MemberStats& member_stats(std::size_t i) const noexcept { return stats_[i]; }
    [[nodiscard]] uint64_t faults() const noexcept { return faults_; }
    // Bit i = member i is faulted (muted for good).
    [[nodiscard]] uint32_t faulted_mask() const noexcept {
        uint32_t m = 0;
        for (std::size_t i = 0; i < kSize; ++i) {
            m |= stats_[i].faulted ? 1U << i : 0U;
        }
        return m;
    }
    [[nodiscard]] uint64_t unrouted_reports() const noexcept { return unrouted_; }
    template <std::size_t I>
    [[nodiscard]] auto& host() noexcept {
        return std::get<I>(hosts_);
    }

private:
    template <std::size_t... I>
    static Hosts make_hosts(StrategyGroup<S...>& g, HostConfig base, const std::array<exec::OrderIdGenerator, kSize>& ids,
                            uint8_t stride, std::index_sequence<I...>) noexcept {
        auto cfg_for = [&](std::size_t i) noexcept {
            HostConfig c = base;
            c.strategy_id = static_cast<uint8_t>(base.strategy_id + i * (stride == 0 ? 1U : stride));
            return c;
        };
        return Hosts(StrategyHost<S>(std::get<I>(g.members), cfg_for(I), ids[I])...);
    }

    template <typename Fn>
    void for_each_member(Fn&& fn) noexcept {
        [&]<std::size_t... I>(std::index_sequence<I...>) noexcept {
            (fn.template operator()<I>(std::get<I>(hosts_)), ...);
        }(std::index_sequence_for<S...>{});
    }

    // Time one member callback; fault the member once it overran its budget max_overruns times.
    template <std::size_t I, typename Sink, typename Call>
    std::size_t timed(Sink& sink, uint64_t now_ns, Call&& call) noexcept {
        MemberStats& st = stats_[I];
        const uint64_t t0 = wd_.budget_ns != 0 ? clock_.now_ns() : 0;
        const std::size_t n = call();
        ++st.callbacks;
        if (wd_.budget_ns != 0) {
            const uint64_t t1 = clock_.now_ns();
            const uint64_t dt = t1 > t0 ? t1 - t0 : 0;
            st.total_ns += dt;
            st.max_ns = dt > st.max_ns ? dt : st.max_ns;
            if (dt > wd_.budget_ns && ++st.overruns >= wd_.max_overruns) {
                fault(I, now_ns, sink);
            }
        }
        return n;
    }

    Hosts hosts_;
    uint8_t base_sid_{0};
    uint8_t stride_{1};
    WatchdogConfig wd_{};
    WatchClock clock_{};
    std::array<MemberStats, kSize> stats_{};
    uint64_t faults_{0};
    uint64_t unrouted_{0};
};

}  // namespace llts::strategy
