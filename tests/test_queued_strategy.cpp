// The example strategy whose orders wait in the host (examples/strategies/queued_touch_mm.hpp):
//   - backtest == closed loop == node lockstep == sockets, with and without a message rate
//   - under latency: hard inventory cap, own order book == OMS, no order lost or counted twice
//   - on the real multi-process node with a message rate: core, strategy and gateway are killed and a
//     session drops while actions wait. What waited is dropped, nothing decided before a lock is sent
//     after it, the books agree and the capture replays.

#include <signal.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "examples/strategies/queued_touch_mm.hpp"
#include "examples/strategies/risk_guarded.hpp"
#include "llts/backtest/node_lockstep.hpp"
#include "llts/backtest/scenarios.hpp"
#include "llts/backtest/socket_lockstep.hpp"
#include "llts/backtest/study.hpp"
#include "llts/ipc/shm_region.hpp"
#include "llts/persistence/mmap_segmented_journal.hpp"
#include "llts/supervisor/node_control.hpp"
#include "tests/proc_util.hpp"
#include "tests/test_framework.hpp"

#ifndef LLTS_NODE_PATH
#error "LLTS_NODE_PATH must point at the llts_node binary"
#endif

using namespace llts;
using namespace llts::backtest;
using examples::QueuedTouchMarketMaker;
using examples::QueuedTouchMmConfig;
using protocol::Side;

namespace {

struct Run {
    std::string sha;
    std::size_t fills{0};
    int64_t max_abs_pos{0};
    bool books_agree{false};
    strategy::HostStats host{};
    QueuedTouchMarketMaker::Stats strat{};
};

template <typename V, typename VC>
Run backtest_run(const MarketRecording& rec, const QueuedTouchMarketMaker& proto, const core::PipelineConfig& pc,
                 const VC& vc, const LatencyScenario& lat) {
    BacktestConfig cfg{};
    cfg.pipeline = pc;
    cfg.latency = lat.cfg;
    auto bt = std::make_unique<Backtester<QueuedTouchMarketMaker, V>>();
    bt->reset(rec, cfg, vc, proto);
    bt->run();
    Run r{};
    const auto sha = bt->digest().sha;
    r.sha.assign(sha.begin(), sha.end());
    r.fills = bt->fills().size();
    int64_t pos = 0;
    for (const auto& f : bt->fills()) {
        pos += f.side == Side::BUY ? static_cast<int64_t>(f.qty) : -static_cast<int64_t>(f.qty);
        r.max_abs_pos = std::max(r.max_abs_pos, pos < 0 ? -pos : pos);
    }
    const auto& oms = bt->pipeline().oms();
    const auto& book = bt->strategy().orders();
    // The core knows nothing of a new order that still waits in the host.
    const auto sent = [&](Side s) {
        return book.total(s, strategy::leg::kCurrent).qty - book.total(s, strategy::leg::kNewQueued).qty;
    };
    r.books_agree = pos == oms.net_position() && sent(Side::BUY) == oms.pending_buy_qty() &&
                    sent(Side::SELL) == oms.pending_sell_qty() && book.untracked_reports() == 0;
    r.host = bt->pipeline().host().stats();
    r.strat = bt->strategy().stats();
    return r;
}

core::PipelineConfig rated(uint64_t per_sec, uint64_t burst) {
    auto pc = phase6_pipeline_config(1);
    pc.risk.max_msgs_per_sec = per_sec;
    pc.risk.burst = burst;
    return pc;
}

}  // namespace

LLTS_TEST(queued_example_trades_the_same_in_backtest_node_and_sockets) {
    const auto rec = record_synthetic_market(phase6_recording(40'000, 0xE5'0001ULL));
    for (const uint64_t rate : {0ULL, 2'000ULL}) {
        const auto pc = rated(rate, 4);
        const auto cl = run_closed_loop_reference(rec, pc, QueuedTouchMarketMaker{});
        const auto bt = backtest_run<ExchangeVenue>(rec, QueuedTouchMarketMaker{}, pc, ExchangeVenueConfig{1},
                                                    latency_constant("zero", 0));
        LLTS_EXPECT_TRUE(std::equal(cl.digest.sha.begin(), cl.digest.sha.end(), bt.sha.begin(), bt.sha.end(),
                                    [](auto a, char b) { return static_cast<char>(a) == b; }));
        const auto so = run_socket_lockstep(rec, pc, QueuedTouchMarketMaker{});
        LLTS_EXPECT_TRUE(so.ok && so.digest.sha == cl.digest.sha);
        NodeLockstepConfig nc{};
        nc.budget = pc.risk;
        const auto nl = run_node_lockstep(rec, QueuedTouchMarketMaker{}, nc);
        LLTS_REQUIRE(nl.fills.size() == cl.fills.size());
        for (std::size_t i = 0; i < cl.fills.size(); ++i) {
            LLTS_EXPECT_TRUE(cl.fills[i].ts_ns == nl.fills[i].ts_ns && cl.fills[i].qty == nl.fills[i].qty &&
                             cl.fills[i].price_ticks == nl.fills[i].price_ticks && cl.fills[i].side == nl.fills[i].side);
        }
        LLTS_EXPECT_EQ(nl.core_position, cl.digest.position);
        LLTS_EXPECT_EQ(nl.core_rejects, 0U);
        LLTS_EXPECT_TRUE(cl.fills.size() > 100);
        LLTS_EXPECT_EQ(nl.host.queued > 0, rate != 0);  // nothing is ever in flight without latency
        std::printf("  rate %llu: %zu fills, queued %llu\n", static_cast<unsigned long long>(rate), cl.fills.size(),
                    static_cast<unsigned long long>(nl.host.queued));
    }
}

LLTS_TEST(queued_example_keeps_its_cap_and_its_books_under_latency) {
    const auto rec = record_synthetic_market(phase6_recording(80'000, 0xE5'0002ULL));
    for (const uint64_t rate : {0ULL, 5'000ULL}) {
        for (const auto& lat : {latency_constant("10us", 10'000), latency_measured()}) {
            const auto pc = rated(rate, 4);
            const Run a = backtest_run<QueueVenue>(rec, QueuedTouchMarketMaker{}, pc, QueueVenueConfig{}, lat);
            const Run b = backtest_run<QueueVenue>(rec, QueuedTouchMarketMaker{}, pc, QueueVenueConfig{}, lat);
            const Run f = backtest_run<ExchangeVenue>(rec, QueuedTouchMarketMaker{}, pc, ExchangeVenueConfig{1}, lat);
            LLTS_EXPECT_TRUE(a.sha == b.sha);
            for (const Run* r : {&a, &f}) {
                LLTS_EXPECT_TRUE(r->books_agree);
                LLTS_EXPECT_LE(r->max_abs_pos, 60);  // never more, also with changes in flight and waiting
                LLTS_EXPECT_TRUE(r->fills > 500);
                LLTS_EXPECT_TRUE(r->host.queued > (rate != 0 ? 1'000U : 0U));
                LLTS_EXPECT_EQ(r->host.untracked_reports, 0U);
                // Every action that waited ended in exactly one way, but for the few still waiting.
                const uint64_t ended = r->host.released + r->host.expired + r->host.purged;
                LLTS_EXPECT_TRUE(ended <= r->host.queued);
            }
            // Refused instead of waiting: the same strategy with the queue switched off.
            QueuedTouchMmConfig off{};
            off.queue.enabled = false;
            const Run n = backtest_run<QueueVenue>(rec, QueuedTouchMarketMaker{off}, pc, QueueVenueConfig{}, lat);
            LLTS_EXPECT_EQ(n.host.queued, 0U);
            const uint64_t refused = a.strat.local_rejects + a.strat.rejects;
            const uint64_t refused_off = n.strat.local_rejects + n.strat.rejects;
            LLTS_EXPECT_TRUE(refused_off > refused);
            LLTS_EXPECT_TRUE(rate == 0 || refused_off > 5 * refused);
            std::printf("  rate %-5llu %-8s fills %zu, sent %llu, waited %llu, superseded %llu, refused %llu | "
                        "without queue: fills %zu, sent %llu, refused %llu\n",
                        static_cast<unsigned long long>(rate), lat.name, a.fills,
                        static_cast<unsigned long long>(a.strat.sent), static_cast<unsigned long long>(a.host.queued),
                        static_cast<unsigned long long>(a.host.superseded), static_cast<unsigned long long>(refused),
                        n.fills, static_cast<unsigned long long>(n.strat.sent),
                        static_cast<unsigned long long>(refused_off));
        }
    }
}

LLTS_TEST(queued_example_pulls_its_quotes_when_the_spread_closes) {
    const auto rec = record_synthetic_market(phase6_recording(40'000, 0xE5'0003ULL));
    QueuedTouchMmConfig cfg{};
    cfg.min_spread_ticks = 2;
    const Run r = backtest_run<QueueVenue>(rec, QueuedTouchMarketMaker{cfg}, rated(2'000, 4), QueueVenueConfig{},
                                           latency_measured());
    LLTS_EXPECT_TRUE(r.books_agree);
    LLTS_EXPECT_LE(r.max_abs_pos, 60);
    LLTS_EXPECT_TRUE(r.fills > 10);
    // the wrapper passes queue and events on
    static_assert(strategy::HasQueueConfig<examples::RiskGuarded<QueuedTouchMarketMaker>>);
}

// ---- the real node ---------------------------------------------------------------------------------------------

namespace {

using sup::NodeControl;

template <typename Pred>
bool wait_for(uint64_t timeout_ms, Pred&& p) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (p()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return p();
}

struct Node {
    pid_t sup{-1};
    ipc::ShmRegion ctl;
    NodeControl* nc{nullptr};
    std::string run_dir;
    std::string tag;

    bool boot() {
        const unsigned id = (0x4U << 20U) | (static_cast<unsigned>(::getpid()) & 0xFFFFFU);
        char hex[16];
        std::snprintf(hex, sizeof(hex), "%06x", id);
        tag = hex;
        run_dir = test::run_dir(std::string("node-") + hex);
        std::filesystem::remove_all(run_dir);
        // A long leash: on a busy sanitizer runner the default 250 ms makes the watchdog kill the
        // strategies over and over; this test injects its own faults, and stops the strategies for them.
        sup = test::spawn_exe(LLTS_NODE_PATH,
                              {"supervisor", "--tag", hex, "--run-dir", run_dir, "--strategy", "0=queued_touch_mm",
                               "--strategy", "1=queued_touch_mm", "--strategy-rate", "300:4", "--strategy-leash-ms", "20000"});
        char ctl_name[32];
        std::snprintf(ctl_name, sizeof(ctl_name), "/l%s_ctl", hex);
        if (sup <= 0 || !wait_for(30'000, [&] {
                if (!ctl.valid() && !ctl.attach(ctl_name, sizeof(NodeControl), false)) {
                    return false;
                }
                return reinterpret_cast<NodeControl*>(ctl.header())->magic.load() == sup::kNodeMagic;
            })) {
            return false;
        }
        nc = reinterpret_cast<NodeControl*>(ctl.header());
        // A strategy stopped just after it read the supervisor's heartbeat compares it with the time it goes
        // on: it would think the supervisor died, and exit. Not what this test is about.
        nc->supervisor_leash_ns = 120'000'000'000ULL;
        return wait_for(90'000, [&] { return nc->stage.load() == 5 && armed(); });
    }
    [[nodiscard]] bool armed() const {
        return nc->trading_state.load() == static_cast<uint32_t>(sup::TradingState::ARMED);
    }
    [[nodiscard]] uint64_t strat(std::size_t s, std::size_t idx) const {
        return nc->procs[sup::kSlotStrategy0 + s].stat[idx].load();
    }
    // Both strategies keep sending actions that had to wait. Under a sanitizer on a busy machine that is about
    // one a second.
    bool queues_run() {
        const std::array<uint64_t, 2> before{strat(0, sup::stat::kStratReleased), strat(1, sup::stat::kStratReleased)};
        return wait_for(120'000, [&] {
            return strat(0, sup::stat::kStratReleased) > before[0] + 20 && strat(1, sup::stat::kStratReleased) > before[1] + 20;
        });
    }
    [[nodiscard]] std::array<uint64_t, 2> purged() const {
        return {strat(0, sup::stat::kStratPurged), strat(1, sup::stat::kStratPurged)};
    }
    // Strategy s stopped at a moment when `waiting` orders wait in its host for certain.
    struct Paused {
        pid_t pid{0};
        uint64_t waiting{0};
        uint64_t purged{0};
        std::chrono::steady_clock::time_point since{};
    };
    // What a strategy publishes can be 1 ms old, and a pass of its loop that is under way when it stops goes
    // on afterwards: it may still replace or withdraw what waits. So stop it as soon as it publishes, and
    // count only a stop before the next pass. The number carries the heartbeat of the pass that counted, and
    // every pass starts with a new heartbeat: while both are equal the number is exact. (Comparing times
    // read here with the heartbeat is no proof: what another process stores can be seen 1 us late.)
    // Few stops are that quick, some in a thousand. One look; false = not this time.
    [[nodiscard]] bool pause(std::size_t s, uint64_t& last, Paused& out) {
        const sup::ProcSlot& slot = nc->procs[sup::kSlotStrategy0 + s];
        const pid_t pid = slot.pid.load();
        const uint64_t counted = slot.orders_waiting_ns.load();
        if (counted == last) {
            return false;
        }
        last = counted;
        if (pid <= 0 || slot.orders_waiting.load() == 0 || ::kill(pid, SIGSTOP) != 0) {
            return false;
        }
        const auto stop_by = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        bool stopped = test::is_stopped(pid);
        while (!stopped && std::chrono::steady_clock::now() < stop_by) {
            stopped = test::is_stopped(pid);
        }
        out = Paused{pid, slot.orders_waiting.load(), strat(s, sup::stat::kStratPurged), std::chrono::steady_clock::now()};
        if (stopped && out.waiting != 0 && exact(s)) {
            return true;
        }
        (void)::kill(pid, SIGCONT);
        out = Paused{};
        ++pauses_missed;
        return false;
    }
    [[nodiscard]] bool exact(std::size_t s) const {
        const sup::ProcSlot& slot = nc->procs[sup::kSlotStrategy0 + s];
        return slot.orders_waiting_ns.load() == slot.heartbeat_ns.load();
    }
    uint64_t pauses_missed{0};

    static constexpr std::chrono::seconds kFindLimit{180};
    // `fault` hits while orders wait in both strategies. The node registers it (`hit`), the strategies go on
    // and must drop every one of them; then trading is back (`back`) and the queues run again.
    template <typename Fault, typename Hit, typename Back>
    bool drops_what_waits(const char* what, Fault&& fault, Hit&& hit, Back&& back) {
        const auto start = std::chrono::steady_clock::now();
        std::array<Paused, 2> p{};
        std::array<uint64_t, 2> last{};
        while (p[0].pid == 0 || p[1].pid == 0) {
            const auto now = std::chrono::steady_clock::now();
            const bool give_up = now > start + kFindLimit;
            for (std::size_t s = 0; s < p.size(); ++s) {
                // The first one must not stay stopped for long: it has a leash.
                if (p[s].pid != 0 && (give_up || now > p[s].since + std::chrono::seconds(10))) {
                    (void)::kill(p[s].pid, SIGCONT);
                    p[s] = Paused{};
                } else if (p[s].pid == 0 && !give_up) {
                    (void)pause(s, last[s], p[s]);
                }
            }
            if (give_up) {
                std::printf("  %s: in %lld s there was no moment with orders waiting in both strategies: nothing was tested\n",
                            what, static_cast<long long>(kFindLimit.count()));
                std::fflush(stdout);
                return false;
            }
        }
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
        const bool registered = fault() && wait_for(10'000, hit);
        const bool still = exact(0) && exact(1);  // nothing ran since: the orders wait now, after the fault
        for (const Paused& x : p) {
            (void)::kill(x.pid, SIGCONT);
        }
        bool ok = registered && still;
        for (std::size_t s = 0; s < p.size(); ++s) {
            const auto dropped = [&] { return strat(s, sup::stat::kStratPurged) - p[s].purged; };
            const auto same = [&] { return nc->procs[sup::kSlotStrategy0 + s].pid.load() == p[s].pid; };
            const bool all = wait_for(10'000, [&] { return !same() || dropped() >= p[s].waiting; }) && same();
            std::printf("  %s: strategy %zu had %llu waiting, dropped %llu%s\n", what, s,
                        static_cast<unsigned long long>(p[s].waiting), static_cast<unsigned long long>(dropped()),
                        all ? "" : same() ? "  <-- NOT ALL DROPPED" : "  <-- THE PROCESS IS A NEW ONE: nothing to compare");
            ok = ok && all;
        }
        std::printf("  %s: %s%s, found the moment after %lld ms (%llu pauses missed it so far)\n", what,
                    registered ? "registered" : "THE NODE DID NOT REGISTER THE FAULT",
                    still ? "" : ", A STRATEGY RAN ON BEFORE THE FAULT", static_cast<long long>(ms),
                    static_cast<unsigned long long>(pauses_missed));
        std::fflush(stdout);  // not lost when ctest kills the test
        if (!wait_for(60'000, back)) {
            std::printf("  %s: trading did not come back\n", what);
            return false;
        }
        if (!queues_run()) {
            std::printf("  %s: the queues do not run again\n", what);
            return false;
        }
        return ok;
    }
    // While both are stopped: `ctl status` prints the same numbers.
    [[nodiscard]] bool status_shows_what_waits() const {
        const std::string cmd = std::string(LLTS_NODE_PATH) + " ctl " + tag + " status 2>&1";
        std::string text;
        if (FILE* f = ::popen(cmd.c_str(), "r"); f != nullptr) {
            std::array<char, 512> buf{};
            while (std::fgets(buf.data(), buf.size(), f) != nullptr) {
                text += buf.data();
            }
            (void)::pclose(f);
        }
        std::size_t at = 0;
        for (std::size_t s = 0; s < 2; ++s) {
            const std::string want =
                " orders_waiting=" + std::to_string(nc->procs[sup::kSlotStrategy0 + s].orders_waiting.load()) + "\n";
            at = text.find(want, at);
            if (at == std::string::npos) {
                std::printf("  ctl status does not show%s%s", want.c_str(), text.c_str());
                return false;
            }
            at += want.size() - 1;
        }
        return true;
    }
    bool kill9(std::size_t slot) {
        const int32_t pid = nc->procs[slot].pid.load();
        return pid > 0 && ::kill(pid, SIGKILL) == 0;
    }
    ~Node() {
        if (nc != nullptr) {
            nc->shutdown.store(1);
        } else if (sup > 0) {
            ::kill(sup, SIGKILL);
        }
        if (sup > 0) {
            (void)test::wait_exit(sup);
        }
        std::filesystem::remove_all(run_dir);
    }
};

struct Sent {
    uint64_t ts;
    uint64_t id;
};

// Ids are given out in the order of the decisions. An order sent after an ARM must therefore have a
// larger id than any order of the same strategy process sent well before that ARM: a smaller one was
// decided before the lock and waited through it. (The purge and the 10 ms limit both prevent that.)
std::size_t escaped(const std::string& journal, std::size_t& arms, std::size_t& checked) {
    std::vector<uint64_t> arm_ts;
    std::array<std::vector<Sent>, sup::kNumStrategies> sent;
    (void)persistence::MmapSegmentedJournal::scan_directory(
        journal, [&](uint64_t, uint64_t, persistence::SegmentedRecordKind kind, const uint8_t* p, uint16_t n) {
            if (kind == persistence::SegmentedRecordKind::STRATEGY_INPUT && n == sizeof(core::CoreInput)) {
                core::CoreInput in{};
                std::memcpy(&in, p, n);
                if (in.order.action != static_cast<uint8_t>(protocol::OrderAction::CANCEL) && in.ring < sent.size()) {
                    sent[in.ring].push_back({in.order.header.ts_ns, in.order.client_order_id});
                }
            } else if (kind == persistence::SegmentedRecordKind::CONTROL_APPLIED && n == sizeof(protocol::ControlCommand)) {
                protocol::ControlCommand c{};
                std::memcpy(&c, p, n);
                if (c.cmd_type == static_cast<uint16_t>(protocol::ControlCmdType::ARM_TRADING) &&
                    c.scope == static_cast<uint8_t>(protocol::ControlScope::GLOBAL)) {
                    arm_ts.push_back(c.header.ts_ns);
                }
            }
        });
    arms = arm_ts.size();
    std::size_t bad = 0;
    for (const uint64_t arm : arm_ts) {
        for (const auto& v : sent) {
            uint64_t newest = 0;
            for (const Sent& s : v) {
                newest = s.ts + 5'000'000 < arm ? std::max(newest, s.id) : newest;
            }
            for (const Sent& s : v) {
                // same process incarnation: same upper half of the id
                if (s.ts > arm && s.id >> 32U == newest >> 32U) {
                    ++checked;
                    bad += s.id < newest ? 1U : 0U;
                }
            }
        }
    }
    return bad;
}

}  // namespace

LLTS_TEST(queued_orders_do_not_survive_a_core_strategy_gateway_or_session_failure) {
    Node n;
    LLTS_REQUIRE(n.boot());
    LLTS_REQUIRE(n.queues_run());
    auto up = [&] {
        return n.armed() && n.nc->session_active[0].load() != 0 && n.nc->session_active[1].load() != 0 &&
               n.nc->core_unknown_orders.load() == 0;
    };

    // the primary core: locked, the standby takes over, re-armed
    uint64_t arms = 0, epoch = 0;
    LLTS_EXPECT_TRUE(n.drops_what_waits(
        "core killed",
        [&] {
            arms = n.nc->arm_count.load();
            const int32_t pid = n.nc->ha_primary_pid.load();
            epoch = n.nc->ha.fencing_epoch.load();
            return pid > 0 && ::kill(pid, SIGKILL) == 0;
        },
        [&] { return n.nc->ha.fencing_epoch.load() > epoch; },
        [&] { return n.nc->arm_count.load() > arms && up(); }));

    // the session of venue 0 for 30 ms: trading goes on at venue 1, the queues are emptied all the same
    uint64_t drops = 0;
    LLTS_EXPECT_TRUE(n.drops_what_waits(
        "session dropped",
        [&] {
            LLTS_EXPECT_TRUE(n.status_shows_what_waits());
            drops = n.nc->session_drops[0].load();
            n.nc->fault_session_drop_ms[0].store(30);
            return true;
        },
        [&] { return n.nc->session_drops[0].load() > drops; }, up));

    // the gateway of venue 0: its session died with it
    uint32_t restarts = 0;
    LLTS_EXPECT_TRUE(n.drops_what_waits(
        "gateway killed",
        [&] {
            restarts = n.nc->procs[sup::kSlotOrdGw0].restarts.load();
            return n.kill9(sup::kSlotOrdGw0);
        },
        [&] { return n.nc->procs[sup::kSlotOrdGw0].restarts.load() > restarts; }, up));

    // strategy 0: its queue is gone with it; the core cancels its orders, strategy 1 goes on
    const uint32_t s0 = n.nc->procs[sup::kSlotStrategy0].restarts.load();
    const uint64_t canceled = n.nc->strategy_cancel_done[0].load();
    const uint64_t released = n.strat(0, sup::stat::kStratReleased);
    LLTS_EXPECT_TRUE(n.kill9(sup::kSlotStrategy0));
    LLTS_EXPECT_TRUE(wait_for(30'000, [&] {
        return n.nc->procs[sup::kSlotStrategy0].restarts.load() > s0 && n.nc->strategy_cancel_done[0].load() > canceled;
    }));
    // The counters of the old process stay until the new one, which starts at zero, writes its own.
    LLTS_EXPECT_TRUE(wait_for(30'000, [&] { return n.strat(0, sup::stat::kStratReleased) < released; }));
    LLTS_EXPECT_TRUE(n.queues_run());

    for (std::size_t s = 0; s < 2; ++s) {
        std::printf("  strategy %zu: queued %llu, released %llu, purged %llu, bounced %llu\n", s,
                    static_cast<unsigned long long>(n.strat(s, sup::stat::kStratQueued)),
                    static_cast<unsigned long long>(n.strat(s, sup::stat::kStratReleased)),
                    static_cast<unsigned long long>(n.strat(s, sup::stat::kStratPurged)),
                    static_cast<unsigned long long>(n.strat(s, sup::stat::kStratBounced)));
        LLTS_EXPECT_EQ(n.nc->procs[sup::kSlotStrategy0 + s].hot_allocs.load(), 0ULL);
    }

    n.nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED));
    n.nc->quiesce.store(1);
    LLTS_EXPECT_TRUE(wait_for(45'000, [&] {
        return n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load() == 0 &&
               n.nc->venue_live_client_orders[0].load() == 0 && n.nc->venue_live_client_orders[1].load() == 0 &&
               n.nc->core_position.load() == n.nc->venue_net_fill[0].load() + n.nc->venue_net_fill[1].load();
    }));
    LLTS_EXPECT_EQ(n.nc->venue_duplicate_orders[0].load() + n.nc->venue_duplicate_orders[1].load(), 0U);
    n.nc->shutdown.store(1);
    LLTS_EXPECT_EQ(test::wait_exit(n.sup), 0);
    n.sup = -1;

    std::size_t armed = 0, checked = 0;
    const std::size_t bad = escaped(n.run_dir + "/capture-1/journal", armed, checked);
    std::printf("  %zu ARMs, %zu orders sent after one, %zu decided before it\n", armed, checked, bad);
    LLTS_EXPECT_TRUE(armed >= 2);
    LLTS_EXPECT_TRUE(checked > 100);
    LLTS_EXPECT_EQ(bad, 0U);
    const pid_t rp = test::spawn_exe(LLTS_NODE_PATH, {"replay", n.run_dir + "/capture-1"});
    LLTS_REQUIRE(rp > 0);
    LLTS_EXPECT_EQ(test::wait_exit(rp), 0);
}

LLTS_TEST_MAIN()
