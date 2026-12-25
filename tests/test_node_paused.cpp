// Who is paused must not take the others for dead, and who is dead is still found in time.
//
// Every process of a node judges others by the age of their heartbeat: the workers the supervisor, the
// supervisor the workers, the standby core the primary. A process that was itself stopped (or a whole machine
// that was asleep) sees old heartbeats when it goes on, of processes that are well.

#include "tests/test_framework.hpp"

#include <signal.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "tests/node_session_harness.hpp"

using namespace llts;
using test::Node;
using test::wait_for;
using Clock = std::chrono::steady_clock;

namespace {

void sleep_ms(uint64_t ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }
long long ms_since(Clock::time_point t) {
    return static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t).count());
}

unsigned rounds(const char* env, unsigned otherwise) {
    const char* e = std::getenv(env);
    return e != nullptr ? static_cast<unsigned>(std::strtoul(e, nullptr, 10)) : otherwise;
}

using Pids = std::array<int32_t, sup::kNumSlots>;
Pids pids(const Node& n) {
    Pids p{};
    for (std::size_t s = 0; s < p.size(); ++s) {
        p[s] = n.nc->procs[s].pid.load();
    }
    return p;
}

// The same processes as before, nobody has declared anybody dead, and the node trades.
void expect_untouched(Node& n, const char* what, const Pids& before, uint64_t takeovers) {
    const Pids now = pids(n);
    const bool same = now == before;
    const bool trades = n.nc->orphan_shutdown.load() == 0 && n.trades();
    std::printf("  %-34s same processes: %s, takeovers %llu, supervisor taken for dead: %llu, hung: %llu, trades: %s\n", what,
                same ? "yes" : "NO", static_cast<unsigned long long>(n.nc->ha_takeovers.load() - takeovers),
                static_cast<unsigned long long>(n.nc->supervisor_dead_detected.load()),
                static_cast<unsigned long long>(n.nc->hangs_detected.load()), trades ? "yes" : "NO");
    std::fflush(stdout);
    LLTS_EXPECT_TRUE(same);
    LLTS_EXPECT_TRUE(trades);
    LLTS_EXPECT_EQ(n.nc->ha_takeovers.load(), takeovers);
    LLTS_EXPECT_EQ(n.nc->oob_kill.load(), 0U);
}

// Slot sleeps for `ms` between the two reads, with the supervisor's leash at `leash_ms`.
void pause_between_the_reads(std::size_t slot, uint32_t ms, uint64_t leash_ms) {
    Node n;
    LLTS_REQUIRE(n.boot(0x3U, {"--strategy-leash-ms", "20000"}));
    LLTS_REQUIRE(n.trades());
    const Pids before = pids(n);
    const uint64_t takeovers = n.nc->ha_takeovers.load();
    const auto age_ms = [&] {
        const uint64_t hb = n.nc->procs[slot].heartbeat_ns.load(), now = sup::xproc_now_ns();
        return now > hb ? (now - hb) / 1'000'000ULL : 0;
    };
    n.nc->supervisor_leash_ns = leash_ms * 1'000'000ULL;
    n.nc->fault_pause.store(sup::make_fault_pause(1, slot, ms));
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return age_ms() > ms * 8ULL / 10U; }));  // it does sleep
    (void)wait_for(5'000, [&] { return age_ms() < 50; });
    n.nc->supervisor_leash_ns = 2'000'000'000ULL;
    sleep_ms(300);
    expect_untouched(n, (std::string(sup::role_name(sup::kSlotSpecs[slot].role)) + " paused " + std::to_string(ms) + " ms").c_str(),
                     before, takeovers);
    n.finish();
}

struct Frozen {
    std::vector<pid_t> all;
    explicit Frozen(const Node& n) {
        all.push_back(n.sup);
        for (const int32_t p : pids(n)) {
            if (p > 0) {  // (kill(0) would stop this test)
                all.push_back(p);
            }
        }
        for (const pid_t p : all) {
            (void)::kill(p, SIGSTOP);
        }
    }
    void go_on(pid_t first, pid_t last, uint64_t apart_ms) const {
        if (first > 0) {
            (void)::kill(first, SIGCONT);
            sleep_ms(apart_ms);
        }
        for (const pid_t p : all) {
            if (p != last) {
                (void)::kill(p, SIGCONT);
            }
        }
        if (last > 0) {
            sleep_ms(apart_ms);
            (void)::kill(last, SIGCONT);
        }
    }
};

}  // namespace

LLTS_TEST(strategy_paused_between_the_reads) { pause_between_the_reads(sup::kSlotStrategy0, 3'000, 2'000); }
// (The supervisor ends a gateway after 2 s without a heartbeat, the standby replaces a core after 0.5 s.)
LLTS_TEST(gateway_paused_between_the_reads) { pause_between_the_reads(sup::kSlotOrdGw0, 1'000, 500); }
LLTS_TEST(core_paused_between_the_reads) { pause_between_the_reads(sup::kSlotCore, 400, 200); }

// All processes stop and go on, as when the machine was asleep. In which order they run again is chance.
// LLTS_PAUSE_ROUNDS: how often each pause (default 1).
void whole_node_paused(const char* who) {
    Node n;
    LLTS_REQUIRE(n.boot(0x3U));  // strategies: 5 s leash
    LLTS_REQUIRE(n.trades());
    const Pids before = pids(n);
    const uint64_t takeovers = n.nc->ha_takeovers.load();
    const std::string w = who;
    for (unsigned round = 0; round < rounds("LLTS_PAUSE_ROUNDS", 1); ++round) {
        for (const unsigned ms : {300U, 1'000U, 7'000U}) {
            {
                const Frozen f(n);
                sleep_ms(ms);
                f.go_on(w == "supervisor first" ? n.sup : w == "standby core first" ? before[sup::kSlotCoreStandby] : 0,
                        w == "supervisor last" ? n.sup : w == "journald last" ? before[sup::kSlotJournald] : 0, 100);
            }
            sleep_ms(1'000);
            expect_untouched(n, ("node paused " + std::to_string(ms) + " ms, " + w).c_str(), before, takeovers);
            LLTS_EXPECT_EQ(n.nc->crashes_handled.load() + n.nc->hangs_detected.load(), 0ULL);
            LLTS_REQUIRE(n.nc->orphan_shutdown.load() == 0);
        }
    }
    n.finish();
}
LLTS_TEST(whole_node_paused_supervisor_first) { whole_node_paused("supervisor first"); }
LLTS_TEST(whole_node_paused_supervisor_last) { whole_node_paused("supervisor last"); }
LLTS_TEST(whole_node_paused_standby_core_first) { whole_node_paused("standby core first"); }
LLTS_TEST(whole_node_paused_journald_last) { whole_node_paused("journald last"); }

std::size_t standby_slot(const Node& n) {
    return n.nc->ha_primary_slot.load() == sup::kSlotCore ? sup::kSlotCoreStandby : sup::kSlotCore;
}
// The standby follows. (ha_standby_warm alone may still be that of the one that has just taken over; and the
// supervisor watches a process from when it is READY.)
bool standby_follows(const Node& n) {
    return wait_for(60'000, [&] {
        return n.nc->procs[standby_slot(n)].state.load() == static_cast<uint32_t>(sup::ProcState::READY) &&
               n.nc->ha_standby_warm.load() == 1;
    });
}

// Only the primary core is paused, and goes on when the standby takes over or has just done so. It must not
// send anything any more: the gateways refuse its epoch, and it is ended.
LLTS_TEST(paused_primary_does_not_trade_on_after_the_takeover) {
    Node n;
    LLTS_REQUIRE(n.boot(0x3U));
    LLTS_REQUIRE(n.trades());
    for (const unsigned after_ms : {0U, 1U, 5U, 20U, 300U}) {
        LLTS_REQUIRE(standby_follows(n));
        const int32_t old = n.nc->ha_primary_pid.load();
        const uint64_t takeovers = n.nc->ha_takeovers.load(), epoch = n.nc->ha.fencing_epoch.load();
        LLTS_REQUIRE(old > 0 && ::kill(old, SIGSTOP) == 0);
        LLTS_EXPECT_TRUE(wait_for(10'000, [&] { return n.nc->ha.fencing_epoch.load() > epoch; }));
        sleep_ms(after_ms);
        (void)::kill(old, SIGCONT);
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.nc->ha_takeovers.load() > takeovers; }));
        LLTS_REQUIRE(n.trades());
        const bool gone = common::process_start_time(old) == 0;
        std::printf("  primary goes on %3u ms after the new epoch: old one gone: %s, epoch %llu -> %llu, sent twice: %llu\n", after_ms,
                    gone ? "yes" : "NO", static_cast<unsigned long long>(epoch),
                    static_cast<unsigned long long>(n.nc->ha.fencing_epoch.load()), static_cast<unsigned long long>(n.repeated()));
        std::fflush(stdout);
        LLTS_EXPECT_TRUE(gone);
        LLTS_EXPECT_EQ(n.nc->ha.fencing_epoch.load(), epoch + 1);
        LLTS_EXPECT_EQ(n.nc->ha_takeovers.load(), takeovers + 1);
        LLTS_EXPECT_EQ(n.repeated(), 0ULL);
    }
    n.finish();
}

// The supervisor is dead or stopped: trading is locked in time, also when everything was paused before.
LLTS_TEST(dead_supervisor_is_found_in_time) {
    for (const char* how : {"killed", "stopped", "stopped with the node, which goes on"}) {
        Node n;
        LLTS_REQUIRE(n.boot(0x3U));
        LLTS_REQUIRE(n.trades());
        const std::string h = how;
        const Pids workers = pids(n);
        auto t0 = Clock::now();
        if (h == "killed") {
            (void)::kill(n.sup, SIGKILL);
        } else if (h == "stopped") {
            (void)::kill(n.sup, SIGSTOP);
        } else {
            const Frozen f(n);
            sleep_ms(3'000);
            t0 = Clock::now();
            f.go_on(0, n.sup, 0);
            (void)::kill(n.sup, SIGSTOP);
        }
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.nc->oob_kill.load() != 0; }));
        const long long locked = ms_since(t0);
        LLTS_EXPECT_EQ(n.nc->trading_state.load(), static_cast<uint32_t>(sup::TradingState::LOCKED));
        (void)::kill(n.sup, SIGKILL);  // (a stopped parent leaves zombies)
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] {
            return std::none_of(workers.begin(), workers.end(), [](int32_t p) { return common::process_start_time(p) != 0; });
        }));
        std::printf("  supervisor %-38s locked after %lld ms, all processes gone after %lld ms\n", how, locked, ms_since(t0));
        std::fflush(stdout);
        LLTS_EXPECT_LT(locked, h == "killed" ? 1'000 : 3'500);
        LLTS_EXPECT_GE(locked, h == "stopped" ? 1'900 : 0);
        (void)test::wait_exit(n.sup);
        n.sup = -1;
    }
}

// The supervisor and the standby core still find who hangs, after the same time as before.
// LLTS_HANG_ROUNDS: how often (default 2); LLTS_HANG_REPORT_ONLY: no limits, for measuring under load.
LLTS_TEST(hung_process_is_found_in_time) {
    Node n;
    const char* leash = std::getenv("LLTS_HANG_LEASH_MS");
    const long long leash_ms = leash != nullptr ? std::atoll(leash) : 1'000;
    const bool check = std::getenv("LLTS_HANG_REPORT_ONLY") == nullptr;
    LLTS_REQUIRE(n.boot(0x3U, {"--strategy-leash-ms", std::to_string(leash_ms)}));
    LLTS_REQUIRE(n.trades());
    struct Watched {
        const char* what;
        long long limit_ms;
        std::vector<double> ms{};
    };
    Watched strategy{"strategy hangs, ended after", leash_ms}, gateway{"gateway hangs, ended after", 2'000},
        core{"standby core hangs, ended after", 2'000}, takeover{"primary core hangs, new epoch after", 500},
        bound{"primary core hangs, new one bound after", 500}, dead{"gateway killed, noticed after", 0};
    const auto ms_after = [](uint64_t t0, uint64_t t) { return static_cast<double>(t - t0) / 1e6; };
    for (unsigned round = 0; round < rounds("LLTS_HANG_ROUNDS", 2); ++round) {
        LLTS_REQUIRE(standby_follows(n));
        // All three at once: each is judged by its own heartbeat.
        const std::pair<std::size_t, Watched*> hung[] = {
            {sup::kSlotStrategy0, &strategy}, {sup::kSlotOrdGw0, &gateway}, {standby_slot(n), &core}};
        uint32_t restarts[3];
        uint64_t t0[3], found[3]{};
        for (std::size_t i = 0; i < 3; ++i) {
            restarts[i] = n.nc->procs[hung[i].first].restarts.load();
            t0[i] = sup::xproc_now_ns();
            LLTS_REQUIRE(::kill(n.nc->procs[hung[i].first].pid.load(), SIGSTOP) == 0);
        }
        LLTS_REQUIRE(wait_for(60'000, [&] {
            for (std::size_t i = 0; i < 3; ++i) {
                if (found[i] == 0 && n.nc->procs[hung[i].first].restarts.load() > restarts[i]) {
                    found[i] = sup::xproc_now_ns();
                }
            }
            return found[0] != 0 && found[1] != 0 && found[2] != 0;
        }));
        for (std::size_t i = 0; i < 3; ++i) {
            hung[i].second->ms.push_back(ms_after(t0[i], found[i]));
        }
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(standby_follows(n));
        // The primary core: the standby judges.
        const uint64_t takeovers = n.nc->ha_takeovers.load(), stopped = sup::xproc_now_ns();
        LLTS_REQUIRE(::kill(n.nc->ha_primary_pid.load(), SIGSTOP) == 0);
        LLTS_REQUIRE(wait_for(60'000, [&] { return n.nc->ha_takeovers.load() > takeovers; }));
        takeover.ms.push_back(ms_after(stopped, n.nc->ha.last_takeover_ns.load()));
        bound.ms.push_back(ms_after(stopped, n.nc->ha_last_takeover_ns.load()));
        LLTS_REQUIRE(n.trades());
        // A process that has ended is found by waitpid, whatever its heartbeat was.
        const uint64_t killed = sup::xproc_now_ns();
        LLTS_REQUIRE(n.kill_slot(sup::kSlotOrdGw1));
        LLTS_REQUIRE(wait_for(60'000, [&] { return n.nc->last_crash_detect_ns.load() > killed; }));
        dead.ms.push_back(ms_after(killed, n.nc->last_crash_detect_ns.load()));
        LLTS_REQUIRE(n.trades());
    }
    for (Watched* w : {&strategy, &gateway, &core, &takeover, &bound, &dead}) {
        std::sort(w->ms.begin(), w->ms.end());
        std::printf("  %-42s median %7.1f ms, %7.1f to %7.1f (limit %lld, %zu times)\n", w->what, w->ms[w->ms.size() / 2],
                    w->ms.front(), w->ms.back(), w->limit_ms, w->ms.size());
        if (check) {
            LLTS_EXPECT_GE(w->ms.front(), static_cast<double>(w->limit_ms) - 20.0);  // (its last heartbeat was before)
            LLTS_EXPECT_LT(w->ms.back(), static_cast<double>(w->limit_ms) + 1'000.0);
        }
    }
    n.finish();
}

LLTS_TEST_MAIN()
