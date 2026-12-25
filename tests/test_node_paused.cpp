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
#include <string>
#include <thread>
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

LLTS_TEST_MAIN()
