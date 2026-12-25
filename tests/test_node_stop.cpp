// A normal stop: no new orders, everything canceled and confirmed, the market data read to its end, positions
// compared, journals written, and only then the processes leave. NodeControl::shutdown, `ctl stop`, Ctrl-C and
// SIGTERM are the same stop.

#include "tests/test_framework.hpp"

#include <signal.h>
#include <sys/wait.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
#include <vector>

#include "tests/node_session_harness.hpp"

using namespace llts;
using test::has;
using test::kFix;
using test::kOuch;
using test::Node;
using test::wait_for;
using Clock = std::chrono::steady_clock;

namespace {

struct Stopped {
    int rc{-1};
    long long ms{0};
    std::string log;
};

// `md_gw_behind_ms`: the gateway is stopped that long while the node is asked to stop, so data waits for it.
Stopped ask_to_stop(Node& n, unsigned md_gw_behind_ms) {
    const int32_t md_gw = n.nc->procs[sup::kSlotMdGw].pid.load();
    if (md_gw_behind_ms != 0) {
        (void)::kill(md_gw, SIGSTOP);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    const auto t0 = Clock::now();
    n.nc->shutdown.store(1);
    if (md_gw_behind_ms != 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(md_gw_behind_ms));
        (void)::kill(md_gw, SIGCONT);
    }
    Stopped s;
    s.rc = test::wait_exit(n.sup);
    s.ms = static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count());
    n.sup = -1;
    s.log = test::slurp(n.log_path);
    const std::size_t at = s.log.find("md drain:");
    std::printf("  rc=%d after %lld ms, %s\n", s.rc, s.ms,
                at == std::string::npos ? "no md drain" : s.log.substr(at, s.log.find('\n', at) - at).c_str());
    std::fflush(stdout);
    return s;
}

// "[supervisor +2497.340 ms] WHAT": when the supervisor wrote that line. -1: it did not.
double logged_ms(const std::string& log, const char* what) {
    const std::size_t at = log.find(what);
    const std::size_t plus = at == std::string::npos ? at : log.rfind('+', at);
    return plus == std::string::npos ? -1 : std::strtod(log.c_str() + plus + 1, nullptr);
}

}  // namespace

LLTS_TEST(everything_sent_is_read_before_the_node_stops) {
    for (const unsigned behind_ms : {0U, 200U}) {
        Node n;
        LLTS_REQUIRE(n.boot(0x4U, {"--md-rate", "2000"}));
        LLTS_REQUIRE(n.trades());
        const Stopped s = ask_to_stop(n, behind_ms);
        LLTS_EXPECT_EQ(s.rc, 0);
        LLTS_EXPECT_TRUE(has(s.log, "md drain: complete"));
        // The reading alone, not the cancels before it nor the processes leaving after it.
        const double from = logged_ms(s.log, "stop: no order open"), to = logged_ms(s.log, "md drain:");
        LLTS_EXPECT_TRUE(from > 0 && to >= from && to - from < 5'000);
    }
}

// The same without a load run. After a restart of md-gw the counts say nothing, but the data still has to end.
LLTS_TEST(market_data_ends_after_a_restart_of_the_gateway) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U));
    LLTS_REQUIRE(n.trades());
    const uint32_t gen = n.nc->procs[sup::kSlotMdGw].generation.load();
    LLTS_REQUIRE(n.kill_slot(sup::kSlotMdGw) && n.restarted(sup::kSlotMdGw, gen));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->md_synced.load() != 0; }));
    const Stopped s = ask_to_stop(n, 0);
    LLTS_EXPECT_EQ(s.rc, 0);
    LLTS_EXPECT_TRUE(has(s.log, "md drain: nothing more arrived after freeze"));
}

// The last messages reach neither line and nothing tells the gateway so: the comparison must fail.
LLTS_TEST(lost_market_data_still_fails_the_stop) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U, {"--md-rate", "2000"}));
    LLTS_REQUIRE(n.trades());
    n.nc->fault_sim_md_silent_ms.store(120'000);
    const uint64_t sent = n.nc->sim_msgs.load();
    LLTS_REQUIRE(wait_for(10'000, [&] { return n.nc->sim_msgs.load() > sent + 100; }));
    const Stopped s = ask_to_stop(n, 0);
    LLTS_EXPECT_EQ(s.rc, 1);
    LLTS_EXPECT_TRUE(has(s.log, "md drain: FAILED"));
}

namespace {

// Two strategies that keep orders at both venues.
const std::vector<std::string> kQuoting = {"--strategy", "0=join_touch_mm", "--strategy", "1=join_touch_mm"};

std::vector<std::string> quoting(std::vector<std::string> more = {}) {
    std::vector<std::string> v = kQuoting;
    v.insert(v.end(), more.begin(), more.end());
    return v;
}
uint64_t at_venues(const Node& n) { return n.nc->venue_live_client_orders[0].load() + n.nc->venue_live_client_orders[1].load(); }

// The node has left by itself: nothing open, nothing crashed, everything on record.
void expect_clean(Node& n, int rc) {
    LLTS_EXPECT_EQ(rc, 0);
    const std::string log = test::slurp(n.log_path);
    LLTS_EXPECT_TRUE(has(log, "stop: no order open, the venues agree"));
    LLTS_EXPECT_TRUE(has(log, "md drain: complete"));
    LLTS_EXPECT_TRUE(has(log, "stop: complete"));
    LLTS_EXPECT_TRUE(!has(log, "CRASH"));
    LLTS_EXPECT_EQ(at_venues(n), 0ULL);
    LLTS_EXPECT_EQ(n.nc->core_position.load(), n.traded());
    LLTS_EXPECT_EQ(n.nc->journal_done.load(), 1U);
    for (const auto& p : n.nc->procs) {
        LLTS_EXPECT_EQ(p.pid.load(), 0);
    }
    const pid_t p = test::spawn_exe(LLTS_NODE_PATH, {"replay", n.run_dir + "/capture-1"});
    LLTS_EXPECT_EQ(p > 0 ? test::wait_exit(p) : -1, 0);
}
int left(Node& n) {
    const int rc = test::wait_exit(n.sup);
    n.sup = -1;
    return rc;
}
long long ms_since(Clock::time_point t) {
    return static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t).count());
}

}  // namespace

LLTS_TEST(ctl_stop_leaves_no_order_open) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U, quoting()));
    LLTS_REQUIRE(n.trades() && wait_for(10'000, [&] { return at_venues(n) > 0; }));
    int code = -1;
    const std::string said = n.output("stop --operator 77", &code);
    LLTS_EXPECT_EQ(code, 0);
    LLTS_EXPECT_TRUE(has(said, "stopped, no open orders"));
    expect_clean(n, left(n));
    LLTS_EXPECT_TRUE(has(test::slurp(n.log_path), "operator 77: ctl stop"));
}

// Every process of the node gets the SIGINT of a Ctrl-C.
LLTS_TEST(ctrl_c_and_sigterm_stop_the_same_way) {
    for (const int sig : {SIGINT, SIGTERM}) {
        Node n;
        n.own_group = true;
        LLTS_REQUIRE(n.boot(0x4U, quoting()));
        LLTS_REQUIRE(n.trades() && wait_for(10'000, [&] { return at_venues(n) > 0; }));
        LLTS_REQUIRE(::kill(-n.sup, sig) == 0);
        expect_clean(n, left(n));
    }
}

LLTS_TEST(ctrl_c_during_the_start) {
    Node n;
    n.own_group = true;
    const auto t0 = Clock::now();
    LLTS_EXPECT_TRUE(!n.boot(0x4U, quoting(), [&] {
        LLTS_EXPECT_EQ(::kill(-n.sup, SIGINT), 0);
        LLTS_EXPECT_EQ(left(n), 0);
    }));
    LLTS_EXPECT_LT(ms_since(t0), 20'000LL);
    LLTS_EXPECT_TRUE(has(test::slurp(n.log_path), "asked to stop during the start"));
    for (const auto& p : n.nc->procs) {
        LLTS_EXPECT_EQ(p.pid.load(), 0);
    }
}

namespace {

// From now on FIX says nothing, and an order there stays open: its book stands still as well. (An OUCH order
// can still be filled while that venue is silent, and the drop copy tells core that it is closed.)
bool leaves_an_order_open(Node& n) {
    if (!n.stall(kFix, 60'000)) {
        return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));  // both counts below are published every millisecond
    const auto sent = [&] { return n.nc->procs[sup::kSlotOrdGw1].stat[sup::stat::kGwOrdersSent].load(); };
    const uint64_t before = sent();
    // An order sent in these 50 ms counts from when its session is given up: nobody knows then what became of it.
    return wait_for(5'000, [&] {
        return n.nc->venue_live_client_orders[kFix].load() > 0 || sent() > before || n.nc->core_unknown_orders.load() > 0;
    });
}

}  // namespace

// The venue does not answer: the stop ends all the same, says which orders may be open, and does not claim success.
LLTS_TEST(orders_nobody_confirmed_are_listed) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U, quoting({"--cancel-drain-ms", "1500"})));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(leaves_an_order_open(n));
    const auto t0 = Clock::now();
    int code = -1;
    const std::string said = n.output("stop", &code);
    LLTS_EXPECT_EQ(code, sup::kStopOrdersLeft);
    LLTS_EXPECT_TRUE(has(said, "canceling all orders") && has(said, "NOT CONFIRMED"));
    LLTS_EXPECT_EQ(left(n), sup::kStopOrdersLeft);
    LLTS_EXPECT_LT(ms_since(t0), 12'000LL);
    const std::string log = test::slurp(n.log_path);
    LLTS_EXPECT_TRUE(has(log, "stop: NOT CONFIRMED") && has(log, "  FIX  order ") && !has(log, "stop: complete"));
}

// The second Ctrl-C ends the waiting, not the listing nor the journals.
LLTS_TEST(second_ctrl_c_does_not_wait) {
    Node n;
    n.own_group = true;
    LLTS_REQUIRE(n.boot(0x4U, quoting({"--cancel-drain-ms", "60000"})));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(leaves_an_order_open(n));
    LLTS_REQUIRE(::kill(-n.sup, SIGINT) == 0 && ::kill(-n.sup, SIGINT) == 0);  // one Ctrl-C can arrive twice
    std::this_thread::sleep_for(std::chrono::milliseconds(1'500));
    LLTS_REQUIRE(::waitpid(n.sup, nullptr, WNOHANG) == 0);
    LLTS_EXPECT_TRUE(has(n.status(), "STOPPING: canceling all orders"));
    const auto t0 = Clock::now();
    LLTS_REQUIRE(::kill(-n.sup, SIGINT) == 0);
    LLTS_EXPECT_EQ(left(n), sup::kStopOrdersLeft);
    LLTS_EXPECT_LT(ms_since(t0), 6'000LL);
    const std::string log = test::slurp(n.log_path);
    LLTS_EXPECT_TRUE(has(log, "SIGINT again") && has(log, "  FIX  order "));
    LLTS_EXPECT_EQ(n.nc->journal_done.load(), 1U);
}

// What dies during the stop comes back only if the stop needs it.
LLTS_TEST(stop_starts_only_what_it_needs) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U, quoting()));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.stall(kFix, 1'500));  // so that the stop is still waiting when they die
    n.nc->shutdown.store(1);
    LLTS_REQUIRE(wait_for(5'000, [&] { return n.nc->stop.phase.load() != 0; }));
    const std::size_t useless[] = {sup::kSlotStrategy0, sup::kSlotTelemetryd};
    const std::size_t needed[] = {sup::kSlotOrdGw1, sup::kSlotCtrl};  // nobody else cancels at FIX, or takes `ctl estop`
    const auto generation = [&](std::size_t s) { return n.nc->procs[s].generation.load(); };
    uint32_t before[sup::kNumSlots]{};
    for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
        before[s] = generation(s);
    }
    const uint64_t crashes = n.nc->crashes_handled.load();
    for (const auto& slots : {useless, needed}) {
        for (std::size_t i = 0; i < 2; ++i) {
            LLTS_REQUIRE(n.kill_slot(slots[i]));
        }
    }
    LLTS_EXPECT_EQ(left(n), 0);
    LLTS_EXPECT_EQ(n.nc->crashes_handled.load() - crashes, 4ULL);
    for (const std::size_t s : useless) {
        LLTS_EXPECT_EQ(generation(s), before[s]);
    }
    for (const std::size_t s : needed) {
        LLTS_EXPECT_EQ(generation(s), before[s] + 1U);
    }
    LLTS_EXPECT_EQ(n.nc->hangs_detected.load(), 0ULL);
    LLTS_EXPECT_EQ(at_venues(n), 0ULL);
    LLTS_EXPECT_TRUE(has(test::slurp(n.log_path), "stop: complete"));
}

// No core and no gateway is left while orders are open: the new ones know that the node is stopping. They cancel
// what is still open and let nobody trade again.
LLTS_TEST(stop_goes_on_with_new_processes) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U, quoting()));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.stall(kFix, 1'500));  // so that the stop is still waiting when they die
    n.nc->shutdown.store(1);
    LLTS_REQUIRE(wait_for(5'000, [&] {
        return n.nc->stop.phase.load() != 0 && n.nc->trading_state.load() != static_cast<uint32_t>(sup::TradingState::ARMED);
    }));
    const std::size_t slots[] = {sup::kSlotCore, sup::kSlotCoreStandby, sup::kSlotOrdGw0, sup::kSlotOrdGw1};
    uint32_t before[4]{};
    for (std::size_t i = 0; i < 4; ++i) {
        before[i] = n.nc->procs[slots[i]].generation.load();
    }
    for (const std::size_t s : slots) {
        LLTS_REQUIRE(n.kill_slot(s));
    }
    int st = 0;
    bool ended = false, armed_again = false;
    LLTS_EXPECT_TRUE(wait_for(40'000, [&] {
        armed_again = armed_again || n.armed();
        return ended = ::waitpid(n.sup, &st, WNOHANG) == n.sup;
    }));
    if (ended) {
        n.sup = -1;
    }
    LLTS_EXPECT_TRUE(ended && WIFEXITED(st) && WEXITSTATUS(st) == 0);
    LLTS_EXPECT_FALSE(armed_again);
    for (std::size_t i = 0; i < 4; ++i) {
        LLTS_EXPECT_GT(n.nc->procs[slots[i]].generation.load(), before[i]);
    }
    LLTS_EXPECT_EQ(at_venues(n), 0ULL);
    LLTS_EXPECT_EQ(n.nc->core_position.load(), n.traded());
    const std::string log = test::slurp(n.log_path);
    LLTS_EXPECT_TRUE(has(log, "it goes on with the stop") && has(log, "stop: no order open, the venues agree") &&
                     has(log, "stop: complete"));
}

// Something the stop needs dies as soon as it is there: the stop ends in time all the same, and says what is missing.
LLTS_TEST(stop_ends_although_a_process_keeps_dying) {
    struct Case {
        std::vector<std::size_t> slots;
        bool order_open;
        int code;
        const char* says;
    };
    for (const Case& c : {Case{{sup::kSlotOrdGw1}, true, sup::kStopOrdersLeft, "stop: NOT CONFIRMED"},
                          Case{{sup::kSlotCore, sup::kSlotCoreStandby}, true, sup::kStopOrdersLeft, "stop: NOT CONFIRMED"},
                          Case{{sup::kSlotMdGw}, false, 1, "the market data was NOT read to its end"},
                          Case{{sup::kSlotJournald}, false, 1, "journal is NOT complete"}}) {
        Node n;
        LLTS_REQUIRE(n.boot(0x4U, quoting({"--cancel-drain-ms", "1500"})));
        LLTS_REQUIRE(n.trades());
        // Without an open order: FIX answers late, so that the stop is still waiting when they die.
        LLTS_REQUIRE(c.order_open ? leaves_an_order_open(n) : n.stall(kFix, 500));
        const auto t0 = Clock::now();
        n.nc->shutdown.store(1);
        LLTS_REQUIRE(wait_for(5'000, [&] { return n.nc->stop.phase.load() != 0; }));
        int st = 0, kills = 0;
        const bool ended = wait_for(40'000, [&] {
            if (::waitpid(n.sup, &st, WNOHANG) == n.sup) {
                return true;
            }
            for (const std::size_t s : c.slots) {
                kills += n.kill_slot(s) ? 1 : 0;
            }
            return false;
        });
        std::printf("  %s: exit code %d after %lld ms, killed %d times\n", sup::role_name(sup::kSlotSpecs[c.slots[0]].role),
                    WEXITSTATUS(st), ms_since(t0), kills);
        std::fflush(stdout);
        LLTS_REQUIRE(ended);
        n.sup = -1;
        LLTS_EXPECT_TRUE(WIFEXITED(st));
        LLTS_EXPECT_EQ(WEXITSTATUS(st), c.code);
        LLTS_EXPECT_LT(ms_since(t0), 15'000LL);
        const std::string log = test::slurp(n.log_path);
        LLTS_EXPECT_TRUE(has(log, c.says) && !has(log, "stop: complete"));
    }
}

// The core dies while the orders are being canceled: the standby goes on with it.
LLTS_TEST(stop_goes_on_with_the_standby_core) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U, quoting()));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.stall(kFix, 1'000));  // so that the stop is still waiting when the core dies
    const uint64_t takeovers = n.nc->ha_takeovers.load();
    n.nc->shutdown.store(1);
    LLTS_REQUIRE(wait_for(5'000, [&] { return n.nc->stop.phase.load() != 0; }));
    LLTS_REQUIRE(::kill(n.nc->ha_primary_pid.load(), SIGKILL) == 0);
    LLTS_EXPECT_EQ(left(n), 0);
    LLTS_EXPECT_GT(n.nc->ha_takeovers.load(), takeovers);
    LLTS_EXPECT_EQ(at_venues(n), 0ULL);
    LLTS_EXPECT_TRUE(has(test::slurp(n.log_path), "stop: complete"));
}

// The emergency stop does not need the supervisor, nor a stop that is stuck.
LLTS_TEST(out_of_band_kill_needs_no_supervisor) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U, quoting()));
    LLTS_REQUIRE(n.trades());
    const uint64_t t = sup::xproc_now_ns();
    LLTS_REQUIRE(::kill(n.sup, SIGSTOP) == 0);  // for less than its leash
    LLTS_EXPECT_EQ(n.command("oob-kill"), 0);
    LLTS_EXPECT_TRUE(wait_for(1'000, [&] {
        return n.nc->gate_lock_seen_ns[0].load() >= t && n.nc->gate_lock_seen_ns[1].load() >= t;
    }));
    LLTS_REQUIRE(::kill(n.sup, SIGCONT) == 0);
    LLTS_EXPECT_EQ(n.nc->orphan_shutdown.load(), 0U);
    n.finish();
}

LLTS_TEST(emergency_stop_works_during_the_normal_one) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U, quoting({"--cancel-drain-ms", "20000"})));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.stall(kOuch, 4'000));
    n.nc->shutdown.store(1);
    LLTS_REQUIRE(wait_for(5'000, [&] { return n.nc->stop.phase.load() != 0; }));
    LLTS_EXPECT_EQ(n.command("estop"), 0);
    LLTS_EXPECT_EQ(n.nc->oob_kill.load(), 1U);
    LLTS_EXPECT_EQ(left(n), 0);
    LLTS_EXPECT_EQ(at_venues(n), 0ULL);
}

LLTS_TEST_MAIN()
