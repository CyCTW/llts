// Order sessions of the whole node when the venue stalls or ends them: ord-gw logs on again, core reconciles,
// trading goes on, and a core that dies meanwhile is replaced without an operator.
// The stall is a fault of exchange-sim (it neither reads nor answers one session for N ms), because a
// stopped process would be killed by the supervisor's 2 s watchdog.

#include "tests/test_framework.hpp"

#include <signal.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "llts/ipc/shm_region.hpp"
#include "llts/supervisor/node_control.hpp"
#include "tests/proc_util.hpp"

#ifndef LLTS_NODE_PATH
#error "LLTS_NODE_PATH must point at the llts_node binary"
#endif

using namespace llts;
using sup::NodeControl;

namespace {

constexpr unsigned kOuch = 0, kFix = 1;
// Heartbeats every second: TestRequest 1.2 s after the last message, given up after another second.
constexpr uint32_t kStallMs = 3'000;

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

std::string slurp(const std::string& path) {
    std::ifstream f(path);
    std::stringstream s;
    s << f.rdbuf();
    return s.str();
}

struct Node {
    pid_t sup{-1};
    ipc::ShmRegion ctl;
    NodeControl* nc{nullptr};
    std::string tag, run_dir, log_path;

    bool boot(unsigned family, const std::vector<std::string>& extra = {}) {
        char hex[16];
        std::snprintf(hex, sizeof(hex), "%06x", (family << 20U) | (static_cast<unsigned>(::getpid()) & 0xFFFFFU));
        tag = hex;
        run_dir = "/tmp/llts-sessions-" + tag;
        log_path = run_dir + ".out";
        (void)std::system(("rm -rf " + run_dir).c_str());
        // A long leash: on a busy sanitizer runner the default kills strategies, which is not tested here.
        std::vector<std::string> args{"-c", "exec \"$0\" \"$@\" > " + log_path + " 2>&1", LLTS_NODE_PATH, "supervisor",
                                      "--tag", tag, "--run-dir", run_dir, "--strategy-leash-ms", "5000",
                                      "--quote-interval-us", "2000"};
        args.insert(args.end(), extra.begin(), extra.end());
        sup = test::spawn_exe("/bin/sh", args);
        const std::string ctl_name = "/l" + tag + "_ctl";
        if (sup <= 0 || !wait_for(30'000, [&] {
                if (!ctl.valid() && !ctl.attach(ctl_name.c_str(), sizeof(NodeControl), false)) {
                    return false;
                }
                return reinterpret_cast<NodeControl*>(ctl.header())->magic.load() == sup::kNodeMagic;
            })) {
            return false;
        }
        nc = reinterpret_cast<NodeControl*>(ctl.header());
        return wait_for(90'000, [&] { return nc->stage.load() == 5 && armed(); });
    }
    [[nodiscard]] bool armed() const {
        return nc->trading_state.load() == static_cast<uint32_t>(sup::TradingState::ARMED);
    }
    [[nodiscard]] bool up(unsigned v) const { return nc->session_active[v].load() != 0; }
    [[nodiscard]] uint64_t lost(unsigned v) const {  // with a receive thread the process ends with its session
        return nc->session_drops[v].load();
    }
    // Armed, both sessions up and reconciled, and both venues accept new orders.
    bool trades() {
        if (!wait_for(30'000, [&] {
                return armed() && up(kOuch) && up(kFix) && nc->core_unknown_orders.load() == 0 &&
                       nc->gw_session[kOuch].unreconciled.load() == 0 && nc->gw_session[kFix].unreconciled.load() == 0;
            })) {
            return false;
        }
        const uint64_t a0 = nc->venue_acks[kOuch].load(), a1 = nc->venue_acks[kFix].load();
        return wait_for(30'000, [&] { return nc->venue_acks[kOuch].load() > a0 + 5 && nc->venue_acks[kFix].load() > a1 + 5; });
    }
    // The venue goes silent while orders are live there and more are being sent.
    bool stall(unsigned v, uint32_t ms) {
        if (!wait_for(30'000, [&] { return nc->venue_live_client_orders[v].load() > 0; })) {
            return false;
        }
        nc->fault_sim_silent_ms[v].store(ms);
        return wait_for(5'000, [&] { return nc->fault_sim_silent_ms[v].load() == 0; });
    }
    bool stall_and_lose(unsigned v, uint32_t ms) {
        const uint64_t before = lost(v);
        return stall(v, ms) && wait_for(20'000, [&] { return lost(v) > before; });
    }
    bool kill_core() {
        const uint64_t before = nc->ha_takeovers.load();
        const int32_t pid = nc->ha_primary_pid.load();
        return pid > 0 && ::kill(pid, SIGKILL) == 0 && wait_for(30'000, [&] { return nc->ha_takeovers.load() > before; });
    }
    std::string status() const {
        const std::string out = run_dir + ".status";
        (void)std::system((std::string(LLTS_NODE_PATH) + " ctl " + tag + " status > " + out + " 2>&1").c_str());
        std::string s = slurp(out);
        (void)std::system(("rm -f " + out).c_str());
        return s;
    }
    // Everything canceled; core, venue and positions agree; nothing was sent twice or before its time.
    void finish() {
        nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED));
        nc->quiesce.store(1);
        LLTS_EXPECT_TRUE(wait_for(60'000, [&] {
            return nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load() == 0 &&
                   nc->venue_live_client_orders[0].load() + nc->venue_live_client_orders[1].load() == 0 &&
                   nc->core_position.load() == nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load();
        }));
        LLTS_EXPECT_EQ(nc->venue_duplicate_orders[0].load() + nc->venue_duplicate_orders[1].load(), 0ULL);
        LLTS_EXPECT_EQ(nc->venue_new_before_recon.load(), 0ULL);
        LLTS_EXPECT_EQ(nc->core_reject_breaker_trips.load(), 0ULL);
        for (const std::size_t s : {sup::kSlotCore, sup::kSlotCoreStandby, sup::kSlotOrdGw0, sup::kSlotOrdGw1}) {
            LLTS_EXPECT_EQ(nc->procs[s].hot_allocs.load(), 0ULL);
        }
        nc->shutdown.store(1);
        LLTS_EXPECT_EQ(test::wait_exit(sup), 0);
        sup = -1;
        const pid_t p = test::spawn_exe(LLTS_NODE_PATH, {"replay", run_dir + "/capture-1"});
        LLTS_EXPECT_EQ(p > 0 ? test::wait_exit(p) : -1, 0);
    }
    ~Node() {
        if (sup > 0) {
            if (nc != nullptr) {
                std::printf("---- state at the failure ----\n%s", status().c_str());
                nc->shutdown.store(1);
            } else {
                ::kill(sup, SIGKILL);
            }
            (void)test::wait_exit(sup);
        }
        if (test::failure_count() != 0) {
            std::printf("---- node output ----\n%s\n", slurp(log_path).c_str());
        }
        (void)std::system(("rm -rf " + run_dir + " " + log_path).c_str());
    }
};

bool has(const std::string& s, const char* what) { return s.find(what) != std::string::npos; }

}  // namespace

// Orders are live and on their way when the venue stops answering.
LLTS_TEST(fix_session_recovers_after_a_stall_with_orders_in_flight) {
    Node n;
    LLTS_REQUIRE(n.boot(0x1U));
    LLTS_REQUIRE(n.trades());
    const uint64_t recons = n.nc->core_session_recons.load();
    LLTS_REQUIRE(n.stall_and_lose(kFix, kStallMs));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_GT(n.nc->core_session_recons.load(), recons);
    LLTS_EXPECT_EQ(n.lost(kOuch), 0ULL);
    LLTS_EXPECT_EQ(n.nc->crashes_handled.load(), 0ULL);  // nothing was restarted
    n.finish();
}

// The bug: the standby took over and waited for the lost session for ever.
LLTS_TEST(standby_takes_over_after_a_stall) {
    for (const bool while_down : {false, true}) {
        Node n;
        LLTS_REQUIRE(n.boot(while_down ? 0x3U : 0x2U));
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.stall_and_lose(kFix, kStallMs));
        if (!while_down) {
            // As reported: the venue has been answering again for 2 s.
            std::this_thread::sleep_for(std::chrono::milliseconds(kStallMs - 1'000 + 2'000));
        }
        LLTS_REQUIRE(n.kill_core());
        LLTS_REQUIRE(n.trades());
        n.finish();
    }
}

LLTS_TEST(fix_session_recovers_from_repeated_stalls) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U));
    for (int i = 0; i < 4; ++i) {
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.stall_and_lose(kFix, kStallMs));
    }
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_GE(n.lost(kFix), 4ULL);
    LLTS_EXPECT_LE(n.nc->gw_session[kFix].logons.load(), 1 + 4 * n.lost(kFix));  // attempts are spaced out
    n.finish();
}

// As long as a session is down, the status names it, the reason and the attempts; so does the log.
LLTS_TEST(status_shows_which_session_is_down_and_why) {
    Node n;
    LLTS_REQUIRE(n.boot(0x5U));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(has(n.status(), "session OUCH UP") && has(n.status(), "session FIX  UP"));
    LLTS_REQUIRE(n.stall_and_lose(kFix, 11'000));
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->gw_session[kFix].logons.load() >= n.nc->gw_session[kFix].logons_at_loss.load() + 2;
    }));
    const std::string s = n.status();
    const std::size_t at = s.find("session OUCH");
    std::printf("%s", at == std::string::npos ? s.c_str() : s.substr(at, s.find("  slot") - at).c_str());
    LLTS_EXPECT_TRUE(has(s, "session OUCH UP"));
    LLTS_EXPECT_TRUE(has(s, "session FIX  DOWN"));
    LLTS_EXPECT_TRUE(has(s, "login attempts=2  reason: venue stopped answering"));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(has(n.status(), "session FIX  UP"));
    const std::string log = slurp(n.log_path);
    LLTS_EXPECT_TRUE(has(log, "session FIX DOWN for") && has(log, "session FIX still DOWN for") && has(log, "session FIX up again after"));
    n.finish();
}

// The venue ends the session: the same for OUCH and FIX.
LLTS_TEST(both_sessions_log_on_again_after_the_venue_ended_them) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U));
    for (const unsigned v : {kOuch, kFix}) {
        LLTS_REQUIRE(n.trades());
        const uint64_t before = n.lost(v);
        n.nc->fault_sim_end_session[v].store(1);
        LLTS_REQUIRE(wait_for(20'000, [&] { return n.lost(v) > before; }));
    }
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.kill_core());
    LLTS_REQUIRE(n.trades());
    n.finish();
}

// OUCH has no TestRequest: a stall does not end the session, and it goes on afterwards.
LLTS_TEST(ouch_session_survives_a_stall_and_a_takeover) {
    Node n;
    LLTS_REQUIRE(n.boot(0x7U));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.stall(kOuch, kStallMs));
    std::this_thread::sleep_for(std::chrono::milliseconds(kStallMs + 500));
    LLTS_EXPECT_EQ(n.lost(kOuch), 0ULL);
    LLTS_REQUIRE(n.kill_core());
    LLTS_REQUIRE(n.trades());
    n.finish();
}

// With message limits lost cancels are the gateway's to repeat; with a receive thread the process ends with
// its session and the supervisor starts it again.
LLTS_TEST(fix_session_recovers_with_message_limits_and_with_a_receive_thread) {
    for (const bool limits : {true, false}) {
        Node n;
        LLTS_REQUIRE(n.boot(limits ? 0x8U : 0x9U, limits ? std::vector<std::string>{"--account-rate", "400", "--venue-rate", "300"}
                                                         : std::vector<std::string>{"--split-gateway-rx"}));
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.stall_and_lose(kFix, kStallMs));
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.kill_core());
        LLTS_REQUIRE(n.trades());
        n.finish();
    }
}

// Orders time out during a reconciliation the stalled venue does not answer, then the session is lost: what
// is left over from both is one reconciliation, not one for each.
LLTS_TEST(lost_session_with_orders_timed_out_is_reconciled_once) {
    Node n;
    LLTS_REQUIRE(n.boot(0xAU));
    LLTS_REQUIRE(n.trades());
    const uint64_t runs = n.nc->core_recon_runs.load(), session = n.nc->core_session_recons.load();
    LLTS_REQUIRE(n.stall(kOuch, 8'000));
    std::this_thread::sleep_for(std::chrono::milliseconds(6'500));  // orders time out after 5 s
    n.nc->fault_sim_end_session[kOuch].store(1);
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.lost(kOuch) > 0; }));
    LLTS_REQUIRE(n.trades());
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    std::printf("  reconciliations: %llu, for the session %llu\n",
                static_cast<unsigned long long>(n.nc->core_recon_runs.load() - runs),
                static_cast<unsigned long long>(n.nc->core_session_recons.load() - session));
    LLTS_EXPECT_EQ(n.lost(kOuch), 1ULL);
    LLTS_EXPECT_EQ(n.nc->core_session_recons.load() - session, 1ULL);
    LLTS_EXPECT_EQ(n.nc->core_recon_runs.load() - runs, 2ULL);  // the unanswered one and the one after the login
    n.finish();
}

LLTS_TEST_MAIN()
