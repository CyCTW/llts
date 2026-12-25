// Message limits (--account-rate / --venue-rate) of the whole node, under faults.
// The exchange simulator counts what arrives (supervisor/arrival_meter.hpp), independent of the
// permits the gateways use: at no time may that count pass a limit, whatever is killed or dropped.

#include "tests/test_framework.hpp"

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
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
#include "llts/supervisor/gw_send_gate.hpp"
#include "llts/supervisor/node_control.hpp"
#include "tests/proc_util.hpp"

#ifndef LLTS_NODE_PATH
#error "LLTS_NODE_PATH must point at the llts_node binary"
#endif

using namespace llts;
using sup::NodeControl;

namespace {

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
    uint32_t account{0}, venue{0};

    bool boot(unsigned family, uint32_t account_rate, uint32_t venue_rate, const std::vector<std::string>& extra = {}) {
        account = account_rate;
        venue = venue_rate;
        char hex[16];
        std::snprintf(hex, sizeof(hex), "%06x", (family << 20U) | (static_cast<unsigned>(::getpid()) & 0xFFFFFU));
        tag = hex;
        run_dir = test::run_dir("node-" + tag);
        log_path = run_dir + ".out";
        (void)std::system(("rm -rf " + run_dir).c_str());
        // A long leash and a long order age: on a busy sanitizer runner the defaults kill strategies and
        // refuse orders for reasons that are not tested here. The last value of an option wins.
        std::vector<std::string> args{"-c", "exec \"$0\" \"$@\" > " + log_path + " 2>&1", LLTS_NODE_PATH, "supervisor",
                                      "--tag", tag, "--run-dir", run_dir, "--strategy-leash-ms", "5000",
                                      "--max-order-age-us", "1000000", "--strategy", "0=queued_touch_mm",
                                      "--strategy", "1=queued_touch_mm", "--account-rate", std::to_string(account),
                                      "--venue-rate", std::to_string(venue)};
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
    [[nodiscard]] uint64_t sent() const {
        return nc->procs[sup::kSlotOrdGw0].stat[sup::stat::kGwOrdersSent].load() +
               nc->procs[sup::kSlotOrdGw1].stat[sup::stat::kGwOrdersSent].load();
    }
    [[nodiscard]] uint64_t arrived() const { return nc->venue_msgs[0].load() + nc->venue_msgs[1].load(); }
    [[nodiscard]] uint64_t waiting() const { return nc->gw_cancels_waiting[0].load() + nc->gw_cancels_waiting[1].load(); }
    [[nodiscard]] uint64_t venue_live() const {
        return nc->venue_live_client_orders[0].load() + nc->venue_live_client_orders[1].load();
    }
    [[nodiscard]] uint32_t restarts(std::size_t slot) const { return nc->procs[slot].restarts.load(); }
    bool kill9(std::size_t slot) {
        const uint32_t before = restarts(slot);
        const int32_t pid = nc->procs[slot].pid.load();
        return pid > 0 && ::kill(pid, SIGKILL) == 0 && wait_for(30'000, [&] { return restarts(slot) > before; });
    }
    bool kill_core() {
        const uint64_t before = nc->ha_takeovers.load();
        const int32_t pid = nc->ha_primary_pid.load();
        return pid > 0 && ::kill(pid, SIGKILL) == 0 && wait_for(30'000, [&] { return nc->ha_takeovers.load() > before; });
    }
    // Trading: armed, both sessions up, nothing unknown, and messages still arrive at the exchange.
    bool trades() {
        if (!wait_for(60'000, [&] {
                return armed() && nc->session_active[0].load() != 0 && nc->session_active[1].load() != 0 &&
                       nc->core_unknown_orders.load() == 0;
            })) {
            return false;
        }
        const uint64_t before = arrived();
        return wait_for(30'000, [&] { return arrived() > before + 20; });
    }
    // `n` resting orders at venue 0 that no session sent. The next reconciliation makes the core cancel
    // them all at once.
    bool leave_orders_at_the_venue(uint32_t n) {
        const uint64_t before = venue_live();
        nc->fault_sim_foreign_orders[0].store(n);
        return wait_for(20'000, [&] { return nc->fault_sim_foreign_orders[0].load() == 0 && venue_live() > before + n / 2; });
    }
    void within_limits() const {
        const uint64_t peak = nc->venue_peak_msgs_per_s_account.load();
        std::printf("  most messages within 1 s: account %llu of %u, connections %llu and %llu of %u | arrived %llu | "
                    "cancels delayed %llu, pruned %llu | orders held back %llu, withdrawn %llu, too old %llu\n",
                    static_cast<unsigned long long>(peak), account,
                    static_cast<unsigned long long>(nc->venue_peak_msgs_per_s[0].load()),
                    static_cast<unsigned long long>(nc->venue_peak_msgs_per_s[1].load()), venue,
                    static_cast<unsigned long long>(arrived()),
                    static_cast<unsigned long long>(nc->gw_cancels_delayed[0].load() + nc->gw_cancels_delayed[1].load()),
                    static_cast<unsigned long long>(nc->gw_cancels_pruned[0].load() + nc->gw_cancels_pruned[1].load()),
                    static_cast<unsigned long long>(nc->gw_openings_delayed[0].load() + nc->gw_openings_delayed[1].load()),
                    static_cast<unsigned long long>(nc->gw_openings_withdrawn[0].load() + nc->gw_openings_withdrawn[1].load()),
                    static_cast<unsigned long long>(nc->gw_too_old_rejects[0].load() + nc->gw_too_old_rejects[1].load()));
        LLTS_EXPECT_GT(peak, 0ULL);
        if (account != 0) {
            LLTS_EXPECT_LE(peak, uint64_t{account});
        }
        if (venue != 0) {
            LLTS_EXPECT_LE(nc->venue_peak_msgs_per_s[0].load(), uint64_t{venue});
            LLTS_EXPECT_LE(nc->venue_peak_msgs_per_s[1].load(), uint64_t{venue});
        }
        LLTS_EXPECT_EQ(nc->venue_duplicate_orders[0].load() + nc->venue_duplicate_orders[1].load(), 0ULL);
        for (const std::size_t s : {sup::kSlotCore, sup::kSlotCoreStandby, sup::kSlotOrdGw0, sup::kSlotOrdGw1}) {
            LLTS_EXPECT_EQ(nc->procs[s].hot_allocs.load(), 0ULL);
        }
    }
    // Everything canceled: the core, the exchange and the positions agree.
    bool flatten(uint64_t timeout_ms = 60'000) {
        nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED));
        nc->quiesce.store(1);
        return wait_for(timeout_ms, [&] {
            return nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load() == 0 && venue_live() == 0 && waiting() == 0 &&
                   nc->core_position.load() == nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load();
        });
    }
    int stop() {
        nc->shutdown.store(1);
        const int rc = test::wait_exit(sup);
        sup = -1;
        return rc;
    }
    int replay() const {
        const pid_t p = test::spawn_exe(LLTS_NODE_PATH, {"replay", run_dir + "/capture-1"});
        return p > 0 ? test::wait_exit(p) : -1;
    }
    ~Node() {
        if (sup > 0 && nc != nullptr && test::failure_count() != 0) {
            std::printf("---- state at the failure: sessions %u %u, down %u %u, reconciled %u, fenced epochs %llu %llu\n",
                        nc->session_active[0].load(), nc->session_active[1].load(), nc->session_down[0].load(),
                        nc->session_down[1].load(), nc->core_reconciled.load(),
                        static_cast<unsigned long long>(nc->gw_fenced_epoch[0].load()),
                        static_cast<unsigned long long>(nc->gw_fenced_epoch[1].load()));
            std::fflush(stdout);
            (void)std::system((std::string(LLTS_NODE_PATH) + " ctl " + tag + " status 2>&1").c_str());
        }
        if (sup > 0) {
            if (nc != nullptr) {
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

void faults_while_trading(unsigned family, const std::vector<std::string>& extra, bool drop_session) {
    // Strategy 0 queues; strategy 1 does not: it asks for far more than its share all the time.
    std::vector<std::string> args{"--strategy", "1=demo"};
    args.insert(args.end(), extra.begin(), extra.end());
    Node n;
    LLTS_REQUIRE(n.boot(family, 100, 80, args));
    LLTS_REQUIRE(n.trades());
    // Every reconciliation finds 150 more orders to cancel, so the limit is used up when things break.
    LLTS_REQUIRE(n.leave_orders_at_the_venue(150));
    LLTS_REQUIRE(n.kill_core());  // the standby takes over: no fresh limit
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.leave_orders_at_the_venue(150));
    LLTS_REQUIRE(n.kill9(sup::kSlotOrdGw0));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.kill9(sup::kSlotOrdGw1));
    LLTS_REQUIRE(n.trades());
    if (drop_session) {  // (with a receive thread the session only ends with its process)
        n.nc->fault_session_drop_ms[0].store(30);
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.nc->session_drops[0].load() != 0 && n.nc->session_down[0].load() == 0; }));
        LLTS_REQUIRE(n.trades());
    }
    LLTS_REQUIRE(n.kill9(sup::kSlotStrategy0));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.kill_core());
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_GT(n.nc->procs[sup::kSlotStrategy0].stat[sup::stat::kStratQueued].load(), 0ULL);
    LLTS_EXPECT_TRUE(n.flatten());
    n.within_limits();
    LLTS_EXPECT_GT(n.nc->venue_peak_msgs_per_s[0].load(), 70ULL);  // it was a test of the limit
    LLTS_EXPECT_EQ(n.stop(), 0);
    LLTS_EXPECT_EQ(n.replay(), 0);
}

}  // namespace

LLTS_TEST(limits_hold_through_core_gateway_session_and_strategy_faults) { faults_while_trading(0x1U, {}, true); }

LLTS_TEST(limits_hold_with_a_receive_thread_in_the_gateways) { faults_while_trading(0x2U, {"--split-gateway-rx"}, false); }

// 500 orders have to be canceled at 100 messages per second. Meanwhile the gateway, then the core die.
// Every order is canceled, none is taken for lost, and nobody else sends an order in between.
LLTS_TEST(five_seconds_of_cancels_survive_a_gateway_and_a_core_crash) {
    Node n;
    LLTS_REQUIRE(n.boot(0x3U, 100, 100));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.leave_orders_at_the_venue(500));
    LLTS_REQUIRE(n.kill9(sup::kSlotOrdGw0));  // the reconciliation finds them
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.waiting() > 300; }));
    const double eta_s = static_cast<double>(sup::cancels_done_in_ns(*n.nc, sup::xproc_now_ns())) / 1e9;
    std::printf("  %llu cancels wait, the last one goes in %.1f s\n", static_cast<unsigned long long>(n.waiting()), eta_s);
    LLTS_EXPECT_TRUE(eta_s > 2.0 && eta_s < 8.0);
    const std::string status = n.run_dir + ".status";
    (void)std::system((std::string(LLTS_NODE_PATH) + " ctl " + n.tag + " status > " + status + " 2>&1").c_str());
    LLTS_EXPECT_TRUE(slurp(status).find("cancels unsent=") != std::string::npos);
    std::printf("%s", slurp(status).substr(0, 600).c_str());
    (void)std::system(("rm -f " + status).c_str());

    const uint64_t before = n.waiting();
    LLTS_REQUIRE(n.kill9(sup::kSlotOrdGw0));
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.nc->session_active[0].load() != 0; }));
    LLTS_EXPECT_GT(n.waiting(), before / 2);  // still in line, not sent all at once and not forgotten
    LLTS_REQUIRE(n.kill_core());
    LLTS_EXPECT_GT(n.waiting(), 50ULL);
    LLTS_REQUIRE(wait_for(60'000, [&] { return n.waiting() == 0; }));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(n.flatten());
    n.within_limits();
    LLTS_EXPECT_EQ(n.stop(), 0);
    LLTS_EXPECT_TRUE(slurp(n.log_path).find("cancels waiting for the message limit") != std::string::npos);
    LLTS_EXPECT_EQ(n.replay(), 0);
}

// The last cancels go long after the 5 s in which the exchange has to answer. None of them may count as
// unanswered before it was sent. The core took the orders over for strategy 0; when that strategy dies it
// cancels all of them as its own and waits for the answers. The other strategy keeps asking all the while,
// so the core keeps checking.
LLTS_TEST(cancels_that_wait_longer_than_the_ack_timeout_are_not_late) {
    // On a busy machine the standby may take over meanwhile; it starts with every order unknown, which
    // says nothing about timeouts. Then once more with a new node.
    bool undisturbed = false;
    for (int attempt = 0; attempt < 4 && !undisturbed; ++attempt) {
        Node n;
        LLTS_REQUIRE(n.boot(0xCU, 100, 100, {"--strategy", "1=demo"}));
        LLTS_REQUIRE(n.trades());
        LLTS_REQUIRE(n.leave_orders_at_the_venue(900));
        LLTS_REQUIRE(n.kill9(sup::kSlotOrdGw0));
        LLTS_REQUIRE(wait_for(30'000, [&] {
            return n.waiting() > 600 && n.nc->core_unknown_orders.load() == 0 && n.nc->core_strategy_live[0].load() > 600;
        }));
        const uint64_t own = n.nc->core_strategy_live[0].load();
        const uint64_t takeovers = n.nc->ha_takeovers.load();
        LLTS_REQUIRE(n.kill9(sup::kSlotStrategy0));
        const uint64_t t0 = sup::xproc_now_ns();
        const uint64_t intents = n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreRejected].load();
        uint64_t unknown = 0;
        LLTS_REQUIRE(wait_for(60'000, [&] {
            unknown = std::max(unknown, n.nc->core_unknown_orders.load());
            return n.waiting() == 0;
        }));
        const double waited_s = static_cast<double>(sup::xproc_now_ns() - t0) / 1e9;
        undisturbed = n.nc->ha_takeovers.load() == takeovers && n.nc->ha_primary_pid.load() == n.nc->procs[sup::kSlotCore].pid.load();
        std::printf("  %llu orders canceled, the last one after %.1f s; unknown orders meanwhile: %llu%s\n",
                    static_cast<unsigned long long>(own), waited_s, static_cast<unsigned long long>(unknown),
                    undisturbed ? "" : " (the standby took over)");
        if (undisturbed) {
            LLTS_EXPECT_GT(waited_s, 5.2);
            LLTS_EXPECT_EQ(unknown, 0ULL);
            LLTS_EXPECT_GT(n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreRejected].load(), intents + 100);
        }
        LLTS_REQUIRE(n.trades());
        LLTS_EXPECT_TRUE(n.flatten());
        n.within_limits();
        LLTS_EXPECT_EQ(n.stop(), 0);
        LLTS_EXPECT_EQ(n.replay(), 0);
    }
    LLTS_EXPECT_TRUE(undisturbed);
}

// The venue cancels everything when the session drops. The cancels that were waiting for those orders
// must not use up the limit after the session is back.
LLTS_TEST(cancels_of_orders_that_ended_during_a_disconnect_are_not_sent) {
    Node n;
    LLTS_REQUIRE(n.boot(0x4U, 100, 100));
    LLTS_REQUIRE(n.trades());
    LLTS_REQUIRE(n.leave_orders_at_the_venue(800));
    LLTS_REQUIRE(n.kill9(sup::kSlotOrdGw0));
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.waiting() > 500; }));
    const uint64_t waited = n.waiting();
    const uint64_t arrived = n.arrived();
    n.nc->fault_session_drop_ms[0].store(200);
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->venue_cod_canceled[0].load() > 300 && n.nc->session_down[0].load() == 0; }));
    LLTS_EXPECT_TRUE(wait_for(3'000, [&] { return n.waiting() == 0; }));  // sending them takes 8 s
    std::printf("  %llu waited, %llu pruned, %llu messages arrived since\n", static_cast<unsigned long long>(waited),
                static_cast<unsigned long long>(n.nc->gw_cancels_pruned[0].load()),
                static_cast<unsigned long long>(n.arrived() - arrived));
    LLTS_EXPECT_GT(n.nc->gw_cancels_pruned[0].load(), waited / 2);
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(n.flatten());
    n.within_limits();
    LLTS_EXPECT_EQ(n.stop(), 0);
    LLTS_EXPECT_EQ(n.replay(), 0);
}

// A shutdown sends the waiting cancels first, but only for so long.
LLTS_TEST(shutdown_waits_for_the_cancels_but_not_forever) {
    for (const bool enough : {true, false}) {
        Node n;
        LLTS_REQUIRE(n.boot(enough ? 0x5U : 0x6U, 100, 100, {"--duration-ms", "6000", "--cancel-drain-ms", enough ? "60000" : "500"}));
        LLTS_REQUIRE(n.leave_orders_at_the_venue(1000));  // 10 s of cancels
        LLTS_REQUIRE(n.kill9(sup::kSlotOrdGw0));
        LLTS_REQUIRE(wait_for(30'000, [&] { return n.waiting() > 600; }));
        LLTS_EXPECT_EQ(test::wait_exit(n.sup), 0);
        n.sup = -1;
        const std::string out = slurp(n.log_path);
        LLTS_EXPECT_TRUE(out.find("wait for the message limit, sending them first") != std::string::npos);
        LLTS_EXPECT_EQ(out.find("every waiting cancel has been sent") != std::string::npos, enough);
        LLTS_EXPECT_EQ(out.find("were NOT sent") != std::string::npos, !enough);
        if (enough) {
            LLTS_EXPECT_EQ(n.waiting(), 0ULL);
        } else {
            LLTS_EXPECT_GT(n.waiting(), 100ULL);
        }
        n.within_limits();
    }
}

// The supervisor dies while cancels wait: the other processes send them before they leave.
LLTS_TEST(waiting_cancels_are_sent_when_the_supervisor_dies) {
    Node n;
    LLTS_REQUIRE(n.boot(0x7U, 100, 100, {"--cancel-drain-ms", "60000"}));
    LLTS_REQUIRE(n.leave_orders_at_the_venue(400));
    LLTS_REQUIRE(n.kill9(sup::kSlotOrdGw0));
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.waiting() > 250; }));
    ::kill(n.sup, SIGKILL);
    (void)test::wait_exit(n.sup);
    n.sup = -1;
    LLTS_EXPECT_TRUE(wait_for(60'000, [&] {
        return n.nc->orphan_role_exited[sup::kSlotOrdGw0].load() != 0 && n.nc->orphan_role_exited[sup::kSlotExchangeSim].load() != 0;
    }));
    LLTS_EXPECT_EQ(n.waiting(), 0ULL);
    LLTS_EXPECT_EQ(n.venue_live(), 0ULL);
    LLTS_EXPECT_EQ(n.nc->orphan_core_flat.load(), 1U);
    n.within_limits();
    sup::ShmNames sn{};
    std::snprintf(sn.tag, sizeof(sn.tag), "%s", n.tag.c_str());
    char buf[48]{};
    for (const char* s : {sup::kShmControl, sup::kShmMdLineA, sup::kShmMdLineB, sup::kShmSnapReq, sup::kShmSnapResp, sup::kShmMarket,
                          sup::kShmJournalTap, sup::kShmSupCmd, sup::kShmCtrlCmd, sup::kShmHwCmd, sup::kShmHwMd, sup::kShmHwTx,
                          sup::kShmHwAudit}) {
        sn.make(buf, sizeof(buf), s);
        ipc::ShmRegion::unlink(buf);
    }
    for (unsigned i = 0; i < 2; ++i) {
        for (const char* s : {sup::kShmVenueIn, sup::kShmVenueOut, sup::kShmOrder, sup::kShmExec, sup::kShmIntent, sup::kShmFill,
                              sup::kShmVenueQuery, sup::kShmVenueQueryResp, sup::kShmDropCopy, sup::kShmReplica}) {
            sn.make_idx(buf, sizeof(buf), s, i);
            ipc::ShmRegion::unlink(buf);
        }
    }
}

// Orders the hardware sends on its own count as well.
LLTS_TEST(hardware_orders_share_the_limits) {
    Node n;
    LLTS_REQUIRE(n.boot(0x8U, 20, 20, {"--hw-rule", "buy:le:150000:10:2"}));
    LLTS_REQUIRE(wait_for(90'000, [&] { return n.nc->hw_orders_adopted.load() >= 3; }));
    LLTS_REQUIRE(n.kill_core());
    uint64_t fired = n.nc->hw_fired.load();
    LLTS_REQUIRE(wait_for(60'000, [&] { return n.nc->hw_fired.load() > fired + 1; }));
    LLTS_REQUIRE(n.kill9(sup::kSlotHwSim));
    fired = n.nc->hw_fired.load();
    LLTS_REQUIRE(wait_for(60'000, [&] { return n.nc->hw_fired.load() > fired + 1; }));
    std::printf("  hardware fired %llu\n", static_cast<unsigned long long>(n.nc->hw_fired.load()));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_TRUE(n.flatten());
    n.within_limits();
    LLTS_EXPECT_EQ(n.stop(), 0);
    LLTS_EXPECT_EQ(n.replay(), 0);
}

// Something else used the account's limit up (here: this test takes the permits). The gateways hold the
// orders back until they are too old; the refusals neither kill a strategy nor lose an order. Strategy 1
// opens a position with IOC orders that it never cancels, so every one that is held gets too old. With a
// position it is different: it cancels an order that should close it at the next tick and sends a new one,
// and none gets too old. So the permits are taken only while it has no position. (No post-only quotes:
// a late one crosses the market now and then, and that is a venue reject.)
LLTS_TEST(orders_held_back_too_long_are_refused_without_tripping_the_breaker) {
    Node n;
    LLTS_REQUIRE(n.boot(0x9U, 100, 0, {"--max-order-age-us", "50000", "--reject-breaker", "3",
                                      "--strategy", "0=demo", "--strategy", "1=depth_imbalance"}));
    LLTS_REQUIRE(n.trades());
    const auto old = [&] { return n.nc->gw_too_old_rejects[0].load() + n.nc->gw_too_old_rejects[1].load(); };
    const uint64_t before = old();
    LLTS_EXPECT_TRUE(wait_for(30'000, [&] {
        risk::RatePermits::Permit p;
        while (n.nc->core_strategy_position[1].load() == 0 &&
               n.nc->account_permits.claim_open(14, sup::xproc_now_ns(), p)) {
            n.nc->account_permits.sent(p, sup::xproc_now_ns());
        }
        return old() > before + 6 && n.nc->gw_openings_delayed[0].load() + n.nc->gw_openings_delayed[1].load() > 20;
    }));
    LLTS_REQUIRE(n.trades());
    LLTS_EXPECT_EQ(n.nc->core_reject_breaker_trips.load(), 0ULL);
    LLTS_EXPECT_EQ(n.nc->core_strategy_killed_mask.load(), 0U);
    LLTS_EXPECT_TRUE(n.flatten());
    n.within_limits();
    LLTS_EXPECT_EQ(n.stop(), 0);
    LLTS_EXPECT_EQ(n.replay(), 0);
}

LLTS_TEST(start_is_refused_when_the_shares_do_not_fit) {
    const auto start = [](const std::vector<std::string>& extra) {
        std::vector<std::string> args{"supervisor", "--duration-ms", "1", "--run-dir", test::run_dir("start")};
        args.insert(args.end(), extra.begin(), extra.end());
        const pid_t p = test::spawn_exe(LLTS_NODE_PATH, args);
        return p > 0 ? test::wait_exit(p) : -1;
    };
    LLTS_EXPECT_EQ(start({"--account-rate", "200", "--strategy-rate", "81"}), 1);
    LLTS_EXPECT_EQ(start({"--account-rate", "200", "--venue-rate", "100", "--strategy-rate", "60"}), 1);
    LLTS_EXPECT_EQ(start({"--account-rate", "200", "--strategy-rate", "0=160"}), 1);     // nothing left for strategy 1
    LLTS_EXPECT_EQ(start({"--account-rate", "200", "--strategy-rate", "0=0"}), 1);       // 0 = unlimited
    LLTS_EXPECT_EQ(start({"--account-rate", "200", "--strategy-rate", "40:80"}), 1);     // the burst counts
    LLTS_EXPECT_EQ(start({"--account-rate", "7", "--hw-rule", "buy:le:150000:10:2"}), 1);
    LLTS_EXPECT_EQ(start({"--strategy-rate", "2=5"}), 1);                                // no such strategy
    LLTS_EXPECT_EQ(start({"--account-rate", "5000"}), 1);
    LLTS_EXPECT_EQ(start({"--account-rate", "200", "--rate-window-us", "999999"}), 1);
    LLTS_EXPECT_EQ(start({"--account-rate", "200", "--venue-rate", "200", "--strategy-rate", "80"}), 0);
    LLTS_EXPECT_EQ(start({"--account-rate", "200", "--strategy", "0=momentum_pair", "--strategy-rate", "2=100"}), 0);
}

LLTS_TEST_MAIN()
