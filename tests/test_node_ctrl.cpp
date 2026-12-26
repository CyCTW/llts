// Group C decision 7: minimal control plane and telemetry inside llts_node.
//   * `llts_node ctl <tag> <verb>` is the local operator CLI: trading commands go through the
//     NodeControl mailbox to llts-ctrl (sole holder of the per-boot ARM token), into the cc ring
//     and to core, which answers every ctrl-sourced command (APPLIED / IGNORED / REJECTED);
//   * an operator DISARM / halt holds the node: automatic re-arm requests are dropped until the
//     operator arms again;
//   * llts-telemetryd reads the md-gw / ord-gw latency statistics and publishes a consistent
//     snapshot that `ctl stats` prints.
// Prometheus export, TraceSpan and RBAC are deferred to the Linux phase.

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
#include "llts/supervisor/node_control.hpp"
#include "tests/proc_util.hpp"
#include "tests/test_framework.hpp"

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

struct Node {
    pid_t sup{-1};
    ipc::ShmRegion ctl;
    NodeControl* nc{nullptr};
    std::string run_dir;
    std::string tag;

    bool boot(unsigned family) {
        const unsigned t = (family << 20U) | (static_cast<unsigned>(::getpid()) & 0xFFFFFU);
        char tag_hex[16];
        std::snprintf(tag_hex, sizeof(tag_hex), "%06x", t);
        tag = tag_hex;
        run_dir = test::run_dir(std::string("node-") + tag_hex);
        (void)std::system(("rm -rf " + run_dir).c_str());
        sup = test::spawn_exe(LLTS_NODE_PATH, {"supervisor", "--tag", tag, "--run-dir", run_dir});
        if (sup <= 0) {
            return false;
        }
        const std::string ctl_name = "/l" + tag + "_ctl";
        if (!wait_for(30'000, [&] {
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
    // Operator ARM. core may refuse an ARM transiently (e.g. a market data gap leaves md_synced
    // = 0 for a moment); like the supervisor, the operator simply asks again.
    bool arm(std::vector<std::string> extra = {}) const {
        return wait_for(30'000, [&] {
            std::vector<std::string> a{"arm"};
            a.insert(a.end(), extra.begin(), extra.end());
            return cli(a) == 0 && armed();
        });
    }
    // Runs `llts_node ctl <tag> args...` and returns its exit code. Generous answer timeout:
    // sanitizer builds on a loaded CI runner can be several times slower than locally.
    int cli(std::vector<std::string> args) const {
        args.insert(args.begin(), {"ctl", tag});
        if (args.size() > 2 && args[2] != "status" && args[2] != "frobnicate" &&
            std::find(args.begin(), args.end(), "--timeout-ms") == args.end()) {
            args.insert(args.end(), {"--timeout-ms", "15000"});
        }
        const pid_t p = test::spawn_exe(LLTS_NODE_PATH, args);
        return p > 0 ? test::wait_exit(p) : -1;
    }
    int stop_and_replay() {
        nc->shutdown.store(1);
        const int rc = test::wait_exit(sup);
        sup = -1;
        LLTS_EXPECT_EQ(rc, 0);
        const pid_t rp = test::spawn_exe(LLTS_NODE_PATH, {"replay", run_dir + "/capture-1"});
        const int rrc = rp > 0 ? test::wait_exit(rp) : -1;
        (void)std::system(("rm -rf " + run_dir).c_str());
        return rrc;
    }
    ~Node() {
        if (sup > 0) {
            if (nc != nullptr) {
                nc->shutdown.store(1);
            } else {
                ::kill(sup, SIGKILL);
            }
            (void)test::wait_exit(sup);
            (void)std::system(("rm -rf " + run_dir).c_str());
        }
    }
};

}  // namespace

// Every trading verb reaches core through ctrl and gets core's answer; an operator DISARM holds
// the node against automatic re-arm; the OOB verbs bypass ctrl; everything replays.
LLTS_TEST(NodeOperatorCliCommandsGoThroughCtrlToCore) {
    Node n;
    LLTS_REQUIRE(n.boot(0x1U));
    LLTS_EXPECT_EQ(n.cli({"status"}), 0);

    LLTS_EXPECT_EQ(n.cli({"disarm", "--operator", "7"}), 0);
    LLTS_EXPECT_FALSE(n.armed());
    LLTS_EXPECT_EQ(n.nc->operator_hold.load(), 1U);
    LLTS_EXPECT_EQ(n.nc->ctrl_result.load(), static_cast<uint32_t>(sup::CtrlResult::APPLIED));

    // A recovery path asking for ARM (as after a core takeover) must not override the operator.
    const uint64_t suppressed = n.nc->ctrl_auto_arm_suppressed.load();
    n.nc->arm_request.store(1);
    LLTS_REQUIRE(wait_for(5'000, [&] { return n.nc->ctrl_auto_arm_suppressed.load() > suppressed; }));
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    LLTS_EXPECT_FALSE(n.armed());

    LLTS_EXPECT_EQ(n.cli({"kill", "--strategy", "1"}), 0);
    LLTS_EXPECT_EQ(n.cli({"restore", "--strategy", "1"}), 0);
    LLTS_EXPECT_EQ(n.cli({"kill", "--instrument", "1"}), 0);
    LLTS_EXPECT_EQ(n.cli({"restore", "--instrument", "1"}), 0);
    LLTS_EXPECT_EQ(n.cli({"reconcile", "0"}), 0);
    // Core answers what it does not apply: a strategy ARM for a strategy that does not exist.
    LLTS_EXPECT_EQ(n.cli({"arm", "--strategy", "3"}), 4);  // no process has it
    LLTS_EXPECT_EQ(n.nc->ctrl_result.load(), static_cast<uint32_t>(sup::CtrlResult::IGNORED));
    LLTS_EXPECT_EQ(n.cli({"frobnicate"}), 1);

    LLTS_EXPECT_TRUE(n.arm({"--operator", "7"}));
    LLTS_EXPECT_EQ(n.nc->operator_hold.load(), 0U);
    LLTS_EXPECT_GE(n.nc->ctrl_cli_commands.load(), 8ULL);

    // OOB: the kill closes every exit gate at once; the reset is refused while ARMED.
    LLTS_EXPECT_EQ(n.cli({"oob-kill"}), 0);
    LLTS_EXPECT_EQ(n.nc->oob_kill.load(), 1U);
    LLTS_EXPECT_FALSE(sup::exit_gate_open(*n.nc));
    // core sees oob_kill and leaves ARMED by itself, or the reset is refused while it is ARMED.
    if (n.armed()) {
        LLTS_EXPECT_EQ(n.cli({"oob-reset"}), 4);
    }
    LLTS_EXPECT_EQ(n.cli({"disarm"}), 0);
    LLTS_EXPECT_EQ(n.cli({"oob-reset"}), 0);
    LLTS_EXPECT_EQ(n.nc->oob_kill.load(), 0U);
    LLTS_EXPECT_TRUE(n.arm());
    LLTS_EXPECT_EQ(n.stop_and_replay(), 0);
}

// A ctrl crash: the supervisor restarts it and the CLI keeps working under the new incarnation.
LLTS_TEST(NodeOperatorCliSurvivesCtrlRestart) {
    Node n;
    LLTS_REQUIRE(n.boot(0x2U));
    const pid_t old = n.nc->procs[sup::kSlotCtrl].pid.load();
    ::kill(old, SIGKILL);
    LLTS_REQUIRE(wait_for(20'000, [&] {
        const auto& p = n.nc->procs[sup::kSlotCtrl];
        return p.pid.load() != old && p.state.load() == static_cast<uint32_t>(sup::ProcState::READY);
    }));
    LLTS_EXPECT_EQ(n.cli({"disarm", "--timeout-ms", "10000"}), 0);
    LLTS_EXPECT_FALSE(n.armed());
    LLTS_EXPECT_TRUE(n.arm());
    LLTS_EXPECT_EQ(n.stop_and_replay(), 0);
}

// telemetryd publishes the latency statistics as one consistent snapshot; a telemetryd crash
// is restarted statelessly and the snapshot keeps advancing.
LLTS_TEST(NodeTelemetrydPublishesLatencySnapshot) {
    Node n;
    LLTS_REQUIRE(n.boot(0x3U));
    LLTS_REQUIRE(wait_for(10'000, [&] {
        return n.nc->tel_samples.load() >= 3 && n.nc->tel_md_lat[0].load() > 0 && n.nc->tel_t2t[0][0].load() > 0;
    }));
    LLTS_EXPECT_LE(n.nc->tel_md_lat[1].load(), n.nc->tel_md_lat[2].load());
    LLTS_EXPECT_LE(n.nc->tel_t2t[0][0].load(), n.nc->tel_t2t[0][1].load());
    LLTS_EXPECT_LE(n.nc->tel_t2t[0][1].load(), n.nc->tel_t2t[0][2].load());
    LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return n.nc->tel_orders_per_s.load() > 0; }));
    LLTS_EXPECT_EQ(n.nc->tel_seq.load() & 1U, 0ULL);
    LLTS_EXPECT_EQ(n.cli({"stats"}), 0);

    const uint64_t samples = n.nc->tel_samples.load();
    const pid_t old = n.nc->procs[sup::kSlotTelemetryd].pid.load();
    ::kill(old, SIGKILL);
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] {
        return n.nc->procs[sup::kSlotTelemetryd].pid.load() != old && n.nc->tel_samples.load() >= samples + 3;
    }));
    LLTS_EXPECT_TRUE(n.armed());  // telemetry never touches the trading path

    std::ifstream log(n.run_dir + "/telemetry.log");
    std::stringstream ss;
    ss << log.rdbuf();
    LLTS_EXPECT_TRUE(ss.str().find("md_p99=") != std::string::npos);
    LLTS_EXPECT_TRUE(ss.str().find("gw1_t2t_p50=") != std::string::npos);
    LLTS_EXPECT_EQ(n.stop_and_replay(), 0);
}

LLTS_TEST_MAIN()
