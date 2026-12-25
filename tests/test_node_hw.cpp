// HAL-01 (Group C decision 6): the hardware fast path inside llts_node.
//   * the supervisor launches hw-sim (hal::HalDeviceModel, bit-identical to the RTL by the Phase 5
//     tests) like any other role and restarts it on a crash;
//   * core owns the device: heartbeat, kill following the exit gate, one-shot rule banks; the
//     hardware only ever spends credit core reserved in its own risk (hard partition);
//   * every device audit event is journaled and applied by core (fires are adopted into the
//     OMS); the capture replays end to end.

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
#include <vector>

#include "llts/hal/hal_constants.hpp"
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

// The synthetic venue 0 book trades around 100,000 ticks: a buy rule triggering on any ask at
// or below 150,000 fires on the next ask add order.
constexpr int kQuota = 10;
const std::vector<std::string> kHwArgs{"--hw-rule", "buy:le:150000:10:2"};

struct Node {
    pid_t sup{-1};
    ipc::ShmRegion ctl;
    NodeControl* nc{nullptr};
    std::string run_dir;

    bool boot(unsigned family, const std::vector<std::string>& extra) {
        const unsigned tag = (family << 20U) | (static_cast<unsigned>(::getpid()) & 0xFFFFFU);
        char tag_hex[16];
        std::snprintf(tag_hex, sizeof(tag_hex), "%06x", tag);
        run_dir = test::run_dir(std::string("node-") + tag_hex);
        (void)std::system(("rm -rf " + run_dir).c_str());
        std::vector<std::string> args{"supervisor", "--tag", tag_hex, "--run-dir", run_dir};
        args.insert(args.end(), extra.begin(), extra.end());
        sup = test::spawn_exe(LLTS_NODE_PATH, args);
        if (sup <= 0) {
            return false;
        }
        char ctl_name[32];
        std::snprintf(ctl_name, sizeof(ctl_name), "/l%s_ctl", tag_hex);
        if (!wait_for(30'000, [&] {
                if (!ctl.valid() && !ctl.attach(ctl_name, sizeof(NodeControl), false)) {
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
    [[nodiscard]] uint64_t adopted() const { return nc->hw_orders_adopted.load(); }
    // Shut down, replay the capture (exit code), clean up.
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

void print_hw(const char* what, const NodeControl* nc) {
    std::printf("  %s: device_gen=%llu rx=%llu tx=%llu fired=%llu adopted=%llu audits=%llu rules=%llu resyncs=%llu "
                "reclaimed=%llu wd_trips=%llu rearms=%llu reserved=%lld status=0x%x\n",
                what, static_cast<unsigned long long>(nc->hw_device_gen.load()),
                static_cast<unsigned long long>(nc->hw_rx_frames.load()),
                static_cast<unsigned long long>(nc->hw_tx_frames.load()),
                static_cast<unsigned long long>(nc->hw_fired.load()),
                static_cast<unsigned long long>(nc->hw_orders_adopted.load()),
                static_cast<unsigned long long>(nc->hw_audits_journaled.load()),
                static_cast<unsigned long long>(nc->hw_rules_armed.load()),
                static_cast<unsigned long long>(nc->hw_resyncs.load()),
                static_cast<unsigned long long>(nc->hw_rules_reclaimed.load()),
                static_cast<unsigned long long>(nc->hw_wd_trips.load()),
                static_cast<unsigned long long>(nc->hw_rearms.load()), static_cast<long long>(nc->hw_reserved.load()),
                nc->hw_status_flags.load());
}

}  // namespace

// The device fires only on credit core reserved; closing the exit gate (OOB kill) kills the
// device and reclaims the credit; reopening it resumes; every fire is in the replayed capture.
LLTS_TEST(NodeHardwareFiresOnlyWithinCoreCredit) {
    Node n;
    LLTS_REQUIRE(n.boot(0x1U, kHwArgs));
    LLTS_EXPECT_GE(n.nc->hw_device_gen.load(), 1ULL);
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.adopted() >= 3; }));
    LLTS_EXPECT_LE(n.nc->hw_reserved.load(), static_cast<int64_t>(kQuota));
    LLTS_EXPECT_GE(n.nc->hw_resyncs.load(), 1ULL);  // the first programming starts from an empty bank

    // Operator OOB kill: core kills the device and disarms the bank; the reservation is reclaimed.
    n.nc->oob_kill.store(1);
    LLTS_REQUIRE(wait_for(5'000, [&] {
        return n.nc->hw_kill.load() == 1 && n.nc->hw_reserved.load() == 0 &&
               (n.nc->hw_status_flags.load() & hal::kHalStatusKilled) != 0;
    }));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    const uint64_t fired_locked = n.nc->hw_fired.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    LLTS_EXPECT_EQ(n.nc->hw_fired.load(), fired_locked);  // nothing fires while the gate is closed

    n.nc->oob_kill.store(0);
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.armed(); }));
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.nc->hw_fired.load() >= fired_locked + 2; }));
    // Every device fire became a core order (the audit precedes the order frame).
    LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return n.adopted() == n.nc->hw_fired.load(); }));
    print_hw("credit", n.nc);
    LLTS_EXPECT_EQ(n.stop_and_replay(), 0);
}

// The device watchdog: when core stops heartbeating (fault injection), the device locks its own
// gate (WATCHDOG_TRIP audit, journaled); once heartbeats flow again core re-arms it.
LLTS_TEST(NodeHardwareWatchdogLocksWithoutCoreHeartbeat) {
    Node n;
    LLTS_REQUIRE(n.boot(0x2U, kHwArgs));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.adopted() >= 1; }));
    n.nc->fault_hw_skip_heartbeat.store(1);
    LLTS_REQUIRE(wait_for(5'000, [&] {
        return n.nc->hw_wd_trips.load() >= 1 && (n.nc->hw_status_flags.load() & hal::kHalStatusWdTripped) != 0;
    }));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    const uint64_t fired = n.nc->hw_fired.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    LLTS_EXPECT_EQ(n.nc->hw_fired.load(), fired);  // tripped: no fire
    n.nc->fault_hw_skip_heartbeat.store(0);
    LLTS_REQUIRE(wait_for(5'000, [&] { return n.nc->hw_rearms.load() >= 1; }));
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.nc->hw_fired.load() > fired; }));
    print_hw("watchdog", n.nc);
    LLTS_EXPECT_EQ(n.stop_and_replay(), 0);
}

// hw-sim crash: the supervisor restarts it (power-on: disarmed, empty banks); core drains the old
// device's audits, re-synchronises the new device and trading on it resumes. A core takeover
// (SUP-04) re-synchronises the device the same way.
LLTS_TEST(NodeHwSimCrashAndCoreTakeoverResynchronise) {
    Node n;
    LLTS_REQUIRE(n.boot(0x3U, kHwArgs));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.adopted() >= 1; }));
    const uint64_t gen = n.nc->hw_device_gen.load();
    const uint64_t resyncs = n.nc->hw_resyncs.load();
    ::kill(n.nc->procs[sup::kSlotHwSim].pid.load(), SIGKILL);
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->hw_device_gen.load() > gen && n.nc->hw_resyncs.load() > resyncs;
    }));
    uint64_t adopted = n.adopted();
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.adopted() > adopted; }));
    LLTS_EXPECT_TRUE(n.armed());  // a device crash never locks software trading

    const uint64_t resyncs2 = n.nc->hw_resyncs.load();
    const pid_t primary = n.nc->ha_primary_pid.load();
    ::kill(primary, SIGKILL);
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->ha_takeovers.load() == 1 && n.nc->hw_resyncs.load() > resyncs2;
    }));
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.armed(); }));
    adopted = n.adopted();
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.adopted() > adopted; }));
    LLTS_EXPECT_LE(n.nc->hw_reserved.load(), static_cast<int64_t>(kQuota));
    print_hw("resync", n.nc);
    LLTS_EXPECT_EQ(n.stop_and_replay(), 0);
}

LLTS_TEST_MAIN()
