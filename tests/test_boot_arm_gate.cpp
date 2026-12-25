// SUP-03: nothing arms trading before boot stage 5, whatever happens during the boot (real processes).
//
// The boot is held before stage 5 by stopping strategy 0 before it is READY. Then
//   - journald is stopped long enough for WAL back-pressure, and resumed (recovery completes), or
//   - the primary core is killed (it is replaced and reconciled)
// and TRADING must stay unarmed. Once the strategy goes on, stage 5 arms as in a normal boot.

#include <signal.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>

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
bool wait_for(uint64_t timeout_ms, Pred&& p, uint32_t poll_us = 1000) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (p()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::microseconds(poll_us));
    }
    return p();
}

struct HeldBoot {
    pid_t sup{-1};
    ipc::ShmRegion ctl;
    NodeControl* nc{nullptr};
    std::string run_dir;
    int32_t held_pid{0};

    explicit HeldBoot(unsigned family) {
        const unsigned tag = (family << 20U) | (static_cast<unsigned>(::getpid()) & 0xFFFFFU);
        char hex[16];
        std::snprintf(hex, sizeof(hex), "%06x", tag);
        run_dir = test::run_dir(std::string("node-") + hex);
        (void)std::system(("rm -rf " + run_dir).c_str());
        sup = test::spawn_exe(LLTS_NODE_PATH, {"supervisor", "--tag", hex, "--run-dir", run_dir});
        char ctl_name[32];
        std::snprintf(ctl_name, sizeof(ctl_name), "/l%s_ctl", hex);
        if (sup > 0 && wait_for(30'000, [&] {
                if (!ctl.valid() && !ctl.attach(ctl_name, sizeof(NodeControl), false)) {
                    return false;
                }
                return reinterpret_cast<NodeControl*>(ctl.header())->magic.load() == sup::kNodeMagic;
            })) {
            nc = reinterpret_cast<NodeControl*>(ctl.header());
        }
    }
    HeldBoot(const HeldBoot&) = delete;
    HeldBoot& operator=(const HeldBoot&) = delete;
    ~HeldBoot() {
        release();
        if (nc != nullptr) {
            nc->shutdown.store(1);
        } else if (sup > 0) {
            ::kill(sup, SIGKILL);
        }
        if (sup > 0) {
            (void)test::wait_exit(sup);
        }
        (void)std::system(("rm -rf " + run_dir).c_str());
    }

    [[nodiscard]] bool ready(std::size_t slot) const {
        return nc->procs[slot].state.load() == static_cast<uint32_t>(sup::ProcState::READY) && nc->procs[slot].pid.load() > 0;
    }
    [[nodiscard]] bool armed() const {
        return nc->trading_state.load() == static_cast<uint32_t>(sup::TradingState::ARMED);
    }
    // Stops strategy 0 before it is READY. One that was faster is killed by its heartbeat watchdog
    // and started again: the next one is stopped instead.
    bool hold() {
        const sup::ProcSlot& ps = nc->procs[sup::kSlotStrategy0];
        return wait_for(60'000, [&] {
            const int32_t pid = ps.pid.load();
            if (pid <= 0 || pid == held_pid) {
                return false;
            }
            ::kill(pid, SIGSTOP);
            held_pid = pid;
            std::this_thread::sleep_for(std::chrono::milliseconds(5));  // the stop has taken effect
            return !ready(sup::kSlotStrategy0) && nc->stage.load() == 4;
        }, 20);
    }
    void release() {
        if (held_pid > 0 && nc != nullptr && nc->procs[sup::kSlotStrategy0].pid.load() == held_pid) {
            ::kill(held_pid, SIGCONT);
        }
        held_pid = 0;
    }
    // Not armed, and no ARM accepted, over `ms` with the boot still held.
    bool stays_unarmed(uint64_t ms) {
        const bool early = wait_for(ms, [&] { return armed() || nc->arm_count.load() != 0; });
        std::printf("  before stage 5: stage=%u arm_count=%llu armed=%d\n", nc->stage.load(),
                    static_cast<unsigned long long>(nc->arm_count.load()), armed() ? 1 : 0);
        return !early && nc->stage.load() == 4;
    }
    // Stage 5 arms, and orders reach the venues.
    bool boot_completes() {
        release();
        return wait_for(60'000, [&] { return nc->stage.load() == 5 && armed(); }) && wait_for(20'000, [&] {
                   return nc->procs[sup::kSlotOrdGw0].stat[sup::stat::kGwOrdersSent].load() > 5;
               });
    }
};

}  // namespace

LLTS_TEST(BackPressureClearedDuringBootDoesNotArm) {
    HeldBoot n(0x2U);
    LLTS_REQUIRE(n.nc != nullptr);
    LLTS_REQUIRE(n.hold());
    // Longer than the WAL age limit (back-pressure), shorter than journald's 2 s heartbeat watchdog.
    const int32_t journald = n.nc->procs[sup::kSlotJournald].pid.load();
    LLTS_REQUIRE(journald > 0);
    ::kill(journald, SIGSTOP);
    const bool pressure = wait_for(1'500, [&] { return n.nc->journal_cancel_only.load() != 0; });
    ::kill(journald, SIGCONT);
    LLTS_REQUIRE(pressure);
    // Recovered: either the core waits for an ARM, or it already took one (what must not happen).
    LLTS_REQUIRE(wait_for(15'000, [&] {
        return n.nc->journal_recovery_ready.load() != 0 || n.nc->arm_count.load() != 0;
    }));
    LLTS_EXPECT_TRUE(n.stays_unarmed(1'500));
    LLTS_EXPECT_TRUE(n.boot_completes());
    LLTS_EXPECT_EQ(n.nc->journal_cancel_only.load(), 0U);
    LLTS_EXPECT_GE(n.nc->journal_recoveries.load(), 1ULL);
}

LLTS_TEST(CoreRestartedDuringBootDoesNotArm) {
    HeldBoot n(0x2U);
    LLTS_REQUIRE(n.nc != nullptr);
    LLTS_REQUIRE(n.hold());
    LLTS_REQUIRE(wait_for(15'000, [&] { return n.ready(sup::kSlotCoreStandby); }));
    const int32_t core = n.nc->ha_primary_pid.load();
    LLTS_REQUIRE(core > 0);
    ::kill(core, SIGKILL);
    LLTS_REQUIRE(wait_for(15'000, [&] {
        const int32_t p = n.nc->ha_primary_pid.load();
        return p > 0 && p != core && n.nc->core_reconciled.load() != 0;
    }));
    LLTS_EXPECT_TRUE(n.stays_unarmed(2'000));
    LLTS_EXPECT_TRUE(n.boot_completes());
}

LLTS_TEST_MAIN()
