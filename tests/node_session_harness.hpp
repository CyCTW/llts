#pragma once

// A whole node (llts_node supervisor) for tests of its order sessions: start it, disturb the venue or a
// process, wait until both venues trade again, then check that nothing was lost, doubled or sent too early.

#include "tests/test_framework.hpp"

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "llts/ipc/shm_region.hpp"
#include "llts/supervisor/node_control.hpp"
#include "llts/supervisor/node_shm.hpp"
#include "tests/proc_util.hpp"

#ifndef LLTS_NODE_PATH
#error "LLTS_NODE_PATH must point at the llts_node binary"
#endif

namespace llts::test {

using sup::NodeControl;

inline constexpr unsigned kOuch = 0, kFix = 1;
// Heartbeats every second: TestRequest 1.2 s after the last message, given up after another second.
inline constexpr uint32_t kStallMs = 3'000;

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

inline std::string slurp(const std::string& path) {
    std::ifstream f(path);
    std::stringstream s;
    s << f.rdbuf();
    return s.str();
}

inline bool has(const std::string& s, const char* what) { return s.find(what) != std::string::npos; }

struct Node {
    pid_t sup{-1};
    ipc::ShmRegion ctl;
    NodeControl* nc{nullptr};
    std::string tag, run_dir, log_path;
    uint64_t repeated_before{0};  // counted by venue processes that are gone
    int write_to{-1};             // set before boot(): the node writes there instead of log_path
    bool own_group{false};        // set before boot(): kill(-sup, SIGINT) is Ctrl-C in the terminal of the node

    // `during`: called once the control segment is there, long before the node trades.
    bool boot(unsigned family, const std::vector<std::string>& extra = {}, const std::function<void()>& during = {}) {
        char hex[16];
        std::snprintf(hex, sizeof(hex), "%06x", (family << 20U) | (static_cast<unsigned>(::getpid()) & 0xFFFFFU));
        tag = hex;
        run_dir = test::run_dir("node-" + tag);
        log_path = run_dir + ".out";
        (void)std::system(("rm -rf " + run_dir).c_str());
        // A long leash: on a busy sanitizer runner the default kills strategies, which is not tested here.
        std::vector<std::string> args{"-c", "exec \"$0\" \"$@\"" + (write_to < 0 ? " > " + log_path + " 2>&1" : ""), LLTS_NODE_PATH, "supervisor",
                                      "--tag", tag, "--run-dir", run_dir, "--strategy-leash-ms", "5000",
                                      "--quote-interval-us", "2000"};
        sup = spawn_exe("/bin/sh", with_options(std::move(args), extra), own_group, write_to);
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
        if (during) {
            during();
        }
        const auto ready = [&] { return nc->stage.load() == 5 && armed(); };
        return wait_for(90'000, [&] { return ready() || nc->shutdown.load() != 0; }) && ready();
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
    // kill -9; the supervisor starts it again.
    bool kill_slot(std::size_t slot) {
        const int32_t pid = nc->procs[slot].pid.load();
        return pid > 0 && ::kill(pid, SIGKILL) == 0;
    }
    bool restarted(std::size_t slot, uint32_t generation) {
        return wait_for(30'000, [&] {
            return nc->procs[slot].generation.load() > generation &&
                   nc->procs[slot].state.load() == static_cast<uint32_t>(sup::ProcState::READY);
        });
    }
    // The venue process dies with its orders and trades, while some are live there.
    bool kill_venue(sup::SimFixRestart then) {
        nc->sim_fix_restart.store(static_cast<uint32_t>(then));
        (void)wait_for(2'000, [&] { return nc->venue_live_client_orders[kOuch].load() + nc->venue_live_client_orders[kFix].load() > 0; });
        repeated_before = repeated();
        return kill_slot(sup::kSlotExchangeSim);
    }
    bool restart_venue(sup::SimFixRestart then) {
        const uint64_t lost0 = lost(kOuch), lost1 = lost(kFix);
        const uint32_t generation = nc->procs[sup::kSlotExchangeSim].generation.load();
        return kill_venue(then) && restarted(sup::kSlotExchangeSim, generation) &&
               wait_for(30'000, [&] { return lost(kOuch) > lost0 && lost(kFix) > lost1; });
    }
    // Orders the venues accepted although they had them before, also before they restarted.
    [[nodiscard]] uint64_t repeated() const {
        return repeated_before + nc->venue_duplicate_orders[kOuch].load() + nc->venue_duplicate_orders[kFix].load();
    }
    [[nodiscard]] int64_t traded() const {  // by the venues, also before they restarted
        return nc->venue_net_fill_ever[kOuch].load() + nc->venue_net_fill_ever[kFix].load();
    }
    bool kill_core() {
        const uint64_t before = nc->ha_takeovers.load();
        const int32_t pid = nc->ha_primary_pid.load();
        return pid > 0 && ::kill(pid, SIGKILL) == 0 && wait_for(30'000, [&] { return nc->ha_takeovers.load() > before; });
    }
    // llts_node ctl <tag> <command>: its exit code.
    int command(const std::string& command) const {
        const int rc = std::system((std::string(LLTS_NODE_PATH) + " ctl " + tag + " " + command + " > /dev/null 2>&1").c_str());
        return WIFEXITED(rc) ? WEXITSTATUS(rc) : -1;
    }
    // The same with what it prints.
    std::string output(const std::string& command, int* code = nullptr) const {
        const std::string out = run_dir + ".ctl";
        const int rc = std::system((std::string(LLTS_NODE_PATH) + " ctl " + tag + " " + command + " > " + out + " 2>&1").c_str());
        if (code != nullptr) {
            *code = WIFEXITED(rc) ? WEXITSTATUS(rc) : -1;
        }
        std::string s = slurp(out);
        (void)std::system(("rm -f " + out).c_str());
        return s;
    }
    std::string status() const { return output("status"); }
    // Everything canceled; core, venue and positions agree; nothing was sent twice or before its time.
    // off: by how much the test has made the position here differ from what was traded.
    void finish(int64_t off = 0) {
        nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED));
        nc->quiesce.store(1);
        LLTS_EXPECT_TRUE(wait_for(60'000, [&] {
            return nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load() == 0 &&
                   nc->venue_live_client_orders[0].load() + nc->venue_live_client_orders[1].load() == 0 &&
                   nc->core_position.load() == traded() + off;
        }));
        if (nc->core_position.load() != traded() + off) {
            std::printf("  core position %lld, traded %lld\n", static_cast<long long>(nc->core_position.load()),
                        static_cast<long long>(traded()));
        }
        LLTS_EXPECT_EQ(repeated(), 0ULL);
        LLTS_EXPECT_EQ(nc->venue_new_before_recon.load(), 0ULL);
        LLTS_EXPECT_EQ(nc->core_reject_breaker_trips.load(), 0ULL);
        for (const std::size_t s : {sup::kSlotCore, sup::kSlotCoreStandby, sup::kSlotOrdGw0, sup::kSlotOrdGw1}) {
            LLTS_EXPECT_EQ(nc->procs[s].hot_allocs.load(), 0ULL);
        }
        // A stop reports a position that differs, and what it could not ask a venue. That is right only where the test
        // has made a difference, the venue has started over and lost its trades, or a session is down.
        const bool expected = off != 0 || !up(kOuch) || !up(kFix) || nc->procs[sup::kSlotExchangeSim].generation.load() > 1;
        nc->shutdown.store(1);
        const int code = wait_exit(sup);
        sup = -1;
        const std::string log = slurp(log_path);
        const bool reported = has(log, "they DIFFER and nobody has accepted it\n") || has(log, "could NOT be compared\n") ||
                              has(log, "The venues could NOT be asked");
        LLTS_EXPECT_TRUE(expected || !reported);
        LLTS_EXPECT_EQ(code, reported ? 1 : 0);
        const pid_t p = spawn_exe(LLTS_NODE_PATH, {"replay", run_dir + "/capture-1"});
        LLTS_EXPECT_EQ(p > 0 ? wait_exit(p) : -1, 0);
    }
    ~Node() {
        if (sup > 0) {
            if (nc != nullptr) {
                std::printf("---- state at the failure ----\n%s", status().c_str());
                nc->shutdown.store(1);
            } else {
                ::kill(sup, SIGKILL);
            }
            (void)wait_exit(sup);
        }
        // A killed supervisor leaves the segments behind; the next node of this test has the same tag.
        if (!tag.empty()) {
            sup::ShmNames names{};
            names.set(static_cast<uint32_t>(std::strtoul(tag.c_str(), nullptr, 16)));
            sup::unlink_node_shm(names);
        }
        if (failure_count() != 0) {
            std::printf("---- node output ----\n%s\n", slurp(log_path).c_str());
        }
        (void)std::system(("rm -rf " + run_dir + " " + log_path).c_str());
    }
};

}  // namespace llts::test
