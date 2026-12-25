// Phase 3: llts-supervisor end to end (real processes, real SHM).
//   - Stage 0..5 boot in order, TRADING=LOCKED until Stage 5 ARM
//   - kill -9 each process type in turn and check the isolation policy:
//       strategy  -> core mass-cancels only that strategy, the other keeps trading, re-armed
//       core      -> TRADING=LOCKED, ord-gw sessions stay up (no re-logon), core replays the
//                    journal + reconciles, re-armed
//       md-gw     -> market ring epoch bump, BOOK_SYNCED again via snapshot
//       ord-gw    -> FIX session re-logs on with persisted sequence numbers, reconciled
//       journald / telemetryd / ctrl -> restarted, trading unaffected
//   - SIGSTOP a strategy -> heartbeat watchdog detects the hang, kills it, mass cancel
//   - quiesce -> 0 live orders anywhere, core ledger == exchange truth, 0 duplicate orders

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
#include "tests/stop_node.hpp"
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

uint64_t st(NodeControl* nc, std::size_t slot, std::size_t idx) { return nc->procs[slot].stat[idx].load(); }

bool ready(NodeControl* nc, std::size_t slot) {
    return nc->procs[slot].state.load() == static_cast<uint32_t>(sup::ProcState::READY) && nc->procs[slot].pid.load() > 0;
}

bool armed(NodeControl* nc) { return nc->trading_state.load() == static_cast<uint32_t>(sup::TradingState::ARMED); }

uint64_t total_sent(NodeControl* nc) {
    return st(nc, sup::kSlotOrdGw0, sup::stat::kGwOrdersSent) + st(nc, sup::kSlotOrdGw1, sup::stat::kGwOrdersSent);
}

double ms_since(std::chrono::steady_clock::time_point t) {
    return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t).count();
}

// Kill the process in `slot` and wait until the supervisor has restarted it and it is READY.
bool kill_and_wait_restart(NodeControl* nc, std::size_t slot, int sig, double& ms) {
    const int32_t pid = nc->procs[slot].pid.load();
    const uint32_t restarts = nc->procs[slot].restarts.load();
    if (pid <= 0) {
        return false;
    }
    const auto t0 = std::chrono::steady_clock::now();
    ::kill(pid, sig);
    const bool ok = wait_for(30'000, [&] {
        return nc->procs[slot].restarts.load() > restarts && ready(nc, slot) && nc->procs[slot].pid.load() != pid;
    });
    ms = ms_since(t0);
    return ok;
}

}  // namespace

LLTS_TEST(supervisor_staged_boot_kill_each_process_type_and_quiesce) {
    // SHM tag namespace: family 0x1 in the top nibble, pid below (macOS pids < 2^17) - disjoint
    // from every other test that boots llts_node, so concurrent ctest jobs never share a segment.
    const unsigned tag = 0x100000U | (static_cast<unsigned>(::getpid()) & 0xFFFFFU);
    char tag_hex[16];
    std::snprintf(tag_hex, sizeof(tag_hex), "%06x", tag);
    const std::string run_dir = test::run_dir(std::string("node-") + tag_hex);
    (void)std::system(("rm -rf " + run_dir).c_str());
    const pid_t sup_pid = test::spawn_exe(LLTS_NODE_PATH, {"supervisor", "--tag", tag_hex, "--run-dir", run_dir});
    LLTS_REQUIRE(sup_pid > 0);
    test::StopNode node(sup_pid, tag_hex);

    char ctl_name[32];
    std::snprintf(ctl_name, sizeof(ctl_name), "/l%s_ctl", tag_hex);
    ipc::ShmRegion ctl;
    LLTS_REQUIRE(wait_for(30'000, [&] {
        if (!ctl.valid() && !ctl.attach(ctl_name, sizeof(NodeControl), false)) {
            return false;
        }
        return reinterpret_cast<NodeControl*>(ctl.header())->magic.load() == sup::kNodeMagic;
    }));
    auto* nc = reinterpret_cast<NodeControl*>(ctl.header());
    LLTS_EXPECT_EQ(nc->schema_hash, protocol::kSchemaHash);

    // ---- staged boot: LOCKED until Stage 5 ----
    uint64_t armed_before_stage5 = 0;
    uint32_t max_stage_seen = 0;
    const bool booted = wait_for(90'000, [&] {
        const uint32_t s = nc->stage.load();
        max_stage_seen = s > max_stage_seen ? s : max_stage_seen;
        if (s < 5 && armed(nc)) {
            ++armed_before_stage5;
        }
        return s == 5 && armed(nc);
    });
    LLTS_REQUIRE(booted);
    LLTS_EXPECT_EQ(armed_before_stage5, 0ULL);
    for (int i = 0; i < 5; ++i) {
        LLTS_EXPECT_LE(nc->stage_ts_ns[i].load(), nc->stage_ts_ns[i + 1].load());
    }
    std::printf("  boot Stage0->5: %.1f ms\n",
                static_cast<double>(nc->stage_ts_ns[5].load() - nc->stage_ts_ns[0].load()) / 1e6);
    for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
        LLTS_EXPECT_TRUE(ready(nc, s));
    }
    LLTS_REQUIRE(wait_for(20'000, [&] { return total_sent(nc) > 200; }));

    // ---- 1. strategy 0 crash: only strategy 0 is mass-canceled ----
    {
        const uint64_t done0 = nc->strategy_cancel_done[0].load();
        const uint64_t done1 = nc->strategy_cancel_done[1].load();
        const uint64_t acc1 = nc->core_strategy_accepted[1].load();
        double ms = 0;
        LLTS_REQUIRE(kill_and_wait_restart(nc, sup::kSlotStrategy0, SIGKILL, ms));
        LLTS_REQUIRE(wait_for(20'000, [&] { return nc->strategy_cancel_done[0].load() > done0; }));
        LLTS_EXPECT_EQ(nc->strategy_cancel_done[1].load(), done1);
        LLTS_EXPECT_GT(nc->strategy_faults_sent.load(), 0ULL);
        const uint64_t acc0 = nc->core_strategy_accepted[0].load();
        // the survivor kept trading, the restarted one is re-armed and trades again
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return nc->core_strategy_accepted[1].load() > acc1 + 5; }));
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return nc->core_strategy_accepted[0].load() > acc0 + 5; }));
        std::printf("  strategy0 kill -9: restarted in %.1f ms, mass cancel confirmed\n", ms);
    }

    // ---- 2. core crash: sessions stay up, replay + reconcile, re-arm ----
    {
        const uint64_t logons0 = st(nc, sup::kSlotOrdGw0, sup::stat::kGwLogons);
        const uint64_t logons1 = st(nc, sup::kSlotOrdGw1, sup::stat::kGwLogons);
        const uint64_t recon = nc->core_recon_runs.load();
        const uint64_t arms = nc->arm_count.load();
        double ms = 0;
        LLTS_REQUIRE(kill_and_wait_restart(nc, sup::kSlotCore, SIGKILL, ms));
        LLTS_REQUIRE(wait_for(30'000, [&] { return nc->core_reconciled.load() != 0 && armed(nc) && nc->arm_count.load() > arms; }));
        LLTS_EXPECT_GT(nc->core_recon_runs.load(), recon);
        LLTS_EXPECT_EQ(st(nc, sup::kSlotOrdGw0, sup::stat::kGwLogons), logons0);
        LLTS_EXPECT_EQ(st(nc, sup::kSlotOrdGw1, sup::stat::kGwLogons), logons1);
        LLTS_EXPECT_EQ(nc->core_unknown_orders.load(), 0ULL);
        const uint64_t sent = total_sent(nc);
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return total_sent(nc) > sent + 20; }));
        std::printf("  core kill -9: restarted+READY in %.1f ms, replayed=%llu, sessions kept (no re-logon)\n", ms,
                    static_cast<unsigned long long>(st(nc, sup::kSlotCore, sup::stat::kCoreReplayed)));
    }

    // ---- 3. md-gw crash ----
    {
        double ms = 0;
        LLTS_REQUIRE(kill_and_wait_restart(nc, sup::kSlotMdGw, SIGKILL, ms));
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return nc->md_synced.load() != 0; }));
        const uint64_t pub = st(nc, sup::kSlotMdGw, sup::stat::kMdPublished);
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return st(nc, sup::kSlotMdGw, sup::stat::kMdPublished) > pub + 10; }));
        std::printf("  md-gw kill -9: restarted in %.1f ms, BOOK_SYNCED again\n", ms);
    }

    // ---- 4. FIX ord-gw crash: sequence numbers continue ----
    {
        const uint64_t out_seq = nc->fix_seq.next_out_seq.load();
        const uint64_t logons = st(nc, sup::kSlotOrdGw1, sup::stat::kGwLogons);
        double ms = 0;
        LLTS_REQUIRE(kill_and_wait_restart(nc, sup::kSlotOrdGw1, SIGKILL, ms));
        LLTS_REQUIRE(wait_for(20'000, [&] { return nc->session_active[1].load() != 0; }));
        LLTS_EXPECT_GT(st(nc, sup::kSlotOrdGw1, sup::stat::kGwLogons), logons);
        LLTS_EXPECT_GE(nc->fix_seq.next_out_seq.load(), out_seq);
        LLTS_EXPECT_GT(out_seq, 2ULL);
        const uint64_t fix_sent = st(nc, sup::kSlotOrdGw1, sup::stat::kGwOrdersSent);
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return st(nc, sup::kSlotOrdGw1, sup::stat::kGwOrdersSent) > fix_sent + 5; }));
        std::printf("  FIX ord-gw kill -9: restarted in %.1f ms, re-logon at seq %llu (was %llu before crash)\n", ms,
                    static_cast<unsigned long long>(nc->fix_seq.next_out_seq.load()), static_cast<unsigned long long>(out_seq));
    }

    // ---- 5. infrastructure processes ----
    for (std::size_t slot : {sup::kSlotJournald, sup::kSlotTelemetryd, sup::kSlotCtrl}) {
        double ms = 0;
        LLTS_EXPECT_TRUE(kill_and_wait_restart(nc, slot, SIGKILL, ms));
        if (slot == sup::kSlotJournald) {
            // A slow restart (sanitizer, loaded CI runner) can legitimately trip journal
            // backpressure -> CANCEL_ONLY; it must recover and re-arm on its own.
            LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return armed(nc); }));
        } else {
            LLTS_EXPECT_TRUE(armed(nc));
        }
        std::printf("  %s kill -9: restarted in %.1f ms (trading ARMED)\n",
                    sup::role_name(sup::kSlotSpecs[slot].role), ms);
    }
    {
        const uint64_t sent = total_sent(nc);
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return total_sent(nc) > sent + 20; }));
    }

    // ---- 6. hung strategy (SIGSTOP) -> watchdog ----
    {
        const uint64_t hangs = nc->hangs_detected.load();
        const uint64_t done1 = nc->strategy_cancel_done[1].load();
        double ms = 0;
        LLTS_EXPECT_TRUE(kill_and_wait_restart(nc, sup::kSlotStrategy0 + 1, SIGSTOP, ms));
        LLTS_EXPECT_GT(nc->hangs_detected.load(), hangs);
        LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return nc->strategy_cancel_done[1].load() > done1; }));
        std::printf("  strategy1 SIGSTOP: hang detected + restarted in %.1f ms (watchdog 250 ms)\n", ms);
    }

    // ---- 7. quiesce and compare the books ----
    nc->quiesce.store(1);
    const bool flat = wait_for(60'000, [&] {
        return st(nc, sup::kSlotCore, sup::stat::kCoreLiveOrders) == 0 && nc->venue_live_client_orders[0].load() == 0 &&
               nc->venue_live_client_orders[1].load() == 0;
    });
    LLTS_EXPECT_TRUE(flat);
    const bool ledger = wait_for(10'000, [&] {
        return nc->core_position.load() == nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load();
    });
    std::printf("  quiesced: core_pos=%lld venue_net=%lld dup_orders=%llu stp_rejects=%llu crashes=%llu hangs=%llu\n",
                static_cast<long long>(nc->core_position.load()),
                static_cast<long long>(nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load()),
                static_cast<unsigned long long>(nc->venue_duplicate_orders[0].load() + nc->venue_duplicate_orders[1].load()),
                static_cast<unsigned long long>(nc->core_stp_rejects.load()),
                static_cast<unsigned long long>(nc->crashes_handled.load()),
                static_cast<unsigned long long>(nc->hangs_detected.load()));
    LLTS_EXPECT_TRUE(ledger);
    LLTS_EXPECT_EQ(nc->venue_duplicate_orders[0].load() + nc->venue_duplicate_orders[1].load(), 0ULL);
    LLTS_EXPECT_GT(nc->core_stp_rejects.load(), 0ULL);
    LLTS_EXPECT_GE(nc->crashes_handled.load(), 8ULL);

    nc->shutdown.store(1);
    LLTS_EXPECT_EQ(node.wait(), 0);
    (void)std::system(("rm -rf " + run_dir).c_str());
}

LLTS_TEST_MAIN()
