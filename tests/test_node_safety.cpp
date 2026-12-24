// Spec-alignment regression tests for the multi-process node (llts_node):
//   RSK-06  ARM authorization (token, command_id versioning, unknown/recon/md/OOB gates) and an
//           independent, sticky OOB kill word that core cannot override
//   ARC-06  strategies map NodeControl read-only (own ProcSlot page writable only)
//   RSK-02  md-gw produces FLAG_STALE while its book is not valid
//   RSK-03  real UNKNOWN count (replay / link down / ack timeout) gates Stage 4 and ARM
//   SUP-03  Stage 2 fails while the journal tap is not drained
//   GW-02   ord-gw rejects (never sends) an order its full SHM view cannot track
//   ARC-04  hot roles (md-gw, strategy, core, ord-gw) arm AllocationGuard after ARM (0 new)
//   SUP-01  workers detect supervisor death (PID/heartbeat), self-LOCK, and wind the node down in
//           order: core cancels everything, ord-gw carries it, journald makes it durable, the
//           capture replays (Group C decision 4, no reattach)
//   GW-01   three-way reconciliation (core <-> ord-gw view <-> venue open orders) and the venue
//           drop copy fed into core (Group C decision 3)
// Later spec-alignment items add their node-level regressions here as well.

#include <fcntl.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <bit>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <memory>
#include <string>
#include <thread>

#include "llts/core/trading_core.hpp"
#include "llts/ipc/shm_region.hpp"
#include "llts/ipc/shm_ring.hpp"
#include "llts/supervisor/arm_authority.hpp"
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

protocol::ControlCommand arm_cmd(uint64_t id, uint64_t token, uint64_t op = 1,
                                 protocol::ControlScope scope = protocol::ControlScope::GLOBAL) {
    protocol::ControlCommand c{};
    c.command_id = id;
    c.cmd_type = static_cast<uint16_t>(protocol::ControlCmdType::ARM_TRADING);
    c.scope = static_cast<uint8_t>(scope);
    c.param0 = token;
    c.param1 = op;
    return c;
}

constexpr uint64_t kTok = 0x1234'5678'9ABC'DEF1ULL;
const sup::ArmInputs kGood{.reconciled = true, .unknown_orders = 0, .md_synced = true, .oob_kill = false,
                           .journal_clean = true};

// Boots llts_node in its own SHM tag namespace (family 0x6 + pid) and attaches NodeControl RW
// (the test plays the OOB operator / supervisor-side observer).
struct Node {
    pid_t sup{-1};
    ipc::ShmRegion ctl;
    NodeControl* nc{nullptr};
    std::string run_dir;
    std::string tag_hex;

    // Under a sanitizer on a slow runner most orders are older than the default order-age limit when
    // ord-gw reads them (CI: 365 of 418 refused), and scenarios that wait for orders on the wire
    // starve. Only the tests of the limit itself run with the default.
    bool default_order_age{false};
    std::string log_path{};  // set before boot(): the node's output goes to this file, printed by stop()

    bool boot(unsigned family, const std::vector<std::string>& extra = {}) {
        const unsigned tag = (family << 20U) | (static_cast<unsigned>(::getpid()) & 0xFFFFFU);
        char hex[16];
        std::snprintf(hex, sizeof(hex), "%06x", tag);
        tag_hex = hex;
        run_dir = std::string("/tmp/llts-safety-") + tag_hex;
        (void)std::system(("rm -rf " + run_dir).c_str());
        std::vector<std::string> args{"supervisor", "--tag", tag_hex, "--run-dir", run_dir};
        if (!default_order_age) {
            args.insert(args.end(), {"--max-order-age-us", "1000000"});
        }
        args.insert(args.end(), extra.begin(), extra.end());  // the last value of an option wins
        if (log_path.empty()) {
            sup = test::spawn_exe(LLTS_NODE_PATH, args);
        } else {
            // `exec` keeps the pid: the shell only redirects the output.
            args.insert(args.begin(), {"-c", "exec \"$0\" \"$@\" > " + log_path + " 2>&1", LLTS_NODE_PATH});
            sup = test::spawn_exe("/bin/sh", args);
        }
        if (sup <= 0) {
            return false;
        }
        char ctl_name[32];
        std::snprintf(ctl_name, sizeof(ctl_name), "/l%s_ctl", hex);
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
    [[nodiscard]] uint64_t sent() const {
        return nc->procs[sup::kSlotOrdGw0].stat[sup::stat::kGwOrdersSent].load() +
               nc->procs[sup::kSlotOrdGw1].stat[sup::stat::kGwOrdersSent].load();
    }
    int stop() {
        if (nc != nullptr) {
            nc->shutdown.store(1);
        } else if (sup > 0) {
            ::kill(sup, SIGKILL);
        }
        const int rc = sup > 0 ? test::wait_exit(sup) : -1;
        sup = -1;
        if (!log_path.empty()) {
            std::fflush(stdout);
            (void)std::system(("cat " + log_path).c_str());
        }
        (void)std::system(("rm -rf " + run_dir).c_str());
        return rc;
    }
    // A test that stopped early (failed REQUIRE) must not leave its node running.
    ~Node() {
        if (sup > 0) {
            (void)stop();
        }
    }
};


// SHM segments and run dir of a node whose supervisor never ran its own cleanup.
void cleanup_shm(unsigned family, const std::string& run_dir) {
    sup::ShmNames sn{};
    const unsigned tag = (family << 20U) | (static_cast<unsigned>(::getpid()) & 0xFFFFFU);
    std::snprintf(sn.tag, sizeof(sn.tag), "%06x", tag);
    char buf[48]{};
    const char* fixed[] = {sup::kShmControl, sup::kShmMdLineA, sup::kShmMdLineB, sup::kShmSnapReq, sup::kShmSnapResp,
                           sup::kShmMarket, sup::kShmJournalTap, sup::kShmSupCmd, sup::kShmCtrlCmd};
    for (const char* s : fixed) {
        sn.make(buf, sizeof(buf), s);
        ipc::ShmRegion::unlink(buf);
    }
    for (unsigned i = 0; i < 2; ++i) {
        for (const char* s : {sup::kShmVenueIn, sup::kShmVenueOut, sup::kShmOrder, sup::kShmExec, sup::kShmIntent,
                              sup::kShmFill, sup::kShmVenueQuery, sup::kShmVenueQueryResp, sup::kShmDropCopy,
                              sup::kShmReplica}) {
            sn.make_idx(buf, sizeof(buf), s, i);
            ipc::ShmRegion::unlink(buf);
        }
    }
    (void)std::system(("rm -rf " + run_dir).c_str());
}

}  // namespace

// ---------------------------------------------------------------------------------------------
// RSK-06: ARM authorization
// ---------------------------------------------------------------------------------------------
LLTS_TEST(ArmRequiresTokenAndOperator) {
    sup::CoreArmAuthority a(kTok);
    LLTS_EXPECT_NE(a.on_arm(sup::CmdSource::CTRL, arm_cmd(1, 0), kGood, 1) & risk::kUnlockBadAuth, 0U);
    LLTS_EXPECT_NE(a.on_arm(sup::CmdSource::CTRL, arm_cmd(2, kTok ^ 1U), kGood, 1) & risk::kUnlockBadAuth, 0U);
    LLTS_EXPECT_NE(a.on_arm(sup::CmdSource::CTRL, arm_cmd(3, kTok, 0), kGood, 1) & risk::kUnlockBadAuth, 0U);
    LLTS_EXPECT_FALSE(a.armed());
    LLTS_EXPECT_EQ(a.on_arm(sup::CmdSource::CTRL, arm_cmd(4, kTok), kGood, 1), 0U);
    LLTS_EXPECT_TRUE(a.armed());
}

LLTS_TEST(ArmRejectsReplayedOrOlderCommandId) {
    sup::CoreArmAuthority a(kTok);
    LLTS_EXPECT_EQ(a.on_arm(sup::CmdSource::SUPERVISOR, arm_cmd(10, kTok), kGood, 1), 0U);
    LLTS_EXPECT_TRUE(a.on_disarm(sup::CmdSource::SUPERVISOR, 11));
    LLTS_EXPECT_FALSE(a.armed());
    // the same ARM delivered again (duplicate / replay) must not re-open trading
    LLTS_EXPECT_NE(a.on_arm(sup::CmdSource::SUPERVISOR, arm_cmd(10, kTok), kGood, 1) & sup::kArmRejectReplayed, 0U);
    LLTS_EXPECT_NE(a.on_arm(sup::CmdSource::SUPERVISOR, arm_cmd(9, kTok), kGood, 1) & sup::kArmRejectReplayed, 0U);
    LLTS_EXPECT_FALSE(a.armed());
    // ids are versioned per command ring: ctrl's id space is independent of the supervisor's
    LLTS_EXPECT_EQ(a.on_arm(sup::CmdSource::CTRL, arm_cmd(5, kTok), kGood, 1), 0U);
    LLTS_EXPECT_TRUE(a.armed());
}

LLTS_TEST(ArmRefusedUnlessEverySafetyGateHolds) {
    struct Case {
        sup::ArmInputs in;
        uint32_t bit;
    };
    const Case cases[] = {
        {{.reconciled = false, .unknown_orders = 0, .md_synced = true, .oob_kill = false, .journal_clean = true},
         risk::kUnlockReconcileNotClean},
        {{.reconciled = true, .unknown_orders = 3, .md_synced = true, .oob_kill = false, .journal_clean = true},
         risk::kUnlockUnknownOrders},
        {{.reconciled = true, .unknown_orders = 0, .md_synced = false, .oob_kill = false, .journal_clean = true},
         risk::kUnlockMdInvalid},
        {{.reconciled = true, .unknown_orders = 0, .md_synced = true, .oob_kill = true, .journal_clean = true},
         sup::kArmRejectOobKill},
        {{.reconciled = true, .unknown_orders = 0, .md_synced = true, .oob_kill = false, .journal_clean = false},
         risk::kUnlockMidlogCorrupted},
    };
    uint64_t id = 1;
    for (const Case& c : cases) {
        sup::CoreArmAuthority a(kTok);
        const uint32_t m = a.on_arm(sup::CmdSource::CTRL, arm_cmd(id++, kTok), c.in, 1);
        LLTS_EXPECT_NE(m & c.bit, 0U);
        LLTS_EXPECT_FALSE(a.armed());
    }
}

LLTS_TEST(StrategyScopeArmNeedsTokenAndFreshId) {
    sup::CoreArmAuthority a(kTok);
    const auto st = protocol::ControlScope::STRATEGY;
    LLTS_EXPECT_NE(a.on_strategy_arm(sup::CmdSource::SUPERVISOR, arm_cmd(1, 7, 1, st)), 0U);
    LLTS_EXPECT_EQ(a.on_strategy_arm(sup::CmdSource::SUPERVISOR, arm_cmd(2, kTok, 1, st)), 0U);
    LLTS_EXPECT_NE(a.on_strategy_arm(sup::CmdSource::SUPERVISOR, arm_cmd(2, kTok, 1, st)), 0U);
}

// ---------------------------------------------------------------------------------------------
// ARC-06: a strategy's NodeControl mapping is read-only except its own ProcSlot page
// ---------------------------------------------------------------------------------------------
LLTS_TEST(StrategyMappingCannotWriteGateWords) {
    char name[32];
    std::snprintf(name, sizeof(name), "/l7%05x_ctl", static_cast<unsigned>(::getpid()) & 0xFFFFFU);
    ipc::ShmRegion owner;
    LLTS_REQUIRE(owner.create(name, sizeof(NodeControl), 0, false));
    auto* nc = new (owner.header()) NodeControl{};
    nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED));

    const std::size_t slot = sup::kSlotStrategy0 + 1;
    {
        sup::NodeControlMapping m;
        LLTS_REQUIRE(m.attach(name, slot));
        LLTS_EXPECT_TRUE(m.read_only());
        // reads see the live segment
        nc->stage.store(4);
        LLTS_EXPECT_EQ(m.get()->stage.load(), 4U);
        // the strategy's own slot page is writable and shared
        m.get()->procs[slot].heartbeat_ns.store(0xBEEF);
        LLTS_EXPECT_EQ(nc->procs[slot].heartbeat_ns.load(), 0xBEEFULL);
    }
    // Gate words and other processes' slots are not writable through the strategy mapping.
    auto target = [](NodeControl* c, int which) -> void* {
        switch (which) {
            case 0: return &c->trading_state;
            case 1: return &c->arm_request;
            case 2: return &c->oob_kill;
            default: return &c->procs[sup::kSlotCore].heartbeat_ns;  // another process's slot
        }
    };
    // 1) Kernel probe, no signal: read(2) into a read-only page fails with EFAULT. Works the same
    //    under every sanitizer (no crash path involved).
    {
        sup::NodeControlMapping m;
        LLTS_REQUIRE(m.attach(name, slot));
        // positive control: the same probe succeeds on the strategy's own (writable) slot
        {
            int fds[2];
            LLTS_REQUIRE(::pipe(fds) == 0);
            const uint64_t v = 0xCAFEULL;
            LLTS_REQUIRE(::write(fds[1], &v, sizeof(v)) == static_cast<ssize_t>(sizeof(v)));
            LLTS_EXPECT_EQ(::read(fds[0], &m.get()->procs[slot].heartbeat_ns, sizeof(v)), static_cast<ssize_t>(sizeof(v)));
            ::close(fds[0]);
            ::close(fds[1]);
            LLTS_EXPECT_EQ(nc->procs[slot].heartbeat_ns.load(), 0xCAFEULL);
        }
        for (int k = 0; k < 4; ++k) {
            int fds[2];
            LLTS_REQUIRE(::pipe(fds) == 0);
            const uint64_t pattern = 0x0101010101010101ULL;
            LLTS_REQUIRE(::write(fds[1], &pattern, sizeof(pattern)) == static_cast<ssize_t>(sizeof(pattern)));
            errno = 0;
            const ssize_t n = ::read(fds[0], target(m.get(), k), 4);
            const int err = errno;
            ::close(fds[0]);
            ::close(fds[1]);
            LLTS_EXPECT_EQ(n, ssize_t{-1});
            LLTS_EXPECT_EQ(err, EFAULT);
        }
    }
    // 2) A real store must fault (child process). Only without sanitizers: under TSan/ASan the
    //    runtime keeps SIGSEGV, and its report + abort -> macOS ReportCrash of a process with
    //    terabytes of shadow mappings stalled the test and starved the CI runner. Here the
    //    child catches the fault itself.
#if defined(__has_feature)
#if __has_feature(thread_sanitizer) || __has_feature(address_sanitizer)
#define LLTS_TEST_SANITIZED 1
#endif
#endif
#if !defined(LLTS_TEST_SANITIZED) && !defined(__SANITIZE_THREAD__) && !defined(__SANITIZE_ADDRESS__)
    static constexpr int kFaulted = 77;
    auto expect_fault = [&](int which) {
        const pid_t pid = ::fork();
        if (pid == 0) {
            if (const int devnull = ::open("/dev/null", O_WRONLY); devnull >= 0) {
                (void)::dup2(devnull, 2);
            }
            struct sigaction sa {};
            sa.sa_handler = [](int) { ::_exit(kFaulted); };
            sigemptyset(&sa.sa_mask);
            (void)::sigaction(SIGSEGV, &sa, nullptr);
            (void)::sigaction(SIGBUS, &sa, nullptr);
            sup::NodeControlMapping m;
            if (!m.attach(name, slot)) {
                ::_exit(3);
            }
            switch (which) {
                case 0:
                    m.get()->trading_state.store(static_cast<uint32_t>(sup::TradingState::ARMED));
                    break;
                case 1:
                    m.get()->arm_request.store(1);
                    break;
                case 2:
                    m.get()->oob_kill.store(0);
                    break;
                default:
                    m.get()->procs[sup::kSlotCore].heartbeat_ns.store(1);
                    break;
            }
            ::_exit(42);  // reached only if the write was allowed
        }
        int st = 0;
        LLTS_REQUIRE(::waitpid(pid, &st, 0) == pid);
        LLTS_EXPECT_TRUE((WIFEXITED(st) && WEXITSTATUS(st) == kFaulted) || WIFSIGNALED(st));
    };
    for (int k = 0; k < 4; ++k) {
        expect_fault(k);
    }
#endif
    LLTS_EXPECT_EQ(nc->trading_state.load(), static_cast<uint32_t>(sup::TradingState::LOCKED));
    LLTS_EXPECT_EQ(nc->arm_request.load(), 0U);
    LLTS_EXPECT_EQ(nc->procs[sup::kSlotCore].heartbeat_ns.load(), 0ULL);

    // trusted roles keep a read-write mapping
    sup::NodeControlMapping rw;
    LLTS_REQUIRE(rw.attach(name, sup::kMaxProcs));
    LLTS_EXPECT_FALSE(rw.read_only());
    rw.get()->quiesce.store(1);
    LLTS_EXPECT_EQ(nc->quiesce.load(), 1U);
    ipc::ShmRegion::unlink(name);
}

// ---------------------------------------------------------------------------------------------
// RSK-06 end to end: OOB kill closes both exit gates, and an authorized ARM through ctrl -> core
// cannot re-open them while oob_kill is set.
// ---------------------------------------------------------------------------------------------
LLTS_TEST(NodeOobKillIsStickyAndCoreCannotOverrideIt) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 50; }));

    // A gateway stamps the transitions of its gate. On a loaded host one of them can be so late that it
    // has not looked since the ARM: it would see no transition at all.
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->gate_arm_seen_ns[0].load() != 0 && n.nc->gate_arm_seen_ns[1].load() != 0;
    }));
    const uint64_t t0 = sup::xproc_now_ns();
    n.nc->oob_kill.store(1);
    LLTS_REQUIRE(wait_for(5'000, [&] {
        return n.nc->gate_lock_seen_ns[0].load() >= t0 && n.nc->gate_lock_seen_ns[1].load() >= t0;
    }));
    // ord-gw publishes its send counter every 10 ms: wait until sends made before the lock have
    // been published (a loaded / TSan host can delay a publication well past 20 ms).
    uint64_t sent_locked = n.sent();
    for (int stable = 0, i = 0; stable < 10 && i < 400; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        const uint64_t s = n.sent();
        stable = s == sent_locked ? stable + 1 : 0;
        sent_locked = s;
    }

    // ARM through ctrl (carries the real token): core must refuse it because of oob_kill.
    const uint64_t rejects = n.nc->arm_rejects.load();
    const uint64_t arms = n.nc->arm_count.load();
    n.nc->arm_request.store(1);
    LLTS_REQUIRE(wait_for(5'000, [&] { return n.nc->arm_rejects.load() > rejects; }));
    LLTS_EXPECT_NE(n.nc->last_arm_reject_mask.load() & sup::kArmRejectOobKill, 0U);
    LLTS_EXPECT_EQ(n.nc->arm_count.load(), arms);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    LLTS_EXPECT_EQ(n.sent(), sent_locked);  // gate stayed closed: not one NEW reached the wire
    LLTS_EXPECT_EQ(n.nc->oob_kill.load(), 1U);  // nobody but the operator cleared it

    // operator reset of the OOB word: trading resumes
    n.nc->oob_kill.store(0);
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.sent() > sent_locked + 10; }));
    LLTS_EXPECT_EQ(n.stop(), 0);
}

// ---------------------------------------------------------------------------------------------
// RSK-02 end to end: md-gw is the producer of FLAG_STALE. A restarted md-gw (book not yet valid)
// publishes FLAG_STALE snapshots until its snapshot resync; trading resumes afterwards.
// ---------------------------------------------------------------------------------------------
LLTS_TEST(NodeMdGwPublishesFlagStaleWhileBookInvalid) {
    Node n;
    LLTS_REQUIRE(n.boot(0x8U));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 50; }));
    const int32_t pid = n.nc->procs[sup::kSlotMdGw].pid.load();
    const uint32_t restarts = n.nc->procs[sup::kSlotMdGw].restarts.load();
    LLTS_REQUIRE(pid > 0);
    ::kill(pid, SIGKILL);
    LLTS_REQUIRE(wait_for(30'000, [&] {
        return n.nc->procs[sup::kSlotMdGw].restarts.load() > restarts && n.nc->md_synced.load() != 0;
    }));
    // the restarted md-gw started from an invalid book: at least one FLAG_STALE snapshot
    LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return n.nc->md_stale_published.load() > 0; }));
    const uint64_t sent = n.sent();
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.sent() > sent + 10; }));
    std::printf("  md-gw restart: FLAG_STALE snapshots=%llu core stale-md rejects=%llu\n",
                static_cast<unsigned long long>(n.nc->md_stale_published.load()),
                static_cast<unsigned long long>(n.nc->core_stale_md_rejects.load()));
    LLTS_EXPECT_EQ(n.stop(), 0);
}

// ---------------------------------------------------------------------------------------------
// RSK-03 / SUP-03 end to end: a restarted core starts with every replayed live order UNKNOWN
// (core_unknown_orders is a real count, no longer hard-wired to 0) and ARM only lands after
// reconciliation brought it back to 0.
// ---------------------------------------------------------------------------------------------
LLTS_TEST(NodeCoreRestartReplayedOrdersUnknownUntilReconciled) {
    Node n;
    LLTS_REQUIRE(n.boot(0x9U));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 100; }));
    // Kill the primary core while it holds live orders. The live-order counter is published
    // periodically, so the core may hold none at the exact instant of the kill (nothing to
    // replay as UNKNOWN): then the cycle is repeated, up to three kills.
    uint64_t replay_unknown = 0;
    for (int attempt = 0; attempt < 3 && replay_unknown == 0; ++attempt) {
        const uint64_t arms = n.nc->arm_count.load();
        const uint64_t takeovers = n.nc->ha_takeovers.load();
        const uint64_t restarts = n.nc->crashes_handled.load();
        LLTS_REQUIRE(wait_for(10'000, [&] {
            return n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load() > 2;
        }));
        ::kill(n.nc->ha_primary_pid.load(), SIGKILL);
        uint64_t max_unknown = 0;
        bool unknown_when_armed = false;
        const bool rearmed = wait_for(30'000, [&] {
            const uint64_t u = n.nc->core_unknown_orders.load();
            max_unknown = u > max_unknown ? u : max_unknown;
            if (n.nc->arm_count.load() > arms) {
                unknown_when_armed = unknown_when_armed || u != 0;
                return n.nc->crashes_handled.load() > restarts || n.nc->ha_takeovers.load() > takeovers;
            }
            return false;
        });
        LLTS_REQUIRE(rearmed);
        replay_unknown = n.nc->core_replay_unknown.load();
        std::printf("  core restart %d: UNKNOWN after replay=%llu (max observed %llu), now=%llu\n", attempt + 1,
                    static_cast<unsigned long long>(replay_unknown), static_cast<unsigned long long>(max_unknown),
                    static_cast<unsigned long long>(n.nc->core_unknown_orders.load()));
        LLTS_EXPECT_FALSE(unknown_when_armed);
        // The next kill needs a warm standby again.
        LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->ha_standby_warm.load() == 1; }));
    }
    LLTS_EXPECT_GT(replay_unknown, 0ULL);  // live orders were replayed as UNKNOWN
    LLTS_EXPECT_EQ(n.nc->core_unknown_orders.load(), 0ULL);
    LLTS_EXPECT_EQ(n.stop(), 0);
}

// SUP-03: while journald is stopped and the WAL ring tap left by the previous core is undrained,
// the restarted core restores the full prefix (disk + retained ring tail) and stays safely locked
// (CANCEL_ONLY / never ARMED) until journald is replaced, drains the tap, and venues reconcile.
LLTS_TEST(NodeStage2FailsWhileJournalTapNotDrained) {
    Node n;
    LLTS_REQUIRE(n.boot(0xAU));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 50; }));
    const int32_t jpid = n.nc->procs[sup::kSlotJournald].pid.load();
    LLTS_REQUIRE(jpid > 0);
    const uint32_t core_restarts = n.nc->procs[sup::kSlotCore].restarts.load();
    ::kill(jpid, SIGSTOP);  // journald stops consuming the tap; >500ms triggers WAL stale CANCEL_ONLY, 2s watchdog kills it
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    ::kill(n.nc->procs[sup::kSlotCore].pid.load(), SIGKILL);
    bool armed_while_undrained = false;
    // Wait until journald is detected as hung and replaced; meanwhile core must NOT re-arm while
    // journald is stopped / tap is undrained.
    const bool hung_handled = wait_for(30'000, [&] {
        armed_while_undrained = armed_while_undrained ||
                                (n.nc->procs[sup::kSlotCore].restarts.load() > core_restarts &&
                                 n.nc->hangs_detected.load() == 0 && n.armed());
        return n.nc->hangs_detected.load() > 0 && n.nc->procs[sup::kSlotCore].restarts.load() > core_restarts;
    });
    LLTS_EXPECT_TRUE(hung_handled);
    LLTS_EXPECT_FALSE(armed_while_undrained);
    // Once journald is restarted and drains the tap, core reconciles and re-arms cleanly.
    LLTS_EXPECT_TRUE(wait_for(30'000, [&] { return n.nc->journal_lag.load() == 0 && n.armed(); }));
    const uint64_t sent = n.sent();
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.sent() > sent + 10; }));
    LLTS_EXPECT_EQ(n.stop(), 0);
}

// ---------------------------------------------------------------------------------------------
// GW-02: ord-gw never sends an order it cannot record in its SHM view
// ---------------------------------------------------------------------------------------------
LLTS_TEST(GwViewFullRejectsInsteadOfSendingUntracked) {
    auto view = std::make_unique<sup::GwOrderView>();
    auto order = [](uint64_t id) {
        protocol::OrderIntent o{};
        o.client_order_id = id;
        o.price_ticks = 100;
        o.qty = 2;
        o.instrument_id = 1;
        o.side = static_cast<uint8_t>(protocol::Side::BUY);
        o.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
        return o;
    };
    LLTS_EXPECT_TRUE(sup::gw_admit_new(*view, order(1), true) == sup::GwAdmit::SEND);
    LLTS_EXPECT_TRUE(sup::gw_admit_new(*view, order(1), true) == sup::GwAdmit::REJECT_DUPLICATE);
    LLTS_EXPECT_TRUE(sup::gw_admit_new(*view, order(2), false) == sup::GwAdmit::REJECT_LOCKED);
    LLTS_REQUIRE(view->find(2) != nullptr);
    LLTS_EXPECT_EQ(view->find(2)->status, static_cast<uint8_t>(protocol::OrderStatus::REJECTED));
    // fill the table to capacity
    for (uint64_t id = 3; id <= sup::kGwOrderCap; ++id) {
        LLTS_REQUIRE(sup::gw_admit_new(*view, order(id), true) == sup::GwAdmit::SEND);
    }
    // full: the next NEW is rejected, never sent untracked (previously: sent, not in the view)
    LLTS_EXPECT_TRUE(sup::gw_admit_new(*view, order(sup::kGwOrderCap + 1), true) == sup::GwAdmit::REJECT_CAPACITY);
    LLTS_EXPECT_TRUE(view->find(sup::kGwOrderCap + 1) == nullptr);
    // duplicates of tracked orders are still detected when full
    LLTS_EXPECT_TRUE(sup::gw_admit_new(*view, order(7), true) == sup::GwAdmit::REJECT_DUPLICATE);
    // retiring one terminal entry from a 100% full table must terminate, keep every other
    // entry reachable, and free room again
    LLTS_EXPECT_TRUE(view->erase(2));
    LLTS_EXPECT_TRUE(view->find(2) == nullptr);
    LLTS_EXPECT_TRUE(view->find(1) != nullptr);
    LLTS_EXPECT_TRUE(view->find(sup::kGwOrderCap) != nullptr);
    LLTS_EXPECT_TRUE(sup::gw_admit_new(*view, order(sup::kGwOrderCap + 1), true) == sup::GwAdmit::SEND);
    LLTS_EXPECT_TRUE(view->find(sup::kGwOrderCap + 1) != nullptr);
}

// ---------------------------------------------------------------------------------------------
// ARC-04: hot roles arm AllocationGuard after ARM and stay at 0 dynamic allocations even
// across online reconciliation (ord-gw restart) and snapshot recovery (md-gw restart).
// ---------------------------------------------------------------------------------------------
LLTS_TEST(NodeHotRolesZeroAllocAfterArm) {
    Node n;
    n.log_path = "/tmp/llts-safety-alloc-" + std::to_string(::getpid()) + ".log";
    LLTS_REQUIRE(n.boot(0xBU));
    // Wait until every hot role has armed its AllocationGuard and processed some live flow.
    const std::size_t hot_slots[] = {sup::kSlotMdGw, sup::kSlotOrdGw0, sup::kSlotOrdGw1,
                                     sup::kSlotCore, sup::kSlotStrategy0, sup::kSlotStrategy0 + 1};
    LLTS_REQUIRE(wait_for(20'000, [&] {
        for (std::size_t s : hot_slots) {
            if (n.nc->procs[s].alloc_guard_armed.load(std::memory_order_acquire) == 0) {
                return false;
            }
        }
        return n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreAccepted].load() >= 10;
    }));
    // Trigger online reconciliation while core is ARMED (previously allocated Recon map/vector).
    const uint64_t recon_before = n.nc->core_recon_runs.load(std::memory_order_relaxed);
    const pid_t gw0_pid = n.nc->procs[sup::kSlotOrdGw0].pid.load(std::memory_order_acquire);
    LLTS_REQUIRE(gw0_pid > 0);
    ::kill(gw0_pid, SIGKILL);
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->core_recon_runs.load(std::memory_order_relaxed) > recon_before; }));
    // Wait for restarted ord-gw0 to also arm its AllocationGuard.
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->procs[sup::kSlotOrdGw0].pid.load(std::memory_order_acquire) != gw0_pid &&
               n.nc->procs[sup::kSlotOrdGw0].alloc_guard_armed.load(std::memory_order_acquire) != 0;
    }));
    // Also trigger a snapshot recovery on md-gw while ARMED (previously allocated snapshot vectors).
    const uint64_t snaps_before = n.nc->md_snapshots.load(std::memory_order_relaxed);
    const pid_t md_pid = n.nc->procs[sup::kSlotMdGw].pid.load(std::memory_order_acquire);
    LLTS_REQUIRE(md_pid > 0);
    ::kill(md_pid, SIGKILL);
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->procs[sup::kSlotMdGw].pid.load(std::memory_order_acquire) != md_pid &&
               n.nc->md_snapshots.load(std::memory_order_relaxed) > snaps_before &&
               n.nc->procs[sup::kSlotMdGw].alloc_guard_armed.load(std::memory_order_acquire) != 0;
    }));
    // Live traffic after recovery with the guard armed in every hot role, then verify zero allocs.
    // On a starved sanitizer runner the watchdog may restart a strategy and the hot standby may
    // fence and replace the core meanwhile: a restarted role arms its guard again shortly after it
    // is back, and the core to check is the current primary (a warm standby does not arm one).
    const uint64_t acc_after = n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreAccepted].load();
    const auto current = [&](std::size_t s) -> const sup::ProcSlot& {
        return n.nc->procs[s == sup::kSlotCore ? n.nc->ha_primary_slot.load(std::memory_order_acquire) : s];
    };
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] {
        for (std::size_t s : hot_slots) {
            if (current(s).alloc_guard_armed.load(std::memory_order_acquire) != 1U) {
                return false;
            }
        }
        return n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreAccepted].load() >= acc_after + 10;
    }));
    for (std::size_t s : hot_slots) {
        LLTS_EXPECT_EQ(current(s).hot_allocs.load(std::memory_order_relaxed), 0ULL);
    }
    // Only the 2 injected crashes (ord-gw0 + md-gw), plus one per watchdog hang-kill and one per
    // core fenced by the standby.
    LLTS_EXPECT_TRUE(wait_for(5'000, [&] {
        return n.nc->crashes_handled.load(std::memory_order_relaxed) ==
               2ULL + n.nc->hangs_detected.load(std::memory_order_relaxed) +
                   n.nc->ha_takeovers.load(std::memory_order_relaxed);
    }));
    LLTS_EXPECT_EQ(n.stop(), 0);
    // All of them are SIGKILLs. AllocationGuard aborts (SIGABRT), and an aborted core is replaced
    // by the standby too, so the counters alone would not tell the two apart.
    std::ifstream log(n.log_path);
    int crashes = 0, by_sigkill = 0;
    for (std::string line; std::getline(log, line);) {
        if (line.find("CRASH ") != std::string::npos) {
            ++crashes;
            by_sigkill += line.find(", signal 9)") != std::string::npos ? 1 : 0;
        }
    }
    LLTS_EXPECT_GE(crashes, 2);
    LLTS_EXPECT_EQ(by_sigkill, crashes);
    (void)std::remove(n.log_path.c_str());
}

// ---------------------------------------------------------------------------------------------
// SUP-01(1): if the supervisor dies abruptly (SIGKILL), workers detect supervisor loss,
// self-LOCK the exit gate (oob_kill=1, trading_state=LOCKED), and exit instead of running
// orphaned on unlinked SHM.
// ---------------------------------------------------------------------------------------------
LLTS_TEST(NodeWorkersSelfLockAndExitWhenSupervisorDies) {
    Node n;
    LLTS_REQUIRE(n.boot(0xCU));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 10; }));
    // Group C decision 4: die while orders are resting at the venues, so the orphan shutdown has
    // something to cancel.
    LLTS_REQUIRE(wait_for(10'000, [&] {
        return n.nc->venue_live_client_orders[0].load() + n.nc->venue_live_client_orders[1].load() > 0 &&
               n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load() > 0;
    }));

    std::array<pid_t, sup::kNumSlots> wpids{};
    for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
        wpids[s] = n.nc->procs[s].pid.load(std::memory_order_acquire);
        LLTS_REQUIRE(wpids[s] > 0);
    }
    const pid_t sup_pid = n.sup;
    LLTS_REQUIRE(sup_pid > 0);
    // Kill ONLY the supervisor process by its exact PID.
    ::kill(sup_pid, SIGKILL);
    int st = 0;
    LLTS_REQUIRE(::waitpid(sup_pid, &st, 0) == sup_pid);
    n.sup = -1;

    // Workers must detect supervisor death, self-LOCK (oob_kill=1, TRADING=LOCKED), and all exit.
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] {
        if (n.nc->oob_kill.load(std::memory_order_acquire) == 0 ||
            n.nc->trading_state.load(std::memory_order_acquire) != static_cast<uint32_t>(sup::TradingState::LOCKED) ||
            n.nc->supervisor_dead_detected.load(std::memory_order_relaxed) == 0) {
            return false;
        }
        for (pid_t p : wpids) {
            if (::kill(p, 0) == 0 || errno != ESRCH) {
                return false;
            }
        }
        return true;
    }));
    LLTS_EXPECT_EQ(n.nc->oob_kill.load(std::memory_order_acquire), 1U);
    LLTS_EXPECT_EQ(n.nc->trading_state.load(std::memory_order_acquire),
                   static_cast<uint32_t>(sup::TradingState::LOCKED));
    LLTS_EXPECT_GT(n.nc->supervisor_dead_detected.load(std::memory_order_relaxed), 0ULL);
    // Orderly wind-down without a supervisor: core cancelled everything and left flat, the venue
    // holds nothing, the journal is durable, and the capture replays end to end.
    LLTS_EXPECT_EQ(n.nc->orphan_shutdown.load(), 1U);
    LLTS_EXPECT_EQ(n.nc->orphan_core_flat.load(), 1U);
    LLTS_EXPECT_EQ(n.nc->orphan_core_live_at_exit.load(), 0ULL);
    LLTS_EXPECT_EQ(n.nc->venue_live_client_orders[0].load() + n.nc->venue_live_client_orders[1].load(), 0ULL);
    LLTS_EXPECT_EQ(n.nc->core_position.load(), n.nc->venue_net_fill[0].load() + n.nc->venue_net_fill[1].load());
    LLTS_EXPECT_EQ(n.nc->journal_done.load(), 1U);
    for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
        if (sup::kSlotSpecs[s].role != sup::Role::STRATEGY) {  // strategies map NodeControl read-only
            LLTS_EXPECT_EQ(n.nc->orphan_role_exited[s].load(), 1U);
        }
    }
    std::printf("  orphan shutdown: core live at exit=%llu, venue live=%llu, core pos=%lld venue net=%lld\n",
                static_cast<unsigned long long>(n.nc->orphan_core_live_at_exit.load()),
                static_cast<unsigned long long>(n.nc->venue_live_client_orders[0].load() +
                                                n.nc->venue_live_client_orders[1].load()),
                static_cast<long long>(n.nc->core_position.load()),
                static_cast<long long>(n.nc->venue_net_fill[0].load() + n.nc->venue_net_fill[1].load()));
    const pid_t rp = test::spawn_exe(LLTS_NODE_PATH, {"replay", n.run_dir + "/capture-1"});
    LLTS_REQUIRE(rp > 0);
    LLTS_EXPECT_EQ(test::wait_exit(rp), 0);

    // Clean up any leftover SHM segments for this test tag (supervisor was SIGKILL'd).
    cleanup_shm(0xCU, n.run_dir);
}

// Group C decision 4: a hung supervisor (SIGSTOP: alive but silent past the 2 s leash) is handled
// like a crash - same orderly wind-down, and the node never resumes under it (no reattach).
LLTS_TEST(NodeHungSupervisorWindsDownLikeACrash) {
    Node n;
    LLTS_REQUIRE(n.boot(0xDU));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 10; }));
    ::kill(n.sup, SIGSTOP);
    // Workers are children of the stopped supervisor (zombies until it is reaped), so the per-role
    // exit marks are the observable signal. Strategies map NodeControl read-only: no mark.
    LLTS_EXPECT_TRUE(wait_for(15'000, [&] {
        for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
            if (sup::kSlotSpecs[s].role != sup::Role::STRATEGY && n.nc->orphan_role_exited[s].load() == 0) {
                return false;
            }
        }
        return true;
    }));
    LLTS_EXPECT_EQ(n.nc->orphan_shutdown.load(), 1U);
    LLTS_EXPECT_EQ(n.nc->oob_kill.load(), 1U);
    LLTS_EXPECT_EQ(n.nc->orphan_core_flat.load(), 1U);
    LLTS_EXPECT_EQ(n.nc->venue_live_client_orders[0].load() + n.nc->venue_live_client_orders[1].load(), 0ULL);
    LLTS_EXPECT_EQ(n.nc->journal_done.load(), 1U);
    const pid_t rp = test::spawn_exe(LLTS_NODE_PATH, {"replay", n.run_dir + "/capture-1"});
    LLTS_REQUIRE(rp > 0);
    LLTS_EXPECT_EQ(test::wait_exit(rp), 0);
    // Release the stopped supervisor: it must not bring anything back.
    ::kill(n.sup, SIGKILL);
    ::kill(n.sup, SIGCONT);
    int st = 0;
    (void)::waitpid(n.sup, &st, 0);
    n.sup = -1;
    cleanup_shm(0xDU, n.run_dir);
}

// ---------------------------------------------------------------------------------------------
// GW-01 (Group C decision 3): three-way reconciliation against the venue's open orders.
//   * 3 NEWs recorded in ord-gw's view but never sent (crash between view write and wire): the
//     old two-way check trusted the view and kept them live; the venue does not know them, so
//     core now closes them as ghosts.
//   * 2 resting orders entered at the venue outside every gateway session: not in the view, so
//     the old check never saw them; core now adopts and cancels them (orphans).
//   * The drop copy reaches core alongside the gateway; every fill is applied exactly once.
// ---------------------------------------------------------------------------------------------
LLTS_TEST(NodeThreeWayReconciliationUsesVenueOpenOrders) {
    Node n;
    LLTS_REQUIRE(n.boot(0xBU));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 50; }));
    const uint64_t ghosts0 = n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReconGhosts].load();
    const uint64_t orphans0 = n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReconOrphans].load();
    n.nc->fault_gw_unsent_news[0].store(3);
    n.nc->fault_sim_foreign_orders[0].store(2);
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->fault_gw_unsent_news[0].load() == 0 && n.nc->fault_sim_foreign_orders[0].load() == 0;
    }));
    // Reconcile venue 0: restart its gateway (session re-established -> core reconciles venue 0).
    const uint32_t restarts = n.nc->procs[sup::kSlotOrdGw0].restarts.load();
    ::kill(n.nc->procs[sup::kSlotOrdGw0].pid.load(), SIGKILL);
    LLTS_REQUIRE(wait_for(30'000, [&] {
        return n.nc->procs[sup::kSlotOrdGw0].restarts.load() > restarts && n.nc->gw_recon_view_only[0].load() >= 3 &&
               n.nc->gw_recon_venue_only[0].load() >= 2;
    }));
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] {
        return n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReconGhosts].load() >= ghosts0 + 3 &&
               n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReconOrphans].load() >= orphans0 + 2;
    }));
    // Trading resumes after the reconciliation.
    LLTS_EXPECT_TRUE(wait_for(30'000, [&] { return n.armed(); }));
    const uint64_t sent = n.sent();
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.sent() > sent + 10; }));
    std::printf("  three-way: queries=%llu venue rows=%llu view-only=%llu venue-only=%llu ghosts=%llu orphans=%llu | "
                "drop copy published=%llu applied-first=%llu already-seen=%llu deferred=%llu overflow=%llu | "
                "leaves breaks=%llu\n",
                static_cast<unsigned long long>(n.nc->gw_recon_queries[0].load() + n.nc->gw_recon_queries[1].load()),
                static_cast<unsigned long long>(n.nc->gw_recon_venue_rows[0].load()),
                static_cast<unsigned long long>(n.nc->gw_recon_view_only[0].load()),
                static_cast<unsigned long long>(n.nc->gw_recon_venue_only[0].load()),
                static_cast<unsigned long long>(n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReconGhosts].load()),
                static_cast<unsigned long long>(n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReconOrphans].load()),
                static_cast<unsigned long long>(n.nc->sim_dropcopy_published[0].load() + n.nc->sim_dropcopy_published[1].load()),
                static_cast<unsigned long long>(n.nc->core_dropcopy_applied.load()),
                static_cast<unsigned long long>(n.nc->core_dropcopy_seen.load()),
                static_cast<unsigned long long>(n.nc->core_dropcopy_deferred.load()),
                static_cast<unsigned long long>(n.nc->sim_dropcopy_overflow[0].load() + n.nc->sim_dropcopy_overflow[1].load()),
                static_cast<unsigned long long>(n.nc->core_recon_leaves_breaks.load()));
    LLTS_EXPECT_GT(n.nc->sim_dropcopy_published[0].load() + n.nc->sim_dropcopy_published[1].load(), 0ULL);
    LLTS_EXPECT_GT(n.nc->core_dropcopy_applied.load() + n.nc->core_dropcopy_seen.load(), 0ULL);
    LLTS_EXPECT_EQ(n.nc->core_recon_leaves_breaks.load(), 0ULL);
    LLTS_EXPECT_EQ(n.nc->core_unknown_orders.load(), 0ULL);
    LLTS_EXPECT_EQ(n.stop(), 0);
}

// An order that times out while a reconciliation of its venue is still running is not part of that one
// (it was sent behind the request): it gets the next one.
LLTS_TEST(NodeReconcilesOrdersThatTimeOutDuringAReconciliation) {
    Node n;
    LLTS_REQUIRE(n.boot(0x8U, {"--max-order-age-us", "0"}));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 50; }));
    const uint64_t queries = n.nc->gw_recon_queries[0].load();
    // The venue does not answer the open-order query for longer than the ack timeout (5 s). Orders sent
    // meanwhile wait behind the request in the ring. The first of them never reaches the venue, nor do
    // the cancels, whose refusal would settle it.
    n.nc->fault_sim_mute_queries_ms[0].store(7'000);
    n.nc->session_drops[0].fetch_add(1);  // core reconciles venue 0
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->gw_recon_queries[0].load() > queries; }));
    n.nc->fault_gw_unsent_news[0].store(1);
    n.nc->fault_gw_lost_cancels[0].store(UINT32_MAX);
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.nc->core_unknown_orders.load() > 0; }));
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.nc->fault_gw_unsent_news[0].load() == 0; }));
    std::this_thread::sleep_for(std::chrono::milliseconds(200));  // the rest of the ring
    n.nc->fault_gw_lost_cancels[0].store(0);
    LLTS_EXPECT_TRUE(wait_for(15'000, [&] { return n.nc->core_unknown_orders.load() == 0; }));
    const uint64_t sent = n.sent();
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.sent() > sent + 10; }));
    LLTS_EXPECT_EQ(n.stop(), 0);
}

// ---------------------------------------------------------------------------------------------
// SUP-04 (Group C decision 5): hot-standby core with fencing epochs, journald replication and
// snapshots.
// ---------------------------------------------------------------------------------------------
namespace {
std::size_t primary_slot(const NodeControl* nc) { return nc->ha_primary_slot.load(); }
// Shut down, replay the capture, clean up. Returns the replay exit code.
int stop_and_replay(Node& n) {
    if (n.sup > 0) {
        n.nc->shutdown.store(1);
        LLTS_EXPECT_EQ(test::wait_exit(n.sup), 0);
        n.sup = -1;
    }
    const pid_t rp = test::spawn_exe(LLTS_NODE_PATH, {"replay", n.run_dir + "/capture-1"});
    const int rc = rp > 0 ? test::wait_exit(rp) : -1;
    (void)std::system(("rm -rf " + n.run_dir).c_str());
    return rc;
}
}  // namespace

// ---------------------------------------------------------------------------------------------
// Orders that never reached the venue (recorded by ord-gw, lost before the wire), then canceled: the
// venue answers "unknown order". That refusal alone proves nothing, but the core must not keep such an
// order, and the exposure it reserves, until something else happens to start a reconciliation.
// ---------------------------------------------------------------------------------------------
namespace {
void settle_orders_the_venue_never_got(bool lose_sessions) {
    Node n;
    LLTS_REQUIRE(n.boot(lose_sessions ? 0x8U : 0x7U));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 50; }));
    const auto live = [&] { return n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load(); };
    uint64_t runs0 = n.nc->core_recon_runs.load();
    n.nc->fault_gw_unsent_news[0].store(4);
    n.nc->fault_gw_unsent_news[1].store(4);
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->fault_gw_unsent_news[0].load() + n.nc->fault_gw_unsent_news[1].load() == 0;
    }));
    n.nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED));
    n.nc->quiesce.store(1);
    const auto t0 = std::chrono::steady_clock::now();
    if (lose_sessions) {  // while the core waits for what ended those orders
        LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return n.nc->core_doubted_cancels.load() >= 2; }));
        runs0 = n.nc->core_recon_runs.load();
        n.nc->fault_sim_end_session[0].store(1);
        n.nc->fault_sim_end_session[1].store(1);
        LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return n.nc->core_session_recons.load() == 2; }));
    }
    const bool settled = wait_for(15'000, [&] {
        return live() == 0 && n.nc->core_pending_buy.load() == 0 && n.nc->core_pending_sell.load() == 0;
    });
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0);
    std::printf("  settled=%d after %lld ms, live %llu, pending buy %lld sell %lld, reconciliations %llu, position %lld, "
                "at the venues %lld\n",
                settled ? 1 : 0, static_cast<long long>(ms.count()), static_cast<unsigned long long>(live()),
                static_cast<long long>(n.nc->core_pending_buy.load()), static_cast<long long>(n.nc->core_pending_sell.load()),
                static_cast<unsigned long long>(n.nc->core_recon_runs.load() - runs0),
                static_cast<long long>(n.nc->core_position.load()),
                static_cast<long long>(n.nc->venue_net_fill[0].load() + n.nc->venue_net_fill[1].load()));
    LLTS_EXPECT_TRUE(settled);
    LLTS_EXPECT_EQ(n.nc->core_position.load(), n.nc->venue_net_fill[0].load() + n.nc->venue_net_fill[1].load());
    if (lose_sessions) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1'500));  // longer than any wait of the core
        LLTS_EXPECT_EQ(n.nc->core_recon_runs.load() - runs0, 2ULL);     // one per session, none for the cancels
        LLTS_EXPECT_EQ(n.nc->session_drops[0].load() + n.nc->session_drops[1].load(), 2ULL);
    }
    LLTS_EXPECT_EQ(stop_and_replay(n), 0);
}
}  // namespace

LLTS_TEST(NodeSettlesCanceledOrdersTheVenueNeverGot) { settle_orders_the_venue_never_got(false); }
LLTS_TEST(NodeSettlesThemWithOneReconciliationWhenTheSessionsAreLost) { settle_orders_the_venue_never_got(true); }

// After an emergency stop no strategy sends anything (the exit gate is closed), and that is when the
// cancels matter. Here an order never reached the venue and its cancel is lost as well: nobody will ever
// answer, so the core has to notice by itself.
LLTS_TEST(NodeLostCancelsAreNoticedAfterAnEmergencyStop) {
    Node n;
    LLTS_REQUIRE(n.boot(0x6U));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 50; }));
    auto& core_live = n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders];
    n.nc->fault_gw_lost_cancels[0].store(UINT32_MAX);
    n.nc->fault_gw_unsent_news[0].store(1);
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->fault_gw_unsent_news[0].load() == 0; }));
    const pid_t cli = test::spawn_exe(LLTS_NODE_PATH, {"ctl", n.tag_hex, "estop", "--timeout-ms", "15000"});
    LLTS_EXPECT_EQ(cli > 0 ? test::wait_exit(cli) : -1, 0);
    std::this_thread::sleep_for(std::chrono::seconds(1));
    n.nc->fault_gw_lost_cancels[0].store(0);
    LLTS_EXPECT_GT(core_live.load(), 0U);
    LLTS_EXPECT_TRUE(wait_for(15'000, [&] { return core_live.load() == 0; }));
    LLTS_EXPECT_EQ(n.nc->core_unknown_orders.load(), 0ULL);
    std::this_thread::sleep_for(std::chrono::seconds(1));  // nothing is open any more

    n.nc->shutdown.store(1);
    LLTS_EXPECT_EQ(test::wait_exit(n.sup), 0);
    n.sup = -1;
    // One input per moment at which something was overdue, none while nothing is.
    std::size_t clocks = 0;
    (void)persistence::MmapSegmentedJournal::scan_directory(
        n.run_dir + "/capture-1/journal",
        [&](uint64_t, uint64_t, persistence::SegmentedRecordKind kind, const uint8_t* p, uint16_t len) {
            core::CoreInput in{};
            if (kind == persistence::SegmentedRecordKind::STRATEGY_INPUT && len == sizeof(in)) {
                std::memcpy(&in, p, len);
                clocks += in.ring == core::kClockRing ? 1U : 0U;
            }
        });
    std::printf("  %zu clock inputs\n", clocks);
    if (n.nc->crashes_handled.load() == 0) {  // a process restarted by the watchdog brings a reconciliation too
        LLTS_EXPECT_GE(clocks, 1U);
    }
    LLTS_EXPECT_LE(clocks, 10U);
    LLTS_EXPECT_EQ(stop_and_replay(n), 0);
}

// ---------------------------------------------------------------------------------------------
// The venue has more far price levels than the L3 book can hold. md-gw used to leave the orders out
// and go on publishing the book as valid. Now it is stale (no new orders) for as long as the venue's
// book does not fit, and recovers by itself through the snapshot path afterwards.
// ---------------------------------------------------------------------------------------------
LLTS_TEST(NodeMdGwDoesNotPublishABookThatMissesOrders) {
    Node n;
    LLTS_REQUIRE(n.boot(0xDU));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 50; }));
    LLTS_EXPECT_EQ(n.nc->md_orders_left_out.load(), 0ULL);
    n.nc->fault_sim_far_levels.store(400);
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->md_snapshots_not_fitting.load() >= 3; }));
    LLTS_EXPECT_GT(n.nc->md_orders_left_out.load(), 0ULL);
    // (md_incomplete_books is not checked: on a slow machine the orders can arrive while md-gw rebuilds
    // the book after an ordinary gap, and then no valid book lost one. The unit tests count it.)
    LLTS_EXPECT_EQ(n.nc->md_synced.load(), 0U);
    // No order is accepted meanwhile. The core publishes its counters once per ms, a starved one later:
    // first let it finish a loop that began after the book was stale. A core that hangs is replaced by
    // the standby, which then publishes what the old one had not: look again in that case.
    const auto core_beat = [&] { return n.nc->procs[n.nc->ha_primary_slot.load()].heartbeat_ns.load(); };
    const auto accepted = [&] {
        return n.nc->core_strategy_accepted[0].load() + n.nc->core_strategy_accepted[1].load();
    };
    bool looked = false;
    for (int i = 0; i < 10 && !looked; ++i) {
        const uint64_t takeovers = n.nc->ha_takeovers.load();
        const uint64_t t = sup::xproc_now_ns() + 5'000'000;
        LLTS_REQUIRE(wait_for(20'000, [&] { return core_beat() > t; }));
        const uint64_t beat = core_beat();
        LLTS_REQUIRE(wait_for(20'000, [&] { return core_beat() > beat; }));
        const uint64_t before = accepted();
        const uint64_t stale = n.nc->md_stale_published.load();
        const uint64_t asked = n.nc->md_snapshots_not_fitting.load();
        std::this_thread::sleep_for(std::chrono::milliseconds(1'000));
        const uint64_t after = accepted();
        LLTS_EXPECT_GT(n.nc->md_stale_published.load(), stale);
        LLTS_EXPECT_LE(n.nc->md_snapshots_not_fitting.load(), asked + 6);  // paced, not in a loop
        if (n.nc->ha_takeovers.load() == takeovers) {
            LLTS_EXPECT_EQ(after, before);
            looked = true;
        }
    }
    LLTS_EXPECT_TRUE(looked);

    n.nc->fault_sim_far_levels.store(UINT32_MAX);
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->md_synced.load() != 0; }));
    const uint64_t sent = n.sent();
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.sent() > sent + 10; }));
    std::printf("  far levels: orders left out=%llu books=%llu snapshots not fitting=%llu stale published=%llu\n",
                static_cast<unsigned long long>(n.nc->md_orders_left_out.load()),
                static_cast<unsigned long long>(n.nc->md_incomplete_books.load()),
                static_cast<unsigned long long>(n.nc->md_snapshots_not_fitting.load()),
                static_cast<unsigned long long>(n.nc->md_stale_published.load()));
    LLTS_EXPECT_EQ(stop_and_replay(n), 0);  // the capture holds the raw feed: replay leaves out the same orders
}

LLTS_TEST(NodeHotStandbyTakesOverWithANewFencingEpoch) {
    Node n;
    LLTS_REQUIRE(n.boot(0xEU, {"--snapshot-every", "2000"}));
    LLTS_EXPECT_EQ(n.nc->ha.fencing_epoch.load(), 1ULL);
    LLTS_EXPECT_EQ(primary_slot(n.nc), sup::kSlotCore);
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 50 && n.nc->snapshots_written.load() > 0; }));
    LLTS_EXPECT_EQ(n.nc->ha_standby_warm.load(), 1U);

    // 1. The standby dies: trading is untouched; the restarted standby starts from a snapshot.
    const uint32_t sb_restarts = n.nc->procs[sup::kSlotCoreStandby].restarts.load();
    ::kill(n.nc->procs[sup::kSlotCoreStandby].pid.load(), SIGKILL);
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->procs[sup::kSlotCoreStandby].restarts.load() > sb_restarts &&
               n.nc->procs[sup::kSlotCoreStandby].state.load() == static_cast<uint32_t>(sup::ProcState::READY);
    }));
    LLTS_EXPECT_TRUE(n.armed());
    LLTS_EXPECT_GT(n.nc->snapshot_loaded_seq.load(), 0ULL);
    LLTS_EXPECT_EQ(n.nc->ha.fencing_epoch.load(), 1ULL);

    // 2. The primary dies: the standby takes epoch 2, binds the rings after the supervisor fenced
    // them, reconciles and trading resumes.
    const pid_t p1 = n.nc->procs[sup::kSlotCore].pid.load();
    ::kill(p1, SIGKILL);
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->ha_takeovers.load() == 1 && n.nc->ha.fencing_epoch.load() == 2 && n.nc->ha_primary_pid.load() > 0 &&
               n.nc->ha_primary_pid.load() != p1 && n.nc->core_reconciled.load() != 0;
    }));
    // Normally the warm standby slot wins; the respawned kSlotCore (snapshot + disk) may win the CAS.
    std::printf("  takeover 1 won by core slot %zu\n", primary_slot(n.nc));
    LLTS_EXPECT_EQ(n.nc->ha_fenced_pid.load(), p1);
    LLTS_EXPECT_GE(n.nc->gw_fenced_epoch[0].load(), 2ULL);
    LLTS_EXPECT_GE(n.nc->gw_fenced_epoch[1].load(), 2ULL);
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.armed(); }));
    uint64_t sent = n.sent();
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.sent() > sent + 20; }));
    std::printf("  takeover 1: gap %.1f ms after the last primary heartbeat, %llu records caught up at bind, "
                "standby applied=%llu (disk catch-ups %llu), replicated=%llu dropped=%llu, snapshots=%llu loaded@%llu\n",
                static_cast<double>(n.nc->ha_last_takeover_gap_ns.load()) / 1e6,
                static_cast<unsigned long long>(n.nc->ha_last_catchup_records.load()),
                static_cast<unsigned long long>(n.nc->ha_standby_applied.load()),
                static_cast<unsigned long long>(n.nc->ha_standby_disk_catchups.load()),
                static_cast<unsigned long long>(n.nc->ha_repl_published.load()),
                static_cast<unsigned long long>(n.nc->ha_repl_dropped.load()),
                static_cast<unsigned long long>(n.nc->snapshots_written.load()),
                static_cast<unsigned long long>(n.nc->snapshot_loaded_seq.load()));
    LLTS_EXPECT_LT(n.nc->ha_last_takeover_gap_ns.load(), 2'000'000'000ULL);

    // 3. The other slot is a standby again; killing the new primary hands out epoch 3 (to
    // whichever standby wins the epoch CAS).
    const std::size_t other = primary_slot(n.nc) == sup::kSlotCore ? sup::kSlotCoreStandby : sup::kSlotCore;
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->procs[other].state.load() == static_cast<uint32_t>(sup::ProcState::READY) &&
               n.nc->ha_standby_warm.load() == 1;
    }));
    const pid_t p2 = n.nc->ha_primary_pid.load();
    ::kill(p2, SIGKILL);
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->ha_takeovers.load() == 2 && n.nc->ha.fencing_epoch.load() == 3 &&
               n.nc->ha_primary_pid.load() != p2 && n.nc->ha_fenced_pid.load() == p2;
    }));
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.armed(); }));
    sent = n.sent();
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.sent() > sent + 20; }));
    LLTS_EXPECT_EQ(n.nc->core_unknown_orders.load(), 0ULL);
    LLTS_EXPECT_EQ(stop_and_replay(n), 0);
}

// ---------------------------------------------------------------------------------------------
// --max-loss-ticks: a strategy the loss limit stopped stays stopped over a standby takeover and a
// restart of its own process (the supervisor arms every strategy again after both), until the
// operator releases it. The capture replays, i.e. an offline core comes to the same kills.
// ---------------------------------------------------------------------------------------------
LLTS_TEST(NodeLossLimitKillOutlivesTakeoverAndStrategyRestart) {
    // The first loss at all stops a strategy, mostly within a second. About one boot in ten both gain
    // from the start and may never lose: then take another node.
    std::unique_ptr<Node> node;
    const auto killed = [&] { return node->nc->core_strategy_killed_mask.load() & 0x3U; };
    for (int i = 0; i < 6 && (node == nullptr || killed() == 0); ++i) {
        node.reset();
        node = std::make_unique<Node>();
        LLTS_REQUIRE(node->boot(0x9U, {"--max-loss-ticks", "1"}));
        (void)wait_for(10'000, [&] { return killed() != 0; });
    }
    LLTS_REQUIRE(killed() != 0);
    Node& n = *node;
    const unsigned k = (killed() & 1U) != 0 ? 0U : 1U;  // the other one may follow at any time
    const auto stays_stopped = [&] {
        const auto refused = [&] { return n.nc->procs[sup::kSlotCore].stat[sup::stat::kCoreRejected].load(); };
        const uint64_t accepted = n.nc->core_strategy_accepted[k].load();
        const uint64_t r0 = refused();
        const bool tried = wait_for(10'000, [&] { return refused() > r0 + 50; });  // it does ask
        // Killed once each: a kill that somebody lifted would trip again with the next quote.
        const bool once = wait_for(2'000, [&] {
            return n.nc->core_loss_kills.load() == static_cast<uint64_t>(std::popcount(killed()));
        });
        return tried && once && (killed() & (1U << k)) != 0 && n.nc->core_strategy_accepted[k].load() == accepted;
    };
    LLTS_EXPECT_TRUE(stays_stopped());

    LLTS_REQUIRE(wait_for(20'000, [&] { return n.nc->ha_standby_warm.load() == 1; }));
    const uint64_t takeovers = n.nc->ha_takeovers.load();  // (a starved primary may have been replaced before)
    const pid_t p1 = n.nc->ha_primary_pid.load();
    ::kill(p1, SIGKILL);
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->ha_takeovers.load() > takeovers && n.nc->ha_primary_pid.load() != p1 &&
               n.nc->core_reconciled.load() != 0;
    }));
    // armed again: the supervisor's ARMs of the single strategies came before the global one
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.armed(); }));
    LLTS_EXPECT_TRUE(stays_stopped());

    auto& slot = n.nc->procs[sup::kSlotStrategy0 + k];
    const uint32_t restarts = slot.restarts.load();
    ::kill(slot.pid.load(), SIGKILL);
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return slot.restarts.load() > restarts && slot.state.load() == static_cast<uint32_t>(sup::ProcState::READY);
    }));
    std::this_thread::sleep_for(std::chrono::milliseconds(200));  // the supervisor arms it again
    LLTS_EXPECT_TRUE(stays_stopped());

    // The operator's release. With this limit the next loss stops the strategy again.
    const uint64_t kills = n.nc->core_loss_kills.load();
    const uint64_t accepted = n.nc->core_strategy_accepted[k].load();
    const pid_t cli = test::spawn_exe(LLTS_NODE_PATH, {"ctl", n.tag_hex, "arm", "--strategy", std::to_string(k)});
    LLTS_REQUIRE(cli > 0);
    LLTS_EXPECT_EQ(test::wait_exit(cli), 0);
    LLTS_EXPECT_TRUE(wait_for(10'000, [&] {
        return n.nc->core_loss_kills.load() > kills || n.nc->core_strategy_accepted[k].load() > accepted;
    }));
    LLTS_EXPECT_EQ(stop_and_replay(n), 0);
}

// A primary that is alive but silent (SIGSTOP) is fenced by epoch and killed by the standby
// (STONITH); the stale core never sends another order.
LLTS_TEST(NodeStandbyFencesAndKillsAStalledPrimary) {
    Node n;
    LLTS_REQUIRE(n.boot(0xFU));
    LLTS_REQUIRE(wait_for(20'000, [&] { return n.sent() > 50 && n.nc->ha_standby_warm.load() == 1; }));
    const pid_t p1 = n.nc->procs[sup::kSlotCore].pid.load();
    ::kill(p1, SIGSTOP);
    LLTS_REQUIRE(wait_for(20'000, [&] {
        return n.nc->ha_takeovers.load() == 1 && n.nc->ha.fencing_epoch.load() == 2 && n.nc->ha_fenced_pid.load() == p1;
    }));
    // STONITH: the stalled primary is gone (reaped by the supervisor), not merely demoted.
    LLTS_EXPECT_TRUE(wait_for(5'000, [&] { return ::kill(p1, 0) != 0 && errno == ESRCH; }));
    LLTS_EXPECT_EQ(n.nc->hangs_detected.load(), 0ULL);  // the standby acted before the 2 s watchdog
    LLTS_REQUIRE(wait_for(30'000, [&] { return n.armed(); }));
    const uint64_t sent = n.sent();
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] { return n.sent() > sent + 20; }));
    std::printf("  stalled primary: takeover gap %.1f ms, stale-epoch rejects at the gateways=%llu\n",
                static_cast<double>(n.nc->ha_last_takeover_gap_ns.load()) / 1e6,
                static_cast<unsigned long long>(n.nc->gw_stale_epoch_rejects[0].load() +
                                                n.nc->gw_stale_epoch_rejects[1].load()));
    LLTS_EXPECT_EQ(stop_and_replay(n), 0);
}

// ---------------------------------------------------------------------------------------------
// Order age: orders left in the order ring while the venue session was down are too old to send
// once it is back: their price was decided before the disconnect.
// ---------------------------------------------------------------------------------------------
LLTS_TEST(GwRefusesOrdersThatAreTooOld) {
    constexpr uint64_t kMax = sup::kGwMaxOrderAgeNs;
    LLTS_EXPECT_TRUE(sup::gw_fresh(1'000, 1'000 + kMax, kMax));
    LLTS_EXPECT_FALSE(sup::gw_fresh(1'000, 1'001 + kMax, kMax));
    LLTS_EXPECT_TRUE(sup::gw_fresh(2'000, 1'000, kMax));     // decided after the clock was read
    LLTS_EXPECT_FALSE(sup::gw_fresh(0, 10 * kMax, kMax));    // no timestamp: cannot be shown fresh
    LLTS_EXPECT_TRUE(sup::gw_fresh(0, 10 * kMax, 0));        // check off

    auto view = std::make_unique<sup::GwOrderView>();
    protocol::OrderIntent o{};
    o.client_order_id = 1;
    o.price_ticks = 100;
    o.qty = 2;
    o.side = static_cast<uint8_t>(protocol::Side::BUY);
    o.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
    LLTS_REQUIRE(sup::gw_admit_new(*view, o, true, true) == sup::GwAdmit::SEND);
    // a duplicate of a live order is a duplicate, however old it is
    LLTS_EXPECT_TRUE(sup::gw_admit_new(*view, o, true, false) == sup::GwAdmit::REJECT_DUPLICATE);
    o.client_order_id = 2;
    LLTS_EXPECT_TRUE(sup::gw_admit_new(*view, o, true, false) == sup::GwAdmit::REJECT_TOO_OLD);
    LLTS_REQUIRE(view->find(2) != nullptr);
    LLTS_EXPECT_EQ(view->find(2)->status, static_cast<uint8_t>(protocol::OrderStatus::REJECTED));
    // a refused replace leaves the original alone, so that it can be changed again
    o.action = static_cast<uint8_t>(protocol::OrderAction::REPLACE);
    o.client_order_id = 3;
    o.orig_client_order_id = 1;
    LLTS_EXPECT_TRUE(sup::gw_admit_replace(*view, o, true, false) == sup::GwAdmit::REJECT_TOO_OLD);
    LLTS_EXPECT_TRUE(view->find(3) == nullptr);
    LLTS_EXPECT_EQ(view->find(1)->repl, 0ULL);
    LLTS_EXPECT_TRUE(sup::gw_admit_replace(*view, o, true, true) == sup::GwAdmit::SEND);
}

namespace {
// Age of the oldest NEW / REPLACE venue 0 was sent after a disconnect that caught orders on their
// way, and how many were refused as too old.
struct AgeAfterDrop {
    bool ok{false};
    uint64_t oldest_ns{0};
    uint64_t refused{0};
};
// NEW / REPLACE orders waiting in an order ring, not counting the first message: a consumer that
// was stopped may have handled that one already. Read-only.
std::size_t orders_waiting(ipc::ShmSpscRing& ring) {
    const auto* c = ring.control();
    const uint64_t end = c->write_idx.load(std::memory_order_acquire);
    std::size_t n = 0;
    bool first = true;
    for (uint64_t r = c->read_idx.load(std::memory_order_acquire); r < end;) {
        protocol::OrderIntent o{};
        std::memcpy(&o, ring.data() + (r & (ring.slot_capacity() - 1U)) * 64U, sizeof(o));
        if (o.header.slot_count == 0) {
            break;
        }
        n += !first && o.header.type == static_cast<uint16_t>(protocol::EventType::ORDER_INTENT) &&
                     o.action != static_cast<uint8_t>(protocol::OrderAction::CANCEL)
                 ? 1U
                 : 0U;
        first = false;
        r += o.header.slot_count;
    }
    return n;
}
AgeAfterDrop age_after_disconnect(Node& n, uint32_t down_ms) {
    AgeAfterDrop out{};
    NodeControl& nc = *n.nc;
    ipc::ShmSpscRing ring;
    char name[48]{};
    sup::ShmNames sn{};
    std::snprintf(sn.tag, sizeof(sn.tag), "%s", n.tag_hex.c_str());
    sn.make_idx(name, sizeof(name), sup::kShmOrder, 0);
    if (ring.attach(name) != ipc::AttachStatus::OK) {
        return out;
    }
    auto& sent = nc.procs[sup::kSlotOrdGw0].stat[sup::stat::kGwOrdersSent];
    auto& cancels = nc.procs[sup::kSlotOrdGw0].stat[sup::stat::kGwCancelsSent];
    const pid_t gw = nc.procs[sup::kSlotOrdGw0].pid.load();
    if (gw <= 0 || !wait_for(30'000, [&] { return sent.load() > 50; })) {
        return out;
    }
    // The gateway is held for a moment, so that core still routes to it, and sees the disconnect
    // before it reads the ring again.
    const uint64_t drops0 = nc.session_drops[0].load();
    const uint64_t refused0 = nc.gw_too_old_rejects[0].load();
    bool queued = false;
    for (int attempt = 0; attempt < 20 && !queued; ++attempt) {
        if (::kill(gw, SIGSTOP) != 0) {
            return out;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));  // it has stopped
        queued = wait_for(50, [&] { return orders_waiting(ring) > 0; });
        if (!queued) {
            (void)::kill(gw, SIGCONT);
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    nc.gw_sent_age_max_ns[0].store(0);
    nc.fault_session_drop_ms[0].store(down_ms);
    (void)::kill(gw, SIGCONT);
    const bool back = wait_for(10'000, [&] { return nc.session_drops[0].load() > drops0; }) &&
                      wait_for(30'000, [&] { return nc.session_down[0].load() == 0 && nc.session_active[0].load() != 0; });
    const uint64_t sent0 = sent.load();
    const uint64_t cancels0 = cancels.load();
    const bool goes_on = wait_for(30'000, [&] { return sent.load() > sent0 + 20 && cancels.load() > cancels0; });
    out.ok = queued && back && goes_on;
    out.oldest_ns = nc.gw_sent_age_max_ns[0].load();
    out.refused = nc.gw_too_old_rejects[0].load() - refused0;
    std::printf("[order age] after a %u ms disconnect: oldest order sent %.3f ms, %llu refused as too old\n", down_ms,
                static_cast<double>(out.oldest_ns) / 1e6, static_cast<unsigned long long>(out.refused));
    return out;
}
}  // namespace

LLTS_TEST(NodeOrdersLeftInTheRingOverADisconnectAreNotSent) {
    // A gateway held in the middle of a batch finishes the batch before it sees the disconnect;
    // nothing is left in the ring then, so the drop is repeated until it caught an order.
    constexpr uint32_t kDownMs = 400;
    constexpr int kAttempts = 20;
    {
        Node n;
        n.default_order_age = true;
        LLTS_REQUIRE(n.boot(0xEU));
        LLTS_EXPECT_EQ(n.nc->gw_max_order_age_ns, sup::kGwMaxOrderAgeNs);
        uint64_t refused = 0;
        for (int i = 0; i < kAttempts && refused == 0; ++i) {
            const AgeAfterDrop a = age_after_disconnect(n, kDownMs);
            LLTS_REQUIRE(a.ok);
            LLTS_EXPECT_TRUE(a.oldest_ns <= sup::kGwMaxOrderAgeNs);
            refused = a.refused;
        }
        LLTS_EXPECT_TRUE(refused > 0);
        LLTS_EXPECT_EQ(n.stop(), 0);
    }
    // Without the age limit they are refused all the same: they come before the reconciliation of the new
    // session, and until then it carries no new orders.
    Node n;
    LLTS_REQUIRE(n.boot(0xEU, {"--max-order-age-us", "0"}));
    uint64_t refused = 0;
    for (int i = 0; i < kAttempts && refused == 0; ++i) {
        const AgeAfterDrop a = age_after_disconnect(n, kDownMs);
        LLTS_REQUIRE(a.ok);
        LLTS_EXPECT_TRUE(a.oldest_ns < kDownMs * 900'000ULL);
        refused = a.refused;
    }
    LLTS_EXPECT_TRUE(refused > 0);
    LLTS_EXPECT_EQ(n.stop(), 0);
}

// With a limit nothing can meet every order is refused as too old: the strategies keep running, the
// consecutive-reject breaker (venue rejects) is not involved.
LLTS_TEST(NodeOrdersRefusedAsTooOldDoNotTripTheRejectBreaker) {
    Node n;
    LLTS_REQUIRE(n.boot(0xEU, {"--max-order-age-us", "1", "--reject-breaker", "5"}));
    LLTS_EXPECT_TRUE(wait_for(20'000, [&] {
        return n.nc->gw_too_old_rejects[0].load() > 100 && n.nc->gw_too_old_rejects[1].load() > 100;
    }));
    LLTS_EXPECT_EQ(n.nc->core_reject_breaker_trips.load(), 0U);
    LLTS_EXPECT_EQ(n.nc->core_strategy_killed_mask.load(), 0U);
    LLTS_EXPECT_EQ(n.stop(), 0);
}

LLTS_TEST_MAIN()
