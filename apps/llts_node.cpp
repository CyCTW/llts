// llts_node — Phase 3 multi-process trading node.
//
//   llts_node supervisor [--run-dir DIR] [--tag HEX] [--duration-ms N] [--spin] [--chaos] [--split-gateway-rx]
//                        [--md-rate STEPS_PER_SEC] [--quote-interval-us N]
//                        [--md-min-messages N] [--md-min-samples N]
//                        [--kill-drill N] [--strategy-kill-drill K] [--strategy-leash-ms MS]
//                        [--strategy SID=NAME]...
//   llts_node strategies                                   (list the compiled-in strategy registry)
//   llts_node worker <role-slot> <tag> <run-dir>          (spawned by the supervisor)
//   llts_node replay <run-dir>/capture-<boot-epoch>        (offline deterministic replay)
//   llts_node hw-sim <shm-prefix>                          (Phase 5 ShmDevice: HAL device process)
//
// Phase 4 options:
//   --md-rate N            exchange-sim runs a true open-loop schedule of N flow steps/s: no
//                          schedule reset when behind, every ITCH message carries its *scheduled*
//                          time, md-gw measures scheduled -> applied-to-book latency (HDR).
//   --quote-interval-us N  per-strategy minimum gap between new quotes (order-rate throttle).
//   --kill-drill N         N emergency stops (alternating ctrl path / out-of-band SHM gate),
//                          each timed until BOTH ord-gw exit gates observe TRADING=LOCKED.
//   --strategy-kill-drill K  K x kill -9 strategy0; strategy-1 T2T P50/P99 inside vs outside
//                          the fault windows.
//   --md-min-messages N / --md-min-samples N  wait for event counts before draining a timed soak.
//   --strategy-leash-ms MS heartbeat watchdog timeout for strategies (default 250 ms).
//
// Pluggable strategies (R2-5, see supervisor/strategy_process.hpp and apps/llts_node_strategies.hpp):
//   --strategy SID=NAME    run registry entry NAME in strategy slot SID (default "demo" for every
//                          slot). Any StrategyConcept strategy registered there runs unchanged.
//
// Core WAL / capture options (see persistence/node_wal.hpp and website specs/journal-backpressure):
//   --jtp-slots N          WAL ring size in 64 B slots (frames = N / 2, default 65536).
//   --journal-delay-us N   fault injection: journald sleeps N us after every batch (slow disk).
//   --journal-stall-ms N   fault injection: SIGSTOP journald for N ms, --journal-stall-at-ms T after ARM.
//   --journal-flood N      fault injection: N DISARM commands while journald is stopped (forces a GAP).
//   --max-order-age-us N   ord-gw refuses a NEW / REPLACE decided more than N us ago (default 20000;
//                          0 = off). Cancels are always sent.
//   --pause-limit-ms N     md-gw, core or a strategy whose loop did not run for N ms takes its market data for
//                          old: no NEW / REPLACE until newer data has arrived (default 200; 0 = off).
//   --ouch-silence-ms N    ord-gw gives the OUCH session up and logs on again when nothing, not even a
//                          heartbeat, has arrived for N ms (default 15000, at least 2000).
//   --snapshot-every N     hot-standby core writes a state snapshot every N WAL records (default 200000).
//   --hw-rule SPEC         HAL-01: core arms one one-shot hardware rule SIDE:le|ge:TRIGGER:QUOTA:QTY[:OFFSET]
//   --hw-wd-us N           HAL-01: hardware watchdog timeout in microseconds (default 5000).
//   --strategy-rate N[:B]  the core admits at most N NEW / REPLACE per second from each strategy, B at
//                          once (default 0 = no limit, B = 1). Cancels are not counted.
//   --max-loss-ticks N     kill a strategy whose cash + position at the mid falls to -N ticks or below
//                          (default 0 = off). Stays killed, also across core restarts and takeovers,
//                          until `llts_node ctl <tag> arm --strategy SID`.
//   --cancel-drain-ms N    a stop waits at most N ms until every order is confirmed as closed (default 10000).
//   --replay               replay this boot's capture offline after shutdown and print the verdict.
//
// Wrong options are refused, by name (common/args.hpp).
//
// `llts_node ctl <tag> stop`, SIGINT (Ctrl-C), SIGTERM, SIGHUP and the end of --duration-ms all stop the node the
// same way, see Supervisor::stop_node(). Exit code 6: orders may still be open at the venues, they are listed.
// The signal a second time: do not wait for the venues any longer. The other processes ignore these signals.
//
// Environment (for tests):
//   LLTS_NODE_EXIT_WITH=PID[:START]  shut the node down when that process is gone, however it ended. Not set
//                          (the default): the node runs until it is told to stop. START: process_identity.hpp.
//
// The supervisor creates every SHM segment (Stage 0), starts the workers in Stage 1..5 order,
// runs the zero-syscall heartbeat watchdog, and applies the per-role crash policy:
//   strategy  -> core mass-cancels that strategy, ring epoch bump, restart, re-arm
//   core      -> trading LOCKED (ord-gw cancel-only, sessions stay up), restart, replay,
//                reconcile, re-arm
//   md-gw     -> book STALE, ring epoch bump, restart, snapshot resync
//   ord-gw    -> restart, re-logon (FIX sequence numbers persisted in SHM), reconcile venue
//   journald  -> restart; resumes the core WAL without holes. While it is slow or stopped the
//                core itself goes CANCEL_ONLY (bounded ring, no spinning), see node_wal.hpp
//   telemetryd / ctrl -> restart only

#include <spawn.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <bit>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstdarg>
#include <new>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <functional>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#if defined(__APPLE__)
#include <mach-o/dyld.h>
#endif

#include "llts/common/args.hpp"
#include "llts/common/line_writer.hpp"
#include "llts/common/process_identity.hpp"
#include "llts/common/silence.hpp"
#include "llts/hal/shm_device.hpp"
#include "llts/core/multi_strategy_core.hpp"
#include "llts/exec/gateway_inbox.hpp"
#include "llts/exec/order_id_codec.hpp"
#include "llts/exec/smart_order_router.hpp"
#include "llts/exec/venue_adapters.hpp"
#include "llts/ha/ha_fencing.hpp"
#include "llts/loadgen/open_loop.hpp"
#include "llts/ipc/shm_ring.hpp"
#include "llts/md/ab_feed_arbiter.hpp"
#include "llts/md/gap_recovery_manager.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/persistence/mmap_segmented_journal.hpp"
#include "llts/persistence/node_market.hpp"
#include "llts/persistence/node_decisions.hpp"
#include "llts/persistence/node_snapshot.hpp"
#include "llts/persistence/node_replay.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "llts/sim/fix_venue_simulator.hpp"
#include "llts/supervisor/arm_authority.hpp"
#include "llts/supervisor/arrival_meter.hpp"
#include "llts/supervisor/gw_send_gate.hpp"
#include "llts/supervisor/node_control.hpp"
#include "llts/supervisor/node_order_ids.hpp"
#include "llts/supervisor/node_shm.hpp"
#include "llts/supervisor/strategy_process.hpp"
#include "llts/telemetry/latency_histogram.hpp"

// Compile-time strategy registry (R2-5). Override with -DLLTS_NODE_STRATEGIES_HEADER="...".
#if defined(LLTS_NODE_STRATEGIES_HEADER)
#include LLTS_NODE_STRATEGIES_HEADER
#else
#include "apps/llts_node_strategies.hpp"
#endif

extern char** environ;

namespace {

using namespace llts;
using sup::NodeControl;
using sup::ProcSlot;
using sup::ProcState;
using sup::Role;
using sup::xproc_now_ns;

constexpr std::size_t kMdPipeBytes = 1U << 20;
constexpr std::size_t kSnapReqBytes = 1U << 16;
constexpr std::size_t kSnapRespBytes = 1U << 22;
constexpr std::size_t kVenuePipeBytes = 1U << 21;
constexpr std::size_t kMarketSlots = 1U << 14;
constexpr std::size_t kIntentSlots = 1U << 12;
constexpr std::size_t kFillSlots = 1U << 13;
constexpr std::size_t kOrderSlots = 1U << 13;
constexpr std::size_t kExecSlots = 1U << 14;
constexpr std::size_t kJournalTapSlots = 1U << 16;
constexpr std::size_t kCmdSlots = 1U << 8;

constexpr uint32_t kMdDropPpm = 10'000;  // 1% independent loss per line
constexpr uint64_t kFlowIntervalNs = 20'000;

// ---------------------------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------------------------
struct Names {
    sup::ShmNames n{};
    char buf[48]{};
    const char* get(const char* suffix) {
        n.make(buf, sizeof(buf), suffix);
        return buf;
    }
    const char* get(const char* suffix, unsigned idx) {
        n.make_idx(buf, sizeof(buf), suffix, idx);
        return buf;
    }
};

void sleep_us(unsigned us) { ::usleep(us); }

struct WorkerCtx {
    NodeControl* nc{nullptr};
    ProcSlot* slot{nullptr};
    std::size_t slot_idx{0};
    Names names{};
    std::string run_dir;
    bool spin{false};
    bool writable_nc{true};  // ARC-06: strategies map NodeControl PROT_READ (only own ProcSlot is RW)
    int32_t sup_pid{0};      // SUP-01(1): supervisor PID captured at worker attach
    mutable bool sup_lost{false};
    mutable uint64_t next_sup_probe_ns{0};
    mutable common::HeartbeatWatch sup_watch{};
    mutable uint64_t sup_looked_ns{0};
    mutable uint64_t fault_pause_done{0};
    uint32_t idle_loops{0};
    uint64_t arm_token{0};  // RSK-06: per-boot ARM auth token (core + ctrl only, via environment)
    // Group C decision 4 (orphan shutdown): once the supervisor is gone a role with a drain
    // condition keeps running until it holds (or its budget expires); the others exit at once.
    std::function<bool()> drain_done;
    uint64_t drain_budget_ns{0};
    mutable uint64_t orphan_since_ns{0};

    // SUP-04: the primary core's HA heartbeat rides on every worker heartbeat (also inside
    // blocking pushes), so a busy primary is never mistaken for a dead one.
    ha::HaNode* ha_node{nullptr};
    ProcSlot* stat_page{nullptr};  // core: statistics always on kSlotCore's page
    // This process stood still for that long: what it knows of the market is old.
    void paused(uint64_t gap_ns) const noexcept {
        ProcSlot& s = *(stat_page != nullptr ? stat_page : slot);
        s.pause_last_ns.store(gap_ns, std::memory_order_relaxed);
        s.pause_max_ns.store(std::max(gap_ns, s.pause_max_ns.load(std::memory_order_relaxed)), std::memory_order_relaxed);
        s.pauses.fetch_add(1, std::memory_order_release);
    }
    void heartbeat() noexcept {
        const uint64_t now = xproc_now_ns();
        slot->heartbeat_ns.store(now, std::memory_order_relaxed);
        if (ha_node != nullptr) {
            (void)ha_node->tick(now);
        }
    }
    void set_ready() noexcept {
        slot->ready_ns.store(xproc_now_ns(), std::memory_order_relaxed);
        slot->state.store(static_cast<uint32_t>(ProcState::READY), std::memory_order_release);
    }
    // SUP-01(1): zero-syscall hot path while supervisor heartbeat is fresh (< 50 ms);
    // if supervisor stops heartbeating (SIGKILL or SIGSTOP > leash), workers self-LOCK and exit.
    [[nodiscard]] bool orphan_may_exit() const noexcept {
        const bool done = !drain_done || drain_done() || xproc_now_ns() - orphan_since_ns > drain_budget_ns;
        if (done) {
            slot->state.store(static_cast<uint32_t>(ProcState::DOWN), std::memory_order_release);
        }
        return done;
    }
    [[nodiscard]] bool stop() const noexcept {
        if (sup_lost) {
            return orphan_may_exit();
        }
        if (nc->workers_stop.load(std::memory_order_acquire) != 0) {
            return true;
        }
        // Called every pass: the heartbeat (another process writes it) is looked at every 0.1 ms only.
        if (const uint64_t t = xproc_now_ns(); LLTS_LIKELY(t - sup_looked_ns < 100'000ULL)) {
            return false;
        } else {
            sup_looked_ns = t;
        }
        const uint64_t hb = nc->supervisor_heartbeat_ns.load(std::memory_order_relaxed);
        if (hb == 0) {
            return false;
        }
        if (const uint64_t p = nc->fault_pause.load(std::memory_order_relaxed); LLTS_UNLIKELY(p != fault_pause_done)) {
            fault_pause_done = p;
            if ((p >> 32U & 0xFFFFU) == slot_idx + 1U) {
                sleep_us(static_cast<unsigned>(p & 0xFFFFFFFFU) * 1000U);
            }
        }
        // Not the age of the heartbeat: that is also old when this process was paused itself.
        const uint64_t now = xproc_now_ns();
        bool dead = sup_watch.expired(hb, now, nc->supervisor_leash_ns);
        if (sup_watch.silent_ns() <= 50'000'000ULL) {
            return false;
        }
        if (!dead && now >= next_sup_probe_ns) {
            next_sup_probe_ns = now + 50'000'000ULL;
            if (sup_pid > 0 && (::getppid() != sup_pid || (::kill(sup_pid, 0) != 0 && errno == ESRCH))) {
                dead = true;
            }
        }
        if (dead) {
            sup_lost = true;
            orphan_since_ns = now;
            if (writable_nc) {
                // Fail safe first: both exit gates closed (NEW refused, cancels still pass), then
                // quiesce so core cancels everything it holds. No reattach: the node winds down.
                nc->oob_kill.store(1U, std::memory_order_release);
                nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED), std::memory_order_release);
                nc->quiesce.store(1U, std::memory_order_release);
                if (nc->orphan_shutdown.exchange(1U, std::memory_order_acq_rel) == 0) {
                    nc->orphan_shutdown_ns.store(now, std::memory_order_relaxed);
                }
                nc->supervisor_dead_detected.fetch_add(1, std::memory_order_relaxed);
            }
            return orphan_may_exit();
        }
        return false;
    }
    void idle(bool did_work) noexcept {
        if (did_work) {
            idle_loops = 0;
            return;
        }
        if (spin) {
            cpu_relax();
            return;
        }
        if (++idle_loops > 256) {
            sleep_us(20);
            idle_loops = 0;
        } else {
            cpu_relax();
        }
    }
    void stat(std::size_t i, uint64_t v) noexcept {
        (stat_page != nullptr ? stat_page : slot)->stat[i].store(v, std::memory_order_relaxed);
    }
};

// ARC-04: best-effort mlockall (skipped under ASan/TSan where shadow memory is huge, and
// non-fatal under unprivileged macOS where mlockall returns EPERM) + hot-path AllocationGuard.
bool try_mlockall() noexcept {
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
    return false;
#elif defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
    return false;
#else
    return ::mlockall(MCL_CURRENT | MCL_FUTURE) == 0;
#endif
#else
    return ::mlockall(MCL_CURRENT | MCL_FUTURE) == 0;
#endif
}

// What a worker process has to say. Never waits for whoever should read it (common::LineWriter): a terminal
// that is held up must not hold up the core or a gateway.
struct WorkerOutput {
    common::LineWriter& writer{common::LineWriter::start(STDERR_FILENO, 16U << 10U)};
    std::atomic<ProcSlot*> slot{nullptr};
    static WorkerOutput& get() {
        static WorkerOutput o;
        return o;
    }
};
__attribute__((format(printf, 1, 2))) void say(const char* fmt, ...) {
    WorkerOutput& o = WorkerOutput::get();
    va_list ap;
    va_start(ap, fmt);
    const bool ok = o.writer.vprint(fmt, ap);
    va_end(ap);
    if (ProcSlot* p = o.slot.load(std::memory_order_relaxed); !ok && p != nullptr) {
        p->lines_dropped.fetch_add(1, std::memory_order_relaxed);
    }
}

struct HotAllocGuard {
    bool armed{false};
    uint64_t baseline_new{0};

    void arm_if_node_armed(WorkerCtx& w) noexcept {
        if (!armed && w.nc->trading_state.load(std::memory_order_acquire) ==
                          static_cast<uint32_t>(sup::TradingState::ARMED)) {
            w.slot->mlock_ok.store(try_mlockall() ? 1U : 0U, std::memory_order_relaxed);
            baseline_new = memory::AllocationGuard::thread_new_count();
            memory::AllocationGuard::arm(true);
            armed = true;
            w.slot->hot_allocs.store(0, std::memory_order_relaxed);
            w.slot->alloc_guard_armed.store(1U, std::memory_order_release);
        }
    }

    void publish(WorkerCtx& w) noexcept {
        if (armed) {
            w.slot->hot_allocs.store(memory::AllocationGuard::thread_new_count() - baseline_new,
                                     std::memory_order_relaxed);
        }
    }

    void disarm(WorkerCtx& w) noexcept {
        if (armed) {
            publish(w);
            memory::AllocationGuard::disarm();
            armed = false;
        }
    }

    ~HotAllocGuard() noexcept {
        if (armed) {
            memory::AllocationGuard::disarm();
        }
    }
};

template <typename Ring>
bool attach_ring(Ring& r, const char* name) {
    for (int i = 0; i < 200; ++i) {
        if (r.attach(name) == ipc::AttachStatus::OK) {
            return true;
        }
        sleep_us(5000);
    }
    say("[llts] attach failed: %s", name);
    return false;
}

template <typename Ev>
void push_blocking(ipc::ShmSpscRing& r, const Ev& ev, WorkerCtx& w) {
    while (!r.try_push(ev)) {
        if (w.stop()) {
            return;
        }
        w.heartbeat();
        cpu_relax();
    }
}

void pipe_write_blocking(ipc::ShmBytePipe& p, const void* d, std::size_t n, uint32_t tag = 0) {
    for (int spins = 0; !p.write(d, n, tag); ++spins) {
        if (spins > 2'000'000) {
            return;  // peer gone for good: drop (counts as wire loss)
        }
        cpu_relax();
    }
}

// The core's rate window is this much longer than the gateways' (time from decision to wire).
constexpr uint64_t kCoreRateMarginNs = 1'000'000ULL;
// A hardware rule is armed at most this often.
constexpr uint64_t kHwPublishIntervalNs = 200'000'000ULL;

void pipe_send_cb(void* ctx, const char* data, std::size_t len) {
    pipe_write_blocking(*static_cast<ipc::ShmBytePipe*>(ctx), data, len);
}

protocol::ControlCommand make_cmd(protocol::ControlCmdType t, uint32_t target, uint8_t scope, uint64_t id) {
    protocol::ControlCommand c{};
    c.header = protocol::make_header<protocol::ControlCommand>(id, xproc_now_ns());
    c.command_id = id;
    c.cmd_type = static_cast<uint16_t>(t);
    c.target_id = target;
    c.scope = scope;
    return c;
}

// RSK-06: the ARM auth token travels in the environment of core and ctrl only (never in SHM,
// never in a strategy's environment). Operator id 1 = supervisor auto-arm, 2 = ctrl.
constexpr const char* kArmTokenEnv = "LLTS_ARM_TOKEN";

constexpr const char* kExitWithEnv = "LLTS_NODE_EXIT_WITH";
constexpr uint64_t kExitWithPollNs = 100'000'000ULL;
// False: it names no running process, do not start. `out.pid` stays 0 when it is not set.
bool exit_with(common::ProcessIdentity& out) {
    const char* v = std::getenv(kExitWithEnv);
    if (v == nullptr || (common::ProcessIdentity::parse(v, out) && out.running())) {
        return true;
    }
    std::fprintf(stderr, "refusing to start: %s=%s is not a running process\n", kExitWithEnv, v);
    return false;
}

protocol::ControlCommand make_authorized_cmd(protocol::ControlCmdType t, uint32_t target, uint8_t scope, uint64_t id,
                                             uint64_t token, uint64_t operator_id) {
    protocol::ControlCommand c = make_cmd(t, target, scope, id);
    c.param0 = token;
    c.param1 = operator_id;
    return c;
}

// ---------------------------------------------------------------------------------------------
// exchange-sim: OUCH venue 0 + FIX venue 1, MoldUDP64 A/B lines with independent 1% loss,
// L3 snapshot service for md-gw recovery.
// ---------------------------------------------------------------------------------------------
using capture::SnapHdrWire;
using capture::SnapOrderWire;
using capture::Kind;

// GW-01 (Group C decision 3): open-order query between ord-gw and the venue. The answer is
// stamped with the venue's outbound stream position at the moment of the snapshot (out_pos):
// once the gateway has consumed exactly that far, the snapshot and the reports it passed to the
// core describe the same instant. Record tags: 1 header, 2 rows, 3 end.
struct VenueQueryWire {
    uint64_t request;
    uint32_t venue;
    uint32_t pad;
};
struct VenueQueryHdrWire {
    uint64_t request;
    uint64_t out_pos;
    int64_t net_fill;
    uint32_t rows;
    uint32_t venue;
};
struct VenueQueryRowWire {
    uint64_t clord;
    int64_t price;
    int64_t leaves;
    uint8_t side;
    uint8_t pad[7];
};
static_assert(sizeof(VenueQueryRowWire) == 32);

int run_exchange_sim(WorkerCtx& w) {
    ipc::ShmBytePipe md_a, md_b, snq, sns, vi[2], vo[2];
    if (!attach_ring(md_a, w.names.get(sup::kShmMdLineA)) || !attach_ring(md_b, w.names.get(sup::kShmMdLineB)) ||
        !attach_ring(snq, w.names.get(sup::kShmSnapReq)) || !attach_ring(sns, w.names.get(sup::kShmSnapResp))) {
        return 2;
    }
    ipc::ShmBytePipe vq[2], vr[2];
    ipc::ShmSpscRing dc[2];
    // HAL-01: a mirrored market port into the hardware device, and the device's order frames
    // arriving on the venue 0 wire.
    ipc::ShmBytePipe hwm, hwt;
    if (!attach_ring(hwm, w.names.get(sup::kShmHwMd)) || !attach_ring(hwt, w.names.get(sup::kShmHwTx))) {
        return 2;
    }
    hwm.writer_resync();
    for (unsigned v = 0; v < 2; ++v) {
        if (!attach_ring(vi[v], w.names.get(sup::kShmVenueIn, v)) || !attach_ring(vo[v], w.names.get(sup::kShmVenueOut, v)) ||
            !attach_ring(vq[v], w.names.get(sup::kShmVenueQuery, v)) ||
            !attach_ring(vr[v], w.names.get(sup::kShmVenueQueryResp, v)) || !attach_ring(dc[v], w.names.get(sup::kShmDropCopy, v))) {
            return 2;
        }
        if (!dc[v].producer_bind(static_cast<int32_t>(::getpid()))) {
            return 3;
        }
        vr[v].writer_resync();
    }
    auto v0 = std::make_unique<sim::ExchangeSimulator>(sup::kInstrument);
    auto v1 = std::make_unique<sim::FixVenueSimulator>(sup::kInstrument);
    // A restarted venue has lost its orders and trades, but it does not use an ExecID twice.
    const uint64_t incarnation = w.slot->generation.load();
    const uint64_t first_exec_id = w.nc->fault_sim_reuse_exec_ids.load() != 0 ? 1U : (incarnation - 1) << 40U | 1U;
    v0->set_first_exec_id(first_exec_id);
    v1->engine().set_first_exec_id(first_exec_id);
    sim::FastPrng rng_a(0xA11CE ^ w.nc->boot_epoch);
    sim::FastPrng rng_b(0xB0B ^ (w.nc->boot_epoch << 8));
    uint64_t md_packets = 0, drop_a = 0, drop_b = 0, drop_both = 0, snaps = 0;

    // Market data after a restart: from sequence 1, in a new session or in the same one.
    const uint32_t md_restart = incarnation > 1 ? w.nc->sim_md_restart.load() : 0U;
    const auto md_session_name = [](uint32_t n) {
        std::array<char, 16> s{};
        std::snprintf(s.data(), s.size(), "LLTSSIM%03u", n % 1000U);
        return s;
    };
    const auto old_md_session = md_session_name(w.nc->sim_md_session.load());
    const uint64_t old_md_next = w.nc->sim_md_next_seq.load();
    if ((md_restart & sup::kSimMdNewSession) != 0) {
        w.nc->sim_md_session.fetch_add(1);
    }
    v0->set_md_session(md_session_name(w.nc->sim_md_session.load()).data());
    const uint64_t line_b_from = (md_restart & sup::kSimMdLineBOld) != 0    ? ~0ULL
                                 : (md_restart & sup::kSimMdLineBLate) != 0 ? xproc_now_ns() + 1'000'000'000ULL
                                                                            : 0ULL;
    uint64_t md_silent_until = 0, last_md_ns = 0;

    uint64_t sim_msgs = 0, lost_both_msgs = 0, pipe_full = 0;
    uint64_t now = xproc_now_ns();
    uint64_t silent_until[2]{};  // fault injection: the venue neither reads nor writes
    std::vector<std::vector<uint8_t>> ouch_held;
    uint64_t ouch_sent_ns = 0;
    bool foreign_entry = false;  // fault injection: an order entered outside every gateway session
    uint32_t foreign_seq = 0;
    uint64_t far_levels = 0;
    v0->set_sinks(
        [&](const uint8_t* d, std::size_t n) {
            ++md_packets;
            (void)hwm.write(d, n);  // hardware port: a full buffer drops the packet (UDP)
            const uint16_t cnt = n >= 20 ? common::load_be16(d + 18) : 0;
            const uint64_t msgs = (cnt == 0xFFFFU) ? 0U : cnt;
            sim_msgs += msgs;
            last_md_ns = xproc_now_ns();
            const bool silent = last_md_ns < md_silent_until;
            const bool da = rng_a.uniform(1'000'000) < kMdDropPpm || silent;
            const bool db = rng_b.uniform(1'000'000) < kMdDropPpm || silent || last_md_ns < line_b_from;
            drop_a += da ? 1U : 0U;
            drop_b += db ? 1U : 0U;
            drop_both += (da && db) ? 1U : 0U;
            bool got_a = false, got_b = false;
            if (!da) {
                got_a = md_a.write(d, n);  // UDP semantics: full buffer == loss
                pipe_full += got_a ? 0U : 1U;
            }
            if (!db) {
                got_b = md_b.write(d, n);
                pipe_full += got_b ? 0U : 1U;
            }
            if (msgs != 0) {
                w.nc->sim_md_next_seq.store(common::load_be64(d + 10) + msgs, std::memory_order_relaxed);
            }
            if (!got_a && !got_b) {
                lost_both_msgs += msgs;  // neither line carries it: only snapshot recovery helps
            }
        },
        [&](const uint8_t* d, std::size_t n) {
            if (foreign_entry) {
                return;
            }
            ouch_sent_ns = now;
            if (now < silent_until[0]) {
                ouch_held.emplace_back(d, d + n);  // a venue that stalls says nothing: it arrives later
            } else {
                pipe_write_blocking(vo[0], d, n);
            }
        });
    v1->set_transport(&vo[1], &pipe_send_cb);

    // Exchange-side truth for client orders (drop copy): net fills, acks, duplicates, live.
    // GW-01: the same records feed the venue's open-order query and the drop-copy ring to core.
    struct LiveOrder {
        int64_t leaves{0};
        int64_t price{0};
        protocol::Side side{protocol::Side::NONE};
    };
    struct Truth {
        int64_t net{0};
        uint64_t acks{0};
        uint64_t dups{0};
        uint64_t dc_published{0};
        uint64_t dc_overflow{0};
        std::unordered_set<uint64_t> acked;
        std::unordered_map<uint64_t, LiveOrder> live;
    };
    Truth truth[2];
    // The highest order id of each strategy that ever got here (strategies count up), for the orders a
    // previous incarnation had and this one does not remember.
    uint64_t before[2][sup::kCoreStrategySlots];
    for (unsigned v = 0; v < 2; ++v) {
        for (std::size_t s = 0; s < sup::kCoreStrategySlots; ++s) {
            before[v][s] = w.nc->venue_last_order[v][s].load();
        }
    }
    const auto seen_before = [&](unsigned v, uint64_t clord) {
        const std::size_t s = exec::OrderIdCodec::strategy_id(clord);
        const uint64_t n = exec::OrderIdCodec::sequence(clord);
        if (core::is_hw_clord(clord) || s >= sup::kCoreStrategySlots || foreign_entry) {
            return false;
        }
        if (n > w.nc->venue_last_order[v][s].load(std::memory_order_relaxed)) {
            w.nc->venue_last_order[v][s].store(n, std::memory_order_relaxed);
        }
        return n <= before[v][s];
    };
    const auto die_at = [&](uint32_t point) {
        if (LLTS_UNLIKELY(w.nc->fault_sim_die_in_fill.load(std::memory_order_relaxed) == point)) {
            w.nc->fault_sim_die_in_fill.store(0);
            (void)::raise(SIGKILL);
        }
    };
    // What is left to do for the fill in hand: tell the drop copy, then add it to the total.
    const auto book_fill = [&](unsigned v, unsigned wait_ms = 0) {
        sup::VenueFillInHand& f = w.nc->venue_fill_in_hand[v];
        if (f.step.load(std::memory_order_acquire) == sup::VenueFillInHand::TELL) {
            die_at(1);
            bool told = dc[v].try_push(f.report);
            for (; !told && wait_ms > 0; --wait_ms) {
                w.heartbeat();
                sleep_us(1'000);
                told = dc[v].try_push(f.report);
            }
            ++(told ? truth[v].dc_published : truth[v].dc_overflow);
            die_at(2);
            f.step.store(sup::VenueFillInHand::TOTAL, std::memory_order_release);
        }
        if (f.step.load(std::memory_order_relaxed) == sup::VenueFillInHand::TOTAL) {
            die_at(3);
            w.nc->venue_net_fill_ever[v].store(f.total, std::memory_order_release);
            die_at(4);
            f.step.store(sup::VenueFillInHand::NONE, std::memory_order_release);
        }
    };
    auto on_dc = [&](unsigned v, const sim::ExchangeSimulator::DropCopyRecord& r) {
        Truth& t = truth[v];
        switch (r.exec_type) {
            case protocol::ExecType::NEW_ACK:
                if (!t.acked.insert(r.client_order_id).second || seen_before(v, r.client_order_id)) {
                    ++t.dups;
                }
                ++t.acks;
                if (r.orig_client_order_id != 0) {
                    t.live.erase(r.orig_client_order_id);  // RSK-10: a replace retires the original id
                }
                if (r.leaves_qty > 0) {
                    t.live[r.client_order_id] = LiveOrder{r.leaves_qty, r.price_ticks, r.side};
                }
                break;
            case protocol::ExecType::PARTIAL_FILL:
            case protocol::ExecType::FILL: {
                sup::VenuePosition& pos = w.nc->venue_position[v];
                pos.begin();  // the new net position and the drop copy of the fill belong together
                t.net += r.side == protocol::Side::BUY ? r.exec_qty : -r.exec_qty;
                pos.net[0].store(t.net, std::memory_order_relaxed);
                if (r.leaves_qty == 0) {
                    t.live.erase(r.client_order_id);
                } else if (auto it = t.live.find(r.client_order_id); it != t.live.end()) {
                    it->second.leaves = r.leaves_qty;
                }
                // Drop copy -> core: the fill as the venue booked it, same exec id the gateway
                // will report (venue-namespaced). A full ring drops the record; the gateway path
                // and reconciliation still carry the fill.
                auto x = exec::make_exec_report(r.client_order_id, exec::venue_exec_id(static_cast<uint8_t>(v), r.exec_id),
                                                r.exec_type,
                                                r.leaves_qty == 0 ? protocol::OrderStatus::FILLED
                                                                  : protocol::OrderStatus::PARTIALLY_FILLED,
                                                r.price_ticks, static_cast<int32_t>(r.exec_qty),
                                                static_cast<int32_t>(r.leaves_qty), r.instrument_id,
                                                static_cast<uint8_t>(r.side), r.ts_ns, static_cast<uint16_t>(v));
                const bool wrong = r.exec_qty > 1 && w.nc->fault_sim_wrong_drop_copy[v].load(std::memory_order_relaxed) != 0;
                if (LLTS_UNLIKELY(wrong)) {
                    w.nc->fault_sim_wrong_drop_copy[v].fetch_sub(1);
                    --x.last_qty;  // one too many would be cut to what the order has left
                }
                sup::VenueFillInHand& f = w.nc->venue_fill_in_hand[v];
                f.report = x;
                f.total = w.nc->venue_net_fill_ever[v].load(std::memory_order_relaxed) +
                          (r.side == protocol::Side::BUY ? r.exec_qty : -r.exec_qty);
                f.step.store(sup::VenueFillInHand::TELL, std::memory_order_release);
                book_fill(v);
                pos.end();
                if (LLTS_UNLIKELY(wrong)) {
                    sleep_us(20'000);  // it is there before the report to the gateway
                }
                break;
            }
            case protocol::ExecType::CANCELED:
            case protocol::ExecType::REJECTED:
            case protocol::ExecType::EXPIRED:
                t.live.erase(r.client_order_id);
                break;
            default:
                break;
        }
    };
    // The process before this one may have died in the middle of a fill. Its gateway report is gone with it.
    for (unsigned v = 0; v < 2; ++v) {
        book_fill(v, 1'000);
    }
    // The trade record of this incarnation starts empty; 0 = no figures.
    const auto new_record = [&](uint64_t record) {
        for (unsigned v = 0; v < 2; ++v) {
            w.nc->venue_position[v].begin();
            w.nc->venue_position[v].record.store(record, std::memory_order_relaxed);
            w.nc->venue_position[v].net[0].store(truth[v].net, std::memory_order_relaxed);
            w.nc->venue_position[v].end();
        }
        return record;
    };
    uint64_t position_record = new_record(w.nc->fault_sim_no_positions.load() != 0 ? 0 : incarnation);
    v0->set_record_drop_copy(false);
    v0->set_drop_copy_sink([&](const sim::ExchangeSimulator::DropCopyRecord& r) { on_dc(0, r); });
    v1->engine().set_drop_copy_sink([&](const sim::ExchangeSimulator::DropCopyRecord& r) { on_dc(1, r); });

    sim::SyntheticFlowGenerator flow0(sim::SyntheticFlowConfig{sup::kInstrument, 100'000, 1, 0x5EED0001ULL});
    sim::SyntheticFlowGenerator flow1(sim::SyntheticFlowConfig{sup::kInstrument, 100'000, 1, 0x5EED0002ULL});
    flow0.seed_initial_book(*v0, now);
    flow1.seed_initial_book(v1->engine(), now);

    w.set_ready();
    // Orphan shutdown: the simulator stands in for the external venue, so it outlives both
    // gateways (their cancels must still be executed and answered).
    w.drain_budget_ns = 4'000'000'000ULL + w.nc->cancel_drain_ns;
    w.drain_done = [&] {
        return w.nc->orphan_role_exited[sup::kSlotOrdGw0].load(std::memory_order_acquire) != 0 &&
               w.nc->orphan_role_exited[sup::kSlotOrdGw1].load(std::memory_order_acquire) != 0;
    };
    uint64_t next_flow = xproc_now_ns();
    uint64_t next_pub = 0, next_fix_timer = 0, flow_steps = 0;
    // Phase 4 open-loop schedule (--md-rate): fixed-rate, never reset, ITCH time = scheduled time.
    const uint64_t md_rate = w.nc->md_rate_steps_per_sec;
    loadgen::OpenLoopSchedule sched(loadgen::ScheduleConfig{.pattern = loadgen::ArrivalPattern::FIXED_RATE,
                                                            .rate_per_sec = md_rate == 0 ? 1 : md_rate,
                                                            .start_ns = xproc_now_ns()});
    uint64_t next_sched = sched.next();
    uint64_t max_lag = 0, late_steps = 0;
    uint64_t next_idle_hb = 0, next_old_hb = 0;
    uint64_t reject_until = 0, cod_seen = 0, lost_in_flight = 0;  // Group C decision 8 chaos faults
    uint64_t fix_logons = 0, fix_orders_at_logon = 0;
    bool fix_unreconciled = false;
    // OUCH: without a login on this connection nothing counts. A real venue would close it.
    bool ouch_open = false, ouch_closed = false;
    const auto read_ouch_client = [&](const uint8_t* p, std::size_t n) {
        ouch_open = ouch_open || (n > 2 && p[2] == static_cast<uint8_t>(exec::SoupPacketType::LOGIN_REQUEST));
        if (ouch_open) {
            (void)v0->on_client_wire_bytes(p, n, now);
        } else if (!ouch_closed) {
            ouch_closed = true;
            uint8_t f[exec::kSoupHeaderSize];
            const std::size_t k = exec::SoupBinTcpCodec::encode_frame(exec::SoupPacketType::END_OF_SESSION, nullptr, 0, f, sizeof(f));
            pipe_write_blocking(vo[0], f, k);
        }
    };
    // FIX: what a restarted venue still knows of its session. A connection survives the restart, as it
    // does behind a load balancer.
    const auto fix_restart = incarnation > 1 ? static_cast<sup::SimFixRestart>(w.nc->sim_fix_restart.load())
                                             : sup::SimFixRestart::LOST;
    bool fix_start_over = fix_restart == sup::SimFixRestart::RESET;
    v1->session().restore_seqs(fix_restart == sup::SimFixRestart::KEPT_OUT ? w.nc->sim_fix_seq.next_out_seq.load() : 1U, 1U);
    v1->session().set_persist(&w.nc->sim_fix_seq);
    const auto read_fix_client = [&](const uint8_t* p, std::size_t n) {
        if (fix_start_over) {
            if (std::string_view(reinterpret_cast<const char*>(p), n).find("\00135=A\001") == std::string_view::npos) {
                return;
            }
            fix_start_over = false;
            v1->session().accept_with_reset(now);
            fix_orders_at_logon = 0;
            fix_unreconciled = true;
            return;
        }
        if (const uint32_t how = w.nc->fault_sim_reset_answer.load(std::memory_order_relaxed); LLTS_UNLIKELY(how != 0)) {
            const std::string_view s(reinterpret_cast<const char*>(p), n);
            if (s.find("\00135=A\001") != std::string_view::npos && s.find("\001141=Y\001") != std::string_view::npos) {
                if (how == 1) {
                    v1->session().logout(now);
                } else if (how == 3) {
                    v1->session().restore_seqs(1, 2);
                    v1->session().logon(now);
                }
                return;
            }
        }
        v1->on_client_bytes(p, n, now);
        if (const uint64_t l = v1->session().stats().logons_received; l != fix_logons) {
            fix_logons = l;
            fix_orders_at_logon = v1->orders_received() + v1->replaces_received();
            fix_unreconciled = true;
        }
    };
    uint64_t queries_mute_until[sup::kNumVenues]{}, orders_held_until{};
    std::vector<std::vector<uint8_t>> held_orders;
    std::size_t len = 0;
    uint32_t tag = 0;
    std::vector<uint8_t> snapbuf;
    // Message limits: the venue's own count of what arrived, independent of the gateways' (0, 1: the
    // client connections, 2: hardware orders, which belong to connection 0).
    sup::ArrivalMeter arrivals(w.nc->account_permits.on() || w.nc->venue_permits[0].on());
    const auto arrived = [&](unsigned stream, const uint8_t* p, std::size_t n) {
        if (arrivals.on() && (stream == 2 || sup::is_order_message(stream, p, n))) {
            arrivals.message(stream, xproc_now_ns());
        }
    };
    // One extra pass after shutdown so the final ledger is published (summary / tests).
    for (bool last_pass = false; !last_pass;) {
        last_pass = w.stop();
        bool work = false;
        now = xproc_now_ns();
        w.heartbeat();
        for (unsigned v = 0; v < 2; ++v) {
            if (const uint32_t ms = w.nc->fault_sim_silent_ms[v].exchange(0, std::memory_order_acq_rel); ms != 0) {
                silent_until[v] = now + ms * 1'000'000ULL;
            }
        }
        const bool silent[2] = {now < silent_until[0], now < silent_until[1]};
        if (!silent[0]) {
            for (const auto& m : ouch_held) {
                pipe_write_blocking(vo[0], m.data(), m.size());
            }
            ouch_held.clear();
            if (ouch_open && now - ouch_sent_ns >= exec::SilenceTimer::kVenueHeartbeatNs) {
                v0->emit_exec_heartbeat();
            }
        }
        if (w.nc->fault_sim_end_session[0].exchange(0) != 0) {
            uint8_t f[exec::kSoupHeaderSize];
            const std::size_t n = exec::SoupBinTcpCodec::encode_frame(exec::SoupPacketType::END_OF_SESSION, nullptr, 0, f, sizeof(f));
            pipe_write_blocking(vo[0], f, n);
        }
        if (w.nc->fault_sim_end_session[1].exchange(0) != 0) {
            v1->session().logout(now);
        }
        if (md_rate > 0) {
            // True open loop: every due step runs (catch-up bursts allowed), stamped with its
            // scheduled time, so any generator/consumer backlog shows up as latency downstream.
            for (int k = 0; k < 256 && next_sched <= now && w.nc->sim_pause.load(std::memory_order_relaxed) == 0; ++k) {
                const uint64_t lag = now - next_sched;
                max_lag = lag > max_lag ? lag : max_lag;
                late_steps += lag > 10'000 ? 1U : 0U;
                flow0.step(*v0, next_sched);
                if ((++flow_steps & 31U) == 0 && !silent[1]) {
                    flow1.step(v1->engine(), next_sched);
                }
                next_sched = sched.next();
                work = true;
            }
        } else if (now >= next_flow && w.nc->sim_pause.load(std::memory_order_relaxed) == 0) {
            if (now >= orders_held_until) {
                flow0.step(*v0, now);
            }
            if ((++flow_steps & 3U) == 0 && !silent[1]) {
                flow1.step(v1->engine(), now);
            }
            next_flow += kFlowIntervalNs;
            if (now > next_flow + 1'000'000) {
                next_flow = now;  // fell >1 ms behind: open-loop schedule resets instead of bursting
            }
            work = true;
        }
        const bool frozen = w.nc->sim_pause.load(std::memory_order_acquire) != 0;
        // Group C decision 8 (chaos S05): reject storm on venue 0.
        if (const uint32_t ms = w.nc->fault_sim_reject_ms[0].exchange(0, std::memory_order_acq_rel); ms != 0) {
            reject_until = now + ms * 1'000'000ULL;
        }
        v0->set_reject_new(now < reject_until);
        // Chaos S04: ord-gw 0 dropped its session. Venue side: cancel-on-disconnect of every
        // resting client order (the cancels never reach the dead session; the drop copy and
        // reconciliation carry them), and whatever the gateway wrote just before the drop is
        // lost on the dead link.
        if (const uint64_t d = w.nc->session_drops[0].load(std::memory_order_acquire); d != cod_seen) {
            cod_seen = d;
            for (const uint8_t* p = vi[0].peek(len, tag); p != nullptr; p = vi[0].peek(len, tag)) {
                arrived(0, p, len);
                vi[0].consume(len);
                ++lost_in_flight;
            }
            w.nc->venue_cod_canceled[0].fetch_add(v0->trigger_cancel_on_disconnect(now, false),
                                                  std::memory_order_relaxed);
            w.nc->venue_lost_in_flight[0].store(lost_in_flight, std::memory_order_relaxed);
            work = true;
        }
        if (w.nc->fault_sim_md_silent_ms.load(std::memory_order_relaxed) != 0) {  // no write in every loop
            md_silent_until = now + w.nc->fault_sim_md_silent_ms.exchange(0) * 1'000'000ULL;
        }
        if (line_b_from == ~0ULL && now >= next_old_hb) {
            uint8_t pkt[md::kMoldUdp64HeaderSize];
            md::MoldUdp64PacketBuilder b(pkt, sizeof(pkt), old_md_session.data(), old_md_next);
            (void)md_b.write(pkt, b.finalize());
            next_old_hb = now + 1'000'000;
        }
        if (now >= last_md_ns + 100'000'000ULL) {
            v0->emit_md_heartbeat();  // a quiet market is not a dead line
        }
        if (frozen && now >= next_idle_hb) {
            // Drain: MoldUDP64 idle heartbeat (next sequence number) on both lines, so md-gw can
            // see - and declare - a loss of the last packets before the feed went quiet.
            v0->emit_md_heartbeat();
            next_idle_hb = now + 1'000'000;
        }
        // Fault injection: venue 0 matches nothing for N ms while its session still answers.
        if (const uint32_t ms = w.nc->fault_sim_hold_orders_ms.exchange(0); ms != 0) {
            orders_held_until = now + ms * 1'000'000ULL;
        }
        if (now >= orders_held_until && !held_orders.empty()) {
            for (const auto& m : held_orders) {
                read_ouch_client(m.data(), m.size());
            }
            held_orders.clear();
        }
        for (unsigned v = 0; v < 2 && !frozen; ++v) {
            for (int k = 0; k < 64 && !silent[v]; ++k) {
                const uint64_t looked_ns = arrivals.on() ? xproc_now_ns() : 0;
                const uint8_t* p = vi[v].peek(len, tag);
                if (p == nullptr) {
                    arrivals.empty(v, looked_ns);
                    break;
                }
                if (v == 0 && w.nc->session_down[0].load(std::memory_order_acquire) != 0) {
                    if (w.nc->session_drops[0].load(std::memory_order_acquire) != cod_seen) {
                        break;  // a fresh drop: the next pass runs the disconnect (bytes lost) first
                    }
                    w.nc->gw_sent_while_down[0].fetch_add(1, std::memory_order_relaxed);  // must stay 0
                }
                arrived(v, p, len);
                if (v == 0 && now < orders_held_until && sup::is_order_message(0, p, len)) {
                    held_orders.emplace_back(p, p + len);
                } else if (v == 0) {
                    read_ouch_client(p, len);
                } else {
                    read_fix_client(p, len);
                }
                vi[v].consume(len);
                work = true;
            }
        }
        // HAL-01: orders the hardware put on the venue 0 wire (Eth/IPv4/TCP + SoupBinTCP/OUCH).
        // The simulator books them in the venue 0 session; their reports reach the core through
        // ord-gw and the drop copy like any other order of that session.
        for (int k = 0; k < 64 && !frozen; ++k) {
            const uint64_t looked_ns = arrivals.on() ? xproc_now_ns() : 0;
            const uint8_t* p = hwt.peek(len, tag);
            if (p == nullptr) {
                arrivals.empty(2, looked_ns);
                break;
            }
            if (len > hal::kOrderPayloadOff && ouch_open) {
                arrived(2, p, len);
                (void)v0->on_client_wire_bytes(p + hal::kOrderPayloadOff, len - hal::kOrderPayloadOff, now);
            }
            hwt.consume(len);
            work = true;
        }
        // GW-01: open-order queries. Client bytes already written before the query are processed
        // first (the gateway wrote them earlier), so the snapshot covers every order it sent.
        for (unsigned v = 0; v < 2; ++v) {
            const uint8_t* q = silent[v] ? nullptr : vq[v].peek(len, tag);
            if (q == nullptr || (v == 0 && now < orders_held_until)) {
                continue;
            }
            VenueQueryWire req{};
            std::memcpy(&req, q, std::min(len, sizeof(req)));
            vq[v].consume(len);
            if (const uint32_t ms = w.nc->fault_sim_mute_queries_ms[v].exchange(0); ms != 0) {
                queries_mute_until[v] = now + ms * 1'000'000ULL;
            }
            if (now < queries_mute_until[v]) {
                continue;  // fault injection; ord-gw asks again
            }
            for (const uint8_t* p = vi[v].peek(len, tag); p != nullptr; p = vi[v].peek(len, tag)) {
                arrived(v, p, len);
                if (v == 0) {
                    read_ouch_client(p, len);
                } else {
                    read_fix_client(p, len);
                }
                vi[v].consume(len);
            }
            if (v == 1 && fix_unreconciled) {
                fix_unreconciled = false;
                w.nc->venue_new_before_recon.fetch_add(v1->orders_received() + v1->replaces_received() - fix_orders_at_logon,
                                                       std::memory_order_relaxed);
            }
            const Truth& t = truth[v];
            const VenueQueryHdrWire h{req.request, vo[v].write_pos(), t.net, static_cast<uint32_t>(t.live.size()), v};
            pipe_write_blocking(vr[v], &h, sizeof(h), 1);
            std::array<VenueQueryRowWire, 128> chunk{};
            std::size_t c = 0;
            for (const auto& [clord, o] : t.live) {
                chunk[c++] = VenueQueryRowWire{clord, o.price, o.leaves, static_cast<uint8_t>(o.side), {}};
                if (c == chunk.size()) {
                    pipe_write_blocking(vr[v], chunk.data(), c * sizeof(VenueQueryRowWire), 2);
                    c = 0;
                }
            }
            if (c > 0) {
                pipe_write_blocking(vr[v], chunk.data(), c * sizeof(VenueQueryRowWire), 2);
            }
            pipe_write_blocking(vr[v], &h, sizeof(h), 3);
            work = true;
        }
        // Fault injection: more price levels than a book holds outside its window (venue 0).
        if (const uint32_t n = w.nc->fault_sim_far_levels.exchange(0); n != 0) {
            constexpr uint64_t kFirstId = 0x7F00'0000'0000'0000ULL;
            const bool enter = n != UINT32_MAX;
            for (uint32_t i = 0; enter && i < n; ++i) {
                exec::OuchEnterOrder e{};
                e.client_order_id = kFirstId + far_levels++;
                e.side = protocol::Side::BUY;
                e.qty = 1;
                e.price_ticks = 10'000 + 200 * static_cast<int64_t>(i);
                e.instrument_id = sup::kInstrument;
                e.order_type = exec::OuchOrderType::LIMIT;
                e.tif = exec::OuchTif::DAY;
                e.firm_id = sim::ExchangeSimulator::kBackgroundFirmId;
                v0->submit_enter(e, now, false);
            }
            for (; !enter && far_levels != 0; --far_levels) {
                v0->submit_cancel(exec::OuchCancelOrder{kFirstId + far_levels - 1, 0, sup::kInstrument}, now, false);
            }
            work = true;
        }
        // Fault injection: resting client orders entered outside every gateway session (venue 0).
        // Far from the touch so they stay live; ids decode to strategy 0 with a foreign generation.
        if (const uint32_t n = w.nc->fault_sim_foreign_orders[0].exchange(0); n != 0) {
            for (uint32_t i = 0; i < n; ++i) {
                exec::OuchEnterOrder e{};
                e.client_order_id = exec::OrderIdCodec::encode(static_cast<uint8_t>(w.nc->boot_epoch), 0,
                                                               static_cast<uint8_t>(exec::OrderIdCodec::kGatewayMask),
                                                               0xF0000U + foreign_seq++);
                e.side = protocol::Side::BUY;
                e.qty = 1;
                e.price_ticks = 50'000;
                e.instrument_id = sup::kInstrument;
                e.order_type = exec::OuchOrderType::LIMIT;
                e.tif = exec::OuchTif::DAY;
                foreign_entry = true;
                v0->submit_enter(e, now, true);
                foreign_entry = false;
            }
            work = true;
        }
        uint64_t snap_request = 0;  // the newest one: md-gw gave up on those before
        for (const uint8_t* p = snq.peek(len, tag); p != nullptr; p = snq.peek(len, tag)) {
            std::memcpy(&snap_request, p, std::min(len, sizeof(snap_request)));
            snq.consume(len);
        }
        if (snap_request != 0) {
            const auto snap = v0->capture_l3_snapshot();
            SnapHdrWire h{snap_request, snap.as_of_seq, snap.last_trade_price_ticks, snap.last_trade_qty, snap.total_volume,
                          snap.instrument_id, static_cast<uint32_t>(snap.orders.size()), {}, {}};
            std::memcpy(h.session, v0->md_session().data(), sizeof(h.session));
            pipe_write_blocking(sns, &h, sizeof(h), 1);
            std::array<SnapOrderWire, 128> chunk{};
            std::size_t c = 0;
            for (const auto& o : snap.orders) {
                chunk[c++] = SnapOrderWire{o.exchange_order_ref, o.price_ticks, o.qty, static_cast<uint8_t>(o.side), {}};
                if (c == chunk.size()) {
                    pipe_write_blocking(sns, chunk.data(), c * sizeof(SnapOrderWire), 2);
                    c = 0;
                }
            }
            if (c > 0) {
                pipe_write_blocking(sns, chunk.data(), c * sizeof(SnapOrderWire), 2);
            }
            const uint8_t end = 1;
            pipe_write_blocking(sns, &end, 1, 3);
            ++snaps;
            work = true;
        }
        if (now >= next_fix_timer && !silent[1]) {
            v1->on_timer(now);
            next_fix_timer = now + 100'000'000;
        }
        if (const uint64_t rec = w.nc->fault_sim_no_positions.load(std::memory_order_relaxed) != 0 ? 0 : incarnation;
            LLTS_UNLIKELY(rec != position_record)) {
            position_record = new_record(rec);
        }
        for (unsigned v = 0; v < 2; ++v) {
            if (LLTS_UNLIKELY(w.nc->fault_sim_untold_fill[v].load(std::memory_order_relaxed) != 0)) {
                truth[v].net += w.nc->fault_sim_untold_fill[v].exchange(0);
                (void)new_record(position_record);
            }
        }
        if (now >= next_pub || last_pass) {
            w.stat(sup::stat::kSimMdPackets, md_packets);
            w.stat(sup::stat::kSimDropA, drop_a);
            w.stat(sup::stat::kSimDropB, drop_b);
            w.stat(sup::stat::kSimDropBoth, drop_both);
            w.stat(sup::stat::kSimSnapshotsServed, snaps);
            w.nc->sim_msgs.store(sim_msgs, std::memory_order_relaxed);
            w.nc->sim_packets.store(md_packets, std::memory_order_relaxed);
            w.nc->sim_lost_both_msgs.store(lost_both_msgs, std::memory_order_relaxed);
            w.nc->sim_pipe_full.store(pipe_full, std::memory_order_relaxed);
            w.nc->sim_max_lag_ns.store(max_lag, std::memory_order_relaxed);
            w.nc->sim_late_steps.store(late_steps, std::memory_order_relaxed);
            w.nc->sim_rejects_injected[0].store(v0->injected_rejects(), std::memory_order_relaxed);
            for (unsigned v = 0; v < 2; ++v) {
                w.nc->venue_net_fill[v].store(truth[v].net, std::memory_order_relaxed);
                w.nc->venue_acks[v].store(truth[v].acks, std::memory_order_relaxed);
                w.nc->venue_duplicate_orders[v].store(truth[v].dups, std::memory_order_relaxed);
                w.nc->venue_live_client_orders[v].store(truth[v].live.size(), std::memory_order_relaxed);
                w.nc->sim_dropcopy_published[v].store(truth[v].dc_published, std::memory_order_relaxed);
                w.nc->sim_dropcopy_overflow[v].store(truth[v].dc_overflow, std::memory_order_relaxed);
            }
            if (arrivals.on()) {
                w.nc->venue_peak_msgs_per_s_account.store(arrivals.peak_account(), std::memory_order_relaxed);
                for (unsigned v = 0; v < 2; ++v) {
                    w.nc->venue_peak_msgs_per_s[v].store(arrivals.peak(v), std::memory_order_relaxed);
                    w.nc->venue_msgs[v].store(arrivals.messages(v), std::memory_order_relaxed);
                }
            }
            next_pub = now + 1'000'000;
            if (frozen) {
                // Counters above are final (no flow, no client orders): release them.
                w.nc->sim_frozen.store(1, std::memory_order_release);
            }
        }
        w.idle(work);
    }
    return 0;
}

// ---------------------------------------------------------------------------------------------
// md-gw: A/B arbitration -> gap recovery -> L3 book -> 256B MarketBook5Snapshot on SPMC ring
// ---------------------------------------------------------------------------------------------
int run_md_gw(WorkerCtx& w) {
    ipc::ShmBytePipe md_a, md_b, snq, sns;
    ipc::ShmSpmcRing mkt;
    if (!attach_ring(md_a, w.names.get(sup::kShmMdLineA)) || !attach_ring(md_b, w.names.get(sup::kShmMdLineB)) ||
        !attach_ring(snq, w.names.get(sup::kShmSnapReq)) || !attach_ring(sns, w.names.get(sup::kShmSnapResp)) ||
        !attach_ring(mkt, w.names.get(sup::kShmMarket))) {
        return 2;
    }
    if (!mkt.producer_bind(static_cast<int32_t>(::getpid()))) {
        return 3;
    }
    const uint64_t generation = w.slot->generation.load();
    auto market = std::make_unique<capture::Market>(generation);
    auto& arb = market->arb;
    auto& gap = market->gap;
    auto md_lat = std::make_unique<telemetry::LatencyHistogram>();
    // Hybrid journaling: md-gw records its own raw inputs (A/B datagrams with receive time,
    // arbiter polls, snapshot recovery) into <capture>/market. Append precedes apply, so every
    // publication is reproducible from the records before it. The core records only which
    // publication it consumed (MARKET_READ), see persistence/node_replay.hpp.
    capture::Journal raw;
    const std::string mdir = capture::capture_dir(w.run_dir, w.nc->boot_epoch) + "/market";
    const auto scan = capture::reopen(raw, capture::market_config(mdir), xproc_now_ns());
    bool recording = scan.status == persistence::JournalScanStatus::OK &&
                     scan.last_valid_seq >= w.nc->raw_durable.load() &&
                     raw.append_pod(xproc_now_ns(), Kind::MD_START,
                                    capture::Start{capture::kVersion, w.nc->capture_id, generation, 0}) != 0;
    auto failed = [&] {
        if (recording) {
            say("[md-gw] market capture failed in %s -> CANCEL_ONLY (journal fault)", mdir.c_str());
        }
        recording = false;
        capture::fault(*w.nc);
    };
    if (!recording) {
        failed();
    }
    // A fenced (zombie) producer publishes nothing; the capture still holds the inputs.
    auto publish = [&](const protocol::MarketBook5Snapshot& snap) { (void)mkt.publish(snap); };
    auto input = [&](Kind kind, uint64_t ts, const uint8_t* d = nullptr, std::size_t n = 0) {
        if (recording && (n > UINT16_MAX || raw.append(ts, kind, d, static_cast<uint16_t>(n)) == 0)) {
            failed();
        }
        (void)market->apply(kind, ts, d, n, publish);
    };
    // The time for what is received now. If md-gw stood still since it looked last, that first ends what it had.
    common::PauseWatch pause(w.nc->pause_limit_ns, xproc_now_ns());
    bool snap_inflight = false;
    auto receive_time = [&] {
        const uint64_t t = xproc_now_ns();
        if (LLTS_UNLIKELY(pause.due(t)) && pause.look(t)) {
            w.paused(pause.gap_ns());
            input(Kind::MD_PAUSED, t);
            snap_inflight = false;  // an answer to a question from before does not count
        }
        return t;
    };
    auto packet = [&](Kind kind, const uint8_t* d, std::size_t n) {
        const auto before = market->published;
        const uint64_t received = receive_time();
        input(kind, received, d, n);
        if (market->published > before && n >= 33 && common::load_be16(d + 18) != 0 &&
            common::load_be16(d + 18) != 0xFFFFU) {
            constexpr uint64_t kMask48 = (1ULL << 48) - 1U;
            const uint64_t ts = common::load_be48(d + 22 + 5);
            const uint64_t lat = (xproc_now_ns() - ts) & kMask48;
            if (lat < (1ULL << 40)) md_lat->record(lat);
        }
    };
    uint64_t snap_req_ns = 0, snap_requests = 0, restarts = 0;
    sup::MdFeed& feed = w.nc->md_feed;
    uint64_t line_packets[2]{};
    uint64_t next_pub = 0, md_pub_ticks = 0;
    uint64_t last_stale_pub_ns = 0, stale_published = 0;
    bool ready = false, was_valid = false;  // also covers a restarted md-gw before its first snapshot
    uint64_t lag_since = 0, lag_sent = 0, lag_packets = 0;  // fault_md_gw_lag_ms
    double lag_rate = 0;                                    // of the feed, packets per ns on both lines
    HotAllocGuard alloc_guard;
    while (!w.stop()) {
        alloc_guard.arm_if_node_armed(w);
        bool work = false;
        const uint64_t now = receive_time();
        w.heartbeat();
        mkt.heartbeat(now);
        std::size_t len = 0;
        uint32_t tag = 0;
        const uint32_t lag_ms = w.nc->fault_md_gw_lag_ms.load(std::memory_order_relaxed);
        uint64_t budget = UINT64_MAX;
        if (LLTS_UNLIKELY(lag_ms != 0)) {
            const uint64_t lag = lag_ms * 1'000'000ULL;
            if (lag_since == 0) {
                lag_since = now;
                lag_sent = w.nc->sim_packets.load(std::memory_order_relaxed);
                lag_rate = 0;
            }
            ::usleep(100);
            if (now < lag_since + lag) {
                continue;
            }
            if (lag_rate == 0) {
                const uint64_t sent = w.nc->sim_packets.load(std::memory_order_relaxed);  // from 0 if the venue restarted
                lag_packets = arb.packets();
                lag_rate = 2.0 * static_cast<double>(1 + sent - (sent < lag_sent ? 0 : lag_sent)) / static_cast<double>(lag);
            }
            if (md_a.peek(len, tag) == nullptr && md_b.peek(len, tag) == nullptr) {
                lag_since = 0;
                w.nc->fault_md_gw_lag_ms.store(0, std::memory_order_release);
            } else {
                const auto t = static_cast<double>(now - lag_since - lag);
                budget = lag_packets + static_cast<uint64_t>(lag_rate * t * (1.5 + t / static_cast<double>(lag)));
            }
        }
        for (int k = 0; k < 32 && LLTS_LIKELY(arb.packets() < budget); ++k) {
            bool any = false;
            if (const uint8_t* p = md_a.peek(len, tag); p != nullptr) {
                packet(Kind::MD_A, p, len);
                md_a.consume(len);
                any = true;
            }
            if (const uint8_t* p = md_b.peek(len, tag); p != nullptr) {
                packet(Kind::MD_B, p, len);
                md_b.consume(len);
                any = true;
            }
            if (!any) {
                break;
            }
            work = true;
        }
        // on_packet() above may have opened a gap *after* the start of this batch.
        // Polling with the earlier time would underflow the unsigned elapsed time.
        if (arb.gap_open()) input(Kind::MD_POLL, receive_time());

        // A valid book that gets nothing new is not trusted any longer.
        if (const auto why = market->check(now); why != capture::MarketDown::NONE) {
            input(why == capture::MarketDown::STALLED ? Kind::MD_STALLED : Kind::MD_SILENT, now);
        }
        // Snapshot recovery (both lines missed the same range, fresh start mid-stream, the feed started
        // over, or the book had no room for an order).
        if (arb.stats().restarts != restarts) {
            restarts = arb.stats().restarts;
            snap_inflight = false;  // what was asked for before is about the old feed
            feed.restart_reason.store(static_cast<uint32_t>(arb.last_restart()), std::memory_order_relaxed);
            feed.restart_ns.store(market->restarted_ns(), std::memory_order_relaxed);
            feed.restarts.fetch_add(1, std::memory_order_release);
        }
        if (market->wants_snapshot(now, snap_req_ns, snap_inflight)) {
            const uint64_t req = (generation << 32U) | ++snap_requests;
            if (snq.write(&req, sizeof(req), 0)) {
                snap_inflight = true;
                snap_req_ns = now;
                input(Kind::MD_REQUEST, now, reinterpret_cast<const uint8_t*>(&req), sizeof(req));
            }
        }
        while (const uint8_t* p = sns.peek(len, tag)) {
            if (tag == 3) snap_inflight = false;
            input(tag == 1 ? Kind::MD_SNAPSHOT_HEADER : tag == 2 ? Kind::MD_SNAPSHOT_ORDERS : Kind::MD_SNAPSHOT_END,
                  now, p, len);
            sns.consume(len);
            work = true;
        }
        const bool valid = gap.is_book_valid();
        if (valid && !was_valid) {
            feed.session.store(md::session_hash(arb.session()), std::memory_order_relaxed);
            feed.numbering.store(feed.restarts.load(std::memory_order_relaxed), std::memory_order_relaxed);
        } else if (!valid && was_valid) {
            feed.unsynced_ns.store(xproc_now_ns(), std::memory_order_relaxed);
        }
        // Core reads it in every loop: written only if it is not what it should be. Compared with what is there and not
        // with was_valid, so that whatever an md-gw before this one or the supervisor has left is put right.
        if (const uint32_t synced = valid ? 1U : 0U; w.nc->md_synced.load(std::memory_order_relaxed) != synced) {
            w.nc->md_synced.store(synced, std::memory_order_release);
        }
        // RSK-02: while the book is not valid (gap declared, waiting for a snapshot) publish a
        // FLAG_STALE snapshot on the transition and then every 50 ms, so core blocks new
        // opening orders and strategies stop quoting on that instrument.
        if (!valid && (was_valid || now - last_stale_pub_ns > 50'000'000ULL)) {
            const auto snap = market->make_stale_snapshot(now);
            (void)mkt.publish(snap);
            ++stale_published;
            last_stale_pub_ns = now;
        }
        was_valid = valid;
        if (valid && !ready) {
            ready = true;
            w.set_ready();
        }
        if (now >= next_pub) {
            w.nc->raw_durable.store(raw.durable_seq(), std::memory_order_relaxed);
            const auto& st = arb.stats();
            feed.since_ns.store(market->changed_ns(), std::memory_order_relaxed);
            feed.last_new_ns.store(arb.progress_ns(), std::memory_order_relaxed);
            for (unsigned l = 0; l < 2; ++l) {
                if (st.line[l].packets != line_packets[l]) {
                    line_packets[l] = st.line[l].packets;
                    feed.last_rx_ns[l].store(now, std::memory_order_relaxed);
                }
                feed.line_other[l].store(arb.line_followed(static_cast<md::FeedLine>(l)) ? 0U : 1U, std::memory_order_relaxed);
            }
            feed.other_packets.store(st.line[0].other_feed_packets + st.line[1].other_feed_packets, std::memory_order_relaxed);
            feed.down.store(static_cast<uint32_t>(market->down()), std::memory_order_release);
            w.stat(sup::stat::kMdForwarded, st.msgs_forwarded);
            w.stat(sup::stat::kMdGapsFilled, st.single_line_gaps_filled);
            w.stat(sup::stat::kMdGapsDeclared, st.gaps_declared);
            w.stat(sup::stat::kMdSnapshotsApplied, market->snapshots);
            w.stat(sup::stat::kMdPublished, market->published);
            w.stat(sup::stat::kMdLineAWins, st.line[0].msgs_won);
            w.stat(sup::stat::kMdLineBWins, st.line[1].msgs_won);
            w.nc->md_fwd_msgs.store(st.msgs_forwarded, std::memory_order_relaxed);
            w.nc->md_gap_msgs.store(st.gap_msgs_declared, std::memory_order_relaxed);
            w.nc->md_snapshots.store(market->snapshots, std::memory_order_relaxed);
            w.nc->md_snap_skipped_msgs.store(st.snapshot_skipped_msgs, std::memory_order_relaxed);
            w.nc->md_dup_msgs.store(st.line[0].msgs_duplicate + st.line[1].msgs_duplicate, std::memory_order_relaxed);
            w.nc->md_stale_published.store(stale_published, std::memory_order_relaxed);
            w.nc->md_orders_left_out.store(market->orders_left_out(), std::memory_order_relaxed);
            w.nc->md_incomplete_books.store(gap.incomplete_books(), std::memory_order_relaxed);
            w.nc->md_snapshots_not_fitting.store(gap.snapshots_not_fitting(), std::memory_order_relaxed);
            alloc_guard.publish(w);
            if ((++md_pub_ticks & 15U) == 0) {
                w.nc->md_lat_count.store(md_lat->count(), std::memory_order_relaxed);
                w.nc->md_lat_p50.store(md_lat->percentile(50.0), std::memory_order_relaxed);
                w.nc->md_lat_p99.store(md_lat->percentile(99.0), std::memory_order_relaxed);
                w.nc->md_lat_p999.store(md_lat->percentile(99.9), std::memory_order_relaxed);
                w.nc->md_lat_p9999.store(md_lat->percentile(99.99), std::memory_order_relaxed);
                w.nc->md_lat_max.store(md_lat->max_ns(), std::memory_order_relaxed);
            }
            next_pub = now + 1'000'000;
        }
        w.idle(work);
    }
    alloc_guard.disarm(w);
    if (recording && raw.append_pod(xproc_now_ns(), Kind::MD_END, market->published) != 0 && raw.flush_sync() &&
        capture::sync_segments(mdir)) {
        w.nc->raw_durable.store(raw.durable_seq());
        w.nc->raw_segments.store(raw.current_segment_id() + 1);
        w.nc->raw_done.store(1);
    } else {
        failed();
    }
    // Final ledger for the summary: what was accounted for up to shutdown, not up to 1 ms before.
    const auto& st = arb.stats();
    w.nc->md_fwd_msgs.store(st.msgs_forwarded, std::memory_order_relaxed);
    w.nc->md_gap_msgs.store(st.gap_msgs_declared, std::memory_order_relaxed);
    w.nc->md_snapshots.store(market->snapshots, std::memory_order_relaxed);
    w.nc->md_snap_skipped_msgs.store(st.snapshot_skipped_msgs, std::memory_order_relaxed);
    return 0;
}

// ---------------------------------------------------------------------------------------------
// strategy: reads SPMC market ring, quotes, writes intents to its own SPSC ring.
//   strategy 0: passive market maker one tick behind the touch
//   strategy 1: joins the touch and periodically sends an aggressive IOC that would trade
//               against strategy 0's quotes -> exercised by cross-strategy STP in core
// ---------------------------------------------------------------------------------------------
int run_strategy(WorkerCtx& w, unsigned sid) {
    ipc::ShmSpmcRing mkt;
    ipc::ShmSpscRing intents, fills;
    if (!attach_ring(mkt, w.names.get(sup::kShmMarket)) || !attach_ring(intents, w.names.get(sup::kShmIntent, sid)) ||
        !attach_ring(fills, w.names.get(sup::kShmFill, sid))) {
        return 2;
    }
    if (!intents.producer_bind(static_cast<int32_t>(::getpid()))) {
        return 3;
    }
    fills.consumer_bind(static_cast<int32_t>(::getpid()));
    const auto gen = static_cast<uint8_t>(w.slot->generation.load() & 63U);  // PRNG seed only
    // IPC-04: (boot_epoch, incarnation) are both encoded, see node_order_ids.hpp
    exec::OrderIdGenerator ids =
        sup::strategy_order_ids(w.nc->boot_epoch, w.slot->generation.load(), static_cast<uint8_t>(sid));
    auto cur = mkt.cursor_at_latest();

    struct Local {
        uint64_t clord;
        int64_t price;
        uint8_t side;
        bool live;
        bool cancel_sent;
    };
    std::array<Local, 64> book{};
    uint64_t intents_sent = 0, snaps = 0, reports = 0, tick = 0;
    sim::FastPrng rng(0xC0FFEE + sid * 7919U + gen);

    auto live_count = [&](uint8_t side) {
        int n = 0;
        for (const auto& o : book) {
            n += (o.live && o.side == side && !o.cancel_sent) ? 1 : 0;
        }
        return n;
    };
    auto send = [&](uint8_t action, uint64_t clord, uint8_t side, int64_t px, int64_t qty, uint8_t tif,
                    const protocol::EventHeader& trig) {
        protocol::OrderIntent in{};
        in.header = protocol::make_header<protocol::OrderIntent>(trig.seq, trig.ts_ns, 0);
        in.client_order_id = clord;
        in.orig_client_order_id = action == static_cast<uint8_t>(protocol::OrderAction::CANCEL) ? clord : 0;
        in.price_ticks = px;
        in.qty = qty;
        in.instrument_id = sup::kInstrument;
        in.side = side;
        in.action = action;
        in.tif = tif;
        in.strategy_id = static_cast<uint8_t>(sid);
        if (intents.try_push(in)) {
            ++intents_sent;
            return true;
        }
        return false;
    };

    bool ready = false;
    uint64_t next_pub = 0, last_quote_ns = 0;
    common::PauseWatch pause(w.nc->pause_limit_ns, xproc_now_ns());
    uint64_t md_from = 0;  // market data received by md-gw until then is not used
    alignas(64) protocol::MarketBook5Snapshot snap{};
    HotAllocGuard alloc_guard;
    while (!w.stop()) {
        alloc_guard.arm_if_node_armed(w);
        bool work = false;
        const uint64_t now = xproc_now_ns();
        w.heartbeat();
        intents.heartbeat(now);
        if (LLTS_UNLIKELY(pause.due(now)) && pause.look(now)) {
            w.paused(pause.gap_ns());
            md_from = now;
        }
        protocol::ExecutionReport r{};
        while (fills.try_pop(r)) {
            ++reports;
            for (auto& o : book) {
                if (o.live && o.clord == r.client_order_id) {
                    const auto et = static_cast<protocol::ExecType>(r.exec_type);
                    if (et == protocol::ExecType::FILL || et == protocol::ExecType::CANCELED ||
                        et == protocol::ExecType::REJECTED || et == protocol::ExecType::EXPIRED) {
                        o.live = false;
                    } else if (et == protocol::ExecType::CANCEL_REJECTED) {
                        o.cancel_sent = false;
                    }
                }
            }
            work = true;
        }
        std::size_t bytes = 0;
        bool have = false;
        const uint64_t md_until = w.nc->pause_limit_ns != 0 ? now + w.nc->pause_limit_ns : UINT64_MAX;
        for (int k = 0; k < 256; ++k) {
            const Status st = mkt.try_read(cur, &snap, sizeof(snap), bytes);
            if (st == Status::OK) {
                have = bytes == sizeof(snap) && snap.header.ts_ns > md_from && snap.header.ts_ns <= md_until;
                continue;
            }
            if (st == Status::OVERRUN || st == Status::EPOCH_CHANGED) {
                mkt.resync(cur);  // slow consumer / md-gw restarted: jump to latest
            }
            break;
        }
        if (have) {
            ++snaps;
            work = true;
        }
        if (!ready && snaps >= 20) {
            ready = true;
            w.set_ready();
        }
        const bool may_trade = ready && sup::exit_gate_open(*w.nc) && w.nc->quiesce.load(std::memory_order_relaxed) == 0;
        if (have && may_trade && snap.bid_levels > 0 && snap.ask_levels > 0 &&
            (snap.header.flags & protocol::FLAG_STALE) == 0) {
            ++tick;
            const int64_t bid = snap.bids[0].price_ticks;
            const int64_t ask = snap.asks[0].price_ticks;
            const auto BUY = static_cast<uint8_t>(protocol::Side::BUY);
            const auto SELL = static_cast<uint8_t>(protocol::Side::SELL);
            const auto DAY = static_cast<uint8_t>(protocol::TimeInForce::DAY);
            const auto NEW = static_cast<uint8_t>(protocol::OrderAction::NEW);
            const auto CXL = static_cast<uint8_t>(protocol::OrderAction::CANCEL);
            // Cancel stale quotes (> 3 ticks from the touch)
            for (auto& o : book) {
                if (o.live && !o.cancel_sent) {
                    const int64_t ref = o.side == BUY ? bid : ask;
                    if (o.price > ref + 3 || o.price < ref - 3) {
                        if (send(CXL, o.clord, o.side, o.price, 0, DAY, snap.header)) {
                            o.cancel_sent = true;
                        }
                    }
                }
            }
            const int64_t off = sid == 0 ? 1 : 0;
            const uint64_t qgap = w.nc->strat_quote_interval_ns;
            auto place = [&](uint8_t side, int64_t px, int64_t qty, uint8_t tif) {
                if (qgap != 0) {
                    if (now - last_quote_ns < qgap) {
                        return;  // Phase 4 order-rate throttle (--quote-interval-us)
                    }
                    last_quote_ns = now;
                }
                for (auto& o : book) {
                    if (!o.live) {
                        const uint64_t id = ids.next();
                        if (send(NEW, id, side, px, qty, tif, snap.header)) {
                            if (tif == DAY) {
                                o = Local{id, px, side, true, false};
                            }
                        }
                        return;
                    }
                }
            };
            if (live_count(BUY) < 2 && (tick % 3U) == 0) {
                place(BUY, bid - off, 1 + static_cast<int64_t>(rng.uniform(5)), DAY);
            }
            if (live_count(SELL) < 2 && (tick % 3U) == 1) {
                place(SELL, ask + off, 1 + static_cast<int64_t>(rng.uniform(5)), DAY);
            }
            if (sid == 1 && (tick % 50U) == 7) {
                // Aggressive sweep: sells through the bid by 2 ticks -> crosses strategy 0's bid.
                place(SELL, bid - 2, 1 + static_cast<int64_t>(rng.uniform(3)),
                      static_cast<uint8_t>(protocol::TimeInForce::IOC));
            }
        }
        if (now >= next_pub) {
            int live = 0;
            for (const auto& o : book) {
                live += o.live ? 1 : 0;
            }
            w.stat(sup::stat::kStratIntents, intents_sent);
            w.stat(sup::stat::kStratSnapshots, snaps);
            w.stat(sup::stat::kStratReports, reports);
            w.stat(sup::stat::kStratLive, static_cast<uint64_t>(live));
            alloc_guard.publish(w);
            next_pub = now + 1'000'000;
        }
        w.idle(work);
    }
    alloc_guard.disarm(w);
    return 0;
}

// Hosted strategy (R2-5): a StrategyConcept strategy from the registry behind StrategyHost.
// Same rings, binding, warm-up and trading gate as the demo loop above.
int run_hosted(WorkerCtx& w, unsigned sid, sup::StrategyMain main) {
    ipc::ShmSpmcRing mkt;
    ipc::ShmSpscRing intents, fills;
    if (!attach_ring(mkt, w.names.get(sup::kShmMarket)) || !attach_ring(intents, w.names.get(sup::kShmIntent, sid)) ||
        !attach_ring(fills, w.names.get(sup::kShmFill, sid))) {
        return 2;
    }
    if (!intents.producer_bind(static_cast<int32_t>(::getpid()))) {
        return 3;
    }
    fills.consumer_bind(static_cast<int32_t>(::getpid()));
    struct Node {
        WorkerCtx* w;
        unsigned sid;
        HotAllocGuard alloc_guard;
    } node{&w, sid, {}};
    sup::StrategyProcessIo io{};
    io.market = &mkt;
    io.intents = &intents;
    io.fills = &fills;
    io.host.instrument_id = sup::kInstrument;
    io.host.strategy_id = static_cast<uint8_t>(sid);
    io.host.max_msgs_per_sec = w.nc->strategy_msgs_per_sec[sid];
    io.host.burst = w.nc->strategy_burst[sid];
    io.rate_for = [](void* p, uint8_t member_sid) {
        const NodeControl& nc = *static_cast<Node*>(p)->w->nc;
        return sup::MessageRate{nc.strategy_msgs_per_sec[member_sid], nc.strategy_burst[member_sid]};
    };
    // IPC-04: (boot_epoch, incarnation) are both encoded, see node_order_ids.hpp
    io.ids = sup::strategy_order_ids(w.nc->boot_epoch, w.slot->generation.load(), static_cast<uint8_t>(sid));
    io.node = &node;
    io.stop = [](void* p) { return static_cast<Node*>(p)->w->stop(); };
    io.heartbeat = [](void* p) { static_cast<Node*>(p)->w->heartbeat(); };
    io.set_ready = [](void* p) { static_cast<Node*>(p)->w->set_ready(); };
    io.may_trade = [](void* p) {
        const NodeControl& nc = *static_cast<Node*>(p)->w->nc;
        return sup::exit_gate_open(nc) && nc.quiesce.load(std::memory_order_relaxed) == 0;
    };
    io.market_down = [](void* p) { return sup::market_data_down(*static_cast<Node*>(p)->w->nc); };
    io.core_position = [](void* p, uint8_t member_sid) {
        const auto* n = static_cast<Node*>(p);
        return member_sid < sup::kCoreStrategySlots
                   ? n->w->nc->core_strategy_position[member_sid].load(std::memory_order_relaxed)
                   : int64_t{0};
    };
    io.ids_for = [](void* p, uint8_t member_sid) {
        const auto* n = static_cast<Node*>(p);
        return sup::strategy_order_ids(n->w->nc->boot_epoch, n->w->slot->generation.load(), member_sid);
    };
    io.era = [](void* p) {
        const NodeControl& nc = *static_cast<Node*>(p)->w->nc;
        sup::TradingEra e{};
        e.arms = nc.arm_count.load(std::memory_order_relaxed);
        e.core_epoch = nc.ha.fencing_epoch.load(std::memory_order_relaxed);
        for (const auto& d : nc.session_drops) {
            e.session_drops += d.load(std::memory_order_relaxed);
        }
        for (const std::size_t gw : {sup::kSlotOrdGw0, sup::kSlotOrdGw1}) {
            e.session_drops += nc.procs[gw].restarts.load(std::memory_order_relaxed);  // the session died with it
        }
        e.killed_mask = nc.core_strategy_killed_mask.load(std::memory_order_relaxed);
        return e;
    };
    io.idle = [](void* p, bool did_work) { static_cast<Node*>(p)->w->idle(did_work); };
    io.stat = [](void* p, std::size_t i, uint64_t v) { static_cast<Node*>(p)->w->stat(i, v); };
    io.orders_waiting = [](void* p, uint64_t n) {
        const WorkerCtx& c = *static_cast<Node*>(p)->w;
        sup::ProcSlot& s = *(c.stat_page != nullptr ? c.stat_page : c.slot);
        s.orders_waiting.store(n, std::memory_order_relaxed);
        s.orders_waiting_ns.store(c.slot->heartbeat_ns.load(std::memory_order_relaxed), std::memory_order_release);
    };
    io.members_muted = [](void* p, uint32_t mask) {
        static_cast<Node*>(p)->w->slot->members_muted.store(mask, std::memory_order_release);
    };
    io.pause_limit_ns = w.nc->pause_limit_ns;
    io.paused = [](void* p, uint64_t gap_ns) { static_cast<Node*>(p)->w->paused(gap_ns); };
    io.loop_begin = [](void* p) {
        auto* n = static_cast<Node*>(p);
        n->alloc_guard.arm_if_node_armed(*n->w);
    };
    io.publish = [](void* p) {
        auto* n = static_cast<Node*>(p);
        n->alloc_guard.publish(*n->w);
    };
    io.finish = [](void* p) {
        auto* n = static_cast<Node*>(p);
        n->alloc_guard.disarm(*n->w);
    };
    return main(io);
}

int run_strategy_slot(WorkerCtx& w, unsigned sid) {
    const std::string_view name(w.nc->strategy_name[sid]);
    const sup::StrategyRegistration* e =
        sup::find_strategy(node_registry::kNodeStrategies, name.empty() ? std::string_view("demo") : name);
    if (e == nullptr) {
        say("[llts] strategy %u: unknown registry entry '%.*s'", sid, static_cast<int>(name.size()),
                     name.data());
        return 4;
    }
    return e->main == nullptr ? run_strategy(w, sid) : run_hosted(w, sid, e->main);
}

// Live side of capture::Decisions: record into the WAL (enqueue only, never waits), then
// hand to the rings. A NEW that could not be enqueued is never routed; cancels and reports
// still flow after a marked gap so the node can always flatten.
struct CoreSink {
    capture::Producer& wal;
    ipc::ShmSpscRing* orq;
    ipc::ShmSpscRing* fl;
    WorkerCtx& w;
    // `opening` = NEW or REPLACE (adds exposure); a CANCEL is never refused here.
    bool order(const protocol::OrderIntent& o, bool opening) {
        if (!wal.put(Kind::ORDER_INTENT_WAL, o, xproc_now_ns()) && opening) {
            return false;
        }
        if (opening && w.nc->journal_cancel_only.load(std::memory_order_relaxed) != 0) {
            w.nc->journal_new_while_locked.fetch_add(1, std::memory_order_relaxed);
        }
        push_blocking(orq[o.header.src_id < sup::kNumVenues ? o.header.src_id : 0U], o, w);
        return true;
    }
    void notify(const protocol::ExecutionReport& r, int32_t owner) {
        (void)wal.put(Kind::STRATEGY_OUTPUT, capture::Output{r, owner}, xproc_now_ns());
        // group member sid p + i * kNumStrategies lives in strategy process p
        push_blocking(fl[static_cast<std::size_t>(owner) % sup::kNumStrategies], r, w);
    }
    template <class T>
    void record(Kind k, const T& v) {
        (void)wal.put(k, v, xproc_now_ns());
    }
};

// ---------------------------------------------------------------------------------------------
// core: journal replay -> reconcile -> multi-strategy risk/STP/SOR -> order rings
// ---------------------------------------------------------------------------------------------
int run_core(WorkerCtx& w) {
    ipc::ShmSpscRing in[sup::kNumStrategies], fl[sup::kNumStrategies], orq[sup::kNumVenues], ex[sup::kNumVenues];
    ipc::ShmSpscRing jtp, sc, cc;
    ipc::ShmSpmcRing mkt;
    for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
        if (!attach_ring(in[s], w.names.get(sup::kShmIntent, s)) || !attach_ring(fl[s], w.names.get(sup::kShmFill, s))) {
            return 2;
        }
    }
    ipc::ShmSpscRing dc[sup::kNumVenues];
    for (unsigned v = 0; v < sup::kNumVenues; ++v) {
        if (!attach_ring(orq[v], w.names.get(sup::kShmOrder, v)) || !attach_ring(ex[v], w.names.get(sup::kShmExec, v)) ||
            !attach_ring(dc[v], w.names.get(sup::kShmDropCopy, v))) {
            return 2;
        }
    }
    if (!attach_ring(jtp, w.names.get(sup::kShmJournalTap)) || !attach_ring(sc, w.names.get(sup::kShmSupCmd)) ||
        !attach_ring(cc, w.names.get(sup::kShmCtrlCmd)) || !attach_ring(mkt, w.names.get(sup::kShmMarket))) {
        return 2;
    }
    const auto pid = static_cast<int32_t>(::getpid());
    const std::string cdir = capture::capture_dir(w.run_dir, w.nc->boot_epoch);
    const uint64_t capture_id = w.nc->capture_id;
    auto decisions = std::make_unique<capture::Decisions>();

    // ---------------- SUP-04 (Group C decision 5): primary or hot standby ----------------
    // The first core of a boot claims fencing epoch 1. Every other core incarnation (the
    // standby slot, or any restarted core) is a hot standby: it loads the newest snapshot,
    // applies the durable WAL and then follows journald's replication ring. When the primary's
    // HA heartbeat is older than the takeover timeout it takes the next epoch (CAS), kills the
    // old primary (same host: SIGKILL is the fence for the shared rings, the epoch is the fence
    // at the gateways), waits until the supervisor reaped it and fenced the rings, and continues
    // below exactly like a replacement core - with almost everything already applied.
    auto ha_node = std::make_unique<ha::HaNode>(&w.nc->ha, static_cast<int32_t>(w.slot_idx), pid);
    w.ha_node = ha_node.get();  // heartbeat() refreshes the HA heartbeat once this core is primary
    const bool cold_primary = w.slot_idx == sup::kSlotCore && w.nc->ha.fencing_epoch.load() == 0 &&
                              ha_node->try_acquire_initial(xproc_now_ns());
    uint64_t applied = 0;  // WAL records 1..applied are in `decisions`
    bool prefix_ok = true;
    uint64_t takeover_hb_ns = 0;
    uint64_t apply_count = 0;
    auto apply_record = [&](uint64_t ts, Kind k, const uint8_t* p, uint16_t n) {
        if ((++apply_count & 0x1FFFU) == 0) {
            w.heartbeat();  // long disk catch-ups stay visible to the supervisor's watchdog
        }
        return decisions->restore(ts, k, p, n, capture_id);  // GAP / CORE_STATE: not a restorable prefix
    };
    if (!cold_primary) {
        ipc::ShmSpscRing rpl;
        if (!attach_ring(rpl, w.names.get(sup::kShmReplica, w.slot_idx == sup::kSlotCore ? 0U : 1U))) {
            return 2;
        }
        rpl.consumer_bind(pid);
        applied = capture::load_latest_snapshot(cdir, capture_id, w.nc->journal_durable.load(), decisions);
        w.nc->snapshot_loaded_seq.store(applied, std::memory_order_relaxed);
        uint64_t last_snapshot = applied;
        uint64_t next_disk = 0;
        auto disk_catch_up = [&] {
            const uint64_t through = w.nc->journal_durable.load(std::memory_order_acquire);
            if (!prefix_ok || through <= applied) {
                return;
            }
            next_disk = xproc_now_ns() + 20'000'000ULL;  // a scan at most every 20 ms
            const uint64_t r = capture::apply_durable(cdir + "/journal", applied, through, apply_record);
            w.nc->ha_standby_disk_catchups.fetch_add(1, std::memory_order_relaxed);
            if (r == ~0ULL) {
                prefix_ok = false;  // gapped / damaged: promotion falls back to an empty, faulted core
                say("[core standby] WAL prefix not applicable at %llu -> standby cold",
                             static_cast<unsigned long long>(applied));
            } else {
                applied = r;
            }
        };
        disk_catch_up();
        w.nc->ha_standby_applied.store(applied, std::memory_order_relaxed);
        w.nc->ha_standby_warm.store(prefix_ok ? 1U : 0U, std::memory_order_release);
        w.set_ready();
        const uint64_t takeover_ns = 500'000'000ULL;
        bool promoted = false;
        int32_t old_pid = 0;  // epoch holder we take over from
        while (!w.stop()) {
            const uint64_t now = xproc_now_ns();
            w.heartbeat();
            bool work = false;
            for (int k = 0; k < 256; ++k) {
                const protocol::EventHeader* h = rpl.peek();
                if (h == nullptr) {
                    break;
                }
                capture::Frame f{};
                std::memcpy(&f, h, sizeof(f));
                rpl.consume(h->slot_count);
                work = true;
                if (f.header.seq <= applied) {
                    continue;  // already applied from disk / snapshot
                }
                if (f.header.seq != applied + 1 || f.len > sizeof(f.data)) {
                    // Replication dropped frames: read the range back from disk (rate limited; a
                    // frame still ahead of the disk copy is skipped and read back later).
                    if (xproc_now_ns() >= next_disk) {
                        disk_catch_up();
                    }
                    if (f.header.seq != applied + 1 || f.len > sizeof(f.data)) {
                        continue;
                    }
                }
                if (prefix_ok && !apply_record(f.header.ts_ns, f.kind, f.data, f.len)) {
                    prefix_ok = false;
                }
                applied = f.header.seq;
            }
            if (!work && now >= next_disk && w.nc->journal_durable.load(std::memory_order_acquire) > applied) {
                disk_catch_up();
                next_disk = now + 50'000'000ULL;
            }
            w.nc->ha_standby_applied.store(applied, std::memory_order_relaxed);
            w.nc->ha_standby_warm.store(prefix_ok ? 1U : 0U, std::memory_order_relaxed);
            if (prefix_ok && applied - last_snapshot >= w.nc->snapshot_every && !decisions->reconciling()) {
                if (capture::write_snapshot(cdir, capture_id, applied, *decisions)) {
                    last_snapshot = applied;
                    w.nc->snapshots_written.fetch_add(1, std::memory_order_relaxed);
                    w.nc->snapshot_last_seq.store(applied, std::memory_order_relaxed);
                }
            }
            const uint64_t hb = w.nc->ha.primary_hb_ns.load(std::memory_order_acquire);
            const int32_t bound = w.nc->ha_primary_pid.load(std::memory_order_acquire);
            const int32_t holder = bound > 0 ? bound : w.nc->ha.primary_pid.load(std::memory_order_acquire);
            // maybe_take_over is called every pass: it watches the epoch from the start, so a
            // dead primary is replaced one timeout after its last heartbeat.
            if (hb != 0 && ha_node->maybe_take_over(now, takeover_ns)) {
                takeover_hb_ns = hb;
                old_pid = holder;
                promoted = true;
                break;
            }
            if (!work) {
                sleep_us(200);
            }
        }
        if (!promoted) {
            return 0;
        }
        w.nc->ha_standby_warm.store(0, std::memory_order_relaxed);  // that was this one; until there is another
        w.nc->ha_primary_slot.store(static_cast<uint32_t>(w.slot_idx), std::memory_order_release);
        say("[core %zu] primary heartbeat stale -> took fencing epoch %llu, fencing pid %d", w.slot_idx,
                     static_cast<unsigned long long>(ha_node->epoch()), old_pid);
        if (old_pid > 0 && old_pid != pid) {
            ::kill(old_pid, SIGKILL);  // STONITH (a SIGSTOPped primary dies too)
            while (w.nc->ha_fenced_pid.load(std::memory_order_acquire) != old_pid) {
                if (w.stop()) {
                    return 0;
                }
                w.heartbeat();
                sleep_us(200);
            }
        }
    }
    w.stat_page = &w.nc->procs[sup::kSlotCore];

    for (auto& r : fl) {
        if (!r.producer_bind(pid)) {
            return 3;
        }
    }
    for (auto& r : orq) {
        if (!r.producer_bind(pid)) {
            return 3;
        }
    }
    if (!jtp.producer_bind(pid)) {
        return 3;
    }
    for (auto& r : in) {
        r.consumer_bind(pid);
    }
    for (auto& r : ex) {
        r.consumer_bind(pid);
    }
    for (auto& r : dc) {
        r.consumer_bind(pid);
    }
    sc.consumer_bind(pid);
    cc.consumer_bind(pid);
    auto mcur = mkt.cursor_at_latest();

    capture::Producer wal(jtp, *w.nc);
    const uint64_t generation = w.slot->generation.load();
    const auto replayed = capture::tail(jtp);
    if (!prefix_ok || !capture::restore(jtp, cdir + "/journal", apply_record, applied)) {
        // Damaged or gapped history: never guess. Start empty with the fault latched. Venue
        // reconciliation adopts and cancels everything still live; NEW stays blocked until an
        // operator restart (fresh capture).
        capture::fault(*w.nc);
        say("[core] WAL prefix not restorable -> empty state, journal fault latched");
        decisions = std::make_unique<capture::Decisions>();
    }
    const uint64_t epoch = ha_node->epoch();
    decisions->set_epoch(epoch);  // SUP-04: every order this incarnation sends carries its epoch
    auto* eng = &decisions->eng;
    w.stat(sup::stat::kCoreReplayed, replayed);
    // RSK-03 / SUP-03: nothing replayed is known to be live until the gateways' views have been
    // reconciled (Stage 4): every non-terminal order starts UNKNOWN, with its exposure reserved.
    w.nc->core_replay_unknown.store(eng->mark_all_unknown(), std::memory_order_relaxed);
    w.nc->core_unknown_orders.store(eng->unknown_orders(), std::memory_order_relaxed);
    (void)wal.put(Kind::CORE_START, capture::Start{capture::kVersion, capture_id, generation, epoch}, xproc_now_ns());
    w.nc->ha_primary_slot.store(static_cast<uint32_t>(w.slot_idx), std::memory_order_release);  // cold primary: kSlotCore
    w.nc->ha_primary_pid.store(pid, std::memory_order_release);
    if (takeover_hb_ns != 0) {
        const uint64_t t = xproc_now_ns();
        w.nc->ha_takeovers.fetch_add(1, std::memory_order_relaxed);
        w.nc->ha_last_takeover_ns.store(t, std::memory_order_relaxed);
        w.nc->ha_last_takeover_gap_ns.store(t - takeover_hb_ns, std::memory_order_relaxed);
        w.nc->ha_last_catchup_records.store(replayed > applied ? replayed - applied : 0, std::memory_order_relaxed);
        say("[core %zu] PRIMARY epoch %llu bound %.1f ms after the last primary heartbeat (%llu records to catch up)",
                     w.slot_idx, static_cast<unsigned long long>(epoch), static_cast<double>(t - takeover_hb_ns) / 1e6,
                     static_cast<unsigned long long>(replayed > applied ? replayed - applied : 0));
    }
    w.nc->core_replayed.store(1, std::memory_order_release);
    sup::CoreArmAuthority arm(w.arm_token);
    CoreSink sink{wal, orq, fl, w};

    // ---------------- HAL-01 (Group C decision 6): the core owns the hardware fast path --------
    // Posted MMIO to hw-sim (heartbeat, arm / kill following the exit gate, template, rule banks),
    // audit ring drained into the WAL and the credit ledger (core::HwCreditLedger).
    ipc::ShmBytePipe hwc;
    ipc::ShmSpscRing hwa;
    if (!attach_ring(hwc, w.names.get(sup::kShmHwCmd)) || !attach_ring(hwa, w.names.get(sup::kShmHwAudit))) {
        return 2;
    }
    hwc.writer_resync();
    hwa.consumer_bind(pid);
    enum class HwSync : uint8_t { IDLE, QUIESCING, PROGRAMMED };
    HwSync hw_sync = HwSync::IDLE;
    uint64_t hw_gen = 0, hw_quiesce_ns = 0, hw_next_hb = 0, hw_hb_seq = 0, hw_next_publish = 0, hw_next_rearm = 0;
    int hw_kill_written = -1;
    uint32_t hw_stop = 0;
    uint64_t hw_session = 0, hw_numbering = 0;  // md_feed.session and .numbering when the device was programmed
    uint32_t hw_held = w.nc->account_permits.on() || w.nc->venue_permits[0].on() ? ~0U : 0U;  // permits; ~0: not known yet
    auto hw_mmio = [&](uint32_t addr, uint64_t v) {
        const hal::ShmMmioRecord m{addr, 0, v};
        while (!hwc.write(&m, sizeof(m), static_cast<uint32_t>(hal::HalOpKind::MMIO_WRITE))) {
            if (w.stop() || w.nc->hw_device_ready.load(std::memory_order_acquire) == 0) {
                return;  // the device is gone: its posted writes go with it (re-synchronised later)
            }
            w.heartbeat();
            sleep_us(20);
        }
    };
    // Every audit is journaled before it is applied (replay sees the same ledger).
    auto hw_drain = [&](uint64_t now) {
        protocol::HwAuditEvent e{};
        while (hwa.try_pop(e)) {
            (void)wal.put(Kind::HW_AUDIT, e, now);
            decisions->hw_audit(e);
            if (e.audit_code == static_cast<uint8_t>(protocol::HwAuditCode::BANK_COMMIT)) {
                w.nc->hw_commit_seq.store(e.client_order_id, std::memory_order_relaxed);
            }
            w.nc->hw_audits_journaled.fetch_add(1, std::memory_order_relaxed);
        }
    };
    // One bank flip: the whole inactive bank is written (slot p.slot holds the rule when armed),
    // then the flip. Recorded first: a crash after the record re-synchronises the device.
    auto hw_publish = [&](bool arm, uint8_t bank, uint64_t now) {
        const sup::NodeControl::HwRuleConfig& rc = w.nc->hw_rule;
        core::HwPublish p{};
        p.version = decisions->hw.bank_version + 1;
        p.bank = bank;
        p.arm = arm ? 1 : 0;
        if (arm) {
            p.side = rc.side;
            p.compare_op = rc.compare_op;
            p.watch_side = rc.watch_side;
            p.strategy_id = rc.strategy_id;
            p.instrument_id = sup::kInstrument;
            p.quota = rc.quota;
            p.order_qty = rc.order_qty;
            p.price_offset = rc.price_offset;
            p.min_trigger_qty = rc.min_trigger_qty;
            p.trigger_px = rc.trigger_px;
            p.base_clord = exec::OrderIdCodec::encode(static_cast<uint8_t>(w.nc->boot_epoch & 0x3FU), rc.strategy_id,
                                                      core::kHwGatewayId, static_cast<uint64_t>(p.version) << 12);
        }
        (void)wal.put(Kind::HW_PUBLISH, p, now);
        if (!decisions->hw_publish(p)) {
            return;
        }
        for (uint32_t slot = 0; slot < hal::kRulesPerBank; ++slot) {
            const hal::HalTriggerRule r = (arm && slot == p.slot) ? core::hw_rule_image(p) : hal::HalTriggerRule{};
            for (uint32_t q = 0; q < 8; ++q) {
                hw_mmio(hal::rule_addr(p.bank, slot, q), hal::qword_of(r, q));
            }
        }
        hw_mmio(hal::kHalAddrBankSelect, (static_cast<uint64_t>(p.version) << 32) | p.bank);
        (arm ? w.nc->hw_rules_armed : w.nc->hw_resyncs).fetch_add(1, std::memory_order_relaxed);
    };
    auto hw_write_arm_kill = [&](bool arm, bool kill) {
        hw_mmio(hal::kHalAddrArmKill, (static_cast<uint64_t>(kill ? 1U : 0U) << 32) | (arm ? 1U : 0U));
    };
    // Called every loop once reconciled. `stop`: HwStop bits, 0: the rule may be on the device.
    auto hw_step = [&](uint64_t now, uint32_t stop) {
        const bool gate = stop == 0;
        if (stop != hw_stop) {
            for (unsigned i = 0; i < sup::kHwStops; ++i) {
                if ((stop & ~hw_stop & (1U << i)) != 0) {
                    w.nc->hw_stops[i].fetch_add(1, std::memory_order_relaxed);
                }
            }
            hw_stop = stop;
            w.nc->hw_stop.store(stop, std::memory_order_relaxed);
        }
        hw_drain(now);
        const uint64_t gen = w.nc->hw_device_gen.load(std::memory_order_acquire);
        if (w.nc->hw_device_ready.load(std::memory_order_acquire) == 0) {
            hw_sync = HwSync::IDLE;
            return;
        }
        // The device listens to the first MoldUDP64 session it hears after the port was written. When
        // the feed came back with another one, it is programmed from the start. So it is when the same session
        // counts from 1 again: the sequence numbers the device reports are about what it has heard before.
        const uint64_t session = w.nc->md_feed.session.load(std::memory_order_acquire);
        const uint64_t numbering = w.nc->md_feed.numbering.load(std::memory_order_acquire);
        const bool deaf = hw_sync == HwSync::PROGRAMMED && (stop & sup::kHwStopMarketData) == 0 &&
                          (session != hw_session || numbering != hw_numbering);
        if (gen != hw_gen || hw_sync == HwSync::IDLE || deaf) {
            // New core incarnation or new device: disarm + kill, let every posted write (ours and a
            // dead predecessor's) reach the device, then publish an empty bank on its inactive
            // bank. That flip's BANK_COMMIT reclaims every instance the ledger still holds.
            hw_gen = gen;
            hw_write_arm_kill(false, true);
            hw_kill_written = 1;
            hw_sync = HwSync::QUIESCING;
            hw_quiesce_ns = now;
            return;
        }
        if (hw_sync == HwSync::QUIESCING) {
            if (hwc.used_bytes() != 0 || now < hw_quiesce_ns + 3'000'000ULL) {
                return;  // device status is published every 1 ms
            }
            hw_drain(now);
            hw_publish(false, static_cast<uint8_t>(w.nc->hw_active_bank.load(std::memory_order_acquire) ^ 1U), now);
            hw_mmio(hal::kHalAddrWdTimeout, w.nc->hw_wd_timeout_us);
            hw_mmio(hal::kHalAddrUdpPort, hal::kIngUdpPortDefault);
            hal::OrderTemplateSpec ts{};
            ts.template_id = 0;
            ts.instrument_id = sup::kInstrument;
            ts.side = static_cast<protocol::Side>(w.nc->hw_rule.side);
            const hal::HalOrderTemplate t = hal::make_order_template(ts);
            for (uint32_t q = 0; q < sizeof(hal::HalOrderTemplate) / 8U; ++q) {
                hw_mmio(hal::template_addr(0, q), hal::qword_of(t, q));
            }
            hw_mmio(hal::kHalAddrHeartbeat, ++hw_hb_seq);
            hw_session = session;
            hw_numbering = numbering;
            hw_sync = HwSync::PROGRAMMED;
            hw_next_hb = now;
            return;
        }
        // Heartbeat (the device watchdog locks the gate when it stops: core crash / hang / fault).
        if (now >= hw_next_hb && w.nc->fault_hw_skip_heartbeat.load(std::memory_order_relaxed) == 0) {
            hw_mmio(hal::kHalAddrHeartbeat, ++hw_hb_seq);
            w.nc->hw_heartbeats.fetch_add(1, std::memory_order_relaxed);
            hw_next_hb = now + 1'000'000ULL;
        }
        // Kill follows the exit gate; a watchdog trip is cleared by an arm 0 -> 1 transition once
        // heartbeats flow again.
        const int kill = gate ? 0 : 1;
        const bool tripped = (w.nc->hw_status_flags.load(std::memory_order_relaxed) & hal::kHalStatusWdTripped) != 0;
        if (kill != hw_kill_written) {
            hw_write_arm_kill(true, kill != 0);
            hw_kill_written = kill;
        } else if (tripped && now >= hw_next_rearm && w.nc->fault_hw_skip_heartbeat.load(std::memory_order_relaxed) == 0) {
            hw_write_arm_kill(false, kill != 0);
            hw_write_arm_kill(true, kill != 0);
            w.nc->hw_rearms.fetch_add(1, std::memory_order_relaxed);
            hw_next_rearm = now + 50'000'000ULL;
        }
        w.nc->hw_kill.store(static_cast<uint32_t>(kill), std::memory_order_relaxed);
        // Credit: one live one-shot instance at a time, only with its whole quota free under the
        // account limit; disarmed (empty bank) as soon as the gate closes.
        const sup::NodeControl::HwRuleConfig& rc = w.nc->hw_rule;
        const auto& led = decisions->hw;
        // Message limits: an armed rule holds a permit until it can no longer fire, then the permit
        // counts as used from now. A new core starts with what its predecessor held.
        auto& account = w.nc->account_permits;
        auto& venue = w.nc->venue_permits[0];
        if (hw_held > led.used()) {
            hw_held = led.used();
            account.settle(risk::RatePermits::kHardware, hw_held, now);
            venue.settle(risk::RatePermits::kHardware, hw_held, now);
        }
        const auto hold = [&] {
            if (!account.on() && !venue.on()) {
                return true;
            }
            risk::RatePermits::Permit pa, pv;
            if (decisions->openings_from(0) > now || !account.hold(now, pa)) {
                return false;
            }
            if (!venue.hold(now, pv)) {
                account.give_back(pa);
                return false;
            }
            ++hw_held;
            return true;
        };
        // A tripped watchdog also withdraws the rule (a locked device would only report every
        // matching signal as RISK_BLOCKED).
        if (gate && !tripped && rc.enabled != 0 && !led.any_live() && led.has_free() && now >= hw_next_publish &&
            decisions->hw_headroom(static_cast<protocol::Side>(rc.side)) >= rc.quota && hold()) {
            hw_publish(true, static_cast<uint8_t>(led.active_bank ^ 1U), now);
            hw_next_publish = now + kHwPublishIntervalNs;
        } else if ((!gate || tripped) && led.any_live()) {
            hw_publish(false, static_cast<uint8_t>(led.active_bank ^ 1U), now);
        }
        if (const int64_t left = led.reserved_buy + led.reserved_sell; left != w.nc->hw_reserved.load(std::memory_order_relaxed)) {
            // The credit may have become an order: that one shows first.
            w.nc->core_strategy_live[rc.strategy_id].store(eng->open_orders(rc.strategy_id), std::memory_order_relaxed);
            w.nc->hw_reserved.store(left, std::memory_order_release);
        }
        w.nc->hw_orders_adopted.store(led.fired_orders, std::memory_order_relaxed);
        w.nc->hw_rules_reclaimed.store(led.reclaims, std::memory_order_relaxed);
        w.nc->hw_wd_trips.store(led.watchdog_trips, std::memory_order_relaxed);
    };

    // ---------------- Stage 4: reconcile with every ord-gw ----------------
    uint64_t taken_back_logged = decisions->taken_back;
    uint64_t cmd_id = (epoch << 48) | ((generation & 0xFFFFULL) << 32) | 1;
    auto start_recon = [&](unsigned v, uint64_t now) {
        const auto c = make_cmd(protocol::ControlCmdType::RECONCILE_REQUEST, v,
                                static_cast<uint8_t>(protocol::ControlScope::GATEWAY), cmd_id++);
        (void)wal.put(Kind::RECON_REQUEST, c, now);
        decisions->start_recon(c);
        push_blocking(orq[v], c, w);
    };
    // Core-originated commands go through the same record -> apply path as external ones.
    uint64_t session_drops_seen[sup::kNumVenues] = {w.nc->session_drops[0].load(), w.nc->session_drops[1].load()};
    auto internal_cmd = [&](protocol::ControlCmdType t, uint64_t now) {
        auto c = make_cmd(t, 0, static_cast<uint8_t>(protocol::ControlScope::GLOBAL), cmd_id++);
        c.header.src_id = 2;  // internal, distinct from supervisor (0) and ctrl (1)
        (void)wal.put(Kind::CONTROL_APPLIED, c, now);
        decisions->control(c, sink);
    };
    // Group C decision 8: the consecutive-reject breaker is a recorded parameter (UPDATE_PARAM),
    // so replay, snapshots and a takeover core apply exactly what the live core did.
    const auto set_param = [&](protocol::ControlCommand& c) {
        c.header.src_id = 2;
        const uint64_t t = xproc_now_ns();
        (void)wal.put(Kind::CONTROL_APPLIED, c, t);
        decisions->advance(t);
        decisions->control(c, sink);
    };
    if (const uint32_t rb = w.nc->core_reject_breaker; rb != decisions->reject_breaker()) {
        auto c = make_cmd(protocol::ControlCmdType::UPDATE_PARAM, core::kParamRejectBreaker,
                          static_cast<uint8_t>(protocol::ControlScope::GLOBAL), cmd_id++);
        c.value_ticks = rb;
        set_param(c);
    }
    if (const uint64_t wait = w.nc->core_refused_cancel_wait_ns; wait != decisions->refused_cancel_wait_ns()) {
        auto c = make_cmd(protocol::ControlCmdType::UPDATE_PARAM, core::kParamRefusedCancelWait,
                          static_cast<uint8_t>(protocol::ControlScope::GLOBAL), cmd_id++);
        c.value_ticks = static_cast<int64_t>(wait);
        set_param(c);
    }
    // The message rates: recorded in the same way. One command when every strategy has the same.
    const auto rate_cmd = [&](uint32_t target, uint64_t value, uint64_t param0, uint64_t param1) {
        auto c = make_cmd(protocol::ControlCmdType::UPDATE_PARAM, target,
                          static_cast<uint8_t>(protocol::ControlScope::GLOBAL), cmd_id++);
        c.value_ticks = static_cast<int64_t>(value);
        c.param0 = param0;
        c.param1 = param1;
        set_param(c);
    };
    {
        const auto& rate = w.nc->strategy_msgs_per_sec;
        const auto& burst = w.nc->strategy_burst;
        bool same = true, differs[sup::kCoreStrategySlots]{}, any = false;
        for (uint16_t s = 0; s < sup::kCoreStrategySlots; ++s) {
            const auto& l = decisions->eng.strategy_limits(s);
            differs[s] = rate[s] != l.max_msgs_per_sec || burst[s] != l.burst;
            any = any || differs[s];
            same = same && rate[s] == rate[0] && burst[s] == burst[0];
        }
        if (same && any) {
            rate_cmd(core::kParamStrategyRate, rate[0], 0, burst[0]);
        }
        for (uint16_t s = 0; s < sup::kCoreStrategySlots && !same; ++s) {
            if (differs[s]) {
                rate_cmd(core::kParamStrategyRate, rate[s], s + 1U, burst[s]);
            }
        }
    }
    // Account and connection limits, with a slightly longer window than the gateways': an order the
    // core lets through then normally finds its permit there. Only when they changed - a restarted or
    // standby core goes on counting what its predecessor sent.
    const auto core_limit = [](risk::RateLimit l) {
        l.window_ns += l.limit != 0 ? kCoreRateMarginNs : 0U;
        return l;
    };
    const auto changed = [](const risk::RateLimit& want, const risk::RateLimit& has) {
        return want.limit != has.limit || (want.limit != 0 && want != has);
    };
    if (const auto l = core_limit(w.nc->account_permits.config()); changed(l, decisions->account_rate.config())) {
        rate_cmd(core::kParamAccountRate, l.limit, l.window_ns, l.cancel_reserve);
    }
    if (const auto l = core_limit(w.nc->venue_permits[0].config()); changed(l, decisions->venue_rate[0].config())) {
        rate_cmd(core::kParamVenueRate, l.limit, l.window_ns, l.cancel_reserve);
    }

    // The strategies' loss limit: recorded in the same way.
    if (w.nc->max_loss_ticks != decisions->eng.strategy_limits(0).max_loss_ticks) {
        auto c = make_cmd(protocol::ControlCmdType::UPDATE_PARAM, core::kParamMaxLoss,
                          static_cast<uint8_t>(protocol::ControlScope::GLOBAL), cmd_id++);
        c.value_ticks = w.nc->max_loss_ticks;
        set_param(c);
    }

    // Wait for both gateways' sessions (Stage 3), then reconcile (Stage 4).
    while (!w.stop()) {
        w.heartbeat();
        bool all = true;
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            all = all && w.nc->session_active[v].load(std::memory_order_acquire) != 0;
        }
        if (all) {
            break;
        }
        sleep_us(500);
    }
    // SUP-04: a new epoch reconciles only once every ord-gw has fenced the previous epoch
    // (its queue drained and its FencingGate raised), so no stale intent can reach a venue after
    // the venue's open-order snapshot was taken.
    while (!w.stop()) {
        w.heartbeat();
        bool fenced = true;
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            fenced = fenced && w.nc->gw_fenced_epoch[v].load(std::memory_order_acquire) >= epoch;
        }
        if (fenced) {
            break;
        }
        sleep_us(200);
    }
    for (unsigned v = 0; v < sup::kNumVenues; ++v) {
        start_recon(v, xproc_now_ns());
    }
    bool reconciled = false;

    core::FairIntentScheduler<sup::kNumStrategies> fair(4);
    for (uint16_t s = 0; s < sup::kNumStrategies; ++s) {
        fair.set_active(s, true);
    }
    // (A core that takes over while a strategy is down goes on with it: the supervisor waits for the answer.)
    bool faulted_pending[sup::kNumStrategies]{};
    for (uint16_t s = 0; s < sup::kNumStrategies; ++s) {
        faulted_pending[s] = eng->strategy_state(s) == core::StrategyState::FAULTED;
    }
    bool quiesced = false;
    w.nc->stop.core_quiet.store(0, std::memory_order_relaxed);
    uint64_t next_clock_check = 0, next_position_check = 0, exec_reuse_seen = 0;
    // Back-pressure state machine (journal_cancel_only latched by Producer::check / faults):
    //   pressure      : CANCEL_ALL recorded + applied, market reads frozen, NEW rejected
    //   drained       : lag 0 -> fresh reconciliation with both venues
    //   ready         : no live orders here or at the venues, position == venue fills per venue, or the
    //                   operator has accepted exactly that difference (ctl accept-diff)
    //                   -> journal_recovery_ready + barrier; only an ARM issued after the
    //                   barrier re-arms. A latched journal_fault never recovers in-process.
    bool pressure = false, recovery_started = false;
    uint64_t recovery_barrier = 0, recovery_started_ns = 0, pressure_ns = 0;
    bool flat_seen = false;
    // Why nothing is opened until the core has read a book that md-gw received after md_after. A new core
    // starts that way: it does not know how old the last one is.
    auto md_wait = sup::MdWait::BOOK;
    uint64_t md_after = xproc_now_ns();
    w.nc->md_wait.store(static_cast<uint32_t>(md_wait), std::memory_order_relaxed);
    auto wait_for_md = [&](sup::MdWait why) {
        if (md_wait == sup::MdWait::NONE || (md_wait == sup::MdWait::BOOK && why != md_wait)) {
            md_wait = why;
            w.nc->md_wait.store(static_cast<uint32_t>(why), std::memory_order_relaxed);
            w.nc->md_waits[static_cast<std::size_t>(why)].fetch_add(1, std::memory_order_relaxed);
        }
    };
    // The same test for a strategy's new orders and for the hardware rule. After an outage it holds until
    // the core itself has read the rebuilt book.
    auto md_stale = [&] {
        return md_wait != sup::MdWait::NONE || w.nc->md_synced.load(std::memory_order_acquire) == 0;
    };
    const uint64_t pause_limit_ns = w.nc->pause_limit_ns;
    common::PauseWatch pause(pause_limit_ns, md_after);
    common::HeartbeatWatch md_gw;
    // Every 0.1 ms: did this core stand still, or does md-gw? Then the prices are old, whatever their flags say.
    auto look_at_time = [&](uint64_t now) {
        if (pause.look(now)) {
            w.paused(pause.gap_ns());
            md_after = now;
            wait_for_md(sup::MdWait::CORE_PAUSED);
        }
        const uint64_t hb = w.nc->procs[sup::kSlotMdGw].heartbeat_ns.load(std::memory_order_relaxed);
        if (pause_limit_ns != 0 && hb != 0 && md_gw.expired(hb, now, pause_limit_ns)) {  // 0: not started yet
            md_after = now;
            wait_for_md(sup::MdWait::MD_GW_SILENT);
        }
    };
    // The strategy of the rule hangs, seen without the supervisor, which may be busy. Looked at every 1 ms
    // only: its page is written in every pass of the strategy.
    bool hw_strategy_silent = false;
    common::HeartbeatWatch hw_strategy;
    uint64_t hw_next_strategy_check = 0;
    auto watch_hw_strategy = [&](uint64_t now) {
        if (w.nc->hw_rule.enabled == 0 || now < hw_next_strategy_check) {
            return;
        }
        hw_next_strategy_check = now + 1'000'000ULL;
        const uint16_t sid = w.nc->hw_rule.strategy_id;
        const ProcSlot& p = w.nc->procs[sup::kSlotStrategy0 + sid % sup::kNumStrategies];
        const uint64_t hb = p.heartbeat_ns.load(std::memory_order_relaxed);
        hw_strategy_silent = (hb != 0 && hw_strategy.expired(hb, now, w.nc->strategy_leash_ns)) ||
                             ((p.members_muted.load(std::memory_order_relaxed) >> (sid / sup::kNumStrategies)) & 1U) != 0;
    };
    // Why strategy `s` is stopped, and how many orders it still has. `ctl kill` reads both right after the answer.
    auto publish_strategy = [&](uint16_t s) {
        const bool halted = eng->inline_risk().strategy_gate(s) == risk::TradingGateState::HALTED;
        w.nc->core_strategy_live[s].store(eng->open_orders(s), std::memory_order_relaxed);
        w.nc->core_strategy_stop[s].store((eng->strategy_state(s) == core::StrategyState::FAULTED ? sup::kStrategyDown : 0U) |
                                              (eng->strategy_killed(s) ? sup::kStrategyLimit : 0U) |
                                              (halted ? sup::kStrategyHalted : 0U),
                                          std::memory_order_release);
        return eng->strategy_killed(s) || halted;
    };
    // Everything that keeps the rule off the device, each on its own: the market data coming back ends
    // only the stop it caused.
    auto hw_stops = [&] {
        const uint16_t sid = w.nc->hw_rule.strategy_id;
        const bool killed = eng->strategy_killed(sid) ||
                            eng->inline_risk().effective_gate(0, sid, sup::kInstrument) != risk::TradingGateState::ACTIVE;
        // Down until the strategy may trade again. The flag comes first and does not depend on the command.
        const bool down = w.nc->strategy_down_ns[sid % sup::kNumStrategies].load(std::memory_order_acquire) != 0 ||
                          eng->strategy_state(sid) == core::StrategyState::FAULTED || hw_strategy_silent;
        return (md_stale() ? sup::kHwStopMarketData : 0U) |
               (w.nc->trading_state.load(std::memory_order_acquire) != static_cast<uint32_t>(sup::TradingState::ARMED)
                    ? sup::kHwStopLocked : 0U) |
               (w.nc->oob_kill.load(std::memory_order_acquire) != 0 ? sup::kHwStopOobKill : 0U) |
               (pressure || w.nc->journal_cancel_only.load(std::memory_order_acquire) != 0 ||
                        w.nc->journal_fault.load(std::memory_order_acquire) != 0
                    ? sup::kHwStopCancelOnly : 0U) |
               (killed ? sup::kHwStopKilled : 0U) | (decisions->reconciling() ? sup::kHwStopReconciling : 0U) |
               (quiesced ? sup::kHwStopShutdown : 0U) | (down ? sup::kHwStopStrategyDown : 0U);
    };
    // The position against each venue, one by one: opposite differences must not cancel out.
    std::array<sup::PositionTrack, sup::kNumVenues> tracks{};
    auto position_cut = [&](unsigned v, uint64_t now) {  // true: tracks[v] was compared just now
        const sup::VenuePosition& p = w.nc->venue_position[v];
        if (!reconciled || w.nc->session_active[v].load(std::memory_order_acquire) == 0 || decisions->recon[v].active) {
            tracks[v].interrupt();
            return false;
        }
        const uint64_t s = p.seq.load(std::memory_order_acquire);
        const uint64_t record = p.record.load(std::memory_order_relaxed);
        const int64_t net = p.net[0].load(std::memory_order_relaxed);
        if (record == 0) {
            tracks[v].interrupt();
            return false;
        }
        const bool drained = dc[v].peek() == nullptr;
        std::atomic_thread_fence(std::memory_order_acquire);
        if ((s & 1U) != 0 || !drained || p.seq.load(std::memory_order_relaxed) != s) {
            return false;
        }
        tracks[v].cut(record, eng->venue_position(v, sup::kInstrument) - net, now);
        return true;
    };
    auto accepted_diff = [&](unsigned v) -> const core::AcceptedDiff& {
        return decisions->accepted_diff[v][sup::kInstrument];
    };
    auto diff_accepted = [&](unsigned v) {
        return accepted_diff(v).record == tracks[v].record && accepted_diff(v).diff == tracks[v].diff;
    };
    // RecoveryWait bits; 0 = this one is no reason to wait.
    auto position_wait = [&](uint64_t now) {
        uint32_t wait = 0;
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            if (w.nc->venue_position[v].record.load(std::memory_order_relaxed) == 0) {
                wait |= sup::kWaitNoFigures;
            } else if (!position_cut(v, now) || (tracks[v].diff != 0 && !diff_accepted(v))) {
                wait |= sup::kWaitDiff;
            }
        }
        return wait;
    };
    auto orders_wait = [&] {
        return (eng->live_orders() != 0 ? sup::kWaitOrders : 0U) |
               (w.nc->venue_live_client_orders[0].load() + w.nc->venue_live_client_orders[1].load() != 0
                    ? sup::kWaitVenueOrders : 0U);
    };
    auto venues_flat = [&](uint64_t now) { return orders_wait() == 0 && position_wait(now) == 0; };
    auto accept_cmd = [&](unsigned v, int64_t diff, uint64_t record) {
        auto c = make_cmd(protocol::ControlCmdType::UPDATE_PARAM, core::accepted_diff_target(v, sup::kInstrument),
                          static_cast<uint8_t>(protocol::ControlScope::GLOBAL), cmd_id++);
        c.value_ticks = diff;
        c.param0 = record;
        return c;
    };
    // ctl accept-diff, judged by the numbers of this moment.
    auto refuse_diff = [&](const protocol::ControlCommand& c, uint64_t now) -> uint32_t {
        const uint32_t v = (c.target_id >> 8U) & 0xFFU;
        if (v >= sup::kNumVenues || c.target_id != core::accepted_diff_target(v, sup::kInstrument)) {
            return sup::kDiffTarget;
        }
        if (w.nc->session_active[v].load(std::memory_order_acquire) == 0) {
            return sup::kDiffSession;
        }
        if (!reconciled || decisions->recon[v].active) {
            return sup::kDiffReconciling;
        }
        if (w.nc->venue_position[v].record.load(std::memory_order_relaxed) == 0) {
            return sup::kDiffNoFigures;
        }
        if (eng->unknown_orders() != 0) {
            return sup::kDiffUnknownOrders;
        }
        if (!position_cut(v, now) || !tracks[v].settled()) {
            return sup::kDiffMoving;
        }
        return tracks[v].diff == c.value_ticks ? 0U : sup::kDiffOther;
    };
    // Compare, end an acceptance that no longer fits, and publish.
    auto watch_positions = [&](uint64_t now) {
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            const bool cut = position_cut(v, now);
            const sup::PositionTrack& t = tracks[v];
            if (accepted_diff(v).record != 0 && cut && t.settled() && !diff_accepted(v)) {
                say("[core] the accepted position difference %lld of venue %u no longer holds: %s",
                             static_cast<long long>(accepted_diff(v).diff), v,
                             accepted_diff(v).record != t.record ? "the venue has started over" : "the difference has changed");
                auto c = accept_cmd(v, 0, 0);
                set_param(c);
            }
            sup::PositionReport& r = w.nc->position_report[v][0];
            const bool known = w.nc->venue_position[v].record.load(std::memory_order_relaxed) != 0;
            if (!known) {
                r.core.store(eng->venue_position(v, sup::kInstrument), std::memory_order_relaxed);
            }
            if (cut) {
                r.core.store(eng->venue_position(v, sup::kInstrument), std::memory_order_relaxed);
                r.venue.store(eng->venue_position(v, sup::kInstrument) - t.diff, std::memory_order_relaxed);
                r.diff.store(t.diff, std::memory_order_relaxed);
                r.record.store(t.record, std::memory_order_relaxed);
                r.since_ns.store(t.since_ns, std::memory_order_relaxed);
                r.as_of_ns.store(now, std::memory_order_relaxed);
            }
            r.accepted.store(accepted_diff(v).diff, std::memory_order_relaxed);
            r.accepted_ns.store(accepted_diff(v).ts_ns, std::memory_order_relaxed);
            if (!known) {
                r.state.store(static_cast<uint32_t>(sup::PositionState::UNKNOWN), std::memory_order_release);
            } else if (cut && t.settled()) {
                r.state.store(static_cast<uint32_t>(t.diff == 0        ? sup::PositionState::EQUAL
                                                    : diff_accepted(v) ? sup::PositionState::ACCEPTED
                                                                       : sup::PositionState::OPEN),
                              std::memory_order_release);
            }
        }
    };
    auto sessions_up = [&] {
        return w.nc->session_active[0].load() != 0 && w.nc->session_active[1].load() != 0;
    };
    // GW-01: venue drop copy (exchange truth, independent of ord-gw). Recorded, then applied when the
    // core can attribute the fill; duplicates of gateway fills drop out.
    auto drain_drop_copy = [&](unsigned v, std::size_t limit, uint64_t now) {
        bool any = false;
        for (std::size_t k = 0; k < limit; ++k) {
            const protocol::EventHeader* h = dc[v].peek();
            if (h == nullptr) {
                break;
            }
            any = true;
            if (h->type == static_cast<uint16_t>(protocol::EventType::EXECUTION_REPORT)) {
                protocol::ExecutionReport r{};
                std::memcpy(&r, h, sizeof(r));
                if (core::is_hw_clord(r.client_order_id) && eng->order(r.client_order_id) == nullptr) {
                    hw_drain(now);
                }
                (void)wal.put(Kind::DROP_COPY, capture::OnVenue<protocol::ExecutionReport>{r, v, 0}, now);
                (void)decisions->drop_copy(v, r, sink);
            }
            dc[v].consume(h->slot_count);
        }
        return any;
    };
    w.set_ready();
    uint64_t next_pub = 0;

    // Orphan shutdown: the quiesce latch makes core cancel everything; stay until nothing is
    // live (venue answers arrive through ord-gw / the drop copy) or 2 s have passed.
    w.drain_budget_ns = 2'000'000'000ULL + w.nc->cancel_drain_ns;
    w.drain_done = [&] { return eng->live_orders() == 0 && !decisions->reconciling(); };
    // One extra pass after shutdown so the final ledger is published (summary / tests).
    HotAllocGuard alloc_guard;
    for (bool last_pass = false; !last_pass;) {
        last_pass = w.stop();
        alloc_guard.arm_if_node_armed(w);
        bool work = false;
        const uint64_t now = xproc_now_ns();
        w.heartbeat();
        if (!ha_node->still_primary()) {
            // SUP-04: another core holds a newer epoch - this one is fenced; touch nothing more.
            say("[core %zu] fenced by epoch %llu -> exit", w.slot_idx,
                         static_cast<unsigned long long>(w.nc->ha.fencing_epoch.load()));
            return 0;
        }
        for (auto& r : orq) {
            r.heartbeat(now);
        }
        if (LLTS_UNLIKELY(pause.due(now))) {
            look_at_time(now);
        }
        decisions->advance(now);

        wal.check(now);
        if (!pressure && w.nc->journal_cancel_only.load()) {
            pressure = true;
            pressure_ns = now;
            flat_seen = false;
            w.nc->journal_lock_live.store(eng->live_orders(), std::memory_order_relaxed);
            recovery_started = false;
            w.nc->core_reconciled.store(0);
            w.nc->journal_recovery_ready.store(0);
            internal_cmd(protocol::ControlCmdType::CANCEL_ALL, now);
            work = true;
        }

        // 1. supervisor / ctrl commands. Every command is recorded, including the ones that
        //    are ignored (e.g. a stale or unauthorized ARM), in actual consumption order.
        auto arm_rejected = [&](uint32_t mask) {
            w.nc->last_arm_reject_mask.store(mask, std::memory_order_relaxed);
            w.nc->arm_rejects.fetch_add(1, std::memory_order_relaxed);
        };
        for (auto* src : {&sc, &cc}) {
            const sup::CmdSource cmd_src = src == &sc ? sup::CmdSource::SUPERVISOR : sup::CmdSource::CTRL;
            protocol::ControlCommand c{};
            while (src->try_pop(c)) {
                c.header.src_id = src == &sc ? 0 : 1;
                work = true;
                protocol::ControlCommand scrubbed = c;
                scrubbed.param0 = 0;  // never persist the auth token
                const auto t = static_cast<protocol::ControlCmdType>(c.cmd_type);
                const bool strategy = c.scope == static_cast<uint8_t>(protocol::ControlScope::STRATEGY);
                bool apply = false;
                uint32_t reject_mask = 0;
                // Group C decision 7: every ctrl-sourced command gets an answer the CLI can read.
                const auto answer_ctrl = [&](sup::CtrlResult r) {
                    if (cmd_src != sup::CmdSource::CTRL) {
                        return;
                    }
                    w.nc->ctrl_result_mask.store(reject_mask, std::memory_order_relaxed);
                    w.nc->ctrl_result.store(static_cast<uint32_t>(r), std::memory_order_relaxed);
                    w.nc->ctrl_result_command_id.store(c.command_id, std::memory_order_release);
                };
                if (t == protocol::ControlCmdType::STRATEGY_FAULTED && c.target_id < sup::kNumStrategies) {
                    apply = true;
                } else if (t == protocol::ControlCmdType::ARM_TRADING && strategy && c.target_id < sup::kNumStrategies) {
                    if (const uint32_t m = arm.on_strategy_arm(cmd_src, c); m != 0) {
                        arm_rejected(reject_mask = m);
                    } else {
                        apply = true;
                    }
                } else if (t == protocol::ControlCmdType::ARM_TRADING && !strategy) {
                    // RSK-06 / SUP-03: authorized, versioned, and gated by Stage 4/5 + WAL back-pressure.
                    const bool journal_ok =
                        !w.nc->journal_fault.load(std::memory_order_acquire) &&
                        !w.nc->quiesce.load(std::memory_order_acquire) &&
                        (!pressure ? wal.can_admit()
                                   : w.nc->journal_recovery_ready.load(std::memory_order_acquire) != 0 &&
                                         c.header.ts_ns > recovery_barrier && wal.healthy(now) && venues_flat(now) &&
                                         sessions_up() && w.nc->md_synced.load(std::memory_order_acquire) != 0);
                    const sup::ArmInputs arm_in{
                        .reconciled = reconciled,
                        .unknown_orders = w.nc->core_unknown_orders.load(std::memory_order_relaxed),
                        .md_synced = w.nc->md_synced.load(std::memory_order_acquire) != 0,
                        .oob_kill = w.nc->oob_kill.load(std::memory_order_acquire) != 0,
                        .journal_clean = journal_ok,
                    };
                    if (const uint32_t m = arm.on_arm(cmd_src, c, arm_in, now); m != 0) {
                        arm_rejected(reject_mask = m);
                    } else {
                        apply = true;
                    }
                } else if (t == protocol::ControlCmdType::DISARM_TRADING) {
                    (void)arm.on_disarm(cmd_src, c.command_id);
                    apply = true;
                } else if (t == protocol::ControlCmdType::KILL_SWITCH) {
                    // RSK-01: multi-layer kill gates inside Tier 1. value_ticks 0 = halt (always
                    // applied), 1 = restore (authorized + versioned like ARM).
                    const bool restore = c.value_ticks == 1;
                    const bool known = !strategy || c.target_id < sup::kCoreStrategySlots;
                    const uint32_t m = restore && known ? arm.on_strategy_arm(cmd_src, c) : 0U;
                    if (m != 0) {
                        arm_rejected(reject_mask = m);
                    } else if (known) {
                        apply = true;
                    }
                } else if (t == protocol::ControlCmdType::RECONCILE_REQUEST && c.target_id < sup::kNumVenues) {
                    apply = true;
                } else if (t == protocol::ControlCmdType::UPDATE_PARAM && cmd_src == sup::CmdSource::CTRL &&
                           (c.target_id & 0xFFU) == core::kParamAcceptedDiff) {
                    reject_mask = arm.on_strategy_arm(cmd_src, c);
                    reject_mask |= reject_mask == 0 ? refuse_diff(c, now) : 0U;
                    if (reject_mask == 0) {
                        apply = true;
                        scrubbed.param0 = tracks[(c.target_id >> 8U) & 0xFFU].record;
                        scrubbed.header.ts_ns = now;
                    }
                } else if (t == protocol::ControlCmdType::CANCEL_ALL) {
                    apply = true;  // Group C decision 8 (S14): operator emergency stop, always applied
                }
                if (!apply) {
                    (void)wal.put(Kind::CONTROL_IGNORED, scrubbed, now);
                    answer_ctrl(reject_mask != 0 ? sup::CtrlResult::REJECTED : sup::CtrlResult::IGNORED);
                    continue;
                }
                if (!wal.put(Kind::CONTROL_APPLIED, scrubbed, now) && t == protocol::ControlCmdType::ARM_TRADING) {
                    answer_ctrl(sup::CtrlResult::IGNORED);
                    continue;  // never arm without a record of it
                }
                decisions->control(scrubbed, sink);
                if (t == protocol::ControlCmdType::STRATEGY_FAULTED) {
                    faulted_pending[c.target_id] = true;
                    w.nc->last_mass_cancel_ns.store(xproc_now_ns(), std::memory_order_relaxed);
                } else if (t == protocol::ControlCmdType::ARM_TRADING && strategy && cmd_src == sup::CmdSource::SUPERVISOR) {
                    faulted_pending[c.target_id] = false;  // it has its answer: a late one would be for the next crash
                } else if (t == protocol::ControlCmdType::ARM_TRADING && !strategy) {
                    if (pressure) {
                        w.nc->journal_recoveries.fetch_add(1, std::memory_order_relaxed);
                    }
                    pressure = recovery_started = false;
                    w.nc->journal_recovery_ready.store(0);
                    w.nc->journal_cancel_only.store(0);
                    w.nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::ARMED), std::memory_order_release);
                    w.nc->arm_count.fetch_add(1, std::memory_order_relaxed);
                    if (w.nc->journal_fault.load()) {
                        capture::lock(*w.nc);  // md-gw / journald faulted concurrently: fail closed
                    }
                    alloc_guard.arm_if_node_armed(w);
                } else if (t == protocol::ControlCmdType::DISARM_TRADING) {
                    w.nc->trading_state.store(static_cast<uint32_t>(pressure ? sup::TradingState::CANCEL_ONLY
                                                                              : sup::TradingState::LOCKED),
                                              std::memory_order_release);
                } else if (t == protocol::ControlCmdType::RECONCILE_REQUEST) {
                    start_recon(c.target_id, now);
                } else if (t == protocol::ControlCmdType::CANCEL_ALL) {
                    w.nc->trading_state.store(static_cast<uint32_t>(pressure ? sup::TradingState::CANCEL_ONLY
                                                                              : sup::TradingState::LOCKED),
                                              std::memory_order_release);
                }
                if (t == protocol::ControlCmdType::KILL_SWITCH && strategy) {
                    (void)publish_strategy(static_cast<uint16_t>(c.target_id));
                }
                answer_ctrl(sup::CtrlResult::APPLIED);  // after trading_state reflects it
            }
        }

        // 2. execution reports and reconciliation snapshots (record, apply, then consume).
        //    Reports are never gated by back-pressure: cancels must complete.
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            for (int k = 0; k < 64; ++k) {
                const protocol::EventHeader* h = ex[v].peek();
                if (h == nullptr) {
                    break;
                }
                work = true;
                if (h->type == static_cast<uint16_t>(protocol::EventType::CONTROL_COMMAND)) {
                    protocol::ControlCommand end{};
                    std::memcpy(&end, h, sizeof(end));
                    // Fills from before the snapshot are in the drop copy by now: they count first.
                    (void)drain_drop_copy(v, kExecSlots, now);
                    (void)wal.put(Kind::RECON_END, capture::OnVenue<protocol::ControlCommand>{end, v, 0}, now);
                    if (decisions->recon_end(v, end, now, sink)) {
                        w.nc->core_recon_runs.fetch_add(1, std::memory_order_relaxed);
                    }
                } else if (h->type == static_cast<uint16_t>(protocol::EventType::EXECUTION_REPORT)) {
                    protocol::ExecutionReport r{};
                    std::memcpy(&r, h, sizeof(r));
                    if ((r.header.flags & protocol::FLAG_REPLAY) != 0) {
                        (void)wal.put(Kind::RECON_ROW, capture::OnVenue<protocol::ExecutionReport>{r, v, 0}, now);
                        decisions->recon_row(v, r);
                    } else {
                        if (core::is_hw_clord(r.client_order_id) && eng->order(r.client_order_id) == nullptr) {
                            hw_drain(now);  // the device wrote its RULE_FIRED audit before the order left
                        }
                        (void)wal.put(Kind::ORDER_EXEC_APPLIED, r, now);
                        decisions->report(r, sink);
                    }
                }
                ex[v].consume(h->slot_count);
            }
        }
        // 2b. GW-01: venue drop copy.
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            work = drain_drop_copy(v, 64, now) || work;
        }
        // Group C decision 8 (chaos S04): a venue session that dropped and came back is
        // reconciled (cancel-on-disconnect and messages lost on the dead link are resolved
        // against the venue's open orders) before anything else is assumed about it. This comes
        // before the timeouts, which that reconciliation settles as well.
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            const uint64_t d = w.nc->session_drops[v].load(std::memory_order_acquire);
            if (d != session_drops_seen[v] && reconciled && !decisions->recon[v].active &&
                w.nc->session_down[v].load(std::memory_order_acquire) == 0 &&
                w.nc->session_active[v].load(std::memory_order_acquire) != 0) {
                session_drops_seen[v] = d;
                start_recon(v, now);
                w.nc->core_session_recons.fetch_add(1, std::memory_order_relaxed);
            }
        }
        // RSK-03: link-down and ack-timeout UNKNOWN transitions happen deterministically inside
        // Decisions::intent() from recorded STRATEGY_INPUT; trigger reconciliation if any timed out.
        // While that is not possible (one is running, the session is down) the venue stays marked.
        if (const uint32_t timed_out = decisions->last_ack_timeout_venues; timed_out != 0) {
            for (unsigned v = 0; v < sup::kNumVenues; ++v) {
                const bool up = w.nc->session_active[v].load(std::memory_order_acquire) != 0;
                if ((timed_out & (1U << v)) != 0 && reconciled && !decisions->recon[v].active && up) {
                    start_recon(v, now);
                }
            }
        }
        if (reconciled) {
            watch_hw_strategy(now);
            hw_step(now, hw_stops());
        }
        w.nc->core_unknown_orders.store(eng->unknown_orders(), std::memory_order_relaxed);
        if (!reconciled && !decisions->reconciling()) {
            reconciled = true;
            if (!pressure) {
                w.nc->core_reconciled.store(1, std::memory_order_release);
            }
        }

        if (pressure && !flat_seen && eng->live_orders() == 0) {
            flat_seen = true;  // cancel progress under CANCEL_ONLY (also with a latched fault)
            w.nc->journal_flat_ns.store(xproc_now_ns() - pressure_ns, std::memory_order_relaxed);
        }
        // Recovery from back-pressure (never from a latched fault).
        if (pressure && reconciled && !decisions->reconciling() && wal.idle() && !w.nc->journal_fault.load() &&
            sessions_up() && w.nc->journal_recovery_ready.load() == 0) {
            if (!recovery_started || now - recovery_started_ns > 1'000'000'000ULL) {
                recovery_started = true;
                recovery_started_ns = now;
                for (unsigned v = 0; v < sup::kNumVenues; ++v) {
                    start_recon(v, now);
                }
            } else if (venues_flat(now) && wal.healthy(now)) {
                recovery_barrier = xproc_now_ns();
                w.nc->core_reconciled.store(1, std::memory_order_release);
                w.nc->journal_recovery_ready.store(1, std::memory_order_release);
                mkt.resync(mcur);  // market reads resume at the latest publication after re-ARM
            }
        }

        if (now >= next_position_check || pressure) {
            next_position_check = now + 1'000'000;
            watch_positions(now);
        }
        if (LLTS_UNLIKELY(pressure || w.nc->recovery_wait.load(std::memory_order_relaxed) != 0)) {
            uint32_t wait = 0;
            if (pressure) {
                const bool ready = w.nc->journal_recovery_ready.load(std::memory_order_relaxed) != 0;
                wait = (w.nc->journal_fault.load() != 0 ? sup::kWaitFault : 0U) |
                       ((ready || wal.idle()) && wal.healthy(now) ? 0U : sup::kWaitJournal) |
                       (sessions_up() ? 0U : sup::kWaitSession) |
                       (!reconciled || decisions->reconciling() || (!recovery_started && !ready) ? sup::kWaitRecon : 0U) |
                       orders_wait() | (w.nc->md_synced.load(std::memory_order_acquire) == 0 ? sup::kWaitMarket : 0U);
                // What was seen last: right now a reconciliation may be running.
                for (unsigned v = 0; v < sup::kNumVenues; ++v) {
                    const auto st = static_cast<sup::PositionState>(w.nc->position_report[v][0].state.load(std::memory_order_relaxed));
                    wait |= st == sup::PositionState::UNKNOWN ? sup::kWaitNoFigures
                            : st == sup::PositionState::OPEN  ? sup::kWaitDiff : 0U;
                }
                wait = wait == 0 ? sup::kWaitArm : wait;
            }
            w.nc->recovery_since_ns.store(pressure ? pressure_ns : 0, std::memory_order_relaxed);
            w.nc->recovery_wait.store(wait, std::memory_order_release);
        }

        // 3. market data -> SOR quotes. All available snapshots are consumed; only the newest
        //    two-sided one can influence a decision (update_quote overwrites, and no intent is
        //    handled in between), so exactly that one is recorded (publication id + CRC +
        //    number consumed) and applied. Frozen under back-pressure to keep the reserve for
        //    cancels, reports and controls.
        const uint64_t ahead_until = pause_limit_ns != 0 ? now + pause_limit_ns : UINT64_MAX;
        if (!pressure && !quiesced && wal.can_admit()) {
            alignas(64) protocol::MarketBook5Snapshot ms{};
            alignas(64) protocol::MarketBook5Snapshot use{};
            std::size_t bytes = 0;
            uint32_t consumed = 0;
            bool have = false;
            for (int k = 0; k < 64; ++k) {
                const Status st = mkt.try_read(mcur, &ms, sizeof(ms), bytes);
                if (st == Status::OK) {
                    if ((ms.header.flags & protocol::FLAG_STALE) != 0) {
                        wait_for_md(sup::MdWait::BOOK);
                        continue;
                    }
                    if (LLTS_UNLIKELY(ms.header.ts_ns <= md_after || ms.header.ts_ns > ahead_until)) {
                        continue;  // md-gw had it before the pause, or it cannot be told
                    }
                    ++consumed;
                    if (ms.bid_levels > 0 && ms.ask_levels > 0) {
                        if (LLTS_UNLIKELY(md_wait != sup::MdWait::NONE)) {
                            md_wait = sup::MdWait::NONE;
                            w.nc->md_wait.store(0, std::memory_order_relaxed);
                        }
                        use = ms;
                        have = true;
                    }
                    continue;
                }
                if (st == Status::OVERRUN || st == Status::EPOCH_CHANGED) {
                    mkt.resync(mcur);
                }
                break;
            }
            if (have) {
                auto ref = capture::reference(use);
                ref.consumed = consumed;
                (void)wal.put(Kind::MARKET_READ, ref, now);
                decisions->quote(use, now, sink);
                work = true;
            }
        }

        // 4. strategy intents, deficit round robin. The intent, its source ring, the clock
        //    sample, the venue health and the admission decision are recorded as one input.
        if (reconciled) {
            const uint32_t health = (w.nc->session_active[0].load(std::memory_order_relaxed) != 0 ? 1U : 0U) |
                                    (w.nc->session_active[1].load(std::memory_order_relaxed) != 0 ? 2U : 0U) |
                                    (md_stale() ? capture::kHealthMdStale : 0U) |
                                    core::health_wait(0, w.nc->gw_cancels_since_ns[0].load(std::memory_order_relaxed), now) |
                                    core::health_wait(1, w.nc->gw_cancels_since_ns[1].load(std::memory_order_relaxed), now);
            // What was decided before a pause, whoever paused, or waited that long opens nothing. Part of the
            // recorded input like the rest of `health`, so a replay refuses the same ones.
            const uint64_t decided_from = pause_limit_ns != 0 && now > pause_limit_ns ? std::max(md_after, now - pause_limit_ns) : 0U;
            uint16_t source = 0;
            const uint32_t served = fair.run_round(
                [&](uint16_t sid, protocol::OrderIntent& out) noexcept {
                    source = sid;
                    return in[sid].try_pop(out);
                },
                [&](const protocol::OrderIntent& oi) noexcept {
                    const bool enabled = wal.can_admit() && w.nc->quiesce.load(std::memory_order_relaxed) == 0 &&
                                         w.nc->trading_state.load(std::memory_order_acquire) ==
                                             static_cast<uint32_t>(sup::TradingState::ARMED);
                    // Stopped since this pass began: what waits here now is from meanwhile, and `now` is old too.
                    const bool stopped = pause_limit_ns != 0 && xproc_now_ns() - now >= pause_limit_ns;
                    // A time ahead says as little about when it was decided as none. (`now` is not old here.)
                    const bool old = stopped || oi.header.ts_ns < decided_from || oi.header.ts_ns > ahead_until;
                    if (LLTS_UNLIKELY(old) && oi.action != static_cast<uint8_t>(protocol::OrderAction::CANCEL)) {
                        w.nc->old_intents.fetch_add(1, std::memory_order_relaxed);
                    }
                    const capture::Input input{oi, health | (old ? capture::kHealthMdStale : 0U), source,
                                               static_cast<uint16_t>(enabled ? 1U : 0U)};
                    (void)wal.put(Kind::STRATEGY_INPUT, input, now);
                    decisions->intent(input, now, sink);
                });
            work = work || served > 0;
            // RSK-03: with no intents to look at the clock (strategies silent, killed or gone), an overdue
            // order gets an input of its own, whatever the trading state.
            if (now >= next_clock_check) {
                next_clock_check = now + core::kAckScanNs;
                if (decisions->clock_due(health, now)) {
                    const capture::Input input = core::clock_input(health, now);
                    (void)wal.put(Kind::STRATEGY_INPUT, input, now);
                    decisions->intent(input, now, sink);
                }
            }
        }

        // 5. faulted strategies: report when the mass cancel has fully completed, and nothing can come from the
        //    hardware any more
        for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
            uint32_t open = 0;
            for (std::size_t m = s; m < sup::kCoreStrategySlots; m += sup::kNumStrategies) {
                open += eng->open_orders(static_cast<uint16_t>(m));
            }
            const bool hw_credit = w.nc->hw_rule.strategy_id % sup::kNumStrategies == s && decisions->hw.any_used();
            if (faulted_pending[s] && open == 0 && !hw_credit) {
                faulted_pending[s] = false;
                w.nc->strategy_cancel_done_ns[s].store(xproc_now_ns(), std::memory_order_relaxed);
                w.nc->strategy_cancel_done[s].fetch_add(1, std::memory_order_release);
            }
        }
        if (!quiesced && w.nc->quiesce.load(std::memory_order_relaxed) != 0) {
            quiesced = true;
            internal_cmd(protocol::ControlCmdType::CANCEL_ALL, now);
        }

        if (now >= next_pub || last_pass) {
            uint64_t acc = 0, rej = 0, stp = 0, mc = 0, stale_rej = 0, collar_rej = 0, kill_rej = 0, loss_kills = 0;
            uint32_t killed = 0;
            for (uint16_t s = 0; s < sup::kCoreStrategySlots; ++s) {
                const auto& st = eng->stats(s);
                stale_rej += st.rejected_stale_md;
                collar_rej += st.rejected_collar;
                kill_rej += st.rejected_kill;
                acc += st.accepted;
                rej += st.rejected;
                stp += st.rejected_stp;
                mc += st.mass_canceled;
                w.nc->core_strategy_position[s].store(eng->strategy_position(s, sup::kInstrument), std::memory_order_relaxed);
                w.nc->core_strategy_accepted[s].store(st.accepted, std::memory_order_relaxed);
                loss_kills += st.loss_kills;
                killed |= publish_strategy(s) ? (1U << s) : 0U;
            }
            w.nc->core_strategy_killed_mask.store(killed, std::memory_order_relaxed);
            w.nc->core_loss_kills.store(loss_kills, std::memory_order_relaxed);
            w.stat(sup::stat::kCoreAccepted, acc);
            w.stat(sup::stat::kCoreRejected, rej);
            w.stat(sup::stat::kCoreStpRejects, stp);
            w.stat(sup::stat::kCoreMassCanceled, mc);
            w.stat(sup::stat::kCoreLiveOrders, eng->live_orders());
            if (quiesced && reconciled) {
                w.nc->stop.core_quiet.store(1, std::memory_order_release);
            }
            w.stat(sup::stat::kCoreReconGhosts, decisions->ghosts);
            w.stat(sup::stat::kCoreReconOrphans, decisions->orphans);
            w.nc->core_dropcopy_applied.store(decisions->dropcopy_applied, std::memory_order_relaxed);
            w.nc->core_reject_breaker_trips.store(decisions->reject_breaker_trips, std::memory_order_relaxed);
            w.nc->core_dropcopy_seen.store(decisions->dropcopy_seen, std::memory_order_relaxed);
            w.nc->core_dropcopy_deferred.store(decisions->dropcopy_deferred, std::memory_order_relaxed);
            w.nc->core_recon_leaves_breaks.store(decisions->recon_leaves_breaks, std::memory_order_relaxed);
            w.nc->core_doubted_cancels.store(decisions->doubted_cancels, std::memory_order_relaxed);
            w.nc->core_late_fills.store(decisions->late_fills, std::memory_order_relaxed);
            w.nc->core_recon_taken_back.store(decisions->taken_back, std::memory_order_relaxed);
            w.nc->core_recon_unseen_qty.store(decisions->taken_back_unseen, std::memory_order_relaxed);
            if (const core::ExecReuse& u = eng->exec_reuse();
                u.counted + u.conflicts + u.evicted != exec_reuse_seen || last_pass) {
                exec_reuse_seen = u.counted + u.conflicts + u.evicted;
                sup::ExecReuseReport& x = w.nc->exec_reuse;
                const auto put = [](sup::ExecReuseReport::Fill& to, const core::FillContent& f) {
                    to.clord.store(f.clord, std::memory_order_relaxed);
                    to.price.store(f.price, std::memory_order_relaxed);
                    to.qty.store(f.qty, std::memory_order_relaxed);
                    to.leaves.store(f.leaves, std::memory_order_relaxed);
                    to.side.store(f.side, std::memory_order_relaxed);
                    to.refused.store(f.refused, std::memory_order_relaxed);
                };
                x.counted.store(u.counted, std::memory_order_relaxed);
                x.evicted.store(u.evicted, std::memory_order_relaxed);
                x.exec_id.store(u.exec_id, std::memory_order_relaxed);
                x.ts_ns.store(u.ts_ns, std::memory_order_relaxed);
                x.reason.store(static_cast<uint32_t>(u.reason), std::memory_order_relaxed);
                put(x.first, u.first);
                put(x.second, u.second);
                x.conflicts.store(u.conflicts, std::memory_order_release);
            }
            for (; taken_back_logged < decisions->taken_back; ++taken_back_logged) {
                const auto& b = decisions->last_taken_back[taken_back_logged % decisions->last_taken_back.size()];
                say("[core] order %llu is closed here but open at the venue: taken back and canceled "
                             "(leaves: ledger %lld, venue %lld)",
                             static_cast<unsigned long long>(b.clord), static_cast<long long>(b.ledger),
                             static_cast<long long>(b.at_venue));
            }
            w.nc->core_stp_rejects.store(stp, std::memory_order_relaxed);
            w.nc->core_stale_md_rejects.store(stale_rej, std::memory_order_relaxed);
            w.nc->core_collar_rejects.store(collar_rej, std::memory_order_relaxed);
            w.nc->core_kill_rejects.store(kill_rej, std::memory_order_relaxed);
            w.nc->core_position.store(eng->account_position(sup::kInstrument), std::memory_order_relaxed);
            w.nc->core_pending_buy.store(eng->account_pending_buy(sup::kInstrument), std::memory_order_relaxed);
            w.nc->core_pending_sell.store(eng->account_pending_sell(sup::kInstrument), std::memory_order_relaxed);
            alloc_guard.publish(w);
            next_pub = now + 1'000'000;
        }
        w.idle(work);
    }
    alloc_guard.disarm(w);
    if (w.sup_lost) {
        w.nc->orphan_core_live_at_exit.store(eng->live_orders(), std::memory_order_relaxed);
        w.nc->orphan_core_flat.store(eng->live_orders() == 0 ? 1U : 0U, std::memory_order_release);
        say("[core] supervisor gone: orphan shutdown, %zu live order(s) at exit",
                     static_cast<std::size_t>(eng->live_orders()));
    }
    std::size_t listed = 0;
    eng->for_each_live([&](const core::CoreOrder& o) {
        if (listed < sup::StopReport::kListed) {
            w.nc->stop.orders[listed++] = {o.clord, o.price, o.leaves, o.strategy, o.venue, o.side, static_cast<uint8_t>(o.state)};
        }
    });
    w.nc->stop.open.store(eng->live_orders(), std::memory_order_relaxed);
    w.nc->stop.known.store(1, std::memory_order_release);
    // Final state for the offline replay's end-to-end comparison.
    (void)wal.put(Kind::CORE_STATE, decisions->state(), xproc_now_ns());
    wal.check(xproc_now_ns());
    w.nc->core_done.store(1, std::memory_order_release);
    return 0;
}

// ---------------------------------------------------------------------------------------------
// ord-gw: canonical orders -> OUCH (venue 0) / FIX 4.4 (venue 1); exit gate; order view in SHM
// ---------------------------------------------------------------------------------------------
template <typename Adapter>
int ord_gw_loop(WorkerCtx& w, unsigned v, Adapter& ad) {
    ipc::ShmSpscRing orq, ex;
    ipc::ShmBytePipe vi, vo;
    ipc::ShmBytePipe vq, vr;
    if (!attach_ring(orq, w.names.get(sup::kShmOrder, v)) || !attach_ring(ex, w.names.get(sup::kShmExec, v)) ||
        !attach_ring(vi, w.names.get(sup::kShmVenueIn, v)) || !attach_ring(vo, w.names.get(sup::kShmVenueOut, v)) ||
        !attach_ring(vq, w.names.get(sup::kShmVenueQuery, v)) || !attach_ring(vr, w.names.get(sup::kShmVenueQueryResp, v))) {
        return 2;
    }
    vq.writer_resync();
    const auto pid = static_cast<int32_t>(::getpid());
    if (!ex.producer_bind(pid)) {
        return 3;
    }
    orq.consumer_bind(pid);
    vi.writer_resync();
    ad.set_transport(&vi, &pipe_send_cb);
    sup::GwOrderView& view = w.nc->gw_orders[v];
    ha::FencingGate epoch_gate(&w.nc->ha);  // SUP-04: intents of a superseded core epoch never reach the wire
    auto hist = std::make_unique<telemetry::LatencyHistogram>();
    // Phase 4: strategy-1 T2T split by the supervisor's fault window (strategy-kill drill).
    auto s1_hist = std::make_unique<std::array<telemetry::LatencyHistogram, 2>>();
    uint64_t sent = 0, cancels = 0, replaces = 0, locked = 0, dups = 0;
    // Phase 4: terminal orders leave the view after a 2 s duplicate-detection horizon
    // (bounded table for long soak runs). Live orders are never evicted.
    constexpr uint64_t kRetireAfterNs = 2'000'000'000ULL;
    constexpr std::size_t kRetireCap = 1U << 16;
    struct Retire {
        uint64_t clord;
        uint64_t at_ns;
    };
    auto retire_q = std::make_unique<std::array<Retire, kRetireCap>>();
    std::size_t rq_head = 0, rq_tail = 0;
    uint64_t view_erased = 0;
    auto schedule_retire = [&](uint64_t clord, uint64_t at) noexcept {
        if (rq_tail - rq_head >= kRetireCap) {
            const Retire old = (*retire_q)[rq_head++ & (kRetireCap - 1U)];
            view_erased += view.erase(old.clord) ? 1U : 0U;
        }
        (*retire_q)[rq_tail++ & (kRetireCap - 1U)] = Retire{clord, at};
    };

    constexpr auto is_terminal_status = sup::gw_terminal;
    // --account-rate / --venue-rate: what may go out now and what waits (nothing without a limit).
    sup::GwSendGate limits(*w.nc, v);
    auto push_exec = [&](const protocol::ExecutionReport& r) { push_blocking(ex, r, w); };
    auto on_terminal = [&](uint64_t clord) noexcept {
        if (limits.on()) {
            if (sup::GwOrderEntry* e = view.find(clord); e != nullptr) {
                limits.order_done(*e);
            }
        }
        schedule_retire(clord, xproc_now_ns());
    };
    auto on_exec = [&](const protocol::ExecutionReport& r) noexcept {
        if (r.exec_type == static_cast<uint8_t>(protocol::ExecType::REPLACED) &&
            w.nc->fault_gw_lost_replaced[v].load(std::memory_order_relaxed) != 0) {
            w.nc->fault_gw_lost_replaced[v].fetch_sub(1, std::memory_order_relaxed);  // fault injection
            return;
        }
        sup::gw_apply_report(view, r, on_terminal);
        if (limits.on() && r.exec_type == static_cast<uint8_t>(protocol::ExecType::CANCEL_REJECTED)) {
            if (sup::GwOrderEntry* e = view.find(r.client_order_id); e != nullptr && e->cancel == sup::GwCancel::SENT) {
                e->cancel = sup::GwCancel::NONE;  // answered: the core decides what comes next
            }
        }
        push_exec(r);
    };
    // Terminal entries inherited from a previous incarnation start their horizon now.
    for (const auto& e : view.e) {
        if (e.used != 0 && is_terminal_status(e.status)) {
            schedule_retire(e.clord, xproc_now_ns());
        }
    }
    uint32_t last_gate = static_cast<uint32_t>(sup::TradingState::LOCKED);

    // GW-01 three-way reconciliation (Group C decision 3). On RECONCILE_REQUEST ord-gw queries the
    // venue's open orders. The answer carries the venue's outbound stream position at the
    // snapshot; once this gateway has consumed that far, every report the venue sent before the
    // snapshot is already in core's ring, so the rows sent next describe the same instant:
    //   venue rows      -> core (live at the venue; core adopts + cancels the ones it lacks)
    //   view-only live  -> closed in the view as REJECTED and not reported (core closes its ghost)
    //   venue-only live -> added to the view so the core's cancel can be sent
    // No answer within 1 s -> the query is re-sent (fail closed: core stays reconciling).
    // A session that has just logged on again carries no NEW / REPLACE before core has reconciled it:
    // core routes to it as soon as it is up, a moment before it asks for the reconciliation.
    uint64_t session_no = 0;
    bool unreconciled = false;
    sup::GwSession& session = w.nc->gw_session[v];
    const auto new_session = [&] {
        ++session_no;
        unreconciled = true;
        session.unreconciled.store(1, std::memory_order_relaxed);
    };
    struct ReconState {
        bool active{false};
        bool own{false};  // asked by this gateway for itself: nothing goes to core
        bool have_hdr{false};
        bool complete{false};
        protocol::ControlCommand cmd{};
        uint64_t session{0};
        uint64_t request{0};
        uint64_t started_ns{0};
        uint64_t sent_ns{0};
        VenueQueryHdrWire hdr{};
        std::size_t rows{0};
    } recon;
    auto qrows = std::make_unique<std::array<VenueQueryRowWire, sup::kGwOrderCap>>();
    uint64_t query_seq = 0;
    auto send_query = [&](uint64_t now) {
        recon.request = (static_cast<uint64_t>(static_cast<uint32_t>(::getpid())) << 32) | ++query_seq;
        recon.have_hdr = false;
        recon.complete = false;
        recon.rows = 0;
        recon.sent_ns = now;
        const VenueQueryWire q{recon.request, v, 0};
        pipe_write_blocking(vq, &q, sizeof(q), 1);
        w.nc->gw_recon_queries[v].fetch_add(1, std::memory_order_relaxed);
    };
    auto finish_recon = [&](uint64_t now) {
        auto* rows = qrows->data();
        std::sort(rows, rows + recon.rows,
                  [](const VenueQueryRowWire& a, const VenueQueryRowWire& b) { return a.clord < b.clord; });
        auto at_venue = [&](uint64_t clord) {
            return std::binary_search(rows, rows + recon.rows, VenueQueryRowWire{clord, 0, 0, 0, {}},
                                      [](const VenueQueryRowWire& a, const VenueQueryRowWire& b) { return a.clord < b.clord; });
        };
        uint64_t view_only = 0, venue_only = 0;
        for (auto& e : view.e) {
            if (e.used != 0 && !is_terminal_status(e.status) && !at_venue(e.clord)) {
                // Live here, unknown to the venue: it never reached the wire (or a replace
                // successor the venue never accepted). Never report it live.
                ++view_only;
                e.status = static_cast<uint8_t>(protocol::OrderStatus::REJECTED);
                e.leaves = 0;
                sup::gw_drop_successor(view, e, on_terminal);
                on_terminal(e.clord);
            }
        }
        for (auto& e : view.e) {
            // an original whose replace successor just closed keeps working without it
            if (e.used != 0 && e.repl != 0) {
                if (const sup::GwOrderEntry* sc = view.find(e.repl); sc == nullptr || is_terminal_status(sc->status)) {
                    e.repl = 0;
                }
            }
        }
        for (std::size_t i = 0; i < recon.rows; ++i) {
            const VenueQueryRowWire& q = rows[i];
            sup::GwOrderEntry* e = view.find(q.clord);
            if (e == nullptr || is_terminal_status(e->status)) {
                ++venue_only;
                if (e == nullptr) {
                    e = view.insert(q.clord);
                }
                if (e != nullptr) {
                    *e = sup::GwOrderEntry{q.clord, q.price, q.leaves, q.leaves, sup::kInstrument, q.side,
                                           static_cast<uint8_t>(protocol::OrderStatus::WORKING),
                                           exec::OrderIdCodec::strategy_id(q.clord), 1};
                }
            } else {
                e->leaves = q.leaves;
                limits.cancel_was_lost(*e);
            }
            if (recon.own) {
                continue;
            }
            auto r = exec::make_exec_report(q.clord, recon.cmd.command_id, protocol::ExecType::NONE,
                                            e != nullptr ? static_cast<protocol::OrderStatus>(e->status)
                                                         : protocol::OrderStatus::WORKING,
                                            q.price, 0, static_cast<int32_t>(q.leaves), sup::kInstrument, q.side, now,
                                            static_cast<uint16_t>(v));
            r.header.flags = protocol::FLAG_REPLAY;
            push_exec(r);
        }
        if (!recon.own) {
            push_blocking(ex, recon.cmd, w);  // end-of-snapshot marker
            if (recon.session == session_no) {
                unreconciled = false;
                session.unreconciled.store(0, std::memory_order_relaxed);
            }
        }
        const uint64_t held = now - recon.started_ns;
        w.nc->gw_recon_hold_ns[v].fetch_add(held, std::memory_order_relaxed);
        if (held > w.nc->gw_recon_hold_max_ns[v].load(std::memory_order_relaxed)) {
            w.nc->gw_recon_hold_max_ns[v].store(held, std::memory_order_relaxed);
        }
        w.nc->gw_recon_venue_rows[v].fetch_add(recon.rows, std::memory_order_relaxed);
        w.nc->gw_recon_view_only[v].fetch_add(view_only, std::memory_order_relaxed);
        w.nc->gw_recon_venue_only[v].fetch_add(venue_only, std::memory_order_relaxed);
        if (view_only != 0 || venue_only != 0) {
            say("[ord-gw %u] three-way reconciliation: venue rows=%zu view-only=%llu venue-only=%llu", v,
                         recon.rows, static_cast<unsigned long long>(view_only),
                         static_cast<unsigned long long>(venue_only));
        }
        recon = ReconState{};
    };
    auto poll_recon = [&](uint64_t now) -> bool {
        bool did = false;
        std::size_t qlen = 0;
        uint32_t qtag = 0;
        while (!recon.complete) {
            const uint8_t* p = vr.peek(qlen, qtag);
            if (p == nullptr) {
                break;
            }
            did = true;
            if (qtag == 1 && qlen >= sizeof(VenueQueryHdrWire)) {
                VenueQueryHdrWire hdr{};
                std::memcpy(&hdr, p, sizeof(hdr));
                recon.have_hdr = hdr.request == recon.request;
                recon.hdr = hdr;
                recon.rows = 0;
            } else if (qtag == 2 && recon.have_hdr) {
                const std::size_t n = qlen / sizeof(VenueQueryRowWire);
                for (std::size_t i = 0; i < n && recon.rows < qrows->size(); ++i) {
                    std::memcpy(&(*qrows)[recon.rows++], p + i * sizeof(VenueQueryRowWire), sizeof(VenueQueryRowWire));
                }
            } else if (qtag == 3 && recon.have_hdr) {
                recon.complete = true;  // stale answers (older request ids) are skipped whole
            }
            vr.consume(qlen);
        }
        if (!recon.complete) {
            if (now - recon.sent_ns > 1'000'000'000ULL) {
                send_query(now);
            }
            return did;
        }
        if (vo.read_pos() < recon.hdr.out_pos) {
            return did;  // reports from before the snapshot still to be processed
        }
        if (ad.gap_open()) {
            return did;  // some of them were lost and are being resent
        }
        finish_recon(now);
        return true;
    };

    // Optional stand-in for a framework-owned RX thread. Only RX touches
    // peek_at's cached write cursor. Only the owner commits the SHM read cursor,
    // so an ord-gw crash cannot discard the in-process queue's unread prefix.
    using Inbox = exec::GatewayInbox<exec::GatewayFrame>;
    std::unique_ptr<Inbox> rx;
    // std::thread + flag, not std::jthread: Apple libc++ on the CI toolchain lacks jthread/stop_token.
    std::thread receiver;
    std::atomic<bool> receiver_stop{false};
    if (w.nc->split_gateway_rx != 0) {
        rx = std::make_unique<Inbox>();
        receiver = std::thread([&vo, &receiver_stop, cb = rx->callback(), spin = w.spin] {
            uint64_t cursor = vo.read_pos();
            uint32_t idle = 0;
            while (!receiver_stop.load(std::memory_order_acquire)) {
                std::size_t len = 0;
                uint32_t tag = 0;
                if (const uint8_t* p = vo.peek_at(cursor, len, tag)) {
                    const auto posted = cb.try_bytes(p, len);
                    if (posted == exec::GatewayPost::ACCEPTED) {
                        cursor += ipc::ShmBytePipe::record_bytes(len);
                        idle = 0;
                        continue;
                    }
                    if (posted != exec::GatewayPost::FULL) {
                        break;
                    }
                    // FULL: retry the same loan. Never consume ahead of the owner.
                }
                if (!spin && ++idle > 256) {
                    sleep_us(20);
                    idle = 0;
                } else {
                    cpu_relax();
                }
            }
        });
    }
    // ARC-04: pre-size FIX scratch buffer so receiving a frame while ARMED never allocates.
    std::vector<uint8_t> fix_scratch(rx ? 0 : 65536);
    exec::ReloginTimer relogin;
    const auto log_on = [&](uint64_t t) {
        ad.on_connect();
        ad.logon(t);
        relogin.logon_sent(t);
        session.logons.fetch_add(1, std::memory_order_relaxed);
        w.slot->stat[sup::stat::kGwLogons].fetch_add(1, std::memory_order_relaxed);
    };
    const auto set_reason = [&](exec::SessionDown why) {
        const auto r = static_cast<uint32_t>(why);
        if constexpr (requires { ad.session().too_low_seq(); }) {
            if (why == exec::SessionDown::SEQ_TOO_LOW && session.down_reason.load(std::memory_order_relaxed) != r) {
                say("[ord-gw %u] the venue sent MsgSeqNum %llu, expected %llu, without a reset: "
                             "session closed, no further login", v,
                             static_cast<unsigned long long>(ad.session().too_low_seq()),
                             static_cast<unsigned long long>(ad.session().next_in_seq()));
            }
        }
        session.down_reason.store(r, std::memory_order_release);
    };
    const auto set_down = [&](exec::SessionDown why, uint64_t t) {
        session.logons_at_loss.store(session.logons.load(std::memory_order_relaxed), std::memory_order_relaxed);
        session.since_ns.store(t, std::memory_order_relaxed);
        set_reason(why);
    };
    // ctl reset-seq (FIX only).
    sup::SeqReset& reset = session.reset;
    const auto finish_reset = [&](sup::SeqResetResult result, exec::SessionDown why) {
        reset.reason.store(static_cast<uint32_t>(why), std::memory_order_relaxed);
        reset.outcome.store(static_cast<uint32_t>(result), std::memory_order_release);
        reset.finished.fetch_add(1, std::memory_order_release);
    };
    const auto poll_reset = [&](uint64_t t) {
        if constexpr (requires { ad.session().next_out_seq(); }) {
            const bool sent = reset.outcome.load(std::memory_order_relaxed) == static_cast<uint32_t>(sup::SeqResetResult::SENT);
            if (const uint64_t n = reset.request.load(std::memory_order_acquire);
                n != reset.taken.load(std::memory_order_relaxed)) {
                const auto decide = [&](sup::SeqResetResult r) {
                    reset.result.store(static_cast<uint32_t>(r), std::memory_order_relaxed);
                    reset.taken.store(n, std::memory_order_release);
                };
                const uint64_t asked = reset.asked_ns.load(std::memory_order_relaxed);
                if (t > asked && t - asked > sup::SeqReset::kMaxAgeNs) {
                    return decide(sup::SeqResetResult::EXPIRED);  // nobody waits for it any more
                }
                if (sent) {
                    return decide(sup::SeqResetResult::BUSY);
                }
                if (ad.logged_in() && reset.force.load(std::memory_order_relaxed) == 0) {
                    return decide(sup::SeqResetResult::SESSION_UP);
                }
                reset.by.store(reset.operator_id.load(std::memory_order_relaxed), std::memory_order_relaxed);
                reset.at_utc.store(static_cast<uint64_t>(::time(nullptr)), std::memory_order_relaxed);
                reset.old_out.store(ad.session().next_out_seq(), std::memory_order_relaxed);
                reset.old_in.store(ad.session().next_in_seq(), std::memory_order_relaxed);
                reset.new_out.store(0, std::memory_order_relaxed);
                reset.new_in.store(0, std::memory_order_relaxed);
                ad.on_connect();
                ad.logon(t, true);
                session.logons.fetch_add(1, std::memory_order_relaxed);
                w.slot->stat[sup::stat::kGwLogons].fetch_add(1, std::memory_order_relaxed);
                reset.outcome.store(static_cast<uint32_t>(sup::SeqResetResult::SENT), std::memory_order_relaxed);
                decide(sup::SeqResetResult::SENT);
            } else if (LLTS_UNLIKELY(sent && ad.down_reason() != exec::SessionDown::RESETTING)) {
                reset.new_out.store(ad.session().next_out_seq(), std::memory_order_relaxed);
                reset.new_in.store(ad.session().next_in_seq(), std::memory_order_relaxed);
                const bool done = ad.down_reason() == exec::SessionDown::NONE;
                finish_reset(done ? sup::SeqResetResult::DONE : sup::SeqResetResult::FAILED, ad.down_reason());
            }
        }
    };
    if (reset.outcome.load() == static_cast<uint32_t>(sup::SeqResetResult::SENT)) {
        finish_reset(sup::SeqResetResult::FAILED, exec::SessionDown::STARTING);  // the process died meanwhile
    }
    if (session.down_reason.load() == 0) {  // else: the previous process ended because the session was lost
        set_down(exec::SessionDown::STARTING, xproc_now_ns());
    }
    log_on(xproc_now_ns());
    bool ready = false, up = false;
    uint64_t breaks = 0;
    uint64_t last_rx = session.last_rx_ns.load(std::memory_order_relaxed);
    uint64_t next_pub = 0, next_timer = 0;
    exec::SilenceTimer silence(w.nc->gw_ouch_silence_ns);
    // Orphan shutdown: carry core's cancels to the venue and the answers back until core left.
    w.drain_budget_ns = 3'000'000'000ULL + w.nc->cancel_drain_ns;
    w.drain_done = [&] {
        return w.nc->core_done.load(std::memory_order_acquire) != 0 && orq.peek() == nullptr && !recon.active &&
               limits.cancels_waiting() == 0;
    };
    // age of the decision behind a NEW / REPLACE. The clock is read per order: this loop may
    // have been blocked since `now` was taken.
    const uint64_t max_order_age_ns = w.nc->gw_max_order_age_ns;
    uint64_t too_old = w.nc->gw_too_old_rejects[v].load(std::memory_order_relaxed);  // goes on after a restart
    // What is in the ring before the reconciliation of a new session is refused as too old as well.
    auto order_fresh = [&](const protocol::OrderIntent& o, uint64_t t) noexcept {
        return !unreconciled && sup::gw_fresh(o.header.ts_ns, t, max_order_age_ns);
    };
    auto note_age = [&](const protocol::OrderIntent& o, uint64_t t) noexcept {
        const uint64_t age = t > o.header.ts_ns ? t - o.header.ts_ns : 0;
        if (age > w.nc->gw_sent_age_max_ns[v].load(std::memory_order_relaxed)) {
            w.nc->gw_sent_age_max_ns[v].store(age, std::memory_order_relaxed);
        }
    };
    // One intent of the core. The NEW / REPLACE handlers return whether a message went out.
    auto refuse_stale_epoch = [&](const protocol::OrderIntent& o, uint64_t now) {
        // SUP-04: written by a core whose epoch has been superseded - never send it.
        const bool is_new = o.action == static_cast<uint8_t>(protocol::OrderAction::NEW);
        const bool is_replace = o.action == static_cast<uint8_t>(protocol::OrderAction::REPLACE);
        auto r = exec::make_exec_report(is_replace ? o.orig_client_order_id : o.client_order_id, 0, is_new ? protocol::ExecType::REJECTED : protocol::ExecType::CANCEL_REJECTED,
                                        is_new ? protocol::OrderStatus::REJECTED : protocol::OrderStatus::NONE, 0, 0, 0,
                                        o.instrument_id, o.side, now, static_cast<uint16_t>(v));
        r.reject_reason = static_cast<uint8_t>(protocol::RejectReason::TRADING_LOCKED);
        w.nc->gw_stale_epoch_rejects[v].fetch_add(1, std::memory_order_relaxed);
        push_exec(r);
    };
    auto handle_new = [&](const protocol::OrderIntent& o, uint64_t now, uint64_t read_ns, bool open) -> bool {
        const sup::GwAdmit adm =
            sup::gw_admit_new(view, o, open, order_fresh(o, read_ns));
        bool skip_wire = false;
        if (adm == sup::GwAdmit::SEND) {
            // Fault injection: view written, process "dies" before the wire.
            for (uint32_t f = w.nc->fault_gw_unsent_news[v].load(std::memory_order_relaxed); f != 0;) {
                if (w.nc->fault_gw_unsent_news[v].compare_exchange_weak(f, f - 1U)) {
                    skip_wire = true;
                    break;
                }
            }
        }
        if (adm == sup::GwAdmit::SEND && skip_wire) {
            ++sent;
        } else if (adm == sup::GwAdmit::SEND) {
            note_age(o, read_ns);
            (void)ad.send_new(o, now);
            const uint64_t t = xproc_now_ns();
            if (o.header.ts_ns != 0 && t > o.header.ts_ns) {
                hist->record(t - o.header.ts_ns);
                if (o.strategy_id == 1) {
                    (*s1_hist)[w.nc->fault_window.load(std::memory_order_relaxed) != 0 ? 1U : 0U].record(
                        t - o.header.ts_ns);
                }
            }
            ++sent;
        } else {
            auto r = exec::make_exec_report(o.client_order_id, 0, protocol::ExecType::REJECTED,
                                            protocol::OrderStatus::REJECTED, 0, 0, 0, o.instrument_id, o.side,
                                            now, static_cast<uint16_t>(v));
            if (adm == sup::GwAdmit::REJECT_DUPLICATE) {
                ++dups;
                r.reject_reason = static_cast<uint8_t>(protocol::RejectReason::DUPLICATE_ORDER);
            } else if (adm == sup::GwAdmit::REJECT_LOCKED) {
                // Exit gate: LOCKED -> cancel-only.
                ++locked;
                if (view.find(o.client_order_id) != nullptr) {
                    schedule_retire(o.client_order_id, now);
                }
                r.reject_reason = static_cast<uint8_t>(protocol::RejectReason::TRADING_LOCKED);
            } else if (adm == sup::GwAdmit::REJECT_TOO_OLD) {
                // Same reason as core's own stale-market check; FLAG_STALE tells it from
                // a venue reject (core's consecutive-reject breaker).
                r.header.flags |= protocol::FLAG_STALE;
                w.nc->gw_too_old_rejects[v].store(++too_old, std::memory_order_relaxed);
                if (view.find(o.client_order_id) != nullptr) {
                    schedule_retire(o.client_order_id, now);
                }
                r.reject_reason = static_cast<uint8_t>(protocol::RejectReason::RISK_LIMIT);
            } else {
                // GW-02: the view is full -> the order could not be tracked by duplicate
                // detection / reconciliation / retirement: never send it.
                if (w.nc->gw_view_full_rejects[v].fetch_add(1, std::memory_order_relaxed) % 1024U == 0) {
                    say("[ord-gw %u] order view full (%zu entries): NEW rejected", v,
                                 sup::kGwOrderCap);
                }
                r.reject_reason = static_cast<uint8_t>(protocol::RejectReason::NO_ROUTE);
            }
            push_exec(r);
        }
        return adm == sup::GwAdmit::SEND && !skip_wire;
    };
    auto handle_replace = [&](const protocol::OrderIntent& o, uint64_t now, uint64_t read_ns, bool open) -> bool {
        const sup::GwAdmit adm =
            sup::gw_admit_replace(view, o, open, order_fresh(o, read_ns));
        if (adm == sup::GwAdmit::SEND) {
            note_age(o, read_ns);
            (void)ad.send_replace(o, now);
            ++replaces;
        } else if (adm == sup::GwAdmit::HANDLED) {
            w.nc->gw_reread_replaces[v].fetch_add(1, std::memory_order_relaxed);
        } else {
            auto r = exec::make_exec_report(o.orig_client_order_id, 0, protocol::ExecType::CANCEL_REJECTED,
                                            protocol::OrderStatus::NONE, 0, 0, 0, o.instrument_id, o.side,
                                            now, static_cast<uint16_t>(v));
            r.reject_reason = static_cast<uint8_t>(
                adm == sup::GwAdmit::REJECT_LOCKED      ? protocol::RejectReason::TRADING_LOCKED
                : adm == sup::GwAdmit::REJECT_UNKNOWN   ? protocol::RejectReason::UNKNOWN_ORDER
                : adm == sup::GwAdmit::REJECT_TOO_OLD   ? protocol::RejectReason::RISK_LIMIT
                                                        : protocol::RejectReason::NO_ROUTE);
            locked += adm == sup::GwAdmit::REJECT_LOCKED ? 1U : 0U;
            if (adm == sup::GwAdmit::REJECT_TOO_OLD) {
                r.header.flags |= protocol::FLAG_STALE;
                w.nc->gw_too_old_rejects[v].store(++too_old, std::memory_order_relaxed);
            }
            push_exec(r);
        }
        return adm == sup::GwAdmit::SEND;
    };
    auto unknown_cancel = [&](const protocol::OrderIntent& o, uint64_t now) {
        auto r = exec::make_exec_report(o.client_order_id, 0, protocol::ExecType::CANCEL_REJECTED,
                                        protocol::OrderStatus::NONE, 0, 0, 0, o.instrument_id, o.side, now,
                                        static_cast<uint16_t>(v));
        r.reject_reason = static_cast<uint8_t>(protocol::RejectReason::UNKNOWN_ORDER);
        push_exec(r);
    };
    auto start_recon = [&](const protocol::ControlCommand& c, bool own, uint64_t now) {
        recon.active = true;
        recon.own = own;
        recon.session = session_no;
        recon.cmd = c;
        recon.started_ns = now;
        send_query(now);
    };
    // With a limit every message goes through `limits`, which calls these.
    struct LimitedSink {
        decltype(refuse_stale_epoch)& stale;
        decltype(handle_new)& on_new;
        decltype(handle_replace)& on_replace;
        decltype(unknown_cancel)& no_order;
        decltype(start_recon)& recon;
        decltype(push_exec)& report;
        decltype(on_terminal)& ended;
        decltype(order_fresh)& fresh;
        ha::FencingGate& epoch;
        sup::GwSendGate& limits;
        sup::GwOrderView& view;
        NodeControl& nc;
        Adapter& ad;
        uint64_t& cancels;
        unsigned v;

        static bool is_new(const protocol::OrderIntent& o) {
            return o.action == static_cast<uint8_t>(protocol::OrderAction::NEW);
        }
        bool opening(const protocol::OrderIntent& o) {
            const uint64_t t = xproc_now_ns();
            if (!epoch.admit(ha::fence_epoch_of(o.header.seq))) {
                stale(o, t);
                return true;
            }
            sup::GwSendGate::Permit p;
            const bool open = sup::exit_gate_open(nc);
            // Refused anyway (gate closed, too old): that takes no permit and must not wait for one.
            const bool claimed = open && fresh(o, t);
            if (claimed && !limits.claim_open(t, p)) {
                return false;
            }
            if (is_new(o) ? on_new(o, t, t, open) : on_replace(o, t, t, open)) {
                limits.sent(p, xproc_now_ns());
            } else if (claimed) {
                limits.give_back(p);
            }
            return true;
        }
        void send_cancel(const sup::GwOrderEntry& e) {
            (void)ad.send_cancel(e.clord, e.instrument, xproc_now_ns());
            ++cancels;
        }
        void refuse(const protocol::OrderIntent& o, protocol::ExecType type, protocol::OrderStatus st) {
            auto r = exec::make_exec_report(is_new(o) ? o.client_order_id : o.orig_client_order_id, 0, type, st, 0, 0, 0,
                                            o.instrument_id, o.side, xproc_now_ns(), static_cast<uint16_t>(v));
            r.header.flags |= protocol::FLAG_STALE;  // not a venue reject (consecutive-reject breaker)
            r.reject_reason = static_cast<uint8_t>(protocol::RejectReason::THROTTLED);
            report(r);
        }
        // Never sent; its id stays known until it is retired, like any other order that ended.
        void close(const protocol::OrderIntent& o, protocol::OrderStatus st) {
            if (sup::GwOrderEntry* e = view.insert(o.client_order_id); e != nullptr) {
                *e = sup::GwOrderEntry{o.client_order_id, o.price_ticks, o.qty, 0, o.instrument_id, o.side,
                                       static_cast<uint8_t>(st), o.strategy_id, 1};
                ended(o.client_order_id);
            }
        }
        void overflow(const protocol::OrderIntent& o) {
            if (!is_new(o)) {
                recalled(o);
            } else if (view.find(o.client_order_id) == nullptr) {
                close(o, protocol::OrderStatus::REJECTED);
                refuse(o, protocol::ExecType::REJECTED, protocol::OrderStatus::REJECTED);
            }
        }
        void withdrawn(const protocol::OrderIntent& o) {
            if (view.find(o.client_order_id) == nullptr) {
                close(o, protocol::OrderStatus::CANCELED);
                report(exec::make_exec_report(o.client_order_id, 0, protocol::ExecType::CANCELED,
                                              protocol::OrderStatus::CANCELED, 0, 0, 0, o.instrument_id, o.side,
                                              xproc_now_ns(), static_cast<uint16_t>(v)));
            }
        }
        void recalled(const protocol::OrderIntent& o) {
            refuse(o, protocol::ExecType::CANCEL_REJECTED, protocol::OrderStatus::NONE);
        }
        void unknown(const protocol::OrderIntent& o) { no_order(o, xproc_now_ns()); }
        void request(const protocol::ControlCommand& c) { recon(c, false, xproc_now_ns()); }
    };
    LimitedSink limited{refuse_stale_epoch, handle_new, handle_replace, unknown_cancel, start_recon, push_exec, on_terminal,
                        order_fresh, epoch_gate, limits, view, *w.nc, ad, cancels, v};
    constexpr auto limit_clock = [] { return xproc_now_ns(); };
    // Cancels wait for permits, so the orders they are for may have ended meanwhile, and what was sent
    // before a disconnect may be lost. Both are settled against the venue's open orders before the
    // first message of a new session (or gateway process).
    limits.take_over(xproc_now_ns());
    bool check_venue = limits.on();
    HotAllocGuard alloc_guard;
    uint64_t session_down_until = 0;
    while (!w.stop()) {
        alloc_guard.arm_if_node_armed(w);
        bool work = false;
        const uint64_t now = xproc_now_ns();
        w.heartbeat();
        ex.heartbeat(now);
        // Group C decision 8 (chaos S04): the venue session drops for N ms. Nothing is sent or
        // read while it is down (the venue keeps what it wrote for the re-logon); the venue
        // cancels on disconnect and core reconciles once the session is back.
        if (!rx) {
            if (const uint32_t ms = w.nc->fault_session_drop_ms[v].exchange(0, std::memory_order_acq_rel); ms != 0) {
                session_down_until = now + ms * 1'000'000ULL;
                w.nc->session_down[v].store(1, std::memory_order_release);
                w.nc->session_active[v].store(0, std::memory_order_release);
                w.nc->session_drops[v].fetch_add(1, std::memory_order_acq_rel);
            }
            if (session_down_until != 0) {
                if (now < session_down_until) {
                    sleep_us(50);
                    continue;
                }
                session_down_until = 0;
                new_session();
                check_venue = limits.on();
                w.nc->session_down[v].store(0, std::memory_order_release);
                w.slot->stat[sup::stat::kGwLogons].fetch_add(1, std::memory_order_relaxed);  // re-logon
            }
        }
        // Phase 4 kill-switch drill: stamp the first observation of every gate transition.
        // RSK-06: the gate is core's ARMED word AND the independent OOB kill word.
        const uint32_t gate = static_cast<uint32_t>(sup::exit_gate_open(*w.nc) ? sup::TradingState::ARMED
                                                                               : sup::TradingState::LOCKED);
        if (gate != last_gate) {
            const uint64_t t = xproc_now_ns();
            if (gate == static_cast<uint32_t>(sup::TradingState::LOCKED)) {
                w.nc->gate_lock_seen_ns[v].store(t, std::memory_order_release);
            } else if (gate == static_cast<uint32_t>(sup::TradingState::ARMED)) {
                w.nc->gate_arm_seen_ns[v].store(t, std::memory_order_release);
            }
            last_gate = gate;
        }
        while (rq_head != rq_tail && now - (*retire_q)[rq_head & (kRetireCap - 1U)].at_ns > kRetireAfterNs) {
            const Retire r = (*retire_q)[rq_head++ & (kRetireCap - 1U)];
            const sup::GwOrderEntry* e = view.find(r.clord);
            if (e != nullptr && is_terminal_status(e->status)) {
                view_erased += view.erase(r.clord) ? 1U : 0U;
            }
        }
        std::size_t len = 0;
        uint32_t tag = 0;
        for (int k = 0; k < 64; ++k) {
            if (rx) {
                const auto* frame = rx->front();
                if (frame == nullptr) {
                    break;
                }
                // As below, FIX commits before processing (ResendRequest)
                // and OUCH after processing (at-least-once).
                if (v == 1) {
                    vo.consume(frame->size);
                }
                ad.on_bytes(frame->bytes.data(), frame->size, now, on_exec);
                if (v == 0) {
                    vo.consume(frame->size);
                }
                rx->consume();
                last_rx = now;
                work = true;
                continue;
            }
            const uint8_t* p = vo.peek(len, tag);
            if (p == nullptr) {
                break;
            }
            if (v == 1) {
                // FIX: the session's persisted next_in is the durable cursor. Consume first; a
                // message lost to a crash mid-processing is recovered by ResendRequest (PossDup).
                const std::size_t n = std::min(len, fix_scratch.size());
                std::memcpy(fix_scratch.data(), p, n);
                vo.consume(len);
                ad.on_bytes(fix_scratch.data(), n, now, on_exec);
            } else {
                ad.on_bytes(p, len, now, on_exec);
                vo.consume(len);  // OUCH: consume after processing, at-least-once, core de-duplicates
            }
            last_rx = now;
            work = true;
        }
        poll_reset(now);
        if (rx && ready && !ad.logged_in() && exec::may_relogin(ad.down_reason())) {
            rx->callback().on_disconnect();  // (else: a new process would log on again)
        }
        const bool active = ad.logged_in() && (!rx || rx->state() == exec::GatewayState::OPEN);
        if (LLTS_UNLIKELY(active != up)) {
            up = active;
            if (up) {
                relogin.up(now);
                new_session();
                check_venue = limits.on();
                session.since_ns.store(now, std::memory_order_relaxed);
                session.down_reason.store(0, std::memory_order_release);
                breaks = ad.breaks();
            } else {
                // Counted first: when core sees the session up again it also sees that it must reconcile it.
                w.nc->session_drops[v].fetch_add(1, std::memory_order_acq_rel);
                relogin.lost(now);
                set_down(ad.down_reason(), now);
            }
        } else if (LLTS_UNLIKELY(active && ad.breaks() != breaks)) {
            // The session goes on, but orders sent on it never arrived, or answers never will: like a new one.
            breaks = ad.breaks();
            new_session();
            check_venue = limits.on();
            w.nc->session_drops[v].fetch_add(1, std::memory_order_acq_rel);
            say("[ord-gw %u] the venue lost messages of this session or reset its sequence numbers: "
                         "reconciling, no new orders until then", v);
        }
        w.nc->session_active[v].store(active ? 1U : 0U, std::memory_order_release);
        if (rx && rx->state() != exec::GatewayState::OPEN) {
            if (rx->drained()) {
                break;  // supervisor fences ex, restarts the session and reconciles
            }
            continue;
        }
        if (LLTS_UNLIKELY(!active)) {
            const exec::SessionDown why = ad.down_reason();
            if (why != exec::SessionDown::NONE) {
                set_reason(why);
            }
            if (exec::may_relogin(why) && relogin.due(now)) {
                log_on(now);
            }
        }
        if (active && !ready) {
            ready = true;
            w.set_ready();
        }
        if (recon.active) {
            work = poll_recon(now) || work;
        }
        if (limits.on() && active && !recon.active) {
            if (check_venue) {
                check_venue = false;
                start_recon({}, true, now);
            } else {
                work = limits.release(64, limit_clock, limited) != 0 || work;
            }
        }
        for (int k = 0; k < 64 && active && !recon.active; ++k) {
            if (rx && rx->state() != exec::GatewayState::OPEN) {
                break;
            }
            const protocol::EventHeader* h = orq.peek();
            if (h == nullptr) {
                break;
            }
            work = true;
            if (h->type == static_cast<uint16_t>(protocol::EventType::CONTROL_COMMAND)) {
                protocol::ControlCommand c{};
                std::memcpy(&c, h, sizeof(c));
                if (static_cast<protocol::ControlCmdType>(c.cmd_type) == protocol::ControlCmdType::RECONCILE_REQUEST) {
                    // GW-01: ask the venue for its open orders; the rows go to core once the
                    // answer and every report written before it have been processed (below).
                    // Orders behind this request wait until then.
                    if (limits.on()) {
                        const auto when = limits.request(c);
                        if (when == sup::GwSendGate::Request::FULL) {
                            break;
                        }
                        if (when == sup::GwSendGate::Request::QUEUED) {
                            orq.consume(h->slot_count);
                            continue;
                        }
                    }
                    start_recon(c, false, now);
                    orq.consume(h->slot_count);
                    break;
                }
            } else if (h->type == static_cast<uint16_t>(protocol::EventType::ORDER_INTENT)) {
                protocol::OrderIntent o{};
                std::memcpy(&o, h, sizeof(o));
                const bool crash = LLTS_UNLIKELY(
                    (w.nc->fault_gw_crash_before_consume[v].load(std::memory_order_relaxed) >> o.action & 1U) != 0);
                if (crash && v == 0) {  // fault injection: the venue must not answer before the crash
                    w.nc->fault_sim_hold_orders_ms.store(1000);
                    while (w.nc->fault_sim_hold_orders_ms.load() != 0 && !w.stop()) {
                        cpu_relax();
                    }
                }
                if (limits.on()) {
                    if (o.action != static_cast<uint8_t>(protocol::OrderAction::CANCEL)) {
                        limits.opening(o, limited);
                    } else if (epoch_gate.admit(ha::fence_epoch_of(o.header.seq))) {
                        limits.cancel(o, limit_clock, limited);
                    } else {
                        refuse_stale_epoch(o, now);
                    }
                } else if (!epoch_gate.admit(ha::fence_epoch_of(o.header.seq))) {
                    refuse_stale_epoch(o, now);
                } else if (o.action == static_cast<uint8_t>(protocol::OrderAction::NEW)) {
                    (void)handle_new(o, now, xproc_now_ns(), sup::exit_gate_open(*w.nc));
                } else if (o.action == static_cast<uint8_t>(protocol::OrderAction::REPLACE)) {
                    (void)handle_replace(o, now, xproc_now_ns(), sup::exit_gate_open(*w.nc));
                } else {
                    const sup::GwOrderEntry* e = view.find(o.client_order_id);
                    if (e != nullptr && !is_terminal_status(e->status)) {
                        if (w.nc->fault_gw_lost_cancels[v].load(std::memory_order_relaxed) != 0) {
                            w.nc->fault_gw_lost_cancels[v].fetch_sub(1, std::memory_order_relaxed);  // fault injection
                        } else {
                            (void)ad.send_cancel(o.client_order_id, o.instrument_id, now);
                        }
                        ++cancels;
                    } else {
                        unknown_cancel(o, now);
                    }
                }
                if (crash && view.find(o.client_order_id) != nullptr) {  // (it was sent)
                    w.nc->fault_gw_crash_before_consume[v].store(0);
                    (void)::kill(::getpid(), SIGKILL);
                }
            }
            orq.consume(h->slot_count);
        }
        if (active && !recon.active) {
            // SUP-04: read the epoch first, then see the queue empty - every older intent has been
            // handled, and the gate rejects any that still arrives.
            const uint64_t e = epoch_gate.current_epoch();
            if (e > w.nc->gw_fenced_epoch[v].load(std::memory_order_relaxed) && orq.peek() == nullptr &&
                limits.openings_waiting() == 0) {
                (void)epoch_gate.admit(e);
                w.nc->gw_fenced_epoch[v].store(e, std::memory_order_release);
            }
        }
        if (now >= next_timer) {
            ad.heartbeat(limits.on() ? xproc_now_ns() : now);  // (limits: messages are sent later than `now`)
            next_timer = now + 100'000'000;
            if constexpr (requires { ad.peer_silent(); }) {  // (FIX: TestRequest, in heartbeat())
                if (active && silence.expired(last_rx, now)) {
                    ad.peer_silent();  // the next pass finds the session lost
                }
            }
        }
        if (now >= next_pub) {
            w.stat(sup::stat::kGwOrdersSent, sent);
            w.stat(sup::stat::kGwCancelsSent, cancels);
            w.nc->gw_replaces_sent[v].store(replaces, std::memory_order_relaxed);
            w.stat(sup::stat::kGwRejectedLocked, locked);
            w.stat(sup::stat::kGwDupRejected, dups);
            w.stat(sup::stat::kGwT2tP50, hist->percentile(50.0));
            w.stat(sup::stat::kGwT2tP99, hist->percentile(99.0));
            w.stat(sup::stat::kGwT2tP999, hist->percentile(99.9));
            for (unsigned win = 0; win < 2; ++win) {
                const auto& hh = (*s1_hist)[win];
                w.nc->s1_lat[v][win][0].store(hh.count(), std::memory_order_relaxed);
                w.nc->s1_lat[v][win][1].store(hh.percentile(50.0), std::memory_order_relaxed);
                w.nc->s1_lat[v][win][2].store(hh.percentile(99.0), std::memory_order_relaxed);
                w.nc->s1_lat[v][win][3].store(hh.percentile(99.9), std::memory_order_relaxed);
            }
            w.nc->gw_view_erased[v].store(view_erased, std::memory_order_relaxed);
            session.last_rx_ns.store(last_rx, std::memory_order_relaxed);
            alloc_guard.publish(w);
            next_pub = now + 10'000'000;
        }
        w.idle(work);
    }
    alloc_guard.disarm(w);
    session.last_rx_ns.store(last_rx, std::memory_order_relaxed);
    if (rx) {
        rx->close();
        receiver_stop.store(true, std::memory_order_release);
        receiver.join();
        w.nc->session_active[v].store(0, std::memory_order_release);
        if (!w.stop()) {
            say("[ord-gw %u] receive session stopped (reason %u), reconnecting",
                         v, static_cast<unsigned>(rx->state()));
            return 4;
        }
    }
    return 0;
}

int run_ord_gw(WorkerCtx& w, unsigned v) {
    if (v == 0) {
        auto ad = std::make_unique<exec::OuchVenueAdapter>(0);
        return ord_gw_loop(w, v, *ad);
    }
    const exec::fix::FixSessionConfig fix_cfg{"LLTS", "VENUE", 1'000'000'000ULL, true};
    auto ad = std::make_unique<exec::FixVenueAdapter>(1, fix_cfg);
    // Resume sequence numbers from SHM: a restarted gateway continues the same FIX session.
    ad->session().restore_seqs(w.nc->fix_seq.next_out_seq.load(), w.nc->fix_seq.next_in_seq.load());
    ad->set_persist(&w.nc->fix_seq);
    return ord_gw_loop(w, v, *ad);
}

// ---------------------------------------------------------------------------------------------
// hw-sim (HAL-01, Group C decision 6): the hardware fast path as a supervised node process.
//   hwm  exchange-sim -> device  every A-line MoldUDP64 datagram (a mirrored market port); the
//        device front end presents each message as its own Eth/IPv4/UDP/MoldUDP64 frame
//   hwc  core -> device          posted MMIO writes (heartbeat, arm / kill, rules, templates)
//   hwa  device -> core          HwAuditEvent ring (channel 4)
//   hwt  device -> exchange-sim  order frames the device put on the venue 0 wire
// The device model is hal::HalDeviceModel - the executable spec that the Phase 5 tests prove
// bit-identical to the Verilator RTL. Time base: one tick per elapsed microsecond. A device
// power-on (process start) begins disarmed with every rule cleared.
// ---------------------------------------------------------------------------------------------
int run_hw_sim(WorkerCtx& w) {
    ipc::ShmBytePipe cmd, md, tx;
    ipc::ShmSpscRing audit;
    if (!attach_ring(cmd, w.names.get(sup::kShmHwCmd)) || !attach_ring(md, w.names.get(sup::kShmHwMd)) ||
        !attach_ring(tx, w.names.get(sup::kShmHwTx)) || !attach_ring(audit, w.names.get(sup::kShmHwAudit))) {
        return 2;
    }
    tx.writer_resync();
    if (!audit.producer_bind(static_cast<int32_t>(::getpid()))) {
        return 3;
    }
    // Every audit is in the ring before the TX frame it describes reaches the wire: a fire that
    // left the device is always visible to the core (the DMA ring back-pressures the device).
    struct Out final : hal::HalOutputSink {
        std::vector<std::vector<uint8_t>> frames;
        std::vector<protocol::HwAuditEvent> audits;
        void on_tx_frame(const uint8_t* d, std::size_t n) noexcept override { frames.emplace_back(d, d + n); }
        void on_audit(const protocol::HwAuditEvent& e) noexcept override { audits.push_back(e); }
    };
    auto dev = std::make_unique<hal::HalDeviceModel>();
    Out out;
    out.frames.reserve(64);
    out.audits.reserve(64);
    dev->set_sink(&out);
    uint64_t rx_frames = 0, tx_frames = 0;
    bool killed = true;  // the core's last kill bit
    uint64_t unkilled_ns = 0;
    const auto& strategy_down = w.nc->strategy_down_ns[w.nc->hw_rule.strategy_id % sup::kNumStrategies];
    auto flush = [&] {
        for (const auto& e : out.audits) {
            while (!audit.try_push(e)) {
                if (w.stop()) {
                    return;
                }
                w.heartbeat();
                sleep_us(50);
            }
        }
        out.audits.clear();
        for (const auto& f : out.frames) {
            while (!tx.write(f.data(), f.size())) {
                if (w.stop()) {
                    return;
                }
                w.heartbeat();
                sleep_us(50);
            }
            ++tx_frames;
        }
        out.frames.clear();
    };
    w.nc->hw_active_bank.store(0, std::memory_order_relaxed);  // power-on: bank 0, everything disabled
    w.nc->hw_bank_version.store(0, std::memory_order_relaxed);
    w.nc->hw_status_flags.store(0, std::memory_order_relaxed);
    w.nc->hw_device_gen.fetch_add(1, std::memory_order_acq_rel);
    w.nc->hw_device_ready.store(1, std::memory_order_release);
    w.set_ready();
    uint64_t last_tick = xproc_now_ns(), next_pub = 0;
    std::array<uint8_t, hal::kMaxRxFrame> frame{};
    while (!w.stop()) {
        const uint64_t now = xproc_now_ns();
        w.heartbeat();
        bool work = false;
        // time base first: a core that stopped heartbeating trips the watchdog before any
        // later frame can fire
        if (now > last_tick + hal::kHalTickNs) {
            const uint64_t n = (now - last_tick) / hal::kHalTickNs;
            dev->tick(static_cast<uint32_t>(std::min<uint64_t>(n, 1'000'000)));
            last_tick += n * hal::kHalTickNs;
            flush();
        }
        std::size_t len = 0;
        uint32_t tag = 0;
        const uint32_t hold = w.nc->fault_hw_hold.load(std::memory_order_acquire);
        for (int k = 0; k < 256 && (hold & 1U) == 0; ++k) {
            const uint8_t* p = cmd.peek(len, tag);
            if (p == nullptr) {
                break;
            }
            if (static_cast<hal::HalOpKind>(tag) == hal::HalOpKind::MMIO_WRITE && len >= sizeof(hal::ShmMmioRecord)) {
                hal::ShmMmioRecord m{};
                std::memcpy(&m, p, sizeof(m));
                dev->mmio_write(m.addr, m.value);
                if (m.addr == hal::kHalAddrArmKill) {
                    const bool kill = (m.value >> 32U) != 0;
                    const auto stopped = [&](uint64_t since, std::atomic<uint64_t>& last, std::atomic<uint64_t>& longest) {
                        const uint64_t took = xproc_now_ns() - since;
                        last.store(took, std::memory_order_relaxed);
                        longest.store(std::max(took, longest.load(std::memory_order_relaxed)), std::memory_order_relaxed);
                    };
                    const uint64_t since = w.nc->md_feed.unsynced_ns.load(std::memory_order_acquire);
                    if (kill && !killed && since > unkilled_ns && w.nc->md_synced.load(std::memory_order_acquire) == 0) {
                        stopped(since, w.nc->hw_md_stop_ns, w.nc->hw_md_stop_max_ns);
                    }
                    if (const uint64_t down = strategy_down.load(std::memory_order_acquire); kill && !killed && down > unkilled_ns) {
                        stopped(down, w.nc->hw_down_stop_ns, w.nc->hw_down_stop_max_ns);
                    }
                    if (kill && !killed) {
                        w.nc->hw_killed_at_ns.store(xproc_now_ns(), std::memory_order_release);
                    }
                    unkilled_ns = !kill && killed ? xproc_now_ns() : unkilled_ns;
                    killed = kill;
                }
            }
            cmd.consume(len);
            flush();
            work = true;
        }
        for (int k = 0; k < 64; ++k) {
            const uint8_t* p = md.peek(len, tag);
            if (p == nullptr) {
                break;
            }
            if ((hold & 2U) != 0) {
                md.consume(len);
                continue;
            }
            // MoldUDP64: session[10] seq[8] count[2] then {len[2] message}...
            if (len >= 20) {
                hal::IngressHeader ih{};
                std::memcpy(ih.mold_session.data(), p, 10);
                const uint64_t seq = common::load_be64(p + 10);
                const uint16_t cnt = common::load_be16(p + 18);
                std::size_t off = 20;
                for (uint16_t i = 0; cnt != 0xFFFFU && i < cnt && off + 2 <= len; ++i) {
                    const uint16_t ml = common::load_be16(p + off);
                    if (off + 2 + ml > len) {
                        break;
                    }
                    ih.mold_seq = seq + i;
                    ih.mold_count = 1;
                    const std::size_t fl = hal::build_ingress_frame(ih, p + off + 2, ml, frame.data(), frame.size());
                    if (fl != 0) {
                        dev->rx_frame(frame.data(), fl);
                        ++rx_frames;
                        if (!out.frames.empty() && w.nc->md_synced.load(std::memory_order_acquire) == 0) {
                            w.nc->hw_fired_unsynced.fetch_add(out.frames.size(), std::memory_order_relaxed);
                        }
                        if (!out.frames.empty() && strategy_down.load(std::memory_order_acquire) != 0) {
                            w.nc->hw_fired_strategy_down.fetch_add(out.frames.size(), std::memory_order_relaxed);
                        }
                        flush();
                    }
                    off += 2U + ml;
                }
            }
            md.consume(len);
            work = true;
        }
        if (now >= next_pub) {
            const hal::HalControlRegisters r = dev->status();
            w.nc->hw_status_flags.store(r.hw_status_flags, std::memory_order_relaxed);
            w.nc->hw_active_bank.store(r.active_bank_select, std::memory_order_relaxed);
            w.nc->hw_bank_version.store(r.active_bank_version, std::memory_order_relaxed);
            w.nc->hw_fired.store(r.hw_fired_count, std::memory_order_relaxed);
            w.nc->hw_blocked.store(r.hw_blocked_count, std::memory_order_relaxed);
            w.nc->hw_rx_frames.store(rx_frames, std::memory_order_relaxed);
            w.nc->hw_tx_frames.store(tx_frames, std::memory_order_relaxed);
            next_pub = now + 1'000'000;
        }
        if (!work) {
            sleep_us(50);
        }
    }
    w.nc->hw_device_ready.store(0, std::memory_order_release);
    return 0;
}

// ---------------------------------------------------------------------------------------------
// journald / telemetryd / ctrl
// ---------------------------------------------------------------------------------------------
int run_journald(WorkerCtx& w) {
    ipc::ShmSpscRing jtp;
    if (!attach_ring(jtp, w.names.get(sup::kShmJournalTap))) {
        return 2;
    }
    jtp.consumer_bind(static_cast<int32_t>(::getpid()));
    // SUP-04: every durable frame is also pushed to the hot-standby core (best effort - the
    // standby reads any gap back from disk).
    ipc::ShmSpscRing rpl[2];
    for (unsigned i = 0; i < 2; ++i) {
        if (!attach_ring(rpl[i], w.names.get(sup::kShmReplica, i)) || !rpl[i].producer_bind(static_cast<int32_t>(::getpid()))) {
            return 3;
        }
    }
    const std::string dir = capture::capture_dir(w.run_dir, w.nc->boot_epoch) + "/journal";
    auto c = std::make_unique<capture::Consumer>(jtp, *w.nc);
    c->set_replicas(&rpl[0], &rpl[1]);
    if (!c->open(dir, xproc_now_ns())) {
        // Acknowledged history damaged, or unrelated files: never release ring slots past
        // it. Fail closed: the core sees the fault and the lag and stays cancel-only.
        capture::fault(*w.nc);
        say("[journald] cannot resume journal in %s -> journal fault (cancel-only)", dir.c_str());
        w.set_ready();
        while (!w.stop()) {
            w.heartbeat();
            sleep_us(1000);
        }
        return 4;
    }
    w.set_ready();
    // Orphan shutdown: keep appending until core wrote its final record (then drain as usual).
    w.drain_budget_ns = 3'000'000'000ULL + w.nc->cancel_drain_ns;
    w.drain_done = [&] { return w.nc->core_done.load(std::memory_order_acquire) != 0; };
    uint64_t next_pub = 0, stop_seen = 0;
    bool fsize_capped = false;
    bool roll_failed = false;
    for (;;) {
        const uint64_t now = xproc_now_ns();
        w.heartbeat();
        if (w.stop()) {
            // Drain the core's final records (CORE_STATE) before exiting, bounded so the
            // supervisor's 3 s shutdown deadline is never hit.
            stop_seen = stop_seen == 0 ? now : stop_seen;
            const bool core_gone = w.nc->core_done.load(std::memory_order_acquire) != 0 ||
                                   w.nc->procs[w.nc->ha_primary_slot.load(std::memory_order_acquire)].pid.load() <= 0;
            if ((core_gone && c->appended() == capture::tail(jtp)) || now - stop_seen > 2'000'000'000ULL) {
                break;
            }
        }
        const uint32_t delay = w.nc->journal_delay_us.load(std::memory_order_relaxed);
        if (w.nc->fault_journal_fsize.exchange(0, std::memory_order_acq_rel) != 0) {
            // Group C decision 8 (chaos S10): disk full. The file-size limit drops to 1 byte, so
            // the current (preallocated, mapped) segment keeps working and the next segment
            // allocation fails - as on a full disk.
            (void)std::signal(SIGXFSZ, SIG_IGN);
            struct rlimit rl {};
            (void)::getrlimit(RLIMIT_FSIZE, &rl);
            rl.rlim_cur = 1;
            fsize_capped = ::setrlimit(RLIMIT_FSIZE, &rl) == 0;
            // The disk is full from now on: allocate the next segment immediately instead of
            // waiting for the current one to fill (minutes on a slow sanitizer build).
            roll_failed = fsize_capped && !c->roll(now);
        }
        const int n = roll_failed ? -1 : c->step(now, delay != 0 ? 64 : 512);
        if (n < 0) {
            if (fsize_capped) {
                w.nc->journal_disk_full.fetch_add(1, std::memory_order_relaxed);
            }
            say("[journald] append / commit failed -> journal fault (cancel-only)");
            while (!w.stop()) {
                w.heartbeat();
                sleep_us(1000);
            }
            return 4;
        }
        if (delay != 0 && n > 0) {
            sleep_us(delay);  // fault injection: slow disk
        }
        if (now >= next_pub) {
            w.stat(sup::stat::kJrnRecords, c->durable());
            next_pub = now + 1'000'000;
        }
        w.idle(n > 0);
    }
    const bool ok = c->commit(xproc_now_ns());
    w.stat(sup::stat::kJrnRecords, c->durable());
    w.nc->journal_done.store(ok && c->durable() == capture::tail(jtp) ? 1U : 0U, std::memory_order_release);
    return 0;
}

int run_telemetryd(WorkerCtx& w) {
    // Group C decision 7: telemetryd reads the latency statistics md-gw (open-loop market data
    // latency) and both ord-gws (cross-process T2T) keep in NodeControl, derives rates, and
    // publishes one consistent snapshot (seqlock) for `llts_node ctl <tag> stats` plus a line in
    // telemetry.log. Prometheus export, TraceSpan and RBAC are deferred to the Linux phase.
    const std::string path = w.run_dir + "/telemetry.log";
    FILE* f = std::fopen(path.c_str(), "a");
    w.set_ready();
    uint64_t next = 0;
    uint64_t prev_ts = 0;
    uint64_t prev_orders = 0;
    uint64_t prev_md = 0;
    NodeControl& nc = *w.nc;
    while (!w.stop()) {
        const uint64_t now = xproc_now_ns();
        w.heartbeat();
        if (now >= next) {
            const ProcSlot& core = nc.procs[sup::kSlotCore];
            const ProcSlot& md = nc.procs[sup::kSlotMdGw];
            const ProcSlot* gws[sup::kNumVenues] = {&nc.procs[sup::kSlotOrdGw0], &nc.procs[sup::kSlotOrdGw1]};
            const uint64_t md_lat[5] = {nc.md_lat_count.load(), nc.md_lat_p50.load(), nc.md_lat_p99.load(),
                                        nc.md_lat_p999.load(), nc.md_lat_max.load()};
            uint64_t t2t[sup::kNumVenues][3]{};
            uint64_t orders = 0;
            for (unsigned v = 0; v < sup::kNumVenues; ++v) {
                t2t[v][0] = gws[v]->stat[sup::stat::kGwT2tP50].load();
                t2t[v][1] = gws[v]->stat[sup::stat::kGwT2tP99].load();
                t2t[v][2] = gws[v]->stat[sup::stat::kGwT2tP999].load();
                orders += gws[v]->stat[sup::stat::kGwOrdersSent].load();
            }
            const uint64_t md_msgs = md.stat[sup::stat::kMdForwarded].load();
            const uint64_t dt = prev_ts == 0 ? 0 : now - prev_ts;
            const auto rate = [dt](uint64_t cur, uint64_t prev) -> uint64_t {
                return dt == 0 || cur < prev ? 0 : (cur - prev) * 1'000'000'000ULL / dt;
            };
            const uint64_t orders_ps = rate(orders, prev_orders);
            const uint64_t md_ps = rate(md_msgs, prev_md);
            prev_ts = now;
            prev_orders = orders;
            prev_md = md_msgs;
            const uint64_t lag = nc.journal_lag.load();

            const uint64_t seq = nc.tel_seq.load(std::memory_order_relaxed);
            nc.tel_seq.store(seq + 1, std::memory_order_relaxed);  // odd: writing
            std::atomic_thread_fence(std::memory_order_release);
            nc.tel_ts_ns.store(now, std::memory_order_relaxed);
            for (unsigned k = 0; k < 5; ++k) {
                nc.tel_md_lat[k].store(md_lat[k], std::memory_order_relaxed);
            }
            for (unsigned v = 0; v < sup::kNumVenues; ++v) {
                for (unsigned k = 0; k < 3; ++k) {
                    nc.tel_t2t[v][k].store(t2t[v][k], std::memory_order_relaxed);
                }
            }
            nc.tel_orders_per_s.store(orders_ps, std::memory_order_relaxed);
            nc.tel_md_msgs_per_s.store(md_ps, std::memory_order_relaxed);
            nc.tel_journal_lag.store(lag, std::memory_order_relaxed);
            nc.tel_samples.fetch_add(1, std::memory_order_relaxed);
            nc.tel_seq.store(seq + 2, std::memory_order_release);

            if (f != nullptr) {
                std::fprintf(f,
                             "t=%llu stage=%u trading=%u core_acc=%llu gw0_sent=%llu t2t_p50=%llu p99=%llu pos=%lld"
                             " md_lat_n=%llu md_p50=%llu md_p99=%llu md_p999=%llu md_max=%llu gw1_t2t_p50=%llu"
                             " gw1_p99=%llu orders_ps=%llu md_ps=%llu jlag=%llu\n",
                             static_cast<unsigned long long>(now), nc.stage.load(), nc.trading_state.load(),
                             static_cast<unsigned long long>(core.stat[sup::stat::kCoreAccepted].load()),
                             static_cast<unsigned long long>(gws[0]->stat[sup::stat::kGwOrdersSent].load()),
                             static_cast<unsigned long long>(t2t[0][0]), static_cast<unsigned long long>(t2t[0][1]),
                             static_cast<long long>(nc.core_position.load()),
                             static_cast<unsigned long long>(md_lat[0]), static_cast<unsigned long long>(md_lat[1]),
                             static_cast<unsigned long long>(md_lat[2]), static_cast<unsigned long long>(md_lat[3]),
                             static_cast<unsigned long long>(md_lat[4]), static_cast<unsigned long long>(t2t[1][0]),
                             static_cast<unsigned long long>(t2t[1][1]), static_cast<unsigned long long>(orders_ps),
                             static_cast<unsigned long long>(md_ps), static_cast<unsigned long long>(lag));
                std::fflush(f);
            }
            next = now + 200'000'000;
        }
        sleep_us(1000);
    }
    if (f != nullptr) {
        std::fclose(f);
    }
    return 0;
}

int run_ctrl(WorkerCtx& w) {
    ipc::ShmSpscRing cc;
    if (!attach_ring(cc, w.names.get(sup::kShmCtrlCmd))) {
        return 2;
    }
    if (!cc.producer_bind(static_cast<int32_t>(::getpid()))) {
        return 3;
    }
    w.set_ready();
    uint64_t id = (static_cast<uint64_t>(w.slot->generation.load()) << 32) | 1U;
    // Group C decision 7: CLI requests newer than the last ack are forwarded. A ctrl crash
    // between push and ack makes its replacement forward that request again under a new
    // command id; every forwarded type (ARM / DISARM / KILL_SWITCH / CANCEL_ALL / RECONCILE / accept-diff) is
    // idempotent.
    while (!w.stop()) {
        w.heartbeat();
        if (w.nc->arm_request.exchange(0, std::memory_order_acq_rel) != 0) {
            if (w.nc->operator_hold.load(std::memory_order_acquire) != 0) {
                // Group C decision 7: an operator DISARM / halt outranks automatic re-arming.
                w.nc->ctrl_auto_arm_suppressed.fetch_add(1, std::memory_order_relaxed);
            } else {
                const auto c = make_authorized_cmd(protocol::ControlCmdType::ARM_TRADING, 0,
                                                   static_cast<uint8_t>(protocol::ControlScope::GLOBAL), id++,
                                                   w.arm_token, 2);
                push_blocking(cc, c, w);
            }
        }
        const uint64_t req = w.nc->cli_req_seq.load(std::memory_order_acquire);
        if (req != w.nc->cli_ack_seq.load(std::memory_order_relaxed)) {
            const auto t = static_cast<protocol::ControlCmdType>(w.nc->cli_req_type.load(std::memory_order_relaxed));
            const auto scope = static_cast<protocol::ControlScope>(w.nc->cli_req_scope.load(std::memory_order_relaxed));
            const uint32_t target = w.nc->cli_req_target.load(std::memory_order_relaxed);
            const int64_t value = w.nc->cli_req_value.load(std::memory_order_relaxed);
            const uint64_t op = w.nc->cli_req_operator.load(std::memory_order_relaxed);
            const bool global = scope == protocol::ControlScope::GLOBAL;
            const bool supported =
                t == protocol::ControlCmdType::ARM_TRADING || t == protocol::ControlCmdType::DISARM_TRADING ||
                t == protocol::ControlCmdType::KILL_SWITCH || t == protocol::ControlCmdType::CANCEL_ALL ||
                (t == protocol::ControlCmdType::RECONCILE_REQUEST && scope == protocol::ControlScope::GATEWAY) ||
                (t == protocol::ControlCmdType::UPDATE_PARAM && (target & 0xFFU) == core::kParamAcceptedDiff);
            sup::CliAck ack = sup::CliAck::REFUSED;
            uint64_t cmd_id = 0;
            if (supported) {
                if (t == protocol::ControlCmdType::DISARM_TRADING || t == protocol::ControlCmdType::CANCEL_ALL ||
                    (t == protocol::ControlCmdType::KILL_SWITCH && global && value == 0)) {
                    w.nc->operator_hold.store(1, std::memory_order_release);  // before core sees it
                }
                cmd_id = id++;
                auto c = make_authorized_cmd(t, target, static_cast<uint8_t>(scope), cmd_id, w.arm_token, op);
                c.value_ticks = value;
                push_blocking(cc, c, w);
                if (t == protocol::ControlCmdType::ARM_TRADING && global) {
                    w.nc->operator_hold.store(0, std::memory_order_release);
                }
                w.nc->ctrl_cli_commands.fetch_add(1, std::memory_order_relaxed);
                ack = sup::CliAck::SUBMITTED;
            }
            w.nc->cli_ack_command_id.store(cmd_id, std::memory_order_relaxed);
            w.nc->cli_ack_status.store(static_cast<uint32_t>(ack), std::memory_order_relaxed);
            w.nc->cli_ack_seq.store(req, std::memory_order_release);
        }
        sleep_us(200);
    }
    return 0;
}

int run_role(WorkerCtx& w, const sup::SlotSpec& spec);

int worker_main(std::size_t slot_idx, const char* tag, const char* run_dir) {
    (void)WorkerOutput::get();  // its thread and buffer: not in a hot loop
    WorkerCtx w{};
    w.slot_idx = slot_idx;
    std::snprintf(w.names.n.tag, sizeof(w.names.n.tag), "%s", tag);
    w.run_dir = run_dir;
    const sup::SlotSpec spec = sup::kSlotSpecs[slot_idx];
    // ARC-06: strategies get a read-only NodeControl (own ProcSlot page writable only).
    sup::NodeControlMapping ctl;
    if (!ctl.attach(w.names.get(sup::kShmControl), spec.role == Role::STRATEGY ? slot_idx : sup::kMaxProcs)) {
        say("[llts] worker %zu: control segment missing", slot_idx);
        return 2;
    }
    w.nc = ctl.get();
    w.writable_nc = !ctl.read_only();
    w.sup_pid = w.nc->supervisor_pid;
    w.fault_pause_done = w.nc->fault_pause.load(std::memory_order_relaxed);
    if (const char* tok = std::getenv(kArmTokenEnv); tok != nullptr) {
        w.arm_token = std::strtoull(tok, nullptr, 16);
        (void)::unsetenv(kArmTokenEnv);
    }
    if (w.nc->magic.load(std::memory_order_acquire) != sup::kNodeMagic || w.nc->schema_hash != protocol::kSchemaHash) {
        say("[llts] worker %zu: SCHEMA_HASH mismatch, refusing to attach", slot_idx);
        return 5;
    }
    w.slot = &w.nc->procs[slot_idx];
    WorkerOutput::get().slot.store(w.slot, std::memory_order_relaxed);
    // --spin busy-polls only the hot path (exchange-sim, md-gw, core, ord-gw, strategies).
    // journald / telemetryd / ctrl keep sleeping so the spinners are not oversubscribed.
    w.spin = w.nc->spin_mode != 0 && spec.role != Role::JOURNALD && spec.role != Role::TELEMETRYD && spec.role != Role::CTRL;
    // Phase 4 open-loop soak: the generator and the feed handler are the system under load;
    // they always busy-poll so idle sleeps do not distort the schedule.
    if (w.nc->md_rate_steps_per_sec != 0 && (spec.role == Role::EXCHANGE_SIM || spec.role == Role::MD_GW)) {
        w.spin = true;
    }
    w.heartbeat();
    // Reading a long log back is progress: a restarted journald, md-gw or core does so before it is ready.
    persistence::scan_progress = {[](void* p) { static_cast<WorkerCtx*>(p)->heartbeat(); }, &w};
    const int rc = run_role(w, spec);
    if (w.sup_lost && w.writable_nc) {
        w.nc->orphan_role_exited[slot_idx].store(1U, std::memory_order_release);
    }
    (void)WorkerOutput::get().writer.flush(std::chrono::milliseconds(200));
    return rc;
}

int run_role(WorkerCtx& w, const sup::SlotSpec& spec) {
    switch (spec.role) {
        case Role::JOURNALD:
            return run_journald(w);
        case Role::TELEMETRYD:
            return run_telemetryd(w);
        case Role::CTRL:
            return run_ctrl(w);
        case Role::EXCHANGE_SIM:
            return run_exchange_sim(w);
        case Role::MD_GW:
            return run_md_gw(w);
        case Role::ORD_GW:
            return run_ord_gw(w, spec.instance);
        case Role::CORE:
            return run_core(w);
        case Role::STRATEGY:
            return run_strategy_slot(w, spec.instance);
        case Role::HW_SIM:
            return run_hw_sim(w);
    }
    return 1;
}

// ---------------------------------------------------------------------------------------------
// Supervisor
// ---------------------------------------------------------------------------------------------
std::string self_exe_path(const char* argv0) {
#if defined(__APPLE__)
    char buf[4096];
    uint32_t sz = sizeof(buf);
    if (_NSGetExecutablePath(buf, &sz) == 0) {
        char real[4096];
        if (::realpath(buf, real) != nullptr) {
            return real;
        }
        return buf;
    }
#elif defined(__linux__)
    char buf[4096];
    const ssize_t n = ::readlink("/proc/self/exe", buf, sizeof(buf) - 1);
    if (n > 0) {
        buf[n] = '\0';
        return buf;
    }
#endif
    return argv0;
}

constexpr const char* kSessionName[sup::kNumVenues] = {"OUCH", "FIX"};

// The last fill that was not counted because its ExecID had been used for something else.
std::string exec_conflict_line(const sup::ExecReuseReport& x) {
    const auto fill = [](const sup::ExecReuseReport::Fill& f) {
        char b[160];
        const uint32_t side = f.side.load();
        std::snprintf(b, sizeof(b), "order %llu %s %d at %lld, %d left%s", static_cast<unsigned long long>(f.clord.load()),
                      side == static_cast<uint32_t>(protocol::Side::BUY) ? "BUY"
                      : side == static_cast<uint32_t>(protocol::Side::SELL) ? "SELL" : "side unknown",
                      f.qty.load(), static_cast<long long>(f.price.load()), f.leaves.load(),
                      f.refused.load() != 0 ? " (not counted)" : "");
        return std::string(b);
    };
    const uint64_t id = x.exec_id.load();
    char head[160];
    std::snprintf(head, sizeof(head), "%s ExecID %llu, %s: before ", (id >> 56U) < sup::kNumVenues ? kSessionName[id >> 56U] : "?",
                  static_cast<unsigned long long>(id & 0x00FF'FFFF'FFFF'FFFFULL),
                  core::exec_conflict_text(static_cast<core::ExecConflict>(x.reason.load())));
    return head + fill(x.first) + "; now " + fill(x.second);
}

// The last ctl reset-seq that was sent to the venue.
std::string seq_reset_line(unsigned v, const sup::SeqReset& r) {
    char when[32] = "?";
    const auto t = static_cast<std::time_t>(r.at_utc.load());
    std::tm tm{};
    if (::gmtime_r(&t, &tm) != nullptr) {
        (void)std::strftime(when, sizeof(when), "%Y-%m-%dT%H:%M:%SZ", &tm);
    }
    const auto n = [](const std::atomic<uint64_t>& x) { return static_cast<unsigned long long>(x.load()); };
    const auto result = static_cast<sup::SeqResetResult>(r.outcome.load());
    char b[400];
    int at = std::snprintf(b, sizeof(b), "session %s sequence reset by operator %llu at %s: ", kSessionName[v], n(r.by), when);
    char* const p = b + at;
    const std::size_t left = sizeof(b) - static_cast<std::size_t>(at);
    if (result == sup::SeqResetResult::FAILED && r.reason.load() == static_cast<uint32_t>(exec::SessionDown::STARTING)) {
        std::snprintf(p, left, "FAILED, the gateway restarted before the venue answered; it logs on with the old numbers "
                      "out=%llu in=%llu", n(r.old_out), n(r.old_in));
    } else if (result == sup::SeqResetResult::FAILED) {
        std::snprintf(p, left, "FAILED, %s; next numbers stay out=%llu in=%llu, no further login",
                      exec::session_down_text(static_cast<exec::SessionDown>(r.reason.load())), n(r.old_out), n(r.old_in));
    } else if (result != sup::SeqResetResult::DONE) {
        std::snprintf(p, left, "sent, not answered yet; next numbers were out=%llu in=%llu", n(r.old_out), n(r.old_in));
    } else {
        std::snprintf(p, left, "done; next numbers out=%llu in=%llu -> out=%llu in=%llu", n(r.old_out), n(r.old_in),
                      n(r.new_out), n(r.new_in));
    }
    return b;
}

std::string recovery_wait_text(uint32_t wait) {
    std::string s;
    for (const auto& t : sup::kRecoveryWaitText) {
        if ((wait & t.bit) != 0) {
            s += std::string(" [") + t.text + "]";
        }
    }
    return s;
}

std::string strategy_stop_text(uint32_t why) {
    std::string s;
    for (unsigned i = 0; i < sup::kStrategyStops; ++i) {
        if ((why & (1U << i)) != 0) {
            s += std::string(" [") + sup::kStrategyStopText[i] + "]";
        }
    }
    return s;
}

// Strategy process p trades as p, and as a group also as p + kNumStrategies and so on.
bool strategy_exists(const NodeControl& nc, std::size_t sid) {
    if (sid >= sup::kCoreStrategySlots) {
        return false;
    }
    const std::string_view name(nc.strategy_name[sid % sup::kNumStrategies]);
    const sup::StrategyRegistration* e = sup::find_strategy(node_registry::kNodeStrategies, name.empty() ? "demo" : name);
    return sid / sup::kNumStrategies < (e != nullptr ? e->members : 1U);
}

// SIGINT, SIGTERM and SIGHUP ask for the same stop as `ctl stop`. The handler only counts.
std::atomic<uint32_t> g_stop_signals{0};
std::atomic<int> g_stop_signal{0};
static_assert(std::atomic<uint32_t>::is_always_lock_free && std::atomic<int>::is_always_lock_free);
constexpr int kStopSignals[] = {SIGINT, SIGTERM, SIGHUP};
extern "C" void on_stop_signal(int sig) {
    g_stop_signal.store(sig);
    g_stop_signals.fetch_add(1);
}
// One Ctrl-C can arrive twice: from the terminal and passed on by a wrapper.
constexpr uint64_t kSameSignalNs = 500'000'000ULL;

void catch_stop_signals() {
    for (const int sig : kStopSignals) {
        struct sigaction now {};
        if (::sigaction(sig, nullptr, &now) == 0 && now.sa_handler == SIG_IGN) {
            continue;  // nohup, or started in the background by a script
        }
        struct sigaction a {};
        a.sa_handler = on_stop_signal;
        a.sa_flags = SA_RESTART;
        sigemptyset(&a.sa_mask);
        (void)::sigaction(sig, &a, nullptr);
    }
}

const char* order_state_name(uint8_t state) {
    switch (static_cast<core::CoreOrderState>(state)) {
        case core::CoreOrderState::PENDING_NEW: return "new order not confirmed";
        case core::CoreOrderState::LIVE: return "open, no cancel on its way";
        case core::CoreOrderState::PENDING_CANCEL: return "cancel not confirmed";
        case core::CoreOrderState::PENDING_REPLACE: return "change not confirmed";
        case core::CoreOrderState::UNKNOWN: return "outcome not known";
        default: return "?";
    }
}

// One order that may still be open after the stop.
std::string open_order_line(const sup::StopReport::Order& o) {
    char b[200];
    (void)std::snprintf(b, sizeof(b), "%-4s order %llu  strategy %u  %s %lld @ %lld  %s", kSessionName[o.venue % sup::kNumVenues],
                        static_cast<unsigned long long>(o.clord), o.strategy,
                        o.side == static_cast<uint8_t>(protocol::Side::BUY) ? "BUY" : "SELL", static_cast<long long>(o.leaves),
                        static_cast<long long>(o.price), order_state_name(o.state));
    return b;
}

struct Supervisor {
    std::string exe;
    std::string run_dir;
    Names names{};
    bool spin{false};
    bool chaos{false};
    bool split_gateway_rx{false};
    struct SessionLog {
        uint32_t down{0};  // exec::SessionDown as logged last
        uint64_t since_ns{0};
        uint64_t next_ns{0};
        uint64_t resets{0};  // SeqReset::finished
    } session_log[sup::kNumVenues];
    struct StrategyLog {
        uint32_t why{0};  // sup::StrategyStop bits as logged last
        bool open{false};
        uint64_t next_ns{0};
    } strategy_log[sup::kCoreStrategySlots];
    struct MarketLog {
        uint32_t down{0};  // capture::MarketDown as logged last
        uint64_t since_ns{0};
        uint64_t next_ns{0};
        uint64_t restarts{0};
    } md_log;
    struct PositionLog {
        uint32_t state{~0U};  // sup::PositionState as logged last
        int64_t diff{0};
    } position_log[sup::kNumVenues];
    struct ExecLog {
        uint64_t conflicts{0}, counted{0};
        uint64_t next_ns{0};
    } exec_log;
    struct RecoveryLog {
        uint32_t wait{0};  // sup::RecoveryWait as logged last; 0 = nothing logged
        uint64_t last_ns{0};
        uint64_t next_ns{0};
        uint64_t since_ns{0};
    } recovery_log;
    uint64_t duration_ms{0};
    uint64_t md_rate{0};
    uint64_t quote_interval_us{0};
    uint64_t kill_drill{0};
    uint64_t strategy_kill_drill{0};
    uint64_t strategy_leash_ms{250};
    uint64_t md_min_messages{0};
    uint64_t md_min_samples{0};
    uint64_t jtp_slots{kJournalTapSlots};
    uint32_t journal_delay_us{0};
    uint64_t journal_stall_ms{0};
    uint64_t journal_stall_at_ms{200};
    uint64_t journal_flood{0};
    uint64_t snapshot_every{200000};  // SUP-04: standby core snapshot interval (WAL records)
    bool replay_after{false};
    std::array<std::string, sup::kNumStrategies> strategy_names{};
    std::string capture;
    uint64_t seen_alerts{0}, seen_locks{0}, last_recovery_arm_ns{0};
    ipc::ShmRegion ctl;
    NodeControl* nc{nullptr};
    ipc::ShmBytePipe md_a, md_b, snq, sns, vi[2], vo[2], vq[2], vr[2];
    ipc::ShmSpmcRing mkt;
    ipc::ShmSpscRing in[sup::kNumStrategies], fl[sup::kNumStrategies], orq[sup::kNumVenues], ex[sup::kNumVenues], dc[sup::kNumVenues], jtp, rpl[2], sc, cc;
    ipc::ShmBytePipe hwc, hwm, hwt;  // HAL-01: core -> hw-sim, market tap, device TX
    ipc::ShmSpscRing hwa;            // HAL-01: device audit ring
    sup::NodeControl::HwRuleConfig hw_rule{};
    uint32_t hw_wd_us{5'000};
    uint32_t reject_breaker{0};  // Group C decision 8: --reject-breaker N (0 = off)
    uint64_t refused_cancel_wait_ns{core::TradingCoreConfig{}.refused_cancel_wait_ns};  // --refused-cancel-wait-ms
    uint64_t max_order_age_us{sup::kGwMaxOrderAgeNs / 1000U};  // --max-order-age-us N (0 = off)
    uint64_t pause_limit_ns{sup::kPauseLimitNs};               // --pause-limit-ms N (0 = off)
    uint64_t ouch_silence_ns{exec::SilenceTimer::kDefaultLimitNs};  // --ouch-silence-ms N
    // --strategy-rate [SID=]N[:BURST]; the core's default for the rest, or an equal share under a limit
    std::array<risk::StrategyRate, sup::kCoreStrategySlots> rates{};
    std::array<bool, sup::kCoreStrategySlots> rate_named{};  // set with SID=
    // Message limits per exchange account and per connection (0 = no limit).
    uint32_t account_rate{0};           // --account-rate N
    uint32_t venue_rate{0};             // --venue-rate N
    uint32_t cancel_reserve_pct{risk::kDefaultCancelReservePct};  // --cancel-reserve PCT
    uint64_t rate_window_ns{risk::kDefaultRateWindowNs};          // --rate-window-us N
    uint64_t cancel_drain_ms{10'000};                             // --cancel-drain-ms N
    uint64_t next_backlog_log_ns{0}, backlog_since_ns{0};
    bool backlog_seen{false};
    int64_t max_loss_ticks{capture::Decisions::kStrategyLimits.max_loss_ticks};  // --max-loss-ticks N (0 = off)
    uint64_t cmd_id{1};
    uint64_t t0{0};
    uint64_t arm_token{0};  // RSK-06: per-boot random token, handed to core + ctrl only
    // SUP-03: set once the last step of the boot (stage 5) has armed trading. Until then only that
    // step asks for a global ARM; it repeats the request until the core accepts it, so a core
    // restart or journal back-pressure during the boot needs no ARM of its own.
    bool boot_armed{false};
    bool pending_core_rearm{false};
    // Post-core-crash ARM is retried (fresh command id) until core accepts it, like Stage 5:
    // a single refusal (e.g. md_synced briefly 0 or WAL not yet admitting after replay) must
    // not leave the node LOCKED forever. 0 = not retrying.
    uint64_t core_rearm_next_ns{0}, core_rearm_deadline_ns{0}, core_rearm_rejects0{0};
    bool pending_strategy_rearm[sup::kNumStrategies]{};
    uint64_t strategy_cancel_baseline[sup::kNumStrategies]{};
    bool pending_gw_recon[sup::kNumVenues]{};
    common::HeartbeatWatch watch[sup::kNumSlots]{};        // READY
    common::HeartbeatWatch start_watch[sup::kNumSlots]{};  // STARTING
    common::ProcessIdentity owner{};  // LLTS_NODE_EXIT_WITH; pid 0 = none
    bool owner_gone{false};
    uint64_t next_owner_check_ns{0};
    uint32_t signals_seen{0};
    uint64_t first_signal_ns{0};
    common::LineWriter& out{common::LineWriter::start(STDOUT_FILENO, 32U << 10U)};
    bool hurry{false};  // told to stop twice: do not wait for the venues any longer

    void log(const char* fmt, ...) __attribute__((format(printf, 2, 3))) {
        char line[common::LineWriter::kLongest];
        va_list ap;
        va_start(ap, fmt);
        (void)std::vsnprintf(line, sizeof(line), fmt, ap);
        va_end(ap);
        // Does not wait for the terminal: the heartbeat of this process and the watchdog must go on.
        if (!out.print("[supervisor +%8.3f ms] %s", static_cast<double>(xproc_now_ns() - t0) / 1e6, line) && nc != nullptr) {
            nc->supervisor_lines_dropped.fetch_add(1, std::memory_order_relaxed);
        }
    }

    [[nodiscard]] uint64_t strategy_pauses() const {
        uint64_t n = 0;
        for (std::size_t i = 0; i < sup::kNumStrategies; ++i) {
            n += nc->procs[sup::kSlotStrategy0 + i].pauses.load();
        }
        return n;
    }
    [[nodiscard]] bool rate_limited() const { return account_rate != 0 || venue_rate != 0; }
    [[nodiscard]] risk::RateLimit account_limit() const {
        return risk::make_rate_limit(account_rate, cancel_reserve_pct, rate_window_ns);
    }
    [[nodiscard]] risk::RateLimit venue_limit() const {
        return risk::make_rate_limit(venue_rate, cancel_reserve_pct, rate_window_ns);
    }

    // Which strategies trade, what each may send, and whether that fits the limits. False: do not start.
    bool plan_rates() {
        for (unsigned p = 0; p < sup::kNumStrategies; ++p) {
            const auto* e = sup::find_strategy(node_registry::kNodeStrategies,
                                               strategy_names[p].empty() ? std::string_view("demo") : strategy_names[p]);
            for (std::size_t m = 0; e != nullptr && m < e->members; ++m) {
                rates[p + m * sup::kNumStrategies].present = true;
            }
        }
        for (std::size_t s = 0; s < rates.size(); ++s) {
            if (rate_named[s] && !rates[s].present) {
                std::fprintf(stderr, "refusing to start: --strategy-rate %zu=...: no strategy trades with that id\n", s);
                return false;
            }
        }
        const auto account = account_limit(), venue = venue_limit();
        // Rules are armed one at a time, at most every kHwPublishIntervalNs.
        const auto hardware = hw_rule.enabled != 0 && rate_limited()
                                  ? static_cast<uint32_t>(rate_window_ns / kHwPublishIntervalNs + 1U) : 0U;
        if (const std::string why = risk::plan_rates(account, venue, hardware, rates); !why.empty()) {
            std::fprintf(stderr, "refusing to start: %s\n", why.c_str());
            return false;
        }
        for (auto& r : rates) {
            if (rate_limited() ? !r.present : !r.given) {
                r.per_sec = rate_limited() ? 1 : capture::Decisions::kStrategyLimits.max_msgs_per_sec;
                r.burst = rate_limited() ? 1 : capture::Decisions::kStrategyLimits.burst;
            }
        }
        if (!rate_limited()) {
            return true;
        }
        log("message limits: account %u/s (%u only for cancels), each connection %u/s (%u only for cancels), window %.3f s",
            account.limit, account.cancel_reserve, venue.limit, venue.cancel_reserve,
            static_cast<double>(rate_window_ns) / 1e9);
        for (std::size_t s = 0; s < rates.size(); ++s) {
            if (rates[s].present) {
                log("  strategy %zu '%s': %llu/s, burst %llu (%s)", s,
                    strategy_names[s % sup::kNumStrategies].empty() ? "demo" : strategy_names[s % sup::kNumStrategies].c_str(),
                    static_cast<unsigned long long>(rates[s].per_sec), static_cast<unsigned long long>(rates[s].burst),
                    rates[s].given ? "--strategy-rate" : "equal share of what is left");
            }
        }
        if (hardware != 0) {
            log("  hardware rule: %u/s set aside", hardware);
        }
        return true;
    }

    [[nodiscard]] uint64_t cancels_waiting() const {
        uint64_t n = 0;
        for (const auto& w : nc->gw_cancels_waiting) {
            n += w.load(std::memory_order_acquire);
        }
        return n;
    }

    // Cancels held back by the limits: how many, and when the last one goes out.
    void watch_backlog() {
        const uint64_t now = xproc_now_ns();
        if (!rate_limited() || now < next_backlog_log_ns) {
            return;
        }
        const uint64_t n = cancels_waiting();
        if (n == 0) {
            backlog_since_ns = now;
        }
        if (now - backlog_since_ns > 100'000'000ULL) {  // a cancel that waits a moment is no news
            log("cancels waiting for the message limit: OUCH=%llu FIX=%llu, all sent in %.0f ms",
                static_cast<unsigned long long>(nc->gw_cancels_waiting[0].load()),
                static_cast<unsigned long long>(nc->gw_cancels_waiting[1].load()), static_cast<double>(sup::cancels_done_in_ns(*nc, now)) / 1e6);
            next_backlog_log_ns = now + 1'000'000'000ULL;
            backlog_seen = true;
        } else if (backlog_seen && n == 0) {
            log("cancels waiting for the message limit: none left");
            backlog_seen = false;
        }
    }

    // The market data: that the feed started over, and why the book cannot be used if that lasts. A gap
    // that a snapshot closes within a moment is no news.
    void watch_market() {
        const uint64_t now = xproc_now_ns();
        const sup::MdFeed& f = nc->md_feed;
        if (nc->stage.load() < 3) {
            return;
        }
        if (const uint64_t n = f.restarts.load(std::memory_order_acquire); n != md_log.restarts) {
            md_log.restarts = n;
            log("market data: the feed started over (%s), the book is dropped and built again",
                md::feed_restart_text(static_cast<md::FeedRestart>(f.restart_reason.load())));
        }
        const uint32_t why = f.down.load(std::memory_order_acquire);
        const uint64_t since = f.since_ns.load();
        if (why == 0 && md_log.down != 0) {
            md_log.down = 0;
            log("market data usable again after %.0f ms", static_cast<double>(now - md_log.since_ns) / 1e6);
        } else if (why != 0 && now > since + 1'000'000'000ULL && now >= md_log.next_ns) {
            log("market data %sDOWN for %.1f s: %s", md_log.down != 0 ? "still " : "", static_cast<double>(now - since) / 1e9,
                capture::market_down_text(static_cast<capture::MarketDown>(why)));
            md_log.since_ns = md_log.down != 0 ? md_log.since_ns : since;
            md_log.next_ns = now + (md_log.down != 0 ? 30'000'000'000ULL : 5'000'000'000ULL);
            md_log.down = why;
        }
    }

    // A position difference to a venue that nobody has accepted, and why the node stays in CANCEL_ONLY.
    void watch_positions() {
        if (nc->stage.load() < 5) {
            return;
        }
        const uint64_t now = xproc_now_ns();
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            const sup::PositionReport& r = nc->position_report[v][0];
            const uint32_t state = r.state.load(std::memory_order_acquire);
            const int64_t diff = r.diff.load();
            PositionLog& l = position_log[v];
            if (state == l.state && (state != static_cast<uint32_t>(sup::PositionState::OPEN) || diff == l.diff)) {
                continue;
            }
            const bool first = l.state == ~0U;
            l = {state, diff};
            const auto n = [](int64_t x) { return static_cast<long long>(x); };
            switch (static_cast<sup::PositionState>(state)) {
                case sup::PositionState::UNKNOWN:
                    log("position %s instrument %u: here %lld, the venue gives no figures: it cannot be compared",
                        kSessionName[v], sup::kInstrument, n(r.core.load()));
                    break;
                case sup::PositionState::EQUAL:
                    if (!first) {
                        log("position %s instrument %u: no difference to the venue", kSessionName[v], sup::kInstrument);
                    }
                    break;
                case sup::PositionState::ACCEPTED:
                    log("position %s instrument %u: difference %+lld accepted by the operator", kSessionName[v],
                        sup::kInstrument, n(diff));
                    break;
                case sup::PositionState::OPEN:
                    log("POSITION DIFFERENCE %s instrument %u: here %lld, venue %lld, difference %+lld, not accepted. "
                        "After a journal back-pressure the node stays in CANCEL_ONLY until it is (ctl %s accept-diff %s %lld)",
                        kSessionName[v], sup::kInstrument, n(r.core.load()), n(r.venue.load()), n(diff), names.n.tag,
                        kSessionName[v], n(diff));
                    break;
            }
        }
        const sup::ExecReuseReport& x = nc->exec_reuse;
        if (const uint64_t c = x.conflicts.load(std::memory_order_acquire); c != exec_log.conflicts && now >= exec_log.next_ns) {
            log("EXEC ID CONFLICT: %llu fill(s) NOT counted, the position may be wrong by them. Last: %s",
                static_cast<unsigned long long>(c), exec_conflict_line(x).c_str());
            exec_log.conflicts = c;
            exec_log.next_ns = now + 1'000'000'000ULL;
        }
        if (const uint64_t c = x.counted.load(); c != 0 && exec_log.counted == 0) {
            exec_log.counted = c;
            log("a venue uses ExecIDs again for other orders: such fills are counted (%llu so far)",
                static_cast<unsigned long long>(c));
        }
        const uint32_t wait = nc->recovery_wait.load(std::memory_order_acquire);
        const uint64_t since = nc->recovery_since_ns.load();
        if (wait != 0 && since != 0 && now > since + 1'000'000'000ULL &&
            (now >= recovery_log.next_ns || ((wait & ~recovery_log.wait) != 0 && now >= recovery_log.last_ns + 2'000'000'000ULL))) {
            log("%sCANCEL_ONLY for %.1f s, waiting for:%s", recovery_log.wait != 0 ? "still in " : "",
                static_cast<double>(now - since) / 1e9, recovery_wait_text(wait).c_str());
            recovery_log = {wait, now, now + (recovery_log.wait != 0 ? 30'000'000'000ULL : 5'000'000'000ULL), since};
        } else if (since == 0 && recovery_log.wait != 0) {
            log("CANCEL_ONLY is over after %.1f s", static_cast<double>(now - recovery_log.since_ns) / 1e9);
            recovery_log = {};
        }
    }

    // Which order session is down, why, and that it came back.
    // A strategy that is stopped, until its orders are gone.
    void watch_strategies() {
        const uint64_t now = xproc_now_ns();
        for (std::size_t s = 0; s < sup::kCoreStrategySlots && nc->stage.load() >= 5; ++s) {
            if (!strategy_exists(*nc, s)) {
                continue;
            }
            StrategyLog& l = strategy_log[s];
            const uint32_t why = nc->core_strategy_stop[s].load(std::memory_order_acquire);
            const auto open = static_cast<unsigned long long>(nc->core_strategy_live[s].load());
            if (why != l.why) {
                if (why == 0) {
                    log("strategy %zu may trade again", s);
                } else {
                    log("strategy %zu stopped by%s, open orders: %llu", s, strategy_stop_text(why).c_str(), open);
                }
                l = {why, open != 0, now + 5'000'000'000ULL};
            } else if (l.open && open == 0) {
                l.open = false;
                log("strategy %zu has no open orders any more", s);
            } else if (l.open && now >= l.next_ns) {
                l.next_ns = now + 30'000'000'000ULL;
                log("strategy %zu is stopped and STILL has %llu open order(s), being canceled", s, open);
            }
        }
    }

    void watch_sessions() {
        const uint64_t now = xproc_now_ns();
        for (unsigned v = 0; v < sup::kNumVenues && nc->stage.load() >= 3; ++v) {
            const sup::GwSession& s = nc->gw_session[v];
            SessionLog& l = session_log[v];
            const uint32_t why = s.down_reason.load(std::memory_order_acquire);
            if (why == 0 && l.down != 0) {
                l.down = 0;
                log("session %s up again after %.0f ms (%llu login attempts)", kSessionName[v],
                    static_cast<double>(now - l.since_ns) / 1e6,
                    static_cast<unsigned long long>(s.logons.load() - s.logons_at_loss.load()));
            } else if (why != 0 && (l.down != why || now >= l.next_ns)) {
                log("session %s %sDOWN for %.1f s: %s (%llu login attempts)", kSessionName[v], l.down != 0 ? "still " : "",
                    static_cast<double>(now - s.since_ns.load()) / 1e9,
                    exec::session_down_text(static_cast<exec::SessionDown>(why)),
                    static_cast<unsigned long long>(s.logons.load() - s.logons_at_loss.load()));
                if (l.down == 0) {
                    l.since_ns = s.since_ns.load();
                    l.next_ns = now + 5'000'000'000ULL;
                } else {
                    l.next_ns = now + 30'000'000'000ULL;
                }
                l.down = why;
            }
            const sup::SeqReset& r = s.reset;
            if (const uint64_t n = r.finished.load(std::memory_order_acquire); n != l.resets) {
                l.resets = n;
                log("%s", seq_reset_line(v, r).c_str());
            }
        }
    }

    // Nothing waits any longer: whoever started the node is gone, it was told to stop twice, or it is told
    // to stop while something else (the start, a drill) is still being waited for.
    [[nodiscard]] bool interrupted() const {
        return owner_gone || hurry || (stop_phase() == sup::StopPhase::NONE && nc->shutdown.load() != 0);
    }
    [[nodiscard]] sup::StopPhase stop_phase() const { return static_cast<sup::StopPhase>(nc->stop.phase.load()); }
    void enter(sup::StopPhase p) { nc->stop.phase.store(static_cast<uint32_t>(p), std::memory_order_release); }

    void watch_signals() {
        const uint32_t n = g_stop_signals.load();
        if (n == signals_seen) {
            return;
        }
        signals_seen = n;
        const uint64_t now = xproc_now_ns();
        const int sig = g_stop_signal.load();
        const char* name = sig == SIGINT ? "SIGINT" : sig == SIGTERM ? "SIGTERM" : "SIGHUP";
        if (first_signal_ns == 0) {
            first_signal_ns = now;
            log("%s: stopping. Once more: do not wait for the venues any longer", name);
            nc->shutdown.store(1, std::memory_order_release);
        } else if (now - first_signal_ns > kSameSignalNs && !hurry) {
            hurry = true;
            log("%s again: not waiting any longer", name);
        }
    }

    // What may still be open: credit of the hardware first, core shows an order of it before it takes back the credit.
    [[nodiscard]] uint64_t orders_open() const {
        const auto credit = static_cast<uint64_t>(std::max<int64_t>(0, nc->hw_reserved.load(std::memory_order_acquire)));
        return credit + nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load(std::memory_order_acquire);
    }

    // No new orders, everything canceled, and the venues asked whether really nothing is open. At most
    // --cancel-drain-ms. A cancel that was refused is sent again every second. True: both venues have said so.
    bool cancel_orders() {
        const auto count = [](uint64_t n) { return static_cast<unsigned long long>(n); };
        nc->quiesce.store(1, std::memory_order_release);  // core admits nothing and takes the hardware rule away
        send_core_cmd(protocol::ControlCmdType::CANCEL_ALL, 0, protocol::ControlScope::GLOBAL);
        const bool waited = cancels_waiting() != 0;
        if (waited) {
            log("shutdown: %llu cancel(s) wait for the message limit, sending them first (at most %llu ms)",
                count(cancels_waiting()), count(cancel_drain_ms));
        }
        const auto quiet = [&] {
            return nc->stop.core_quiet.load(std::memory_order_acquire) != 0 && orders_open() == 0 && cancels_waiting() == 0 &&
                   orq[0].used_slots() + orq[1].used_slots() == 0;
        };
        const auto connected = [&] { return nc->session_active[0].load() != 0 && nc->session_active[1].load() != 0; };
        uint64_t next = xproc_now_ns() + 1'000'000'000ULL, runs = 0;
        bool asked = false;  // again every second: the question is lost with the session or the process that carries it
        const bool agreed = wait_until(cancel_drain_ms, [&] {
            const uint64_t now = xproc_now_ns();
            const bool none = quiet();
            if (now >= next) {
                next = now + 1'000'000'000ULL;
                asked = false;
                if (!none) {
                    log("stop: %llu order(s) not confirmed as closed yet", count(orders_open()));
                    send_core_cmd(protocol::ControlCmdType::CANCEL_ALL, 0, protocol::ControlScope::GLOBAL);
                }
            }
            if (!none || !connected()) {
                return false;
            }
            if (!asked) {
                asked = true;
                runs = nc->core_recon_runs.load();
                for (unsigned v = 0; v < sup::kNumVenues; ++v) {
                    send_core_cmd(protocol::ControlCmdType::RECONCILE_REQUEST, v, protocol::ControlScope::GATEWAY);
                }
                return false;
            }
            return nc->core_recon_runs.load() - runs >= sup::kNumVenues;
        });
        if (waited && cancels_waiting() == 0) {
            log("shutdown: every waiting cancel has been sent");
        } else if (cancels_waiting() != 0) {
            log("shutdown: %s, %llu cancel(s) were NOT sent (OUCH=%llu FIX=%llu): their orders may still be live",
                hurry ? "not waited for" : "TIMEOUT", count(cancels_waiting()), count(nc->gw_cancels_waiting[0].load()),
                count(nc->gw_cancels_waiting[1].load()));
        }
        if (agreed) {
            log("stop: no order open, the venues agree");
        } else if (quiet()) {
            log("stop: no order open as far as this node knows. The venues could NOT be asked (OUCH %s, FIX %s)",
                nc->session_active[0].load() != 0 ? "connected" : "not connected",
                nc->session_active[1].load() != 0 ? "connected" : "not connected");
        }
        return agreed;
    }

    // The positions of core and venues, once no fill can come any more. False: they differ and nobody has accepted
    // it, or a venue that gives figures could not be compared.
    bool compare_positions() {
        const uint64_t from = xproc_now_ns();
        bool ok = true;
        const auto state = [&](unsigned v) {
            const sup::PositionReport& r = nc->position_report[v][0];
            return r.as_of_ns.load() > from ? static_cast<sup::PositionState>(r.state.load(std::memory_order_acquire))
                                            : sup::PositionState::UNKNOWN;
        };
        const auto agree = [&](unsigned v) {
            return state(v) == sup::PositionState::EQUAL || state(v) == sup::PositionState::ACCEPTED;
        };
        const auto comparable = [&](unsigned v) {
            return nc->session_active[v].load() != 0 && nc->venue_position[v].record.load() != 0;
        };
        (void)wait_until(2'000, [&] { return (agree(0) || !comparable(0)) && (agree(1) || !comparable(1)); });
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            const sup::PositionReport& r = nc->position_report[v][0];
            const auto here = static_cast<long long>(r.core.load());
            if (agree(v)) {
                log("stop: position %s here=%lld venue=%lld%s", kSessionName[v], here, static_cast<long long>(r.venue.load()),
                    state(v) == sup::PositionState::ACCEPTED ? " (difference accepted by an operator)" : "");
            } else if (state(v) == sup::PositionState::OPEN) {
                ok = false;
                log("stop: position %s here=%lld venue=%lld: they DIFFER and nobody has accepted it", kSessionName[v], here,
                    static_cast<long long>(r.venue.load()));
            } else {
                const bool figures = nc->venue_position[v].record.load() != 0;
                ok = ok && !figures;
                log("stop: position %s here=%lld could NOT be compared%s", kSessionName[v], here,
                    figures ? "" : ": the venue gives no figures");
            }
        }
        return ok;
    }

    // The one way to stop a running node: `ctl stop`, SIGINT, SIGTERM, SIGHUP, the end of --duration-ms.
    // Exit code 0: nothing open, everything read, compared and written. An emergency stop does not need it.
    int stop_node(int rc = 0) {
        nc->shutdown.store(1, std::memory_order_release);
        if (const uint64_t by = nc->stop.by.load(); by != 0) {
            log("operator %llu: ctl stop", static_cast<unsigned long long>(by));
        }
        if (owner_gone || nc->stage.load() < 4) {
            return shutdown_all(rc);  // no order was possible yet
        }
        const auto md_starts = [&] {
            return nc->procs[sup::kSlotMdGw].generation.load() + nc->procs[sup::kSlotExchangeSim].generation.load();
        };
        const uint32_t md_started = md_starts();
        enter(sup::StopPhase::CANCEL);
        if (!cancel_orders()) {
            rc = rc == 0 ? 1 : rc;
        }
        enter(sup::StopPhase::MARKET);
        // The count is exact only as long as no process of the market data was restarted: a load run insists on that.
        const bool counted = md_rate > 0 || md_started == 2;
        if (counted ? !drain_md(md_rate > 0 ? 30'000 : 2'000) : (!drain_md_uncounted(2'000) || md_starts() != md_started)) {
            log("stop: the market data was NOT read to its end");
            rc = rc == 0 ? 1 : rc;
        }
        enter(sup::StopPhase::COMPARE);
        if (!compare_positions()) {
            rc = rc == 0 ? 1 : rc;
        }
        return shutdown_all(rc);
    }

    // After the processes have left: what is still open, and whether the journals are complete.
    int stop_result(int rc) {
        if (stop_phase() == sup::StopPhase::NONE) {
            return rc;
        }
        const sup::StopReport& r = nc->stop;
        const bool known = r.known.load(std::memory_order_acquire) != 0;
        const uint64_t open = known ? r.open.load() : orders_open();
        if (open != 0 || !known) {
            rc = sup::kStopOrdersLeft;
            log("stop: NOT CONFIRMED: %llu order(s) may still be open at the venues%s", static_cast<unsigned long long>(open),
                known ? "" : " (last count, core did not leave a list)");
            for (std::size_t i = 0; known && i < open && i < sup::StopReport::kListed; ++i) {
                log("  %s", open_order_line(r.orders[i]).c_str());
            }
            if (known && open > sup::StopReport::kListed) {
                log("  and %llu more", static_cast<unsigned long long>(open - sup::StopReport::kListed));
            }
        }
        if (nc->journal_fault.load() == 0 && (nc->journal_done.load() == 0 || nc->raw_done.load() == 0)) {
            log("stop: the %s journal is NOT complete", nc->journal_done.load() == 0 ? "core" : "market data");
            rc = rc == 0 ? 1 : rc;
        }
        log("stop: %s", rc == 0 ? "complete" : "finished with the problems above");
        return rc;
    }

    bool stage0() {
        ::mkdir(run_dir.c_str(), 0755);
        // boot_epoch: persisted counter, incremented on every supervisor cold start.
        uint64_t epoch = 0;
        const std::string ep = run_dir + "/boot_epoch";
        if (FILE* f = std::fopen(ep.c_str(), "r"); f != nullptr) {
            unsigned long long e = 0;
            if (std::fscanf(f, "%llu", &e) == 1) {
                epoch = e;
            }
            std::fclose(f);
        }
        ++epoch;
        {
            std::random_device rd;
            while (arm_token == 0) {
                arm_token = (static_cast<uint64_t>(rd()) << 32) ^ rd();
            }
        }
        if (FILE* f = std::fopen(ep.c_str(), "w"); f != nullptr) {
            std::fprintf(f, "%llu\n", static_cast<unsigned long long>(epoch));
            std::fclose(f);
        }
        if (!ctl.create(names.get(sup::kShmControl), sizeof(NodeControl), 0, false)) {
            log("Stage 0 FAILED: cannot create control segment %s (errno %d)", names.get(sup::kShmControl), errno);
            return false;
        }
        nc = new (ctl.header()) NodeControl{};
        nc->schema_hash = protocol::kSchemaHash;
        nc->boot_epoch = epoch;
        nc->supervisor_pid = static_cast<int32_t>(::getpid());
        nc->supervisor_heartbeat_ns.store(xproc_now_ns(), std::memory_order_release);
        nc->spin_mode = spin ? 1U : 0U;
        nc->split_gateway_rx = split_gateway_rx ? 1U : 0U;
        nc->md_rate_steps_per_sec = md_rate;
        nc->snapshot_every = snapshot_every;
        nc->hw_rule = hw_rule;
        nc->hw_wd_timeout_us = hw_wd_us;
        nc->strategy_leash_ns = strategy_leash_ms * 1'000'000ULL;
        nc->core_reject_breaker = reject_breaker;
        nc->core_refused_cancel_wait_ns = refused_cancel_wait_ns;
        nc->gw_max_order_age_ns = max_order_age_us * 1000U;
        nc->pause_limit_ns = pause_limit_ns;
        nc->gw_ouch_silence_ns = ouch_silence_ns;
        for (std::size_t s = 0; s < sup::kCoreStrategySlots; ++s) {
            nc->strategy_msgs_per_sec[s] = rates[s].per_sec;
            nc->strategy_burst[s] = rates[s].burst;
        }
        if (rate_limited()) {
            nc->account_permits.configure(account_limit(), xproc_now_ns());
            for (auto& p : nc->venue_permits) {
                p.configure(venue_limit(), xproc_now_ns());
            }
            nc->cancel_drain_ns = cancel_drain_ms * 1'000'000ULL;
        }
        nc->max_loss_ticks = max_loss_ticks;
        nc->strat_quote_interval_ns = quote_interval_us * 1'000ULL;
        for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
            std::snprintf(nc->strategy_name[s], sizeof(nc->strategy_name[s]), "%s",
                          strategy_names[s].empty() ? "demo" : strategy_names[s].c_str());
        }
        nc->capture_id = (xproc_now_ns() ^ (epoch << 48) ^ (static_cast<uint64_t>(::getpid()) << 20)) | 1U;
        capture = capture::capture_dir(run_dir, epoch);
        if (!capture::write_manifest(capture, capture::Manifest{capture::kVersion, nc->capture_id, epoch, jtp_slots / 2})) {
            log("Stage 0 FAILED: cannot create a fresh capture directory %s (errno %d)", capture.c_str(), errno);
            return false;
        }
        // Compatibility: <run-dir>/journal and <run-dir>/market name the current capture.
        for (const char* sub : {"journal", "market"}) {
            const std::string link = run_dir + "/" + sub;
            struct stat st {};
            if (::lstat(link.c_str(), &st) == 0 && !S_ISLNK(st.st_mode)) {
                log("Stage 0: %s is a pre-capture directory, left untouched (not replayable)", link.c_str());
                continue;
            }
            (void)::unlink(link.c_str());
            (void)::symlink(("capture-" + std::to_string(epoch) + "/" + sub).c_str(), link.c_str());
        }
        bool ok = md_a.create(names.get(sup::kShmMdLineA), kMdPipeBytes, epoch) &&
                  md_b.create(names.get(sup::kShmMdLineB), kMdPipeBytes, epoch) &&
                  snq.create(names.get(sup::kShmSnapReq), kSnapReqBytes, epoch) &&
                  sns.create(names.get(sup::kShmSnapResp), kSnapRespBytes, epoch) &&
                  mkt.create(names.get(sup::kShmMarket), kMarketSlots, epoch) &&
                  jtp.create(names.get(sup::kShmJournalTap), jtp_slots, epoch) &&
                  rpl[0].create(names.get(sup::kShmReplica, 0), jtp_slots, epoch) &&
                  rpl[1].create(names.get(sup::kShmReplica, 1), jtp_slots, epoch) &&
                  sc.create(names.get(sup::kShmSupCmd), kCmdSlots, epoch) && cc.create(names.get(sup::kShmCtrlCmd), kCmdSlots, epoch) &&
                  hwc.create(names.get(sup::kShmHwCmd), hal::kShmCmdBytes, epoch) &&
                  hwm.create(names.get(sup::kShmHwMd), kMdPipeBytes, epoch) &&
                  hwt.create(names.get(sup::kShmHwTx), hal::kShmTxBytes, epoch) &&
                  hwa.create(names.get(sup::kShmHwAudit), hal::kShmAuditSlots, epoch);
        for (unsigned v = 0; v < sup::kNumVenues && ok; ++v) {
            ok = vi[v].create(names.get(sup::kShmVenueIn, v), kVenuePipeBytes, epoch) &&
                 vo[v].create(names.get(sup::kShmVenueOut, v), kVenuePipeBytes, epoch) &&
                 orq[v].create(names.get(sup::kShmOrder, v), kOrderSlots, epoch) &&
                 ex[v].create(names.get(sup::kShmExec, v), kExecSlots, epoch) &&
                 vq[v].create(names.get(sup::kShmVenueQuery, v), kSnapReqBytes, epoch) &&
                 vr[v].create(names.get(sup::kShmVenueQueryResp, v), kSnapRespBytes, epoch) &&
                 dc[v].create(names.get(sup::kShmDropCopy, v), kExecSlots, epoch);
        }
        for (unsigned s = 0; s < sup::kNumStrategies && ok; ++s) {
            ok = in[s].create(names.get(sup::kShmIntent, s), kIntentSlots, epoch) &&
                 fl[s].create(names.get(sup::kShmFill, s), kFillSlots, epoch);
        }
        if (!ok) {
            log("Stage 0 FAILED: ring creation");
            return false;
        }
        (void)sc.producer_bind(static_cast<int32_t>(::getpid()));
        nc->magic.store(sup::kNodeMagic, std::memory_order_release);
        mark_stage(0);
        log("Stage 0: SHM ready (boot_epoch=%llu, SCHEMA_HASH=0x%016llX, tag=%s, mirrored rings, TRADING=LOCKED)",
            static_cast<unsigned long long>(epoch), static_cast<unsigned long long>(protocol::kSchemaHash), names.n.tag);
        return true;
    }

    void mark_stage(uint32_t s) {
        nc->stage.store(s, std::memory_order_release);
        nc->stage_ts_ns[s].store(xproc_now_ns(), std::memory_order_relaxed);
    }

    bool spawn(std::size_t slot) {
        ProcSlot& ps = nc->procs[slot];
        char slot_s[8];
        std::snprintf(slot_s, sizeof(slot_s), "%zu", slot);
        std::string tag = names.n.tag;
        char* argv[] = {const_cast<char*>(exe.c_str()), const_cast<char*>("worker"), slot_s, tag.data(),
                        const_cast<char*>(run_dir.c_str()), nullptr};
        ps.generation.fetch_add(1, std::memory_order_relaxed);
        ps.state.store(static_cast<uint32_t>(ProcState::STARTING), std::memory_order_release);
        ps.heartbeat_ns.store(xproc_now_ns(), std::memory_order_relaxed);
        watch[slot].reset();
        start_watch[slot].reset();
        ps.started_ns.store(xproc_now_ns(), std::memory_order_relaxed);
        ps.alloc_guard_armed.store(0, std::memory_order_relaxed);
        ps.hot_allocs.store(0, std::memory_order_relaxed);
        // RSK-06: only core and ctrl receive the ARM token (strategies never see it).
        const Role role = sup::kSlotSpecs[slot].role;
        std::vector<char*> envp;
        char tok_env[64];
        for (char** e = environ; e != nullptr && *e != nullptr; ++e) {
            if (std::strncmp(*e, kArmTokenEnv, std::strlen(kArmTokenEnv)) != 0) {
                envp.push_back(*e);
            }
        }
        if (role == Role::CORE || role == Role::CTRL) {
            std::snprintf(tok_env, sizeof(tok_env), "%s=%016llx", kArmTokenEnv, static_cast<unsigned long long>(arm_token));
            envp.push_back(tok_env);
        }
        envp.push_back(nullptr);
        pid_t pid = 0;
        // Ctrl-C reaches every process of the terminal. Only the supervisor acts on it: the others would be
        // gone before their orders are canceled. Blocked from the first moment on, not only once they run.
        sigset_t blocked;
        sigemptyset(&blocked);
        for (const int sig : kStopSignals) {
            sigaddset(&blocked, sig);
        }
        posix_spawnattr_t attr;
        ::posix_spawnattr_init(&attr);
        ::posix_spawnattr_setsigmask(&attr, &blocked);
        ::posix_spawnattr_setflags(&attr, POSIX_SPAWN_SETSIGMASK);
        const int failed = ::posix_spawn(&pid, exe.c_str(), nullptr, &attr, argv, envp.data());
        ::posix_spawnattr_destroy(&attr);
        if (failed != 0) {
            log("spawn failed for slot %zu", slot);
            return false;
        }
        ps.pid.store(pid, std::memory_order_release);
        return true;
    }

    bool wait_until(uint64_t timeout_ms, auto&& pred) {
        const uint64_t deadline = xproc_now_ns() + timeout_ms * 1'000'000ULL;
        while (xproc_now_ns() < deadline) {
            if (pred()) {
                return true;
            }
            if (interrupted()) {
                return false;
            }
            reap_and_watch();
            sleep_us(200);
        }
        return pred();
    }

    bool slot_ready(std::size_t s) const {
        return nc->procs[s].state.load(std::memory_order_acquire) == static_cast<uint32_t>(ProcState::READY);
    }

    void send_core_cmd(protocol::ControlCmdType t, uint32_t target, protocol::ControlScope scope) {
        // ARM carries the auth token (operator 1 = supervisor); other commands do not need it.
        const auto c = t == protocol::ControlCmdType::ARM_TRADING
                           ? make_authorized_cmd(t, target, static_cast<uint8_t>(scope), cmd_id++, arm_token, 1)
                           : make_cmd(t, target, static_cast<uint8_t>(scope), cmd_id++);
        if (t == protocol::ControlCmdType::DISARM_TRADING) {
            core_rearm_next_ns = 0;  // an explicit DISARM always wins over the crash re-arm retry
        }
        for (int i = 0; i < 100000 && !sc.try_push(c); ++i) {
            sleep_us(10);
        }
    }

    // Before its first heartbeat a process is loaded and attached by the system, which takes long on a busy machine.
    static constexpr uint64_t kStartSilenceNs = 5'000'000'000ULL;

    uint64_t heartbeat_timeout_ns(std::size_t slot) const {
        const Role r = sup::kSlotSpecs[slot].role;
        if (r == Role::STRATEGY) {
            return strategy_leash_ms * 1'000'000ULL;  // strategies: shortest leash (default 250 ms)
        }
        return 2'000'000'000ULL;
    }

    void on_crash(std::size_t slot, int status) {
        ProcSlot& ps = nc->procs[slot];
        const sup::SlotSpec spec = sup::kSlotSpecs[slot];
        const int32_t dead_pid = ps.pid.load();
        nc->last_crash_detect_ns.store(xproc_now_ns(), std::memory_order_relaxed);
        nc->crashes_handled.fetch_add(1, std::memory_order_relaxed);
        ps.state.store(static_cast<uint32_t>(ProcState::FAULTED), std::memory_order_release);
        ps.pid.store(0, std::memory_order_release);
        ps.restarts.fetch_add(1, std::memory_order_relaxed);
        log("CRASH %s#%u (slot %zu, %s %d) -> applying isolation policy", sup::role_name(spec.role), spec.instance, slot,
            WIFSIGNALED(status) ? "signal" : "exit", WIFSIGNALED(status) ? WTERMSIG(status) : WEXITSTATUS(status));
        switch (spec.role) {
            case Role::STRATEGY: {
                strategy_down(spec.instance);
                strategy_cancel_baseline[spec.instance] = nc->strategy_cancel_done[spec.instance].load(std::memory_order_acquire);
                send_core_cmd(protocol::ControlCmdType::STRATEGY_FAULTED, spec.instance, protocol::ControlScope::STRATEGY);
                nc->strategy_faults_sent.fetch_add(1, std::memory_order_relaxed);
                const uint64_t ep = in[spec.instance].recover_after_producer_crash();
                log("  core told to mass-cancel strategy %u; intent ring producer_epoch -> %llu", spec.instance,
                    static_cast<unsigned long long>(ep));
                pending_strategy_rearm[spec.instance] = true;
                break;
            }
            case Role::CORE: {
                // The bound primary (ha_primary_pid), or the epoch holder that died before binding.
                // A standby's takeover overwrites ha.primary_pid before the old primary is reaped,
                // so the bound pid is checked first.
                if (dead_pid <= 0 || (dead_pid != nc->ha_primary_pid.load(std::memory_order_acquire) &&
                                      dead_pid != nc->ha.primary_pid.load(std::memory_order_acquire))) {
                    // SUP-04: a hot standby (or a fenced ex-primary) owns no ring - just restart it.
                    nc->ha_standby_warm.store(0, std::memory_order_relaxed);
                    log("  core %zu was not the epoch holder (standby) -> restart as standby", slot);
                    break;
                }
                nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED), std::memory_order_release);
                nc->stop.core_quiet.store(0);
                nc->core_replayed.store(0);
                nc->core_reconciled.store(0);
                for (auto& r : orq) {
                    (void)r.recover_after_producer_crash();
                }
                for (auto& r : fl) {
                    (void)r.recover_after_producer_crash();
                }
                (void)jtp.recover_after_producer_crash();
                nc->stop.core_quiet.store(0, std::memory_order_release);  // the next one has to find that out itself
                pending_core_rearm = true;
                // SUP-04: the hot standby that took (or will take) the next epoch binds the rings
                // only after this point.
                nc->ha_fenced_pid.store(dead_pid, std::memory_order_release);
                log("  TRADING=LOCKED (ord-gw cancel-only, sessions kept); core rings fenced (epoch %llu holder pid %d)",
                    static_cast<unsigned long long>(nc->ha.fencing_epoch.load()), dead_pid);
                break;
            }
            case Role::MD_GW:
                if (nc->md_synced.load() != 0) {
                    nc->md_feed.unsynced_ns.store(xproc_now_ns());
                }
                nc->md_synced.store(0);
                (void)mkt.recover_after_producer_crash();
                log("  market ring producer_epoch bumped; strategies resync on restart");
                break;
            case Role::ORD_GW:
                nc->session_active[spec.instance].store(0);
                (void)ex[spec.instance].recover_after_producer_crash();
                pending_gw_recon[spec.instance] = true;
                break;
            case Role::CTRL:
                (void)cc.recover_after_producer_crash();
                break;
            case Role::HW_SIM:
                // HAL-01: the device lost power. Audits already in the ring stay (the core drains
                // them); the restarted device comes up disarmed and the core re-synchronises it.
                nc->hw_device_ready.store(0, std::memory_order_release);
                (void)hwa.recover_after_producer_crash();
                log("  hw-sim down: device disarmed (power-on state); core re-synchronises the restarted device");
                break;
            case Role::JOURNALD:
                for (auto& r : rpl) {
                    (void)r.recover_after_producer_crash();
                }
                break;
            default:
                break;
        }
        if (stop_phase() != sup::StopPhase::NONE && !stop_needs(spec.role)) {
            log("  not started again: the node is stopping");
            return;
        }
        (void)spawn(slot);
    }

    // Who cancels, confirms, reads the market to its end, compares and records, and ctrl for `ctl estop`. The
    // others have nothing left to do.
    [[nodiscard]] static constexpr bool stop_needs(Role r) { return r != Role::STRATEGY && r != Role::TELEMETRYD; }

    void strategy_down(unsigned s) {
        if (nc->strategy_down_ns[s].load(std::memory_order_relaxed) == 0) {
            nc->strategy_down_ns[s].store(xproc_now_ns(), std::memory_order_release);
        }
    }

    void reap_and_watch() {
        nc->supervisor_heartbeat_ns.store(xproc_now_ns(), std::memory_order_relaxed);
        watch_owner();
        watch_signals();
        int status = 0;
        for (;;) {
            const pid_t p = ::waitpid(-1, &status, WNOHANG);
            if (p <= 0) {
                break;
            }
            for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
                if (nc->procs[s].pid.load() == p) {
                    on_crash(s, status);
                    break;
                }
            }
        }
        // Zero-syscall heartbeat watchdog: READY processes must keep heartbeat_ns fresh. One that is starting has
        // no limit for how long it takes (reading a long log, waiting for a market or a venue), only for how long
        // it does nothing at all.
        const uint64_t now = xproc_now_ns();
        for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
            ProcSlot& ps = nc->procs[s];
            const int32_t pid = ps.pid.load();
            const uint32_t state = ps.state.load();
            const bool ready = pid > 0 && state == static_cast<uint32_t>(ProcState::READY);
            const bool starting = pid > 0 && state == static_cast<uint32_t>(ProcState::STARTING);
            if (!ready) {
                watch[s].reset();
            }
            if (!starting) {
                start_watch[s].reset();
            }
            if (!ready && !starting) {
                continue;
            }
            common::HeartbeatWatch& hw = starting ? start_watch[s] : watch[s];
            if (hw.expired(ps.heartbeat_ns.load(std::memory_order_relaxed), now,
                           starting ? kStartSilenceNs : heartbeat_timeout_ns(s))) {
                nc->hangs_detected.fetch_add(1, std::memory_order_relaxed);
                log("HUNG %s#%u (no heartbeat for %.1f ms%s) -> SIGKILL", sup::role_name(sup::kSlotSpecs[s].role),
                    sup::kSlotSpecs[s].instance, static_cast<double>(hw.silent_ns()) / 1e6, starting ? " while starting" : "");
                ps.state.store(static_cast<uint32_t>(ProcState::FAULTED));
                if (sup::kSlotSpecs[s].role == Role::STRATEGY) {
                    strategy_down(sup::kSlotSpecs[s].instance);
                }
                ::kill(pid, SIGKILL);
                ::kill(pid, SIGCONT);
            }
        }
        // Follow-ups once restarted processes are back.
        for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
            if (pending_strategy_rearm[s] && slot_ready(sup::kSlotStrategy0 + s) &&
                nc->strategy_cancel_done[s].load(std::memory_order_acquire) > strategy_cancel_baseline[s] && nc->core_reconciled.load() != 0) {
                pending_strategy_rearm[s] = false;
                nc->strategy_down_ns[s].store(0, std::memory_order_release);  // (core still has it FAULTED)
                send_core_cmd(protocol::ControlCmdType::ARM_TRADING, s, protocol::ControlScope::STRATEGY);
                log("strategy %u restarted and mass cancel confirmed -> re-armed", s);
            }
        }
        if (pending_core_rearm && nc->core_reconciled.load() != 0 && slot_ready(nc->ha_primary_slot.load())) {
            pending_core_rearm = false;
            for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
                // The old core may have taken the news of a crash and died before it was on record: say it again.
                send_core_cmd(pending_strategy_rearm[s] ? protocol::ControlCmdType::STRATEGY_FAULTED
                                                        : protocol::ControlCmdType::ARM_TRADING,
                              s, protocol::ControlScope::STRATEGY);
            }
            if (stop_phase() != sup::StopPhase::NONE) {
                log("core replayed + reconciled: it goes on with the stop");
            } else if (boot_armed) {
                nc->arm_request.store(1, std::memory_order_release);
                log("core replayed + reconciled -> ARM_TRADING requested via ctrl");
                core_rearm_next_ns = now + 200'000'000ULL;
                core_rearm_deadline_ns = now + 60'000'000'000ULL;
                core_rearm_rejects0 = nc->arm_rejects.load(std::memory_order_relaxed);
            } else {
                log("core replayed + reconciled during the boot -> stage 5 will arm");
            }
        }
        if (core_rearm_next_ns != 0) {
            if (nc->trading_state.load() == static_cast<uint32_t>(sup::TradingState::ARMED) || pending_core_rearm ||
                nc->oob_kill.load() != 0 || nc->shutdown.load() != 0 || nc->quiesce.load() != 0 ||
                nc->journal_fault.load() != 0 || nc->journal_recovery_ready.load() != 0) {
                core_rearm_next_ns = 0;  // armed, superseded, or a stronger lock reason now applies
            } else if (now > core_rearm_deadline_ns) {
                core_rearm_next_ns = 0;
                log("core re-arm gave up after 60 s (arm_rejects=%llu last_reject_mask=0x%x); TRADING stays LOCKED",
                    static_cast<unsigned long long>(nc->arm_rejects.load()), nc->last_arm_reject_mask.load());
            } else if (now > core_rearm_next_ns) {
                // Resend only once core has refused the previous ARM (or after 1 s without an
                // answer), so an ARM still in flight is never duplicated.
                const uint64_t rej = nc->arm_rejects.load(std::memory_order_relaxed);
                if (rej != core_rearm_rejects0 || now > core_rearm_next_ns + 800'000'000ULL) {
                    if (rej != core_rearm_rejects0) {
                        log("  core refused re-arm (reject_mask=0x%x) -> retrying ARM_TRADING",
                            nc->last_arm_reject_mask.load());
                    }
                    core_rearm_rejects0 = rej;
                    core_rearm_next_ns = now + 200'000'000ULL;
                    nc->arm_request.store(1, std::memory_order_release);
                }
            }
        }
        watch_journal();
        watch_backlog();
        watch_sessions();
        watch_strategies();
        watch_market();
        watch_positions();
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            // Also while core is still reconciling (boot, takeover, journal recovery): the gateway that died may
            // have taken core's request with it, and core would wait for that answer forever. Core starts over
            // under a new request id, so rows of the old answer do not count.
            if (pending_gw_recon[v] && nc->session_active[v].load() != 0) {
                pending_gw_recon[v] = false;
                send_core_cmd(protocol::ControlCmdType::RECONCILE_REQUEST, v, protocol::ControlScope::GATEWAY);
                log("ord-gw %u session re-established -> core reconciles venue %u", v, v);
            }
        }
    }

    void watch_owner() {
        if (owner.pid == 0 || owner_gone || xproc_now_ns() < next_owner_check_ns) {
            return;
        }
        next_owner_check_ns = xproc_now_ns() + kExitWithPollNs;
        if (!owner.running()) {
            owner_gone = true;
            log("process %d (%s) is gone -> shutting down", owner.pid, kExitWithEnv);
        }
    }

    // Journal back-pressure: surface alerts, and once the core reports a clean recovery
    // (lag drained, fresh reconciliation, flat) request a new ARM. The core only accepts an
    // ARM issued after its recovery barrier; a latched journal fault never re-arms. During the boot
    // the ARM is left to stage 5.
    void watch_journal() {
        const uint64_t alerts = nc->journal_alerts.load(std::memory_order_relaxed);
        const uint64_t locks = nc->journal_lock_events.load(std::memory_order_relaxed);
        if (alerts != seen_alerts || locks != seen_locks) {
            log("JOURNAL ALERT: lag=%llu peak=%llu frames=%llu cancel_only=%u fault=%u gap_first=%llu gap_count=%llu",
                static_cast<unsigned long long>(nc->journal_lag.load()),
                static_cast<unsigned long long>(nc->journal_peak.load()), static_cast<unsigned long long>(jtp_slots / 2),
                nc->journal_cancel_only.load(), nc->journal_fault.load(),
                static_cast<unsigned long long>(nc->journal_gap_first.load()),
                static_cast<unsigned long long>(nc->journal_gap_count.load()));
            seen_alerts = alerts;
            seen_locks = locks;
        }
        const uint64_t now = xproc_now_ns();
        if (boot_armed && nc->journal_recovery_ready.load(std::memory_order_acquire) != 0 && nc->journal_fault.load() == 0 &&
            nc->shutdown.load() == 0 && !pending_core_rearm && now - last_recovery_arm_ns > 100'000'000ULL) {
            last_recovery_arm_ns = now;
            nc->arm_request.store(1, std::memory_order_release);
            log("journal back-pressure cleared (lag drained, venues reconciled, flat) -> ARM_TRADING requested");
        }
    }

    int run() {
        t0 = xproc_now_ns();
        if (!plan_rates()) {
            return 1;
        }
        sup::unlink_node_shm(names.n);
        if (!stage0()) {
            sup::unlink_node_shm(names.n);
            return 1;
        }
        // Stage 1: infrastructure (+ the simulated exchange, which is "outside" the node)
        for (std::size_t s : {sup::kSlotJournald, sup::kSlotTelemetryd, sup::kSlotCtrl, sup::kSlotExchangeSim, sup::kSlotHwSim}) {
            (void)spawn(s);
        }
        if (!wait_until(20'000, [&] {
                return slot_ready(sup::kSlotJournald) && slot_ready(sup::kSlotTelemetryd) && slot_ready(sup::kSlotCtrl) &&
                       slot_ready(sup::kSlotExchangeSim) && slot_ready(sup::kSlotHwSim);
            })) {
            return fail("Stage 1 timeout");
        }
        mark_stage(1);
        log("Stage 1: journald / telemetryd / ctrl READY (exchange-sim + hw-sim up)");
        // Stage 2: core replays the journal (still LOCKED)
        (void)spawn(sup::kSlotCore);
        if (!wait_until(20'000, [&] { return nc->core_replayed.load() != 0; })) {
            return fail("Stage 2 timeout");
        }
        mark_stage(2);
        log("Stage 2: core journal replay done (%llu records), fencing epoch %llu",
            static_cast<unsigned long long>(nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReplayed].load()),
            static_cast<unsigned long long>(nc->ha.fencing_epoch.load()));
        // SUP-04: the hot-standby core follows the replicated journal from now on.
        (void)spawn(sup::kSlotCoreStandby);
        // Stage 3: gateways
        for (std::size_t s : {sup::kSlotMdGw, sup::kSlotOrdGw0, sup::kSlotOrdGw1}) {
            (void)spawn(s);
        }
        if (!wait_until(30'000, [&] {
                return nc->md_synced.load() != 0 && nc->session_active[0].load() != 0 && nc->session_active[1].load() != 0;
            })) {
            return fail("Stage 3 timeout");
        }
        mark_stage(3);
        log("Stage 3: md-gw BOOK_SYNCED, ord-gw OUCH + FIX sessions active (exit gate CANCEL_ONLY)");
        // Stage 4: three-way reconciliation
        if (!wait_until(20'000, [&] { return nc->core_reconciled.load() != 0 && nc->core_unknown_orders.load() == 0; })) {
            return fail("Stage 4 timeout");
        }
        mark_stage(4);
        log("Stage 4: reconciliation clean (unknown=0, ghosts=%llu, orphans=%llu)",
            static_cast<unsigned long long>(nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReconGhosts].load()),
            static_cast<unsigned long long>(nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReconOrphans].load()));
        // Stage 5: strategies warm up, then ARM_TRADING through ctrl
        for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
            log("Stage 5: strategy %u runs '%s'", s, nc->strategy_name[s]);
            (void)spawn(sup::kSlotStrategy0 + s);
        }
        if (!wait_until(30'000, [&] {
                bool all = slot_ready(sup::kSlotCoreStandby);  // SUP-04: hot standby warm before ARM
                for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
                    all = all && slot_ready(sup::kSlotStrategy0 + s);
                }
                return all;
            })) {
            return fail("Stage 5 strategy / standby warm-up timeout");
        }
        // Stage 5 is entered LOCKED; ARM_TRADING is its last step.
        mark_stage(5);
        nc->arm_request.store(1, std::memory_order_release);
        uint64_t next_arm_retry = xproc_now_ns() + 200'000'000ULL;
        if (!wait_until(10'000, [&] {
                // An ARM refused by core (e.g. md gap -> md_synced=0) is retried with a new id.
                if (xproc_now_ns() > next_arm_retry) {
                    nc->arm_request.store(1, std::memory_order_release);
                    next_arm_retry = xproc_now_ns() + 200'000'000ULL;
                }
                return nc->trading_state.load() == static_cast<uint32_t>(sup::TradingState::ARMED);
            })) {
            return fail("Stage 5 ARM timeout");
        }
        boot_armed = true;
        log("Stage 5: strategies warm, ARM_TRADING applied -> TRADING=ARMED (boot %.1f ms)",
            static_cast<double>(xproc_now_ns() - nc->stage_ts_ns[0].load()) / 1e6);
        if (journal_delay_us != 0) {
            nc->journal_delay_us.store(journal_delay_us, std::memory_order_release);
        }

        if (kill_drill > 0) {
            run_kill_drill(kill_drill);
        }
        if (strategy_kill_drill > 0) {
            run_strategy_kill_drill(strategy_kill_drill);
        }

        const uint64_t start = xproc_now_ns();
        uint64_t chaos_next = start + 1'000'000'000ULL;
        std::size_t chaos_idx = 0;
        int stall_state = 0;
        int32_t stall_pid = 0;
        const std::size_t chaos_plan[] = {sup::kSlotStrategy0, sup::kSlotCore, sup::kSlotMdGw, sup::kSlotOrdGw1,
                                          sup::kSlotJournald};
        while (nc->shutdown.load() == 0 && !owner_gone) {
            reap_and_watch();
            const uint64_t now = xproc_now_ns();
            if (duration_ms != 0 && now - start > duration_ms * 1'000'000ULL) {
                break;
            }
            if (journal_stall_ms != 0 && stall_state < 2) {
                const uint64_t at = start + journal_stall_at_ms * 1'000'000ULL;
                const int32_t jpid = nc->procs[sup::kSlotJournald].pid.load();
                if (stall_state == 0 && now >= at && jpid > 0) {
                    log("FAULT: SIGSTOP journald (pid %d) for %llu ms", jpid, static_cast<unsigned long long>(journal_stall_ms));
                    ::kill(jpid, SIGSTOP);
                    stall_pid = jpid;
                    stall_state = 1;
                    // Control storm while journald is stopped: every command is a WAL record,
                    // so this exhausts the cancel-only reserve and forces an explicit GAP.
                    for (uint64_t k = 0; k < journal_flood; ++k) {
                        send_core_cmd(protocol::ControlCmdType::DISARM_TRADING, 0, protocol::ControlScope::GLOBAL);
                    }
                    if (journal_flood != 0) {
                        log("FAULT: %llu DISARM commands flooded while journald is stopped",
                            static_cast<unsigned long long>(journal_flood));
                    }
                } else if (stall_state == 1 && now >= at + journal_stall_ms * 1'000'000ULL) {
                    ::kill(stall_pid, SIGCONT);
                    log("FAULT: SIGCONT journald (pid %d)", stall_pid);
                    stall_state = 2;
                }
            }
            if (chaos && chaos_idx < std::size(chaos_plan) && now >= chaos_next) {
                const std::size_t s = chaos_plan[chaos_idx++];
                const int32_t pid = nc->procs[s].pid.load();
                if (pid > 0) {
                    log("CHAOS: kill -9 %s#%u (pid %d)", sup::role_name(sup::kSlotSpecs[s].role), sup::kSlotSpecs[s].instance,
                        pid);
                    ::kill(pid, SIGKILL);
                }
                chaos_next = now + 1'500'000'000ULL;
            }
            sleep_us(200);
        }
        if (stall_state == 1) {
            ::kill(stall_pid, SIGCONT);
            log("FAULT: SIGCONT journald (pid %d) at end of run", stall_pid);
        }
        if (owner_gone) {
            return shutdown_all(1);
        }
        if (md_rate > 0 && nc->shutdown.load() == 0 && !wait_until(30'000, [&] {
                return nc->sim_msgs.load() >= md_min_messages && nc->md_lat_count.load() >= md_min_samples;
            }) && nc->shutdown.load() == 0) {
            return fail("MD sample target timeout");
        }
        return stop_node();
    }

    void run_for_ms(uint64_t ms) {
        (void)wait_until(ms, [] { return false; });
    }

    // Freeze both sources of ITCH (the schedule AND incoming client orders). The simulator
    // still serves snapshots and idle heartbeats, so even a lost tail is detectable. Only
    // compare against the final message count once the producer has acknowledged the freeze.
    bool drain_md(uint64_t timeout_ms) {
        nc->sim_pause.store(1, std::memory_order_release);
        auto accounted = [&] {
            return nc->md_fwd_msgs.load() + nc->md_gap_msgs.load() + nc->md_snap_skipped_msgs.load();
        };
        const bool caught_up = wait_until(timeout_ms, [&] {
            return nc->sim_frozen.load(std::memory_order_acquire) != 0 && accounted() >= nc->sim_msgs.load();
        });
        const bool ok = caught_up && accounted() == nc->sim_msgs.load();
        log("md drain: %s after freeze (generated=%llu accounted=%llu)", ok ? "complete" : "FAILED",
            static_cast<unsigned long long>(nc->sim_msgs.load()), static_cast<unsigned long long>(accounted()));
        return ok;
    }

    // The same after a restart of md-gw or the simulator, whose counts have started over: until nothing more arrives.
    bool drain_md_uncounted(uint64_t timeout_ms) {
        nc->sim_pause.store(1, std::memory_order_release);
        uint64_t seen = ~0ULL, since = 0;
        const bool ok = wait_until(timeout_ms, [&] {
            const uint64_t msgs = nc->md_fwd_msgs.load() + nc->md_gap_msgs.load() + nc->md_snap_skipped_msgs.load();
            if (nc->sim_frozen.load(std::memory_order_acquire) == 0 || msgs != seen) {
                seen = msgs;
                since = xproc_now_ns();
                return false;
            }
            // (a gateway that stands still reads nothing either)
            return nc->procs[sup::kSlotMdGw].heartbeat_ns.load(std::memory_order_relaxed) >= since + 100'000'000ULL;
        });
        log("md drain: %s after freeze, without a comparison: a process of the market data was started again before the stop",
            ok ? "nothing more arrived" : "FAILED, it had no end");
        return ok;
    }

    // ---- Phase 4: emergency-stop drill -------------------------------------------------------
    // Even iterations: ctrl path (DISARM_TRADING -> core -> TRADING=LOCKED in SHM).
    // Odd iterations : out-of-band path (supervisor sets the independent, sticky oob_kill word;
    //                  ord-gw ANDs it into the gate before every order, core cannot clear it).
    //                  Latency = command issued -> BOTH ord-gw exit gates have observed LOCKED.
    //                  Operator reset: DISARM core, clear oob_kill, then re-ARM through core.
    void run_kill_drill(uint64_t count) {
        auto h_ctrl = std::make_unique<telemetry::LatencyHistogram>();
        auto h_oob = std::make_unique<telemetry::LatencyHistogram>();
        auto h_rearm = std::make_unique<telemetry::LatencyHistogram>();
        uint64_t timeouts = 0;
        sim::FastPrng rng(0xD1E5ULL);
        log("kill drill: %llu emergency stops (alternating ctrl path / out-of-band SHM gate)",
            static_cast<unsigned long long>(count));
        // The exit gates stamp state *transitions*. Stage 5 only waits for TRADING=ARMED in SHM;
        // a gate that has not polled since then would see LOCKED -> LOCKED for the first stop and
        // never stamp it. Every stop must start from ARMED as observed by both gates (the drill
        // re-establishes this itself after each stop with the re-arm wait).
        if (!wait_until(10'000, [&] {
                return nc->gate_arm_seen_ns[0].load(std::memory_order_acquire) != 0 &&
                       nc->gate_arm_seen_ns[1].load(std::memory_order_acquire) != 0;
            })) {
            log("kill drill: exit gates never observed ARMED");
            return;
        }
        for (uint64_t i = 0; i < count && nc->shutdown.load() == 0 && !owner_gone; ++i) {
            const bool oob = (i & 1U) != 0;
            const uint64_t ts0 = xproc_now_ns();
            if (oob) {
                nc->oob_kill.store(1, std::memory_order_release);
            } else {
                send_core_cmd(protocol::ControlCmdType::DISARM_TRADING, 0, protocol::ControlScope::GLOBAL);
            }
            const bool ok = wait_until(2'000, [&] {
                return nc->gate_lock_seen_ns[0].load(std::memory_order_acquire) >= ts0 &&
                       nc->gate_lock_seen_ns[1].load(std::memory_order_acquire) >= ts0;
            });
            if (!ok) {
                ++timeouts;
            } else {
                const uint64_t seen = std::max(nc->gate_lock_seen_ns[0].load(), nc->gate_lock_seen_ns[1].load());
                (oob ? h_oob : h_ctrl)->record(seen - ts0);
            }
            if (oob) {
                // Explicit operator reset of the sticky OOB kill: core is disarmed first, so
                // clearing oob_kill alone never re-opens the gate.
                send_core_cmd(protocol::ControlCmdType::DISARM_TRADING, 0, protocol::ControlScope::GLOBAL);
                (void)wait_until(2'000, [&] {
                    return nc->trading_state.load() == static_cast<uint32_t>(sup::TradingState::LOCKED);
                });
                nc->oob_kill.store(0, std::memory_order_release);
            }
            const uint64_t t1 = xproc_now_ns();
            send_core_cmd(protocol::ControlCmdType::ARM_TRADING, 0, protocol::ControlScope::GLOBAL);
            uint64_t next_retry = t1 + 100'000'000ULL;
            if (wait_until(2'000, [&] {
                    // ARM can be refused transiently (md gap): retry with a fresh command id.
                    if (xproc_now_ns() > next_retry &&
                        nc->trading_state.load() != static_cast<uint32_t>(sup::TradingState::ARMED)) {
                        send_core_cmd(protocol::ControlCmdType::ARM_TRADING, 0, protocol::ControlScope::GLOBAL);
                        next_retry = xproc_now_ns() + 100'000'000ULL;
                    }
                    return nc->gate_arm_seen_ns[0].load(std::memory_order_acquire) >= t1 &&
                           nc->gate_arm_seen_ns[1].load(std::memory_order_acquire) >= t1;
                })) {
                h_rearm->record(std::max(nc->gate_arm_seen_ns[0].load(), nc->gate_arm_seen_ns[1].load()) - t1);
            } else {
                ++timeouts;
            }
            run_for_ms(1 + rng.uniform(3));  // trade armed for 1-3 ms between stops
        }
        auto row = [&](const char* name, const telemetry::LatencyHistogram& h) {
            log("kill drill %s: n=%llu P50=%llu P99=%llu P99.9=%llu max=%llu ns", name,
                static_cast<unsigned long long>(h.count()), static_cast<unsigned long long>(h.percentile(50.0)),
                static_cast<unsigned long long>(h.percentile(99.0)), static_cast<unsigned long long>(h.percentile(99.9)),
                static_cast<unsigned long long>(h.max_ns()));
        };
        auto all = std::make_unique<telemetry::LatencyHistogram>();
        all->merge_from(*h_ctrl);
        all->merge_from(*h_oob);
        row("ctrl-path", *h_ctrl);
        row("oob-gate ", *h_oob);
        row("all      ", *all);
        row("re-arm   ", *h_rearm);
        log("kill drill: timeouts=%llu", static_cast<unsigned long long>(timeouts));
    }

    // ---- Phase 4: strategy-kill isolation drill ----------------------------------------------
    void run_strategy_kill_drill(uint64_t kills) {
        log("strategy-kill drill: 2 s baseline, then %llu x (kill -9 strategy0 -> re-armed + 300 ms) + 1 s baseline",
            static_cast<unsigned long long>(kills));
        nc->fault_window.store(0);
        run_for_ms(2'000);
        uint64_t window_ns = 0;
        for (uint64_t i = 0; i < kills && nc->shutdown.load() == 0 && !owner_gone; ++i) {
            const int32_t pid = nc->procs[sup::kSlotStrategy0].pid.load();
            if (pid <= 0) {
                run_for_ms(500);
                continue;
            }
            const uint64_t ts0 = xproc_now_ns();
            nc->fault_window.store(1, std::memory_order_release);
            const auto& generation = nc->procs[sup::kSlotStrategy0].generation;
            const auto old_generation = generation.load();
            ::kill(pid, SIGKILL);
            if (!wait_until(10'000, [&] {
                    return generation.load() != old_generation && !pending_strategy_rearm[0] &&
                           slot_ready(sup::kSlotStrategy0);
                })) {
                log("strategy-kill drill: restart timeout");
                break;
            }
            run_for_ms(300);
            nc->fault_window.store(0, std::memory_order_release);
            window_ns += xproc_now_ns() - ts0;
            run_for_ms(1'000);
        }
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            run_for_ms(25);  // let ord-gw publish
            const auto& a = nc->s1_lat[v];
            const double p99_base = static_cast<double>(a[0][2].load());
            const double p99_fault = static_cast<double>(a[1][2].load());
            log("strategy-kill drill venue %u: strategy1 T2T normal n=%llu P50=%llu P99=%llu P99.9=%llu | fault-window "
                "n=%llu P50=%llu P99=%llu P99.9=%llu ns | P99 change %+.1f%%",
                v, static_cast<unsigned long long>(a[0][0].load()), static_cast<unsigned long long>(a[0][1].load()),
                static_cast<unsigned long long>(a[0][2].load()), static_cast<unsigned long long>(a[0][3].load()),
                static_cast<unsigned long long>(a[1][0].load()), static_cast<unsigned long long>(a[1][1].load()),
                static_cast<unsigned long long>(a[1][2].load()), static_cast<unsigned long long>(a[1][3].load()),
                p99_base > 0 ? (p99_fault / p99_base - 1.0) * 100.0 : 0.0);
        }
        log("strategy-kill drill: fault windows total %.1f ms, strategy restarts=%u",
            static_cast<double>(window_ns) / 1e6, nc->procs[sup::kSlotStrategy0].restarts.load());
    }

    int fail(const char* what) {
        if (!owner_gone && nc->shutdown.load() != 0) {
            log("asked to stop during the start");
            return stop_node();
        }
        log("FATAL: %s", what);
        return stop_node(1);
    }

    int shutdown_all(int rc) {
        nc->shutdown.store(1, std::memory_order_release);
        if (stop_phase() != sup::StopPhase::NONE) {
            enter(sup::StopPhase::PROCESSES);
        }
        nc->workers_stop.store(1, std::memory_order_release);
        const uint64_t deadline = xproc_now_ns() + 3'000'000'000ULL;
        for (;;) {
            bool any = false;
            for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
                const int32_t pid = nc->procs[s].pid.load();
                if (pid > 0) {
                    int st = 0;
                    if (::waitpid(pid, &st, WNOHANG) == pid) {
                        nc->procs[s].pid.store(0);
                    } else {
                        any = true;
                    }
                }
            }
            if (!any) {
                break;
            }
            if (xproc_now_ns() > deadline) {
                for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
                    const int32_t pid = nc->procs[s].pid.load();
                    if (pid > 0) {
                        ::kill(pid, SIGKILL);
                        int st = 0;
                        (void)::waitpid(pid, &st, 0);
                        nc->procs[s].pid.store(0);
                    }
                }
                break;
            }
            sleep_us(1000);
        }
        summary();
        rc = stop_result(rc);
        nc->stop.result.store(1U + static_cast<uint32_t>(rc), std::memory_order_relaxed);
        enter(sup::StopPhase::DONE);
        sup::unlink_node_shm(names.n);
        if (replay_after && !owner_gone) {
            const auto r = capture::replay_capture(capture);
            char* text = nullptr;
            std::size_t len = 0;
            if (std::FILE* f = ::open_memstream(&text, &len); f != nullptr) {
                capture::print(r, f);
                std::fclose(f);
                while (len != 0 && text[len - 1] == '\n') {
                    text[--len] = '\0';
                }
                (void)out.print("%s", text);
                std::free(text);
            }
        }
        return rc;
    }

    void summary() {
        log("summary: journal capture=%s frames=%llu enqueued=%llu appended=%llu durable=%llu commits=%llu segments=%u "
            "done=%u lag_peak=%llu alerts=%llu cancel_only_events=%llu recoveries=%llu fault=%u gap_first=%llu "
            "gap_count=%llu gap_kinds=0x%llx live_at_lock=%llu flat_ns=%llu new_while_locked=%llu core_live=%llu "
            "venue_live=%llu gate_blocked_new=%llu trading=%u | market durable=%llu segments=%u done=%u",
            capture.c_str(), static_cast<unsigned long long>(jtp_slots / 2),
            static_cast<unsigned long long>(capture::tail(jtp)), static_cast<unsigned long long>(nc->journal_appended.load()),
            static_cast<unsigned long long>(nc->journal_durable.load()),
            static_cast<unsigned long long>(nc->journal_commits.load()), nc->journal_segments.load(),
            nc->journal_done.load(), static_cast<unsigned long long>(nc->journal_peak.load()),
            static_cast<unsigned long long>(nc->journal_alerts.load()),
            static_cast<unsigned long long>(nc->journal_lock_events.load()),
            static_cast<unsigned long long>(nc->journal_recoveries.load()), nc->journal_fault.load(),
            static_cast<unsigned long long>(nc->journal_gap_first.load()),
            static_cast<unsigned long long>(nc->journal_gap_count.load()),
            static_cast<unsigned long long>(nc->journal_gap_kinds.load()),
            static_cast<unsigned long long>(nc->journal_lock_live.load()),
            static_cast<unsigned long long>(nc->journal_flat_ns.load()),
            static_cast<unsigned long long>(nc->journal_new_while_locked.load()),
            static_cast<unsigned long long>(nc->procs[sup::kSlotCore].stat[sup::stat::kCoreLiveOrders].load()),
            static_cast<unsigned long long>(nc->venue_live_client_orders[0].load() + nc->venue_live_client_orders[1].load()),
            static_cast<unsigned long long>(nc->procs[sup::kSlotOrdGw0].stat[sup::stat::kGwRejectedLocked].load() +
                                            nc->procs[sup::kSlotOrdGw1].stat[sup::stat::kGwRejectedLocked].load()),
            nc->trading_state.load(), static_cast<unsigned long long>(nc->raw_durable.load()), nc->raw_segments.load(), nc->raw_done.load());
        const ProcSlot& gw0 = nc->procs[sup::kSlotOrdGw0];
        const ProcSlot& gw1 = nc->procs[sup::kSlotOrdGw1];
        const ProcSlot& md = nc->procs[sup::kSlotMdGw];
        const ProcSlot& sim = nc->procs[sup::kSlotExchangeSim];
        log("summary: hw device_gen=%llu rx=%llu tx=%llu fired=%llu blocked=%llu wd_trips=%llu heartbeats=%llu "
            "audits_journaled=%llu rules_armed=%llu resyncs=%llu reclaimed=%llu adopted=%llu reserved=%lld status=0x%x",
            static_cast<unsigned long long>(nc->hw_device_gen.load()), static_cast<unsigned long long>(nc->hw_rx_frames.load()),
            static_cast<unsigned long long>(nc->hw_tx_frames.load()), static_cast<unsigned long long>(nc->hw_fired.load()),
            static_cast<unsigned long long>(nc->hw_blocked.load()), static_cast<unsigned long long>(nc->hw_wd_trips.load()),
            static_cast<unsigned long long>(nc->hw_heartbeats.load()),
            static_cast<unsigned long long>(nc->hw_audits_journaled.load()),
            static_cast<unsigned long long>(nc->hw_rules_armed.load()), static_cast<unsigned long long>(nc->hw_resyncs.load()),
            static_cast<unsigned long long>(nc->hw_rules_reclaimed.load()),
            static_cast<unsigned long long>(nc->hw_orders_adopted.load()), static_cast<long long>(nc->hw_reserved.load()),
            nc->hw_status_flags.load());
        log("summary: strategies killed=0x%x, by the loss limit=%llu, by the reject breaker=%llu",
            nc->core_strategy_killed_mask.load(), static_cast<unsigned long long>(nc->core_loss_kills.load()),
            static_cast<unsigned long long>(nc->core_reject_breaker_trips.load()));
        log("summary: arm_rejects=%llu last_arm_reject_mask=0x%x oob_kill=%u",
            static_cast<unsigned long long>(nc->arm_rejects.load()), nc->last_arm_reject_mask.load(), nc->oob_kill.load());
        log("summary: crashes=%llu hangs=%llu arms=%llu core_pos=%lld venue_net=%lld dup_orders=%llu stp_rejects=%llu",
            static_cast<unsigned long long>(nc->crashes_handled.load()), static_cast<unsigned long long>(nc->hangs_detected.load()),
            static_cast<unsigned long long>(nc->arm_count.load()), static_cast<long long>(nc->core_position.load()),
            static_cast<long long>(nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load()),
            static_cast<unsigned long long>(nc->venue_duplicate_orders[0].load() + nc->venue_duplicate_orders[1].load()),
            static_cast<unsigned long long>(nc->core_stp_rejects.load()));
        log("summary: md packets=%llu dropA=%llu dropB=%llu dropBoth=%llu | arb gaps filled=%llu declared=%llu snapshots=%llu",
            static_cast<unsigned long long>(sim.stat[sup::stat::kSimMdPackets].load()),
            static_cast<unsigned long long>(sim.stat[sup::stat::kSimDropA].load()),
            static_cast<unsigned long long>(sim.stat[sup::stat::kSimDropB].load()),
            static_cast<unsigned long long>(sim.stat[sup::stat::kSimDropBoth].load()),
            static_cast<unsigned long long>(md.stat[sup::stat::kMdGapsFilled].load()),
            static_cast<unsigned long long>(md.stat[sup::stat::kMdGapsDeclared].load()),
            static_cast<unsigned long long>(md.stat[sup::stat::kMdSnapshotsApplied].load()));
        log("summary: md book: orders without room=%llu, books rebuilt for it=%llu, snapshots that did not fit=%llu",
            static_cast<unsigned long long>(nc->md_orders_left_out.load()),
            static_cast<unsigned long long>(nc->md_incomplete_books.load()),
            static_cast<unsigned long long>(nc->md_snapshots_not_fitting.load()));
        log("summary: OUCH sent=%llu FIX sent=%llu | multi-process T2T (md-gw rx -> ord-gw tx) OUCH P50=%llu P99=%llu "
            "P99.9=%llu ns",
            static_cast<unsigned long long>(gw0.stat[sup::stat::kGwOrdersSent].load()),
            static_cast<unsigned long long>(gw1.stat[sup::stat::kGwOrdersSent].load()),
            static_cast<unsigned long long>(gw0.stat[sup::stat::kGwT2tP50].load()),
            static_cast<unsigned long long>(gw0.stat[sup::stat::kGwT2tP99].load()),
            static_cast<unsigned long long>(gw0.stat[sup::stat::kGwT2tP999].load()));
        log("summary: order age limit=%llu us | oldest NEW/REPLACE sent OUCH=%llu FIX=%llu ns | refused as too old "
            "OUCH=%llu FIX=%llu",
            static_cast<unsigned long long>(nc->gw_max_order_age_ns / 1000U),
            static_cast<unsigned long long>(nc->gw_sent_age_max_ns[0].load()),
            static_cast<unsigned long long>(nc->gw_sent_age_max_ns[1].load()),
            static_cast<unsigned long long>(nc->gw_too_old_rejects[0].load()),
            static_cast<unsigned long long>(nc->gw_too_old_rejects[1].load()));
        log("summary: pause limit=%llu ms | stood still for longer: md-gw=%llu core=%llu strategies=%llu | core waited for new "
            "market data: own pause=%llu md-gw silent=%llu | openings refused as decided before=%llu",
            static_cast<unsigned long long>(nc->pause_limit_ns / 1'000'000U),
            static_cast<unsigned long long>(nc->procs[sup::kSlotMdGw].pauses.load()),
            static_cast<unsigned long long>(nc->procs[sup::kSlotCore].pauses.load()),
            static_cast<unsigned long long>(strategy_pauses()),
            static_cast<unsigned long long>(nc->md_waits[static_cast<std::size_t>(sup::MdWait::CORE_PAUSED)].load()),
            static_cast<unsigned long long>(nc->md_waits[static_cast<std::size_t>(sup::MdWait::MD_GW_SILENT)].load()),
            static_cast<unsigned long long>(nc->old_intents.load()));
        if (rate_limited()) {
            const auto both = [](const auto& a) {
                return static_cast<unsigned long long>(a[0].load() + a[1].load());
            };
            log("summary: message limits account=%u/s connection=%u/s | most within 1 s at the exchange: account=%llu "
                "OUCH=%llu FIX=%llu | cancels delayed=%llu pruned=%llu unsent=%llu | orders held back=%llu withdrawn=%llu",
                account_rate, venue_rate, static_cast<unsigned long long>(nc->venue_peak_msgs_per_s_account.load()),
                static_cast<unsigned long long>(nc->venue_peak_msgs_per_s[0].load()),
                static_cast<unsigned long long>(nc->venue_peak_msgs_per_s[1].load()), both(nc->gw_cancels_delayed),
                both(nc->gw_cancels_pruned), static_cast<unsigned long long>(cancels_waiting()),
                both(nc->gw_openings_delayed), both(nc->gw_openings_withdrawn));
        }
        const uint64_t gen = nc->sim_msgs.load();
        const uint64_t fwd = nc->md_fwd_msgs.load();
        const uint64_t gap = nc->md_gap_msgs.load();
        const uint64_t lost_both = nc->sim_lost_both_msgs.load();
        const uint64_t skipped = nc->md_snap_skipped_msgs.load();
        // Every generated message must be forwarded, inside a declared gap, or jumped over by a
        // snapshot resync. Anything else is unexplained loss (in-flight at shutdown when the
        // run was not drained, i.e. without --md-rate).
        const long long unexplained = static_cast<long long>(gen) - static_cast<long long>(fwd) -
                                      static_cast<long long>(gap) - static_cast<long long>(skipped);
        log("summary: phase4 md msgs generated=%llu packets=%llu forwarded=%llu gap-declared=%llu snapshot-skipped=%llu "
            "lost-on-both-lines=%llu pipe-full=%llu snapshots=%llu unexplained=%lld%s",
            static_cast<unsigned long long>(gen), static_cast<unsigned long long>(nc->sim_packets.load()),
            static_cast<unsigned long long>(fwd), static_cast<unsigned long long>(gap),
            static_cast<unsigned long long>(skipped), static_cast<unsigned long long>(lost_both),
            static_cast<unsigned long long>(nc->sim_pipe_full.load()),
            static_cast<unsigned long long>(nc->md_snapshots.load()), unexplained,
            md_rate > 0 ? " (drained)" : " (not drained: includes in-flight)");
        log("summary: phase4 md open-loop latency (scheduled -> book) n=%llu P50=%llu P99=%llu P99.9=%llu P99.99=%llu "
            "max=%llu ns | generator max lag=%llu ns late-steps=%llu | gw view erased=%llu/%llu",
            static_cast<unsigned long long>(nc->md_lat_count.load()), static_cast<unsigned long long>(nc->md_lat_p50.load()),
            static_cast<unsigned long long>(nc->md_lat_p99.load()), static_cast<unsigned long long>(nc->md_lat_p999.load()),
            static_cast<unsigned long long>(nc->md_lat_p9999.load()), static_cast<unsigned long long>(nc->md_lat_max.load()),
            static_cast<unsigned long long>(nc->sim_max_lag_ns.load()),
            static_cast<unsigned long long>(nc->sim_late_steps.load()),
            static_cast<unsigned long long>(nc->gw_view_erased[0].load()),
            static_cast<unsigned long long>(nc->gw_view_erased[1].load()));
    }
};

std::vector<std::string> split(const std::string& v, char at) {
    std::vector<std::string> parts(1);
    for (const char c : v) {
        if (c == at) {
            parts.emplace_back();
        } else {
            parts.back() += c;
        }
    }
    return parts;
}

// SIDE:OP:TRIGGER:QUOTA:QTY[:OFFSET]  e.g. buy:le:49990:20:5  (OP le watches asks, ge bids)
bool parse_hw_rule(const std::string& v, sup::NodeControl::HwRuleConfig& rule) {
    const std::vector<std::string> f = split(v, ':');
    constexpr int64_t kMostPrice = 1'000'000'000'000;
    int64_t trigger = 0;
    int32_t quota = 0, qty = 0, offset = 0;
    if (f.size() < 5 || f.size() > 6 || (f[0] != "buy" && f[0] != "sell") || (f[1] != "le" && f[1] != "ge") ||
        !common::parse_number<int64_t>(f[2], trigger, -kMostPrice, kMostPrice) ||
        !common::parse_number<int32_t>(f[3], quota, 1, 1'000'000'000) || !common::parse_number<int32_t>(f[4], qty, 1, quota) ||
        (f.size() == 6 && !common::parse_number<int32_t>(f[5], offset, -1'000'000'000, 1'000'000'000))) {
        return false;
    }
    const bool le = f[1] == "le";
    rule.enabled = 1;
    rule.side = static_cast<uint8_t>(f[0] == "sell" ? protocol::Side::SELL : protocol::Side::BUY);
    rule.compare_op = static_cast<uint8_t>(le ? hal::CompareOp::LE : hal::CompareOp::GE);
    rule.watch_side = static_cast<uint8_t>(le ? hal::WatchSide::ASK : hal::WatchSide::BID);
    rule.trigger_px = trigger;
    rule.quota = quota;
    rule.order_qty = qty;
    rule.price_offset = offset;
    return true;
}

// Every option of `llts_node supervisor`. False: a.error() says which one is wrong.
bool read_supervisor_options(common::Args& a, Supervisor& s, uint32_t& tag) {
    constexpr uint64_t kYearMs = 366ULL * 86'400'000ULL, kHourMs = 3'600'000ULL, kHourUs = 3'600'000'000ULL, kMany = 1'000'000'000'000ULL;
    uint64_t refused_cancel_wait_ms = s.refused_cancel_wait_ns / 1'000'000U, ouch_silence_ms = s.ouch_silence_ns / 1'000'000U,
             rate_window_us = s.rate_window_ns / 1000U;
    std::string v;
    while (a.next()) {
        if (a.text("--run-dir", s.run_dir) || a.number("--tag", tag, 0U, 0xFFFFFFU, 16) || a.flag("--spin", s.spin) ||
            a.flag("--split-gateway-rx", s.split_gateway_rx) || a.flag("--chaos", s.chaos) || a.flag("--replay", s.replay_after) ||
            a.number("--duration-ms", s.duration_ms, 0U, kYearMs) || a.number("--md-rate", s.md_rate, 0U, 100'000'000U) ||
            a.number("--quote-interval-us", s.quote_interval_us, 0U, kHourUs) ||
            a.number("--kill-drill", s.kill_drill, 0U, 1'000'000U) ||
            a.number("--strategy-kill-drill", s.strategy_kill_drill, 0U, 1'000'000U) ||
            a.number("--md-min-messages", s.md_min_messages, 0U, kMany) ||
            a.number("--md-min-samples", s.md_min_samples, 0U, kMany) ||
            a.number("--strategy-leash-ms", s.strategy_leash_ms, 1U, kHourMs) ||
            a.number("--journal-delay-us", s.journal_delay_us, 0U, 60'000'000U) ||
            a.number("--journal-stall-ms", s.journal_stall_ms, 0U, kHourMs) ||
            a.number("--journal-stall-at-ms", s.journal_stall_at_ms, 0U, kYearMs) ||
            a.number("--journal-flood", s.journal_flood, 0U, 10'000'000U) ||
            a.number("--snapshot-every", s.snapshot_every, 1U, kMany) || a.number("--hw-wd-us", s.hw_wd_us, 10U, 3'600'000'000U) ||
            a.number("--refused-cancel-wait-ms", refused_cancel_wait_ms, 0U, kHourMs) ||
            a.number("--reject-breaker", s.reject_breaker, 0U, 1'000'000'000U) ||
            a.number("--max-order-age-us", s.max_order_age_us, 0U, kHourUs) ||
            // (the venue sends a heartbeat every second)
            a.number("--ouch-silence-ms", ouch_silence_ms, exec::SilenceTimer::kMinLimitNs / 1'000'000U, kHourMs) ||
            a.number("--account-rate", s.account_rate, 0U, risk::kMaxRateLimit) ||
            a.number("--venue-rate", s.venue_rate, 0U, risk::kMaxRateLimit) ||
            a.number("--cancel-reserve", s.cancel_reserve_pct, 0U, 99U) ||
            a.number("--rate-window-us", rate_window_us, 1'000'000U, 60'000'000U) ||
            a.number("--cancel-drain-ms", s.cancel_drain_ms, 0U, 600'000U) ||
            a.number("--max-loss-ticks", s.max_loss_ticks, 0, static_cast<int64_t>(kMany))) {
            continue;
        }
        if (a.name() == "--pause-limit-ms") {
            constexpr uint64_t kLeastMs = sup::kPauseLimitMinNs / 1'000'000U;  // a busy machine pauses for less all the time
            uint64_t ms = 0;
            if (a.take(v) && ((common::parse_number<uint64_t>(v, ms, 0U, kHourMs) && (ms == 0 || ms >= kLeastMs)) ||
                              a.bad(v, "0 (off) or " + std::to_string(kLeastMs) + " to " + std::to_string(kHourMs))) &&
                a.once(a.name(), v)) {
                s.pause_limit_ns = ms * 1'000'000U;
            }
            continue;
        }
        if (a.name() == "--jtp-slots") {
            uint64_t n = 0;
            if (!a.take(v)) {
                break;
            }
            if (!common::parse_number<uint64_t>(v, n, 64U, 1ULL << 26U) || !std::has_single_bit(n)) {
                a.bad(v, "a power of two, 64 to " + std::to_string(1ULL << 26U));
            } else if (a.once(a.name(), v)) {
                s.jtp_slots = n;
            }
        } else if (a.name() == "--hw-rule") {
            if (a.take(v) && a.once(a.name(), v) && !parse_hw_rule(v, s.hw_rule)) {
                a.bad(v, "buy|sell:le|ge:TRIGGER:QUOTA:QTY[:OFFSET], QTY at most QUOTA");
            }
        } else if (a.name() == "--strategy-rate") {
            // [SID=]N[:BURST], repeatable; without SID it is the rate of every strategy not named
            if (!a.take(v)) {
                break;
            }
            const auto eq = v.find('=');
            const bool named = eq != std::string::npos;
            const std::vector<std::string> f = split(named ? v.substr(eq + 1) : v, ':');
            std::size_t sid = 0;
            uint64_t rate = 0;
            uint32_t burst = 1;
            if ((named && !common::parse_number<std::size_t>(v.substr(0, eq), sid, 0U, sup::kCoreStrategySlots - 1U)) || f.size() > 2 ||
                !common::parse_number<uint64_t>(f[0], rate, 0U, 1'000'000'000U) ||
                (f.size() == 2 && !common::parse_number<uint32_t>(f[1], burst, 1U, 1'000'000'000U))) {
                a.bad(v, "[SID=]N[:BURST], SID 0 to " + std::to_string(sup::kCoreStrategySlots - 1U));
            } else if (a.once(a.name() + (named ? " " + std::to_string(sid) : ""), named ? v.substr(eq + 1) : v)) {
                for (std::size_t k = 0; k < s.rates.size(); ++k) {
                    if (named ? k == sid : !s.rate_named[k]) {
                        s.rates[k].given = true;
                        s.rates[k].per_sec = rate;
                        s.rates[k].burst = rate != 0 ? burst : 0;
                        s.rate_named[k] = named;
                    }
                }
            }
        } else if (a.name() == "--strategy") {
            // SID=NAME: run registry entry NAME in strategy slot SID
            if (!a.take(v)) {
                break;
            }
            const auto eq = v.find('=');
            const std::string name = eq == std::string::npos ? std::string() : v.substr(eq + 1);
            std::size_t sid = 0;
            if (eq == std::string::npos || !common::parse_number<std::size_t>(v.substr(0, eq), sid, 0U, sup::kNumStrategies - 1U) ||
                name.size() >= sup::kStrategyNameLen || sup::find_strategy(node_registry::kNodeStrategies, name) == nullptr) {
                a.bad(v, "SID=NAME, SID 0 to " + std::to_string(sup::kNumStrategies - 1U) + " and NAME from `llts_node strategies`");
            } else if (a.once(a.name() + " " + std::to_string(sid), name)) {
                s.strategy_names[sid] = name;
            }
        } else {
            a.unknown();
        }
    }
    s.refused_cancel_wait_ns = refused_cancel_wait_ms * 1'000'000U;
    s.ouch_silence_ns = ouch_silence_ms * 1'000'000U;
    s.rate_window_ns = rate_window_us * 1000U;
    return a.ok();
}

int refused(const char* command, const std::string& why) {
    std::fprintf(stderr, "llts_node %s: %s\n", command, why.c_str());
    return 1;
}

int supervisor_main(int argc, char** argv) {
    Supervisor s{};
    s.exe = self_exe_path(argv[0]);
    if (!exit_with(s.owner)) {
        return 1;
    }
    uint32_t tag = static_cast<uint32_t>(::getpid()) ^ static_cast<uint32_t>(xproc_now_ns());
    common::Args a(argc, argv, 2);
    if (!read_supervisor_options(a, s, tag)) {
        return refused("supervisor", a.error());
    }
    s.names.n.set(tag);
    if (s.run_dir.empty()) {
        s.run_dir = "/tmp/llts-run-" + std::string(s.names.n.tag);
    }
    std::signal(SIGPIPE, SIG_IGN);
    catch_stop_signals();
    const int rc = s.run();
    (void)s.out.flush(std::chrono::seconds(2));  // not longer: a stop comes to its end
    return rc;
}

// ---------------------------------------------------------------------------------------------
// Group C decision 7: local operator CLI. `llts_node ctl <tag> <verb>` attaches the node's
// NodeControl segment (the SHM permission of the user running the node is the only access
// control; RBAC is deferred to the Linux phase). Trading commands go through the CLI mailbox to
// llts-ctrl, which signs them with the per-boot ARM token, and the CLI waits for core's answer.
// ---------------------------------------------------------------------------------------------
const char* trading_name(uint32_t t) {
    switch (static_cast<sup::TradingState>(t)) {
        case sup::TradingState::LOCKED: return "LOCKED";
        case sup::TradingState::ARMED: return "ARMED";
        case sup::TradingState::CANCEL_ONLY: return "CANCEL_ONLY";
    }
    return "?";
}

bool cli_wait(uint64_t timeout_ms, const std::function<bool()>& pred) {
    const uint64_t deadline = xproc_now_ns() + timeout_ms * 1'000'000ULL;
    while (!pred()) {
        if (xproc_now_ns() > deadline) {
            return false;
        }
        sleep_us(500);
    }
    return true;
}

int ctl_status(const NodeControl& nc) {
    std::printf("stage=%u trading=%s oob_kill=%u operator_hold=%u arm_count=%llu arm_rejects=%llu "
                "last_arm_reject_mask=0x%x cli_commands=%llu auto_arm_suppressed=%llu\n",
                nc.stage.load(), trading_name(nc.trading_state.load()), nc.oob_kill.load(), nc.operator_hold.load(),
                static_cast<unsigned long long>(nc.arm_count.load()),
                static_cast<unsigned long long>(nc.arm_rejects.load()), nc.last_arm_reject_mask.load(),
                static_cast<unsigned long long>(nc.ctrl_cli_commands.load()),
                static_cast<unsigned long long>(nc.ctrl_auto_arm_suppressed.load()));
    std::printf("journal: lag=%llu fault=%u cancel_only=%u  core: pos=%lld unknown=%llu reconciled=%u  "
                "hw: ready=%u fired=%llu reserved=%lld\n",
                static_cast<unsigned long long>(nc.journal_lag.load()), nc.journal_fault.load(),
                nc.journal_cancel_only.load(), static_cast<long long>(nc.core_position.load()),
                static_cast<unsigned long long>(nc.core_unknown_orders.load()), nc.core_reconciled.load(),
                nc.hw_device_ready.load(), static_cast<unsigned long long>(nc.hw_fired.load()),
                static_cast<long long>(nc.hw_reserved.load()));
    if (const uint32_t p = nc.stop.phase.load(); p != 0 || nc.shutdown.load() != 0) {
        std::printf("STOPPING: %s\n", sup::kStopPhaseText[std::min<uint32_t>(p, static_cast<uint32_t>(sup::StopPhase::DONE))]);
    }
    uint64_t dropped = nc.supervisor_lines_dropped.load();
    for (const ProcSlot& p : nc.procs) {
        dropped += p.lines_dropped.load();
    }
    if (dropped != 0) {
        std::printf("OUTPUT NOT READ: %llu line(s) of this node are lost (supervisor %llu), is its terminal or pipe held up?\n",
                    static_cast<unsigned long long>(dropped), static_cast<unsigned long long>(nc.supervisor_lines_dropped.load()));
    }
    const uint64_t now_ns = xproc_now_ns();
    const auto ago = [now_ns](uint64_t t) { return now_ns > t ? static_cast<double>(now_ns - t) / 1e9 : 0.0; };
    if (const uint64_t since = nc.recovery_since_ns.load(); since != 0) {
        std::printf("CANCEL_ONLY for %.1f s, waiting for:%s\n", ago(since), recovery_wait_text(nc.recovery_wait.load()).c_str());
    }
    for (unsigned v = 0; v < sup::kNumVenues; ++v) {
        const sup::PositionReport& r = nc.position_report[v][0];
        const auto state = static_cast<sup::PositionState>(r.state.load(std::memory_order_acquire));
        const auto n = [](const std::atomic<int64_t>& x) { return static_cast<long long>(x.load()); };
        std::printf("position %-4s instrument=%u  here=%lld ", kSessionName[v], sup::kInstrument, n(r.core));
        if (state == sup::PositionState::UNKNOWN) {
            std::printf(nc.venue_position[v].record.load() == 0 ? " the venue gives no figures: CANNOT BE COMPARED" : " not compared yet");
        } else {
            std::printf("venue=%lld  difference=%+lld %s  compared %.1f s ago", n(r.venue), n(r.diff),
                        state == sup::PositionState::EQUAL      ? "ok"
                        : state == sup::PositionState::ACCEPTED ? "accepted"
                                                                : "NOT ACCEPTED",
                        ago(r.as_of_ns.load()));
        }
        if (const uint64_t t = r.accepted_ns.load(); t != 0) {
            std::printf("  accepted: %+lld %.0f s ago", n(r.accepted), ago(t));
        }
        std::printf("\n");
    }
    if (const uint64_t c = nc.exec_reuse.conflicts.load(std::memory_order_acquire); c != 0) {
        std::printf("EXEC ID CONFLICT: %llu fill(s) NOT counted, the position may be wrong by them. Last %.0f s ago: %s\n",
                    static_cast<unsigned long long>(c), ago(nc.exec_reuse.ts_ns.load()), exec_conflict_line(nc.exec_reuse).c_str());
    }
    if (nc.exec_reuse.counted.load() + nc.exec_reuse.evicted.load() != 0) {
        std::printf("ExecIDs used again for other orders: %llu fill(s), counted  ids no longer remembered: %llu\n",
                    static_cast<unsigned long long>(nc.exec_reuse.counted.load()),
                    static_cast<unsigned long long>(nc.exec_reuse.evicted.load()));
    }
    if (nc.hw_rule.enabled != 0) {
        const uint32_t stop = nc.hw_stop.load();
        std::printf("hardware rule: %s", stop == 0 ? "allowed" : "STOPPED by");
        for (unsigned i = 0; i < sup::kHwStops; ++i) {
            if ((stop & (1U << i)) != 0) {
                std::printf(" [%s]", sup::kHwStopText[i]);
            }
        }
        std::printf("  stops:");
        for (unsigned i = 0; i < sup::kHwStops; ++i) {
            if (const uint64_t n = nc.hw_stops[i].load(); n != 0) {
                std::printf(" %s=%llu", sup::kHwStopText[i], static_cast<unsigned long long>(n));
            }
        }
        std::printf("  market data lost -> device off: last %.3f ms, longest %.3f ms, orders sent meanwhile=%llu\n",
                    static_cast<double>(nc.hw_md_stop_ns.load()) / 1e6, static_cast<double>(nc.hw_md_stop_max_ns.load()) / 1e6,
                    static_cast<unsigned long long>(nc.hw_fired_unsynced.load()));
        if (nc.hw_down_stop_max_ns.load() != 0) {
            std::printf("  strategy lost -> device off: last %.3f ms, longest %.3f ms, orders sent meanwhile=%llu\n",
                        static_cast<double>(nc.hw_down_stop_ns.load()) / 1e6,
                        static_cast<double>(nc.hw_down_stop_max_ns.load()) / 1e6,
                        static_cast<unsigned long long>(nc.hw_fired_strategy_down.load()));
        }
    }
    for (std::size_t s = 0; s < sup::kCoreStrategySlots; ++s) {
        if (const uint32_t why = nc.core_strategy_stop[s].load(std::memory_order_acquire); why != 0 && strategy_exists(nc, s)) {
            const auto open = static_cast<unsigned long long>(nc.core_strategy_live[s].load());
            std::printf("strategy %zu: STOPPED by%s  open orders=%llu%s\n", s, strategy_stop_text(why).c_str(), open,
                        open != 0 ? " (being canceled)" : "");
        }
    }
    if (nc.account_permits.on() || nc.venue_permits[0].on()) {
        const uint64_t waiting = nc.gw_cancels_waiting[0].load() + nc.gw_cancels_waiting[1].load();
        std::printf("limits: account=%u/s connection=%u/s  cancels unsent=%llu (OUCH=%llu FIX=%llu) all_sent_in_ms=%.0f  "
                    "orders held back=%llu\n",
                    nc.account_permits.config().limit, nc.venue_permits[0].config().limit,
                    static_cast<unsigned long long>(waiting), static_cast<unsigned long long>(nc.gw_cancels_waiting[0].load()),
                    static_cast<unsigned long long>(nc.gw_cancels_waiting[1].load()),
                    static_cast<double>(sup::cancels_done_in_ns(nc, xproc_now_ns())) / 1e6,
                    static_cast<unsigned long long>(nc.gw_openings_waiting[0].load() + nc.gw_openings_waiting[1].load()));
    }
    const uint64_t now = xproc_now_ns();
    const auto ago_s = [&](uint64_t t) { return t != 0 && now > t ? static_cast<double>(now - t) / 1e9 : 0.0; };
    {
        const sup::MdFeed& f = nc.md_feed;
        const uint32_t why = f.down.load(std::memory_order_acquire);
        std::printf("market data  %s for %.1f s  synced=%u  last new %.1f s ago", why == 0 ? "UP" : "DOWN", ago_s(f.since_ns.load()),
                    nc.md_synced.load(), ago_s(f.last_new_ns.load()));
        for (unsigned l = 0; l < 2; ++l) {
            std::printf("  line %c %.1f s ago%s", "AB"[l], ago_s(f.last_rx_ns[l].load()),
                        f.line_other[l].load() != 0 ? " (other session or numbering, not used)" : "");
        }
        if (const uint64_t n = f.restarts.load(); n != 0) {
            std::printf("  started over=%llu (last %.1f s ago: %s)", static_cast<unsigned long long>(n), ago_s(f.restart_ns.load()),
                        md::feed_restart_text(static_cast<md::FeedRestart>(f.restart_reason.load())));
        }
        std::printf("  %s%s\n", why == 0 ? "" : "reason: ", capture::market_down_text(static_cast<capture::MarketDown>(why)));
    }
    {
        const uint32_t wait = std::min<uint32_t>(nc.md_wait.load(), std::size(sup::kMdWaitText) - 1U);
        std::printf("new orders wait for new market data: %s  pause limit=%llu ms  waits: core paused=%llu md-gw silent=%llu  "
                    "openings refused as decided before=%llu\n",
                    sup::kMdWaitText[wait], static_cast<unsigned long long>(nc.pause_limit_ns / 1'000'000U),
                    static_cast<unsigned long long>(nc.md_waits[static_cast<std::size_t>(sup::MdWait::CORE_PAUSED)].load()),
                    static_cast<unsigned long long>(nc.md_waits[static_cast<std::size_t>(sup::MdWait::MD_GW_SILENT)].load()),
                    static_cast<unsigned long long>(nc.old_intents.load()));
        for (std::size_t i = 0; i < sup::kNumSlots; ++i) {
            if (const uint64_t n = nc.procs[i].pauses.load(std::memory_order_acquire); n != 0) {
                std::printf("  %s %u stood still %llu times, last %.0f ms, longest %.0f ms\n",
                            sup::role_name(sup::kSlotSpecs[i].role), sup::kSlotSpecs[i].instance,
                            static_cast<unsigned long long>(n), static_cast<double>(nc.procs[i].pause_last_ns.load()) / 1e6,
                            static_cast<double>(nc.procs[i].pause_max_ns.load()) / 1e6);
            }
        }
    }
    for (unsigned v = 0; v < sup::kNumVenues; ++v) {
        const sup::GwSession& s = nc.gw_session[v];
        const auto why = static_cast<exec::SessionDown>(s.down_reason.load(std::memory_order_acquire));
        std::printf("session %-4s %s for %.1f s  last message %.1f s ago  lost=%llu  ", kSessionName[v],
                    why == exec::SessionDown::NONE ? "UP" : "DOWN", ago_s(s.since_ns.load()), ago_s(s.last_rx_ns.load()),
                    static_cast<unsigned long long>(nc.session_drops[v].load()));
        if (why != exec::SessionDown::NONE) {
            std::printf("login attempts=%llu  reason: %s\n",
                        static_cast<unsigned long long>(s.logons.load() - s.logons_at_loss.load()), exec::session_down_text(why));
        } else {
            std::printf("%s\n", s.unreconciled.load() != 0 ? "reconciling, new orders wait" : "ok");
        }
        if (s.reset.outcome.load() != 0) {
            std::printf("  %s\n", seq_reset_line(v, s.reset).c_str());
        }
    }
    for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
        const ProcSlot& p = nc.procs[s];
        std::printf("  slot %2zu %-14s pid=%-7d state=%u restarts=%u gen=%u", s,
                    sup::role_name(sup::kSlotSpecs[s].role), p.pid.load(), p.state.load(), p.restarts.load(),
                    p.generation.load());
        if (sup::kSlotSpecs[s].role == Role::STRATEGY && p.state.load() == static_cast<uint32_t>(ProcState::READY)) {
            std::printf(" orders_waiting=%llu", static_cast<unsigned long long>(p.orders_waiting.load()));
        }
        std::printf("\n");
    }
    return 0;
}

int ctl_stats(const NodeControl& nc, uint64_t timeout_ms) {
    if (!cli_wait(timeout_ms, [&] { return nc.tel_samples.load(std::memory_order_acquire) != 0; })) {
        std::fprintf(stderr, "ctl: telemetryd has not published a snapshot yet\n");
        return 3;
    }
    uint64_t ts = 0, md[5]{}, t2t[sup::kNumVenues][3]{}, ops = 0, mps = 0, lag = 0, samples = 0;
    for (;;) {
        const uint64_t s0 = nc.tel_seq.load(std::memory_order_acquire);
        if ((s0 & 1U) != 0) {
            sleep_us(50);
            continue;
        }
        ts = nc.tel_ts_ns.load(std::memory_order_relaxed);
        for (unsigned k = 0; k < 5; ++k) {
            md[k] = nc.tel_md_lat[k].load(std::memory_order_relaxed);
        }
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            for (unsigned k = 0; k < 3; ++k) {
                t2t[v][k] = nc.tel_t2t[v][k].load(std::memory_order_relaxed);
            }
        }
        ops = nc.tel_orders_per_s.load(std::memory_order_relaxed);
        mps = nc.tel_md_msgs_per_s.load(std::memory_order_relaxed);
        lag = nc.tel_journal_lag.load(std::memory_order_relaxed);
        samples = nc.tel_samples.load(std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_acquire);
        if (nc.tel_seq.load(std::memory_order_relaxed) == s0) {
            break;
        }
    }
    const uint64_t now = xproc_now_ns();
    std::printf("telemetry: samples=%llu age_ms=%llu orders_per_s=%llu md_msgs_per_s=%llu journal_lag=%llu\n",
                static_cast<unsigned long long>(samples),
                static_cast<unsigned long long>(now > ts ? (now - ts) / 1'000'000ULL : 0),
                static_cast<unsigned long long>(ops), static_cast<unsigned long long>(mps),
                static_cast<unsigned long long>(lag));
    std::printf("md_latency_ns: count=%llu p50=%llu p99=%llu p999=%llu max=%llu\n",
                static_cast<unsigned long long>(md[0]), static_cast<unsigned long long>(md[1]),
                static_cast<unsigned long long>(md[2]), static_cast<unsigned long long>(md[3]),
                static_cast<unsigned long long>(md[4]));
    for (unsigned v = 0; v < sup::kNumVenues; ++v) {
        std::printf("t2t_ns venue%u: p50=%llu p99=%llu p999=%llu\n", v, static_cast<unsigned long long>(t2t[v][0]),
                    static_cast<unsigned long long>(t2t[v][1]), static_cast<unsigned long long>(t2t[v][2]));
    }
    return 0;
}

// One CLI at a time.
bool own_mailbox(NodeControl& nc, uint64_t timeout_ms) {
    const auto me = static_cast<int32_t>(::getpid());
    const bool owned = cli_wait(timeout_ms, [&] {
        int32_t cur = 0;
        if (nc.cli_owner.compare_exchange_strong(cur, me, std::memory_order_acq_rel)) {
            return true;
        }
        // A CLI that died holding the mailbox is replaced.
        return cur != 0 && ::kill(cur, 0) != 0 && errno == ESRCH &&
               nc.cli_owner.compare_exchange_strong(cur, me, std::memory_order_acq_rel);
    });
    if (!owned) {
        std::fprintf(stderr, "ctl: mailbox busy\n");
    }
    return owned;
}

// ctl reset-seq FIX: asks the gateway for a login with ResetSeqNumFlag=Y and waits for the outcome.
// Returns 0 done, 4 refused or failed, 5 no answer from the gateway.
int ctl_reset_seq(NodeControl& nc, unsigned v, bool force, uint64_t op, uint64_t timeout_ms) {
    if (!own_mailbox(nc, timeout_ms)) {
        return 5;
    }
    sup::SeqReset& r = nc.gw_session[v].reset;
    const uint64_t n = r.request.load() + 1, finished = r.finished.load();
    r.asked_ns.store(xproc_now_ns(), std::memory_order_relaxed);
    r.operator_id.store(op, std::memory_order_relaxed);
    r.force.store(force ? 1U : 0U, std::memory_order_relaxed);
    r.request.store(n, std::memory_order_release);
    const bool taken = cli_wait(sup::SeqReset::kMaxAgeNs / 1'000'000U + 500U,
                                [&] { return r.taken.load(std::memory_order_acquire) == n; });
    const auto result = static_cast<sup::SeqResetResult>(r.result.load(std::memory_order_relaxed));
    nc.cli_owner.store(0, std::memory_order_release);  // an estop must not wait for the venue's answer
    if (taken && result == sup::SeqResetResult::SENT) {
        std::printf("Sequence reset sent to %s.\n"
                    "  Reports the venue has sent but this node has not received will NOT be sent again after a reset.\n"
                    "  The reconciliation that follows restores: which orders are still open at the venue. New orders wait for it,\n"
                    "  and the exposure of every open order stays reserved until then.\n"
                    "  It does NOT restore: fills that neither the gateway nor the drop copy has delivered. Compare the position\n"
                    "  lines of `status`, and the position itself, with the venue.\n", kSessionName[v]);
        const auto over = [&] { return r.finished.load(std::memory_order_acquire) != finished; };
        (void)cli_wait(exec::fix::FixSession<>::kResetAnswerNs / 1'000'000U + 2'000U, over);
        std::printf("%s\n", seq_reset_line(v, r).c_str());
    }
    if (!taken) {
        std::fprintf(stderr, "ctl: the gateway of %s is not answering (is its process running? see status). Nothing was sent.\n",
                     kSessionName[v]);
        return 5;
    }
    switch (result) {
        case sup::SeqResetResult::SENT:
            return r.outcome.load() == static_cast<uint32_t>(sup::SeqResetResult::DONE) ? 0 : 4;
        case sup::SeqResetResult::SESSION_UP:
            std::fprintf(stderr, "ctl: refused, session %s is up and works. A reset would give up reports that are still on "
                         "their way. If that is really meant: --force\n", kSessionName[v]);
            return 4;
        case sup::SeqResetResult::BUSY:
            std::fprintf(stderr, "ctl: refused, the venue has not answered the last reset of %s yet\n", kSessionName[v]);
            return 4;
        default:
            std::fprintf(stderr, "ctl: the gateway of %s took the request too late. Nothing was sent.\n", kSessionName[v]);
            return 5;
    }
}

// Submit one command through the mailbox; returns 0 applied, 4 refused / rejected / ignored,
// 5 timeout.
// refused_by: gets the reasons of a refusal instead of having them printed.
constexpr int kCtlNotDone = 6;  // applied, but orders are still open when the time is up

int ctl_submit(NodeControl& nc, protocol::ControlCmdType t, protocol::ControlScope scope, uint32_t target,
               int64_t value, uint64_t op, uint64_t timeout_ms, uint32_t* refused_by = nullptr) {
    if (!own_mailbox(nc, timeout_ms)) {
        return 5;
    }
    const auto release = [&] { nc.cli_owner.store(0, std::memory_order_release); };
    // A request left by a dead CLI is still answered by ctrl first.
    if (!cli_wait(timeout_ms, [&] { return nc.cli_ack_seq.load(std::memory_order_acquire) == nc.cli_req_seq.load(); })) {
        std::fprintf(stderr, "ctl: llts-ctrl is not answering\n");
        release();
        return 5;
    }
    const uint64_t seq = nc.cli_req_seq.load() + 1;
    nc.cli_req_type.store(static_cast<uint32_t>(t), std::memory_order_relaxed);
    nc.cli_req_scope.store(static_cast<uint32_t>(scope), std::memory_order_relaxed);
    nc.cli_req_target.store(target, std::memory_order_relaxed);
    nc.cli_req_value.store(value, std::memory_order_relaxed);
    nc.cli_req_operator.store(op, std::memory_order_relaxed);
    nc.cli_req_seq.store(seq, std::memory_order_release);
    if (!cli_wait(timeout_ms, [&] { return nc.cli_ack_seq.load(std::memory_order_acquire) == seq; })) {
        std::fprintf(stderr, "ctl: llts-ctrl did not take the request\n");
        release();
        return 5;
    }
    const auto ack = static_cast<sup::CliAck>(nc.cli_ack_status.load(std::memory_order_relaxed));
    const uint64_t id = nc.cli_ack_command_id.load(std::memory_order_relaxed);
    release();
    if (ack != sup::CliAck::SUBMITTED) {
        std::fprintf(stderr, "ctl: llts-ctrl refused the command\n");
        return 4;
    }
    if (!cli_wait(timeout_ms, [&] { return nc.ctrl_result_command_id.load(std::memory_order_acquire) >= id; })) {
        std::printf("command_id=0x%llx submitted; no answer from core yet\n", static_cast<unsigned long long>(id));
        return 5;
    }
    const bool mine = nc.ctrl_result_command_id.load(std::memory_order_acquire) == id;
    const auto r = static_cast<sup::CtrlResult>(nc.ctrl_result.load(std::memory_order_relaxed));
    const uint32_t mask = nc.ctrl_result_mask.load(std::memory_order_relaxed);
    if (refused_by != nullptr && mine && r == sup::CtrlResult::REJECTED) {
        *refused_by = mask;
        return 4;
    }
    const char* rs = !mine                           ? "answered (later command already decided)"
                     : r == sup::CtrlResult::APPLIED  ? "APPLIED"
                     : r == sup::CtrlResult::REJECTED ? "REJECTED"
                                                      : "IGNORED";
    std::printf("command_id=0x%llx result=%s reject_mask=0x%x trading=%s operator_hold=%u\n",
                static_cast<unsigned long long>(id), rs, mine ? mask : 0U, trading_name(nc.trading_state.load()),
                nc.operator_hold.load());
    return !mine || r == sup::CtrlResult::APPLIED ? 0 : 4;
}

// What strategy `s` still has out: orders, and credit the hardware may turn into one. In this order: core
// shows an order of the hardware before it takes back its credit.
struct StrategyLeft {
    int64_t credit;
    uint64_t orders;
};
StrategyLeft strategy_left(const NodeControl& nc, uint32_t s) {
    const bool rule = nc.hw_rule.enabled != 0 && nc.hw_rule.strategy_id == s;
    const int64_t credit = rule ? nc.hw_reserved.load(std::memory_order_acquire) : 0;
    return {credit, nc.core_strategy_live[s].load(std::memory_order_acquire)};
}

// ctl kill --strategy: APPLIED means that nothing new goes out. Done is when nothing is left at the venue.
int ctl_kill_strategy(NodeControl& nc, uint32_t s, uint64_t op, uint64_t timeout_ms) {
    if (!strategy_exists(nc, s)) {
        std::fprintf(stderr, "ctl: there is no strategy %u in this node\n", s);
        return 1;
    }
    const int rc = ctl_submit(nc, protocol::ControlCmdType::KILL_SWITCH, protocol::ControlScope::STRATEGY, s, 0, op, timeout_ms);
    if (rc != 0) {
        return rc;
    }
    if (cli_wait(timeout_ms, [&] { const StrategyLeft l = strategy_left(nc, s); return l.credit == 0 && l.orders == 0; })) {
        std::printf("strategy %u is stopped, no open orders\n", s);
        return 0;
    }
    const StrategyLeft l = strategy_left(nc, s);
    std::printf("strategy %u sends no new orders, but it is NOT DONE: %llu order(s) still open, hardware credit %lld. The node "
                "keeps canceling, see status\n", s, static_cast<unsigned long long>(l.orders), static_cast<long long>(l.credit));
    return kCtlNotDone;
}

// ctl stop: the same as SIGINT / SIGTERM to the supervisor. Waits for the end and returns what the supervisor returns.
// Does not go through ctrl and core: they may be what is broken.
int ctl_stop(NodeControl& nc, uint64_t op, uint64_t timeout_ms) {
    const auto alive = [&] { return ::kill(nc.supervisor_pid, 0) == 0 || errno != ESRCH; };
    if (nc.shutdown.load(std::memory_order_acquire) == 0) {
        nc.stop.by.store(op, std::memory_order_relaxed);
        nc.shutdown.store(1, std::memory_order_release);
    } else {
        std::printf("the node is being stopped already\n");
    }
    // The longest a stop takes by its own limits, and a little more.
    const uint64_t longest = nc.cancel_drain_ns / 1'000'000U + (nc.md_rate_steps_per_sec != 0 ? 30'000U : 2'000U) + 8'000U;
    uint32_t shown = 0;
    const auto over = [&] {
        const uint32_t p = nc.stop.phase.load(std::memory_order_acquire);
        if (p != shown && p < static_cast<uint32_t>(sup::StopPhase::DONE)) {
            shown = p;
            std::printf("%s\n", sup::kStopPhaseText[p]);
            std::fflush(stdout);
        }
        return p == static_cast<uint32_t>(sup::StopPhase::DONE);
    };
    bool there = true;
    const bool done = cli_wait(timeout_ms != 0 ? timeout_ms : longest, [&] { return over() || !(there = alive()); }) && there;
    if (!done && !over()) {
        std::fprintf(stderr, there ? "ctl: the node has not stopped yet, it goes on with it (see status)\n"
                                   : "ctl: the supervisor is gone before it had finished; the other processes cancel and leave "
                                     "on their own. Check the open orders at the venues\n");
        return 5;
    }
    const int rc = static_cast<int>(nc.stop.result.load(std::memory_order_relaxed)) - 1;
    if (rc == sup::kStopOrdersLeft) {
        const uint64_t open = nc.stop.open.load();
        std::printf("stopped, but NOT CONFIRMED: %llu order(s) may still be open at the venues%s\n", static_cast<unsigned long long>(open),
                    nc.stop.known.load() != 0 ? ":" : ". The core did not leave a list");
        for (std::size_t i = 0; i < std::min<uint64_t>(open, sup::StopReport::kListed); ++i) {
            std::printf("  %s\n", open_order_line(nc.stop.orders[i]).c_str());
        }
        if (open > sup::StopReport::kListed) {
            std::printf("  and %llu more\n", static_cast<unsigned long long>(open - sup::StopReport::kListed));
        }
    } else if (rc != 0) {
        std::printf("stopped with problems, see the output of the node\n");
    } else {
        std::printf("stopped, no open orders\n");
    }
    return rc == 0 || rc == sup::kStopOrdersLeft ? rc : 4;
}

// ctl accept-diff: the core compares with its own numbers of that moment. Fills on their way settle
// within a moment, so "still changing" is asked again until the timeout.
int ctl_accept_diff(NodeControl& nc, uint32_t venue, uint32_t instrument, int64_t diff, uint64_t op, uint64_t timeout_ms) {
    const uint64_t deadline = xproc_now_ns() + timeout_ms * 1'000'000ULL;
    uint32_t why = 0;
    for (;;) {
        why = 0;
        const int rc = ctl_submit(nc, protocol::ControlCmdType::UPDATE_PARAM, protocol::ControlScope::GLOBAL,
                                  core::accepted_diff_target(venue, instrument), diff, op, timeout_ms, &why);
        if (why == 0) {
            return rc;
        }
        if (why != sup::kDiffMoving || xproc_now_ns() > deadline) {
            break;
        }
        sleep_us(20'000);
    }
    std::fprintf(stderr, "ctl: difference %+lld NOT accepted:", static_cast<long long>(diff));
    for (const auto& t : sup::kDiffRefusedText) {
        if ((why & t.bit) != 0) {
            std::fprintf(stderr, " %s", t.text);
        }
    }
    if ((why & sup::kDiffOther) != 0) {
        const sup::PositionReport& r = nc.position_report[venue][0];
        std::fprintf(stderr, " (here %lld, venue %lld, difference %+lld)", static_cast<long long>(r.core.load()),
                     static_cast<long long>(r.venue.load()), static_cast<long long>(r.diff.load()));
    }
    std::fprintf(stderr, (why & 0xFFFFU) != 0 ? " (reject_mask=0x%x)\n" : "\n", why);
    return 4;
}

int ctl_main(int argc, char** argv) {
    if (argc < 4) {
        std::fprintf(stderr,
                     "usage: %s ctl <tag> status|stats|arm|disarm|kill|restore|reconcile VENUE|estop|oob-kill|oob-reset|stop\n"
                     "       accept-diff OUCH|FIX DIFFERENCE   (position here minus venue, see status)\n"
                     "       reset-seq FIX [--force]           (login with ResetSeqNumFlag=Y, see the manual)\n"
                     "       [--strategy N | --instrument N] [--operator N] [--timeout-ms N]\n"
                     "       kill: no new orders. With --strategy N also cancels the orders of that strategy and waits until\n"
                     "       they are gone (exit code 6: some are still open). Without it, or with --instrument N, open\n"
                     "       orders STAY at the venues: use estop to cancel all of them\n"
                     "       stop: cancel everything, confirm, compare, write the journals, end the node (as Ctrl-C does).\n"
                     "       Waits for the end. Exit code 6: orders may still be open, the node lists them\n",
                     argv[0]);
        return 1;
    }
    Names names;
    uint32_t tag = 0;
    if (!common::parse_number<uint32_t>(argv[2], tag, 0U, 0xFFFFFFU, 16)) {
        return refused("ctl", "'" + std::string(argv[2]) + "' is no tag of a node: expected a hexadecimal number up to ffffff");
    }
    names.n.set(tag);
    const std::string verb = argv[3];
    constexpr std::string_view kVerbs[] = {"status", "stats", "arm", "disarm", "kill", "restore", "reconcile", "estop", "oob-kill",
                                           "oob-reset", "stop", "accept-diff", "reset-seq"};
    if (std::find(std::begin(kVerbs), std::end(kVerbs), verb) == std::end(kVerbs)) {
        return refused("ctl", "unknown command '" + verb + "'");
    }
    // What the command is about, before the options.
    unsigned venue = sup::kNumVenues;
    int64_t diff = 0;
    int first = 4;
    if (verb == "reconcile" || verb == "accept-diff" || verb == "reset-seq") {
        const std::string v = argc > 4 ? argv[4] : "";
        for (unsigned k = 0; k < sup::kNumVenues; ++k) {
            venue = v == kSessionName[k] || (verb == "reconcile" && v == std::to_string(k)) ? k : venue;
        }
        if (venue == sup::kNumVenues) {
            return refused("ctl", verb + " '" + v + "': expected a venue, OUCH or FIX");
        }
        if (verb == "reset-seq" && venue != 1) {
            return refused("ctl", "session OUCH has no sequence numbers of its own to reset");
        }
        first = 5;
    }
    if (verb == "accept-diff") {
        const std::string_view v = argc > 5 ? argv[5] : "";
        constexpr int64_t kMost = 1'000'000'000'000'000;
        // (status prints it with its sign)
        if (v.starts_with("+-") || !common::parse_number<int64_t>(v.starts_with("+") ? v.substr(1) : v, diff, -kMost, kMost)) {
            return refused("ctl", "accept-diff '" + std::string(v) + "': expected the difference shown by status, e.g. accept-diff OUCH 17");
        }
        first = 6;
    }
    auto scope = protocol::ControlScope::GLOBAL;
    uint32_t target = verb == "reconcile" ? venue : 0U;
    uint64_t op = 1000U + static_cast<uint64_t>(::getuid());
    uint64_t timeout_ms = verb == "stop" ? 0 : 3000;  // stop: as long as it takes by its own limits
    bool force = false;
    const bool one_strategy = verb == "arm" || verb == "kill" || verb == "restore";
    const bool one_instrument = verb == "kill" || verb == "restore" || verb == "accept-diff";
    common::Args a(argc, argv, first);
    while (a.next()) {
        if ((one_strategy && a.number("--strategy", target, 0U, static_cast<uint32_t>(sup::kCoreStrategySlots - 1U))) ||
            (one_instrument && a.number("--instrument", target, sup::kInstrument, sup::kInstrument)) ||
            (verb == "reset-seq" && a.flag("--force", force)) ||
            a.number("--operator", op, 1U, ~uint64_t{0}) || a.number("--timeout-ms", timeout_ms, 1U, 86'400'000U)) {
            continue;
        }
        if (a.name() == "--strategy" || a.name() == "--instrument" || a.name() == "--force") {
            a.fail(verb + " takes no " + a.name());
        } else {
            a.unknown();
        }
    }
    if (a.given("--strategy") && a.given("--instrument")) {
        a.fail("--strategy and --instrument exclude each other");
    }
    if (!a.ok()) {
        return refused("ctl", a.error());
    }
    if (verb == "reconcile") {
        scope = protocol::ControlScope::GATEWAY;
    } else if (a.given("--strategy")) {
        scope = protocol::ControlScope::STRATEGY;
    } else if (a.given("--instrument")) {
        scope = protocol::ControlScope::INSTRUMENT;
    }
    sup::NodeControlMapping ctl;
    if (!ctl.attach(names.get(sup::kShmControl), sup::kMaxProcs)) {
        std::fprintf(stderr, "ctl: no node with tag %s\n", names.n.tag);
        return 2;
    }
    NodeControl& nc = *ctl.get();
    if (nc.magic.load(std::memory_order_acquire) != sup::kNodeMagic || nc.schema_hash != protocol::kSchemaHash) {
        std::fprintf(stderr, "ctl: SCHEMA_HASH mismatch, refusing to attach\n");
        return 2;
    }
    using T = protocol::ControlCmdType;
    if (verb == "status") {
        return ctl_status(nc);
    }
    if (verb == "stop") {
        return ctl_stop(nc, op, timeout_ms);
    }
    if (verb == "stats") {
        return ctl_stats(nc, timeout_ms);
    }
    if (verb == "arm") {
        return ctl_submit(nc, T::ARM_TRADING, scope, target, 0, op, timeout_ms);
    }
    if (verb == "disarm") {
        return ctl_submit(nc, T::DISARM_TRADING, protocol::ControlScope::GLOBAL, 0, 0, op, timeout_ms);
    }
    if (verb == "kill" && scope == protocol::ControlScope::STRATEGY) {
        return ctl_kill_strategy(nc, target, op, timeout_ms);
    }
    if (verb == "kill" || verb == "restore") {
        const int rc = ctl_submit(nc, T::KILL_SWITCH, scope, target, verb == "restore" ? 1 : 0, op, timeout_ms);
        if (verb == "kill" && rc == 0) {
            std::printf("no new orders%s. Orders already at the venues STAY OPEN and may still trade; `estop` cancels all of "
                        "them\n", scope == protocol::ControlScope::INSTRUMENT ? " for this instrument" : "");
        }
        return rc;
    }
    if (verb == "reset-seq") {
        return ctl_reset_seq(nc, venue, force, op, timeout_ms);
    }
    if (verb == "accept-diff") {
        return ctl_accept_diff(nc, venue, sup::kInstrument, diff, op, timeout_ms);
    }
    if (verb == "reconcile") {
        return ctl_submit(nc, T::RECONCILE_REQUEST, scope, target, 0, op, timeout_ms);
    }
    if (verb == "estop") {
        // Group C decision 8 (S14): emergency stop. The OOB kill closes every exit gate at once
        // (no NEW reaches a venue from here on); CANCEL_ALL through ctrl then has core disarm and
        // cancel every live order. Recovery: oob-reset, then arm.
        nc.oob_kill.store(1, std::memory_order_release);
        (void)std::setvbuf(stdout, nullptr, _IOFBF, 1U << 16U);  // a terminal that is held up does not keep CANCEL_ALL back
        std::printf("oob_kill=1\n");
        return ctl_submit(nc, T::CANCEL_ALL, protocol::ControlScope::GLOBAL, 0, 0, op, timeout_ms);
    }
    if (verb == "oob-kill") {
        // RSK-06 out-of-band path: bypasses ctrl and core and closes every ord-gw exit gate.
        nc.oob_kill.store(1, std::memory_order_release);
        std::printf("oob_kill=1\n");
        return 0;
    }
    if (verb == "oob-reset") {
        // Explicit operator reset of the sticky OOB kill: only once core is no longer ARMED, so
        // clearing it never re-opens the gate by itself.
        if (nc.trading_state.load(std::memory_order_acquire) == static_cast<uint32_t>(sup::TradingState::ARMED)) {
            std::fprintf(stderr, "ctl: disarm first (trading is ARMED)\n");
            return 4;
        }
        nc.oob_kill.store(0, std::memory_order_release);
        std::printf("oob_kill=0\n");
        return 0;
    }
    return refused("ctl", "unknown command '" + verb + "'");
}

}  // namespace

int main(int argc, char** argv) {
    // The commands that take exactly one argument, or none.
    if (argc >= 2) {
        const std::string_view command = argv[1];
        const int want = command == "replay" || command == "hw-sim" ? 3 : command == "strategies" ? 2 : argc;
        if (argc < want || (want == 3 && *argv[2] == '\0')) {
            return refused(argv[1], command == "replay" ? "which capture? expected <run-dir>/capture-<boot-epoch>"
                                                        : "expected the prefix of the shared memory");
        }
        if (argc > want) {
            return refused(argv[1], "unexpected argument '" + std::string(argv[want]) + "'");
        }
    }
    if (argc >= 3 && std::strcmp(argv[1], "hw-sim") == 0) {
        // Phase 5 Stage B: the HAL device fast path in its own process, attached to the SHM
        // segments created by the host-side ShmDevice.
        static llts::hal::ShmDeviceServer server;
        common::ProcessIdentity owner{};
        if (!exit_with(owner)) {
            return 1;
        }
        if (owner.pid != 0) {
            std::thread([owner, prefix = argv[2]] {
                while (owner.running()) {
                    sleep_us(static_cast<unsigned>(kExitWithPollNs / 1000U));
                }
                llts::hal::ShmDeviceNames n;
                n.set(prefix);
                for (const char* name : {n.status, n.cmd, n.tx, n.audit}) {
                    ipc::ShmRegion::unlink(name);
                }
                ::_exit(1);
            }).detach();
        }
        return server.run(argv[2]);
    }
    if (argc >= 2 && std::strcmp(argv[1], "supervisor") == 0) {
        return supervisor_main(argc, argv);
    }
    if (argc >= 2 && std::strcmp(argv[1], "strategies") == 0) {
        for (const auto& e : node_registry::kNodeStrategies) {
            std::printf("%-24.*s %s%.*s\n", static_cast<int>(e.name.size()), e.name.data(),
                        e.main == nullptr ? "[built-in] " : "", static_cast<int>(e.summary.size()), e.summary.data());
        }
        return 0;
    }
    if (argc >= 3 && std::strcmp(argv[1], "replay") == 0) {
        // Offline deterministic replay of one capture directory (<run-dir>/capture-<epoch>).
        const auto r = llts::capture::replay_capture(argv[2]);
        llts::capture::print(r);
        switch (r.status) {
            case llts::capture::ReplayStatus::OK: return 0;
            case llts::capture::ReplayStatus::GAP: return 3;
            case llts::capture::ReplayStatus::INCOMPLETE: return 4;
            default: return 2;
        }
    }
    if (argc >= 2 && std::strcmp(argv[1], "ctl") == 0) {
        return ctl_main(argc, argv);
    }
    if (argc == 5 && std::strcmp(argv[1], "worker") == 0) {
        std::size_t slot = 0;
        if (!common::parse_number<std::size_t>(argv[2], slot, 0U, sup::kNumSlots - 1U)) {
            return refused("worker", "'" + std::string(argv[2]) + "' is no slot");
        }
        return worker_main(slot, argv[3], argv[4]);
    }
    std::fprintf(stderr,
                 "usage:\n  %s supervisor [--run-dir DIR] [--tag HEX] [--duration-ms N] [--spin] [--chaos] [--split-gateway-rx]\n"
                 "              [--md-rate STEPS_PER_SEC] [--quote-interval-us N] [--kill-drill N]\n"
                 "              [--md-min-messages N] [--md-min-samples N]\n"
                 "              [--strategy-kill-drill K] [--strategy-leash-ms MS]\n"
                 "              [--jtp-slots N] [--journal-delay-us N] [--journal-stall-ms N]\n"
                 "              [--journal-stall-at-ms T] [--journal-flood N] [--snapshot-every N] [--hw-rule SPEC] [--hw-wd-us N]\n"
                 "              [--reject-breaker N] [--refused-cancel-wait-ms N] [--max-order-age-us N] [--pause-limit-ms N] [--ouch-silence-ms N] [--strategy-rate [SID=]N[:BURST]]... [--max-loss-ticks N] [--replay]\n"
                 "              [--account-rate N] [--venue-rate N] [--cancel-reserve PCT] [--rate-window-us N] [--cancel-drain-ms N]\n"
                 "              [--strategy SID=NAME]...\n"
                 "  %s strategies\n"
                 "  %s replay <run-dir>/capture-<boot-epoch>\n"
                 "  %s hw-sim <shm-prefix>\n"
                 "  %s ctl <tag> status|stats|arm|disarm|kill|restore|reconcile VENUE|estop|oob-kill|oob-reset|stop [opts]\n",
                 argv[0], argv[0], argv[0], argv[0], argv[0]);
    return 1;
}
