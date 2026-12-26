#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>

#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>

#include "llts/common/clock.hpp"
#include "llts/common/platform.hpp"
#include "llts/common/time_near.hpp"
#include "llts/exec/fix_session.hpp"
#include "llts/exec/session_relogin.hpp"
#include "llts/ipc/shm_region.hpp"
#include "llts/ha/ha_fencing.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/risk/rate_window.hpp"
#include "llts/supervisor/position_check.hpp"

namespace llts::sup {

// ---------------------------------------------------------------------------------------------
// Cross-process clock: raw generic-timer ticks scaled by a constant derived only from the
// counter frequency, so every process maps the same tick to the same nanosecond (no per-process
// calibration offset). On Apple M3 cntfrq = 1 GHz, so this is the identity (41.67 ns update
// granularity).
// ---------------------------------------------------------------------------------------------
[[nodiscard]] inline uint64_t xproc_now_ns() noexcept {
#if defined(__aarch64__)
    static const uint64_t mult = [] {
        uint64_t f = 0;
        asm volatile("mrs %0, cntfrq_el0" : "=r"(f));
        if (f == 0) {
            f = 24'000'000ULL;
        }
        return static_cast<uint64_t>((static_cast<unsigned __int128>(1'000'000'000ULL) << 32) / f);
    }();
    const uint64_t t = common::HardwareClock::read_ticks();
    return static_cast<uint64_t>((static_cast<unsigned __int128>(t) * mult) >> 32);
#else
    return common::HardwareClock::monotonic_ns();
#endif
}

enum class Role : uint8_t {
    JOURNALD = 0,
    TELEMETRYD = 1,
    CTRL = 2,
    EXCHANGE_SIM = 3,
    MD_GW = 4,
    ORD_GW = 5,
    CORE = 6,
    STRATEGY = 7,
    HW_SIM = 8,  // HAL-01 (Group C decision 6): the hardware fast path device (HalDeviceModel)
};

[[nodiscard]] inline const char* role_name(Role r) noexcept {
    switch (r) {
        case Role::JOURNALD:
            return "journald";
        case Role::TELEMETRYD:
            return "telemetryd";
        case Role::CTRL:
            return "ctrl";
        case Role::EXCHANGE_SIM:
            return "exchange-sim";
        case Role::MD_GW:
            return "md-gw";
        case Role::ORD_GW:
            return "ord-gw";
        case Role::CORE:
            return "core";
        case Role::STRATEGY:
            return "strategy";
        case Role::HW_SIM:
            return "hw-sim";
    }
    return "?";
}

enum class ProcState : uint32_t {
    DOWN = 0,
    STARTING = 1,
    READY = 2,
    FAULTED = 3,
};

enum class TradingState : uint32_t {
    LOCKED = 0,
    ARMED = 1,
    CANCEL_ONLY = 2,
};

// Group C decision 7: answers on the operator CLI path.
enum class CliAck : uint32_t {
    NONE = 0,
    SUBMITTED = 1,  // ctrl pushed the authorized command into cc
    REFUSED = 2,    // ctrl does not forward this command type
};
enum class CtrlResult : uint32_t {
    NONE = 0,
    APPLIED = 1,   // CONTROL_APPLIED written to the WAL and executed
    IGNORED = 2,   // CONTROL_IGNORED (unsupported target or not journaled)
    REJECTED = 3,  // ARM / restore refused by CoreArmAuthority (see ctrl_result_mask)
};

inline constexpr std::size_t kMaxProcs = 16;
inline constexpr std::size_t kNumStrategies = 2;  // strategy processes (intent / fill ring pairs)
// Group C (RSK-08): one strategy process may host a StrategyGroup of up to kMaxGroupMembers
// strategies; member i of process p trades as core strategy id p + i * kNumStrategies.
inline constexpr std::size_t kMaxGroupMembers = 2;
inline constexpr std::size_t kCoreStrategySlots = kNumStrategies * kMaxGroupMembers;
inline constexpr std::size_t kNumVenues = 2;
inline constexpr uint32_t kInstrument = 1;
inline constexpr std::size_t kStrategyNameLen = 32;

// Fixed process table layout.
inline constexpr std::size_t kSlotJournald = 0;
inline constexpr std::size_t kSlotTelemetryd = 1;
inline constexpr std::size_t kSlotCtrl = 2;
inline constexpr std::size_t kSlotExchangeSim = 3;
inline constexpr std::size_t kSlotMdGw = 4;
inline constexpr std::size_t kSlotOrdGw0 = 5;  // OUCH venue
inline constexpr std::size_t kSlotOrdGw1 = 6;  // FIX venue
inline constexpr std::size_t kSlotCore = 7;
inline constexpr std::size_t kSlotStrategy0 = 8;
// SUP-04 (Group C decision 5): the hot-standby core. Either core slot may hold the primary
// (NodeControl::ha_primary_slot); core statistics are always published on kSlotCore's page.
inline constexpr std::size_t kSlotCoreStandby = kSlotStrategy0 + kNumStrategies;
// HAL-01 (Group C decision 6): the hardware fast path (hw-sim) under the supervisor.
inline constexpr std::size_t kSlotHwSim = kSlotCoreStandby + 1;
inline constexpr std::size_t kNumSlots = kSlotHwSim + 1;

struct SlotSpec {
    Role role;
    uint8_t instance;
};

inline constexpr SlotSpec kSlotSpecs[kNumSlots] = {
    {Role::JOURNALD, 0}, {Role::TELEMETRYD, 0}, {Role::CTRL, 0},  {Role::EXCHANGE_SIM, 0}, {Role::MD_GW, 0},
    {Role::ORD_GW, 0},   {Role::ORD_GW, 1},     {Role::CORE, 0},  {Role::STRATEGY, 0},     {Role::STRATEGY, 1},
    {Role::CORE, 1},     {Role::HW_SIM, 0},
};

// Role-specific counters exported through ProcSlot::stat[]
namespace stat {
// md-gw
inline constexpr std::size_t kMdForwarded = 0;
inline constexpr std::size_t kMdGapsFilled = 1;
inline constexpr std::size_t kMdGapsDeclared = 2;
inline constexpr std::size_t kMdSnapshotsApplied = 3;
inline constexpr std::size_t kMdPublished = 4;
inline constexpr std::size_t kMdLineAWins = 5;
inline constexpr std::size_t kMdLineBWins = 6;
// ord-gw
inline constexpr std::size_t kGwOrdersSent = 0;
inline constexpr std::size_t kGwCancelsSent = 1;
inline constexpr std::size_t kGwRejectedLocked = 2;
inline constexpr std::size_t kGwDupRejected = 3;
inline constexpr std::size_t kGwT2tP50 = 4;
inline constexpr std::size_t kGwT2tP99 = 5;
inline constexpr std::size_t kGwT2tP999 = 6;
inline constexpr std::size_t kGwLogons = 7;
// core
inline constexpr std::size_t kCoreAccepted = 0;
inline constexpr std::size_t kCoreRejected = 1;
inline constexpr std::size_t kCoreStpRejects = 2;
inline constexpr std::size_t kCoreMassCanceled = 3;
inline constexpr std::size_t kCoreLiveOrders = 4;
inline constexpr std::size_t kCoreReplayed = 5;
inline constexpr std::size_t kCoreReconGhosts = 6;
inline constexpr std::size_t kCoreReconOrphans = 7;
// strategy
inline constexpr std::size_t kStratIntents = 0;
inline constexpr std::size_t kStratSnapshots = 1;
inline constexpr std::size_t kStratReports = 2;
inline constexpr std::size_t kStratLive = 3;
// only strategies whose host holds actions back (strategy/order_queue.hpp)
inline constexpr std::size_t kStratQueued = 4;    // had to wait
inline constexpr std::size_t kStratReleased = 5;  // sent after waiting
inline constexpr std::size_t kStratPurged = 6;    // dropped: trading stopped, the core changed, a session dropped
inline constexpr std::size_t kStratBounced = 7;   // came back from the core, over its rate limit
// exchange-sim
inline constexpr std::size_t kSimMdPackets = 0;
inline constexpr std::size_t kSimDropA = 1;
inline constexpr std::size_t kSimDropB = 2;
inline constexpr std::size_t kSimDropBoth = 3;
inline constexpr std::size_t kSimSnapshotsServed = 4;
// journald
inline constexpr std::size_t kJrnRecords = 0;
}  // namespace stat

// ARC-06: every ProcSlot sits on its own 16 KiB page (the Apple Silicon VM page; a multiple of
// the 4 KiB page elsewhere). A strategy maps the whole NodeControl read-only and then re-maps
// only its own ProcSlot page read-write, so it can heartbeat / publish its counters but cannot
// write trading_state, oob_kill, arm_request, shutdown or any other process's slot.
inline constexpr std::size_t kProcSlotPage = 16384;

struct alignas(kProcSlotPage) ProcSlot {
    std::atomic<int32_t> pid{0};
    std::atomic<uint32_t> state{0};
    std::atomic<uint64_t> heartbeat_ns{0};
    std::atomic<uint32_t> restarts{0};
    std::atomic<uint32_t> generation{0};
    std::atomic<uint64_t> ready_ns{0};
    std::atomic<uint64_t> started_ns{0};
    std::atomic<uint64_t> stat[8]{};
    std::atomic<uint32_t> alloc_guard_armed{0};  // ARC-04: 1 once hot-path AllocationGuard armed
    std::atomic<uint32_t> mlock_ok{0};           // ARC-04: 1 if best-effort mlockall succeeded
    std::atomic<uint64_t> hot_allocs{0};         // ARC-04: operator new count observed while armed
    // Strategy with a queue: NEW and REPLACE waiting in its host now. Written only by the process, up to
    // 1 ms old, 0 when it starts. A dead process's value stays until the next one starts: look at `state`.
    std::atomic<uint64_t> orders_waiting{0};
    std::atomic<uint64_t> orders_waiting_ns{0};  // heartbeat_ns of the pass that counted them: equal = still exact
    // Strategy group: bit i = its own watchdog has shut member i up. 0 when the process starts.
    std::atomic<uint32_t> members_muted{0};
    // How often this process (md-gw, core, strategy) stood still for pause_limit_ns or longer, since boot.
    std::atomic<uint64_t> pauses{0};
    std::atomic<uint64_t> pause_last_ns{0}, pause_max_ns{0};  // how long
    std::atomic<uint64_t> lines_dropped{0};  // of its output, because nobody read it. Goes on after a restart
};
static_assert(sizeof(ProcSlot) == kProcSlotPage);

// Default of --pause-limit-ms: longer than any pause of these loops on a busy machine (longest measured 182 ms, and
// 125 ms next to a load like that of the regression), well below the 300 ms that must be caught.
inline constexpr uint64_t kPauseLimitNs = 200'000'000ULL;
inline constexpr uint64_t kPauseLimitMinNs = 20'000'000ULL;

// Why the core opens nothing until it has read market data received later on (NodeControl::md_wait).
enum class MdWait : uint32_t {
    NONE = 0,
    BOOK = 1,         // md-gw says its book is not valid (md_feed.down), or this core has just started
    CORE_PAUSED = 2,  // the core stood still
    MD_GW_SILENT = 3, // md-gw gives no heartbeat
};
inline constexpr const char* kMdWaitText[] = {"no", "for a valid book", "the core was paused", "md-gw does not run"};

enum class GwCancel : uint8_t { NONE = 0, WAITING = 1, SENT = 2 };

// Order view kept by each ord-gw in SHM so that it survives an ord-gw restart.
struct GwOrderEntry {
    uint64_t clord{0};
    int64_t price{0};
    int64_t qty{0};
    int64_t leaves{0};
    uint32_t instrument{0};
    uint8_t side{0};
    uint8_t status{0};  // protocol::OrderStatus
    uint8_t strategy{0};
    uint8_t used{0};
    uint64_t repl{0};  // RSK-10: successor id of a replace in flight (0 = none)
    // Message limits (gw_send_gate.hpp): a cancel waiting for a permit is remembered here, so it
    // outlives the gateway process. cancel_seq = its place in line.
    GwCancel cancel{GwCancel::NONE};
    uint32_t cancel_seq{0};
    uint64_t cancel_ns{0};  // when the core decided it
};

inline constexpr std::size_t kGwOrderCap = 1U << 15;

struct GwOrderView {
    GwOrderEntry e[kGwOrderCap];

    [[nodiscard]] static std::size_t h(uint64_t k) noexcept {
        k ^= k >> 31;
        k *= 0x9E3779B97F4A7C15ULL;
        return static_cast<std::size_t>(k >> 40) & (kGwOrderCap - 1U);
    }
    GwOrderEntry* find(uint64_t clord) noexcept {
        std::size_t i = h(clord);
        for (std::size_t n = 0; n < kGwOrderCap; ++n) {
            GwOrderEntry& x = e[i];
            if (x.used == 0) {
                return nullptr;
            }
            if (x.clord == clord) {
                return &x;
            }
            i = (i + 1U) & (kGwOrderCap - 1U);
        }
        return nullptr;
    }
    // Phase 4: backward-shift deletion (no tombstones) so long soak runs can retire terminal
    // orders. Returns true if `clord` was present.
    bool erase(uint64_t clord) noexcept {
        constexpr std::size_t kMask = kGwOrderCap - 1U;
        std::size_t i = h(clord);
        for (std::size_t n = 0; n < kGwOrderCap; ++n) {
            if (e[i].used == 0) {
                return false;
            }
            if (e[i].clord == clord) {
                std::size_t hole = i;
                e[hole] = GwOrderEntry{};  // clear immediately so erase terminates even when 100% full
                std::size_t cur = (hole + 1U) & kMask;
                while (e[cur].used != 0) {
                    const std::size_t home = h(e[cur].clord);
                    if (((cur - home) & kMask) >= ((cur - hole) & kMask)) {
                        e[hole] = e[cur];
                        hole = cur;
                        e[hole] = GwOrderEntry{};
                    }
                    cur = (cur + 1U) & kMask;
                }
                return true;
            }
            i = (i + 1U) & kMask;
        }
        return false;
    }

    GwOrderEntry* insert(uint64_t clord) noexcept {
        std::size_t i = h(clord);
        for (std::size_t n = 0; n < kGwOrderCap; ++n) {
            GwOrderEntry& x = e[i];
            if (x.used == 0) {
                x.used = 1;
                x.clord = clord;
                return &x;
            }
            if (x.clord == clord) {
                return &x;
            }
            i = (i + 1U) & (kGwOrderCap - 1U);
        }
        return nullptr;
    }
};

[[nodiscard]] constexpr bool gw_terminal(uint8_t status) noexcept {
    const auto st = static_cast<protocol::OrderStatus>(status);
    return st == protocol::OrderStatus::FILLED || st == protocol::OrderStatus::CANCELED ||
           st == protocol::OrderStatus::REJECTED;
}

// ord-gw admission of one NEW order against its SHM order view (GW-02). The view is what
// duplicate detection, reconciliation and retirement see, so an order that cannot be recorded
// there is never sent: it is rejected back to core instead.
enum class GwAdmit : uint8_t {
    SEND = 0,
    REJECT_DUPLICATE = 1,  // ClOrdID already in the view
    REJECT_LOCKED = 2,     // exit gate closed (cancel-only)
    REJECT_CAPACITY = 3,   // view full: cannot be tracked -> not sent
    REJECT_UNKNOWN = 4,    // REPLACE of an order the view does not hold live (or already changing)
    REJECT_TOO_OLD = 5,    // decided too long ago (left in the ring over a disconnect)
    HANDLED = 6,           // REPLACE this gateway already sent, read again after a crash: say nothing
};

// header.ts_ns is the event the strategy decided on (md-gw receive time, or the timer).
// A NEW / REPLACE older than `max_age_ns` is not sent: the ring is not read while the session is
// down or reconciling, or while no ord-gw runs, and the price belongs to a market that is gone.
// No timestamp counts as too old, and so does one further ahead than that: strategies write it themselves.
// 0 = check off. Cancels are never subject to it.
[[nodiscard]] constexpr bool gw_fresh(uint64_t ts_ns, uint64_t now_ns, uint64_t max_age_ns) noexcept {
    return max_age_ns == 0 || common::time_near(ts_ns, now_ns, max_age_ns);
}

// Default for the check above: shorter than the shortest disconnect drill (30 ms), so whatever a
// drop left behind is refused, and above what trading normally shows (12 s on an 8-core Mac, no
// limit: oldest of 57k orders 0.9 ms; with --spin, more busy processes than cores, 20.4 ms).
inline constexpr uint64_t kGwMaxOrderAgeNs = 20'000'000ULL;

[[nodiscard]] inline GwAdmit gw_admit_new(GwOrderView& view, const protocol::OrderIntent& o, bool gate_open,
                                          bool fresh = true) noexcept {
    if (view.find(o.client_order_id) != nullptr) {
        return GwAdmit::REJECT_DUPLICATE;
    }
    GwOrderEntry* e = view.insert(o.client_order_id);
    if (!gate_open || !fresh) {
        if (e != nullptr) {
            *e = GwOrderEntry{o.client_order_id, o.price_ticks, o.qty, 0, o.instrument_id, o.side,
                              static_cast<uint8_t>(protocol::OrderStatus::REJECTED), o.strategy_id, 1};
        }
        return gate_open ? GwAdmit::REJECT_TOO_OLD : GwAdmit::REJECT_LOCKED;
    }
    if (e == nullptr) {
        return GwAdmit::REJECT_CAPACITY;
    }
    *e = GwOrderEntry{o.client_order_id, o.price_ticks, o.qty, o.qty, o.instrument_id, o.side,
                      static_cast<uint8_t>(protocol::OrderStatus::PENDING_NEW), o.strategy_id, 1};
    return GwAdmit::SEND;
}

// ord-gw admission of one REPLACE (orig -> successor). The successor is recorded in the view
// (status PENDING_REPLACE, leaves 0) before anything is sent, so duplicate detection and
// reconciliation see it; the original remembers it in `repl`. A refusal is answered with
// CANCEL_REJECTED on the original (the canonical refused replace).
[[nodiscard]] inline GwAdmit gw_admit_replace(GwOrderView& view, const protocol::OrderIntent& o, bool gate_open,
                                              bool fresh = true) noexcept {
    // An id is used once, so the successor is in the view only if this intent was sent before. The venue
    // may have replaced the order: a refusal now would be taken for its answer. So this comes before every
    // reason to refuse, `fresh` included (false until core has reconciled the restarted gateway's session).
    if (view.find(o.client_order_id) != nullptr) {
        return GwAdmit::HANDLED;
    }
    GwOrderEntry* orig = view.find(o.orig_client_order_id);
    if (orig != nullptr && orig->repl != 0) {
        // A venue may refuse a replace under the successor's id, which does not name the original:
        // a successor that is dead (or already retired) is no longer in flight.
        if (const GwOrderEntry* s = view.find(orig->repl); s == nullptr || gw_terminal(s->status)) {
            orig->repl = 0;
        }
    }
    const auto st = orig != nullptr ? static_cast<protocol::OrderStatus>(orig->status) : protocol::OrderStatus::NONE;
    if (orig == nullptr || orig->repl != 0 || st == protocol::OrderStatus::FILLED ||
        st == protocol::OrderStatus::CANCELED || st == protocol::OrderStatus::REJECTED) {
        return GwAdmit::REJECT_UNKNOWN;
    }
    if (!gate_open) {
        return GwAdmit::REJECT_LOCKED;
    }
    if (!fresh) {
        return GwAdmit::REJECT_TOO_OLD;
    }
    const GwOrderEntry base = *orig;  // insert may not move entries, but copy before writing
    GwOrderEntry* e = view.insert(o.client_order_id);
    if (e == nullptr) {
        return GwAdmit::REJECT_CAPACITY;
    }
    *e = GwOrderEntry{o.client_order_id, o.price_ticks, o.qty, 0, base.instrument, base.side,
                      static_cast<uint8_t>(protocol::OrderStatus::PENDING_REPLACE), base.strategy, 1, 0};
    if (GwOrderEntry* again = view.find(o.orig_client_order_id); again != nullptr) {
        again->repl = o.client_order_id;
    }
    return GwAdmit::SEND;
}

// RSK-10: the successor of a replace that will never happen leaves the view.
template <typename OnTerminal>
void gw_drop_successor(GwOrderView& view, GwOrderEntry& orig, OnTerminal&& on_terminal) noexcept {
    if (orig.repl == 0) {
        return;
    }
    if (GwOrderEntry* s = view.find(orig.repl); s != nullptr && !gw_terminal(s->status)) {
        s->status = static_cast<uint8_t>(protocol::OrderStatus::REJECTED);
        s->leaves = 0;
        on_terminal(s->clord);
    }
    orig.repl = 0;
}

// ord-gw: one venue report applied to the order view. `on_terminal(clord)` is called for every
// entry that became terminal (it is retired later).
template <typename OnTerminal>
void gw_apply_report(GwOrderView& view, const protocol::ExecutionReport& r, OnTerminal&& on_terminal) noexcept {
    GwOrderEntry* e = view.find(r.client_order_id);
    if (e == nullptr) {
        return;
    }
    const bool was_terminal = gw_terminal(e->status);
    auto type = static_cast<protocol::ExecType>(r.exec_type);
    if (type == protocol::ExecType::CANCEL_REJECTED &&
        e->status == static_cast<uint8_t>(protocol::OrderStatus::PENDING_REPLACE)) {
        type = protocol::ExecType::REJECTED;  // the replace refused under the successor's id: it never existed
    }
    switch (type) {
        case protocol::ExecType::REPLACED:
            // keyed by the original; exec_id = successor, which now carries the order
            if (GwOrderEntry* s = view.find(r.exec_id); s != nullptr) {
                s->price = r.last_price_ticks;
                s->qty = r.last_qty;
                s->leaves = r.leaves_qty;
                s->status = static_cast<uint8_t>(r.leaves_qty > 0 ? protocol::OrderStatus::WORKING
                                                                  : protocol::OrderStatus::FILLED);
                if (r.leaves_qty <= 0) {
                    on_terminal(s->clord);
                }
            }
            e->repl = 0;
            e->leaves = 0;
            e->status = static_cast<uint8_t>(protocol::OrderStatus::CANCELED);
            break;
        case protocol::ExecType::CANCEL_REJECTED:
            gw_drop_successor(view, *e, on_terminal);  // a refused replace (or cancel): the original keeps working
            break;
        case protocol::ExecType::NEW_ACK:
            if (e->status == static_cast<uint8_t>(protocol::OrderStatus::PENDING_NEW)) {
                e->status = static_cast<uint8_t>(protocol::OrderStatus::WORKING);
            }
            break;
        case protocol::ExecType::PARTIAL_FILL:
            e->leaves = r.leaves_qty;
            e->status = static_cast<uint8_t>(protocol::OrderStatus::PARTIALLY_FILLED);
            break;
        case protocol::ExecType::FILL:
            e->leaves = 0;
            e->status = static_cast<uint8_t>(protocol::OrderStatus::FILLED);
            break;
        case protocol::ExecType::CANCELED:
        case protocol::ExecType::EXPIRED:
            e->leaves = 0;
            e->status = static_cast<uint8_t>(protocol::OrderStatus::CANCELED);
            break;
        case protocol::ExecType::REJECTED:
            if (r.reject_reason == static_cast<uint8_t>(protocol::RejectReason::DUPLICATE_ORDER) &&
                e->status != static_cast<uint8_t>(protocol::OrderStatus::PENDING_REPLACE)) {
                break;  // a second NEW was refused, not the order that already has the id (see TradingCore::report)
            }
            e->leaves = 0;
            e->status = static_cast<uint8_t>(protocol::OrderStatus::REJECTED);
            break;
        default:
            break;
    }
    if (gw_terminal(e->status)) {
        gw_drop_successor(view, *e, on_terminal);
    }
    if (!was_terminal && gw_terminal(e->status)) {
        on_terminal(r.client_order_id);
    }
}

inline constexpr uint64_t kNodeMagic = 0x4C4C54534E4F4445ULL;  // "LLTSNODE"

// ctl reset-seq: an operator starts the sequence numbers of a FIX session over. ctl writes the request
// (holding cli_owner), the gateway answers; it never does this by itself.
enum class SeqResetResult : uint32_t {
    NONE = 0,
    SENT = 1,        // the Logon is out; the session is down until it is answered
    DONE = 2,
    FAILED = 3,      // SeqReset::reason tells why; the session stays down
    SESSION_UP = 4,  // refused: the session works (unless forced)
    BUSY = 5,        // refused: another reset is not answered yet
    EXPIRED = 6,     // the gateway was not running when it was asked for
};
struct SeqReset {
    static constexpr uint64_t kMaxAgeNs = 2'000'000'000ULL;
    std::atomic<uint64_t> request{0};
    std::atomic<uint64_t> asked_ns{0};
    std::atomic<uint64_t> operator_id{0};
    std::atomic<uint32_t> force{0};
    // The gateway:
    std::atomic<uint64_t> taken{0};   // the request it has decided on
    std::atomic<uint32_t> result{0};  // SeqResetResult: SENT or why not
    // The last one that was sent: SENT, DONE or FAILED (exec::SessionDown), operator, time (UTC, s), numbers.
    std::atomic<uint32_t> outcome{0};
    std::atomic<uint32_t> reason{0};
    std::atomic<uint64_t> by{0};
    std::atomic<uint64_t> at_utc{0};
    std::atomic<uint64_t> old_out{0}, old_in{0};
    std::atomic<uint64_t> new_out{0}, new_in{0};
    std::atomic<uint64_t> finished{0};  // DONE or FAILED so far
};

// One order session as its ord-gw sees it, for `ctl <tag> status` and the supervisor's log.
struct GwSession {
    std::atomic<uint32_t> down_reason{0};   // exec::SessionDown, 0 while the session is up
    std::atomic<uint32_t> unreconciled{0};  // 1: new orders are refused until core has reconciled this session
    std::atomic<uint64_t> since_ns{0};      // up / down since
    std::atomic<uint64_t> logons{0};        // logins sent since the node started
    std::atomic<uint64_t> logons_at_loss{0};
    std::atomic<uint64_t> last_rx_ns{0};    // last message from the venue
    SeqReset reset{};
};

// The market data feed as md-gw sees it, for `ctl <tag> status` and the supervisor's log.
struct MdFeed {
    std::atomic<uint32_t> down{1};           // capture::MarketDown, 0 while the book is valid
    std::atomic<uint64_t> since_ns{0};       // valid / not valid since
    std::atomic<uint64_t> last_new_ns{0};    // last new message, or heartbeat that says nothing is missing
    std::atomic<uint64_t> last_rx_ns[2]{};   // last packet per line, also a repeated one
    std::atomic<uint32_t> line_other[2]{};   // 1: the line sends another session or numbering, not used
    std::atomic<uint64_t> other_packets{0};  // dropped for that reason
    std::atomic<uint64_t> restarts{0};       // times the feed started over, since the node started
    std::atomic<uint32_t> restart_reason{0};  // md::FeedRestart
    std::atomic<uint64_t> restart_ns{0};
    std::atomic<uint64_t> session{0};        // hash of the MoldUDP64 session, set before md_synced
    std::atomic<uint64_t> numbering{0};      // `restarts` the valid book belongs to, set with `session`
    std::atomic<uint64_t> unsynced_ns{0};    // when md_synced became 0
};

// Why a strategy id does not trade (NodeControl::core_strategy_stop). Its orders are canceled whatever the reason.
enum StrategyStop : uint32_t {
    kStrategyDown = 1U << 0,    // its process crashed or hung and is not back yet
    kStrategyLimit = 1U << 1,   // the loss limit or the reject breaker killed it: until `ctl arm --strategy`
    kStrategyHalted = 1U << 2,  // `ctl kill --strategy`: until `ctl restore --strategy`
};
inline constexpr unsigned kStrategyStops = 3;
inline constexpr const char* kStrategyStopText[kStrategyStops] = {"process down", "limit", "operator"};

// Why the core keeps the hardware rule off the device (bits). Any one is enough.
enum HwStop : uint32_t {
    kHwStopMarketData = 1U << 0,   // the book is not valid: as for a new order of a strategy
    kHwStopLocked = 1U << 1,       // TRADING is not ARMED
    kHwStopOobKill = 1U << 2,
    kHwStopCancelOnly = 1U << 3,   // journal back-pressure or fault
    kHwStopKilled = 1U << 4,       // the rule's strategy (loss limit, rejects, operator), its account or instrument
    kHwStopReconciling = 1U << 5,
    kHwStopShutdown = 1U << 6,
    kHwStopStrategyDown = 1U << 7,  // the process of the rule's strategy crashed or hangs, and is not back to work yet
};
inline constexpr unsigned kHwStops = 8;
inline constexpr const char* kHwStopText[kHwStops] = {"market data", "trading locked", "oob kill", "cancel only",
                                                      "killed",      "reconciling",    "shutdown", "strategy down"};

// How exchange-sim's market data starts over after a restart (bits).
enum SimMdRestart : uint32_t {
    kSimMdNewSession = 1U,  // another MoldUDP64 session; else the same one from sequence 1
    kSimMdLineBLate = 2U,   // line B says nothing for its first second
    kSimMdLineBOld = 4U,    // line B goes on with the heartbeats of the old feed and nothing else
};

// What exchange-sim still knows of its FIX session after a restart (its orders and trades are gone).
enum class SimFixRestart : uint32_t {
    LOST = 0,      // nothing, and it does not say so: MsgSeqNum 1 again
    RESET = 1,     // nothing; it waits for a Logon and answers it with ResetSeqNumFlag=Y
    KEPT_OUT = 2,  // its own numbers, but not what it had received
};

// A normal stop, step by step: Supervisor::stop_node().
enum class StopPhase : uint32_t { NONE = 0, CANCEL = 1, MARKET = 2, COMPARE = 3, PROCESSES = 4, DONE = 5 };
inline constexpr const char* kStopPhaseText[] = {"not stopping", "canceling all orders", "reading the market data to its end",
                                                 "comparing the positions", "writing the journals, ending the processes", "done"};
inline constexpr int kStopOrdersLeft = 6;  // exit code: orders may still be open at the venues

struct StopReport {
    static constexpr std::size_t kListed = 32;
    struct Order {
        uint64_t clord;
        int64_t price, leaves;
        uint16_t strategy;
        uint8_t venue, side, state;  // state: core::CoreOrderState
    };
    std::atomic<uint64_t> by{0};     // operator of `ctl stop`; 0: a signal or the end of --duration-ms
    std::atomic<uint32_t> phase{0};  // StopPhase
    std::atomic<uint32_t> result{0};  // 1 + the exit code of the supervisor, with phase DONE
    // core: it admits no order any more, and its published number of live orders is from after that.
    std::atomic<uint32_t> core_quiet{0};
    // core, when it leaves: what it still had open. `known`: it got there.
    std::atomic<uint64_t> open{0};
    std::atomic<uint32_t> known{0};
    Order orders[kListed]{};
};

struct NodeControl {
    std::atomic<uint64_t> magic{0};
    uint64_t schema_hash{0};
    uint64_t boot_epoch{0};
    int32_t supervisor_pid{0};
    uint32_t spin_mode{0};
    uint32_t split_gateway_rx{0};  // immutable after Stage 0
    // SUP-01(1): supervisor liveness heartbeat & leash; workers self-LOCK and exit if supervisor dies/hangs.
    std::atomic<uint64_t> supervisor_heartbeat_ns{0};
    uint64_t supervisor_leash_ns{2'000'000'000ULL};
    std::atomic<uint64_t> supervisor_dead_detected{0};
    // --pause-limit-ms: a loop of md-gw, core or a strategy that did not run for this long takes the market data
    // it has for old. 0 = off.
    uint64_t pause_limit_ns{kPauseLimitNs};
    std::atomic<uint32_t> md_wait{0};        // MdWait
    std::atomic<uint64_t> md_waits[4]{};     // times each began, by MdWait
    std::atomic<uint64_t> old_intents{0};    // openings decided before such a pause, or too long ago: refused
    // Fault injection (make_fault_pause): that process sleeps once, between reading the supervisor's
    // heartbeat and reading the time.
    std::atomic<uint64_t> fault_pause{0};
    // Group C decision 4: orphan shutdown. The first writable worker to see the supervisor gone
    // latches it; core, ord-gw, journald and the exchange simulator then drain in order
    // (cancel everything -> reports in -> journal durable) before exiting. No reattach.
    std::atomic<uint32_t> orphan_shutdown{0};
    std::atomic<uint64_t> orphan_shutdown_ns{0};
    std::atomic<uint64_t> orphan_core_live_at_exit{~0ULL};  // core live orders when it left
    std::atomic<uint32_t> orphan_core_flat{0};              // 1: core left with no live order
    std::atomic<uint32_t> orphan_role_exited[kNumSlots]{};
    // SUP-04 HA (Group C decision 5): hot-standby core with epoch fencing, journald replication
    // and snapshots. `ha` is the fencing block (epoch CAS, primary heartbeat).
    ha::HaControlBlock ha{};
    std::atomic<uint32_t> ha_primary_slot{static_cast<uint32_t>(kSlotCore)};
    std::atomic<int32_t> ha_primary_pid{0};          // pid of the bound primary core
    std::atomic<int32_t> ha_fenced_pid{0};           // supervisor: this primary is reaped, rings fenced
    std::atomic<uint64_t> ha_standby_applied{0};     // WAL seq applied by the standby
    std::atomic<uint32_t> ha_standby_warm{0};        // standby applied a clean prefix and follows
    std::atomic<uint64_t> ha_takeovers{0};
    std::atomic<uint64_t> ha_last_takeover_ns{0};    // primary heartbeat stale -> new primary bound
    std::atomic<uint64_t> ha_last_takeover_gap_ns{0};
    std::atomic<uint64_t> ha_last_catchup_records{0};  // records the new primary still had to apply
    std::atomic<uint64_t> ha_repl_published{0};      // journald -> standby replication frames
    std::atomic<uint64_t> ha_repl_dropped{0};        // replication ring full (standby reads disk)
    std::atomic<uint64_t> ha_standby_disk_catchups{0};
    std::atomic<uint64_t> gw_fenced_epoch[kNumVenues]{};  // ord-gw drained everything older
    std::atomic<uint64_t> gw_stale_epoch_rejects[kNumVenues]{};
    uint64_t snapshot_every{200'000};                // standby writes a snapshot every N WAL records
    std::atomic<uint64_t> snapshots_written{0};
    std::atomic<uint64_t> snapshot_last_seq{0};
    std::atomic<uint64_t> snapshot_loaded_seq{0};    // last core start: snapshot it began from

    // HAL-01 (Group C decision 6): hardware fast path in the node. hw-sim runs the device model;
    // core owns the device (heartbeat, kill, rule programming) and the hardware credit.
    struct HwRuleConfig {
        uint32_t enabled{0};
        uint8_t side{1};           // protocol::Side of the hardware order
        uint8_t compare_op{0};     // hal::CompareOp: market price LE / GE trigger
        uint8_t watch_side{1};     // hal::WatchSide: ITCH 'B' (0) / 'S' (1) add orders
        uint8_t strategy_id{0};    // core strategy the hardware order belongs to
        int64_t trigger_px{0};
        int32_t quota{0};          // hard partition: reserved in core risk while the rule is live
        int32_t order_qty{0};
        int32_t price_offset{0};
        int32_t min_trigger_qty{1};
    };
    HwRuleConfig hw_rule{};                           // supervisor (--hw-rule), read by core
    uint32_t hw_wd_timeout_us{5'000};                // device watchdog (1 tick = 1 us)
    std::atomic<uint64_t> hw_device_gen{0};          // hw-sim: incremented on every device power-on
    std::atomic<uint32_t> hw_device_ready{0};
    std::atomic<uint32_t> hw_status_flags{0};        // hal kHalStatus* (published by hw-sim)
    std::atomic<uint32_t> hw_active_bank{0};         // device active bank / version (published by hw-sim)
    std::atomic<uint32_t> hw_bank_version{0};
    std::atomic<uint64_t> hw_rx_frames{0};           // ingress frames presented to the device
    std::atomic<uint64_t> hw_tx_frames{0};           // orders the device put on the wire
    std::atomic<uint64_t> hw_fired{0};
    std::atomic<uint64_t> hw_blocked{0};
    std::atomic<uint64_t> hw_wd_trips{0};
    std::atomic<uint64_t> hw_heartbeats{0};          // core -> device heartbeat writes
    std::atomic<uint64_t> hw_audits_journaled{0};    // core: HW_AUDIT records written to the WAL
    std::atomic<uint64_t> hw_rules_armed{0};         // core: rule instances published
    std::atomic<uint64_t> hw_rules_reclaimed{0};
    std::atomic<uint64_t> hw_resyncs{0};             // core: disarm + empty bank (new core / new device)
    std::atomic<uint64_t> hw_rearms{0};              // core: arm 0 -> 1 after a watchdog trip
    std::atomic<int64_t> hw_reserved{0};             // core: quota currently reserved for hardware
    std::atomic<uint64_t> hw_orders_adopted{0};      // core: RULE_FIRED orders now in the OMS
    std::atomic<uint32_t> hw_kill{1};                // core's last kill write (exit gate closed)
    std::atomic<uint32_t> hw_stop{0};                // core: HwStop bits
    std::atomic<uint64_t> hw_stops[kHwStops]{};      // times each of them began
    std::atomic<uint64_t> hw_md_stop_ns{0};          // md_synced = 0 -> the device is killed: last and longest time
    std::atomic<uint64_t> hw_md_stop_max_ns{0};
    std::atomic<uint64_t> hw_fired_unsynced{0};      // orders the device sent while md_synced was 0
    std::atomic<uint64_t> hw_commit_seq{0};          // highest feed sequence the device named at its last bank commit
    std::atomic<uint64_t> hw_killed_at_ns{0};        // hw-sim: when it last got a kill
    std::atomic<uint64_t> hw_down_stop_ns{0};        // strategy_down_ns -> the device is killed: last and longest time
    std::atomic<uint64_t> hw_down_stop_max_ns{0};
    std::atomic<uint64_t> hw_fired_strategy_down{0};  // orders the device sent while its strategy was down
    std::atomic<uint32_t> fault_hw_skip_heartbeat{0};  // fault injection: core stops heartbeats
    // Fault injection: what the device does not get to see yet, 1 = what core writes, 2 = the market data.
    std::atomic<uint32_t> fault_hw_hold{0};

    // ---- Group C decision 7: local operator CLI (llts_node ctl) -> llts-ctrl -> cc -> core ----
    // One request at a time: a CLI process takes cli_owner (its pid; a dead owner may be
    // replaced), fills the cli_req_* fields and publishes cli_req_seq. llts-ctrl, the only
    // holder of the per-boot ARM token, turns it into an authorized ControlCommand, answers in
    // cli_ack_* and pushes it into cc. core reports its decision on every ctrl-sourced command
    // in ctrl_result_* (written result first, command id last).
    std::atomic<int32_t> cli_owner{0};
    std::atomic<uint64_t> cli_req_seq{0};
    std::atomic<uint32_t> cli_req_type{0};   // protocol::ControlCmdType
    std::atomic<uint32_t> cli_req_scope{0};  // protocol::ControlScope
    std::atomic<uint32_t> cli_req_target{0};
    std::atomic<int64_t> cli_req_value{0};   // KILL_SWITCH: 0 halt, 1 restore
    std::atomic<uint64_t> cli_req_operator{0};
    std::atomic<uint64_t> cli_ack_seq{0};
    std::atomic<uint32_t> cli_ack_status{0};  // CliAck
    std::atomic<uint64_t> cli_ack_command_id{0};
    std::atomic<uint32_t> ctrl_result{0};     // CtrlResult
    std::atomic<uint32_t> ctrl_result_mask{0};  // ARM reject mask when ctrl_result == REJECTED
    std::atomic<uint64_t> ctrl_result_command_id{0};
    std::atomic<uint64_t> ctrl_cli_commands{0};  // ctrl: CLI requests forwarded to core
    // Operator hold: set by an operator DISARM or global halt, cleared by an operator ARM. While
    // set, ctrl drops the supervisor's automatic re-arm requests (after a core takeover or a
    // journal recovery) so a recovery never overrides an operator decision.
    std::atomic<uint32_t> operator_hold{0};
    std::atomic<uint64_t> ctrl_auto_arm_suppressed{0};

    // ---- Group C decision 8: chaos scenarios S04 / S05 / S10 / S14 against the real node ----
    std::atomic<uint32_t> core_reject_breaker{0};          // --reject-breaker N (recorded UPDATE_PARAM)
    std::atomic<uint64_t> core_reject_breaker_trips{0};
    std::atomic<uint64_t> core_refused_cancel_wait_ns{200'000'000};  // --refused-cancel-wait-ms (recorded)
    std::atomic<uint64_t> core_doubted_cancels{0};  // cancels refused although the core has the order open
    // --strategy-rate per core strategy id, set in Stage 0: the core's limit (recorded UPDATE_PARAM);
    // a strategy that queues counts it as well.
    uint64_t strategy_msgs_per_sec[kCoreStrategySlots]{};
    uint64_t strategy_burst[kCoreStrategySlots]{};
    // --account-rate / --venue-rate: what each ord-gw claims right before it writes a message, shared by
    // both gateways and the core's hardware rules. Set in Stage 0; never reset while the node runs.
    risk::RatePermits account_permits{};
    risk::RatePermits venue_permits[kNumVenues]{};
    uint64_t cancel_drain_ns{0};                               // longest a shutdown waits for cancels
    std::atomic<uint64_t> gw_cancels_waiting[kNumVenues]{};    // cancels not sent yet, over the limit
    std::atomic<uint64_t> gw_cancels_since_ns[kNumVenues]{};   // when the oldest of them was decided; 0: none
    std::atomic<uint32_t> gw_cancels_need_account[kNumVenues]{};  // 1: they wait for the account's limit
    std::atomic<uint64_t> gw_openings_waiting[kNumVenues]{};   // NEW / REPLACE held back
    std::atomic<uint64_t> gw_cancels_delayed[kNumVenues]{};    // had to wait (total)
    std::atomic<uint64_t> gw_openings_delayed[kNumVenues]{};
    std::atomic<uint64_t> gw_openings_withdrawn[kNumVenues]{}; // held back, then canceled: never sent
    std::atomic<uint64_t> gw_cancels_pruned[kNumVenues]{};     // the order ended before its cancel went
    // exchange-sim's own count of what arrived, only with a limit: most messages within one second.
    std::atomic<uint64_t> venue_peak_msgs_per_s[kNumVenues]{};
    std::atomic<uint64_t> venue_peak_msgs_per_s_account{0};
    std::atomic<uint64_t> venue_msgs[kNumVenues]{};
    int64_t max_loss_ticks{0};          // --max-loss-ticks, set in Stage 0 (recorded UPDATE_PARAM); 0 = off
    std::atomic<uint64_t> core_loss_kills{0};              // strategies killed by it
    std::atomic<uint32_t> core_strategy_killed_mask{0};    // bit s: core strategy slot s killed or halted
    std::atomic<uint32_t> fault_sim_reject_ms[kNumVenues]{};  // S05: venue rejects every NEW for N ms
    std::atomic<uint64_t> sim_rejects_injected[kNumVenues]{};
    // Venue 0: enter N resting bids far below the market, each on a price of its own, spread wider
    // than any book window; UINT32_MAX cancels them.
    std::atomic<uint32_t> fault_sim_far_levels{0};
    std::atomic<uint32_t> fault_session_drop_ms[kNumVenues]{};  // S04: ord-gw session down for N ms
    // The venue neither reads nor answers the order session of venue v for N ms (it stopped or hangs).
    std::atomic<uint32_t> fault_sim_silent_ms[kNumVenues]{};
    std::atomic<uint32_t> fault_sim_end_session[kNumVenues]{};  // the venue ends the session
    std::atomic<uint32_t> sim_fix_restart{0};                   // SimFixRestart, read when exchange-sim starts
    std::atomic<uint64_t> venue_new_before_recon{0};            // exchange-sim, FIX: NEW / REPLACE between a
                                                                // logon and the reconciliation (must stay 0)
    std::atomic<uint64_t> session_drops[kNumVenues]{};          // ord-gw: sessions lost (drills included)
    std::atomic<uint32_t> session_down[kNumVenues]{};           // ord-gw: 1 while its session is down
    std::atomic<uint64_t> venue_cod_canceled[kNumVenues]{};     // exchange-sim: canceled on disconnect
    std::atomic<uint64_t> venue_lost_in_flight[kNumVenues]{};   // exchange-sim: messages lost on the dead link
    std::atomic<uint64_t> gw_sent_while_down[kNumVenues]{};     // must stay 0
    std::atomic<uint64_t> core_session_recons{0};               // core: reconciles after a session returned
    std::atomic<uint32_t> fault_journal_fsize{0};  // S10: journald caps its file size -> next segment fails
    std::atomic<uint64_t> journal_disk_full{0};    // journald: segment allocation refused

    // Telemetry snapshot, published by llts-telemetryd every 200 ms from the latency
    // histograms md-gw / ord-gw keep (seqlock: tel_seq odd while writing).
    std::atomic<uint64_t> tel_seq{0};
    std::atomic<uint64_t> tel_samples{0};
    std::atomic<uint64_t> tel_ts_ns{0};
    std::atomic<uint64_t> tel_md_lat[5]{};          // count, p50, p99, p999, max (ns)
    std::atomic<uint64_t> tel_t2t[kNumVenues][3]{};  // p50, p99, p999 (ns)
    std::atomic<uint64_t> tel_orders_per_s{0};      // NEW orders sent by both gateways
    std::atomic<uint64_t> tel_md_msgs_per_s{0};
    std::atomic<uint64_t> tel_journal_lag{0};

    std::atomic<uint32_t> stage{0};
    // Written by core only (ARM / DISARM after authorization), plus by the supervisor while core
    // is dead (crash policy). ord-gw ANDs it with oob_kill below.
    std::atomic<uint32_t> trading_state{0};
    // RSK-06: independent out-of-band kill word. Written only by the supervisor / OOB operator
    // path (never by core or a strategy). Sticky: core cannot clear it and refuses ARM while it
    // is set; only an explicit operator reset (supervisor) clears it.
    std::atomic<uint32_t> oob_kill{0};
    // The node is asked to stop. Only the supervisor acts on it (Supervisor::stop_node()): at the end it tells
    // the workers to leave (workers_stop).
    std::atomic<uint32_t> shutdown{0};
    StopReport stop{};
    std::atomic<uint64_t> supervisor_lines_dropped{0};  // as ProcSlot::lines_dropped
    std::atomic<uint32_t> workers_stop{0};  // written by the supervisor only
    std::atomic<uint32_t> quiesce{0};
    std::atomic<uint32_t> arm_request{0};
    std::atomic<uint64_t> arm_count{0};
    // ARM attempts refused by core (bad token, replayed command_id, unknown orders, OOB kill...)
    std::atomic<uint64_t> arm_rejects{0};
    std::atomic<uint32_t> last_arm_reject_mask{0};
    std::atomic<uint64_t> stage_ts_ns[6]{};

    // Core WAL back-pressure (see persistence/node_wal.hpp). journal_lag is in records (two
    // 64-byte SHM slots each); journald releases slots only after its group commit. The
    // fault and gap latches live here so they survive core / journald deaths.
    uint64_t capture_id{0};
    std::atomic<uint32_t> journal_delay_us{0};  // fault injection: journald sleeps this long per batch (armed after Stage 5)
    alignas(kCacheLineSize) std::atomic<uint64_t> journal_lag{0};
    std::atomic<uint64_t> journal_peak{0};
    std::atomic<uint64_t> journal_alerts{0};
    std::atomic<uint64_t> journal_lock_events{0};
    std::atomic<uint64_t> journal_recoveries{0};
    std::atomic<uint64_t> journal_lock_live{0};      // core live orders when CANCEL_ONLY began
    std::atomic<uint64_t> journal_flat_ns{0};        // CANCEL_ONLY -> core has 0 live orders
    std::atomic<uint64_t> journal_new_while_locked{0};  // NEW routed while latched (must stay 0)
    std::atomic<uint64_t> journal_gap_first{0};
    std::atomic<uint64_t> journal_gap_count{0};
    std::atomic<uint64_t> journal_gap_kinds{0};
    std::atomic<uint32_t> journal_cancel_only{0};
    std::atomic<uint32_t> journal_fault{0};
    std::atomic<uint32_t> journal_recovery_ready{0};
    std::atomic<uint32_t> recovery_wait{0};       // core, in CANCEL_ONLY: RecoveryWait bits
    std::atomic<uint64_t> recovery_since_ns{0};   // ... since then; 0 = not in CANCEL_ONLY
    std::atomic<uint32_t> core_done{0};
    alignas(kCacheLineSize) std::atomic<uint64_t> journal_appended{0};
    std::atomic<uint64_t> journal_durable{0};
    std::atomic<uint64_t> journal_commits{0};
    std::atomic<uint32_t> journal_segments{0};
    std::atomic<uint32_t> journal_done{0};
    alignas(kCacheLineSize) std::atomic<uint64_t> raw_durable{0};
    std::atomic<uint32_t> raw_segments{0};
    std::atomic<uint32_t> raw_done{0};

    // Readiness gates
    alignas(kCacheLineSize) std::atomic<uint32_t> md_synced{0};  // on its own: core and md-gw look at it in every loop
    alignas(kCacheLineSize) std::atomic<uint32_t> session_active[kNumVenues]{};
    std::atomic<uint32_t> core_replayed{0};
    std::atomic<uint32_t> core_reconciled{0};
    std::atomic<uint64_t> core_unknown_orders{0};       // RSK-03: live count (replay / link down / ack timeout)
    std::atomic<uint64_t> core_replay_unknown{0};       // orders marked UNKNOWN by the last journal replay
    std::atomic<uint64_t> core_generation{0};

    // Account ledger published by core (for end-to-end invariants)
    std::atomic<int64_t> core_position{0};
    std::atomic<int64_t> core_pending_buy{0};
    std::atomic<int64_t> core_pending_sell{0};
    // Per core strategy id (index = sid; ids >= kNumStrategies are group members).
    std::atomic<int64_t> core_strategy_position[kCoreStrategySlots]{};
    std::atomic<uint64_t> core_strategy_live[kCoreStrategySlots]{};
    std::atomic<uint64_t> core_strategy_accepted[kCoreStrategySlots]{};
    std::atomic<uint32_t> core_strategy_stop[kCoreStrategySlots]{};  // StrategyStop bits, 0 = may trade
    // Incremented by core when a FAULTED strategy has 0 live orders left (mass cancel done).
    std::atomic<uint64_t> strategy_cancel_done[kNumStrategies]{};
    std::atomic<uint64_t> strategy_cancel_done_ns[kNumStrategies]{};
    // Written by the supervisor: when it found the strategy process dead or hanging; 0 again when it lets the
    // strategy trade. Not a command to core, which may die with it: core looks at it for the hardware rule.
    std::atomic<uint64_t> strategy_down_ns[kNumStrategies]{};
    uint64_t strategy_leash_ns{250'000'000};  // --strategy-leash-ms, set in Stage 0
    std::atomic<uint64_t> core_stp_rejects{0};
    // RSK-01/02: Tier 1 rejects in core (md stale / collar / kill layer)
    std::atomic<uint64_t> core_stale_md_rejects{0};
    std::atomic<uint64_t> core_collar_rejects{0};
    std::atomic<uint64_t> core_kill_rejects{0};
    std::atomic<uint64_t> core_recon_runs{0};

    // Exchange-side truth published by exchange-sim
    std::atomic<int64_t> venue_net_fill[kNumVenues]{};       // since exchange-sim (re)started: a restart loses its trades
    std::atomic<int64_t> venue_net_fill_ever[kNumVenues]{};  // over all restarts (tests)
    VenueFillInHand venue_fill_in_hand[kNumVenues]{};
    VenuePosition venue_position[kNumVenues]{};
    PositionReport position_report[kNumVenues][kNodeInstruments]{};  // written by core
    ExecReuseReport exec_reuse{};                                    // written by core
    // Fault injection: the venues give no position; a venue trades N (signed) and nobody is told.
    std::atomic<uint32_t> fault_sim_no_positions{0};
    // How the FIX venue answers a Logon with ResetSeqNumFlag=Y: 0 as it should, 1 Logout, 2 not at all,
    // 3 with a Logon without the flag.
    std::atomic<uint32_t> fault_sim_reset_answer{0};
    // The venues use the ExecIDs from 1 on again after a restart; the next N drop copies of a venue for
    // fills of two or more say one less than was traded.
    std::atomic<uint32_t> fault_sim_reuse_exec_ids{0};
    std::atomic<uint32_t> fault_sim_wrong_drop_copy[kNumVenues]{};
    std::atomic<int32_t> fault_sim_untold_fill[kNumVenues]{};
    std::atomic<uint32_t> fault_sim_die_in_fill{0};  // 1-4: killed at that point of the next fill it books
    std::atomic<uint64_t> venue_last_order[kNumVenues][kCoreStrategySlots]{};  // highest sequence accepted per strategy
    exec::fix::FixSeqPersist sim_fix_seq{};                  // exchange-sim's side of the FIX session
    std::atomic<uint64_t> venue_acks[kNumVenues]{};
    std::atomic<uint64_t> venue_duplicate_orders[kNumVenues]{};
    std::atomic<uint64_t> venue_live_client_orders[kNumVenues]{};

    // Session state that must survive an ord-gw restart
    exec::fix::FixSeqPersist fix_seq{};
    GwSession gw_session[kNumVenues];

    // Supervisor event log counters
    std::atomic<uint64_t> crashes_handled{0};
    std::atomic<uint64_t> hangs_detected{0};
    std::atomic<uint64_t> strategy_faults_sent{0};
    std::atomic<uint64_t> last_crash_detect_ns{0};
    std::atomic<uint64_t> last_mass_cancel_ns{0};

    // ---- Phase 4: open-loop soak, kill-switch drill, strategy-kill isolation drill ----
    uint64_t md_rate_steps_per_sec{0};       // 0 = Phase 3 behaviour (50k steps/s, resetting)
    uint64_t strat_quote_interval_ns{0};     // per-strategy min gap between new quotes (0 = off)
    // R2-5: registry entry each strategy slot runs (--strategy <sid>=<name>), written once by
    // the supervisor in Stage 0, read-only for the workers. NUL-terminated.
    char strategy_name[kNumStrategies][kStrategyNameLen]{};
    // supervisor -> exchange-sim drain handshake (--md-rate soak):
    // Stop both the flow schedule and client-order processing, then publish final counters.
    // Continue sending idle MoldUDP64 heartbeats to expose any loss at the tail.
    std::atomic<uint32_t> sim_pause{0};
    std::atomic<uint32_t> sim_frozen{0};     // exchange-sim: final counters published, no more MD
    std::atomic<uint32_t> sim_md_restart{0};   // SimMdRestart bits, read when exchange-sim starts
    std::atomic<uint64_t> sim_md_next_seq{1};  // of the last packet exchange-sim put on the lines, written with each
    std::atomic<uint32_t> sim_md_session{1};   // number in exchange-sim's MoldUDP64 session
    std::atomic<uint64_t> sim_msgs{0};       // ITCH messages generated (venue 0 feed)
    std::atomic<uint64_t> sim_packets{0};
    std::atomic<uint64_t> sim_lost_both_msgs{0};  // messages lost on BOTH lines (drop and/or pipe full)
    std::atomic<uint64_t> sim_pipe_full{0};       // line writes refused because the pipe was full
    std::atomic<uint64_t> sim_max_lag_ns{0};      // worst (generation time - scheduled time)
    std::atomic<uint64_t> sim_late_steps{0};
    std::atomic<uint64_t> md_fwd_msgs{0};
    std::atomic<uint64_t> md_gap_msgs{0};
    std::atomic<uint64_t> md_snapshots{0};
    std::atomic<uint64_t> md_snap_skipped_msgs{0};
    std::atomic<uint64_t> md_dup_msgs{0};
    std::atomic<uint64_t> md_stale_published{0};  // RSK-02: FLAG_STALE snapshots published by md-gw
    MdFeed md_feed;
    // md-gw falls behind as on a busy machine: it stands still for N ms (but for its heartbeat), and then
    // works off what has piled up at 1.5 times the rate of the feed, slowly getting faster. 0 again when it has caught up.
    std::atomic<uint32_t> fault_md_gw_lag_ms{0};
    std::atomic<uint32_t> fault_sim_md_silent_ms{0};  // fault injection: no market data for N ms, not even heartbeats
    // Orders the L3 book had no room for: orders left out, valid books that became incomplete by it,
    // and recovery snapshots that did not fit either (the book stays stale and is asked for again).
    std::atomic<uint64_t> md_orders_left_out{0};
    std::atomic<uint64_t> md_incomplete_books{0};
    std::atomic<uint64_t> md_snapshots_not_fitting{0};
    // md-gw open-loop latency: scheduled time (ITCH timestamp) -> applied to the book
    std::atomic<uint64_t> md_lat_count{0};
    std::atomic<uint64_t> md_lat_p50{0};
    std::atomic<uint64_t> md_lat_p99{0};
    std::atomic<uint64_t> md_lat_p999{0};
    std::atomic<uint64_t> md_lat_p9999{0};
    std::atomic<uint64_t> md_lat_max{0};
    // Kill-switch drill: each ord-gw stamps the first moment it observes TRADING=LOCKED.
    std::atomic<uint64_t> gate_lock_seen_ns[kNumVenues]{};
    std::atomic<uint64_t> gate_arm_seen_ns[kNumVenues]{};
    std::atomic<uint64_t> gate_new_after_lock[kNumVenues]{};  // must stay 0
    // Strategy-kill drill: strategy-1 T2T at the ord-gw, split by fault window (0 = normal).
    std::atomic<uint32_t> fault_window{0};
    std::atomic<uint64_t> s1_lat[kNumVenues][2][4]{};  // [venue][window][count,p50,p99,p999]
    std::atomic<uint64_t> gw_view_erased[kNumVenues]{};
    std::atomic<uint64_t> gw_replaces_sent[kNumVenues]{};  // RSK-10 native REPLACE frames per venue
    std::atomic<uint64_t> gw_view_full_rejects[kNumVenues]{};  // GW-02: NEW refused, view full
    uint64_t gw_max_order_age_ns{kGwMaxOrderAgeNs};            // --max-order-age-us, set in Stage 0
    uint64_t gw_ouch_silence_ns{exec::SilenceTimer::kDefaultLimitNs};  // --ouch-silence-ms, set in Stage 0
    std::atomic<uint64_t> gw_too_old_rejects[kNumVenues]{};    // NEW / REPLACE refused, too old
    std::atomic<uint64_t> gw_sent_age_max_ns[kNumVenues]{};    // oldest NEW / REPLACE put on the wire
    // GW-01 three-way reconciliation (Group C decision 3): core ledger <-> ord-gw view <-> venue.
    std::atomic<uint64_t> gw_recon_queries[kNumVenues]{};         // open-order queries sent to the venue
    std::atomic<uint64_t> gw_recon_venue_rows[kNumVenues]{};      // live orders the venue reported
    std::atomic<uint64_t> gw_recon_view_only[kNumVenues]{};       // live in the view, unknown to the venue
    std::atomic<uint64_t> gw_recon_venue_only[kNumVenues]{};      // live at the venue, missing from the view
    std::atomic<uint64_t> gw_recon_hold_ns[kNumVenues]{};      // time orders and cancels waited for reconciliations
    std::atomic<uint64_t> gw_recon_hold_max_ns[kNumVenues]{};  // the longest one
    std::atomic<uint64_t> core_dropcopy_applied{0};   // fills the core took from the drop copy first
    std::atomic<uint64_t> core_dropcopy_seen{0};      // drop-copy fills already applied via the gateway
    std::atomic<uint64_t> core_dropcopy_deferred{0};  // drop-copy fills left to the gateway path
    std::atomic<uint64_t> core_recon_leaves_breaks{0};  // venue shows fewer leaves than the core
    std::atomic<uint64_t> core_late_fills{0};          // fills of an order the core had already closed
    std::atomic<uint64_t> core_recon_taken_back{0};    // live at the venue although closed by the core
    std::atomic<uint64_t> core_recon_unseen_qty{0};    // traded by those before, not seen by the core then
    std::atomic<uint64_t> gw_reread_replaces[kNumVenues]{};  // REPLACE read again after a crash, not answered
    std::atomic<uint64_t> sim_dropcopy_published[kNumVenues]{};
    std::atomic<uint64_t> sim_dropcopy_overflow[kNumVenues]{};  // drop-copy ring full: record dropped
    // Fault injection (tests): ord-gw records the next N NEWs in its view but never sends them
    // (crash between view write and wire); exchange-sim enters N resting client orders that no
    // gateway session sent (orders outside the view, e.g. left by another session).
    std::atomic<uint32_t> fault_gw_unsent_news[kNumVenues]{};
    std::atomic<uint32_t> fault_sim_foreign_orders[kNumVenues]{};
    std::atomic<uint32_t> fault_gw_lost_replaced[kNumVenues]{};  // ord-gw loses the next N REPLACED reports
    std::atomic<uint32_t> fault_gw_lost_cancels[kNumVenues]{};   // the next N cancels never reach the wire
    std::atomic<uint32_t> fault_sim_mute_queries_ms[kNumVenues]{};  // no answer to open-order queries for N ms
    // ord-gw kills itself once, after it has sent an intent of an action in the mask (1 << OrderAction)
    // and before the intent leaves the ring; venue 0 matches nothing for N ms while its session
    // still answers.
    std::atomic<uint32_t> fault_gw_crash_before_consume[kNumVenues]{};
    std::atomic<uint32_t> fault_sim_hold_orders_ms{0};

    ProcSlot procs[kMaxProcs]{};
    GwOrderView gw_orders[kNumVenues];
};

// The exit gate every ord-gw evaluates before each NEW order: core's ARMED state, the
// independent OOB kill word, and the journal back-pressure / fault latches. Any one closes it.
[[nodiscard]] inline bool exit_gate_open(const NodeControl& nc) noexcept {
    return nc.oob_kill.load(std::memory_order_acquire) == 0 &&
           nc.journal_cancel_only.load(std::memory_order_acquire) == 0 &&
           nc.journal_fault.load(std::memory_order_acquire) == 0 &&
           nc.trading_state.load(std::memory_order_acquire) == static_cast<uint32_t>(TradingState::ARMED);
}

// No valid prices, also where nobody is left to publish a stale book: md-gw is gone (the supervisor clears
// md_synced), or stands still (the core sees that, and opens nothing until it has read a newer book).
[[nodiscard]] inline bool market_data_down(const NodeControl& nc) noexcept {
    return nc.md_synced.load(std::memory_order_acquire) == 0 ||
           nc.md_wait.load(std::memory_order_relaxed) != static_cast<uint32_t>(MdWait::NONE);
}

// ---------------------------------------------------------------------------------------------
// ARC-06: role-dependent mapping of the NodeControl segment.
//   trusted roles (supervisor, core, gateways, journald, telemetryd, ctrl): read-write
//   strategies: whole segment PROT_READ, own ProcSlot page re-mapped PROT_READ|PROT_WRITE
// Limits (documented): this stops a buggy strategy from writing the gate words; it is not an OS
// sandbox - a same-uid process can still shm_open() the object itself. uid separation /
// seccomp / sandbox profiles are Linux-phase work.
// ---------------------------------------------------------------------------------------------
class NodeControlMapping {
public:
    NodeControlMapping() noexcept = default;
    ~NodeControlMapping() noexcept { unmap(); }
    NodeControlMapping(const NodeControlMapping&) = delete;
    NodeControlMapping& operator=(const NodeControlMapping&) = delete;

    // slot_rw < kMaxProcs: read-only mapping except procs[slot_rw]. slot_rw >= kMaxProcs: full RW.
    [[nodiscard]] bool attach(const char* name, std::size_t slot_rw) noexcept {
        unmap();
        const int fd = ::shm_open(name, O_RDWR, 0);
        if (fd < 0) {
            return false;
        }
        const auto page = static_cast<std::size_t>(::getpagesize());
        len_ = (sizeof(NodeControl) + page - 1U) / page * page;
        const bool read_only = slot_rw < kMaxProcs;
        void* p = ::mmap(nullptr, len_, read_only ? PROT_READ : (PROT_READ | PROT_WRITE), MAP_SHARED, fd, 0);
        if (p == MAP_FAILED) {
            ::close(fd);
            return false;
        }
        base_ = static_cast<uint8_t*>(p);
        if (read_only) {
            const auto off = static_cast<std::size_t>(
                reinterpret_cast<uint8_t*>(&reinterpret_cast<NodeControl*>(base_)->procs[slot_rw]) - base_);
            if (off % page != 0 || sizeof(ProcSlot) % page != 0 ||
                ::mmap(base_ + off, sizeof(ProcSlot), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_FIXED, fd,
                       static_cast<off_t>(off)) == MAP_FAILED) {
                ::close(fd);
                unmap();
                return false;
            }
        }
        ::close(fd);
        read_only_ = read_only;
        return true;
    }

    [[nodiscard]] NodeControl* get() const noexcept { return reinterpret_cast<NodeControl*>(base_); }
    [[nodiscard]] bool read_only() const noexcept { return read_only_; }

    void unmap() noexcept {
        if (base_ != nullptr) {
            (void)::munmap(base_, len_);
            base_ = nullptr;
        }
        read_only_ = false;
    }

private:
    uint8_t* base_{nullptr};
    std::size_t len_{0};
    bool read_only_{false};
};

// SHM object names: "/l<tag>_<suffix>", tag is 6 hex chars (macOS limit is 31 chars).
struct ShmNames {
    char tag[8]{};

    void set(uint32_t t) noexcept { std::snprintf(tag, sizeof(tag), "%06x", t & 0xFFFFFFU); }

    void make(char* out, std::size_t cap, const char* suffix) const noexcept {
        std::snprintf(out, cap, "/l%s_%s", tag, suffix);
    }
    void make_idx(char* out, std::size_t cap, const char* suffix, unsigned idx) const noexcept {
        std::snprintf(out, cap, "/l%s_%s%u", tag, suffix, idx);
    }
};

[[nodiscard]] constexpr uint64_t make_fault_pause(uint16_t request, std::size_t slot, uint32_t ms) noexcept {
    return static_cast<uint64_t>(request) << 48U | static_cast<uint64_t>(slot + 1U) << 32U | ms;
}

// Ring suffixes
inline constexpr const char* kShmControl = "ctl";
inline constexpr const char* kShmMdLineA = "mdA";
inline constexpr const char* kShmMdLineB = "mdB";
inline constexpr const char* kShmSnapReq = "snq";
inline constexpr const char* kShmSnapResp = "sns";
inline constexpr const char* kShmVenueIn = "vi";    // + venue: ord-gw -> exchange
inline constexpr const char* kShmVenueOut = "vo";   // + venue: exchange -> ord-gw
inline constexpr const char* kShmMarket = "mkt";    // md-gw -> strategies/core (SPMC)
inline constexpr const char* kShmIntent = "in";     // + strategy: strategy -> core
inline constexpr const char* kShmFill = "fl";       // + strategy: core -> strategy
inline constexpr const char* kShmOrder = "or";      // + venue: core -> ord-gw
inline constexpr const char* kShmExec = "ex";       // + venue: ord-gw -> core
inline constexpr const char* kShmJournalTap = "jtp";
inline constexpr const char* kShmSupCmd = "sc";     // supervisor -> core
inline constexpr const char* kShmCtrlCmd = "cc";    // ctrl -> core
inline constexpr const char* kShmVenueQuery = "vq";  // + venue: ord-gw -> exchange (open-order query)
inline constexpr const char* kShmVenueQueryResp = "vr";  // + venue: exchange -> ord-gw (query answer)
inline constexpr const char* kShmDropCopy = "dc";    // + venue: exchange drop copy -> core
inline constexpr const char* kShmHwCmd = "hwc";     // core -> hw-sim posted MMIO ops
inline constexpr const char* kShmHwMd = "hwm";      // exchange-sim -> hw-sim market tap (UDP payloads)
inline constexpr const char* kShmHwTx = "hwt";      // hw-sim -> exchange-sim order frames (venue 0 wire)
inline constexpr const char* kShmHwAudit = "hwa";   // hw-sim -> core HwAuditEvent ring (channel 4)
inline constexpr const char* kShmReplica = "rpl";    // journald -> core slot i (0 kSlotCore, 1 kSlotCoreStandby) while it is a standby

}  // namespace llts::sup
