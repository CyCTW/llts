#pragma once

// The position of the core against what a venue says it has traded for us, per venue and instrument.
//
// While trading, fills are on their way all the time, so the two numbers are only compared at a clean
// cut: the venue books a fill and puts its drop copy into the ring under one sequence lock, and the core
// has emptied that ring. Then everything the venue counts has reached the core, and everything the core
// has counted was booked at the venue before. A fill that the drop copy could not attribute may still
// come through the gateway, so a difference counts only after it was the same for kSettleNs.

#include <atomic>
#include <cstdint>

#include "llts/protocol/canonical_events.hpp"

namespace llts::sup {

inline constexpr std::size_t kNodeInstruments = 1;  // the node trades kInstrument only; index 0

// Written by the venue. A real venue needs a position query or cumulative fills for it.
struct VenuePosition {
    std::atomic<uint64_t> seq{0};     // odd while a fill is booked
    std::atomic<uint64_t> record{0};  // the venue's trade record: another number once it started over; 0 = no figures
    std::atomic<int64_t> net[kNodeInstruments]{};

    void begin() noexcept {
        seq.store(seq.load(std::memory_order_relaxed) | 1U, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_release);
    }
    void end() noexcept { seq.store((seq.load(std::memory_order_relaxed) | 1U) + 1U, std::memory_order_release); }
};

// exchange-sim, for the tests: the fill it is booking. Killed at any point of it, the next process goes on
// from here, so that every fill in the total has been told, and the other way round. The drop copy may
// carry it twice then, with the same ExecID.
struct VenueFillInHand {
    enum Step : uint32_t { NONE = 0, TELL = 1, TOTAL = 2 };  // what is to be done next
    std::atomic<uint32_t> step{NONE};
    int64_t total{0};  // venue_net_fill_ever with this fill: may be written twice
    protocol::ExecutionReport report{};
};

enum class PositionState : uint32_t {
    UNKNOWN = 0,   // the venue gives no figures, or they could not be compared yet
    EQUAL = 1,
    ACCEPTED = 2,  // different, and the operator has accepted exactly this difference
    OPEN = 3,      // different, and nobody has accepted it
};

// Written by the core, for ctl status and the supervisor.
struct PositionReport {
    std::atomic<uint32_t> state{0};  // PositionState
    std::atomic<int64_t> core{0}, venue{0};
    std::atomic<int64_t> diff{0};     // core - venue
    std::atomic<uint64_t> as_of_ns{0};  // the last cut; 0: none yet
    std::atomic<uint64_t> since_ns{0};  // the difference has been the same since
    std::atomic<uint64_t> record{0};
    std::atomic<int64_t> accepted{0};
    std::atomic<uint64_t> accepted_ns{0};  // 0: nothing accepted
};

// Fills with an ExecID that was used before (core::ExecReuse), for ctl status and the supervisor.
struct ExecReuseReport {
    struct Fill {
        std::atomic<uint64_t> clord{0};
        std::atomic<int64_t> price{0};
        std::atomic<int32_t> qty{0}, leaves{0};
        std::atomic<uint32_t> side{0};
        std::atomic<uint32_t> refused{0};
    };
    std::atomic<uint64_t> counted{0};    // of another order: part of the position
    std::atomic<uint64_t> conflicts{0};  // not counted; written last
    std::atomic<uint64_t> evicted{0};
    std::atomic<uint64_t> exec_id{0}, ts_ns{0};
    std::atomic<uint32_t> reason{0};  // core::ExecConflict
    Fill first{}, second{};
};

struct PositionTrack {
    static constexpr uint64_t kSettleNs = 200'000'000;

    int64_t diff{0};
    uint64_t record{0};
    uint64_t since_ns{0};
    uint64_t cut_ns{0};  // 0: nothing to compare yet

    void cut(uint64_t rec, int64_t d, uint64_t now) noexcept {
        if (cut_ns == 0 || rec != record || d != diff) {
            diff = d;
            record = rec;
            since_ns = now;
        }
        cut_ns = now;
    }
    // Not now (the session is down, a reconciliation is running): what comes next is new.
    void interrupt() noexcept { cut_ns = 0; }
    [[nodiscard]] bool settled() const noexcept { return cut_ns != 0 && cut_ns - since_ns >= kSettleNs; }
};

// Why the core refuses `ctl accept-diff` (ctrl_result_mask; above the ARM reject bits).
enum DiffRefused : uint32_t {
    kDiffNoFigures = 1U << 16,
    kDiffSession = 1U << 17,
    kDiffReconciling = 1U << 18,
    kDiffUnknownOrders = 1U << 19,
    kDiffMoving = 1U << 20,
    kDiffOther = 1U << 21,
    kDiffTarget = 1U << 22,
};
inline constexpr struct {
    uint32_t bit;
    const char* text;
} kDiffRefusedText[] = {
    {kDiffNoFigures, "the venue gives no position to compare with"},
    {kDiffSession, "the session to the venue is down"},
    {kDiffReconciling, "a reconciliation is running"},
    {kDiffUnknownOrders, "the outcome of some orders is not known"},
    {kDiffMoving, "the difference is still changing"},
    {kDiffOther, "the difference is another one"},
    {kDiffTarget, "no such venue or instrument"},
};

// What a node in CANCEL_ONLY is still waiting for.
enum RecoveryWait : uint32_t {
    kWaitFault = 1U << 0,
    kWaitJournal = 1U << 1,
    kWaitSession = 1U << 2,
    kWaitRecon = 1U << 3,
    kWaitOrders = 1U << 4,
    kWaitVenueOrders = 1U << 5,
    kWaitDiff = 1U << 6,
    kWaitNoFigures = 1U << 7,
    kWaitMarket = 1U << 8,
    kWaitArm = 1U << 9,
};
inline constexpr struct {
    uint32_t bit;
    const char* text;
} kRecoveryWaitText[] = {
    {kWaitFault, "journal fault, the node must be restarted"},
    {kWaitJournal, "journal has not caught up"},
    {kWaitSession, "session down"},
    {kWaitRecon, "reconciling"},
    {kWaitOrders, "open orders here"},
    {kWaitVenueOrders, "open orders at the venue"},
    {kWaitDiff, "position difference not accepted"},
    {kWaitNoFigures, "position cannot be compared"},
    {kWaitMarket, "market data"},
    {kWaitArm, "waiting for ARM"},
};

}  // namespace llts::sup
