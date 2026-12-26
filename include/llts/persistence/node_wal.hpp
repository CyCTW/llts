#pragma once

// Node capture v1: the core's single-writer WAL (jtp ring -> journald) plus the shared
// helpers used by md-gw's independent raw market capture and by the offline replay.
//
// Guarantees, kept deliberately separate:
//   * ENQUEUED  : Producer::put() returned true. The record sits in the supervisor-owned SHM
//                 ring. It survives a core or journald crash, not a host crash. Orders are
//                 routed after this point (never before), not after disk durability.
//   * APPENDED  : journald copied it into the mmap segment (survives journald kill -9).
//   * DURABLE   : journald's group commit (msync + fsync) covered it. Only now is the ring
//                 slot released (read_idx advanced), so an unsynced record is never overwritten.
// The ring never drops or overwrites: when it is full the record is NOT written, the first
// missing sequence is latched (journal_gap_first) and a GAP record is placed at exactly that
// sequence as soon as one slot frees up. Everything after it is explicitly unauditable.

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <string>

#include "llts/common/time_near.hpp"
#include "llts/ipc/shm_ring.hpp"
#include "llts/persistence/mmap_segmented_journal.hpp"
#include "llts/supervisor/node_control.hpp"

namespace llts::capture {

using Kind = persistence::SegmentedRecordKind;
using Journal = persistence::MmapSegmentedJournal;
using Ring = ipc::ShmSpscRing;
// Capture version. A capture is only replayed / restored by the version that wrote it: replay
// compares every recorded output with a regenerated one, so changed decisions need a new version
// even when no record layout changes.
//   v2: CORE_START carries the HA fencing epoch (Group C decision 5)
//   v3: same record layouts; order change races decided differently (a refused replace names its
//       successor in STRATEGY_OUTPUT exec_id; a replacement core re-derives the cancels its
//       predecessor had decided and sends them after reconciliation)
//   v4: a NEW / REPLACE over the core's rate limit is refused with the time to try again
//       (STRATEGY_OUTPUT last_price_ticks, 0 before); UPDATE_PARAM target 2, the strategies' rate
//   v5: same record layouts; a DROP_COPY fill of a replace successor is applied before its REPLACED
//       arrived (v4 left it to the gateway)
//   v6: a cancel has its own ack clock, so a lost one times out (UNKNOWN, reconciliation) and is sent
//       again; md-gw does not publish a book that had no room for an order; MARKET_READ holds the price
//       positions were marked at (40 bytes, was 32), so that a loss-limit kill is restored; an ARM of
//       a strategy by the supervisor no longer lifts its kill; UPDATE_PARAM target 3, the loss limit
//   v7: same record layouts; UPDATE_PARAM targets 4 and 5 (account and connection message limits) and
//       param0 of target 2 (one strategy's rate); a CANCEL with flag 0x0100 recalls a held replace;
//       STRATEGY_INPUT health bits 18-31, how long cancels have been waiting in the gateways
//   v8: same record layouts; a STRATEGY_INPUT with ring 0xFFFF carries the time only (ack timeouts
//       while the strategies are silent); reconciliation hands a replace whose REPLACED was lost to
//       its successor; DUPLICATE_ORDER no longer closes the order that has the id
//   v9: same record layouts; a RECON_ROW names the request it answers in exec_id; ADOPT_ORDER of an id the
//       core has closed takes the order back; a fill of a closed order moves the position; STRATEGY_OUTPUT
//       reports carry the side of the order
//   v10: same record layouts; a cancel refused as UNKNOWN_ORDER is not over: the order is reconciled soon
//       after; UPDATE_PARAM target 6, how soon
//   v11: md-gw follows a feed that starts over: MD_REQUEST carries the request id (8 bytes, was empty),
//       MD_SNAPSHOT_HEADER that id and the MoldUDP64 session (64 bytes, was 40); new records MD_STALLED
//       and MD_SILENT: the book is not valid any more because nothing new arrives
//   v12: an accepted position difference is a recorded UPDATE_PARAM and part of the core state
//   v13: same record layouts; new record MD_PAUSED: md-gw stood still, the book is rebuilt from a snapshot asked
//       for afterwards; the age of the market data counts from when md-gw received it, not from when the core read it
//   v14: same record layouts; KILL_SWITCH for one strategy also cancels its orders; whatever a stopped strategy
//       still has at the venue is canceled (again) with the ack timeouts, also after a refused cancel
constexpr uint64_t kVersion = 14;

// Back-pressure policy, as fractions of the ring's frame capacity.
constexpr uint64_t kAlertNum = 1, kAlertDen = 2;      // >= 50 %: alert (counted, logged)
constexpr uint64_t kLockNum = 3, kLockDen = 4;        // >= 75 %: CANCEL_ONLY, NEW blocked
constexpr uint64_t kAdmitFrames = 4;                  // input + order + output + slack per NEW
constexpr uint64_t kStaleNs = 500'000'000ULL;         // journald heartbeat age with lag > 0

struct Start {
    uint64_t version, capture_id, generation;
    uint64_t epoch;  // SUP-04: fencing epoch this core incarnation stamps on its orders
};

// Private jtp envelope, never published to a canonical gateway ring. Fixed size
// makes write_idx / 2 the crash-atomic record number, including across wrap.
struct Frame {
    static constexpr uint8_t kSlotCount = 2;
    protocol::EventHeader header{};
    Kind kind{};
    uint16_t len{};
    uint8_t data[100]{};
};
static_assert(sizeof(Frame) == 128);

inline uint64_t tail(const Ring& ring) { return ring.control()->write_idx.load(std::memory_order_acquire) / 2; }
inline uint64_t synced(const Ring& ring) { return ring.control()->read_idx.load(std::memory_order_acquire) / 2; }
inline uint64_t frames(const Ring& ring) { return ring.slot_capacity() / 2; }

inline Frame frame_at(Ring& ring, uint64_t seq) {
    Frame f{};
    std::memcpy(&f, ring.data() + ((seq - 1) % frames(ring)) * sizeof(Frame), sizeof(f));
    return f;
}

// ---- capture directory layout ------------------------------------------------------------
//   <run-dir>/capture-<boot_epoch>/manifest   text: version, capture id, boot epoch, ring frames
//   <run-dir>/capture-<boot_epoch>/journal/   core WAL (journald)
//   <run-dir>/capture-<boot_epoch>/market/    md-gw raw A/B + recovery inputs
inline std::string capture_dir(const std::string& run_dir, uint64_t boot_epoch) {
    return run_dir + "/capture-" + std::to_string(boot_epoch);
}

struct Manifest {
    uint64_t version{0}, capture_id{0}, boot_epoch{0}, ring_frames{0};
};

inline bool write_manifest(const std::string& dir, const Manifest& m) {
    if (::mkdir(dir.c_str(), 0755) != 0) {
        return false;  // a capture directory is never reused
    }
    const std::string path = dir + "/manifest";
    FILE* f = std::fopen(path.c_str(), "wx");
    if (f == nullptr) {
        return false;
    }
    const bool ok = std::fprintf(f, "llts-capture version=%llu capture_id=%llu boot_epoch=%llu ring_frames=%llu\n",
                                 static_cast<unsigned long long>(m.version), static_cast<unsigned long long>(m.capture_id),
                                 static_cast<unsigned long long>(m.boot_epoch),
                                 static_cast<unsigned long long>(m.ring_frames)) > 0 &&
                    std::fflush(f) == 0 && ::fsync(::fileno(f)) == 0;
    return std::fclose(f) == 0 && ok;
}

inline bool read_manifest(const std::string& dir, Manifest& m) {
    FILE* f = std::fopen((dir + "/manifest").c_str(), "r");
    if (f == nullptr) {
        return false;
    }
    unsigned long long v = 0, id = 0, ep = 0, fr = 0;
    const int n = std::fscanf(f, "llts-capture version=%llu capture_id=%llu boot_epoch=%llu ring_frames=%llu", &v, &id,
                              &ep, &fr);
    std::fclose(f);
    m = Manifest{v, id, ep, fr};
    return n == 4;
}

// ---- trading-state latches (shared by core, journald and md-gw) ---------------------------
inline void lock(sup::NodeControl& nc) {
    nc.journal_recovery_ready.store(0);
    if (!nc.journal_cancel_only.exchange(1)) {
        nc.journal_alerts.fetch_add(1);
        nc.journal_lock_events.fetch_add(1);
    }
    nc.trading_state.store(static_cast<uint32_t>(sup::TradingState::CANCEL_ONLY));
}

// Unrecoverable within this capture (ring gap, IO error, damaged prefix, md capture lost).
// Latched until an operator restarts the node, which starts a fresh capture and reconciles.
inline void fault(sup::NodeControl& nc) {
    nc.journal_fault.store(1);
    lock(nc);
}

struct Gap {
    uint64_t first, count, kinds;
};

class Producer {
public:
    // A replacement core inherits the gap latch: after a gap nothing but the GAP marker may
    // follow, otherwise the journal would silently resume past missing records.
    Producer(Ring& ring, sup::NodeControl& nc)
        : ring_(ring), nc_(nc), capacity_(frames(ring)), gap_first_(nc.journal_gap_first.load()) {
        gap_marked_ = gap_first_ != 0 && tail(ring_) >= gap_first_;
    }

    // One try only, even for a cancel or an execution: never spin on a full ring. Preserve
    // the complete prefix. After the reserve runs out, the suffix is explicitly unauditable
    // until external reconciliation and a fresh capture.
    template <class T>
    bool put(Kind kind, const T& payload, uint64_t now) {
        static_assert(std::is_trivially_copyable_v<T> && sizeof(T) <= sizeof(Frame::data));
        const uint64_t seq = tail(ring_) + 1;
        if (LLTS_LIKELY(gap_first_ == 0) && push(seq, kind, payload, now)) {
            return true;
        }
        if (gap_first_ == 0) {
            gap_first_ = seq;
            nc_.journal_gap_first.store(seq);
            fault(nc_);
        }
        nc_.journal_gap_kinds.fetch_or(1ULL << (static_cast<unsigned>(kind) & 63U), std::memory_order_relaxed);
        nc_.journal_gap_count.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    // Once per core loop: publish lag, raise the alert / CANCEL_ONLY latches, place the
    // GAP marker at the first missing sequence once a slot is free again.
    void check(uint64_t now) {
        const uint64_t t = tail(ring_);
        const uint64_t lag = t - synced(ring_);
        nc_.journal_lag.store(lag, std::memory_order_relaxed);
        if (lag > nc_.journal_peak.load(std::memory_order_relaxed)) {
            nc_.journal_peak.store(lag, std::memory_order_relaxed);
        }
        if (lag * kAlertDen >= capacity_ * kAlertNum) {
            if (!alerted_) {
                alerted_ = true;
                nc_.journal_alerts.fetch_add(1, std::memory_order_relaxed);
            }
        } else if (lag * kAlertDen * 2 < capacity_ * kAlertNum) {
            alerted_ = false;  // hysteresis: re-alert only after draining below 25 %
        }
        const bool stale = lag > 0 && !journald_alive(now);
        if (lag * kLockDen >= capacity_ * kLockNum || stale || nc_.journal_fault.load(std::memory_order_relaxed)) {
            if (!nc_.journal_cancel_only.load(std::memory_order_relaxed) ||
                nc_.journal_recovery_ready.load(std::memory_order_relaxed)) {
                lock(nc_);
            }
        }
        if (gap_first_ != 0 && !gap_marked_ && t + 1 == gap_first_) {
            gap_marked_ = push(gap_first_, Kind::GAP,
                               Gap{gap_first_, nc_.journal_gap_count.load(), nc_.journal_gap_kinds.load()}, now);
        }
    }

    // Reserve room for the intent and all its results before entering the risk engine.
    [[nodiscard]] bool can_admit() const {
        return !nc_.journal_cancel_only.load(std::memory_order_relaxed) &&
               !nc_.journal_fault.load(std::memory_order_relaxed) &&
               (tail(ring_) - synced(ring_) + kAdmitFrames) * kLockDen <= capacity_ * kLockNum;
    }
    [[nodiscard]] bool idle() const { return tail(ring_) == synced(ring_); }
    // Re-arm condition: lag back under 25 % and journald alive.
    [[nodiscard]] bool healthy(uint64_t now) const {
        return (tail(ring_) - synced(ring_)) * 4 < capacity_ && journald_alive(now);
    }
    [[nodiscard]] bool gap() const { return gap_first_ != 0; }

private:
    [[nodiscard]] bool journald_alive(uint64_t now) const {
        const uint64_t hb = nc_.procs[sup::kSlotJournald].heartbeat_ns.load(std::memory_order_relaxed);
        if (LLTS_UNLIKELY(hb > now && hb - now >= kStaleNs)) {
            now = sup::xproc_now_ns();  // this core stood still since it read `now`? That is not journald's fault
        }
        return common::time_near(hb, now, kStaleNs - 1U);
    }

    template <class T>
    bool push(uint64_t seq, Kind kind, const T& payload, uint64_t now) {
        Frame f{};
        f.header.seq = seq;
        f.header.ts_ns = now;
        f.header.slot_count = Frame::kSlotCount;
        f.header.schema_ver = protocol::kSchemaVersion;
        f.kind = kind;
        f.len = sizeof(T);
        std::memcpy(f.data, &payload, sizeof(T));
        return ring_.try_push(f);
    }
    Ring& ring_;
    sup::NodeControl& nc_;
    const uint64_t capacity_;
    uint64_t gap_first_;
    bool gap_marked_{false};
    bool alerted_{false};
};

inline Journal::Config config(const std::string& dir) {
    Journal::Config c{};
    c.directory = dir;
    c.segment_size_bytes = 8U << 20;
    c.mode = persistence::DurabilityMode::AsyncMmap;
    c.strict_fsync = true;
    c.exclusive = true;
    return c;
}

// md-gw's raw market capture: written on the md-gw hot thread, so it never blocks on the disk
// (no msync/fsync on segment roll). It survives an md-gw crash (page cache), not a host crash;
// sync_segments() makes it durable at clean shutdown.
inline Journal::Config market_config(const std::string& dir) {
    Journal::Config c = config(dir);
    c.segment_size_bytes = 32U << 20;
    c.strict_fsync = false;
    c.sync_on_roll = false;
    return c;
}

inline bool sync_segments(const std::string& dir) {
    bool ok = true;
    for (const auto& [id, path] : Journal::list_segments(dir)) {
        const int fd = ::open(path.c_str(), O_RDWR);
        ok = ok && fd >= 0 && ::fsync(fd) == 0;
        if (fd >= 0) {
            ::close(fd);
        }
    }
    return ok;
}

// A writer killed mid-append leaves one uncommitted record at the very end of the newest
// segment (or a newest segment whose header was never completed). That record was never
// acknowledged: zero it (or drop the empty segment) so the next writer can continue the
// sequence. Anything else - a damaged record with committed data after it, a missing
// segment, a foreign format - is refused.
inline bool repair_tail(const std::string& dir, bool* repaired = nullptr) {
    for (int attempt = 0; attempt < 2; ++attempt) {
        const auto scan = Journal::scan_directory(dir, [](uint64_t, uint64_t, Kind, const uint8_t*, uint16_t) {});
        if (scan.status == persistence::JournalScanStatus::OK) {
            return true;
        }
        const auto segs = Journal::list_segments(dir);
        if (segs.empty() || scan.affected_segment_id != segs.back().first) {
            return false;
        }
        const std::string& path = segs.back().second;
        if (repaired != nullptr) {
            *repaired = true;
        }
        if (scan.status == persistence::JournalScanStatus::OK_TAIL_TRUNCATED) {
            const int fd = ::open(path.c_str(), O_RDWR);
            if (fd < 0) {
                return false;
            }
            struct stat st {};
            bool ok = ::fstat(fd, &st) == 0 && static_cast<off_t>(scan.affected_offset) < st.st_size;
            static const uint8_t zeros[4096]{};
            for (off_t off = static_cast<off_t>(scan.affected_offset); ok && off < st.st_size;) {
                const auto n = static_cast<std::size_t>(std::min<off_t>(st.st_size - off, sizeof(zeros)));
                ok = ::pwrite(fd, zeros, n, off) == static_cast<ssize_t>(n);
                off += static_cast<off_t>(n);
            }
            ok = ok && ::fsync(fd) == 0;
            ::close(fd);
            if (!ok) {
                return false;
            }
        } else if (scan.status == persistence::JournalScanStatus::MID_LOG_CORRUPTION && scan.affected_offset == 0 &&
                   !Journal::segment_has_any_committed_record(path)) {
            if (::unlink(path.c_str()) != 0) {
                return false;
            }
        } else {
            return false;
        }
    }
    return false;
}

// Re-open a capture directory for appending after a writer crash. Returns the scan result of
// the repaired log; status OK means writing may continue at last_valid_seq + 1.
inline persistence::JournalScanResult reopen(Journal& j, const Journal::Config& cfg, uint64_t now) {
    const std::string& dir = cfg.directory;
    persistence::JournalScanResult scan{};
    if (!repair_tail(dir)) {
        scan.status = persistence::JournalScanStatus::MID_LOG_CORRUPTION;
        return scan;
    }
    scan = Journal::scan_directory(dir, [](uint64_t, uint64_t, Kind, const uint8_t*, uint16_t) {});
    if (scan.status == persistence::JournalScanStatus::OK &&
        !j.open_next_segment_after_recovery(cfg, scan.segments_scanned, scan.last_valid_seq + 1, now)) {
        scan.status = persistence::JournalScanStatus::IO_ERROR;
    }
    return scan;
}

// After a kill between append and read_idx publication, verify every overlapping
// record byte-for-byte against the retained ring. Sync old segments before
// releasing that prefix. A damaged or missing acknowledged record is fatal.
inline bool resume(Journal& j, Ring& ring, const std::string& dir, uint64_t now) {
    if (!repair_tail(dir)) {
        return false;
    }
    const auto ack = synced(ring);
    const auto end = tail(ring);
    uint64_t last = 0;
    bool valid = true;
    const auto scan = Journal::scan_directory(dir, [&](uint64_t seq, uint64_t ts, Kind kind, const uint8_t* p, uint16_t n) {
        if (seq != ++last || seq > end) {
            valid = false;
        } else if (seq > ack) {
            const Frame f = frame_at(ring, seq);
            valid = valid && f.header.seq == seq && f.header.ts_ns == ts && f.kind == kind && f.len == n &&
                    n <= sizeof(f.data) && std::memcmp(f.data, p, n) == 0;
        }
    });
    if (!valid || scan.status != persistence::JournalScanStatus::OK || last < ack) {
        return false;
    }
    if (last > ack) {
        for (uint32_t i = 0; i < scan.segments_scanned; ++i) {
            const int fd = ::open(persistence::make_segment_path(dir, i).c_str(), O_RDWR);
            if (fd < 0) {
                return false;
            }
            const bool ok = ::fsync(fd) == 0;
            ::close(fd);
            if (!ok) {
                return false;
            }
            persistence::scan_progress();
        }
        ring.control()->read_idx.store(last * 2, std::memory_order_release);
    }
    return j.open_next_segment_after_recovery(config(dir), scan.segments_scanned, last + 1, now);
}

// journald's side of the ring: copy frames into the journal in sequence, group-commit, and
// only then release the ring slots. Never consumes past what is durable.
class Consumer {
public:
    Consumer(Ring& ring, sup::NodeControl& nc) : ring_(ring), nc_(nc) {}

    // SUP-04 (Group C decision 5): journald replication. Every record that became durable is
    // also offered to each core slot's replica ring while that slot is a standby (never
    // blocking: a full ring drops the record and the standby catches the range up from disk).
    // One SPSC ring per core slot: two standbys (the standby slot and a just-restarted core)
    // can follow the journal at the same time.
    void set_replicas(Ring* core_slot, Ring* standby_slot) noexcept {
        replica_[0] = core_slot;
        replica_[1] = standby_slot;
    }

    bool open(const std::string& dir, uint64_t now) {
        if (!resume(j_, ring_, dir, now)) {
            return false;
        }
        appended_ = durable_ = synced(ring_);
        last_commit_ns_ = now;
        publish();
        return true;
    }

    // Returns records appended, or -1 on a fatal error (already latched as a fault).
    int step(uint64_t now, int max_records = 512, uint64_t commit_every_ns = 200'000, uint64_t commit_batch = 1024) {
        const uint64_t end = tail(ring_);
        int n = 0;
        while (appended_ < end && n < max_records) {
            const Frame f = frame_at(ring_, appended_ + 1);
            if (f.header.seq != appended_ + 1 || f.len > sizeof(f.data) ||
                j_.append(f.header.ts_ns, f.kind, f.data, f.len) != appended_ + 1) {
                fault(nc_);
                return -1;
            }
            ++appended_;
            ++n;
        }
        nc_.journal_appended.store(appended_, std::memory_order_relaxed);
        const bool drained = appended_ == tail(ring_);
        if (appended_ > durable_ &&
            (drained || appended_ - durable_ >= commit_batch || now - last_commit_ns_ >= commit_every_ns)) {
            if (!commit(now)) {
                return -1;
            }
        }
        return n;
    }

    // Fault injection (chaos S10N): commit what is appended, then allocate the next segment now.
    // A failure latches the journal fault exactly like a failed rollover inside step().
    bool roll(uint64_t now) {
        if (!commit(now) || !j_.roll(now)) {
            fault(nc_);
            return false;
        }
        return true;
    }

    bool commit(uint64_t now) {
        if (appended_ == durable_) {
            return true;
        }
        if (!j_.flush_sync()) {
            fault(nc_);
            return false;
        }
        const uint64_t first_new = durable_ + 1;
        durable_ = appended_;
        last_commit_ns_ = now;
        ++commits_;
        publish();  // durable on disk before any replica sees it: a standby's disk catch-up always covers a gap
        // Frames are copied out before the tap slots are released below.
        const std::size_t primary = nc_.ha_primary_slot.load(std::memory_order_acquire) == sup::kSlotCore ? 0U : 1U;
        for (std::size_t i = 0; i < 2; ++i) {
            if (replica_[i] == nullptr || i == primary) {
                continue;  // the primary needs no replica
            }
            for (uint64_t seq = first_new; seq <= durable_; ++seq) {
                const Frame f = frame_at(ring_, seq);
                if (replica_[i]->try_push(f)) {
                    nc_.ha_repl_published.fetch_add(1, std::memory_order_relaxed);
                } else {
                    nc_.ha_repl_dropped.fetch_add(1, std::memory_order_relaxed);
                }
            }
        }
        ring_.control()->read_idx.store(durable_ * 2, std::memory_order_release);
        return true;
    }

    [[nodiscard]] uint64_t appended() const { return appended_; }
    [[nodiscard]] uint64_t durable() const { return durable_; }
    [[nodiscard]] uint64_t commits() const { return commits_; }
    [[nodiscard]] Journal& journal() { return j_; }

private:
    void publish() {
        nc_.journal_durable.store(durable_, std::memory_order_release);
        nc_.journal_commits.store(commits_, std::memory_order_relaxed);
        nc_.journal_segments.store(j_.current_segment_id() + 1, std::memory_order_relaxed);
    }
    Ring& ring_;
    sup::NodeControl& nc_;
    Journal j_;
    Ring* replica_[2]{nullptr, nullptr};
    uint64_t appended_{0}, durable_{0}, last_commit_ns_{0}, commits_{0};
};

// Durable records (from_seq, through] from the journal directory, in order. Returns the last
// applied seq, or ~0 on a gap / undecodable record / apply failure. apply(ts, kind, payload, bytes).
template <class Apply>
uint64_t apply_durable(const std::string& dir, uint64_t from_seq, uint64_t through, Apply apply) {
    if (through <= from_seq) {
        return from_seq;
    }
    uint64_t count = from_seq;
    bool valid = true;
    const auto scan = Journal::scan_directory(dir, [&](uint64_t seq, uint64_t ts, Kind k, const uint8_t* p, uint16_t n) {
        valid = valid && seq == ++count && apply(ts, k, p, n);
    }, from_seq, through);
    if (!valid || scan.status != persistence::JournalScanStatus::OK || count != through) {
        return ~0ULL;
    }
    return count;
}

// No other producer while the replacement core replays. Even if journald
// advances its cursor concurrently, none of these SHM bytes can be reused.
// from_seq > 0: records 1..from_seq are already applied (hot standby / snapshot).
template <class Apply>
bool restore(Ring& ring, const std::string& dir, Apply apply, uint64_t from_seq = 0) {
    const auto last = tail(ring);
    const auto ack = synced(ring);
    if (ack > last || last - ack > frames(ring) || from_seq > last) {
        return false;
    }
    if (from_seq < ack && apply_durable(dir, from_seq, ack, apply) != ack) {
        return false;
    }
    for (uint64_t seq = std::max(ack, from_seq) + 1; seq <= last; ++seq) {
        const Frame f = frame_at(ring, seq);
        if (f.header.seq != seq || f.len > sizeof(f.data) || !apply(f.header.ts_ns, f.kind, f.data, f.len)) {
            return false;
        }
    }
    return true;
}

}  // namespace llts::capture
