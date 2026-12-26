#pragma once

#include <dirent.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "llts/common/platform.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::persistence {

// ---------------- Hardware-Accelerated / Portable Castagnoli CRC32C ----------------

namespace detail {

[[nodiscard]] constexpr std::array<uint32_t, 256> make_crc32c_table() noexcept {
    std::array<uint32_t, 256> tbl{};
    constexpr uint32_t kPoly = 0x82F63B78U;  // Castagnoli reflected polynomial
    for (uint32_t i = 0; i < 256U; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) {
            c = ((c & 1U) != 0U) ? (kPoly ^ (c >> 1U)) : (c >> 1U);
        }
        tbl[i] = c;
    }
    return tbl;
}

inline constexpr std::array<uint32_t, 256> kCrc32cTable = make_crc32c_table();

}  // namespace detail

// Pure-software portable Castagnoli CRC32C (100% bit-identical to ARMv8 CRC32C hardware).
[[nodiscard]] inline uint32_t crc32c_sw(uint32_t crc, const uint8_t* data,
                                        std::size_t len) noexcept {
    uint32_t c = ~crc;
    for (std::size_t i = 0; i < len; ++i) {
        c = detail::kCrc32cTable[(c ^ data[i]) & 0xFFU] ^ (c >> 8U);
    }
    return ~c;
}

// Fast Castagnoli CRC32C: uses ARMv8 hardware `__builtin_arm_crc32c*` when available!
[[nodiscard]] inline uint32_t crc32c_update(uint32_t crc, const uint8_t* data,
                                            std::size_t len) noexcept {
    if (data == nullptr || len == 0) {
        return crc;
    }
#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
    uint32_t c = ~crc;
    std::size_t i = 0;
    while (i + 8U <= len) {
        uint64_t v = 0;
        std::memcpy(&v, data + i, 8U);
        c = __builtin_arm_crc32cd(c, v);
        i += 8U;
    }
    if (i + 4U <= len) {
        uint32_t v = 0;
        std::memcpy(&v, data + i, 4U);
        c = __builtin_arm_crc32cw(c, v);
        i += 4U;
    }
    if (i + 2U <= len) {
        uint16_t v = 0;
        std::memcpy(&v, data + i, 2U);
        c = __builtin_arm_crc32ch(c, v);
        i += 2U;
    }
    if (i < len) {
        c = __builtin_arm_crc32cb(c, data[i]);
    }
    return ~c;
#else
    return crc32c_sw(crc, data, len);
#endif
}

// ---------------- Segmented mmap Journal Format ----------------

inline constexpr std::array<char, 8> kSegMagic = {'L', 'L', 'T', 'S', 'S', 'E', 'G', '2'};
inline constexpr uint32_t kSegFormatVersion = 2;
inline constexpr uint32_t kRecordCommitMagic = 0xC0AA17EDU;

enum class DurabilityMode : uint8_t {
    AsyncMmap = 0,  // Fast path writes mmap + commit marker; background warm thread syncs
    StrictWal = 1,  // Synchronously msync(MS_SYNC) before releasing order to wire!
};

enum class SegmentedRecordKind : uint16_t {
    NONE = 0,
    MD_WIRE_DATAGRAM = 1,
    EXEC_WIRE_FRAME = 2,
    ORDER_INTENT_WAL = 3,
    ORDER_EXEC_APPLIED = 4,
    CONTROL_APPLIED = 5,
    RECONCILE_CORRECTION = 6,
    SNAPSHOT_MARKER = 7,
    // Node capture v1. Canonical orders/reports above retain their 64-byte payloads.
    CORE_START = 8,
    MARKET_READ,
    STRATEGY_INPUT,
    STRATEGY_OUTPUT,
    ADOPT_ORDER,
    RECON_REQUEST,
    RECON_ROW,
    RECON_END,
    CONTROL_IGNORED,
    CORE_STATE,
    GAP,
    MD_START,
    MD_A,
    MD_B,
    MD_POLL,
    MD_REQUEST,
    MD_SNAPSHOT_HEADER,
    MD_SNAPSHOT_ORDERS,
    MD_SNAPSHOT_END,
    MD_END,
    // GW-01 (Group C decision 3): a venue drop-copy fill the core consumed (OnVenue<ExecutionReport>).
    DROP_COPY,
    // HAL-01 (Group C decision 6): hardware fast path. A bank flip the core published
    // (core::HwPublish) and a device audit event the core consumed (protocol::HwAuditEvent).
    HW_PUBLISH,
    HW_AUDIT,
    // md-gw found that a valid book gets nothing new: packets arrive but none is / nothing arrives.
    MD_STALLED,
    MD_SILENT,
    // md-gw itself stood still: what it holds and what waits for it may be old.
    MD_PAUSED,
};

struct alignas(64) SegmentFileHeader {
    char magic[8];
    uint32_t format_version;
    uint32_t segment_id;
    uint64_t schema_hash;
    uint64_t start_seq;
    uint64_t created_ts_ns;
    uint64_t segment_capacity;
    uint32_t flags;
    uint32_t header_crc32c;
    uint64_t reserved;
};
static_assert(sizeof(SegmentFileHeader) == 64);
static_assert(std::is_trivially_copyable_v<SegmentFileHeader>);

struct SegmentRecordHeader {
    uint64_t seq;
    uint64_t ts_ns;
    uint16_t kind;
    uint16_t payload_len;
    uint32_t crc32c;        // CRC32C over (seq, ts_ns, kind, payload_len) + payload
    uint32_t commit_magic;  // Written LAST with release fence (kRecordCommitMagic when committed)
    uint32_t reserved;
};
static_assert(sizeof(SegmentRecordHeader) == 32);
static_assert(std::is_trivially_copyable_v<SegmentRecordHeader>);

[[nodiscard]] inline uint32_t compute_seg_header_crc(const SegmentFileHeader& h) noexcept {
    return crc32c_update(0U, reinterpret_cast<const uint8_t*>(&h),
                         offsetof(SegmentFileHeader, header_crc32c));
}

[[nodiscard]] inline uint32_t compute_seg_record_crc(const SegmentRecordHeader& rh,
                                                     const uint8_t* payload) noexcept {
    uint32_t crc = crc32c_update(0U, reinterpret_cast<const uint8_t*>(&rh),
                                 offsetof(SegmentRecordHeader, crc32c));
    if (rh.payload_len > 0 && payload != nullptr) {
        crc = crc32c_update(crc, payload, rh.payload_len);
    }
    return crc;
}

[[nodiscard]] inline constexpr std::size_t align_up_8(std::size_t n) noexcept {
    return (n + 7U) & ~std::size_t{7U};
}

[[nodiscard]] inline std::size_t align_up_page(std::size_t n) noexcept {
    const std::size_t page = os_page_size();
    return ((n + page - 1U) / page) * page;
}

[[nodiscard]] inline std::string make_segment_path(const std::string& dir, uint32_t seg_id) {
    char name[64];
    std::snprintf(name, sizeof(name), "/seg_%06u.lltsj", seg_id);
    return dir + name;
}

enum class JournalScanStatus : uint8_t {
    OK = 0,
    OK_TAIL_TRUNCATED = 1,   // Safely skipped uncommitted crash tail; recovery may proceed
    MID_LOG_CORRUPTION = 2,  // Corruption detected in middle of log; REFUSE blind unlock!
    SCHEMA_MISMATCH = 3,
    IO_ERROR = 4,
    FORMAT_MISMATCH = 5,  // Valid segment header written by another on-disk format version
};

struct JournalScanResult {
    JournalScanStatus status{JournalScanStatus::OK};
    uint64_t records_recovered{0};
    uint64_t last_valid_seq{0};
    uint32_t segments_scanned{0};
    bool uncommitted_tail_skipped{false};
    uint32_t affected_segment_id{0};
    std::size_t affected_offset{0};
};

// Reading a whole log can take long, and the process does nothing else meanwhile. One that is watched sets this
// (once, before it starts a thread) to show that it goes on: called per segment and every kScanProgressRecords.
struct ScanProgress {
    void (*fn)(void*){nullptr};
    void* ctx{nullptr};
    void operator()() const {
        if (fn != nullptr) {
            fn(ctx);
        }
    }
};
inline constinit ScanProgress scan_progress{};
inline constexpr uint64_t kScanProgressRecords = 4096;

// Pre-allocated Rolling Segmented mmap Event Journal:
//   - Pre-allocates & pre-touches fixed-size page-aligned segment files via `mmap(MAP_SHARED)`
//   - Switchable `DurabilityMode::AsyncMmap` vs `DurabilityMode::StrictWal`
//   - Hardware CRC32C + atomic release commit marker for crash-safe tail detection
class MmapSegmentedJournal {
public:
    struct Config {
        std::string directory;
        std::size_t segment_size_bytes{4U * 1024U * 1024U};  // 4 MB default
        DurabilityMode mode{DurabilityMode::AsyncMmap};
        bool strict_fsync{false};  // Extra fsync after msync(MS_SYNC) in StrictWal mode
        bool exclusive{false};  // never truncate an existing node capture
        bool sync_on_roll{true};  // false: roll with MS_ASYNC only (writer thread never blocks on disk)
    };

    MmapSegmentedJournal() noexcept = default;
    ~MmapSegmentedJournal() noexcept { close(); }

    MmapSegmentedJournal(const MmapSegmentedJournal&) = delete;
    MmapSegmentedJournal& operator=(const MmapSegmentedJournal&) = delete;

    [[nodiscard]] bool open(const Config& cfg, uint64_t start_seq = 1,
                            uint64_t created_ts_ns = 0) {
        close();
        cfg_ = cfg;
        cfg_.segment_size_bytes =
            align_up_page((cfg.segment_size_bytes >= 65536U) ? cfg.segment_size_bytes : 65536U);

        // Ensure directory exists (ignore EEXIST).
        (void)::mkdir(cfg_.directory.c_str(), 0755);

        next_seq_ = (start_seq > 0) ? start_seq : 1ULL;
        current_seg_id_ = 0;
        total_records_written_ = 0;
        total_bytes_written_ = 0;
        durable_seq_.store(0, std::memory_order_release);
        unflushed_bytes_.store(0, std::memory_order_release);
        unflushed_records_.store(0, std::memory_order_release);

        return open_new_segment(0, next_seq_, created_ts_ns);
    }

    // Resume writing after a crash recovery scan (starts a new clean segment at next_seg_id).
    [[nodiscard]] bool open_next_segment_after_recovery(const Config& cfg, uint32_t next_seg_id,
                                                        uint64_t next_seq,
                                                        uint64_t created_ts_ns = 0) {
        close();
        cfg_ = cfg;
        cfg_.segment_size_bytes =
            align_up_page((cfg.segment_size_bytes >= 65536U) ? cfg.segment_size_bytes : 65536U);
        (void)::mkdir(cfg_.directory.c_str(), 0755);
        next_seq_ = (next_seq > 0) ? next_seq : 1ULL;
        current_seg_id_ = next_seg_id;
        durable_seq_.store((next_seq_ > 0) ? (next_seq_ - 1ULL) : 0ULL, std::memory_order_release);
        unflushed_bytes_.store(0, std::memory_order_release);
        unflushed_records_.store(0, std::memory_order_release);
        return open_new_segment(next_seg_id, next_seq_, created_ts_ns);
    }

    void set_durability_mode(DurabilityMode mode) noexcept { cfg_.mode = mode; }
    [[nodiscard]] DurabilityMode durability_mode() const noexcept { return cfg_.mode; }

    // Append one record to the active mmap segment (automatically rolls when full).
    // Returns assigned sequence number (> 0) on success, 0 on error.
    [[nodiscard]] uint64_t append(uint64_t ts_ns, SegmentedRecordKind kind, const uint8_t* payload,
                                  uint16_t payload_len) {
        if (LLTS_UNLIKELY(mapped_ == nullptr)) {
            return 0;
        }
        const std::size_t rec_total = align_up_8(sizeof(SegmentRecordHeader) + payload_len);
        if (LLTS_UNLIKELY(sizeof(SegmentFileHeader) + rec_total > seg_capacity_)) {
            return 0;
        }

        if (LLTS_UNLIKELY(write_offset_ + rec_total > seg_capacity_)) {
            // Flush current segment and roll to next segment!
            if (cfg_.sync_on_roll ? !flush_sync() : !flush_async()) {
                return 0;
            }
            if (!open_new_segment(current_seg_id_ + 1U, next_seq_, ts_ns)) {
                return 0;
            }
        }

        const uint64_t seq = next_seq_++;
        SegmentRecordHeader rh{
            .seq = seq,
            .ts_ns = ts_ns,
            .kind = static_cast<uint16_t>(kind),
            .payload_len = payload_len,
            .crc32c = 0,
            .commit_magic = 0,
            .reserved = 0,
        };
        rh.crc32c = compute_seg_record_crc(rh, payload);

        uint8_t* dst = mapped_ + write_offset_;
        std::memcpy(dst, &rh, offsetof(SegmentRecordHeader, commit_magic));
        if (payload_len > 0 && payload != nullptr) {
            std::memcpy(dst + sizeof(SegmentRecordHeader), payload, payload_len);
        }
        // Zero any 8-byte alignment padding bytes.
        const std::size_t raw_len = sizeof(SegmentRecordHeader) + payload_len;
        if (rec_total > raw_len) {
            std::memset(dst + raw_len, 0, rec_total - raw_len);
        }

        // Write commit_magic LAST with release semantics so readers/recovery see complete payload!
        auto* commit_ptr = reinterpret_cast<std::atomic<uint32_t>*>(
            dst + offsetof(SegmentRecordHeader, commit_magic));
        commit_ptr->store(kRecordCommitMagic, std::memory_order_release);

        const std::size_t rec_start = write_offset_;
        write_offset_ += rec_total;
        bg_offset_.store(write_offset_, std::memory_order_release);  // stlr: no fence cost
        ++total_records_written_;
        total_bytes_written_ += rec_total;

        if (cfg_.mode == DurabilityMode::StrictWal) {
            if (!sync_range(rec_start, rec_total)) {
                return 0;
            }
            durable_seq_.store(seq, std::memory_order_release);
            unflushed_bytes_.store(0, std::memory_order_release);
            unflushed_records_.store(0, std::memory_order_release);
        } else {
            unflushed_bytes_.fetch_add(rec_total, std::memory_order_relaxed);
            unflushed_records_.fetch_add(1, std::memory_order_relaxed);
        }
        return seq;
    }

    // Helper: append trivially copyable POD struct directly.
    template <typename PodT>
    [[nodiscard]] uint64_t append_pod(uint64_t ts_ns, SegmentedRecordKind kind,
                                      const PodT& pod) {
        static_assert(std::is_trivially_copyable_v<PodT>);
        static_assert(sizeof(PodT) <= 65535U);
        return append(ts_ns, kind, reinterpret_cast<const uint8_t*>(&pod),
                      static_cast<uint16_t>(sizeof(PodT)));
    }

    // Flush dirty mmap pages asynchronously (non-blocking warm path).
    bool flush_async() noexcept {
        if (mapped_ == nullptr || write_offset_ == 0) {
            return true;
        }
        const std::size_t len = align_up_page(write_offset_);
        const std::size_t clamped = (len <= seg_capacity_) ? len : seg_capacity_;
        return ::msync(mapped_, clamped, MS_ASYNC) == 0;
    }

    // Flush dirty mmap pages synchronously to storage.
    bool flush_sync() noexcept {
        if (mapped_ == nullptr || write_offset_ == 0) {
            return true;
        }
        const std::size_t len = align_up_page(write_offset_);
        const std::size_t clamped = (len <= seg_capacity_) ? len : seg_capacity_;
        if (::msync(mapped_, clamped, MS_SYNC) != 0) {
            return false;
        }
        if (cfg_.strict_fsync && fd_ >= 0) {
            if (::fsync(fd_) != 0) {
                return false;
            }
        }
        if (next_seq_ > 1) {
            durable_seq_.store(next_seq_ - 1ULL, std::memory_order_release);
        }
        unflushed_bytes_.store(0, std::memory_order_release);
        unflushed_records_.store(0, std::memory_order_release);
        return true;
    }

    // Optional background warm flusher thread for AsyncMmap mode.
    void start_background_flusher(uint32_t interval_us = 2000) {
        stop_background_flusher();
        bg_stop_.store(false, std::memory_order_release);
        bg_thread_ = std::thread([this, interval_us]() {
            while (!bg_stop_.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::microseconds(interval_us));
                if (unflushed_bytes_.load(std::memory_order_acquire) > 0) {
                    bg_flush_async();
                }
            }
        });
    }

    void stop_background_flusher() {
        bg_stop_.store(true, std::memory_order_release);
        if (bg_thread_.joinable()) {
            bg_thread_.join();
        }
    }

    void close() noexcept {
        stop_background_flusher();
        if (mapped_ != nullptr) {
            (void)flush_sync();
            (void)::munmap(mapped_, seg_capacity_);
            mapped_ = nullptr;
        }
        if (fd_ >= 0) {
            (void)::close(fd_);
            fd_ = -1;
        }
        seg_capacity_ = 0;
        write_offset_ = 0;
    }

    // Simulate an instant process crash (`kill -9` without closing/flushing!) by unmapping
    // cleanly in test harness without calling `flush_sync()` (optional raw corruption helper).
    void simulate_abrupt_drop() noexcept {
        stop_background_flusher();
        if (mapped_ != nullptr) {
            (void)::munmap(mapped_, seg_capacity_);
            mapped_ = nullptr;
        }
        if (fd_ >= 0) {
            (void)::close(fd_);
            fd_ = -1;
        }
    }

    [[nodiscard]] uint32_t current_segment_id() const noexcept { return current_seg_id_; }
    [[nodiscard]] std::size_t current_write_offset() const noexcept { return write_offset_; }
    [[nodiscard]] uint64_t next_seq() const noexcept { return next_seq_; }
    [[nodiscard]] uint64_t durable_seq() const noexcept {
        return durable_seq_.load(std::memory_order_acquire);
    }
    [[nodiscard]] uint64_t total_records_written() const noexcept { return total_records_written_; }
    [[nodiscard]] uint64_t total_bytes_written() const noexcept { return total_bytes_written_; }
    [[nodiscard]] uint64_t unflushed_bytes() const noexcept {
        return unflushed_bytes_.load(std::memory_order_acquire);
    }
    [[nodiscard]] uint64_t unflushed_records() const noexcept {
        return unflushed_records_.load(std::memory_order_acquire);
    }
    [[nodiscard]] std::string current_segment_path() const {
        return make_segment_path(cfg_.directory, current_seg_id_);
    }

    // ---------------- Crash-Safe Recovery Scanner ----------------
    // Scans all segments in `dir` in ascending segment_id order:
    //   - Validates SegmentFileHeader magic, SCHEMA_HASH, and CRC32C.
    //   - Validates every record's commit_magic and CRC32C.
    //   - Distinguishes "Uncommitted Tail" (crash mid-write at the very end -> safe skip)
    //     from "Mid-Log Corruption" (damaged record followed by valid committed records -> error!).
    template <typename OnRecordFn>
    [[nodiscard]] static JournalScanResult scan_directory(const std::string& dir,
                                                          OnRecordFn&& on_record,
                                                          uint64_t min_seq_exclusive = 0,
                                                          uint64_t through = UINT64_MAX) {
        JournalScanResult res{};
        if (through == 0) {
            return res;
        }
        std::vector<std::pair<uint32_t, std::string>> segs = list_segments(dir);
        if (segs.empty()) {
            return res;
        }

        // Pre-check which segments contain at least one valid committed record (for tail vs mid-log).
        std::vector<bool> seg_has_committed(segs.size(), false);
        for (std::size_t idx = 0; through == UINT64_MAX && idx < segs.size(); ++idx) {
            seg_has_committed[idx] = segment_has_any_committed_record(segs[idx].second);
            scan_progress();
        }

        uint64_t expected = 0;
        for (std::size_t s_idx = 0; s_idx < segs.size(); ++s_idx) {
            const uint32_t seg_id = segs[s_idx].first;
            const std::string& path = segs[s_idx].second;
            ++res.segments_scanned;
            scan_progress();

            bool any_later_seg_committed = false;
            for (std::size_t k = s_idx + 1U; k < segs.size(); ++k) {
                if (seg_has_committed[k]) {
                    any_later_seg_committed = true;
                    break;
                }
            }

            const int fd = ::open(path.c_str(), O_RDONLY);
            if (fd < 0) {
                res.status = JournalScanStatus::IO_ERROR;
                res.affected_segment_id = seg_id;
                return res;
            }
            struct stat st {};
            if (::fstat(fd, &st) != 0 || st.st_size < static_cast<off_t>(sizeof(SegmentFileHeader))) {
                ::close(fd);
                res.status = JournalScanStatus::MID_LOG_CORRUPTION;
                res.affected_segment_id = seg_id;
                res.affected_offset = 0;
                return res;
            }
            const std::size_t file_len = static_cast<std::size_t>(st.st_size);
            void* raw = ::mmap(nullptr, file_len, PROT_READ, MAP_PRIVATE, fd, 0);
            ::close(fd);
            if (raw == MAP_FAILED) {
                res.status = JournalScanStatus::IO_ERROR;
                res.affected_segment_id = seg_id;
                return res;
            }
            const auto* base = static_cast<const uint8_t*>(raw);

            SegmentFileHeader hdr{};
            std::memcpy(&hdr, base, sizeof(hdr));
            if (std::memcmp(hdr.magic, kSegMagic.data(), kSegMagic.size()) == 0 &&
                compute_seg_header_crc(hdr) == hdr.header_crc32c && hdr.format_version != kSegFormatVersion) {
                (void)::munmap(raw, file_len);
                res.status = JournalScanStatus::FORMAT_MISMATCH;
                res.affected_segment_id = seg_id;
                return res;
            }
            // Segment ids must be dense from 0 and each segment must start exactly where the
            // previous one ended: a missing or reordered segment is corruption, not a short log.
            if (std::memcmp(hdr.magic, kSegMagic.data(), kSegMagic.size()) != 0 ||
                hdr.format_version != kSegFormatVersion || hdr.segment_id != seg_id || seg_id != s_idx ||
                hdr.segment_capacity != file_len || hdr.start_seq == 0 ||
                (s_idx > 0 && hdr.start_seq != expected) ||
                compute_seg_header_crc(hdr) != hdr.header_crc32c) {
                (void)::munmap(raw, file_len);
                res.status = JournalScanStatus::MID_LOG_CORRUPTION;
                res.affected_segment_id = seg_id;
                res.affected_offset = 0;
                return res;
            }
            if (hdr.schema_hash != protocol::kSchemaHash) {
                (void)::munmap(raw, file_len);
                res.status = JournalScanStatus::SCHEMA_MISMATCH;
                res.affected_segment_id = seg_id;
                res.affected_offset = 0;
                return res;
            }

            expected = hdr.start_seq;
            std::size_t pos = sizeof(SegmentFileHeader);
            while (pos + sizeof(SegmentRecordHeader) <= file_len) {
                SegmentRecordHeader rh{};
                std::memcpy(&rh, base + pos, sizeof(rh));

                // Clean zero-filled unused tail at end of segment
                if (rh.commit_magic == 0 && rh.seq == 0 && rh.ts_ns == 0 && rh.kind == 0 &&
                    rh.payload_len == 0 && rh.crc32c == 0) {
                    // Verify no committed records lurk after this zero hole in the same segment!
                    if (has_committed_after(base, pos + sizeof(SegmentRecordHeader), file_len)) {
                        (void)::munmap(raw, file_len);
                        res.status = JournalScanStatus::MID_LOG_CORRUPTION;
                        res.affected_segment_id = seg_id;
                        res.affected_offset = pos;
                        return res;
                    }
                    break;  // Clean end of segment
                }

                // Check commit marker, bounds, and CRC32C
                const bool bounds_ok =
                    (sizeof(SegmentRecordHeader) + rh.payload_len <= file_len - pos);
                const bool commit_ok = (rh.commit_magic == kRecordCommitMagic);
                bool crc_ok = false;
                if (bounds_ok && commit_ok) {
                    const uint8_t* payload = base + pos + sizeof(SegmentRecordHeader);
                    crc_ok = (compute_seg_record_crc(rh, payload) == rh.crc32c);
                }

                if (!commit_ok || !bounds_ok || !crc_ok) {
                    // Distinguish Uncommitted Crash Tail vs Mid-Log Corruption!
                    const std::size_t scan_from =
                        bounds_ok ? (pos + align_up_8(sizeof(SegmentRecordHeader) + rh.payload_len))
                                  : (pos + sizeof(SegmentRecordHeader));
                    const bool later_in_seg = has_committed_after(base, scan_from, file_len);
                    (void)::munmap(raw, file_len);

                    if (later_in_seg || any_later_seg_committed) {
                        res.status = JournalScanStatus::MID_LOG_CORRUPTION;
                        res.affected_segment_id = seg_id;
                        res.affected_offset = pos;
                        return res;
                    }
                    res.status = JournalScanStatus::OK_TAIL_TRUNCATED;
                    res.uncommitted_tail_skipped = true;
                    res.affected_segment_id = seg_id;
                    res.affected_offset = pos;
                    return res;
                }

                const uint8_t* payload = base + pos + sizeof(SegmentRecordHeader);
                if (rh.seq != expected++) {
                    (void)::munmap(raw, file_len);
                    res.status = JournalScanStatus::MID_LOG_CORRUPTION;
                    res.affected_segment_id = seg_id;
                    res.affected_offset = pos;
                    return res;
                }
                if (LLTS_UNLIKELY(rh.seq % kScanProgressRecords == 0)) {
                    scan_progress();
                }
                if (rh.seq > min_seq_exclusive) {
                    on_record(rh.seq, rh.ts_ns, static_cast<SegmentedRecordKind>(rh.kind), payload,
                              rh.payload_len);
                    ++res.records_recovered;
                }
                if (rh.seq > res.last_valid_seq) {
                    res.last_valid_seq = rh.seq;
                }
                // Hot restart reads only the acknowledged immutable prefix. Do not
                // inspect the next record while journald may be filling it.
                if (rh.seq == through) {
                    (void)::munmap(raw, file_len);
                    return res;
                }
                pos += align_up_8(sizeof(SegmentRecordHeader) + rh.payload_len);
            }

            (void)::munmap(raw, file_len);
        }

        return res;
    }

    // Seal the current segment and allocate the next one now, exactly as append() does when a
    // record no longer fits (fault injection: "the disk is full from here on"). On failure the
    // journal has no open segment and every later append fails.
    bool roll(uint64_t ts_ns) {
        if (mapped_ == nullptr) {
            return false;
        }
        if (cfg_.sync_on_roll ? !flush_sync() : !flush_async()) {
            return false;
        }
        return open_new_segment(current_seg_id_ + 1U, next_seq_, ts_ns);
    }

private:
    // Background flusher entry point. It never touches the writer-owned `write_offset_`; it
    // reads the release-published `bg_offset_` and holds `seg_mu_` so a concurrent segment roll
    // (munmap + remap, done by the writer under the same mutex) cannot pull the mapping away
    // mid-msync. The append fast path itself never takes the mutex.
    void bg_flush_async() noexcept {
        std::lock_guard<std::mutex> lk(seg_mu_);
        const std::size_t off = bg_offset_.load(std::memory_order_acquire);
        if (mapped_ == nullptr || off == 0) {
            return;
        }
        const std::size_t len = align_up_page(off);
        (void)::msync(mapped_, (len <= seg_capacity_) ? len : seg_capacity_, MS_ASYNC);
    }

    bool open_new_segment(uint32_t seg_id, uint64_t start_seq, uint64_t created_ts_ns) {
        std::lock_guard<std::mutex> lk(seg_mu_);
        if (mapped_ != nullptr) {
            (void)::munmap(mapped_, seg_capacity_);
            mapped_ = nullptr;
        }
        if (fd_ >= 0) {
            (void)::close(fd_);
            fd_ = -1;
        }

        // ARC-04: format segment path on the stack so segment rollover on hot roles does not allocate.
        char path[4096];
        const int pn = std::snprintf(path, sizeof(path), "%s/seg_%06u.lltsj", cfg_.directory.c_str(), seg_id);
        if (pn <= 0 || static_cast<std::size_t>(pn) >= sizeof(path)) {
            return false;
        }
        fd_ = ::open(path, O_RDWR | O_CREAT | (cfg_.exclusive ? O_EXCL : O_TRUNC), 0644);
        if (fd_ < 0) {
            return false;
        }
        // A segment that cannot be allocated (disk full, file-size limit) or mapped is removed
        // again when this call created it (exclusive mode), so a failed rollover never leaves
        // an empty segment that a reader would take for a damaged one.
        const auto fail_new_segment = [&] {
            ::close(fd_);
            fd_ = -1;
            if (cfg_.exclusive) {
                (void)::unlink(path);
            }
            return false;
        };
        if (::ftruncate(fd_, static_cast<off_t>(cfg_.segment_size_bytes)) != 0) {
            return fail_new_segment();
        }

        void* ptr = ::mmap(nullptr, cfg_.segment_size_bytes, PROT_READ | PROT_WRITE, MAP_SHARED,
                           fd_, 0);
        if (ptr == MAP_FAILED) {
            return fail_new_segment();
        }

        mapped_ = static_cast<uint8_t*>(ptr);
        seg_capacity_ = cfg_.segment_size_bytes;
        current_seg_id_ = seg_id;

        // Pre-touch first page & write SegmentFileHeader.
        SegmentFileHeader hdr{};
        std::memcpy(hdr.magic, kSegMagic.data(), kSegMagic.size());
        hdr.format_version = kSegFormatVersion;
        hdr.segment_id = seg_id;
        hdr.schema_hash = protocol::kSchemaHash;
        hdr.start_seq = start_seq;
        hdr.created_ts_ns = created_ts_ns;
        hdr.segment_capacity = seg_capacity_;
        hdr.flags = static_cast<uint32_t>(cfg_.mode);
        hdr.header_crc32c = compute_seg_header_crc(hdr);
        hdr.reserved = 0;

        std::memcpy(mapped_, &hdr, sizeof(hdr));
        write_offset_ = sizeof(SegmentFileHeader);
        bg_offset_.store(write_offset_, std::memory_order_release);

        if (cfg_.mode == DurabilityMode::StrictWal) {
            return sync_range(0, sizeof(hdr));
        }
        return true;
    }

    bool sync_range(std::size_t offset, std::size_t len) noexcept {
        if (mapped_ == nullptr || len == 0) {
            return false;
        }
        const std::size_t page = os_page_size();
        const std::size_t aligned_off = (offset / page) * page;
        const std::size_t end_off = offset + len;
        const std::size_t aligned_len = align_up_page(end_off - aligned_off);
        const std::size_t clamped_len =
            (aligned_off + aligned_len <= seg_capacity_) ? aligned_len : (seg_capacity_ - aligned_off);
        if (::msync(mapped_ + aligned_off, clamped_len, MS_SYNC) != 0) {
            return false;
        }
        if (cfg_.strict_fsync && fd_ >= 0) {
            return ::fsync(fd_) == 0;
        }
        return true;
    }

    [[nodiscard]] static bool has_committed_after(const uint8_t* base, std::size_t start_off,
                                                  std::size_t file_len) noexcept {
        // Scan 8-byte aligned candidate record headers for a valid committed record!
        const std::size_t aligned = align_up_8(start_off);
        for (std::size_t p = aligned; p + sizeof(SegmentRecordHeader) <= file_len; p += 8U) {
            SegmentRecordHeader cand{};
            std::memcpy(&cand, base + p, sizeof(cand));
            if (cand.commit_magic == kRecordCommitMagic && cand.seq > 0 &&
                sizeof(SegmentRecordHeader) + cand.payload_len <= file_len - p) {
                const uint8_t* payload = base + p + sizeof(SegmentRecordHeader);
                if (compute_seg_record_crc(cand, payload) == cand.crc32c) {
                    return true;
                }
            }
        }
        return false;
    }

public:
    [[nodiscard]] static bool segment_has_any_committed_record(const std::string& path) {
        const int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) {
            return false;
        }
        struct stat st {};
        if (::fstat(fd, &st) != 0 || st.st_size < static_cast<off_t>(sizeof(SegmentFileHeader))) {
            ::close(fd);
            return false;
        }
        const std::size_t file_len = static_cast<std::size_t>(st.st_size);
        void* raw = ::mmap(nullptr, file_len, PROT_READ, MAP_PRIVATE, fd, 0);
        ::close(fd);
        if (raw == MAP_FAILED) {
            return false;
        }
        const bool found =
            has_committed_after(static_cast<const uint8_t*>(raw), sizeof(SegmentFileHeader), file_len);
        (void)::munmap(raw, file_len);
        return found;
    }

    [[nodiscard]] static std::vector<std::pair<uint32_t, std::string>> list_segments(
        const std::string& dir) {
        std::vector<std::pair<uint32_t, std::string>> out;
        DIR* dp = ::opendir(dir.c_str());
        if (dp == nullptr) {
            return out;
        }
        while (const dirent* ent = ::readdir(dp)) {
            unsigned seg_id = 0;
            char tail = '\0';
            if (std::sscanf(ent->d_name, "seg_%u.lltsj%c", &seg_id, &tail) == 1) {
                out.emplace_back(static_cast<uint32_t>(seg_id), dir + "/" + ent->d_name);
            }
        }
        ::closedir(dp);
        std::sort(out.begin(), out.end(),
                  [](const auto& a, const auto& b) { return a.first < b.first; });
        return out;
    }

private:
    Config cfg_{};
    int fd_{-1};
    uint8_t* mapped_{nullptr};
    std::size_t seg_capacity_{0};
    std::size_t write_offset_{0};
    uint32_t current_seg_id_{0};
    uint64_t next_seq_{1};
    uint64_t total_records_written_{0};
    uint64_t total_bytes_written_{0};

    std::atomic<uint64_t> durable_seq_{0};
    std::atomic<uint64_t> unflushed_bytes_{0};
    std::atomic<uint64_t> unflushed_records_{0};

    std::atomic<bool> bg_stop_{true};
    std::thread bg_thread_;
    std::mutex seg_mu_;                       // guards mapped_/seg_capacity_ vs. bg flusher
    std::atomic<std::size_t> bg_offset_{0};  // writer-published flush high-water mark
};

}  // namespace llts::persistence
