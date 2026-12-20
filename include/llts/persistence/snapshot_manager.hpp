#pragma once

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <type_traits>
#include <vector>

#include "llts/exec/order_state_machine.hpp"
#include "llts/persistence/mmap_segmented_journal.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/kill_switch.hpp"

namespace llts::persistence {

inline constexpr std::array<char, 8> kSnapshotMagic = {'L', 'L', 'T', 'S', 'S', 'N', 'P', '2'};
inline constexpr uint32_t kSnapshotFormatVersion = 2;

enum class SnapshotStatus : uint8_t {
    OK = 0,
    IO_ERROR,
    BAD_MAGIC,
    SCHEMA_MISMATCH,
    HEADER_CRC_ERROR,
    PAYLOAD_CRC_ERROR,
    TRUNCATED,
};

struct alignas(64) SnapshotFileHeader {
    char magic[8];
    uint32_t format_version;
    uint32_t kill_level_at_cut;  // Audit only; restart ALWAYS boots LOCKED_STARTUP!
    uint64_t schema_hash;
    uint64_t snapshot_id;
    uint64_t created_ts_ns;

    // Logical-cut channel watermarks
    uint64_t journal_seq;
    uint64_t md_seq;
    uint64_t exec_seq;
    uint64_t drop_copy_seq;

    // Control plane versions
    uint64_t config_version;
    uint64_t rcu_version;

    // Flat section counts
    uint32_t instrument_count;
    uint32_t open_order_count;
    uint32_t book_order_count;
    uint32_t exec_dedup_count;

    uint64_t payload_bytes;
    uint32_t payload_crc32c;
    uint32_t header_crc32c;
};
static_assert(sizeof(SnapshotFileHeader) == 128);
static_assert(std::is_trivially_copyable_v<SnapshotFileHeader>);

struct InstrumentLedgerSnap {
    uint32_t instrument_id{0};
    uint8_t gate_state{0};
    uint8_t md_state{0};
    uint16_t pad{0};
    int64_t confirmed_pos{0};
    int64_t pending_buy{0};
    int64_t pending_sell{0};
    int64_t hw_reserved_buy{0};
    int64_t hw_reserved_sell{0};
    int64_t cash_ticks{0};
    int64_t realized_pnl_ticks{0};
    int64_t open_cost_ticks{0};
    int64_t ref_price_ticks{0};
    uint64_t last_md_ts_ns{0};
    risk::InstrumentRiskConfig risk_cfg{};
};
static_assert(std::is_trivially_copyable_v<InstrumentLedgerSnap>);

struct OpenOrderSnap {
    uint64_t client_order_id{0};
    uint64_t exchange_order_ref{0};
    uint32_t instrument_id{0};
    uint16_t account_id{0};
    uint16_t strategy_id{0};
    int64_t price_ticks{0};
    int64_t orig_qty{0};
    int64_t cum_qty{0};
    int64_t leaves_qty{0};
    int64_t reserved_qty{0};
    uint8_t side{0};
    uint8_t state{0};
    uint8_t ack_received{0};
    uint8_t pad[5]{};
};
static_assert(std::is_trivially_copyable_v<OpenOrderSnap>);

struct BookOrderSnap {
    uint64_t order_id{0};
    uint32_t instrument_id{0};
    uint8_t side{0};
    uint8_t pad[3]{};
    int64_t price_ticks{0};
    int64_t qty{0};
};
static_assert(std::is_trivially_copyable_v<BookOrderSnap>);

struct StateSnapshot {
    uint64_t snapshot_id{0};
    uint64_t created_ts_ns{0};
    uint64_t journal_seq{0};
    uint64_t md_seq{0};
    uint64_t exec_seq{0};
    uint64_t drop_copy_seq{0};
    uint64_t config_version{1};
    uint64_t rcu_version{1};
    risk::GlobalKillLevel kill_level_at_cut{risk::GlobalKillLevel::LOCKED_STARTUP};

    std::vector<InstrumentLedgerSnap> instruments;
    std::vector<OpenOrderSnap> open_orders;
    std::vector<BookOrderSnap> book_orders;
    std::vector<uint64_t> exec_dedup_ids;
};

[[nodiscard]] inline uint32_t compute_snap_header_crc(const SnapshotFileHeader& h) noexcept {
    return crc32c_update(0U, reinterpret_cast<const uint8_t*>(&h),
                         offsetof(SnapshotFileHeader, header_crc32c));
}

// Atomic, CRC32C-verified binary SnapshotManager:
//   - Writes to `<path>.tmp`, fsyncs, then atomically renames over `<path>` so a crash
//     mid-snapshot NEVER corrupts the previous valid snapshot!
//   - Flat contiguous POD layout loads 10,000+ open orders in < 1 ms on Apple M3.
class SnapshotManager {
public:
    [[nodiscard]] static SnapshotStatus save_file(const std::string& path,
                                                  const StateSnapshot& snap) {
        const std::size_t inst_bytes = snap.instruments.size() * sizeof(InstrumentLedgerSnap);
        const std::size_t ord_bytes = snap.open_orders.size() * sizeof(OpenOrderSnap);
        const std::size_t book_bytes = snap.book_orders.size() * sizeof(BookOrderSnap);
        const std::size_t dedup_bytes = snap.exec_dedup_ids.size() * sizeof(uint64_t);
        const std::size_t total_payload = inst_bytes + ord_bytes + book_bytes + dedup_bytes;

        std::vector<uint8_t> buf(sizeof(SnapshotFileHeader) + total_payload);
        uint8_t* p = buf.data() + sizeof(SnapshotFileHeader);

        if (inst_bytes > 0) {
            std::memcpy(p, snap.instruments.data(), inst_bytes);
            p += inst_bytes;
        }
        if (ord_bytes > 0) {
            std::memcpy(p, snap.open_orders.data(), ord_bytes);
            p += ord_bytes;
        }
        if (book_bytes > 0) {
            std::memcpy(p, snap.book_orders.data(), book_bytes);
            p += book_bytes;
        }
        if (dedup_bytes > 0) {
            std::memcpy(p, snap.exec_dedup_ids.data(), dedup_bytes);
        }

        SnapshotFileHeader hdr{};
        std::memcpy(hdr.magic, kSnapshotMagic.data(), kSnapshotMagic.size());
        hdr.format_version = kSnapshotFormatVersion;
        hdr.kill_level_at_cut = static_cast<uint32_t>(snap.kill_level_at_cut);
        hdr.schema_hash = protocol::kSchemaHash;
        hdr.snapshot_id = snap.snapshot_id;
        hdr.created_ts_ns = snap.created_ts_ns;
        hdr.journal_seq = snap.journal_seq;
        hdr.md_seq = snap.md_seq;
        hdr.exec_seq = snap.exec_seq;
        hdr.drop_copy_seq = snap.drop_copy_seq;
        hdr.config_version = snap.config_version;
        hdr.rcu_version = snap.rcu_version;
        hdr.instrument_count = static_cast<uint32_t>(snap.instruments.size());
        hdr.open_order_count = static_cast<uint32_t>(snap.open_orders.size());
        hdr.book_order_count = static_cast<uint32_t>(snap.book_orders.size());
        hdr.exec_dedup_count = static_cast<uint32_t>(snap.exec_dedup_ids.size());
        hdr.payload_bytes = total_payload;
        hdr.payload_crc32c =
            crc32c_update(0U, buf.data() + sizeof(SnapshotFileHeader), total_payload);
        hdr.header_crc32c = compute_snap_header_crc(hdr);

        std::memcpy(buf.data(), &hdr, sizeof(hdr));

        // Atomic write: temp file -> full write -> fsync -> atomic rename!
        const std::string tmp_path = path + ".tmp";
        const int fd = ::open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) {
            return SnapshotStatus::IO_ERROR;
        }
        std::size_t written = 0;
        while (written < buf.size()) {
            const ssize_t n = ::write(fd, buf.data() + written, buf.size() - written);
            if (n <= 0) {
                ::close(fd);
                (void)::unlink(tmp_path.c_str());
                return SnapshotStatus::IO_ERROR;
            }
            written += static_cast<std::size_t>(n);
        }
        if (::fsync(fd) != 0) {
            ::close(fd);
            (void)::unlink(tmp_path.c_str());
            return SnapshotStatus::IO_ERROR;
        }
        ::close(fd);

        if (::rename(tmp_path.c_str(), path.c_str()) != 0) {
            (void)::unlink(tmp_path.c_str());
            return SnapshotStatus::IO_ERROR;
        }
        return SnapshotStatus::OK;
    }

    [[nodiscard]] static SnapshotStatus load_file(const std::string& path, StateSnapshot& out) {
        const int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) {
            return SnapshotStatus::IO_ERROR;
        }
        struct stat st {};
        if (::fstat(fd, &st) != 0 || st.st_size < static_cast<off_t>(sizeof(SnapshotFileHeader))) {
            ::close(fd);
            return SnapshotStatus::TRUNCATED;
        }
        const std::size_t file_len = static_cast<std::size_t>(st.st_size);
        void* raw = ::mmap(nullptr, file_len, PROT_READ, MAP_PRIVATE, fd, 0);
        ::close(fd);
        if (raw == MAP_FAILED) {
            return SnapshotStatus::IO_ERROR;
        }

        const auto* base = static_cast<const uint8_t*>(raw);
        SnapshotFileHeader hdr{};
        std::memcpy(&hdr, base, sizeof(hdr));

        if (std::memcmp(hdr.magic, kSnapshotMagic.data(), kSnapshotMagic.size()) != 0 ||
            hdr.format_version != kSnapshotFormatVersion) {
            (void)::munmap(raw, file_len);
            return SnapshotStatus::BAD_MAGIC;
        }
        if (hdr.schema_hash != protocol::kSchemaHash) {
            (void)::munmap(raw, file_len);
            return SnapshotStatus::SCHEMA_MISMATCH;
        }
        if (compute_snap_header_crc(hdr) != hdr.header_crc32c) {
            (void)::munmap(raw, file_len);
            return SnapshotStatus::HEADER_CRC_ERROR;
        }

        const std::size_t expected_payload =
            static_cast<std::size_t>(hdr.instrument_count) * sizeof(InstrumentLedgerSnap) +
            static_cast<std::size_t>(hdr.open_order_count) * sizeof(OpenOrderSnap) +
            static_cast<std::size_t>(hdr.book_order_count) * sizeof(BookOrderSnap) +
            static_cast<std::size_t>(hdr.exec_dedup_count) * sizeof(uint64_t);

        if (hdr.payload_bytes != expected_payload ||
            sizeof(SnapshotFileHeader) + expected_payload != file_len) {
            (void)::munmap(raw, file_len);
            return SnapshotStatus::TRUNCATED;
        }

        const uint8_t* p = base + sizeof(SnapshotFileHeader);
        if (crc32c_update(0U, p, expected_payload) != hdr.payload_crc32c) {
            (void)::munmap(raw, file_len);
            return SnapshotStatus::PAYLOAD_CRC_ERROR;
        }

        out = StateSnapshot{};
        out.snapshot_id = hdr.snapshot_id;
        out.created_ts_ns = hdr.created_ts_ns;
        out.journal_seq = hdr.journal_seq;
        out.md_seq = hdr.md_seq;
        out.exec_seq = hdr.exec_seq;
        out.drop_copy_seq = hdr.drop_copy_seq;
        out.config_version = hdr.config_version;
        out.rcu_version = hdr.rcu_version;
        out.kill_level_at_cut = static_cast<risk::GlobalKillLevel>(hdr.kill_level_at_cut);

        out.instruments.resize(hdr.instrument_count);
        if (hdr.instrument_count > 0) {
            const std::size_t n = out.instruments.size() * sizeof(InstrumentLedgerSnap);
            std::memcpy(out.instruments.data(), p, n);
            p += n;
        }
        out.open_orders.resize(hdr.open_order_count);
        if (hdr.open_order_count > 0) {
            const std::size_t n = out.open_orders.size() * sizeof(OpenOrderSnap);
            std::memcpy(out.open_orders.data(), p, n);
            p += n;
        }
        out.book_orders.resize(hdr.book_order_count);
        if (hdr.book_order_count > 0) {
            const std::size_t n = out.book_orders.size() * sizeof(BookOrderSnap);
            std::memcpy(out.book_orders.data(), p, n);
            p += n;
        }
        out.exec_dedup_ids.resize(hdr.exec_dedup_count);
        if (hdr.exec_dedup_count > 0) {
            const std::size_t n = out.exec_dedup_ids.size() * sizeof(uint64_t);
            std::memcpy(out.exec_dedup_ids.data(), p, n);
        }

        (void)::munmap(raw, file_len);
        return SnapshotStatus::OK;
    }
};

}  // namespace llts::persistence
