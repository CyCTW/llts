#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/common/endian.hpp"
#include "llts/common/sha256.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::persistence {

inline constexpr std::array<char, 8> kJournalMagic = {'L', 'L', 'T', 'S', 'J', 'R', 'N', 'L'};
inline constexpr uint32_t kJournalFormatVersion = 1;

enum class JournalRecordKind : uint16_t {
    MD_WIRE_DATAGRAM = 1,
    EXEC_WIRE_FRAME = 2,
    CANONICAL_EVENT = 3,
};

// 64-byte Binary Event Journal File Header (aligned, schema-hashed, CRC32-verified).
struct alignas(64) JournalFileHeader {
    char magic[8];
    uint32_t format_version;
    uint32_t flags;
    uint64_t schema_hash;
    uint64_t created_ts_ns;
    uint64_t record_count;
    uint64_t reserved[2];
    uint32_t header_crc32;
    uint32_t pad;
};
static_assert(sizeof(JournalFileHeader) == 64);
static_assert(std::is_trivially_copyable_v<JournalFileHeader>);

// 24-byte Binary Record Header preceding payload bytes.
struct JournalRecordHeader {
    uint64_t seq;
    uint64_t ts_ns;
    uint16_t kind;
    uint16_t payload_len;
    uint32_t record_crc32;  // CRC32 over (seq, ts_ns, kind, payload_len) + payload bytes
};
static_assert(sizeof(JournalRecordHeader) == 24);
static_assert(std::is_trivially_copyable_v<JournalRecordHeader>);

enum class JournalStatus : uint8_t {
    OK = 0,
    IO_ERROR,
    BAD_MAGIC,
    SCHEMA_MISMATCH,
    HEADER_CRC_ERROR,
    RECORD_CRC_ERROR,
    TRUNCATED,
};

[[nodiscard]] inline uint32_t compute_header_crc(const JournalFileHeader& h) noexcept {
    return common::crc32_update(0U, reinterpret_cast<const uint8_t*>(&h),
                                offsetof(JournalFileHeader, header_crc32));
}

[[nodiscard]] inline uint32_t compute_record_crc(const JournalRecordHeader& rh,
                                                 const uint8_t* payload) noexcept {
    uint32_t crc = common::crc32_update(0U, reinterpret_cast<const uint8_t*>(&rh),
                                        offsetof(JournalRecordHeader, record_crc32));
    if (rh.payload_len > 0 && payload != nullptr) {
        crc = common::crc32_update(crc, payload, rh.payload_len);
    }
    return crc;
}

// Binary Append-Only Event Journal Writer (supports both POSIX file and in-memory buffer).
class BinaryEventJournalWriter {
public:
    BinaryEventJournalWriter() noexcept = default;
    ~BinaryEventJournalWriter() noexcept { close(); }

    BinaryEventJournalWriter(const BinaryEventJournalWriter&) = delete;
    BinaryEventJournalWriter& operator=(const BinaryEventJournalWriter&) = delete;

    [[nodiscard]] bool open_file(const char* path, uint64_t created_ts_ns = 0) noexcept {
        close();
        fp_ = std::fopen(path, "wb");
        if (fp_ == nullptr) {
            return false;
        }
        in_memory_ = false;
        init_header(created_ts_ns);
        if (std::fwrite(&header_, sizeof(header_), 1, fp_) != 1) {
            close();
            return false;
        }
        return true;
    }

    void open_memory(std::size_t reserve_bytes = 0, uint64_t created_ts_ns = 0) {
        close();
        in_memory_ = true;
        mem_buf_.clear();
        if (reserve_bytes > 0) {
            mem_buf_.reserve(reserve_bytes);
        }
        init_header(created_ts_ns);
        const auto* hb = reinterpret_cast<const uint8_t*>(&header_);
        mem_buf_.insert(mem_buf_.end(), hb, hb + sizeof(header_));
    }

    [[nodiscard]] bool append(uint64_t seq, uint64_t ts_ns, JournalRecordKind kind,
                              const uint8_t* payload, uint16_t payload_len) {
        JournalRecordHeader rh{
            .seq = seq,
            .ts_ns = ts_ns,
            .kind = static_cast<uint16_t>(kind),
            .payload_len = payload_len,
            .record_crc32 = 0,
        };
        rh.record_crc32 = compute_record_crc(rh, payload);

        if (in_memory_) {
            const auto* rb = reinterpret_cast<const uint8_t*>(&rh);
            mem_buf_.insert(mem_buf_.end(), rb, rb + sizeof(rh));
            if (payload_len > 0 && payload != nullptr) {
                mem_buf_.insert(mem_buf_.end(), payload, payload + payload_len);
            }
            ++header_.record_count;
            return true;
        }

        if (fp_ == nullptr) {
            return false;
        }
        if (std::fwrite(&rh, sizeof(rh), 1, fp_) != 1) {
            return false;
        }
        if (payload_len > 0 && payload != nullptr) {
            if (std::fwrite(payload, 1, payload_len, fp_) != payload_len) {
                return false;
            }
        }
        ++header_.record_count;
        return true;
    }

    bool flush_and_finalize() noexcept {
        header_.header_crc32 = compute_header_crc(header_);
        if (in_memory_) {
            if (mem_buf_.size() >= sizeof(header_)) {
                std::memcpy(mem_buf_.data(), &header_, sizeof(header_));
                return true;
            }
            return false;
        }
        if (fp_ == nullptr) {
            return false;
        }
        if (std::fseek(fp_, 0, SEEK_SET) != 0) {
            return false;
        }
        if (std::fwrite(&header_, sizeof(header_), 1, fp_) != 1) {
            return false;
        }
        return std::fflush(fp_) == 0;
    }

    void close() noexcept {
        if (fp_ != nullptr) {
            (void)flush_and_finalize();
            std::fclose(fp_);
            fp_ = nullptr;
        }
    }

    [[nodiscard]] const std::vector<uint8_t>& memory_buffer() const noexcept { return mem_buf_; }
    [[nodiscard]] uint64_t record_count() const noexcept { return header_.record_count; }

private:
    void init_header(uint64_t created_ts_ns) noexcept {
        std::memset(&header_, 0, sizeof(header_));
        std::memcpy(header_.magic, kJournalMagic.data(), kJournalMagic.size());
        header_.format_version = kJournalFormatVersion;
        header_.schema_hash = protocol::kSchemaHash;
        header_.created_ts_ns = created_ts_ns;
        header_.record_count = 0;
        header_.header_crc32 = compute_header_crc(header_);
    }

    std::FILE* fp_{nullptr};
    bool in_memory_{false};
    JournalFileHeader header_{};
    std::vector<uint8_t> mem_buf_;
};

// Binary Event Journal Reader with strict SCHEMA_HASH & per-record CRC32 verification.
class BinaryEventJournalReader {
public:
    template <typename OnRecordFn>
    [[nodiscard]] static JournalStatus read_buffer(const uint8_t* data, std::size_t len,
                                                   OnRecordFn&& on_record,
                                                   uint64_t* out_count = nullptr,
                                                   bool verify_crc = true) noexcept {
        if (data == nullptr || len < sizeof(JournalFileHeader)) {
            return JournalStatus::TRUNCATED;
        }
        JournalFileHeader hdr{};
        std::memcpy(&hdr, data, sizeof(hdr));
        if (std::memcmp(hdr.magic, kJournalMagic.data(), kJournalMagic.size()) != 0) {
            return JournalStatus::BAD_MAGIC;
        }
        if (hdr.schema_hash != protocol::kSchemaHash) {
            return JournalStatus::SCHEMA_MISMATCH;
        }
        if (verify_crc && compute_header_crc(hdr) != hdr.header_crc32) {
            return JournalStatus::HEADER_CRC_ERROR;
        }

        std::size_t pos = sizeof(JournalFileHeader);
        uint64_t count = 0;
        while (pos < len) {
            if (pos + sizeof(JournalRecordHeader) > len) {
                return JournalStatus::TRUNCATED;
            }
            JournalRecordHeader rh{};
            std::memcpy(&rh, data + pos, sizeof(rh));
            pos += sizeof(JournalRecordHeader);

            if (rh.payload_len > len - pos) {
                return JournalStatus::TRUNCATED;
            }
            const uint8_t* payload = data + pos;
            if (verify_crc && compute_record_crc(rh, payload) != rh.record_crc32) {
                return JournalStatus::RECORD_CRC_ERROR;
            }
            on_record(rh.seq, rh.ts_ns, static_cast<JournalRecordKind>(rh.kind), payload,
                      rh.payload_len);
            pos += rh.payload_len;
            ++count;
        }
        if (out_count != nullptr) {
            *out_count = count;
        }
        return JournalStatus::OK;
    }

    template <typename OnRecordFn>
    [[nodiscard]] static JournalStatus read_file(const char* path, OnRecordFn&& on_record,
                                                 uint64_t* out_count = nullptr,
                                                 bool verify_crc = true) {
        std::FILE* fp = std::fopen(path, "rb");
        if (fp == nullptr) {
            return JournalStatus::IO_ERROR;
        }
        if (std::fseek(fp, 0, SEEK_END) != 0) {
            std::fclose(fp);
            return JournalStatus::IO_ERROR;
        }
        const long sz = std::ftell(fp);
        if (sz < 0) {
            std::fclose(fp);
            return JournalStatus::IO_ERROR;
        }
        std::rewind(fp);
        std::vector<uint8_t> raw(static_cast<std::size_t>(sz));
        if (sz > 0 && std::fread(raw.data(), 1, raw.size(), fp) != raw.size()) {
            std::fclose(fp);
            return JournalStatus::IO_ERROR;
        }
        std::fclose(fp);
        return read_buffer(raw.data(), raw.size(), on_record, out_count, verify_crc);
    }
};

struct ReplayReport {
    JournalStatus status{JournalStatus::OK};
    uint64_t records_replayed{0};
    uint64_t itch_msgs_replayed{0};
    uint64_t orders_emitted{0};
    int64_t final_position{0};
    int64_t final_cash_ticks{0};
    int64_t final_mtm_pnl_ticks{0};
    uint64_t final_book_hash{0};
    common::Sha256::Digest sha256_digest{};
};

// DeterministicReplayRunner:
// Replays a recorded binary Event Journal offline through the EXACT SAME TradingPipeline
// with SimulatedClock, computing a cryptographic SHA-256 digest over:
//   - Every single emitted SoupBinTCP/OUCH outbound packet byte (ClOrdID, side, price, qty)
//   - Final L3OrderBook hash, net_position, cash_ticks, and mark-to-market PnL!
class DeterministicReplayRunner {
public:
    template <typename StrategyT>
    [[nodiscard]] static ReplayReport replay_buffer(
        const uint8_t* journal_bytes, std::size_t journal_len,
        const core::PipelineConfig& pipe_cfg, const StrategyT& initial_strategy,
        bool verify_crc = true) {
        ReplayReport rep{};
        common::SimulatedClock sim_clock(0);
        StrategyT strat = initial_strategy;
        strat.reset();
        core::InMemoryWireTransport<64> transport;
        transport.reset();
        transport.enable_tx_sha256(true);
        transport.set_discard_outbound(true);

        auto pipeline = std::make_unique<
            core::TradingPipeline<common::SimulatedClock, StrategyT,
                                  core::InMemoryWireTransport<64>>>(
            sim_clock, strat, transport, pipe_cfg);

        uint64_t rec_cnt = 0;
        rep.status = BinaryEventJournalReader::read_buffer(
            journal_bytes, journal_len,
            [&](uint64_t /*seq*/, uint64_t ts_ns, JournalRecordKind kind, const uint8_t* payload,
                uint16_t plen) noexcept {
                if (ts_ns > sim_clock.now_ns()) {
                    sim_clock.set_ns(ts_ns);
                }
                if (kind == JournalRecordKind::MD_WIRE_DATAGRAM) {
                    (void)pipeline->on_md_datagram(payload, plen);
                } else if (kind == JournalRecordKind::EXEC_WIRE_FRAME) {
                    (void)pipeline->on_exec_wire_bytes(payload, plen);
                }
            },
            &rec_cnt, verify_crc);

        if (rep.status != JournalStatus::OK) {
            return rep;
        }

        const auto tob = pipeline->book().top_of_book();
        const int64_t mark_px = tob.mid_price_ticks();
        rep.records_replayed = rec_cnt;
        rep.itch_msgs_replayed = pipeline->itch_msgs_processed();
        rep.orders_emitted = pipeline->orders_sent();
        rep.final_position = pipeline->oms().net_position();
        rep.final_cash_ticks = pipeline->oms().cash_ticks();
        rep.final_mtm_pnl_ticks = pipeline->oms().mark_to_market_pnl_ticks(mark_px);
        rep.final_book_hash = pipeline->book().top5_hash();

        // Fold final state into the SHA-256 digest of all emitted wire packets!
        auto& sha = transport.tx_sha256();
        sha.update_u64(rep.orders_emitted);
        sha.update_u64(rep.final_book_hash);
        sha.update_i64(rep.final_position);
        sha.update_i64(rep.final_cash_ticks);
        sha.update_i64(rep.final_mtm_pnl_ticks);
        rep.sha256_digest = sha.finalize();
        return rep;
    }
};

}  // namespace llts::persistence
