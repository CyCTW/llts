#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "llts/common/endian.hpp"
#include "llts/common/platform.hpp"
#include "llts/md/itch_codec.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::md {

// NASDAQ MoldUDP64 downstream packet framing:
//   [0..9]   10B Session (ASCII)
//   [10..17] 8B  Sequence Number (Big-Endian uint64_t)
//   [18..19] 2B  Message Count (Big-Endian uint16_t)
//                0x0000 = Heartbeat
//                0xFFFF = End of Session
//   [20..]   Message blocks: K * ([2B BE Message Length][Message Payload])
inline constexpr std::size_t kMoldUdp64HeaderSize = 20;
inline constexpr uint16_t kMoldUdp64HeartbeatCount = 0x0000U;
inline constexpr uint16_t kMoldUdp64EndOfSessionCount = 0xFFFFU;
inline constexpr std::size_t kMoldUdp64MaxDatagramSize = 1472;

struct MoldUdp64Header {
    std::array<char, 10> session{};
    uint64_t sequence_number{0};
    uint16_t message_count{0};

    [[nodiscard]] constexpr bool is_heartbeat() const noexcept {
        return message_count == kMoldUdp64HeartbeatCount;
    }
    [[nodiscard]] constexpr bool is_end_of_session() const noexcept {
        return message_count == kMoldUdp64EndOfSessionCount;
    }
};

enum class MoldDecodeStatus : uint8_t {
    OK = 0,
    HEARTBEAT,
    END_OF_SESSION,
    TRUNCATED_HEADER,
    TRUNCATED_BLOCK,
    ZERO_LENGTH_BLOCK,
    TRAILING_BYTES,
    INVALID_PAYLOAD,
};

struct MoldDecodeResult {
    MoldDecodeStatus status{MoldDecodeStatus::OK};
    MoldUdp64Header header{};
    uint16_t decoded_messages{0};
};

// Zero-allocation MoldUDP64 packet builder into caller-owned buffer.
class MoldUdp64PacketBuilder {
public:
    MoldUdp64PacketBuilder(uint8_t* buf, std::size_t cap,
                           const char session[10], uint64_t first_seq) noexcept
        : buf_(buf), cap_(cap), first_seq_(first_seq) {
        if (buf_ != nullptr && cap_ >= kMoldUdp64HeaderSize) {
            std::memcpy(buf_, session, 10);
            common::store_be64(buf_ + 10, first_seq_);
            common::store_be16(buf_ + 18, 0U);
            write_pos_ = kMoldUdp64HeaderSize;
            valid_ = true;
        }
    }

    // Append a pre-encoded ITCH message payload.
    [[nodiscard]] bool append_message(const uint8_t* payload, uint16_t payload_len) noexcept {
        if (!valid_ || payload == nullptr || payload_len == 0) {
            return false;
        }
        if (msg_count_ >= 0xFFFEU) {
            return false;
        }
        const std::size_t needed = 2U + static_cast<std::size_t>(payload_len);
        if (write_pos_ + needed > cap_) {
            return false;
        }
        common::store_be16(buf_ + write_pos_, payload_len);
        std::memcpy(buf_ + write_pos_ + 2U, payload, payload_len);
        write_pos_ += needed;
        ++msg_count_;
        return true;
    }

    // Reserve space directly inside packet buffer for zero-copy encode.
    [[nodiscard]] bool append_encoded(std::size_t max_payload_len, auto&& encode_fn) noexcept {
        if (!valid_ || msg_count_ >= 0xFFFEU || write_pos_ + 2U + max_payload_len > cap_) {
            return false;
        }
        const std::size_t written = encode_fn(buf_ + write_pos_ + 2U, cap_ - write_pos_ - 2U);
        if (written == 0 || written > 0xFFFFU) {
            return false;
        }
        common::store_be16(buf_ + write_pos_, static_cast<uint16_t>(written));
        write_pos_ += 2U + written;
        ++msg_count_;
        return true;
    }

    // Finalize normal data packet or heartbeat (msg_count_ == 0).
    [[nodiscard]] std::size_t finalize() noexcept {
        if (!valid_) {
            return 0;
        }
        common::store_be16(buf_ + 18, msg_count_);
        return write_pos_;
    }

    // Finalize End-of-Session packet (message_count = 0xFFFF, 20 bytes total).
    [[nodiscard]] std::size_t finalize_end_of_session() noexcept {
        if (!valid_) {
            return 0;
        }
        msg_count_ = kMoldUdp64EndOfSessionCount;
        write_pos_ = kMoldUdp64HeaderSize;
        common::store_be16(buf_ + 18, kMoldUdp64EndOfSessionCount);
        return kMoldUdp64HeaderSize;
    }

    [[nodiscard]] uint16_t message_count() const noexcept { return msg_count_; }
    [[nodiscard]] std::size_t size() const noexcept { return write_pos_; }
    [[nodiscard]] uint64_t next_seq() const noexcept { return first_seq_ + msg_count_; }

private:
    uint8_t* buf_{nullptr};
    std::size_t cap_{0};
    std::size_t write_pos_{0};
    uint64_t first_seq_{0};
    uint16_t msg_count_{0};
    bool valid_{false};
};

class MoldUdp64Decoder {
public:
    // Decode MoldUDP64 packet framing and invoke callback for every contained message:
    //   on_msg(uint64_t seq, uint16_t flags, const uint8_t* payload, uint16_t payload_len)
    //
    // Anti-Torn-Book guarantee:
    //   Messages 0 .. K-2 automatically receive FLAG_BATCH_CONT.
    //   Message  K-1      automatically receives FLAG_END_OF_PACKET.
    template <bool Hints = false, typename OnRawMessageFn>
    [[nodiscard]] static MoldDecodeResult decode_packet(
        const uint8_t* data, std::size_t len, OnRawMessageFn&& on_msg) noexcept {
        MoldDecodeResult res{};
        if (LLTS_HINTED_UNLIKELY(Hints, data == nullptr || len < kMoldUdp64HeaderSize)) {
            res.status = MoldDecodeStatus::TRUNCATED_HEADER;
            return res;
        }

        std::memcpy(res.header.session.data(), data, 10);
        res.header.sequence_number = common::load_be64(data + 10);
        res.header.message_count = common::load_be16(data + 18);

        if (LLTS_HINTED_UNLIKELY(Hints, res.header.is_heartbeat())) {
            res.status = MoldDecodeStatus::HEARTBEAT;
            return res;
        }
        if (LLTS_HINTED_UNLIKELY(Hints, res.header.is_end_of_session())) {
            res.status = MoldDecodeStatus::END_OF_SESSION;
            return res;
        }

        // First pass: validate all block boundaries BEFORE invoking callbacks so
        // truncated/malformed datagrams never leave partial Torn-Book state.
        std::size_t pos = kMoldUdp64HeaderSize;
        const uint16_t count = res.header.message_count;
        for (uint16_t i = 0; i < count; ++i) {
            if (LLTS_HINTED_UNLIKELY(Hints, pos + 2U > len)) {
                res.status = MoldDecodeStatus::TRUNCATED_BLOCK;
                return res;
            }
            const uint16_t msg_len = common::load_be16(data + pos);
            pos += 2U;
            if (LLTS_HINTED_UNLIKELY(Hints, msg_len == 0)) {
                res.status = MoldDecodeStatus::ZERO_LENGTH_BLOCK;
                return res;
            }
            if (LLTS_HINTED_UNLIKELY(Hints, msg_len > len - pos)) {
                res.status = MoldDecodeStatus::TRUNCATED_BLOCK;
                return res;
            }
            pos += msg_len;
        }

        // Second pass: dispatch zero-copy views with Anti-Torn-Book batch flags.
        pos = kMoldUdp64HeaderSize;
        for (uint16_t i = 0; i < count; ++i) {
            const uint16_t msg_len = common::load_be16(data + pos);
            pos += 2U;
            const uint16_t flags = (i + 1U < count)
                                       ? static_cast<uint16_t>(protocol::FLAG_BATCH_CONT)
                                       : static_cast<uint16_t>(protocol::FLAG_END_OF_PACKET);
            const uint64_t seq = res.header.sequence_number + static_cast<uint64_t>(i);
            on_msg(seq, flags, data + pos, msg_len);
            pos += msg_len;
            ++res.decoded_messages;
        }

        res.status = MoldDecodeStatus::OK;
        return res;
    }

    // Convenience: decode MoldUDP64 + ITCH directly into decoded ITCH messages.
    template <bool Hints = false, typename OnItchFn>
    [[nodiscard]] static MoldDecodeResult decode_itch_packet(
        const uint8_t* data, std::size_t len, uint64_t recv_ts_ns, uint16_t src_id,
        OnItchFn&& on_itch) noexcept {
        bool any_bad = false;
        auto res = decode_packet<Hints>(
            data, len,
            [&](uint64_t seq, uint16_t flags, const uint8_t* payload, uint16_t plen) noexcept {
                ItchDecoded msg{};
                const auto st =
                    ItchDecoder::decode<Hints>(payload, plen, msg, seq, recv_ts_ns, src_id, flags);
                if (LLTS_HINTED_LIKELY(Hints, st == ItchDecodeStatus::OK)) {
                    on_itch(seq, flags, msg);
                } else {
                    any_bad = true;
                }
            });
        if (res.status == MoldDecodeStatus::OK && any_bad) {
            res.status = MoldDecodeStatus::INVALID_PAYLOAD;
        }
        return res;
    }

    // Convenience: decode MoldUDP64 + ITCH directly into Canonical Events (MarketDeltaEvent / Book5Snapshot).
    template <typename OnDeltaFn, typename OnSnapFn>
    [[nodiscard]] static MoldDecodeResult decode_to_canonical(
        const uint8_t* data, std::size_t len, uint64_t recv_ts_ns, uint16_t src_id,
        OnDeltaFn&& on_delta, OnSnapFn&& on_snap) noexcept {
        bool any_bad = false;
        auto res = decode_packet(
            data, len,
            [&](uint64_t seq, uint16_t flags, const uint8_t* payload, uint16_t plen) noexcept {
                const auto st = ItchDecoder::decode_to_canonical(
                    payload, plen, seq, recv_ts_ns, src_id, flags, on_delta, on_snap);
                if (st != ItchDecodeStatus::OK) {
                    any_bad = true;
                }
            });
        if (res.status == MoldDecodeStatus::OK && any_bad) {
            res.status = MoldDecodeStatus::INVALID_PAYLOAD;
        }
        return res;
    }
};

}  // namespace llts::md
