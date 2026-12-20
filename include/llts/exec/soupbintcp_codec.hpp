#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "llts/common/endian.hpp"
#include "llts/common/platform.hpp"

namespace llts::exec {

// NASDAQ SoupBinTCP 4.0 framing:
//   [0..1] 2B BE packet_length (= 1 + payload_len)
//   [2]    1B    packet_type
//   [3..]  payload (packet_length - 1 bytes)
inline constexpr std::size_t kSoupHeaderSize = 3;
inline constexpr uint16_t kSoupMaxPacketLength = 4096;

enum class SoupPacketType : uint8_t {
    DEBUG_MSG = static_cast<uint8_t>('+'),
    LOGIN_ACCEPTED = static_cast<uint8_t>('A'),
    LOGIN_REJECTED = static_cast<uint8_t>('J'),
    SEQUENCED_DATA = static_cast<uint8_t>('S'),
    SERVER_HEARTBEAT = static_cast<uint8_t>('H'),
    END_OF_SESSION = static_cast<uint8_t>('Z'),
    LOGIN_REQUEST = static_cast<uint8_t>('L'),
    UNSEQUENCED_DATA = static_cast<uint8_t>('U'),
    CLIENT_HEARTBEAT = static_cast<uint8_t>('R'),
    LOGOUT_REQUEST = static_cast<uint8_t>('O'),
};

enum class SoupParseStatus : uint8_t {
    OK = 0,
    NEED_MORE_DATA,
    INVALID_LENGTH,
    UNKNOWN_PACKET_TYPE,
    BUFFER_OVERFLOW,
};

struct SoupLoginRequest {
    std::array<char, 6> username{};
    std::array<char, 10> password{};
    std::array<char, 10> requested_session{};
    uint64_t requested_seq{1};
};

struct SoupLoginAccepted {
    std::array<char, 10> session{};
    uint64_t next_seq{1};
};

class SoupBinTcpCodec {
public:
    static constexpr std::size_t kLoginRequestPayloadSize = 34;   // 6 + 10 + 10 + 8 (compact binary seq)
    static constexpr std::size_t kLoginAcceptedPayloadSize = 18;  // 10 + 8

    [[nodiscard]] static bool is_known_type(uint8_t t) noexcept {
        switch (static_cast<SoupPacketType>(t)) {
            case SoupPacketType::DEBUG_MSG:
            case SoupPacketType::LOGIN_ACCEPTED:
            case SoupPacketType::LOGIN_REJECTED:
            case SoupPacketType::SEQUENCED_DATA:
            case SoupPacketType::SERVER_HEARTBEAT:
            case SoupPacketType::END_OF_SESSION:
            case SoupPacketType::LOGIN_REQUEST:
            case SoupPacketType::UNSEQUENCED_DATA:
            case SoupPacketType::CLIENT_HEARTBEAT:
            case SoupPacketType::LOGOUT_REQUEST:
                return true;
        }
        return false;
    }

    // Frame any payload into SoupBinTCP packet [2B BE len][1B type][payload].
    [[nodiscard]] static std::size_t encode_frame(
        SoupPacketType type, const uint8_t* payload, std::size_t payload_len,
        uint8_t* out, std::size_t out_cap) noexcept {
        if (out == nullptr || payload_len + 1U > kSoupMaxPacketLength) {
            return 0;
        }
        const std::size_t total = kSoupHeaderSize + payload_len;
        if (out_cap < total) {
            return 0;
        }
        common::store_be16(out, static_cast<uint16_t>(1U + payload_len));
        out[2] = static_cast<uint8_t>(type);
        if (payload_len > 0 && payload != nullptr) {
            std::memcpy(out + kSoupHeaderSize, payload, payload_len);
        }
        return total;
    }

    [[nodiscard]] static std::size_t encode_heartbeat(bool is_server, uint8_t* out,
                                                      std::size_t out_cap) noexcept {
        return encode_frame(
            is_server ? SoupPacketType::SERVER_HEARTBEAT : SoupPacketType::CLIENT_HEARTBEAT,
            nullptr, 0, out, out_cap);
    }

    [[nodiscard]] static std::size_t encode_login_request(const SoupLoginRequest& req,
                                                          uint8_t* out,
                                                          std::size_t out_cap) noexcept {
        uint8_t payload[kLoginRequestPayloadSize];
        std::memcpy(payload, req.username.data(), 6);
        std::memcpy(payload + 6, req.password.data(), 10);
        std::memcpy(payload + 16, req.requested_session.data(), 10);
        common::store_be64(payload + 26, req.requested_seq);
        return encode_frame(SoupPacketType::LOGIN_REQUEST, payload, sizeof(payload), out, out_cap);
    }

    [[nodiscard]] static bool decode_login_request(const uint8_t* payload, std::size_t len,
                                                   SoupLoginRequest& out) noexcept {
        if (payload == nullptr || len < kLoginRequestPayloadSize) {
            return false;
        }
        std::memcpy(out.username.data(), payload, 6);
        std::memcpy(out.password.data(), payload + 6, 10);
        std::memcpy(out.requested_session.data(), payload + 16, 10);
        out.requested_seq = common::load_be64(payload + 26);
        return true;
    }

    [[nodiscard]] static std::size_t encode_login_accepted(const SoupLoginAccepted& acc,
                                                           uint8_t* out,
                                                           std::size_t out_cap) noexcept {
        uint8_t payload[kLoginAcceptedPayloadSize];
        std::memcpy(payload, acc.session.data(), 10);
        common::store_be64(payload + 10, acc.next_seq);
        return encode_frame(SoupPacketType::LOGIN_ACCEPTED, payload, sizeof(payload), out, out_cap);
    }

    [[nodiscard]] static bool decode_login_accepted(const uint8_t* payload, std::size_t len,
                                                    SoupLoginAccepted& out) noexcept {
        if (payload == nullptr || len < kLoginAcceptedPayloadSize) {
            return false;
        }
        std::memcpy(out.session.data(), payload, 10);
        out.next_seq = common::load_be64(payload + 10);
        return true;
    }
};

// Zero-allocation TCP stream framer handling arbitrary packet splits (拆包)
// and coalesced multi-frame bursts (黏包).
template <std::size_t BufferCapacity = 65536>
class SoupBinTcpStreamParser {
    static_assert(BufferCapacity >= static_cast<std::size_t>(kSoupMaxPacketLength) + 16U);

public:
    void reset() noexcept {
        head_ = 0;
        tail_ = 0;
        frames_decoded_ = 0;
    }

    // Feed incoming TCP bytes and dispatch every complete SoupBinTCP frame to:
    //   on_frame(SoupPacketType type, const uint8_t* payload, std::size_t payload_len)
    template <typename OnFrameFn>
    [[nodiscard]] SoupParseStatus feed(const uint8_t* data, std::size_t len,
                                       OnFrameFn&& on_frame) noexcept {
        if (len == 0) {
            return SoupParseStatus::OK;
        }
        if (data == nullptr) {
            return SoupParseStatus::INVALID_LENGTH;
        }

        std::size_t in_off = 0;
        while (in_off < len) {
            // Fast path: if internal buffer is empty, parse complete frames directly
            // from the caller's input buffer (100% zero-copy!).
            if (head_ == tail_) {
                while (in_off + 2U <= len) {
                    const uint16_t pkt_len = common::load_be16(data + in_off);
                    if (pkt_len == 0 || pkt_len > kSoupMaxPacketLength) {
                        return SoupParseStatus::INVALID_LENGTH;
                    }
                    const std::size_t frame_total = 2U + static_cast<std::size_t>(pkt_len);
                    if (in_off + frame_total > len) {
                        break;  // Trailing partial frame -> buffer it below.
                    }
                    const uint8_t ptype = data[in_off + 2U];
                    if (!SoupBinTcpCodec::is_known_type(ptype)) {
                        return SoupParseStatus::UNKNOWN_PACKET_TYPE;
                    }
                    on_frame(static_cast<SoupPacketType>(ptype),
                             data + in_off + kSoupHeaderSize,
                             static_cast<std::size_t>(pkt_len - 1U));
                    ++frames_decoded_;
                    in_off += frame_total;
                }
                if (in_off == len) {
                    return SoupParseStatus::OK;
                }
            }

            // Compact if needed to make room at tail.
            if (head_ > 0 && (BufferCapacity - tail_) < (len - in_off)) {
                compact();
            }
            const std::size_t avail = BufferCapacity - tail_;
            if (avail == 0) {
                return SoupParseStatus::BUFFER_OVERFLOW;
            }
            const std::size_t to_copy = ((len - in_off) < avail) ? (len - in_off) : avail;
            std::memcpy(buf_.data() + tail_, data + in_off, to_copy);
            tail_ += to_copy;
            in_off += to_copy;

            const auto st = drain_buffered(on_frame);
            if (st != SoupParseStatus::OK && st != SoupParseStatus::NEED_MORE_DATA) {
                return st;
            }
        }
        return SoupParseStatus::OK;
    }

    [[nodiscard]] std::size_t buffered_bytes() const noexcept { return tail_ - head_; }
    [[nodiscard]] uint64_t frames_decoded() const noexcept { return frames_decoded_; }

private:
    void compact() noexcept {
        const std::size_t rem = tail_ - head_;
        if (rem > 0 && head_ > 0) {
            std::memmove(buf_.data(), buf_.data() + head_, rem);
        }
        head_ = 0;
        tail_ = rem;
    }

    template <typename OnFrameFn>
    [[nodiscard]] SoupParseStatus drain_buffered(OnFrameFn&& on_frame) noexcept {
        while ((tail_ - head_) >= 2U) {
            const uint16_t pkt_len = common::load_be16(buf_.data() + head_);
            if (pkt_len == 0 || pkt_len > kSoupMaxPacketLength) {
                reset();
                return SoupParseStatus::INVALID_LENGTH;
            }
            const std::size_t frame_total = 2U + static_cast<std::size_t>(pkt_len);
            if ((tail_ - head_) < frame_total) {
                return SoupParseStatus::NEED_MORE_DATA;
            }
            const uint8_t ptype = buf_[head_ + 2U];
            if (!SoupBinTcpCodec::is_known_type(ptype)) {
                reset();
                return SoupParseStatus::UNKNOWN_PACKET_TYPE;
            }
            on_frame(static_cast<SoupPacketType>(ptype),
                     buf_.data() + head_ + kSoupHeaderSize,
                     static_cast<std::size_t>(pkt_len - 1U));
            ++frames_decoded_;
            head_ += frame_total;
        }
        if (head_ == tail_) {
            head_ = 0;
            tail_ = 0;
        }
        return SoupParseStatus::OK;
    }

    std::array<uint8_t, BufferCapacity> buf_{};
    std::size_t head_{0};
    std::size_t tail_{0};
    uint64_t frames_decoded_{0};
};

}  // namespace llts::exec
