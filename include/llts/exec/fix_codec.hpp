#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "llts/common/platform.hpp"

namespace llts::exec::fix {

// FIX 4.4 tag=value codec. Zero allocation, no floating point, no exceptions.
//
// Prices travel as decimal strings ("100.2500") but are converted to/from int64 ticks with a
// fixed implied scale (kPriceDecimals), so no double ever touches a price.

inline constexpr char kSoh = '\x01';
inline constexpr std::string_view kBeginString = "FIX.4.4";
inline constexpr int kPriceDecimals = 4;
inline constexpr std::size_t kMaxFields = 64;
inline constexpr std::size_t kMaxMessageBytes = 1024;

namespace tag {
inline constexpr uint32_t Account = 1;
inline constexpr uint32_t AvgPx = 6;
inline constexpr uint32_t BeginSeqNo = 7;
inline constexpr uint32_t BeginString = 8;
inline constexpr uint32_t BodyLength = 9;
inline constexpr uint32_t CheckSum = 10;
inline constexpr uint32_t ClOrdID = 11;
inline constexpr uint32_t CumQty = 14;
inline constexpr uint32_t EndSeqNo = 16;
inline constexpr uint32_t ExecID = 17;
inline constexpr uint32_t LastPx = 31;
inline constexpr uint32_t LastQty = 32;
inline constexpr uint32_t MsgSeqNum = 34;
inline constexpr uint32_t MsgType = 35;
inline constexpr uint32_t NewSeqNo = 36;
inline constexpr uint32_t OrderID = 37;
inline constexpr uint32_t OrderQty = 38;
inline constexpr uint32_t OrdStatus = 39;
inline constexpr uint32_t OrdType = 40;
inline constexpr uint32_t OrigClOrdID = 41;
inline constexpr uint32_t PossDupFlag = 43;
inline constexpr uint32_t Price = 44;
inline constexpr uint32_t RefSeqNum = 45;
inline constexpr uint32_t SenderCompID = 49;
inline constexpr uint32_t SendingTime = 52;
inline constexpr uint32_t Side = 54;
inline constexpr uint32_t Symbol = 55;
inline constexpr uint32_t TargetCompID = 56;
inline constexpr uint32_t Text = 58;
inline constexpr uint32_t TimeInForce = 59;
inline constexpr uint32_t TransactTime = 60;
inline constexpr uint32_t OrigSendingTime = 122;
inline constexpr uint32_t GapFillFlag = 123;
inline constexpr uint32_t EncryptMethod = 98;
inline constexpr uint32_t HeartBtInt = 108;
inline constexpr uint32_t TestReqID = 112;
inline constexpr uint32_t ResetSeqNumFlag = 141;
inline constexpr uint32_t ExecType = 150;
inline constexpr uint32_t LeavesQty = 151;
inline constexpr uint32_t CxlRejReason = 102;
inline constexpr uint32_t OrdRejReason = 103;
inline constexpr uint32_t CxlRejResponseTo = 434;
}  // namespace tag

namespace msg_type {
inline constexpr char Heartbeat = '0';
inline constexpr char TestRequest = '1';
inline constexpr char ResendRequest = '2';
inline constexpr char Reject = '3';
inline constexpr char SequenceReset = '4';
inline constexpr char Logout = '5';
inline constexpr char ExecutionReport = '8';
inline constexpr char OrderCancelReject = '9';
inline constexpr char Logon = 'A';
inline constexpr char NewOrderSingle = 'D';
inline constexpr char OrderCancelRequest = 'F';
inline constexpr char OrderCancelReplaceRequest = 'G';
}  // namespace msg_type

[[nodiscard]] inline constexpr bool is_admin(char t) noexcept {
    return t == msg_type::Heartbeat || t == msg_type::TestRequest || t == msg_type::ResendRequest ||
           t == msg_type::Reject || t == msg_type::SequenceReset || t == msg_type::Logout ||
           t == msg_type::Logon;
}

// ---------------------------------------------------------------------------------------------
// Integer / fixed-point helpers
// ---------------------------------------------------------------------------------------------
inline std::size_t write_u64(char* out, uint64_t v) noexcept {
    char tmp[20];
    std::size_t n = 0;
    do {
        tmp[n++] = static_cast<char>('0' + static_cast<int>(v % 10U));
        v /= 10U;
    } while (v != 0);
    for (std::size_t i = 0; i < n; ++i) {
        out[i] = tmp[n - 1U - i];
    }
    return n;
}

inline std::size_t write_i64(char* out, int64_t v) noexcept {
    if (v < 0) {
        out[0] = '-';
        const uint64_t mag = static_cast<uint64_t>(-(v + 1)) + 1U;
        return 1U + write_u64(out + 1, mag);
    }
    return write_u64(out, static_cast<uint64_t>(v));
}

// ticks -> "123.4500" (kPriceDecimals implied decimals)
inline std::size_t write_price(char* out, int64_t ticks) noexcept {
    std::size_t n = 0;
    uint64_t mag = 0;
    if (ticks < 0) {
        out[n++] = '-';
        mag = static_cast<uint64_t>(-(ticks + 1)) + 1U;
    } else {
        mag = static_cast<uint64_t>(ticks);
    }
    uint64_t scale = 1;
    for (int i = 0; i < kPriceDecimals; ++i) {
        scale *= 10U;
    }
    n += write_u64(out + n, mag / scale);
    out[n++] = '.';
    uint64_t frac = mag % scale;
    for (int i = kPriceDecimals - 1; i >= 0; --i) {
        out[n + static_cast<std::size_t>(i)] = static_cast<char>('0' + static_cast<int>(frac % 10U));
        frac /= 10U;
    }
    n += static_cast<std::size_t>(kPriceDecimals);
    return n;
}

[[nodiscard]] inline bool parse_u64(std::string_view s, uint64_t& out) noexcept {
    if (s.empty() || s.size() > 20) {
        return false;
    }
    uint64_t v = 0;
    for (char c : s) {
        if (c < '0' || c > '9') {
            return false;
        }
        const auto d = static_cast<uint64_t>(c - '0');
        if (v > (UINT64_MAX - d) / 10U) {
            return false;
        }
        v = v * 10U + d;
    }
    out = v;
    return true;
}

[[nodiscard]] inline bool parse_i64(std::string_view s, int64_t& out) noexcept {
    bool neg = false;
    if (!s.empty() && s.front() == '-') {
        neg = true;
        s.remove_prefix(1);
    }
    uint64_t mag = 0;
    if (!parse_u64(s, mag)) {
        return false;
    }
    if (neg) {
        if (mag > static_cast<uint64_t>(INT64_MAX) + 1U) {
            return false;
        }
        out = mag == static_cast<uint64_t>(INT64_MAX) + 1U ? INT64_MIN : -static_cast<int64_t>(mag);
    } else {
        if (mag > static_cast<uint64_t>(INT64_MAX)) {
            return false;
        }
        out = static_cast<int64_t>(mag);
    }
    return true;
}

// "123.45" -> 1234500 ticks. Rejects more than kPriceDecimals fractional digits.
[[nodiscard]] inline bool parse_price(std::string_view s, int64_t& ticks) noexcept {
    bool neg = false;
    if (!s.empty() && s.front() == '-') {
        neg = true;
        s.remove_prefix(1);
    }
    if (s.empty()) {
        return false;
    }
    const std::size_t dot = s.find('.');
    std::string_view ip = dot == std::string_view::npos ? s : s.substr(0, dot);
    std::string_view fp = dot == std::string_view::npos ? std::string_view{} : s.substr(dot + 1);
    if (ip.empty() || fp.size() > static_cast<std::size_t>(kPriceDecimals) ||
        (dot != std::string_view::npos && fp.empty())) {
        return false;
    }
    uint64_t iv = 0;
    if (!parse_u64(ip, iv)) {
        return false;
    }
    uint64_t fv = 0;
    if (!fp.empty() && !parse_u64(fp, fv)) {
        return false;
    }
    for (std::size_t i = fp.size(); i < static_cast<std::size_t>(kPriceDecimals); ++i) {
        fv *= 10U;
    }
    uint64_t scale = 1;
    for (int i = 0; i < kPriceDecimals; ++i) {
        scale *= 10U;
    }
    if (iv > (static_cast<uint64_t>(INT64_MAX) - fv) / scale) {
        return false;
    }
    const auto mag = static_cast<int64_t>(iv * scale + fv);
    ticks = neg ? -mag : mag;
    return true;
}

// ---------------------------------------------------------------------------------------------
// Encoder
// ---------------------------------------------------------------------------------------------
// Builds the body first at a fixed offset, then writes "8=FIX.4.4|9=<len>|" right-aligned in
// front of it and appends "10=CCC|". One pass, no memmove.
class FixWriter {
public:
    static constexpr std::size_t kPrefixReserve = 32;

    void begin(char type, std::string_view sender, std::string_view target, uint64_t seq,
               uint64_t sending_time_ns) noexcept {
        pos_ = kPrefixReserve;
        overflow_ = false;
        add_char(tag::MsgType, type);
        add_str(tag::SenderCompID, sender);
        add_str(tag::TargetCompID, target);
        add_u64(tag::MsgSeqNum, seq);
        add_timestamp(tag::SendingTime, sending_time_ns);
    }

    void add_str(uint32_t t, std::string_view v) noexcept {
        if (!put_tag(t, v.size())) {
            return;
        }
        std::memcpy(buf_.data() + pos_, v.data(), v.size());
        pos_ += v.size();
        buf_[pos_++] = kSoh;
    }

    void add_char(uint32_t t, char c) noexcept {
        if (!put_tag(t, 1)) {
            return;
        }
        buf_[pos_++] = c;
        buf_[pos_++] = kSoh;
    }

    void add_u64(uint32_t t, uint64_t v) noexcept {
        if (!put_tag(t, 20)) {
            return;
        }
        pos_ += write_u64(buf_.data() + pos_, v);
        buf_[pos_++] = kSoh;
    }

    void add_i64(uint32_t t, int64_t v) noexcept {
        if (!put_tag(t, 21)) {
            return;
        }
        pos_ += write_i64(buf_.data() + pos_, v);
        buf_[pos_++] = kSoh;
    }

    void add_price(uint32_t t, int64_t ticks) noexcept {
        if (!put_tag(t, 32)) {
            return;
        }
        pos_ += write_price(buf_.data() + pos_, ticks);
        buf_[pos_++] = kSoh;
    }

    // SendingTime as integer nanoseconds since the session epoch (UTCTimestamp formatting is
    // omitted on purpose: the simulator and gateway share a clock, and the digits are fixed
    // width so BodyLength stays stable).
    void add_timestamp(uint32_t t, uint64_t ns) noexcept { add_u64(t, ns); }

    // Appends pre-encoded "tag=value<SOH>..." bytes (used when re-sending stored messages).
    void add_raw(std::string_view raw) noexcept {
        if (overflow_ || pos_ + raw.size() + 7U > buf_.size()) {
            overflow_ = true;
            return;
        }
        std::memcpy(buf_.data() + pos_, raw.data(), raw.size());
        pos_ += raw.size();
    }

    [[nodiscard]] std::size_t mark() const noexcept { return pos_; }
    [[nodiscard]] std::string_view since(std::size_t m) const noexcept {
        return {buf_.data() + m, pos_ - m};
    }
    [[nodiscard]] bool overflowed() const noexcept { return overflow_; }

    // Finalizes the frame. Returns [data, size] or size 0 on overflow.
    [[nodiscard]] std::string_view finish() noexcept {
        if (overflow_ || pos_ + 7U > buf_.size()) {
            return {};
        }
        const std::size_t body_len = pos_ - kPrefixReserve;
        char hdr[kPrefixReserve];
        std::size_t h = 0;
        std::memcpy(hdr, "8=FIX.4.4\x01" "9=", 12);
        h = 12;
        h += write_u64(hdr + h, body_len);
        hdr[h++] = kSoh;
        if (h > kPrefixReserve) {
            return {};
        }
        const std::size_t start = kPrefixReserve - h;
        std::memcpy(buf_.data() + start, hdr, h);
        uint32_t sum = 0;
        for (std::size_t i = start; i < pos_; ++i) {
            sum += static_cast<uint8_t>(buf_[i]);
        }
        sum %= 256U;
        buf_[pos_++] = '1';
        buf_[pos_++] = '0';
        buf_[pos_++] = '=';
        buf_[pos_++] = static_cast<char>('0' + static_cast<int>(sum / 100U));
        buf_[pos_++] = static_cast<char>('0' + static_cast<int>((sum / 10U) % 10U));
        buf_[pos_++] = static_cast<char>('0' + static_cast<int>(sum % 10U));
        buf_[pos_++] = kSoh;
        return {buf_.data() + start, pos_ - start};
    }

private:
    bool put_tag(uint32_t t, std::size_t value_reserve) noexcept {
        if (overflow_ || pos_ + 12U + value_reserve + 1U + 7U > buf_.size()) {
            overflow_ = true;
            return false;
        }
        pos_ += write_u64(buf_.data() + pos_, t);
        buf_[pos_++] = '=';
        return true;
    }

    std::array<char, kMaxMessageBytes> buf_{};
    std::size_t pos_{kPrefixReserve};
    bool overflow_{false};
};

// ---------------------------------------------------------------------------------------------
// Decoder
// ---------------------------------------------------------------------------------------------
enum class FixParseStatus : uint8_t {
    OK = 0,
    NEED_MORE_DATA,
    BAD_BEGIN_STRING,
    BAD_BODY_LENGTH,
    BAD_CHECKSUM,
    BAD_FIELD,
    TOO_MANY_FIELDS,
    MISSING_MSG_TYPE,
    TOO_LARGE,
};

struct FixField {
    uint32_t tag{0};
    std::string_view value{};
};

// Non-owning view over one validated message. Valid while the source bytes live.
struct FixMessageView {
    std::array<FixField, kMaxFields> fields{};
    std::size_t field_count{0};
    char msg_type{0};
    uint64_t seq{0};

    [[nodiscard]] const FixField* find(uint32_t t) const noexcept {
        for (std::size_t i = 0; i < field_count; ++i) {
            if (fields[i].tag == t) {
                return &fields[i];
            }
        }
        return nullptr;
    }
    [[nodiscard]] std::string_view get(uint32_t t) const noexcept {
        const FixField* f = find(t);
        return f != nullptr ? f->value : std::string_view{};
    }
    [[nodiscard]] bool get_u64(uint32_t t, uint64_t& out) const noexcept {
        const FixField* f = find(t);
        return f != nullptr && parse_u64(f->value, out);
    }
    [[nodiscard]] bool get_i64(uint32_t t, int64_t& out) const noexcept {
        const FixField* f = find(t);
        return f != nullptr && parse_i64(f->value, out);
    }
    [[nodiscard]] bool get_price(uint32_t t, int64_t& out) const noexcept {
        const FixField* f = find(t);
        return f != nullptr && parse_price(f->value, out);
    }
    [[nodiscard]] char get_char(uint32_t t) const noexcept {
        const FixField* f = find(t);
        return (f != nullptr && f->value.size() == 1) ? f->value[0] : '\0';
    }
    [[nodiscard]] bool flag(uint32_t t) const noexcept { return get_char(t) == 'Y'; }
};

class FixCodec {
public:
    // Parses one complete frame at the start of [data, data+len).
    // On OK, `consumed` is the frame size and `out` views into `data`.
    // On NEED_MORE_DATA nothing is consumed. Any other status means the stream is corrupt at
    // this position (caller should drop the session or resync).
    [[nodiscard]] static FixParseStatus parse(const char* data, std::size_t len, FixMessageView& out,
                                              std::size_t& consumed) noexcept {
        consumed = 0;
        constexpr std::string_view kPrefix = "8=FIX.4.4\x01" "9=";
        if (len < kPrefix.size()) {
            return std::string_view(data, len) == kPrefix.substr(0, len) ? FixParseStatus::NEED_MORE_DATA
                                                                         : FixParseStatus::BAD_BEGIN_STRING;
        }
        if (std::memcmp(data, kPrefix.data(), kPrefix.size()) != 0) {
            return FixParseStatus::BAD_BEGIN_STRING;
        }
        std::size_t p = kPrefix.size();
        uint64_t body_len = 0;
        std::size_t digits = 0;
        while (p < len && data[p] != kSoh) {
            const char c = data[p];
            if (c < '0' || c > '9' || digits >= 6) {
                return FixParseStatus::BAD_BODY_LENGTH;
            }
            body_len = body_len * 10U + static_cast<uint64_t>(c - '0');
            ++digits;
            ++p;
        }
        if (p >= len) {
            return FixParseStatus::NEED_MORE_DATA;
        }
        if (digits == 0) {
            return FixParseStatus::BAD_BODY_LENGTH;
        }
        ++p;  // SOH after BodyLength
        const std::size_t body_start = p;
        if (body_len > kMaxMessageBytes) {
            return FixParseStatus::TOO_LARGE;
        }
        const std::size_t body_end = body_start + static_cast<std::size_t>(body_len);
        const std::size_t total = body_end + 7U;  // "10=CCC|"
        if (len < total) {
            return FixParseStatus::NEED_MORE_DATA;
        }
        if (body_len == 0 || data[body_end - 1U] != kSoh) {
            return FixParseStatus::BAD_BODY_LENGTH;
        }
        if (data[body_end] != '1' || data[body_end + 1U] != '0' || data[body_end + 2U] != '=' ||
            data[body_end + 6U] != kSoh) {
            return FixParseStatus::BAD_BODY_LENGTH;
        }
        uint32_t want = 0;
        for (std::size_t i = 3; i < 6; ++i) {
            const char c = data[body_end + i];
            if (c < '0' || c > '9') {
                return FixParseStatus::BAD_CHECKSUM;
            }
            want = want * 10U + static_cast<uint32_t>(c - '0');
        }
        uint32_t sum = 0;
        for (std::size_t i = 0; i < body_end; ++i) {
            sum += static_cast<uint8_t>(data[i]);
        }
        if ((sum % 256U) != want) {
            return FixParseStatus::BAD_CHECKSUM;
        }
        // Tokenize body
        out.field_count = 0;
        out.msg_type = 0;
        out.seq = 0;
        p = body_start;
        while (p < body_end) {
            uint32_t t = 0;
            std::size_t td = 0;
            while (p < body_end && data[p] != '=') {
                const char c = data[p];
                if (c < '0' || c > '9' || td >= 9) {
                    return FixParseStatus::BAD_FIELD;
                }
                t = t * 10U + static_cast<uint32_t>(c - '0');
                ++td;
                ++p;
            }
            if (p >= body_end || td == 0 || t == 0) {
                return FixParseStatus::BAD_FIELD;
            }
            ++p;  // '='
            const std::size_t vstart = p;
            while (p < body_end && data[p] != kSoh) {
                ++p;
            }
            if (p >= body_end || p == vstart) {
                return FixParseStatus::BAD_FIELD;
            }
            if (out.field_count >= kMaxFields) {
                return FixParseStatus::TOO_MANY_FIELDS;
            }
            out.fields[out.field_count++] = FixField{t, std::string_view(data + vstart, p - vstart)};
            ++p;  // SOH
        }
        if (out.field_count == 0 || out.fields[0].tag != tag::MsgType || out.fields[0].value.size() != 1) {
            return FixParseStatus::MISSING_MSG_TYPE;
        }
        out.msg_type = out.fields[0].value[0];
        uint64_t seq = 0;
        if (!out.get_u64(tag::MsgSeqNum, seq)) {
            return FixParseStatus::BAD_FIELD;
        }
        out.seq = seq;
        consumed = total;
        return FixParseStatus::OK;
    }
};

// Byte-stream framer for FIX over TCP (handles split and coalesced frames).
template <std::size_t Capacity = 65536>
class FixStreamParser {
public:
    void reset() noexcept {
        head_ = 0;
        tail_ = 0;
    }

    // Calls on_msg(const FixMessageView&) for each complete frame. Returns the first error,
    // or OK / NEED_MORE_DATA.
    template <typename OnMsg>
    [[nodiscard]] FixParseStatus feed(const uint8_t* data, std::size_t len, OnMsg&& on_msg) noexcept {
        if (len > Capacity - (tail_ - head_)) {
            return FixParseStatus::TOO_LARGE;
        }
        if (Capacity - tail_ < len) {
            std::memmove(buf_.data(), buf_.data() + head_, tail_ - head_);
            tail_ -= head_;
            head_ = 0;
        }
        std::memcpy(buf_.data() + tail_, data, len);
        tail_ += len;
        FixMessageView view{};
        while (head_ < tail_) {
            std::size_t consumed = 0;
            const auto st = FixCodec::parse(buf_.data() + head_, tail_ - head_, view, consumed);
            if (st == FixParseStatus::NEED_MORE_DATA) {
                break;
            }
            if (st != FixParseStatus::OK) {
                reset();
                return st;
            }
            on_msg(view);
            head_ += consumed;
        }
        if (head_ == tail_) {
            head_ = tail_ = 0;
        }
        return FixParseStatus::OK;
    }

    [[nodiscard]] std::size_t buffered() const noexcept { return tail_ - head_; }

private:
    std::array<char, Capacity> buf_{};
    std::size_t head_{0};
    std::size_t tail_{0};
};

}  // namespace llts::exec::fix
