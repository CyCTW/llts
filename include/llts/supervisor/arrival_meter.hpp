#pragma once

// The exchange side's own count of order messages: the most that arrived within one second, per
// connection and for the account. Used by the exchange simulator to check the message limits from the
// outside; it shares nothing with the gateways' permits.
//
// A message is read some time after it arrived. What is known is that it arrived after its stream was
// last seen empty and before it was read. Two messages count as "within one second" only when the
// second was read less than a second after the first could have arrived at the earliest, so a simulator
// that was not scheduled for a while never reports a burst that did not happen.

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>

namespace llts::sup {

// NEW, REPLACE or CANCEL as it stands in a connection's stream (one message per record)?
// Connection 0: SoupBinTCP unsequenced data (OUCH). Connection 1: FIX MsgType D, G or F.
[[nodiscard]] inline bool is_order_message(unsigned connection, const uint8_t* p, std::size_t n) noexcept {
    if (connection == 0) {
        return n > 3 && p[2] == 'U';
    }
    for (std::size_t i = 0; i + 4 < n && i < 40; ++i) {
        if (p[i] == 1 && std::memcmp(p + i + 1, "35=", 3) == 0) {
            const uint8_t t = p[i + 4];
            return t == 'D' || t == 'F' || t == 'G';
        }
    }
    return false;
}

class ArrivalMeter {
public:
    static constexpr unsigned kStreams = 3;  // connection 0, connection 1, hardware orders of connection 0
    static constexpr uint64_t kSecond = 1'000'000'000ULL;

    explicit ArrivalMeter(bool on) : on_(on) {
        if (on) {
            earliest_ = std::make_unique<std::array<std::array<uint64_t, kKept>, kStreams>>();
        }
    }
    [[nodiscard]] bool on() const noexcept { return on_; }

    // The stream was found empty; `ns` was read before looking.
    void empty(unsigned stream, uint64_t ns) noexcept { empty_ns_[stream] = ns; }

    void message(unsigned stream, uint64_t read_ns) noexcept {
        (*earliest_)[stream][tail_[stream]++ % kKept] = empty_ns_[stream];
        uint64_t in[kStreams];
        for (unsigned s = 0; s < kStreams; ++s) {
            head_[s] = tail_[s] - head_[s] > kKept ? tail_[s] - kKept : head_[s];
            while (head_[s] != tail_[s] && read_ns - (*earliest_)[s][head_[s] % kKept] >= kSecond) {
                ++head_[s];
            }
            in[s] = tail_[s] - head_[s];
        }
        raise(peak_[0], in[0] + in[2]);
        raise(peak_[1], in[1]);
        raise(peak_account_, in[0] + in[1] + in[2]);
    }

    [[nodiscard]] uint64_t peak(unsigned connection) const noexcept { return peak_[connection]; }
    [[nodiscard]] uint64_t peak_account() const noexcept { return peak_account_; }
    [[nodiscard]] uint64_t messages(unsigned connection) const noexcept {
        return connection == 0 ? tail_[0] + tail_[2] : tail_[1];
    }

private:
    static constexpr std::size_t kKept = 16384;
    static void raise(uint64_t& m, uint64_t v) noexcept { m = v > m ? v : m; }

    bool on_;
    std::unique_ptr<std::array<std::array<uint64_t, kKept>, kStreams>> earliest_;
    uint64_t empty_ns_[kStreams]{};
    uint64_t head_[kStreams]{}, tail_[kStreams]{};
    uint64_t peak_[2]{}, peak_account_{0};
};

}  // namespace llts::sup
