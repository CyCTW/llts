#pragma once

#include <algorithm>
#include <cstdint>

namespace llts::exec {

// Why an order session is not up (`ctl <tag> status`, supervisor log).
enum class SessionDown : uint32_t {
    NONE = 0,
    STARTING = 1,     // the gateway process (re)started, its first login is not answered yet
    PEER_SILENT = 2,  // FIX: neither heartbeats nor an answer to our TestRequest; OUCH: SilenceTimer
    PEER_LOGOUT = 3,  // the venue ended the session
    REJECTED = 4,     // the venue refused the login
    SEQ_TOO_LOW = 5,  // FIX: the venue continues with a MsgSeqNum we have already seen, without a reset
    // FIX: an operator has asked for a login with ResetSeqNumFlag=Y (ctl reset-seq)
    RESETTING = 6,        // sent, not answered yet
    RESET_REFUSED = 7,    // the venue answered with a Logout or a Reject
    RESET_NO_ANSWER = 8,
    RESET_NO_FLAG = 9,    // the venue logged us on without ResetSeqNumFlag=Y: nobody knows its numbers
};

[[nodiscard]] constexpr const char* session_down_text(SessionDown d) noexcept {
    switch (d) {
        case SessionDown::NONE: return "none";
        case SessionDown::STARTING: return "gateway started, login not answered yet";
        case SessionDown::PEER_SILENT: return "venue stopped answering";
        case SessionDown::PEER_LOGOUT: return "venue ended the session";
        case SessionDown::REJECTED: return "venue refused the login";
        case SessionDown::SEQ_TOO_LOW: return "venue sequence number too low, needs an operator";
        case SessionDown::RESETTING: return "sequence reset sent, not answered yet";
        case SessionDown::RESET_REFUSED: return "venue refused the sequence reset, needs an operator";
        case SessionDown::RESET_NO_ANSWER: return "venue did not answer the sequence reset, needs an operator";
        case SessionDown::RESET_NO_FLAG: return "venue did not confirm the sequence reset (no ResetSeqNumFlag=Y), needs an operator";
    }
    return "?";
}

// Every login attempt uses up a sequence number of the venue. Repeating it would sooner or later reach
// the number we expect and hide the messages in between, so FIX leaves this case to people. The same goes
// for a sequence reset that did not work out.
[[nodiscard]] constexpr bool may_relogin(SessionDown d) noexcept { return d < SessionDown::SEQ_TOO_LOW; }

// When to log on (again). The first attempt follows kFirstNs after a loss; an attempt that is not answered
// is repeated after 1, 2, 4, then every 5 seconds. A session that is lost again before it was up for
// kStableNs goes on where the waiting had got to, so a venue that keeps dropping us is not hammered.
class ReloginTimer {
public:
    static constexpr uint64_t kFirstNs = 100'000'000ULL;
    static constexpr uint64_t kAnswerNs = 1'000'000'000ULL;
    static constexpr uint64_t kMaxNs = 5'000'000'000ULL;
    static constexpr uint64_t kStableNs = 10'000'000'000ULL;

    void logon_sent(uint64_t now_ns) noexcept {
        tries_ = std::min(tries_ + 1U, 4U);
        next_ns_ = now_ns + wait_ns();
    }
    void up(uint64_t now_ns) noexcept { up_since_ns_ = now_ns; }
    void lost(uint64_t now_ns) noexcept {
        if (now_ns - up_since_ns_ >= kStableNs) {
            tries_ = 0;
        }
        next_ns_ = now_ns + wait_ns();
    }
    [[nodiscard]] bool due(uint64_t now_ns) const noexcept { return now_ns >= next_ns_; }

private:
    [[nodiscard]] uint64_t wait_ns() const noexcept {
        return tries_ == 0 ? kFirstNs : std::min(kAnswerNs << (tries_ - 1U), kMaxNs);
    }

    uint32_t tries_{0};
    uint64_t next_ns_{0};
    uint64_t up_since_ns_{0};
};

// SoupBinTCP has no TestRequest: each side sends a heartbeat after a second without anything else, and a
// peer that was not heard from for `limit` is gone. Only time in which we looked counts: after a pause of our
// own (SIGSTOP, a machine too busy to run us) what the venue sent meanwhile may not have been read yet.
class SilenceTimer {
public:
    static constexpr uint64_t kVenueHeartbeatNs = 1'000'000'000ULL;
    static constexpr uint64_t kDefaultLimitNs = 15'000'000'000ULL;  // what the SoupBinTCP specification suggests
    static constexpr uint64_t kMinLimitNs = 2 * kVenueHeartbeatNs;
    static constexpr uint64_t kMaxStepNs = 200'000'000ULL;  // twice the interval ord-gw asks at

    explicit SilenceTimer(uint64_t limit_ns) noexcept : limit_ns_(limit_ns) {}

    // To be asked regularly while the session is up. last_rx_ns: when anything arrived last.
    [[nodiscard]] bool expired(uint64_t last_rx_ns, uint64_t now_ns) noexcept {
        if (last_rx_ns != last_rx_ns_) {
            last_rx_ns_ = last_rx_ns;
            silent_ns_ = 0;
        } else {
            silent_ns_ += std::min(now_ns - asked_ns_, kMaxStepNs);
        }
        asked_ns_ = now_ns;
        return silent_ns_ >= limit_ns_;
    }

private:
    uint64_t limit_ns_;
    uint64_t last_rx_ns_{0};
    uint64_t asked_ns_{0};
    uint64_t silent_ns_{0};
};

}  // namespace llts::exec
