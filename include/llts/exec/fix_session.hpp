#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string_view>

#include "llts/common/platform.hpp"
#include "llts/common/silence.hpp"
#include "llts/exec/fix_codec.hpp"
#include "llts/exec/session_relogin.hpp"

namespace llts::exec::fix {

enum class FixSessionState : uint8_t {
    DISCONNECTED = 0,
    LOGON_SENT = 1,
    ACTIVE = 2,
    LOGOUT_SENT = 3,
    CLOSED = 4,
};

struct FixSessionConfig {
    std::string_view sender{"LLTS"};
    std::string_view target{"VENUE"};
    uint64_t heartbeat_interval_ns{1'000'000'000ULL};
    bool initiator{true};
    // A ResendRequest (or part of the resent range) can itself be lost. If the gap has not
    // closed after this long, the request is re-issued from the current next_in.
    uint64_t resend_timeout_ns{200'000'000ULL};
    // false: a ResendRequest is answered with SequenceReset-GapFill only (order sessions, see
    // FixVenueAdapter). FixSessionStats::app_not_resent counts what was skipped, breaks() tells when it
    // matters.
    bool resend_app{true};
};

// Sequence numbers that survive a process restart (lives in SHM or an mmap'd file owned by
// the gateway). Updated with relaxed stores on every send/receive.
struct FixSeqPersist {
    std::atomic<uint64_t> next_out_seq{1};
    std::atomic<uint64_t> next_in_seq{1};
};

struct FixSessionStats {
    uint64_t app_sent{0};
    uint64_t app_received{0};
    uint64_t heartbeats_sent{0};
    uint64_t test_requests_sent{0};
    uint64_t resend_requests_sent{0};
    uint64_t resend_requests_received{0};
    uint64_t messages_resent{0};
    uint64_t gap_fills_sent{0};
    uint64_t app_not_resent{0};
    uint64_t gap_fills_received{0};
    uint64_t possdup_ignored{0};
    uint64_t gapped_ignored{0};
    uint64_t seq_too_low{0};
    uint64_t parse_errors{0};
    uint64_t timeouts{0};
    uint64_t logons_received{0};
    uint64_t resets_received{0};  // the peer started its numbers over (Logon) or jumped ahead (SequenceReset)
};

// FIX 4.4 session layer (initiator or acceptor).
//
//   - MsgSeqNum in both directions; inbound gap -> ResendRequest(expected, 0) and the gapped
//     message is dropped (it comes back in the resend).
//   - no progress on an outstanding ResendRequest within resend_timeout_ns -> re-request
//     (the request or the resent messages may have been lost as well).
//   - ResendRequest from the peer: stored application messages are re-sent with
//     PossDupFlag=Y + OrigSendingTime; admin messages and evicted entries become
//     SequenceReset-GapFill (so do application messages with FixSessionConfig::resend_app off).
//   - SequenceReset (GapFill and Reset modes), Heartbeat / TestRequest liveness, Logout.
//   - MsgSeqNum lower than expected without PossDupFlag or a reset: nothing in the message counts (also
//     not a ResendRequest), Logout, session closed. What still arrives on a closed session is ignored.
//   - Logon with ResetSeqNumFlag=Y starts both directions over at 1; SequenceReset-Reset only goes up.
//   - logon(now, true) asks for such a reset (an operator's decision, never made here). Only the venue's
//     Logon with ResetSeqNumFlag=Y confirms it; until then the old numbers stay in FixSeqPersist, and
//     they are back after a refusal, an answer without the flag, or none within kResetAnswerNs. The
//     session is closed then.
//   - Optional FixSeqPersist so a restarted gateway resumes its sequence numbers.
//   - The session never logs on again by itself: when active() is false, down_reason() tells why, and the
//     owner calls on_connect() + logon() (exec::ReloginTimer says when).
//
// Zero allocation after construction. Transport is a plain function pointer.
template <std::size_t StoreCapacity = 4096>
class FixSession {
    static_assert(is_power_of_two(StoreCapacity));

public:
    static constexpr uint64_t kResetAnswerNs = 5'000'000'000ULL;

    using SendFn = void (*)(void* ctx, const char* data, std::size_t len);

    explicit FixSession(FixSessionConfig cfg = {})
        : store_(std::make_unique<StoredMsg[]>(StoreCapacity)), parser_(std::make_unique<FixStreamParser<>>()) {
        configure(cfg);
    }

    void configure(FixSessionConfig cfg) noexcept {
        cfg_ = cfg;
        copy_id(sender_, sender_len_, cfg.sender);
        copy_id(target_, target_len_, cfg.target);
    }

    void set_transport(void* ctx, SendFn fn) noexcept {
        tx_ctx_ = ctx;
        tx_fn_ = fn;
    }

    void set_persist(FixSeqPersist* p) noexcept { persist_ = p; }

    // Resume sequence numbers (from FixSeqPersist after a restart).
    void restore_seqs(uint64_t next_out, uint64_t next_in) noexcept {
        next_out_ = next_out == 0 ? 1 : next_out;
        next_in_ = next_in == 0 ? 1 : next_in;
        persist();
    }

    // New TCP connection: parser state is per connection, sequence numbers are per session.
    // What an initiator sent on the previous connection is not resent, only gap-filled: those are orders,
    // decided on a market that is gone, and the reconciliation that follows a logon would take one that
    // arrives after it for lost. An acceptor's reports are still resent.
    void on_connect() noexcept {
        end_reset();
        parser_->reset();
        state_ = FixSessionState::DISCONNECTED;
        down_ = SessionDown::NONE;
        test_req_outstanding_ = false;
        reset_sent_ = false;
        if (cfg_.initiator) {
            resend_floor_ = next_out_;
        }
    }

    void logon(uint64_t now_ns, bool reset_seq = false) noexcept {
        if (reset_seq) {
            resetting_ = true;  // from here on nothing is persisted
            old_out_ = next_out_;
            old_in_ = next_in_;
            reset_silence_.reset();
            (void)reset_silence_.observe(0, now_ns, 0);
            next_out_ = next_in_ = 1;
            resend_floor_ = 1;
            resend_pending_ = false;
            resend_target_ = 0;
            down_ = SessionDown::RESETTING;
        }
        send_logon(now_ns, reset_seq);
        state_ = FixSessionState::LOGON_SENT;
    }

    // An acceptor that lost its sequence numbers answers the peer's Logon: both sides start over, the
    // Logon was message 1.
    void accept_with_reset(uint64_t now_ns) noexcept {
        restore_seqs(1, 2);
        state_ = FixSessionState::ACTIVE;
        down_ = SessionDown::NONE;
        last_rx_ns_ = now_ns;
        send_logon(now_ns, true);
    }

    void logout(uint64_t now_ns) noexcept {
        begin_admin(msg_type::Logout, now_ns);
        flush_admin(now_ns);
        state_ = FixSessionState::LOGOUT_SENT;
    }

    // Sends one application message. `add_fields(FixWriter&)` appends the body fields.
    template <typename AddFields>
    bool send_app(char type, uint64_t now_ns, AddFields&& add_fields) noexcept {
        const uint64_t seq = next_out_;
        writer_.begin(type, id(sender_, sender_len_), id(target_, target_len_), seq, now_ns);
        const std::size_t m = writer_.mark();
        add_fields(writer_);
        if (writer_.overflowed()) {
            return false;
        }
        const std::string_view app = writer_.since(m);
        StoredMsg& s = store_[seq & (StoreCapacity - 1U)];
        if (app.size() <= s.body.size()) {
            s.seq = seq;
            s.type = type;
            s.orig_sending_ns = now_ns;
            s.len = static_cast<uint16_t>(app.size());
            std::memcpy(s.body.data(), app.data(), app.size());
        } else {
            s.seq = 0;  // too big to store: will be gap-filled on resend
        }
        const std::string_view frame = writer_.finish();
        if (frame.empty()) {
            return false;
        }
        ++next_out_;
        persist();
        transmit(frame, now_ns);
        ++stats_.app_sent;
        return true;
    }

    // Feeds received bytes. `on_app(const FixMessageView&)` sees in-sequence application
    // messages exactly once.
    template <typename OnApp>
    void on_bytes(const uint8_t* data, std::size_t len, uint64_t now_ns, OnApp&& on_app) noexcept {
        const auto st = parser_->feed(data, len, [&](const FixMessageView& m) noexcept {
            handle(m, now_ns, on_app);
        });
        if (st != FixParseStatus::OK && st != FixParseStatus::NEED_MORE_DATA) {
            ++stats_.parse_errors;
        }
    }

    // Liveness timer. Returns false if the peer is considered dead.
    bool on_timer(uint64_t now_ns) noexcept {
        if (state_ != FixSessionState::ACTIVE) {
            // Only time in which we looked: after a pause of our own the answer may be waiting to be read.
            if (resetting_ && reset_silence_.observe(0, now_ns, kResetAnswerNs / 4U) >= kResetAnswerNs) {
                reset_failed(SessionDown::RESET_NO_ANSWER, now_ns);
            }
            return true;
        }
        const uint64_t hb = cfg_.heartbeat_interval_ns;
        maybe_rerequest(now_ns);
        if (now_ns - last_tx_ns_ >= hb) {
            send_heartbeat(now_ns, {});
        }
        if (!test_req_outstanding_ && now_ns - last_rx_ns_ >= hb + hb / 5U) {
            begin_admin(msg_type::TestRequest, now_ns);
            writer_.add_u64(tag::TestReqID, now_ns);
            flush_admin(now_ns);
            test_req_outstanding_ = true;
            test_req_sent_ns_ = now_ns;
            ++stats_.test_requests_sent;
        } else if (test_req_outstanding_ && now_ns - test_req_sent_ns_ >= hb) {
            ++stats_.timeouts;
            state_ = FixSessionState::DISCONNECTED;
            down_ = SessionDown::PEER_SILENT;
            return false;
        }
        return true;
    }

    [[nodiscard]] FixSessionState state() const noexcept { return state_; }
    [[nodiscard]] bool active() const noexcept { return state_ == FixSessionState::ACTIVE; }
    // Why the session ended; NONE while it is up or a logon is on its way.
    [[nodiscard]] SessionDown down_reason() const noexcept { return down_; }
    [[nodiscard]] uint64_t next_out_seq() const noexcept { return next_out_; }
    [[nodiscard]] uint64_t next_in_seq() const noexcept { return next_in_; }
    [[nodiscard]] const FixSessionStats& stats() const noexcept { return stats_; }
    [[nodiscard]] bool resend_pending() const noexcept { return resend_pending_; }
    // Goes up when the session stays up but messages are gone for good: the peer does not have orders sent
    // on this connection, or it skipped numbers of its own. Open orders have to be reconciled.
    [[nodiscard]] uint64_t breaks() const noexcept { return breaks_; }
    [[nodiscard]] uint64_t too_low_seq() const noexcept { return too_low_seq_; }  // SEQ_TOO_LOW: what came

private:
    struct StoredMsg {
        uint64_t seq{0};
        uint64_t orig_sending_ns{0};
        char type{0};
        uint16_t len{0};
        std::array<char, 384> body{};
    };

    static void copy_id(std::array<char, 24>& dst, std::size_t& n, std::string_view s) noexcept {
        n = s.size() < dst.size() ? s.size() : dst.size();
        std::memcpy(dst.data(), s.data(), n);
    }
    static std::string_view id(const std::array<char, 24>& a, std::size_t n) noexcept {
        return {a.data(), n};
    }

    // Back to the numbers from before a reset that was not confirmed.
    void end_reset() noexcept {
        if (resetting_) {
            resetting_ = false;
            restore_seqs(old_out_, old_in_);
        }
    }
    void reset_failed(SessionDown why, uint64_t now_ns) noexcept {
        if (why == SessionDown::RESET_NO_FLAG) {
            logout(now_ns);
        }
        end_reset();
        state_ = FixSessionState::CLOSED;
        down_ = why;
    }

    void persist() noexcept {
        if (persist_ != nullptr && !resetting_) {
            persist_->next_out_seq.store(next_out_, std::memory_order_relaxed);
            persist_->next_in_seq.store(next_in_, std::memory_order_relaxed);
        }
    }

    void transmit(std::string_view frame, uint64_t now_ns) noexcept {
        last_tx_ns_ = now_ns;
        if (tx_fn_ != nullptr) {
            tx_fn_(tx_ctx_, frame.data(), frame.size());
        }
    }

    void send_logon(uint64_t now_ns, bool reset_seq) noexcept {
        begin_admin(msg_type::Logon, now_ns);
        writer_.add_u64(tag::EncryptMethod, 0);
        writer_.add_u64(tag::HeartBtInt, cfg_.heartbeat_interval_ns / 1'000'000'000ULL);
        if (reset_seq) {
            writer_.add_char(tag::ResetSeqNumFlag, 'Y');
        }
        flush_admin(now_ns);
        reset_sent_ = reset_seq;
    }

    void begin_admin(char type, uint64_t now_ns) noexcept {
        writer_.begin(type, id(sender_, sender_len_), id(target_, target_len_), next_out_, now_ns);
    }

    void flush_admin(uint64_t now_ns) noexcept {
        const std::string_view frame = writer_.finish();
        if (frame.empty()) {
            return;
        }
        store_[next_out_ & (StoreCapacity - 1U)].seq = 0;  // admin: gap-fill on resend
        ++next_out_;
        persist();
        transmit(frame, now_ns);
    }

    void send_heartbeat(uint64_t now_ns, std::string_view test_req_id) noexcept {
        begin_admin(msg_type::Heartbeat, now_ns);
        if (!test_req_id.empty()) {
            writer_.add_str(tag::TestReqID, test_req_id);
        }
        flush_admin(now_ns);
        ++stats_.heartbeats_sent;
    }

    void send_resend_request(uint64_t now_ns) noexcept {
        begin_admin(msg_type::ResendRequest, now_ns);
        writer_.add_u64(tag::BeginSeqNo, next_in_);
        writer_.add_u64(tag::EndSeqNo, 0);
        flush_admin(now_ns);
        resend_pending_ = true;
        resend_sent_ns_ = now_ns;
        resend_from_ = next_in_;
        ++stats_.resend_requests_sent;
    }

    // Outstanding resend made no progress for resend_timeout_ns: ask again.
    void maybe_rerequest(uint64_t now_ns) noexcept {
        if (resend_pending_ && next_in_ == resend_from_ && now_ns - resend_sent_ns_ >= cfg_.resend_timeout_ns) {
            send_resend_request(now_ns);
        } else if (resend_pending_ && next_in_ != resend_from_) {
            resend_from_ = next_in_;  // progress: restart the clock
            resend_sent_ns_ = now_ns;
        }
    }

    void send_gap_fill(uint64_t at_seq, uint64_t new_seq, uint64_t now_ns) noexcept {
        writer_.begin(msg_type::SequenceReset, id(sender_, sender_len_), id(target_, target_len_), at_seq,
                      now_ns);
        writer_.add_char(tag::PossDupFlag, 'Y');
        writer_.add_char(tag::GapFillFlag, 'Y');
        writer_.add_u64(tag::NewSeqNo, new_seq);
        const std::string_view frame = writer_.finish();
        if (!frame.empty()) {
            transmit(frame, now_ns);
            ++stats_.gap_fills_sent;
        }
    }

    void do_resend(uint64_t begin, uint64_t end, uint64_t now_ns) noexcept {
        const uint64_t last = next_out_ - 1U;
        if (end == 0 || end > last) {
            end = last;
        }
        if (begin < 1) {
            begin = 1;
        }
        if (begin > end) {
            return;
        }
        // What is no longer stored is only gap-filled.
        const uint64_t oldest = next_out_ > StoreCapacity ? next_out_ - StoreCapacity : 1U;
        const uint64_t first = begin > oldest ? begin : (end < oldest ? end + 1U : oldest);
        bool lost = !cfg_.resend_app && resend_floor_ != 0 && begin < oldest && resend_floor_ < oldest && end >= resend_floor_;
        uint64_t gap_start = begin < first ? begin : 0;
        for (uint64_t s = first; s <= end; ++s) {
            const StoredMsg& m = store_[s & (StoreCapacity - 1U)];
            const bool resend = cfg_.resend_app && s >= resend_floor_;
            if (m.seq == s && !resend) {
                ++stats_.app_not_resent;
                lost = lost || s >= resend_floor_;
            }
            if (m.seq == s && resend) {
                if (gap_start != 0) {
                    send_gap_fill(gap_start, s, now_ns);
                    gap_start = 0;
                }
                writer_.begin(m.type, id(sender_, sender_len_), id(target_, target_len_), s, now_ns);
                writer_.add_char(tag::PossDupFlag, 'Y');
                writer_.add_u64(tag::OrigSendingTime, m.orig_sending_ns);
                writer_.add_raw(std::string_view(m.body.data(), m.len));
                const std::string_view frame = writer_.finish();
                if (!frame.empty()) {
                    transmit(frame, now_ns);
                    ++stats_.messages_resent;
                }
            } else if (gap_start == 0) {
                gap_start = s;
            }
        }
        if (gap_start != 0) {
            send_gap_fill(gap_start, end + 1U, now_ns);
        }
        if (lost) {
            ++breaks_;
            resend_floor_ = next_out_;  // asked for once more: already known
        }
    }

    // MsgSeqNum lower than expected without PossDup is a fatal session error.
    void seq_too_low(uint64_t seq, uint64_t now_ns) noexcept {
        ++stats_.seq_too_low;
        too_low_seq_ = seq;
        if (state_ != FixSessionState::CLOSED) {  // once: the peer's answer is too low as well
            logout(now_ns);
        }
        state_ = FixSessionState::CLOSED;
        down_ = SessionDown::SEQ_TOO_LOW;
    }

    template <typename OnApp>
    void handle(const FixMessageView& m, uint64_t now_ns, OnApp& on_app) noexcept {
        const char t = m.msg_type;
        if (state_ == FixSessionState::CLOSED && (cfg_.initiator || t != msg_type::Logon)) {
            return;  // the rest of a connection that is over; an initiator logs on over a new one
        }
        last_rx_ns_ = now_ns;
        test_req_outstanding_ = false;

        if (LLTS_UNLIKELY(resetting_)) {
            if (t == msg_type::Logout || t == msg_type::Reject) {
                return reset_failed(SessionDown::RESET_REFUSED, now_ns);
            }
            if (t != msg_type::Logon) {
                return;  // still from before
            }
            if (!m.flag(tag::ResetSeqNumFlag)) {
                return reset_failed(SessionDown::RESET_NO_FLAG, now_ns);
            }
            resetting_ = false;
        }

        if (t == msg_type::Logon) {
            ++stats_.logons_received;
            bool answer = false;
            if (m.flag(tag::ResetSeqNumFlag)) {
                ++stats_.resets_received;
                next_in_ = 1;
                resend_pending_ = false;
                resend_target_ = 0;
                if (!cfg_.initiator) {
                    next_out_ = 1;
                } else if (!reset_sent_) {
                    // Not asked for by us. A Logon of ours it answers was message 1. (Should the peer not
                    // count it, it asks for 1 again and gets a GapFill.)
                    answer = state_ == FixSessionState::ACTIVE;
                    next_out_ = answer ? 1U : 2U;
                    resend_floor_ = next_out_;
                    ++breaks_;
                }
                reset_sent_ = false;
            }
            if (m.seq < next_in_) {  // (a Logon is never resent)
                return seq_too_low(m.seq, now_ns);  // not a session to trade on: every later message would be too low
            }
            state_ = FixSessionState::ACTIVE;
            if (!cfg_.initiator || answer) {
                // Acceptor answers every Logon (also a re-logon from a restarted initiator), and confirms
                // a reset.
                send_logon(now_ns, m.flag(tag::ResetSeqNumFlag));
            }
            down_ = SessionDown::NONE;
        }

        const bool reset_mode = t == msg_type::SequenceReset && !m.flag(tag::GapFillFlag);  // ignores MsgSeqNum
        if (m.seq < next_in_ && !m.flag(tag::PossDupFlag) && !reset_mode) {
            return seq_too_low(m.seq, now_ns);
        }

        if (t == msg_type::SequenceReset) {
            uint64_t new_seq = 0;
            if (!m.get_u64(tag::NewSeqNo, new_seq)) {
                return;
            }
            if (!reset_mode) {
                if (m.seq > next_in_) {
                    if (m.seq > resend_target_) {
                        resend_target_ = m.seq;
                    }
                    if (!resend_pending_) {
                        send_resend_request(now_ns);
                    } else {
                        maybe_rerequest(now_ns);
                    }
                    return;
                }
                if (new_seq > next_in_) {
                    next_in_ = new_seq;
                    ++stats_.gap_fills_received;
                }
            } else if (new_seq < next_in_) {
                return seq_too_low(new_seq, now_ns);  // it can only go up
            } else if (new_seq > next_in_) {
                next_in_ = new_seq;  // the messages in between are not coming
                ++stats_.resets_received;
                ++breaks_;
            }
            if (resend_pending_ && next_in_ > resend_target_) {
                resend_pending_ = false;
            }
            persist();
            return;
        }

        if (m.seq < next_in_) {
            ++stats_.possdup_ignored;
            return;
        }

        if (t == msg_type::ResendRequest) {
            // Honour resend requests even while we are gapped ourselves.
            uint64_t b = 0;
            uint64_t e = 0;
            if (m.get_u64(tag::BeginSeqNo, b) && m.get_u64(tag::EndSeqNo, e)) {
                ++stats_.resend_requests_received;
                do_resend(b, e, now_ns);
            }
            if (m.seq == next_in_) {
                ++next_in_;
                persist();
            } else {
                if (m.seq > resend_target_) {
                    resend_target_ = m.seq;
                }
                if (!resend_pending_) {
                    send_resend_request(now_ns);
                } else {
                    maybe_rerequest(now_ns);
                }
            }
            return;
        }

        if (m.seq > next_in_) {
            ++stats_.gapped_ignored;
            if (m.seq > resend_target_) {
                resend_target_ = m.seq;
            }
            if (!resend_pending_) {
                send_resend_request(now_ns);
            } else {
                maybe_rerequest(now_ns);
            }
            return;
        }

        // In sequence. Application messages are handed over *before* next_in is advanced and
        // persisted: a crash in between re-requests the message (at-least-once, the consumer
        // de-duplicates by ExecID) instead of silently losing it.
        if (!is_admin(t)) {
            ++stats_.app_received;
            on_app(m);
        }
        ++next_in_;
        persist();
        if (resend_pending_ && next_in_ > resend_target_) {
            resend_pending_ = false;
        }
        switch (t) {
            case msg_type::Logon:
                break;
            case msg_type::Heartbeat:
                break;
            case msg_type::TestRequest:
                send_heartbeat(now_ns, m.get(tag::TestReqID));
                break;
            case msg_type::Logout:
                if (state_ != FixSessionState::LOGOUT_SENT && state_ != FixSessionState::CLOSED) {
                    logout(now_ns);
                }
                state_ = FixSessionState::CLOSED;
                down_ = SessionDown::PEER_LOGOUT;
                break;
            case msg_type::Reject:
                break;
            default:
                break;  // application message: already delivered above
        }
    }

    FixSessionConfig cfg_{};
    std::array<char, 24> sender_{};
    std::array<char, 24> target_{};
    std::size_t sender_len_{0};
    std::size_t target_len_{0};
    FixSessionState state_{FixSessionState::DISCONNECTED};
    SessionDown down_{SessionDown::NONE};
    uint64_t next_out_{1};
    uint64_t next_in_{1};
    uint64_t resend_floor_{0};  // application messages below it are not resent, and not missed
    uint64_t breaks_{0};
    uint64_t too_low_seq_{0};
    bool reset_sent_{false};
    bool resetting_{false};  // our Logon with ResetSeqNumFlag=Y is not answered yet
    common::Silence reset_silence_{};  // since then
    uint64_t old_out_{1}, old_in_{1};
    uint64_t last_tx_ns_{0};
    uint64_t last_rx_ns_{0};
    bool test_req_outstanding_{false};
    uint64_t test_req_sent_ns_{0};
    bool resend_pending_{false};
    uint64_t resend_target_{0};
    uint64_t resend_sent_ns_{0};
    uint64_t resend_from_{0};
    FixWriter writer_{};
    std::unique_ptr<StoredMsg[]> store_;
    std::unique_ptr<FixStreamParser<>> parser_;
    void* tx_ctx_{nullptr};
    SendFn tx_fn_{nullptr};
    FixSeqPersist* persist_{nullptr};
    FixSessionStats stats_{};
};

}  // namespace llts::exec::fix
