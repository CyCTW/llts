#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>

#include "llts/common/endian.hpp"
#include "llts/common/platform.hpp"
#include "llts/md/moldudp64_codec.hpp"

namespace llts::md {

enum class FeedLine : uint8_t { A = 0, B = 1 };

struct AbArbiterConfig {
    // A hole seen on only one line waits this long for the other line to fill it.
    uint64_t gap_timeout_ns{1'000'000};
    // Both lines have moved past the hole: wait only this long (absorbs in-line reordering).
    uint64_t dual_gap_grace_ns{50'000};
    // Compare payload bytes of the second copy against the first ("same seq, different content").
    bool verify_content{true};
    // A line went back to lower sequence numbers and nothing shows what they are (too old for the
    // history): this long without anything of the old numbering, then the feed has started over.
    uint64_t restart_confirm_ns{5'000'000};
};

[[nodiscard]] inline uint64_t session_hash(const uint8_t* session) noexcept {
    uint64_t h = 0xCBF29CE484222325ULL;
    for (std::size_t i = 0; i < 10; ++i) {
        h = (h ^ session[i]) * 0x100000001B3ULL;
    }
    return h;
}

// Why the arbiter started a new sequence space.
enum class FeedRestart : uint8_t {
    NONE = 0,
    NEW_SESSION = 1,   // the datagrams carry another MoldUDP64 session
    SEQ_RESET = 2,     // same session, the sequence numbers started over
    SNAPSHOT = 3,      // a fresh snapshot is from another session, or older than what had been applied
};

[[nodiscard]] constexpr const char* feed_restart_text(FeedRestart r) noexcept {
    switch (r) {
        case FeedRestart::NONE: return "none";
        case FeedRestart::NEW_SESSION: return "new session";
        case FeedRestart::SEQ_RESET: return "sequence numbers started over";
        case FeedRestart::SNAPSHOT: return "found by a snapshot";
    }
    return "?";
}

struct AbLineStats {
    uint64_t packets{0};
    uint64_t msgs_won{0};          // messages this line delivered first
    uint64_t msgs_duplicate{0};    // messages already delivered by the other line (or itself)
    uint64_t fills_for_other{0};   // messages this line delivered while the other line had a hole
    uint64_t lead_count{0};        // samples where this line won and the other copy arrived later
    uint64_t lead_sum_ns{0};
    uint64_t lead_max_ns{0};
    uint64_t malformed{0};
    uint64_t other_feed_packets{0};  // of a session or numbering that is not the one followed: dropped
};

struct AbArbiterStats {
    AbLineStats line[2]{};
    uint64_t msgs_forwarded{0};
    uint64_t packets_forwarded{0};
    uint64_t packets_held{0};          // out-of-sequence packets parked waiting for a fill
    uint64_t single_line_gaps_filled{0};
    uint64_t gaps_declared{0};         // holes neither line filled -> handed to GapRecoveryManager
    uint64_t gap_msgs_declared{0};     // sequence numbers inside declared holes
    uint64_t snapshot_skipped_msgs{0}; // sequence numbers jumped over by resync() (covered by a snapshot)
    uint64_t content_mismatches{0};    // same seq, different bytes across A/B
    uint64_t held_overflow{0};
    uint64_t restarts{0};              // new sequence spaces, see FeedRestart
};

// MoldUDP64 A/B line arbiter.
//
// Both lines carry the same logical channel (same session, same sequence space). The arbiter
// merges them into one gap-free, duplicate-free datagram stream for downstream consumers
// (normally GapRecoveryManager::on_mold_datagram):
//   - first copy of any sequence number wins, the later copy is dropped;
//   - a hole on one line is filled from the other line without any recovery round trip;
//   - out-of-sequence packets are parked until the hole closes;
//   - if both lines miss the same range (or one line is dead and the other has a hole),
//     the hole is declared after a timeout and the parked packets are released, so the
//     downstream GapRecoveryManager sees the jump and runs Snapshot + Incremental recovery.
//
// The feed may start over (the venue restarted): a new session, or the same one from sequence 1.
// Then nothing before it counts any more. What tells it from late and repeated packets:
//   - another session, in two packets of a line in a row (one alone may be a stray). A session that
//     was left is remembered, so its late packets do not bring it back;
//   - same session: a line goes back behind what *it* has sent itself - a line that only lags behind
//     the other never does - to messages that are not the ones delivered under these numbers. Proof
//     is their content (two packets that differ from the history), or, where the history does not
//     reach, three packets that go on for restart_confirm_ns. A packet that matches the history, or
//     anything new in the old numbering on either line, ends the suspicion.
// on_packet() then calls `restarted`, where the owner drops its book, and forwards from this packet on.
// The other line is left out until it is there too: it sends the new session, or a message with the
// content the followed line delivered.
//
// Zero allocation after construction. Not thread safe: run it on the md-gw thread.
template <std::size_t MaxHeld = 128, std::size_t HistoryWindow = 8192>
class AbFeedArbiter {
    static_assert(is_power_of_two(HistoryWindow));

public:
    using Config = AbArbiterConfig;

    explicit AbFeedArbiter(Config cfg = {}) : cfg_(cfg), held_(std::make_unique<HeldPacket[]>(MaxHeld)),
                                              history_(std::make_unique<SeqRecord[]>(HistoryWindow)) {
        reset(1);
    }

    void reset(uint64_t next_seq) noexcept {
        next_seq_ = next_seq;
        held_count_ = 0;
        gap_open_ = false;
        gap_since_ns_ = 0;
        line_[0] = line_[1] = Line{.hw = next_seq};
        have_session_ = false;
        retired_count_ = 0;
        last_restart_ = FeedRestart::NONE;
        progress_ = 0;
        heartbeats_ = 0;
        progress_ns_ = moved_ns_ = 0;
        idle_packets_ = 0;
        catching_up_ = false;
        stats_ = AbArbiterStats{};
        clear_history();
    }

    // The snapshot says where the feed is: follow `session` from next_seq on, on any line.
    void restart_at(const uint8_t* session, uint64_t next_seq, uint64_t now_ns) noexcept {
        start_over(session, next_seq, FeedRestart::SNAPSHOT, now_ns);
        line_[0] = line_[1] = Line{};
    }

    // Re-anchor after downstream recovered from a snapshot (all seq < next_seq are covered).
    void resync(uint64_t next_seq) noexcept {
        if (next_seq > next_seq_) {
            stats_.snapshot_skipped_msgs += next_seq - next_seq_;
            next_seq_ = next_seq;
            catching_up_ = true;
        }
        drop_held_below(next_seq_);
        gap_open_ = held_count_ > 0;
    }

    // Feed one datagram from `line`. `forward(const uint8_t*, size_t)` receives merged output.
    // `restarted()` is called before anything of a new sequence space is forwarded.
    template <typename ForwardFn, typename RestartFn>
    void on_packet(FeedLine line, const uint8_t* data, std::size_t len, uint64_t now_ns,
                   ForwardFn&& forward, RestartFn&& restarted) noexcept {
        const auto li = static_cast<std::size_t>(line);
        AbLineStats& ls = stats_.line[li];
        ++ls.packets;
        ++idle_packets_;
        if (LLTS_UNLIKELY(data == nullptr || len < kMoldUdp64HeaderSize)) {
            ++ls.malformed;
            return;
        }
        const uint64_t first = common::load_be64(data + 10);
        const uint16_t count = common::load_be16(data + 18);
        const bool data_packet = count != kMoldUdp64HeartbeatCount && count != kMoldUdp64EndOfSessionCount;
        if (LLTS_UNLIKELY(data_packet && !validate_blocks(data, len, count))) {
            ++ls.malformed;
            return;
        }
        Line& ln = line_[li];
        if (LLTS_UNLIKELY(!same_session(data) || !ln.followed || first < ln.hw || ln.run.packets != 0)) {
            switch (sort_out(li, data, first, data_packet ? count : uint16_t{0}, now_ns)) {
                case Verdict::FOLLOW:
                    break;
                case Verdict::RESTART:
                    restarted();
                    break;
                case Verdict::DROP:
                    ++ls.other_feed_packets;
                    poll(now_ns, forward);
                    return;
            }
        }
        if (!data_packet) {
            // Heartbeat advertises the line's next sequence number.
            if (first > ln.hw) {
                ln.hw = first;
            }
            if (first == next_seq_) {
                ++heartbeats_;  // quiet, and nothing missing
                progress_ns_ = now_ns;
                moved(now_ns);
            }
            if (first > next_seq_ && !gap_open_) {
                gap_open_ = true;
                gap_since_ns_ = now_ns;
            } else if (first <= next_seq_ && held_count_ == 0) {
                forward(data, len);  // liveness signal for downstream staleness checks
            }
            poll(now_ns, forward);
            return;
        }
        const uint64_t end = first + count;
        const bool ahead = end > ln.hw;
        if (ahead) {
            ln.hw = end;
        }

        if (end <= next_seq_) {
            if (ahead && catching_up_) {
                moved(now_ns);  // on its way to where the snapshot is already
            }
            // Pure duplicate: the other line (or a retransmit) already delivered it.
            ls.msgs_duplicate += count;
            observe_duplicate(li, data, first, count, now_ns);
            return;
        }

        if (first <= next_seq_) {
            // In sequence (or overlapping the tail): forward and advance.
            const uint64_t fresh_from = next_seq_;
            ls.msgs_duplicate += fresh_from - first;
            if (fresh_from > first) {
                observe_duplicate(li, data, first, static_cast<uint16_t>(fresh_from - first), now_ns);
            }
            const uint64_t won = end - fresh_from;
            ls.msgs_won += won;
            if (gap_open_) {
                ls.fills_for_other += won;
            }
            record_arrivals(li, data, first, count, fresh_from, now_ns);
            forward(data, len);
            ++stats_.packets_forwarded;
            stats_.msgs_forwarded += won;
            next_seq_ = end;
            ++progress_;
            progress_ns_ = now_ns;
            moved(now_ns);
            catching_up_ = false;
            if (gap_open_ || held_count_ > 0) {
                const bool was_gap = gap_open_;
                drain_held(forward, now_ns);
                if (was_gap && !gap_open_) {
                    ++stats_.single_line_gaps_filled;
                }
            }
            return;
        }

        // first > next_seq_: hole in front of this packet. Park it and wait for the other line.
        moved(now_ns);
        hold(li, data, len, first, end, now_ns);
        if (!gap_open_) {
            gap_open_ = true;
            gap_since_ns_ = now_ns;
        }
        poll(now_ns, forward);
    }

    template <typename ForwardFn>
    void on_packet(FeedLine line, const uint8_t* data, std::size_t len, uint64_t now_ns,
                   ForwardFn&& forward) noexcept {
        on_packet(line, data, len, now_ns, forward, [] {});
    }

    // Timer hook: declares holes that neither line filled in time.
    template <typename ForwardFn>
    void poll(uint64_t now_ns, ForwardFn&& forward) noexcept {
        if (!gap_open_) {
            return;
        }
        const uint64_t elapsed = now_ns - gap_since_ns_;
        const bool both_passed = advertised(0) > next_seq_ && advertised(1) > next_seq_;
        const bool overflow = held_count_ >= MaxHeld;
        if (overflow || elapsed >= cfg_.gap_timeout_ns ||
            (both_passed && elapsed >= cfg_.dual_gap_grace_ns)) {
            declare_gap(forward, now_ns);
        }
    }

    [[nodiscard]] uint64_t next_seq() const noexcept { return next_seq_; }
    [[nodiscard]] bool gap_open() const noexcept { return gap_open_; }
    [[nodiscard]] std::size_t held_count() const noexcept { return held_count_; }
    [[nodiscard]] const AbArbiterStats& stats() const noexcept { return stats_; }
    [[nodiscard]] uint64_t line_high_water(FeedLine l) const noexcept {
        return line_[static_cast<std::size_t>(l)].hw;
    }
    // False: the line sends another session or numbering than the one followed, or seems to.
    [[nodiscard]] bool line_followed(FeedLine l) const noexcept {
        const Line& ln = line_[static_cast<std::size_t>(l)];
        return ln.followed && ln.run.packets == 0;
    }
    // When a line last delivered something new, or a heartbeat that says nothing is missing.
    [[nodiscard]] uint64_t progress_ns() const noexcept { return progress_ns_; }
    // The same, but also: new messages behind a hole, and lines that catch up with a snapshot. The lines
    // get on, although the book does not. And how many packets have come since then.
    [[nodiscard]] uint64_t moved_ns() const noexcept { return moved_ns_; }
    [[nodiscard]] uint32_t packets_without_progress() const noexcept { return idle_packets_; }
    [[nodiscard]] uint64_t progress() const noexcept { return progress_ + heartbeats_; }
    [[nodiscard]] uint64_t packets() const noexcept { return stats_.line[0].packets + stats_.line[1].packets; }
    [[nodiscard]] FeedRestart last_restart() const noexcept { return last_restart_; }
    [[nodiscard]] bool has_session() const noexcept { return have_session_; }
    [[nodiscard]] const uint8_t* session() const noexcept { return session_.data(); }
    [[nodiscard]] bool is_session(const uint8_t* s) const noexcept {
        return have_session_ && std::memcmp(s, session_.data(), session_.size()) == 0;
    }

private:
    struct HeldPacket {
        uint64_t first{0};
        uint64_t end{0};
        uint64_t arrival_ns{0};
        uint16_t len{0};
        uint8_t line{0};
        std::array<uint8_t, kMoldUdp64MaxDatagramSize> bytes{};
    };

    struct SeqRecord {
        uint64_t seq{0};
        uint64_t arrival_ns{0};
        uint64_t hash{0};
        uint8_t line{0};
        bool second_seen{false};
    };

    using Session = std::array<uint8_t, 10>;

    // Packets of a line that do not fit what is followed, in a row.
    struct Run {
        uint32_t packets{0};
        uint32_t differ{0};      // of them: content is not what was delivered under these numbers
        uint64_t next{0};        // sequence number the run goes on with
        uint64_t since_ns{0};
        uint64_t progress{0};    // progress_ when it began
        Session session{};
    };

    struct Line {
        uint64_t hw{0};  // end of what the line has sent, in its own numbering
        bool followed{true};
        bool other_session{false};  // not followed since the other line came with a new session
        // A message of a line that is not followed, to be compared once the followed line has it.
        uint64_t probe_seq{0};
        uint64_t probe_hash{0};
        Run run{};
    };

    enum class Verdict : uint8_t { FOLLOW, DROP, RESTART };
    enum class Content : uint8_t { UNKNOWN, SAME, OTHER };

    static constexpr uint32_t kRunPackets = 2;        // with proof: another session, other content
    static constexpr uint32_t kUnknownRunPackets = 3;  // without: must also last
    static constexpr std::size_t kRetired = 8;

    // How far a line has come, in the numbering that is followed (0: it sends another one).
    [[nodiscard]] uint64_t advertised(std::size_t li) const noexcept {
        return line_[li].followed ? line_[li].hw : 0ULL;
    }

    [[nodiscard]] bool same_session(const uint8_t* data) const noexcept {
        uint64_t a = 0, b = 0;
        uint16_t c = 0, d = 0;
        std::memcpy(&a, data, 8);
        std::memcpy(&b, session_.data(), 8);
        std::memcpy(&c, data + 8, 2);
        std::memcpy(&d, session_.data() + 8, 2);
        return have_session_ && a == b && c == d;
    }

    void clear_history() noexcept {
        for (std::size_t i = 0; i < HistoryWindow; ++i) {
            history_[i] = SeqRecord{};
        }
    }

    void start_over(const uint8_t* session, uint64_t next_seq, FeedRestart why, uint64_t now_ns) noexcept {
        if (!is_session(session)) {
            // Come back to one that was left: no longer retired.
            std::size_t kept = 0;
            for (std::size_t i = 0; i < retired_count_; ++i) {
                if (std::memcmp(retired_[i].data(), session, session_.size()) != 0) {
                    retired_[kept++] = retired_[i];
                }
            }
            retired_count_ = kept;
            if (have_session_) {
                if (retired_count_ == kRetired) {
                    for (std::size_t i = 1; i < kRetired; ++i) {
                        retired_[i - 1U] = retired_[i];
                    }
                    --retired_count_;
                }
                retired_[retired_count_++] = session_;
            }
            std::memcpy(session_.data(), session, session_.size());
            have_session_ = true;
        }
        next_seq_ = next_seq;
        held_count_ = 0;
        gap_open_ = false;
        catching_up_ = false;
        clear_history();
        ++progress_;
        progress_ns_ = now_ns;
        moved(now_ns);
        last_restart_ = why;
        ++stats_.restarts;
    }

    // A packet that is not simply the next one of a line that is followed. It is behind what the line
    // has sent before, belongs to another session, or the line is in doubt.
    Verdict sort_out(std::size_t li, const uint8_t* data, uint64_t first, uint16_t count, uint64_t now_ns) noexcept {
        Line& ln = line_[li];
        if (!have_session_) {
            std::memcpy(session_.data(), data, session_.size());
            have_session_ = true;
        }
        if (!same_session(data)) {
            for (std::size_t i = 0; i < retired_count_; ++i) {
                if (std::memcmp(retired_[i].data(), data, session_.size()) == 0) {
                    if (ln.followed) {
                        ln.followed = false;  // until it sends the right session again
                        ln.other_session = true;
                    }
                    ln.run = Run{};
                    return Verdict::DROP;
                }
            }
            if (ln.run.packets == 0 || std::memcmp(ln.run.session.data(), data, session_.size()) != 0) {
                begin_run(ln, data, now_ns);
            }
            ++ln.run.packets;
            return ln.run.packets < kRunPackets ? Verdict::DROP : follow_only(li, data, first, FeedRestart::NEW_SESSION, now_ns);
        }
        if (ln.run.packets != 0 && !is_session(ln.run.session.data())) {
            ln.run = Run{};  // the other session was a stray packet
        }
        const uint64_t end = first + count;
        if (ln.other_session) {
            ln = Line{.hw = first};  // now it has the new session as well
            return Verdict::FOLLOW;
        }
        const Content c = compare(data, first, count);
        if (c == Content::SAME || (!ln.followed && probe(li, data, first, count))) {
            if (ln.followed) {
                ln.run = Run{};
            } else {
                ln = Line{.hw = end};  // now in the numbering of the other line
            }
            return Verdict::FOLLOW;
        }
        const bool back = first < ln.hw;
        const bool goes_on = ln.run.packets != 0 && first == ln.run.next;
        if (!back && !goes_on) {
            ln.run = Run{};  // the line goes on where it was
            if (!ln.followed) {
                ln.hw = end;
                return Verdict::DROP;
            }
            return Verdict::FOLLOW;
        }
        if (ln.followed && ln.run.packets == 0 && end > next_seq_ && c == Content::UNKNOWN) {
            return Verdict::FOLLOW;  // a late packet that is still missing
        }
        // Lower numbers than before, and not what was delivered under them.
        if (ln.run.packets == 0 || first < ln.run.next || ln.run.progress != progress_) {
            begin_run(ln, data, now_ns);
        }
        ++ln.run.packets;
        ln.run.differ += c == Content::OTHER ? 1U : 0U;
        ln.run.next = end;
        const bool lasts = ln.run.packets >= kUnknownRunPackets && now_ns - ln.run.since_ns >= cfg_.restart_confirm_ns;
        const bool proven = ln.run.differ >= kRunPackets;
        // A line that is not followed never decides: it may be on its way through a numbering the other
        // one has left already. If only such lines are left, nothing new is accepted and a snapshot decides.
        return ln.followed && (lasts || proven) ? follow_only(li, data, first, FeedRestart::SEQ_RESET, now_ns) : Verdict::DROP;
    }

    Verdict follow_only(std::size_t li, const uint8_t* data, uint64_t first, FeedRestart why, uint64_t now_ns) noexcept {
        start_over(data, first, why, now_ns);
        line_[li] = Line{.hw = first};
        Line& other = line_[1U - li];
        other.followed = false;
        other.other_session = why == FeedRestart::NEW_SESSION;
        other.probe_seq = 0;
        return Verdict::RESTART;
    }

    void moved(uint64_t now_ns) noexcept {
        moved_ns_ = now_ns;
        idle_packets_ = 0;
    }

    void begin_run(Line& ln, const uint8_t* data, uint64_t now_ns) noexcept {
        ln.run = Run{.since_ns = now_ns, .progress = progress_};
        std::memcpy(ln.run.session.data(), data, session_.size());
    }

    [[nodiscard]] Content compare(const uint8_t* data, uint64_t first, uint16_t count) const noexcept {
        if (!cfg_.verify_content) {
            return Content::UNKNOWN;
        }
        Content c = Content::UNKNOWN;
        std::size_t pos = kMoldUdp64HeaderSize;
        for (uint16_t i = 0; i < count; ++i) {
            const uint16_t ml = common::load_be16(data + pos);
            const SeqRecord& r = history_[(first + i) & (HistoryWindow - 1U)];
            if (r.seq == first + i && r.seq != 0) {
                if (r.hash == fnv1a(data + pos + 2U, ml)) {
                    return Content::SAME;
                }
                c = Content::OTHER;
            }
            pos += 2U + ml;
        }
        return c;
    }

    // One message of the line is kept until the followed line has come to that number (the line may be far
    // ahead: md-gw can have much more of the other one to work off). True: it was the same message.
    [[nodiscard]] bool probe(std::size_t li, const uint8_t* data, uint64_t first, uint16_t count) noexcept {
        if (!cfg_.verify_content || count == 0) {
            return false;
        }
        Line& ln = line_[li];
        const Line& other = line_[1U - li];
        const SeqRecord& r = history_[ln.probe_seq & (HistoryWindow - 1U)];
        const bool delivered = ln.probe_seq != 0 && r.seq == ln.probe_seq;
        if (delivered && r.hash == ln.probe_hash) {
            return true;
        }
        const uint64_t come_to = other.followed ? other.hw : next_seq_;
        if (ln.probe_seq == 0 || delivered || first < ln.probe_seq || come_to > ln.probe_seq) {
            ln.probe_seq = first;
            ln.probe_hash = fnv1a(data + kMoldUdp64HeaderSize + 2U, common::load_be16(data + kMoldUdp64HeaderSize));
        }
        return false;
    }

    static bool validate_blocks(const uint8_t* data, std::size_t len, uint16_t count) noexcept {
        std::size_t pos = kMoldUdp64HeaderSize;
        for (uint16_t i = 0; i < count; ++i) {
            if (pos + 2U > len) {
                return false;
            }
            const uint16_t ml = common::load_be16(data + pos);
            pos += 2U;
            if (ml == 0 || ml > len - pos) {
                return false;
            }
            pos += ml;
        }
        return pos == len;
    }

    static uint64_t fnv1a(const uint8_t* p, std::size_t n) noexcept {
        uint64_t h = 0xCBF29CE484222325ULL;
        for (std::size_t i = 0; i < n; ++i) {
            h ^= p[i];
            h *= 0x100000001B3ULL;
        }
        return h;
    }

    // Walk message blocks [first, first+count) and record arrival time / content hash for
    // every message with seq >= from.
    void record_arrivals(std::size_t li, const uint8_t* data, uint64_t first, uint16_t count,
                         uint64_t from, uint64_t now_ns) noexcept {
        std::size_t pos = kMoldUdp64HeaderSize;
        for (uint16_t i = 0; i < count; ++i) {
            const uint16_t ml = common::load_be16(data + pos);
            const uint64_t seq = first + i;
            if (seq >= from) {
                SeqRecord& r = history_[seq & (HistoryWindow - 1U)];
                r.seq = seq;
                r.arrival_ns = now_ns;
                r.hash = cfg_.verify_content ? fnv1a(data + pos + 2U, ml) : 0ULL;
                r.line = static_cast<uint8_t>(li);
                r.second_seen = false;
            }
            pos += 2U + ml;
        }
    }

    void observe_duplicate(std::size_t li, const uint8_t* data, uint64_t first, uint16_t count,
                           uint64_t now_ns) noexcept {
        std::size_t pos = kMoldUdp64HeaderSize;
        for (uint16_t i = 0; i < count; ++i) {
            const uint16_t ml = common::load_be16(data + pos);
            const uint64_t seq = first + i;
            SeqRecord& r = history_[seq & (HistoryWindow - 1U)];
            if (LLTS_UNLIKELY(r.seq < seq)) {
                // Covered by a snapshot before it came: the other line is still compared with it.
                r = SeqRecord{.seq = seq, .arrival_ns = now_ns, .line = static_cast<uint8_t>(li)};
                r.hash = cfg_.verify_content ? fnv1a(data + pos + 2U, ml) : 0ULL;
            } else if (r.seq == seq && r.line != li && !r.second_seen) {
                r.second_seen = true;
                AbLineStats& winner = stats_.line[r.line];
                const uint64_t lead = now_ns >= r.arrival_ns ? now_ns - r.arrival_ns : 0ULL;
                ++winner.lead_count;
                winner.lead_sum_ns += lead;
                if (lead > winner.lead_max_ns) {
                    winner.lead_max_ns = lead;
                }
                if (cfg_.verify_content && r.hash != fnv1a(data + pos + 2U, ml)) {
                    ++stats_.content_mismatches;
                } else {
                    moved(now_ns);  // the second copy, on the line that is behind
                }
            }
            pos += 2U + ml;
        }
    }

    void hold(std::size_t li, const uint8_t* data, std::size_t len, uint64_t first, uint64_t end,
              uint64_t now_ns) noexcept {
        // Same range already parked from the other line? Then this copy is a duplicate.
        std::size_t pos = 0;
        while (pos < held_count_ && held_[pos].first < first) {
            ++pos;
        }
        if (pos < held_count_ && held_[pos].first == first && held_[pos].end >= end) {
            stats_.line[li].msgs_duplicate += end - first;
            observe_duplicate_held(li, data, first, static_cast<uint16_t>(end - first), now_ns,
                                   held_[pos]);
            return;
        }
        if (held_count_ >= MaxHeld || len > kMoldUdp64MaxDatagramSize) {
            ++stats_.held_overflow;
            return;
        }
        for (std::size_t i = held_count_; i > pos; --i) {
            held_[i] = held_[i - 1U];
        }
        HeldPacket& h = held_[pos];
        h.first = first;
        h.end = end;
        h.arrival_ns = now_ns;
        h.len = static_cast<uint16_t>(len);
        h.line = static_cast<uint8_t>(li);
        std::memcpy(h.bytes.data(), data, len);
        ++held_count_;
        ++stats_.packets_held;
    }

    void observe_duplicate_held(std::size_t li, const uint8_t* data, uint64_t first, uint16_t count,
                                uint64_t now_ns, const HeldPacket& h) noexcept {
        if (h.line == li) {
            return;
        }
        AbLineStats& winner = stats_.line[h.line];
        const uint64_t lead = now_ns >= h.arrival_ns ? now_ns - h.arrival_ns : 0ULL;
        ++winner.lead_count;
        winner.lead_sum_ns += lead;
        if (lead > winner.lead_max_ns) {
            winner.lead_max_ns = lead;
        }
        if (cfg_.verify_content && h.len >= kMoldUdp64HeaderSize) {
            // Packet-level compare is exact here: both copies cover the same range.
            const std::size_t body = static_cast<std::size_t>(h.len) - kMoldUdp64HeaderSize;
            (void)count;
            (void)first;
            if (std::memcmp(h.bytes.data() + kMoldUdp64HeaderSize, data + kMoldUdp64HeaderSize, body) != 0) {
                ++stats_.content_mismatches;
            }
        }
    }

    template <typename ForwardFn>
    void drain_held(ForwardFn&& forward, uint64_t now_ns) noexcept {
        std::size_t consumed = 0;
        while (consumed < held_count_ && held_[consumed].first <= next_seq_) {
            HeldPacket& h = held_[consumed];
            if (h.end > next_seq_) {
                const uint64_t won = h.end - next_seq_;
                stats_.line[h.line].msgs_won += won;
                record_arrivals(h.line, h.bytes.data(), h.first,
                                static_cast<uint16_t>(h.end - h.first), next_seq_, h.arrival_ns);
                forward(h.bytes.data(), static_cast<std::size_t>(h.len));
                ++stats_.packets_forwarded;
                stats_.msgs_forwarded += won;
                next_seq_ = h.end;
            }
            ++consumed;
        }
        compact_held(consumed);
        if (held_count_ == 0) {
            gap_open_ = false;
        } else {
            // Still a hole in front of the oldest parked packet: restart the timer for it.
            gap_since_ns_ = now_ns;
        }
    }

    template <typename ForwardFn>
    void declare_gap(ForwardFn&& forward, uint64_t now_ns) noexcept {
        ++stats_.gaps_declared;
        if (held_count_ == 0) {
            // Heartbeat-only gap: nothing parked, the lines only advertised a higher next sequence
            // number (the tail of the feed was lost on both). Declare it and move past it: the next
            // heartbeat is forwarded, so the downstream heartbeat check sees the jump and recovers.
            // (Not advancing re-opened the same gap on every heartbeat and declared it again.)
            const uint64_t hw = advertised(0) < advertised(1) ? advertised(1) : advertised(0);
            if (hw > next_seq_) {
                stats_.gap_msgs_declared += hw - next_seq_;
                next_seq_ = hw;
            }
            gap_open_ = false;
            return;
        }
        // Release parked packets in order; downstream sees the jump and recovers.
        stats_.gap_msgs_declared += held_[0].first - next_seq_;
        next_seq_ = held_[0].first;
        drain_held(forward, now_ns);
        if (gap_open_) {
            // Further holes between parked packets; they get their own timer.
            gap_since_ns_ = now_ns;
        }
    }

    void drop_held_below(uint64_t seq) noexcept {
        std::size_t consumed = 0;
        while (consumed < held_count_ && held_[consumed].end <= seq) {
            ++consumed;
        }
        compact_held(consumed);
    }

    void compact_held(std::size_t consumed) noexcept {
        if (consumed == 0) {
            return;
        }
        for (std::size_t i = consumed; i < held_count_; ++i) {
            held_[i - consumed] = held_[i];
        }
        held_count_ -= consumed;
    }

    Config cfg_{};
    uint64_t next_seq_{1};
    Line line_[2]{};
    Session session_{};
    bool have_session_{false};
    Session retired_[kRetired]{};
    std::size_t retired_count_{0};
    FeedRestart last_restart_{FeedRestart::NONE};
    uint64_t progress_{0};    // packets that brought something new
    uint64_t heartbeats_{0};  // heartbeats that say nothing is missing
    uint64_t progress_ns_{0};
    uint64_t moved_ns_{0};
    uint32_t idle_packets_{0};
    bool catching_up_{false};  // a snapshot has taken next_seq_ ahead of the lines, nothing new since
    bool gap_open_{false};
    uint64_t gap_since_ns_{0};
    std::unique_ptr<HeldPacket[]> held_;
    std::size_t held_count_{0};
    std::unique_ptr<SeqRecord[]> history_;
    AbArbiterStats stats_{};
};

}  // namespace llts::md
