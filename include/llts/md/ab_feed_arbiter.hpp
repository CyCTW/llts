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
};

struct AbLineStats {
    uint64_t packets{0};
    uint64_t msgs_won{0};          // messages this line delivered first
    uint64_t msgs_duplicate{0};    // messages already delivered by the other line (or itself)
    uint64_t fills_for_other{0};   // messages this line delivered while the other line had a hole
    uint64_t lead_count{0};        // samples where this line won and the other copy arrived later
    uint64_t lead_sum_ns{0};
    uint64_t lead_max_ns{0};
    uint64_t malformed{0};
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
        line_hw_[0] = line_hw_[1] = next_seq;
        stats_ = AbArbiterStats{};
        for (std::size_t i = 0; i < HistoryWindow; ++i) {
            history_[i] = SeqRecord{};
        }
    }

    // Re-anchor after downstream recovered from a snapshot (all seq < next_seq are covered).
    void resync(uint64_t next_seq) noexcept {
        if (next_seq > next_seq_) {
            stats_.snapshot_skipped_msgs += next_seq - next_seq_;
            next_seq_ = next_seq;
        }
        drop_held_below(next_seq_);
        gap_open_ = held_count_ > 0;
    }

    // Feed one datagram from `line`. `forward(const uint8_t*, size_t)` receives merged output.
    template <typename ForwardFn>
    void on_packet(FeedLine line, const uint8_t* data, std::size_t len, uint64_t now_ns,
                   ForwardFn&& forward) noexcept {
        const auto li = static_cast<std::size_t>(line);
        AbLineStats& ls = stats_.line[li];
        ++ls.packets;
        if (LLTS_UNLIKELY(data == nullptr || len < kMoldUdp64HeaderSize)) {
            ++ls.malformed;
            return;
        }
        const uint64_t first = common::load_be64(data + 10);
        const uint16_t count = common::load_be16(data + 18);
        if (count == kMoldUdp64HeartbeatCount || count == kMoldUdp64EndOfSessionCount) {
            // Heartbeat advertises the line's next sequence number.
            if (first > line_hw_[li]) {
                line_hw_[li] = first;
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
        if (LLTS_UNLIKELY(!validate_blocks(data, len, count))) {
            ++ls.malformed;
            return;
        }
        const uint64_t end = first + count;
        if (end > line_hw_[li]) {
            line_hw_[li] = end;
        }

        if (end <= next_seq_) {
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
        hold(li, data, len, first, end, now_ns);
        if (!gap_open_) {
            gap_open_ = true;
            gap_since_ns_ = now_ns;
        }
        poll(now_ns, forward);
    }

    // Timer hook: declares holes that neither line filled in time.
    template <typename ForwardFn>
    void poll(uint64_t now_ns, ForwardFn&& forward) noexcept {
        if (!gap_open_) {
            return;
        }
        const uint64_t elapsed = now_ns - gap_since_ns_;
        const bool both_passed = line_hw_[0] > next_seq_ && line_hw_[1] > next_seq_;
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
        return line_hw_[static_cast<std::size_t>(l)];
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
            if (r.seq == seq && r.line != li && !r.second_seen) {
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
            const uint64_t hw = line_hw_[0] < line_hw_[1] ? line_hw_[1] : line_hw_[0];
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
    uint64_t line_hw_[2]{1, 1};
    bool gap_open_{false};
    uint64_t gap_since_ns_{0};
    std::unique_ptr<HeldPacket[]> held_;
    std::size_t held_count_{0};
    std::unique_ptr<SeqRecord[]> history_;
    AbArbiterStats stats_{};
};

}  // namespace llts::md
