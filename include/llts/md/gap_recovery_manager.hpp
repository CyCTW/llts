#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>

#include "llts/common/platform.hpp"
#include "llts/md/itch_codec.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/md/moldudp64_codec.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/sim/exchange_simulator.hpp"

namespace llts::md {

enum class BookSyncState : uint8_t {
    UNINITIALIZED = 0,
    BOOK_VALID = 1,
    RECOVERING = 2,
    STALE = 3,
};

// Market Data Gap Recovery & Snapshot+Incremental Splice State Machine:
//   - Monitors MoldUDP64/ITCH sequence continuity.
//   - On ANY sequence gap:
//       1. Synchronously transitions to RECOVERING and marks InlinePreTradeRisk as RECOVERING
//          (0 new orders permitted while recovering!).
//       2. Buffers arriving live incremental messages into a bounded queue.
//   - On receiving Venue L3 Snapshot at `as_of_seq = S`:
//       1. Verifies strict junction coverage (no missing seq between S and buffered messages!).
//       2. Clears & loads Snapshot S into L3OrderBook (including exact trade stats).
//       3. Discards buffered messages with seq <= S.
//       4. Sorts, deduplicates, and seamlessly applies contiguous buffered messages seq >= S + 1.
//       5. Verifies book sanity & transitions back to BOOK_VALID + Risk MdHealthState::VALID!
//   - An order the book has no room for (L3OrderBook::incomplete()) is handled like a gap: the
//     book is not valid until a snapshot has rebuilt all of it. A snapshot that does not fit
//     either leaves the book STALE; ask again later, the venue's book may have thinned out.
template <std::size_t MaxBufferedMsgs = 4096>
class GapRecoveryManager {
public:
    struct BufferedItchMsg {
        uint64_t seq{0};
        ItchDecoded msg{};
    };

    explicit GapRecoveryManager(uint32_t instrument_id = 1) noexcept
        : instrument_id_(instrument_id) {
        reset(instrument_id);
    }

    void reset(uint32_t instrument_id = 1) noexcept {
        instrument_id_ = instrument_id;
        state_ = BookSyncState::UNINITIALIZED;
        expected_seq_ = 1;
        buf_count_ = 0;
        buf_head_ = 0;
        gaps_detected_ = 0;
        recoveries_completed_ = 0;
        snapshots_rejected_stale_ = 0;
        duplicates_dropped_ = 0;
        buffer_evictions_ = 0;
        out_of_order_packets_ = 0;
        incomplete_books_ = 0;
        snapshots_not_fitting_ = 0;
        book_incomplete_ = false;
    }

    // The feed started over (another session or numbering): nothing received so far belongs to it.
    // Not valid until a snapshot of the new one is in; the caller clears the book.
    template <std::size_t RI, std::size_t RA, std::size_t RS, std::size_t RStp>
    void restart(risk::InlinePreTradeRisk<RI, RA, RS, RStp>& risk_eng) noexcept {
        state_ = BookSyncState::RECOVERING;
        expected_seq_ = 1;
        buf_count_ = 0;
        buf_head_ = 0;
        book_incomplete_ = false;
        risk_eng.set_md_health(instrument_id_, risk::MdHealthState::RECOVERING);
    }

    // Apply one decoded ITCH message to an L3OrderBook.
    template <std::size_t MaxOrders, std::size_t HashCap>
    static void apply_itch_msg(L3OrderBook<MaxOrders, HashCap>& book,
                               const ItchDecoded& msg) noexcept {
        switch (msg.type) {
            case ItchMsgType::ADD_ORDER:
                (void)book.add_order(msg.add_order.order_ref, msg.add_order.side,
                                     msg.add_order.price_ticks,
                                     static_cast<int64_t>(msg.add_order.shares));
                break;
            case ItchMsgType::ORDER_EXECUTED:
                (void)book.execute_order(msg.order_executed.order_ref,
                                         static_cast<int64_t>(msg.order_executed.executed_shares));
                break;
            case ItchMsgType::ORDER_CANCEL:
                (void)book.reduce_order(msg.order_cancel.order_ref,
                                        static_cast<int64_t>(msg.order_cancel.canceled_shares));
                break;
            case ItchMsgType::ORDER_DELETE:
                (void)book.delete_order(msg.order_delete.order_ref);
                break;
            case ItchMsgType::ORDER_REPLACE:
                (void)book.replace_order(msg.order_replace.orig_order_ref,
                                         msg.order_replace.new_order_ref,
                                         msg.order_replace.price_ticks,
                                         static_cast<int64_t>(msg.order_replace.shares));
                break;
            case ItchMsgType::NON_BOOK_TRADE:
                book.record_non_book_trade(msg.non_book_trade.price_ticks,
                                           static_cast<int64_t>(msg.non_book_trade.shares));
                break;
            case ItchMsgType::BOOK5_SNAPSHOT:
            case ItchMsgType::SYSTEM_EVENT:
                break;
        }
    }

    // Process one raw MoldUDP64/ITCH datagram.
    // Returns true iff book is BOOK_VALID and updated cleanly (safe to invoke strategy!).
    template <std::size_t MaxOrders, std::size_t HashCap,
              std::size_t RI, std::size_t RA, std::size_t RS, std::size_t RStp>
    [[nodiscard]] bool on_mold_datagram(const uint8_t* data, std::size_t len, uint64_t now_ns,
                                        L3OrderBook<MaxOrders, HashCap>& book,
                                        risk::InlinePreTradeRisk<RI, RA, RS, RStp>& risk_eng) noexcept {
        // First decode header & validate packet atomically into stack-local message array.
        std::array<BufferedItchMsg, 64> pkt_msgs{};
        std::size_t pkt_cnt = 0;

        const auto res = MoldUdp64Decoder::decode_itch_packet(
            data, len, now_ns, /*src_id=*/1,
            [&](uint64_t seq, uint16_t /*flags*/, const ItchDecoded& msg) noexcept {
                if (pkt_cnt < pkt_msgs.size()) {
                    pkt_msgs[pkt_cnt++] = BufferedItchMsg{seq, msg};
                }
            });

        if (res.status == MoldDecodeStatus::HEARTBEAT) {
            // Heartbeat advertises next_expected_seq from exchange!
            if (state_ == BookSyncState::BOOK_VALID) {
                if (res.header.sequence_number > expected_seq_) {
                    enter_recovering(risk_eng);
                    return false;
                }
                const auto tob = book.top_of_book();
                risk_eng.on_market_data(instrument_id_, tob.mid_price_ticks(), now_ns,
                                        risk::MdHealthState::VALID);
            }
            return false;
        }

        if (res.status != MoldDecodeStatus::OK || pkt_cnt == 0) {
            return false;
        }

        const uint64_t first_seq = res.header.sequence_number;
        const uint64_t end_seq = first_seq + static_cast<uint64_t>(pkt_cnt);

        // Case 1: UNINITIALIZED -> clean start iff first_seq == 1; otherwise recover!
        if (state_ == BookSyncState::UNINITIALIZED) {
            if (first_seq == 1ULL) {
                for (std::size_t i = 0; i < pkt_cnt; ++i) {
                    apply_itch_msg(book, pkt_msgs[i].msg);
                }
                expected_seq_ = end_seq;
                if (LLTS_UNLIKELY(book.incomplete())) {
                    rebuild_incomplete(risk_eng);
                    return false;
                }
                state_ = BookSyncState::BOOK_VALID;
                const auto tob = book.top_of_book();
                risk_eng.on_market_data(instrument_id_, tob.mid_price_ticks(), now_ns,
                                        risk::MdHealthState::VALID);
                return true;
            }
            enter_recovering(risk_eng);
            for (std::size_t i = 0; i < pkt_cnt; ++i) {
                push_buffered(pkt_msgs[i]);
            }
            return false;
        }

        // Case 2: Already RECOVERING or STALE -> keep blocking new orders & buffer live deltas!
        if (state_ != BookSyncState::BOOK_VALID) {
            risk_eng.set_md_health(instrument_id_, risk::MdHealthState::RECOVERING);
            for (std::size_t i = 0; i < pkt_cnt; ++i) {
                push_buffered(pkt_msgs[i]);
            }
            return false;
        }

        // Case 3: BOOK_VALID
        if (end_seq <= expected_seq_) {
            // Pure duplicate or stale re-delivery
            ++duplicates_dropped_;
            return false;
        }

        if (first_seq > expected_seq_) {
            // SEQUENCE GAP DETECTED!
            // Immediately block new orders via InlinePreTradeRisk & buffer this packet!
            ++out_of_order_packets_;
            enter_recovering(risk_eng);
            for (std::size_t i = 0; i < pkt_cnt; ++i) {
                push_buffered(pkt_msgs[i]);
            }
            return false;
        }

        // Contiguous (first_seq == expected_seq_) or partially overlapping tail:
        for (std::size_t i = 0; i < pkt_cnt; ++i) {
            if (pkt_msgs[i].seq >= expected_seq_) {
                apply_itch_msg(book, pkt_msgs[i].msg);
                expected_seq_ = pkt_msgs[i].seq + 1ULL;
            } else {
                ++duplicates_dropped_;
            }
        }
        if (LLTS_UNLIKELY(book.incomplete())) {
            rebuild_incomplete(risk_eng);
            return false;
        }

        const auto tob = book.top_of_book();
        risk_eng.on_market_data(instrument_id_, tob.mid_price_ticks(), now_ns,
                                risk::MdHealthState::VALID);
        return true;
    }

    // Splice Venue L3 Snapshot at `as_of_seq = S` with buffered live incremental deltas!
    // Returns true iff splice succeeded seamlessly and book transitioned to BOOK_VALID.
    template <std::size_t MaxOrders, std::size_t HashCap,
              std::size_t RI, std::size_t RA, std::size_t RS, std::size_t RStp>
    [[nodiscard]] bool apply_venue_snapshot(const sim::ExchangeSimulator::VenueL3Snapshot& snap,
                                            uint64_t now_ns,
                                            L3OrderBook<MaxOrders, HashCap>& book,
                                            risk::InlinePreTradeRisk<RI, RA, RS, RStp>& risk_eng) {
        const uint64_t S = snap.as_of_seq;

        // Older than what was applied already (a response that was on its way for long): it would
        // take the book back in time.
        if (S + 1ULL < expected_seq_) {
            ++snapshots_rejected_stale_;
            return false;
        }

        // Collect all buffered incremental messages strictly newer than S (seq > S)
        // into the pre-allocated member scratch buffer (ARC-04: zero heap allocation).
        std::size_t tail_count = 0;
        for (std::size_t i = 0; i < buf_count_; ++i) {
            const auto& item = buffer_[(buf_head_ + i) % MaxBufferedMsgs];
            if (item.seq > S) {
                tail_buf_[tail_count++] = item;
            }
        }

        // Sort by seq and deduplicate (handles out-of-order / duplicate packets during recovery!).
        auto tail_end = tail_buf_.begin() + static_cast<std::ptrdiff_t>(tail_count);
        std::sort(tail_buf_.begin(), tail_end,
                  [](const BufferedItchMsg& a, const BufferedItchMsg& b) { return a.seq < b.seq; });
        tail_end = std::unique(tail_buf_.begin(), tail_end,
                               [](const BufferedItchMsg& a, const BufferedItchMsg& b) {
                                   return a.seq == b.seq;
                               });
        tail_count = static_cast<std::size_t>(tail_end - tail_buf_.begin());

        // Strict Junction Verification:
        //   If any live delta arrived with seq > S, the very first MUST be S + 1 and the
        //   entire tail must be contiguous without internal holes!
        //   If not, the snapshot is stale/behind our buffer -> reject and ask for a fresher one!
        if (tail_count > 0) {
            if (tail_buf_[0].seq != S + 1ULL) {
                ++snapshots_rejected_stale_;
                risk_eng.set_md_health(instrument_id_, risk::MdHealthState::RECOVERING);
                return false;
            }
            for (std::size_t i = 1; i < tail_count; ++i) {
                if (tail_buf_[i].seq != tail_buf_[i - 1U].seq + 1ULL) {
                    ++snapshots_rejected_stale_;
                    risk_eng.set_md_health(instrument_id_, risk::MdHealthState::RECOVERING);
                    return false;
                }
            }
        }

        // Load Snapshot S cleanly into L3OrderBook!
        book.clear(snap.instrument_id, book.tick_size());
        for (const auto& o : snap.orders) {
            (void)book.add_order(o.exchange_order_ref, o.side, o.price_ticks, o.qty);
        }
        book.restore_trade_stats(snap.last_trade_price_ticks, snap.last_trade_qty,
                                 snap.total_volume);

        // Seamlessly splice contiguous incremental messages seq >= S + 1!
        uint64_t last_applied = S;
        for (std::size_t i = 0; i < tail_count; ++i) {
            apply_itch_msg(book, tail_buf_[i].msg);
            last_applied = tail_buf_[i].seq;
        }

        // All of it must have fitted, or the best price may be wrong. The buffered deltas are kept.
        if (LLTS_UNLIKELY(book.incomplete())) {
            ++snapshots_not_fitting_;
            book_incomplete_ = true;
            state_ = BookSyncState::STALE;
            risk_eng.set_md_health(instrument_id_, risk::MdHealthState::STALE);
            return false;
        }

        // Sanity verify: two-sided book must not be crossed!
        const auto tob = book.top_of_book();
        if (tob.has_both() && tob.bid_price >= tob.ask_price) {
            state_ = BookSyncState::STALE;
            risk_eng.set_md_health(instrument_id_, risk::MdHealthState::STALE);
            return false;
        }

        expected_seq_ = last_applied + 1ULL;
        buf_count_ = 0;
        buf_head_ = 0;
        state_ = BookSyncState::BOOK_VALID;
        book_incomplete_ = false;
        ++recoveries_completed_;

        risk_eng.on_market_data(instrument_id_, tob.mid_price_ticks(), now_ns,
                                risk::MdHealthState::VALID);
        return true;
    }

    template <std::size_t RI, std::size_t RA, std::size_t RS, std::size_t RStp>
    void mark_stale(risk::InlinePreTradeRisk<RI, RA, RS, RStp>& risk_eng) noexcept {
        state_ = BookSyncState::STALE;
        risk_eng.set_md_health(instrument_id_, risk::MdHealthState::STALE);
    }

    [[nodiscard]] BookSyncState state() const noexcept { return state_; }
    [[nodiscard]] bool is_book_valid() const noexcept { return state_ == BookSyncState::BOOK_VALID; }
    [[nodiscard]] bool needs_snapshot() const noexcept {
        return state_ == BookSyncState::RECOVERING || state_ == BookSyncState::STALE;
    }
    [[nodiscard]] uint64_t expected_seq() const noexcept { return expected_seq_; }
    [[nodiscard]] std::size_t buffered_count() const noexcept { return buf_count_; }
    [[nodiscard]] uint64_t gaps_detected() const noexcept { return gaps_detected_; }
    [[nodiscard]] uint64_t recoveries_completed() const noexcept { return recoveries_completed_; }
    [[nodiscard]] uint64_t snapshots_rejected_stale() const noexcept {
        return snapshots_rejected_stale_;
    }
    [[nodiscard]] uint64_t duplicates_dropped() const noexcept { return duplicates_dropped_; }
    [[nodiscard]] uint64_t buffer_evictions() const noexcept { return buffer_evictions_; }
    [[nodiscard]] uint64_t out_of_order_packets() const noexcept { return out_of_order_packets_; }
    // Not valid because orders did not fit (not because of a gap). Asking for the next snapshot at
    // once may not help: the requester should pace itself.
    [[nodiscard]] bool book_incomplete() const noexcept { return book_incomplete_; }
    // Valid books that lost an order / snapshots that did not fit either.
    [[nodiscard]] uint64_t incomplete_books() const noexcept { return incomplete_books_; }
    [[nodiscard]] uint64_t snapshots_not_fitting() const noexcept { return snapshots_not_fitting_; }

private:
    // The feed had an order the book could not store. Everything up to expected_seq_ was applied.
    template <std::size_t RI, std::size_t RA, std::size_t RS, std::size_t RStp>
    void rebuild_incomplete(risk::InlinePreTradeRisk<RI, RA, RS, RStp>& risk_eng) noexcept {
        ++incomplete_books_;
        book_incomplete_ = true;
        state_ = BookSyncState::RECOVERING;
        risk_eng.set_md_health(instrument_id_, risk::MdHealthState::RECOVERING);
    }

    template <std::size_t RI, std::size_t RA, std::size_t RS, std::size_t RStp>
    void enter_recovering(risk::InlinePreTradeRisk<RI, RA, RS, RStp>& risk_eng) noexcept {
        if (state_ != BookSyncState::RECOVERING) {
            ++gaps_detected_;
        }
        state_ = BookSyncState::RECOVERING;
        risk_eng.set_md_health(instrument_id_, risk::MdHealthState::RECOVERING);
    }

    void push_buffered(const BufferedItchMsg& item) noexcept {
        if (buf_count_ < MaxBufferedMsgs) {
            buffer_[(buf_head_ + buf_count_) % MaxBufferedMsgs] = item;
            ++buf_count_;
        } else {
            // Bounded ring eviction: keep newest sliding window so a fresh snapshot splices cleanly!
            buffer_[buf_head_] = item;
            buf_head_ = (buf_head_ + 1U) % MaxBufferedMsgs;
            ++buffer_evictions_;
        }
    }

    uint32_t instrument_id_{1};
    BookSyncState state_{BookSyncState::UNINITIALIZED};
    uint64_t expected_seq_{1};

    std::array<BufferedItchMsg, MaxBufferedMsgs> buffer_{};
    std::array<BufferedItchMsg, MaxBufferedMsgs> tail_buf_{};
    std::size_t buf_head_{0};
    std::size_t buf_count_{0};

    uint64_t gaps_detected_{0};
    uint64_t recoveries_completed_{0};
    uint64_t snapshots_rejected_stale_{0};
    uint64_t duplicates_dropped_{0};
    uint64_t buffer_evictions_{0};
    uint64_t out_of_order_packets_{0};
    uint64_t incomplete_books_{0};
    uint64_t snapshots_not_fitting_{0};
    bool book_incomplete_{false};
};

}  // namespace llts::md
