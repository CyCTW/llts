#pragma once

#include "llts/core/trading_core.hpp"
#include "llts/ha/ha_fencing.hpp"
#include "llts/md/ab_feed_arbiter.hpp"
#include "llts/md/gap_recovery_manager.hpp"
#include "llts/persistence/node_wal.hpp"
#include "llts/sim/exchange_simulator.hpp"

namespace llts::capture {

struct SnapHdrWire {
    uint64_t request;  // id of the request this answers
    uint64_t as_of_seq;
    int64_t last_px, last_qty, total_volume;
    uint32_t instrument, n_orders;
    uint8_t session[10];  // MoldUDP64 session as_of_seq belongs to
    uint8_t pad[6];
};
static_assert(sizeof(SnapHdrWire) == 64);

struct SnapOrderWire {
    uint64_t ref;
    int64_t price, qty;
    uint8_t side;
    uint8_t pad[7];
};

// Why the book cannot be used.
enum class MarketDown : uint32_t {
    NONE = 0,
    STARTING = 1,   // no data yet
    GAP = 2,        // both lines missed messages, or the book had no room for an order
    RESTARTED = 3,  // the feed started over (md::FeedRestart says how it showed)
    STALLED = 4,    // packets arrive, but nothing new in them
    SILENT = 5,     // nothing arrives at all
    PAUSED = 6,     // md-gw stood still, or the whole machine
};

[[nodiscard]] constexpr const char* market_down_text(MarketDown d) noexcept {
    switch (d) {
        case MarketDown::NONE: return "ok";
        case MarketDown::STARTING: return "no market data yet";
        case MarketDown::GAP: return "messages missing, waiting for a snapshot";
        case MarketDown::RESTARTED: return "the feed started over, waiting for a snapshot";
        case MarketDown::STALLED: return "packets arrive but none is new, waiting for a snapshot";
        case MarketDown::SILENT: return "no packets on either line";
        case MarketDown::PAUSED: return "md-gw was paused, waiting for a snapshot from after it";
    }
    return "?";
}

// A valid book that gets nothing new is no longer trusted: after this long if packets keep coming (all
// of them repeated, or of another feed), and if there is silence, not even heartbeats, as long as the
// core accepts orders on an old price (max_md_age_ns).
inline constexpr uint64_t kMdStallNs = 250'000'000ULL, kMdSilentNs = 2'000'000'000ULL;
inline constexpr uint32_t kMdStallPackets = 8;
// If the lines have not led to a valid book for this long, the snapshot says which feed is the right one -
// but not while they still bring new messages: md-gw may be behind, and the lines get to the new feed by
// themselves. That is waited for this much longer.
inline constexpr uint64_t kSnapshotDecidesNs = 250'000'000ULL;
inline constexpr uint64_t kLinesQuietNs = 20'000'000ULL, kLinesDecideNs = 2'000'000'000ULL;
inline constexpr uint64_t kSnapshotRetryNs = 200'000'000ULL;

// Same arbiter, poll times, gap splice and L3 implementation in md-gw and offline.
// A publication ID includes the producer generation. exchange_seq is the last
// covered ITCH sequence, not a second copy of the local publication ID.
class Market {
public:
    static constexpr std::size_t kMaxSnapOrders = 65536;

    explicit Market(uint64_t generation) : generation_(generation), gap(sup::kInstrument) {
        book.clear(sup::kInstrument, 1);
        // ARC-04: pre-allocate snapshot order buffer before entering the hot loop.
        pending.orders.reserve(kMaxSnapOrders);
    }

    void reset_pending() noexcept {
        pending.as_of_seq = 0;
        pending.instrument_id = 0;
        pending.last_trade_price_ticks = 0;
        pending.last_trade_qty = 0;
        pending.total_volume = 0;
        pending.orders.clear();  // preserves reserved capacity
    }

    // Applies one recorded md-gw input. Returns false only for a kind md-gw never records.
    // Malformed or stale inputs (e.g. a snapshot response that was in flight when the previous
    // md-gw generation died) are ignored *deterministically* and counted in `ignored`.
    template <class Publish>
    bool apply(Kind kind, uint64_t now, const uint8_t* p, std::size_t n, Publish publish) {
        auto emit = [&] {
            auto snap = book.to_book5_snapshot(ha::make_fenced_seq(generation_, ++published), now, 0,
                                               protocol::FLAG_END_OF_PACKET);
            snap.exchange_seq = gap.expected_seq() - 1;
            publish(snap);
        };
        auto downstream = [&](const uint8_t* d, std::size_t len) {
            if (gap.on_mold_datagram(d, len, now, book, risk)) emit();
        };
        const bool known = input(kind, now, p, n, emit, downstream);
        if (LLTS_UNLIKELY(gap.is_book_valid() != (down_ == MarketDown::NONE))) {
            if (gap.is_book_valid()) {
                down_ = MarketDown::NONE;
            } else {
                went_down(gap.state() == md::BookSyncState::UNINITIALIZED ? MarketDown::STARTING : MarketDown::GAP, now);
            }
            changed_ns_ = now;
        }
        return known;
    }

    // Does the feed still move? Asked by md-gw between packets; if not, it records Kind::MD_STALLED
    // or MD_SILENT, and the book is not valid from there on.
    [[nodiscard]] MarketDown check(uint64_t now) const noexcept {
        const uint64_t last = std::max(arb.progress_ns(), changed_ns_);
        if (LLTS_LIKELY(now < last + kMdStallNs) || !gap.is_book_valid()) {
            return MarketDown::NONE;
        }
        if (arb.packets_without_progress() >= kMdStallPackets) {
            return MarketDown::STALLED;
        }
        return now >= last + kMdSilentNs ? MarketDown::SILENT : MarketDown::NONE;
    }

    // Ask the venue for a snapshot now? `asked_ns`: when it was asked last, `open`: not answered yet.
    [[nodiscard]] bool wants_snapshot(uint64_t now, uint64_t asked_ns, bool open) const noexcept {
        if (!gap.needs_snapshot() || (down_ == MarketDown::SILENT && arb.packets() == proof_packets_)) {
            return false;
        }
        // Each one is the venue's whole book: no faster than this if the last one was of no use.
        return (!open && !gap.book_incomplete() && !pace_) || now - asked_ns > kSnapshotRetryNs;
    }

    [[nodiscard]] MarketDown down() const noexcept { return down_; }
    [[nodiscard]] uint64_t changed_ns() const noexcept { return changed_ns_; }
    [[nodiscard]] uint64_t restarted_ns() const noexcept { return restarted_ns_; }

private:
    void went_down(MarketDown why, uint64_t now) noexcept {
        down_ = why;
        snapshot_decides_ns_ = now + (why == MarketDown::STALLED || why == MarketDown::SILENT ? 0 : kSnapshotDecidesNs);
    }

    // Nothing that was received, asked for or built before belongs to the feed that is followed now.
    void restarted(uint64_t now) noexcept {
        book.clear(sup::kInstrument, 1);
        gap.restart(risk);
        reset_pending();
        have_header = false;
        first_request_ = 0;
        needs_proof_ = pace_ = false;
        went_down(MarketDown::RESTARTED, now);
        changed_ns_ = restarted_ns_ = now;
    }

    // A snapshot alone does not show that the lines work: something of its feed must arrive on them.
    void want_proof() noexcept {
        needs_proof_ = true;
        proof_progress_ = arb.progress();
        proof_packets_ = arb.packets();
    }

    template <class Emit, class Downstream>
    bool input(Kind kind, uint64_t now, const uint8_t* p, std::size_t n, Emit& emit, Downstream& downstream) {
        switch (kind) {
            case Kind::MD_A:
            case Kind::MD_B:
                if (n < md::kMoldUdp64HeaderSize || n > md::kMoldUdp64MaxDatagramSize) {
                    ++ignored;
                    return true;
                }
                arb.on_packet(kind == Kind::MD_A ? md::FeedLine::A : md::FeedLine::B, p, n, now, downstream,
                              [&] { restarted(now); });
                return true;
            case Kind::MD_POLL:
                arb.poll(now, downstream);
                return true;
            case Kind::MD_STALLED:
            case Kind::MD_SILENT:
                if (gap.is_book_valid()) {
                    gap.mark_stale(risk);
                    went_down(kind == Kind::MD_STALLED ? MarketDown::STALLED : MarketDown::SILENT, now);
                    changed_ns_ = now;
                    first_request_ = 0;
                    want_proof();
                }
                return true;
            case Kind::MD_PAUSED:
                // What waits on the lines and in the snapshot ring may be from before the pause, whenever it is
                // read. The answer to a request made from now on is not.
                if (gap.is_book_valid()) {
                    book.clear(sup::kInstrument, 1);  // a stale snapshot without levels: what waits is dropped
                    gap.mark_stale(risk);
                    went_down(MarketDown::PAUSED, now);
                    changed_ns_ = now;
                }
                first_request_ = 0;
                have_header = pace_ = false;
                want_proof();
                return true;
            case Kind::MD_REQUEST:
                if (n != sizeof(last_request_)) {
                    ++ignored;
                    return true;
                }
                std::memcpy(&last_request_, p, n);
                if (first_request_ == 0) {
                    first_request_ = last_request_;
                    asked_at_seq_ = arb.next_seq();
                }
                have_header = false;
                return true;
            case Kind::MD_SNAPSHOT_HEADER: {
                SnapHdrWire h{};
                have_header = false;
                if (n != sizeof(h)) {
                    ++ignored;
                    return true;
                }
                std::memcpy(&h, p, n);
                // Only what was asked for since the book became invalid: an older answer may be from
                // before the feed started over.
                if (h.n_orders > kMaxSnapOrders || h.instrument != sup::kInstrument || first_request_ == 0 ||
                    h.request < first_request_ || h.request > last_request_) {
                    ++ignored;
                    return true;
                }
                reset_pending();
                pending.as_of_seq = h.as_of_seq;
                pending.instrument_id = h.instrument;
                pending.last_trade_price_ticks = h.last_px;
                pending.last_trade_qty = h.last_qty;
                pending.total_volume = h.total_volume;
                std::memcpy(pending_session_, h.session, sizeof(h.session));
                expected_orders = h.n_orders;
                have_header = true;
                return true;
            }
            case Kind::MD_SNAPSHOT_ORDERS:
                if (!have_header || n == 0 || n % sizeof(SnapOrderWire) != 0 ||
                    pending.orders.size() + n / sizeof(SnapOrderWire) > expected_orders) {
                    have_header = false;
                    ++ignored;
                    return true;
                }
                for (std::size_t i = 0; i < n; i += sizeof(SnapOrderWire)) {
                    SnapOrderWire o{};
                    std::memcpy(&o, p + i, sizeof(o));
                    pending.orders.push_back({o.ref, static_cast<protocol::Side>(o.side), o.price, o.qty});
                }
                return true;
            case Kind::MD_SNAPSHOT_END:
                if (n != 1 || p[0] != 1 || !have_header || pending.orders.size() != expected_orders) {
                    have_header = false;
                    ++ignored;
                    return true;
                }
                have_header = false;
                if (!gap.needs_snapshot()) {
                    return true;
                }
                // The venue took it after it had sent what was here when it was asked. If it is older,
                // or from another session, it is from another feed than the one followed.
                if (!arb.is_session(pending_session_) || pending.as_of_seq + 1 < asked_at_seq_) {
                    ++snapshots_other_feed;
                    pace_ = true;
                    if (now >= snapshot_decides_ns_ &&
                        (now >= arb.moved_ns() + kLinesQuietNs || now >= snapshot_decides_ns_ + kLinesDecideNs)) {
                        arb.restart_at(pending_session_, pending.as_of_seq + 1, now);
                        restarted(now);
                        want_proof();
                    }
                    return true;
                }
                if (needs_proof_ && arb.progress() == proof_progress_) {
                    pace_ = true;
                    return true;
                }
                if (gap.apply_venue_snapshot(pending, now, book, risk)) {
                    ++snapshots;
                    first_request_ = 0;
                    needs_proof_ = pace_ = false;
                    arb.resync(gap.expected_seq());
                    emit();
                }
                return true;
            default:
                return false;
        }
    }

public:
    // RSK-02: publish a FLAG_STALE notification snapshot while the book is invalid (header.seq = 0
    // so it does not consume a capture publication ID).
    [[nodiscard]] protocol::MarketBook5Snapshot make_stale_snapshot(uint64_t now) const noexcept {
        return book.to_book5_snapshot(0, now, 0, protocol::FLAG_END_OF_PACKET | protocol::FLAG_STALE);
    }

    [[nodiscard]] uint64_t orders_left_out() const noexcept { return book.orders_left_out(); }

    uint64_t generation_, published{0}, snapshots{0}, ignored{0};
    uint64_t snapshots_other_feed{0};  // of another session or numbering than the one followed
    md::AbFeedArbiter<> arb;
    md::GapRecoveryManager<4096> gap;

private:
    md::L3OrderBook<65536, 131072> book;
    risk::InlinePreTradeRisk<> risk;
    sim::ExchangeSimulator::VenueL3Snapshot pending{};
    uint32_t expected_orders{0};
    bool have_header{false};
    uint8_t pending_session_[10]{};
    uint64_t first_request_{0};  // since the book became invalid; 0: nothing asked for
    uint64_t last_request_{0};
    uint64_t asked_at_seq_{0};  // arb.next_seq() at the first request
    MarketDown down_{MarketDown::STARTING};
    uint64_t changed_ns_{0};     // `down_` since
    uint64_t restarted_ns_{0};
    uint64_t snapshot_decides_ns_{0};
    bool pace_{false};
    bool needs_proof_{false};
    uint64_t proof_progress_{0}, proof_packets_{0};
};

// MARKET_READ payload. Of the publications consumed in one batch only the newest two-sided one is
// applied and recorded; the others cannot influence any decision.
using Read = core::CoreMarketRead;
inline Read reference(const protocol::MarketBook5Snapshot& snap) {
    return {snap.header.seq, snap.exchange_seq, snap.header.ts_ns,
            core::mark_of(snap), persistence::crc32c_update(0, reinterpret_cast<const uint8_t*>(&snap), sizeof(snap)), 0};
}

}  // namespace llts::capture
