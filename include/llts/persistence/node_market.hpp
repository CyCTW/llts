#pragma once

#include "llts/ha/ha_fencing.hpp"
#include "llts/md/ab_feed_arbiter.hpp"
#include "llts/md/gap_recovery_manager.hpp"
#include "llts/persistence/node_wal.hpp"
#include "llts/sim/exchange_simulator.hpp"

namespace llts::capture {

struct SnapHdrWire {
    uint64_t as_of_seq;
    int64_t last_px, last_qty, total_volume;
    uint32_t instrument, n_orders;
};

struct SnapOrderWire {
    uint64_t ref;
    int64_t price, qty;
    uint8_t side;
    uint8_t pad[7];
};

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
        switch (kind) {
            case Kind::MD_A:
            case Kind::MD_B:
                if (n < md::kMoldUdp64HeaderSize || n > md::kMoldUdp64MaxDatagramSize) {
                    ++ignored;
                    return true;
                }
                arb.on_packet(kind == Kind::MD_A ? md::FeedLine::A : md::FeedLine::B, p, n, now, downstream);
                return true;
            case Kind::MD_POLL:
                arb.poll(now, downstream);
                return true;
            case Kind::MD_REQUEST:
                reset_pending();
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
                if (h.n_orders > kMaxSnapOrders || h.instrument != sup::kInstrument) {
                    ++ignored;
                    return true;
                }
                reset_pending();
                pending.as_of_seq = h.as_of_seq;
                pending.instrument_id = h.instrument;
                pending.last_trade_price_ticks = h.last_px;
                pending.last_trade_qty = h.last_qty;
                pending.total_volume = h.total_volume;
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
                if (gap.needs_snapshot() && gap.apply_venue_snapshot(pending, now, book, risk)) {
                    ++snapshots;
                    arb.resync(gap.expected_seq());
                    emit();
                }
                return true;
            default:
                return false;
        }
    }

    // RSK-02: publish a FLAG_STALE notification snapshot while the book is invalid (header.seq = 0
    // so it does not consume a capture publication ID).
    [[nodiscard]] protocol::MarketBook5Snapshot make_stale_snapshot(uint64_t now) const noexcept {
        return book.to_book5_snapshot(0, now, 0, protocol::FLAG_END_OF_PACKET | protocol::FLAG_STALE);
    }

    [[nodiscard]] uint64_t orders_left_out() const noexcept { return book.orders_left_out(); }

    uint64_t generation_, published{0}, snapshots{0}, ignored{0};
    md::AbFeedArbiter<> arb;
    md::GapRecoveryManager<4096> gap;

private:
    md::L3OrderBook<65536, 131072> book;
    risk::InlinePreTradeRisk<> risk;
    sim::ExchangeSimulator::VenueL3Snapshot pending{};
    uint32_t expected_orders{0};
    bool have_header{false};
};

// MARKET_READ payload: the publication the core applied to its SOR quote, identified by its
// fenced publication id, and the number of publications consumed in that batch (the newest
// two-sided one is applied; the others cannot influence any decision).
struct Read {
    uint64_t seq, exchange_seq, receive_ns;
    uint32_t crc;
    uint32_t consumed;
};
inline Read reference(const protocol::MarketBook5Snapshot& snap) {
    return {snap.header.seq, snap.exchange_seq, snap.header.ts_ns,
            persistence::crc32c_update(0, reinterpret_cast<const uint8_t*>(&snap), sizeof(snap)), 0};
}

}  // namespace llts::capture
