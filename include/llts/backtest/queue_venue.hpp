#pragma once

// Phase 6: queue-position venue for L3 ITCH replay.
//
// The market (recorded, market-only ITCH) is replayed unchanged - our orders have no impact on
// it. Our own orders live beside the market book with a queue position:
//
//   * a resting order joins its price level BEHIND every market order already there
//     (queue_ahead = displayed level qty at arrival time);
//   * it can only be filled after the volume ahead of it is consumed by trades or cancels;
//   * trade volume that reaches it (a recorded execution of an order BEHIND it, or any execution
//     at a worse price on the same side = trade-through) fills it, at most that volume.
//
// Visibility (how the model learns what was consumed ahead of us):
//   L3_EXACT : order-by-order. Every execution / cancel names an order; we know whether that order
//              was ahead of ours (its arrival stamp), so the queue position is exact.
//   L2_LEVEL : only level-aggregate changes are used. Trades always eat from the front of the
//              queue. A cancel of c shares is attributed by CancelAssumption:
//                FRONT    : c comes from ahead of us (optimistic)
//                BACK     : c comes from behind us first (pessimistic)
//                PRORATA  : c * ahead / level comes from ahead of us
//
// Our aggressive orders take displayed liquidity at the venue's book AS OF ARRIVAL TIME; the
// taken quantity is remembered per level ("virtually consumed") so it cannot be taken twice, but
// the replayed market data is not changed. Self-trade prevention = cancel newest (the order's
// StpMode field is not consulted). POST_ONLY / FOK follow the ExchangeSimulator semantics.
//
// Zero allocations after reset(): fixed tables sized from the recording's price range.

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <vector>

#include "llts/backtest/market_recording.hpp"
#include "llts/common/endian.hpp"
#include "llts/common/platform.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/md/itch_codec.hpp"
#include "llts/md/moldudp64_codec.hpp"

namespace llts::backtest {

enum class QueueVisibility : uint8_t { L3_EXACT = 0, L2_LEVEL = 1 };
enum class CancelAssumption : uint8_t { FRONT = 0, BACK = 1, PRORATA = 2 };

[[nodiscard]] inline constexpr const char* to_string(QueueVisibility v) noexcept {
    return v == QueueVisibility::L3_EXACT ? "L3" : "L2";
}
[[nodiscard]] inline constexpr const char* to_string(CancelAssumption c) noexcept {
    return c == CancelAssumption::FRONT ? "front" : (c == CancelAssumption::BACK ? "back" : "prorata");
}

struct QueueVenueConfig {
    QueueVisibility visibility{QueueVisibility::L3_EXACT};
    CancelAssumption cancel{CancelAssumption::PRORATA};
    uint8_t strategy_id{1};
    uint32_t client_firm_id{1};
};

struct QueueVenueStats {
    uint64_t market_datagrams{0};
    uint64_t itch_msgs{0};
    uint64_t own_enters{0};
    uint64_t own_cancels{0};
    uint64_t own_replaces{0};
    uint64_t own_rejects{0};
    uint64_t own_replace_unknown{0};  // REPLACE for an id that is no longer live here (too late)
    uint64_t own_cancel_unknown{0};   // CANCEL for an id that is no longer live here (too late)
    uint64_t passive_fills{0};
    uint64_t aggressive_fills{0};
    uint64_t trade_through_fills{0};
    uint64_t stp_cancels{0};
    uint64_t post_only_rejects{0};  // POST_ONLY enter / replace that would have taken liquidity
    uint64_t fok_kills{0};          // FOK that could not be filled completely
    uint64_t wrong_instrument_rejects{0};  // order for an instrument this recording does not carry
    uint64_t unknown_refs{0};
};

class QueueVenue {
public:
    static constexpr std::size_t kMaxOwn = 64;
    static constexpr std::size_t kHashCap = 1U << 17;  // >= 2x live market orders
    static constexpr uint64_t kOwnRefBase = 0x4000'0000'0000'0000ULL;
    static constexpr int64_t kPriceMargin = 4096;

    QueueVenue() : slots_(kHashCap) {}

    void reset(const MarketRecording& rec, const QueueVenueConfig& cfg) {
        rec_ = &rec;
        cfg_ = cfg;
        next_md_ = 0;
        std::fill(slots_.begin(), slots_.end(), MktOrder{});
        live_mkt_ = 0;
        px_base_ = (rec.min_px > kPriceMargin ? rec.min_px - kPriceMargin : 1);
        const std::size_t n = static_cast<std::size_t>((rec.max_px + kPriceMargin) - px_base_ + 1);
        bid_qty_.assign(n, 0);
        ask_qty_.assign(n, 0);
        bid_taken_.assign(n, 0);
        ask_taken_.assign(n, 0);
        best_bid_ = -1;
        best_ask_ = -1;
        stamp_ = 0;
        own_ = {};
        own_count_[0] = own_count_[1] = 0;
        next_own_ref_ = kOwnRefBase;
        next_exec_id_ = 1;
        md_seq_ = 1;
        stats_ = {};
        if (!rec.md.empty()) {
            std::memcpy(session_.data(), rec.data(rec.md.front()), 10);
        }
    }

    [[nodiscard]] bool has_market_event() const noexcept { return rec_ != nullptr && next_md_ < rec_->md.size(); }
    [[nodiscard]] uint64_t next_market_ts() const noexcept { return rec_->md[next_md_].ts_ns; }
    [[nodiscard]] const QueueVenueStats& stats() const noexcept { return stats_; }
    [[nodiscard]] int64_t mid_x2() const noexcept {
        return (best_bid_ >= 0 && best_ask_ >= 0) ? (px(best_bid_) + px(best_ask_)) : 0;
    }
    [[nodiscard]] std::size_t live_market_orders() const noexcept { return live_mkt_; }

    // Apply the next recorded market datagram. Emits (in ExchangeSimulator order): our OUCH fills,
    // then the market datagram (with our own ITCH messages appended when we were filled).
    template <typename Sink>
    void process_market_event(Sink& sink) {
        const MdRecord& r = rec_->md[next_md_++];
        ts_ = r.ts_ns;
        ++stats_.market_datagrams;
        own_msgs_len_ = 0;
        own_msgs_n_ = 0;
        const int64_t mid_before = mid_x2();
        const uint8_t* d = rec_->data(r);
        (void)md::MoldUdp64Decoder::decode_itch_packet(
            d, r.len, ts_, 1, [&](uint64_t, uint16_t, const md::ItchDecoded& m) noexcept {
                ++stats_.itch_msgs;
                apply_market_msg(m, sink);
            });
        if (own_msgs_n_ == 0) {
            sink.emit_md(ts_, d, r.len);
        } else {
            // Rebuild: recorded messages + our own fill messages, one packet (rare path).
            md::MoldUdp64PacketBuilder b(scratch_.data(), scratch_.size(), session_.data(), md_seq_);
            (void)md::MoldUdp64Decoder::decode_packet(
                d, r.len, [&](uint64_t, uint16_t, const uint8_t* p, uint16_t plen) noexcept {
                    (void)b.append_message(p, plen);
                });
            append_own_msgs(b);
            sink.emit_md(ts_, scratch_.data(), b.finalize());
        }
        md_seq_ += static_cast<uint64_t>(r.msgs) + own_msgs_n_;
        const int64_t mid_after = mid_x2();
        if (mid_after != mid_before) {
            sink.on_mid(ts_, mid_after);
        }
    }

    // One SoupBinTCP-framed OUCH inbound message from our strategy, arriving at the venue at ts.
    template <typename Sink>
    void process_client_frame(uint64_t ts, const uint8_t* frame, std::size_t len, Sink& sink) {
        ts_ = ts;
        own_msgs_len_ = 0;
        own_msgs_n_ = 0;
        if (len <= exec::kSoupHeaderSize) {
            return;
        }
        exec::OuchInboundDecoded in{};
        if (exec::OuchCodec::decode_inbound(frame + exec::kSoupHeaderSize, len - exec::kSoupHeaderSize, in) !=
            exec::OuchDecodeStatus::OK) {
            return;
        }
        const uint32_t inst = in.type == exec::OuchInboundType::ENTER_ORDER    ? in.enter.instrument_id
                              : in.type == exec::OuchInboundType::CANCEL_ORDER ? in.cancel.instrument_id
                                                                               : in.replace.instrument_id;
        if (inst != 0 && inst != rec_->instrument_id) {  // same rule as ExchangeSimulator: NO_ROUTE
            ++stats_.wrong_instrument_rejects;
            emit_rejected(in.type == exec::OuchInboundType::ENTER_ORDER    ? in.enter.client_order_id
                          : in.type == exec::OuchInboundType::CANCEL_ORDER ? in.cancel.orig_client_order_id
                                                                           : in.replace.orig_client_order_id,
                          protocol::RejectReason::NO_ROUTE, in.type, sink);
            return;
        }
        switch (in.type) {
            case exec::OuchInboundType::ENTER_ORDER:
                handle_enter(in.enter, sink);
                break;
            case exec::OuchInboundType::CANCEL_ORDER:
                handle_cancel(in.cancel, sink);
                break;
            case exec::OuchInboundType::REPLACE_ORDER:
                handle_replace(in.replace, sink);
                break;
        }
        flush_own_datagram(sink);
    }

private:
    struct MktOrder {
        uint64_t ref{0};
        int64_t px{0};
        int64_t qty{0};
        uint64_t stamp{0};
        protocol::Side side{protocol::Side::NONE};
    };

    struct OwnOrder {
        uint64_t clord{0};
        uint64_t ref{0};
        int64_t px{0};
        int64_t orig_qty{0};
        int64_t leaves{0};
        int64_t ahead{0};
        int64_t ahead_at_entry{0};
        uint64_t stamp{0};
        protocol::Side side{protocol::Side::NONE};
        bool live{false};
    };

    // ------------------------------------------------------------------ market book
    [[nodiscard]] int64_t px(int64_t idx) const noexcept { return px_base_ + idx; }
    [[nodiscard]] int64_t idx_of(int64_t price) const noexcept { return price - px_base_; }
    [[nodiscard]] bool in_range(int64_t idx) const noexcept {
        return idx >= 0 && idx < static_cast<int64_t>(bid_qty_.size());
    }
    [[nodiscard]] std::vector<int64_t>& qty_of(protocol::Side s) noexcept {
        return s == protocol::Side::BUY ? bid_qty_ : ask_qty_;
    }
    [[nodiscard]] std::vector<int64_t>& taken_of(protocol::Side s) noexcept {
        return s == protocol::Side::BUY ? bid_taken_ : ask_taken_;
    }
    [[nodiscard]] int64_t level_qty(protocol::Side s, int64_t price) const noexcept {
        const int64_t i = idx_of(price);
        if (!in_range(i)) {
            return 0;
        }
        return s == protocol::Side::BUY ? bid_qty_[static_cast<std::size_t>(i)]
                                        : ask_qty_[static_cast<std::size_t>(i)];
    }

    [[nodiscard]] static std::size_t hash_ref(uint64_t ref) noexcept {
        return static_cast<std::size_t>((ref * 0x9E37'79B9'7F4A'7C15ULL) >> 47) & (kHashCap - 1U);
    }
    [[nodiscard]] MktOrder* find_mkt(uint64_t ref) noexcept {
        std::size_t i = hash_ref(ref);
        while (slots_[i].ref != 0) {
            if (slots_[i].ref == ref) {
                return &slots_[i];
            }
            i = (i + 1U) & (kHashCap - 1U);
        }
        return nullptr;
    }
    void insert_mkt(const MktOrder& o) noexcept {
        std::size_t i = hash_ref(o.ref);
        while (slots_[i].ref != 0) {
            i = (i + 1U) & (kHashCap - 1U);
        }
        slots_[i] = o;
        ++live_mkt_;
    }
    void erase_mkt(MktOrder* o) noexcept {  // backward-shift deletion, no tombstones
        std::size_t i = static_cast<std::size_t>(o - slots_.data());
        std::size_t j = i;
        for (;;) {
            j = (j + 1U) & (kHashCap - 1U);
            if (slots_[j].ref == 0) {
                break;
            }
            const std::size_t home = hash_ref(slots_[j].ref);
            const bool in_gap = (i <= j) ? (i < home && home <= j) : (i < home || home <= j);
            if (!in_gap) {
                slots_[i] = slots_[j];
                i = j;
            }
        }
        slots_[i] = MktOrder{};
        --live_mkt_;
    }

    void level_add(protocol::Side s, int64_t price, int64_t q) noexcept {
        const int64_t i = idx_of(price);
        if (!in_range(i)) {
            return;
        }
        qty_of(s)[static_cast<std::size_t>(i)] += q;
        if (s == protocol::Side::BUY) {
            if (i > best_bid_) {
                best_bid_ = i;
            }
        } else if (best_ask_ < 0 || i < best_ask_) {
            best_ask_ = i;
        }
    }
    void level_sub(protocol::Side s, int64_t price, int64_t q) noexcept {
        const int64_t i = idx_of(price);
        if (!in_range(i)) {
            return;
        }
        auto& lv = qty_of(s)[static_cast<std::size_t>(i)];
        lv -= q;
        if (lv < 0) {
            lv = 0;
        }
        auto& tk = taken_of(s)[static_cast<std::size_t>(i)];
        tk = std::min(tk, lv);
        if (lv == 0) {
            if (s == protocol::Side::BUY && i == best_bid_) {
                while (best_bid_ >= 0 && bid_qty_[static_cast<std::size_t>(best_bid_)] == 0) {
                    --best_bid_;
                }
            } else if (s == protocol::Side::SELL && i == best_ask_) {
                const auto n = static_cast<int64_t>(ask_qty_.size());
                while (best_ask_ < n && ask_qty_[static_cast<std::size_t>(best_ask_)] == 0) {
                    ++best_ask_;
                }
                if (best_ask_ >= n) {
                    best_ask_ = -1;
                }
            }
        }
    }

    // ------------------------------------------------------------------ market messages
    template <typename Sink>
    void apply_market_msg(const md::ItchDecoded& m, Sink& sink) noexcept {
        switch (m.type) {
            case md::ItchMsgType::ADD_ORDER: {
                const auto& a = m.add_order;
                insert_mkt(MktOrder{a.order_ref, a.price_ticks, static_cast<int64_t>(a.shares), ++stamp_, a.side});
                level_add(a.side, a.price_ticks, static_cast<int64_t>(a.shares));
                break;
            }
            case md::ItchMsgType::ORDER_EXECUTED: {
                MktOrder* x = find_mkt(m.order_executed.order_ref);
                if (x == nullptr) {
                    ++stats_.unknown_refs;
                    break;
                }
                const int64_t e = std::min<int64_t>(m.order_executed.executed_shares, x->qty);
                own_on_market_exec(x->side, x->px, x->stamp, e, sink);
                reduce_mkt(x, e);
                break;
            }
            case md::ItchMsgType::ORDER_CANCEL: {
                MktOrder* x = find_mkt(m.order_cancel.order_ref);
                if (x == nullptr) {
                    ++stats_.unknown_refs;
                    break;
                }
                const int64_t c = std::min<int64_t>(m.order_cancel.canceled_shares, x->qty);
                own_on_market_cancel(x->side, x->px, x->stamp, c);
                reduce_mkt(x, c);
                break;
            }
            case md::ItchMsgType::ORDER_DELETE: {
                MktOrder* x = find_mkt(m.order_delete.order_ref);
                if (x == nullptr) {
                    ++stats_.unknown_refs;
                    break;
                }
                own_on_market_cancel(x->side, x->px, x->stamp, x->qty);
                reduce_mkt(x, x->qty);
                break;
            }
            case md::ItchMsgType::ORDER_REPLACE: {
                const auto& u = m.order_replace;
                MktOrder* x = find_mkt(u.orig_order_ref);
                if (x == nullptr) {
                    ++stats_.unknown_refs;
                    break;
                }
                const protocol::Side side = x->side;
                own_on_market_cancel(side, x->px, x->stamp, x->qty);
                reduce_mkt(x, x->qty);
                insert_mkt(MktOrder{u.new_order_ref, u.price_ticks, static_cast<int64_t>(u.shares), ++stamp_, side});
                level_add(side, u.price_ticks, static_cast<int64_t>(u.shares));
                break;
            }
            default:
                break;
        }
    }

    void reduce_mkt(MktOrder* x, int64_t q) noexcept {
        const protocol::Side s = x->side;
        const int64_t p = x->px;
        x->qty -= q;
        if (x->qty <= 0) {
            erase_mkt(x);
        }
        level_sub(s, p, q);
        // L2 invariant: nobody can be further back than the whole level.
        if (own_count_[side_idx(s)] != 0) {
            const int64_t lv = level_qty(s, p);
            for (auto& o : own_) {
                if (o.live && o.side == s && o.px == p && o.ahead > lv) {
                    o.ahead = lv;
                }
            }
        }
    }

    [[nodiscard]] static std::size_t side_idx(protocol::Side s) noexcept { return s == protocol::Side::BUY ? 0U : 1U; }
    [[nodiscard]] static bool better(protocol::Side s, int64_t a, int64_t b) noexcept {
        return s == protocol::Side::BUY ? a > b : a < b;
    }

    // A recorded execution of `e` shares against a market order at (side, price, stamp).
    template <typename Sink>
    void own_on_market_exec(protocol::Side s, int64_t price, uint64_t xstamp, int64_t e, Sink& sink) noexcept {
        if (own_count_[side_idx(s)] == 0 || e <= 0) {
            return;
        }
        std::array<std::size_t, kMaxOwn> idx{};
        std::size_t n = 0;
        for (std::size_t i = 0; i < own_.size(); ++i) {
            const OwnOrder& o = own_[i];
            if (o.live && o.side == s && (o.px == price || better(s, o.px, price))) {
                idx[n++] = i;
            }
        }
        // Priority: better price first, then time (stamp).
        std::sort(idx.begin(), idx.begin() + static_cast<std::ptrdiff_t>(n), [&](std::size_t a, std::size_t b) {
            const OwnOrder& x = own_[a];
            const OwnOrder& y = own_[b];
            return x.px != y.px ? better(s, x.px, y.px) : x.stamp < y.stamp;
        });
        int64_t budget = e;
        for (std::size_t k = 0; k < n && budget > 0; ++k) {
            OwnOrder& o = own_[idx[k]];
            if (o.px != price) {  // trade-through: the aggressor reached a worse price
                const int64_t f = std::min(o.leaves, budget);
                budget -= f;
                ++stats_.trade_through_fills;
                fill_own(o, f, o.px, /*aggressive=*/false, sink);
                continue;
            }
            if (cfg_.visibility == QueueVisibility::L3_EXACT) {
                if (xstamp < o.stamp) {  // executed order was ahead of us
                    o.ahead -= std::min(o.ahead, e);
                } else {  // executed order was behind us: the aggressor went through us first
                    const int64_t f = std::min(o.leaves, budget);
                    budget -= f;
                    fill_own(o, f, o.px, false, sink);
                }
            } else {
                const int64_t consumed = std::min(o.ahead, e);
                o.ahead -= consumed;
                const int64_t f = std::min({o.leaves, e - consumed, budget});
                if (f > 0) {
                    budget -= f;
                    fill_own(o, f, o.px, false, sink);
                }
            }
        }
    }

    void own_on_market_cancel(protocol::Side s, int64_t price, uint64_t xstamp, int64_t c) noexcept {
        if (own_count_[side_idx(s)] == 0 || c <= 0) {
            return;
        }
        const int64_t level_before = level_qty(s, price);
        for (auto& o : own_) {
            if (!o.live || o.side != s || o.px != price) {
                continue;
            }
            if (cfg_.visibility == QueueVisibility::L3_EXACT) {
                if (xstamp < o.stamp) {
                    o.ahead -= std::min(o.ahead, c);
                }
                continue;
            }
            switch (cfg_.cancel) {
                case CancelAssumption::FRONT:
                    o.ahead -= std::min(o.ahead, c);
                    break;
                case CancelAssumption::BACK: {
                    const int64_t behind = std::max<int64_t>(0, level_before - o.ahead);
                    if (c > behind) {
                        o.ahead -= std::min(o.ahead, c - behind);
                    }
                    break;
                }
                case CancelAssumption::PRORATA:
                    if (level_before > 0) {
                        const auto red = static_cast<int64_t>((static_cast<__int128>(c) * o.ahead) / level_before);
                        o.ahead -= std::min(o.ahead, red);
                    }
                    break;
            }
        }
    }

    // ------------------------------------------------------------------ own orders
    [[nodiscard]] OwnOrder* find_own(uint64_t clord) noexcept {
        for (auto& o : own_) {
            if (o.live && o.clord == clord) {
                return &o;
            }
        }
        return nullptr;
    }
    [[nodiscard]] OwnOrder* alloc_own() noexcept {
        for (auto& o : own_) {
            if (!o.live) {
                return &o;
            }
        }
        return nullptr;
    }
    void retire_own(OwnOrder& o) noexcept {
        if (o.live) {
            o.live = false;
            --own_count_[side_idx(o.side)];
        }
    }
    void rest_own(OwnOrder& o) noexcept {
        o.stamp = ++stamp_;
        o.ahead = level_qty(o.side, o.px);
        o.ahead_at_entry = o.ahead;
        if (!o.live) {
            o.live = true;
            ++own_count_[side_idx(o.side)];
        }
    }

    template <typename Sink>
    void fill_own(OwnOrder& o, int64_t q, int64_t price, bool aggressive, Sink& sink) noexcept {
        if (q <= 0) {
            return;
        }
        o.leaves -= q;
        emit_executed(o.clord, static_cast<uint32_t>(q), price, static_cast<uint32_t>(o.leaves), sink);
        if (!aggressive) {
            ++stats_.passive_fills;
            own_itch_executed(o.ref, static_cast<uint32_t>(q));
        } else {
            ++stats_.aggressive_fills;
        }
        sink.on_fill(FillRecord{.ts_ns = ts_,
                                .clord_id = o.clord,
                                .price_ticks = price,
                                .qty = static_cast<uint32_t>(q),
                                .side = o.side,
                                .aggressive = static_cast<uint8_t>(aggressive ? 1 : 0),
                                .strategy_id = cfg_.strategy_id,
                                .reserved = 0,
                                .queue_ahead_at_entry = aggressive ? -1 : o.ahead_at_entry});
        if (o.leaves == 0) {
            retire_own(o);
        }
    }

    // Best own resting price on side s (0 if none).
    [[nodiscard]] bool own_opposite_crosses(protocol::Side incoming, int64_t at_px) const noexcept {
        const protocol::Side opp = incoming == protocol::Side::BUY ? protocol::Side::SELL : protocol::Side::BUY;
        for (const auto& o : own_) {
            if (o.live && o.side == opp && (incoming == protocol::Side::BUY ? o.px <= at_px : o.px >= at_px)) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] bool market_crosses(protocol::Side incoming, int64_t limit) const noexcept {
        if (incoming == protocol::Side::BUY) {
            return best_ask_ >= 0 && px(best_ask_) <= limit;
        }
        return best_bid_ >= 0 && px(best_bid_) >= limit;
    }

    // Quantity an aggressive order could take right now up to `limit` (displayed minus virtually
    // consumed), stopping where self-trade prevention would cancel it. Used for FOK.
    [[nodiscard]] int64_t fillable_qty(protocol::Side side, int64_t limit) const noexcept {
        const bool buy = side == protocol::Side::BUY;
        const auto& qty = buy ? ask_qty_ : bid_qty_;
        const auto& taken = buy ? ask_taken_ : bid_taken_;
        const auto n = static_cast<int64_t>(qty.size());
        int64_t avail = 0;
        for (int64_t i = buy ? best_ask_ : best_bid_; i >= 0 && i < n; i += buy ? 1 : -1) {
            const int64_t p = px(i);
            if (buy ? p > limit : p < limit) {
                break;
            }
            const auto u = static_cast<std::size_t>(i);
            if (qty[u] - taken[u] <= 0) {
                continue;
            }
            if (own_opposite_crosses(side, p)) {
                break;
            }
            avail += qty[u] - taken[u];
        }
        return avail;
    }

    // Take displayed liquidity up to `limit`. Returns false if STP canceled the remainder.
    template <typename Sink>
    bool match_aggressive(OwnOrder& o, int64_t limit, Sink& sink) noexcept {
        const bool buy = o.side == protocol::Side::BUY;
        auto& qty = buy ? ask_qty_ : bid_qty_;
        auto& taken = buy ? ask_taken_ : bid_taken_;
        int64_t i = buy ? best_ask_ : best_bid_;
        const auto n = static_cast<int64_t>(qty.size());
        while (o.leaves > 0) {
            // next level with displayed, not-yet-taken liquidity within the limit
            int64_t lvl = -1;
            if (i >= 0) {
                for (; i >= 0 && i < n; i += buy ? 1 : -1) {
                    const int64_t p = px(i);
                    if (buy ? p > limit : p < limit) {
                        break;
                    }
                    const auto u = static_cast<std::size_t>(i);
                    if (qty[u] - taken[u] > 0) {
                        lvl = i;
                        break;
                    }
                }
            }
            const int64_t stp_px = lvl >= 0 ? px(lvl) : limit;
            if (own_opposite_crosses(o.side, stp_px)) {
                ++stats_.stp_cancels;
                emit_canceled(o.clord, static_cast<uint32_t>(o.leaves), 0, /*reason=*/5, sink);
                o.leaves = 0;
                return false;
            }
            if (lvl < 0) {
                break;
            }
            const auto u = static_cast<std::size_t>(lvl);
            const int64_t f = std::min(o.leaves, qty[u] - taken[u]);
            taken[u] += f;
            fill_own(o, f, px(lvl), /*aggressive=*/true, sink);
        }
        return true;
    }

    template <typename Sink>
    void handle_enter(const exec::OuchEnterOrder& req, Sink& sink) noexcept {
        ++stats_.own_enters;
        const bool is_market = req.order_type == exec::OuchOrderType::MARKET;
        const bool bad_side = req.side != protocol::Side::BUY && req.side != protocol::Side::SELL;
        OwnOrder* slot = (req.qty == 0 || bad_side || (!is_market && req.price_ticks <= 0) ||
                          find_own(req.client_order_id) != nullptr)
                             ? nullptr
                             : alloc_own();
        if (slot == nullptr) {
            ++stats_.own_rejects;
            emit_rejected(req.client_order_id, protocol::RejectReason::INVALID_QTY, exec::OuchInboundType::ENTER_ORDER,
                          sink);
            return;
        }
        OwnOrder& o = *slot;
        o = OwnOrder{};
        o.clord = req.client_order_id;
        o.ref = next_own_ref_++;
        o.px = req.price_ticks;
        o.orig_qty = req.qty;
        o.leaves = req.qty;
        o.side = req.side;
        const int64_t limit = is_market ? (o.side == protocol::Side::BUY ? std::numeric_limits<int64_t>::max()
                                                                         : std::numeric_limits<int64_t>::min())
                                        : o.px;
        const bool crosses = market_crosses(o.side, limit) || own_opposite_crosses(o.side, limit);
        // Same order-type semantics as the Phase 1 ExchangeSimulator (the FULL venue):
        //   POST_ONLY MARKET or POST_ONLY that would take liquidity -> rejected, never executed;
        //   FOK that cannot be filled completely right now -> accepted dead + canceled, 0 fills;
        //   MARKET sweeps all visible levels and cancels any unfilled remainder (never rests).
        if (req.tif == exec::OuchTif::POST_ONLY && (is_market || crosses)) {
            ++stats_.own_rejects;
            ++stats_.post_only_rejects;
            emit_rejected(req.client_order_id, protocol::RejectReason::INVALID_PRICE, exec::OuchInboundType::ENTER_ORDER,
                          sink);
            return;
        }
        if (req.tif == exec::OuchTif::FOK && fillable_qty(o.side, limit) < o.leaves) {
            ++stats_.fok_kills;
            emit_accepted(o, req.tif, sink, /*order_state=*/2);
            emit_canceled(o.clord, static_cast<uint32_t>(o.leaves), 0, /*reason=*/3, sink);
            return;
        }
        emit_accepted(o, req.tif, sink);
        if (crosses) {
            if (!match_aggressive(o, limit, sink)) {
                return;
            }
        }
        if (o.leaves == 0) {
            return;
        }
        if (is_market || req.tif == exec::OuchTif::IOC || req.tif == exec::OuchTif::FOK) {
            emit_canceled(o.clord, static_cast<uint32_t>(o.leaves), 0, /*reason=*/2, sink);
            return;
        }
        rest_own(o);
        own_itch_add(o);
    }

    template <typename Sink>
    void handle_cancel(const exec::OuchCancelOrder& req, Sink& sink) noexcept {
        ++stats_.own_cancels;
        OwnOrder* o = find_own(req.orig_client_order_id);
        if (o == nullptr) {
            ++stats_.own_cancel_unknown;
            emit_rejected(req.orig_client_order_id, protocol::RejectReason::UNKNOWN_ORDER,
                          exec::OuchInboundType::CANCEL_ORDER, sink);
            return;
        }
        const int64_t cur = o->leaves;
        const int64_t cancel_qty = (req.qty == 0 || req.qty >= cur) ? cur : cur - req.qty;
        if (cancel_qty <= 0) {
            return;
        }
        o->leaves -= cancel_qty;
        if (o->leaves == 0) {
            own_itch_delete(o->ref);
            retire_own(*o);
        } else {
            own_itch_cancel(o->ref, static_cast<uint32_t>(cancel_qty));
        }
        emit_canceled(o->clord, static_cast<uint32_t>(cancel_qty), static_cast<uint32_t>(o->leaves), 1, sink);
    }

    template <typename Sink>
    void handle_replace(const exec::OuchReplaceOrder& req, Sink& sink) noexcept {
        ++stats_.own_replaces;
        OwnOrder* o = find_own(req.orig_client_order_id);
        if (o == nullptr || req.new_client_order_id == 0 || find_own(req.new_client_order_id) != nullptr ||
            req.price_ticks <= 0 || req.qty == 0) {
            ++stats_.own_replace_unknown;
            emit_rejected(req.orig_client_order_id, protocol::RejectReason::UNKNOWN_ORDER,
                          exec::OuchInboundType::REPLACE_ORDER, sink);
            return;
        }
        if ((req.tif == exec::OuchTif::POST_ONLY) &&
            (market_crosses(o->side, req.price_ticks) || own_opposite_crosses(o->side, req.price_ticks))) {
            ++stats_.post_only_rejects;  // maker-only replace that would take: refused, order untouched
            emit_rejected(req.orig_client_order_id, protocol::RejectReason::INVALID_PRICE,
                          exec::OuchInboundType::REPLACE_ORDER, sink);
            return;
        }
        const int64_t cum = o->orig_qty - o->leaves;
        const int64_t new_leaves = static_cast<int64_t>(req.qty) > cum ? static_cast<int64_t>(req.qty) - cum : 0;
        if (new_leaves == 0) {
            handle_cancel(exec::OuchCancelOrder{req.orig_client_order_id, 0, req.instrument_id}, sink);
            return;
        }
        if (req.tif == exec::OuchTif::FOK && fillable_qty(o->side, req.price_ticks) < new_leaves) {
            ++stats_.fok_kills;  // FOK replace cannot fill completely: refuse, order stays untouched
            emit_rejected(req.orig_client_order_id, protocol::RejectReason::INVALID_PRICE,
                          exec::OuchInboundType::REPLACE_ORDER, sink);
            return;
        }
        const bool immediate_only = req.tif == exec::OuchTif::IOC || req.tif == exec::OuchTif::FOK;
        const uint64_t orig_clord = o->clord;
        if (!immediate_only && req.price_ticks == o->px && new_leaves <= o->leaves) {  // keeps time priority
            const int64_t diff = o->leaves - new_leaves;
            o->clord = req.new_client_order_id;
            o->orig_qty = req.qty;
            o->leaves = new_leaves;
            if (diff > 0) {
                own_itch_cancel(o->ref, static_cast<uint32_t>(diff));
            }
            emit_replaced(orig_clord, o->clord, o->ref, req.qty, o->px, new_leaves, sink);
            return;
        }
        // loses priority: new exchange ref, back of the (new) queue
        const uint64_t old_ref = o->ref;
        o->clord = req.new_client_order_id;
        o->ref = next_own_ref_++;
        o->px = req.price_ticks;
        o->orig_qty = req.qty;
        o->leaves = new_leaves;
        emit_replaced(orig_clord, o->clord, o->ref, req.qty, o->px, new_leaves, sink);
        retire_own(*o);  // not resting while it (possibly) takes liquidity
        if (market_crosses(o->side, o->px) || own_opposite_crosses(o->side, o->px)) {
            own_itch_delete(old_ref);
            if (!match_aggressive(*o, o->px, sink) || o->leaves == 0) {
                return;
            }
            if (immediate_only) {
                emit_canceled(o->clord, static_cast<uint32_t>(o->leaves), 0, /*reason=*/2, sink);
                return;
            }
            rest_own(*o);
            own_itch_add(*o);
            return;
        }
        if (immediate_only) {
            own_itch_delete(old_ref);
            emit_canceled(o->clord, static_cast<uint32_t>(o->leaves), 0, /*reason=*/2, sink);
            return;
        }
        rest_own(*o);
        own_itch_replace(old_ref, *o);
    }

    // ------------------------------------------------------------------ emitters
    template <typename Sink>
    void emit_exec_payload(const uint8_t* payload, std::size_t plen, Sink& sink) noexcept {
        uint8_t frame[96];
        const std::size_t flen = exec::OuchCodec::frame_outbound(payload, plen, frame, sizeof(frame));
        sink.emit_exec(ts_, frame, flen);
    }
    template <typename Sink>
    void emit_accepted(const OwnOrder& o, exec::OuchTif tif, Sink& sink, uint8_t order_state = 1) noexcept {
        uint8_t p[exec::kOuchAcceptedSize];
        const std::size_t n = exec::OuchCodec::encode_accepted(
            exec::OuchAccepted{.timestamp_ns = ts_,
                               .client_order_id = o.clord,
                               .exchange_order_ref = o.ref,
                               .side = o.side,
                               .qty = static_cast<uint32_t>(o.orig_qty),
                               .instrument_id = rec_->instrument_id,
                               .price_ticks = o.px,
                               .tif = tif,
                               .order_state = order_state},
            p, sizeof(p));
        emit_exec_payload(p, n, sink);
    }
    template <typename Sink>
    void emit_executed(uint64_t clord, uint32_t q, int64_t price, uint32_t leaves, Sink& sink) noexcept {
        uint8_t p[exec::kOuchExecutedSize];
        const std::size_t n = exec::OuchCodec::encode_executed(exec::OuchExecuted{.timestamp_ns = ts_,
                                                                                  .client_order_id = clord,
                                                                                  .exec_id = next_exec_id_++,
                                                                                  .exec_qty = q,
                                                                                  .exec_price_ticks = price,
                                                                                  .leaves_qty = leaves,
                                                                                  .instrument_id = rec_->instrument_id},
                                                               p, sizeof(p));
        emit_exec_payload(p, n, sink);
    }
    template <typename Sink>
    void emit_canceled(uint64_t clord, uint32_t q, uint32_t leaves, uint8_t reason, Sink& sink) noexcept {
        uint8_t p[exec::kOuchCanceledSize];
        const std::size_t n = exec::OuchCodec::encode_canceled(exec::OuchCanceled{.timestamp_ns = ts_,
                                                                                  .client_order_id = clord,
                                                                                  .canceled_qty = q,
                                                                                  .leaves_qty = leaves,
                                                                                  .reason = reason,
                                                                                  .instrument_id = rec_->instrument_id},
                                                               p, sizeof(p));
        emit_exec_payload(p, n, sink);
    }
    template <typename Sink>
    void emit_replaced(uint64_t orig, uint64_t nw, uint64_t ref, uint32_t q, int64_t price, int64_t leaves,
                       Sink& sink) noexcept {
        uint8_t p[exec::kOuchReplacedSize];
        const std::size_t n = exec::OuchCodec::encode_replaced(
            exec::OuchReplaced{.timestamp_ns = ts_,
                               .orig_client_order_id = orig,
                               .new_client_order_id = nw,
                               .exchange_order_ref = ref,
                               .qty = q,
                               .price_ticks = price,
                               .leaves_qty = static_cast<uint32_t>(leaves)},
            p, sizeof(p));
        emit_exec_payload(p, n, sink);
    }
    template <typename Sink>
    void emit_rejected(uint64_t clord, protocol::RejectReason reason, exec::OuchInboundType orig, Sink& sink) noexcept {
        uint8_t p[exec::kOuchRejectedSize];
        const std::size_t n = exec::OuchCodec::encode_rejected(
            exec::OuchRejected{.timestamp_ns = ts_,
                               .client_order_id = clord,
                               .reason = reason,
                               .orig_msg_type = static_cast<uint8_t>(orig),
                               .instrument_id = rec_->instrument_id},
            p, sizeof(p));
        emit_exec_payload(p, n, sink);
    }

    // Own ITCH messages are staged and published at the end of the venue op (one packet).
    void stage_own(const uint8_t* m, std::size_t n) noexcept {
        if (own_msgs_len_ + 2U + n > own_msgs_.size()) {
            return;
        }
        common::store_be16(own_msgs_.data() + own_msgs_len_, static_cast<uint16_t>(n));
        std::memcpy(own_msgs_.data() + own_msgs_len_ + 2U, m, n);
        own_msgs_len_ += 2U + n;
        ++own_msgs_n_;
    }
    void own_itch_add(const OwnOrder& o) noexcept {
        uint8_t m[md::kItchAddOrderSize];
        stage_own(m, md::ItchEncoder::encode_add_order(md::ItchAddOrder{.stock_locate = 1,
                                                                         .tracking_number = 0,
                                                                         .timestamp_ns = ts_,
                                                                         .order_ref = o.ref,
                                                                         .side = o.side,
                                                                         .shares = static_cast<uint32_t>(o.leaves),
                                                                         .instrument_id = rec_->instrument_id,
                                                                         .price_ticks = o.px},
                                                       m, sizeof(m)));
    }
    void own_itch_executed(uint64_t ref, uint32_t q) noexcept {
        uint8_t m[md::kItchOrderExecutedSize];
        stage_own(m, md::ItchEncoder::encode_order_executed(md::ItchOrderExecuted{.stock_locate = 1,
                                                                                  .tracking_number = 0,
                                                                                  .timestamp_ns = ts_,
                                                                                  .order_ref = ref,
                                                                                  .executed_shares = q,
                                                                                  .match_number = 0},
                                                            m, sizeof(m)));
    }
    void own_itch_cancel(uint64_t ref, uint32_t q) noexcept {
        uint8_t m[md::kItchOrderCancelSize];
        stage_own(m, md::ItchEncoder::encode_order_cancel(
                         md::ItchOrderCancel{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = ts_,
                                             .order_ref = ref, .canceled_shares = q},
                         m, sizeof(m)));
    }
    void own_itch_delete(uint64_t ref) noexcept {
        uint8_t m[md::kItchOrderDeleteSize];
        stage_own(m, md::ItchEncoder::encode_order_delete(
                         md::ItchOrderDelete{.stock_locate = 1, .tracking_number = 0, .timestamp_ns = ts_, .order_ref = ref},
                         m, sizeof(m)));
    }
    void own_itch_replace(uint64_t old_ref, const OwnOrder& o) noexcept {
        uint8_t m[md::kItchOrderReplaceSize];
        stage_own(m, md::ItchEncoder::encode_order_replace(md::ItchOrderReplace{.stock_locate = 1,
                                                                                .tracking_number = 0,
                                                                                .timestamp_ns = ts_,
                                                                                .orig_order_ref = old_ref,
                                                                                .new_order_ref = o.ref,
                                                                                .shares = static_cast<uint32_t>(o.leaves),
                                                                                .price_ticks = o.px},
                                                           m, sizeof(m)));
    }
    void append_own_msgs(md::MoldUdp64PacketBuilder& b) noexcept {
        std::size_t off = 0;
        while (off < own_msgs_len_) {
            const uint16_t n = common::load_be16(own_msgs_.data() + off);
            (void)b.append_message(own_msgs_.data() + off + 2U, n);
            off += 2U + n;
        }
    }
    template <typename Sink>
    void flush_own_datagram(Sink& sink) noexcept {
        if (own_msgs_n_ == 0) {
            return;
        }
        md::MoldUdp64PacketBuilder b(scratch_.data(), scratch_.size(), session_.data(), md_seq_);
        append_own_msgs(b);
        md_seq_ += own_msgs_n_;
        sink.emit_md(ts_, scratch_.data(), b.finalize());
        own_msgs_len_ = 0;
        own_msgs_n_ = 0;
    }

    const MarketRecording* rec_{nullptr};
    QueueVenueConfig cfg_{};
    std::size_t next_md_{0};
    uint64_t ts_{0};

    std::vector<MktOrder> slots_;
    std::size_t live_mkt_{0};
    int64_t px_base_{1};
    std::vector<int64_t> bid_qty_;
    std::vector<int64_t> ask_qty_;
    std::vector<int64_t> bid_taken_;
    std::vector<int64_t> ask_taken_;
    int64_t best_bid_{-1};
    int64_t best_ask_{-1};
    uint64_t stamp_{0};

    std::array<OwnOrder, kMaxOwn> own_{};
    std::array<std::size_t, 2> own_count_{};
    uint64_t next_own_ref_{kOwnRefBase};
    uint64_t next_exec_id_{1};

    std::array<char, 10> session_{};
    uint64_t md_seq_{1};
    std::array<uint8_t, 1024> own_msgs_{};
    std::size_t own_msgs_len_{0};
    uint16_t own_msgs_n_{0};
    std::array<uint8_t, md::kMoldUdp64MaxDatagramSize> scratch_{};
    QueueVenueStats stats_{};
};

}  // namespace llts::backtest
