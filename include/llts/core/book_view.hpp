#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>

#include "llts/protocol/canonical_events.hpp"

namespace llts::core {

[[nodiscard]] inline constexpr uint64_t fnv1a_mix(uint64_t hash, uint64_t value) noexcept {
    constexpr uint64_t kPrime = 1099511628211ULL;
    for (int i = 0; i < 8; ++i) {
        hash ^= (value >> (i * 8)) & 0xFFULL;
        hash *= kPrime;
    }
    return hash;
}

inline constexpr uint64_t kFnv1aOffsetBasis = 14695981039346656037ULL;

// Unified top-5 order book view supporting BOTH:
//   1. Incremental L2/L3 updates (MarketDeltaEvent)
//   2. Atomic 5-level snapshots (MarketBook5Snapshot, 256B = 4 slots)
//
// Anti-Torn-Book invariant:
//   `on_book(const BookView&)` is NEVER invoked while FLAG_BATCH_CONT is active;
//   it fires strictly on FLAG_END_OF_PACKET boundaries.
class BookView {
public:
    static constexpr std::size_t kDepth = 5;

    void reset(uint32_t instrument_id = 0) noexcept {
        instrument_id_ = instrument_id;
        bids_.fill(protocol::PriceQty{0, 0});
        asks_.fill(protocol::PriceQty{0, 0});
        bid_levels_ = 0;
        ask_levels_ = 0;
        last_trade_price_ticks_ = 0;
        last_trade_qty_ = 0;
        total_volume_ = 0;
        exchange_seq_ = 0;
        last_ts_ns_ = 0;
        in_batch_ = false;
        stale_ = false;
        update_count_ = 0;
        callback_count_ = 0;
    }

    template <typename OnBookFn>
    void apply_delta(const protocol::MarketDeltaEvent& evt, OnBookFn&& on_book) noexcept {
        instrument_id_ = evt.instrument_id;
        last_ts_ns_ = evt.header.ts_ns;
        stale_ = (evt.header.flags & protocol::FLAG_STALE) != 0;
        ++update_count_;

        const auto action = static_cast<protocol::MarketDeltaAction>(evt.action);
        const auto side = static_cast<protocol::Side>(evt.side);

        switch (action) {
            case protocol::MarketDeltaAction::CLEAR:
                bids_.fill(protocol::PriceQty{0, 0});
                asks_.fill(protocol::PriceQty{0, 0});
                bid_levels_ = 0;
                ask_levels_ = 0;
                break;

            case protocol::MarketDeltaAction::LEVEL_SET:
                if (evt.level_idx < kDepth) {
                    if (side == protocol::Side::BUY) {
                        bids_[evt.level_idx] = protocol::PriceQty{evt.price_ticks, evt.qty};
                        recompute_level_count(bids_, bid_levels_);
                    } else if (side == protocol::Side::SELL) {
                        asks_[evt.level_idx] = protocol::PriceQty{evt.price_ticks, evt.qty};
                        recompute_level_count(asks_, ask_levels_);
                    }
                }
                break;

            case protocol::MarketDeltaAction::ADD:
                apply_price_qty_delta(side, evt.price_ticks, evt.qty, /*is_modify=*/false);
                break;

            case protocol::MarketDeltaAction::MODIFY:
                apply_price_qty_delta(side, evt.price_ticks, evt.qty, /*is_modify=*/true);
                break;

            case protocol::MarketDeltaAction::DELETE:
                apply_price_qty_delete(side, evt.price_ticks, evt.qty);
                break;

            case protocol::MarketDeltaAction::TRADE:
                last_trade_price_ticks_ = evt.price_ticks;
                last_trade_qty_ = evt.qty;
                total_volume_ += evt.qty;
                break;

            case protocol::MarketDeltaAction::NONE:
                break;
        }

        maybe_notify(evt.header.flags, on_book);
    }

    template <typename OnBookFn>
    void apply_book5_snapshot(const protocol::MarketBook5Snapshot& snap,
                              OnBookFn&& on_book) noexcept {
        instrument_id_ = snap.instrument_id;
        exchange_seq_ = snap.exchange_seq;
        last_ts_ns_ = snap.header.ts_ns;
        stale_ = (snap.header.flags & protocol::FLAG_STALE) != 0;
        ++update_count_;

        bid_levels_ = std::min<uint8_t>(snap.bid_levels, static_cast<uint8_t>(kDepth));
        ask_levels_ = std::min<uint8_t>(snap.ask_levels, static_cast<uint8_t>(kDepth));

        for (std::size_t i = 0; i < kDepth; ++i) {
            const bool bid_valid =
                (i < bid_levels_) && ((snap.bid_valid_mask & (1U << i)) != 0);
            bids_[i] = bid_valid ? snap.bids[i] : protocol::PriceQty{0, 0};

            const bool ask_valid =
                (i < ask_levels_) && ((snap.ask_valid_mask & (1U << i)) != 0);
            asks_[i] = ask_valid ? snap.asks[i] : protocol::PriceQty{0, 0};
        }

        last_trade_price_ticks_ = snap.last_trade_price_ticks;
        last_trade_qty_ = snap.last_trade_qty;
        total_volume_ = snap.total_volume;

        maybe_notify(snap.header.flags, on_book);
    }

    [[nodiscard]] uint32_t instrument_id() const noexcept { return instrument_id_; }
    [[nodiscard]] uint8_t bid_levels() const noexcept { return bid_levels_; }
    [[nodiscard]] uint8_t ask_levels() const noexcept { return ask_levels_; }
    [[nodiscard]] const protocol::PriceQty& bid(std::size_t idx) const noexcept {
        return bids_[idx];
    }
    [[nodiscard]] const protocol::PriceQty& ask(std::size_t idx) const noexcept {
        return asks_[idx];
    }
    [[nodiscard]] int64_t best_bid_price() const noexcept {
        return bid_levels_ > 0 ? bids_[0].price_ticks : 0;
    }
    [[nodiscard]] int64_t best_bid_qty() const noexcept {
        return bid_levels_ > 0 ? bids_[0].qty : 0;
    }
    [[nodiscard]] int64_t best_ask_price() const noexcept {
        return ask_levels_ > 0 ? asks_[0].price_ticks : 0;
    }
    [[nodiscard]] int64_t best_ask_qty() const noexcept {
        return ask_levels_ > 0 ? asks_[0].qty : 0;
    }
    [[nodiscard]] int64_t last_trade_price() const noexcept { return last_trade_price_ticks_; }
    [[nodiscard]] int64_t last_trade_qty() const noexcept { return last_trade_qty_; }
    [[nodiscard]] int64_t total_volume() const noexcept { return total_volume_; }
    [[nodiscard]] uint64_t exchange_seq() const noexcept { return exchange_seq_; }
    [[nodiscard]] bool is_in_batch() const noexcept { return in_batch_; }
    [[nodiscard]] bool is_stale() const noexcept { return stale_; }
    [[nodiscard]] uint64_t update_count() const noexcept { return update_count_; }
    [[nodiscard]] uint64_t callback_count() const noexcept { return callback_count_; }

    // Checks bid descending and ask ascending invariants, and non-crossed when both sides valid.
    [[nodiscard]] bool is_consistent() const noexcept {
        for (std::size_t i = 1; i < bid_levels_; ++i) {
            if (bids_[i - 1].price_ticks <= bids_[i].price_ticks || bids_[i].qty <= 0) {
                return false;
            }
        }
        for (std::size_t i = 1; i < ask_levels_; ++i) {
            if (asks_[i - 1].price_ticks >= asks_[i].price_ticks || asks_[i].qty <= 0) {
                return false;
            }
        }
        if (bid_levels_ > 0 && ask_levels_ > 0) {
            if (bids_[0].price_ticks >= asks_[0].price_ticks) {
                return false;
            }
        }
        return true;
    }

    [[nodiscard]] uint64_t state_hash() const noexcept {
        uint64_t h = kFnv1aOffsetBasis;
        h = fnv1a_mix(h, instrument_id_);
        h = fnv1a_mix(h, (static_cast<uint64_t>(bid_levels_) << 8) | ask_levels_);
        h = fnv1a_mix(h, static_cast<uint64_t>(last_trade_price_ticks_));
        h = fnv1a_mix(h, static_cast<uint64_t>(last_trade_qty_));
        h = fnv1a_mix(h, static_cast<uint64_t>(total_volume_));
        h = fnv1a_mix(h, exchange_seq_);
        for (std::size_t i = 0; i < kDepth; ++i) {
            h = fnv1a_mix(h, static_cast<uint64_t>(bids_[i].price_ticks));
            h = fnv1a_mix(h, static_cast<uint64_t>(bids_[i].qty));
            h = fnv1a_mix(h, static_cast<uint64_t>(asks_[i].price_ticks));
            h = fnv1a_mix(h, static_cast<uint64_t>(asks_[i].qty));
        }
        return h;
    }

private:
    template <typename OnBookFn>
    void maybe_notify(uint16_t flags, OnBookFn&& on_book) noexcept {
        const bool batch_cont = (flags & protocol::FLAG_BATCH_CONT) != 0;
        const bool eop = (flags & protocol::FLAG_END_OF_PACKET) != 0;
        if (batch_cont && !eop) {
            in_batch_ = true;
            return;
        }
        if (eop && !batch_cont) {
            in_batch_ = false;
            ++callback_count_;
            on_book(*this);
        }
    }

    static void recompute_level_count(const std::array<protocol::PriceQty, kDepth>& levels,
                                      uint8_t& count) noexcept {
        uint8_t c = 0;
        for (std::size_t i = 0; i < kDepth; ++i) {
            if (levels[i].price_ticks > 0 && levels[i].qty > 0) {
                c = static_cast<uint8_t>(i + 1);
            }
        }
        count = c;
    }

    void apply_price_qty_delta(protocol::Side side, int64_t price, int64_t qty,
                               bool is_modify) noexcept {
        if (price <= 0 || qty <= 0) {
            return;
        }
        auto& levels = (side == protocol::Side::BUY) ? bids_ : asks_;
        uint8_t& count = (side == protocol::Side::BUY) ? bid_levels_ : ask_levels_;
        const bool is_bid = (side == protocol::Side::BUY);

        // Find existing price level.
        for (std::size_t i = 0; i < count; ++i) {
            if (levels[i].price_ticks == price) {
                levels[i].qty = is_modify ? qty : (levels[i].qty + qty);
                return;
            }
        }
        // Insert in sorted order (descending for bids, ascending for asks).
        std::size_t pos = count;
        for (std::size_t i = 0; i < count; ++i) {
            if (is_bid ? (price > levels[i].price_ticks) : (price < levels[i].price_ticks)) {
                pos = i;
                break;
            }
        }
        if (pos >= kDepth) {
            return;
        }
        const std::size_t new_count = std::min<std::size_t>(count + 1, kDepth);
        for (std::size_t i = new_count - 1; i > pos; --i) {
            levels[i] = levels[i - 1];
        }
        levels[pos] = protocol::PriceQty{price, qty};
        count = static_cast<uint8_t>(new_count);
    }

    void apply_price_qty_delete(protocol::Side side, int64_t price, int64_t qty) noexcept {
        auto& levels = (side == protocol::Side::BUY) ? bids_ : asks_;
        uint8_t& count = (side == protocol::Side::BUY) ? bid_levels_ : ask_levels_;
        for (std::size_t i = 0; i < count; ++i) {
            if (levels[i].price_ticks == price) {
                if (qty <= 0 || qty >= levels[i].qty) {
                    for (std::size_t j = i + 1; j < count; ++j) {
                        levels[j - 1] = levels[j];
                    }
                    levels[count - 1] = protocol::PriceQty{0, 0};
                    --count;
                } else {
                    levels[i].qty -= qty;
                }
                return;
            }
        }
    }

    uint32_t instrument_id_{0};
    std::array<protocol::PriceQty, kDepth> bids_{};
    std::array<protocol::PriceQty, kDepth> asks_{};
    uint8_t bid_levels_{0};
    uint8_t ask_levels_{0};
    int64_t last_trade_price_ticks_{0};
    int64_t last_trade_qty_{0};
    int64_t total_volume_{0};
    uint64_t exchange_seq_{0};
    uint64_t last_ts_ns_{0};
    bool in_batch_{false};
    bool stale_{false};
    uint64_t update_count_{0};
    uint64_t callback_count_{0};
};

}  // namespace llts::core
