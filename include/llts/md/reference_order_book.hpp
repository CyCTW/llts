#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <map>
#include <unordered_map>

#include "llts/core/book_view.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::md {

// Slow, textbook std::map + std::list + std::unordered_map Golden Reference Order Book.
// Used strictly for:
//   1. 10,000,000-event differential correctness verification against O(1) L3OrderBook.
//   2. Mechanical-sympathy performance baseline in bench_phase1.
class ReferenceOrderBook {
public:
    struct RefOrder {
        uint64_t order_id{0};
        protocol::Side side{protocol::Side::NONE};
        int64_t price_ticks{0};
        int64_t qty{0};
    };

    struct RefLevel {
        int64_t total_qty{0};
        std::list<RefOrder> fifo;
    };

    struct OrderLocator {
        protocol::Side side{protocol::Side::NONE};
        int64_t price_ticks{0};
        std::list<RefOrder>::iterator it{};
    };

    void clear(uint32_t instrument_id = 0) {
        instrument_id_ = instrument_id;
        bids_.clear();
        asks_.clear();
        index_.clear();
        last_trade_price_ticks_ = 0;
        last_trade_qty_ = 0;
        total_volume_ = 0;
    }

    bool add_order(uint64_t order_id, protocol::Side side, int64_t price_ticks, int64_t qty) {
        if (order_id == 0 || price_ticks <= 0 || qty <= 0 ||
            (side != protocol::Side::BUY && side != protocol::Side::SELL)) {
            return false;
        }
        if (index_.find(order_id) != index_.end()) {
            return false;
        }
        if (side == protocol::Side::BUY) {
            auto& lv = bids_[price_ticks];
            lv.fifo.push_back(RefOrder{order_id, side, price_ticks, qty});
            lv.total_qty += qty;
            auto it = std::prev(lv.fifo.end());
            index_.emplace(order_id, OrderLocator{side, price_ticks, it});
        } else {
            auto& lv = asks_[price_ticks];
            lv.fifo.push_back(RefOrder{order_id, side, price_ticks, qty});
            lv.total_qty += qty;
            auto it = std::prev(lv.fifo.end());
            index_.emplace(order_id, OrderLocator{side, price_ticks, it});
        }
        return true;
    }

    bool execute_order(uint64_t order_id, int64_t executed_qty, int64_t exec_price_ticks = 0) {
        if (order_id == 0 || executed_qty <= 0) {
            return false;
        }
        auto map_it = index_.find(order_id);
        if (map_it == index_.end()) {
            return false;
        }
        const int64_t ord_qty = map_it->second.it->qty;
        const int64_t ord_px = map_it->second.price_ticks;
        const int64_t applied = (executed_qty < ord_qty) ? executed_qty : ord_qty;
        last_trade_price_ticks_ = (exec_price_ticks > 0) ? exec_price_ticks : ord_px;
        last_trade_qty_ = applied;
        total_volume_ += applied;
        return reduce_by_it(map_it, applied);
    }

    void record_non_book_trade(int64_t price_ticks, int64_t qty) {
        if (qty <= 0) {
            return;
        }
        last_trade_price_ticks_ = price_ticks;
        last_trade_qty_ = qty;
        total_volume_ += qty;
    }

    bool reduce_order(uint64_t order_id, int64_t canceled_qty) {
        if (order_id == 0 || canceled_qty <= 0) {
            return false;
        }
        auto map_it = index_.find(order_id);
        if (map_it == index_.end()) {
            return false;
        }
        const int64_t ord_qty = map_it->second.it->qty;
        const int64_t applied = (canceled_qty < ord_qty) ? canceled_qty : ord_qty;
        return reduce_by_it(map_it, applied);
    }

    bool delete_order(uint64_t order_id) {
        if (order_id == 0) {
            return false;
        }
        auto map_it = index_.find(order_id);
        if (map_it == index_.end()) {
            return false;
        }
        const int64_t ord_qty = map_it->second.it->qty;
        return reduce_by_it(map_it, ord_qty);
    }

    bool replace_order(uint64_t orig_order_id, uint64_t new_order_id,
                       int64_t new_price_ticks, int64_t new_qty) {
        if (orig_order_id == 0) {
            return false;
        }
        auto map_it = index_.find(orig_order_id);
        if (map_it == index_.end()) {
            return false;
        }
        const protocol::Side side = map_it->second.side;
        const int64_t old_px = map_it->second.price_ticks;
        const int64_t old_qty = map_it->second.it->qty;

        if (new_qty <= 0 || new_price_ticks <= 0 || new_order_id == 0) {
            return reduce_by_it(map_it, old_qty);
        }
        if (orig_order_id == new_order_id && old_px == new_price_ticks && new_qty <= old_qty) {
            const int64_t diff = old_qty - new_qty;
            return (diff == 0) ? true : reduce_by_it(map_it, diff);
        }
        (void)reduce_by_it(map_it, old_qty);
        return add_order(new_order_id, side, new_price_ticks, new_qty);
    }

    [[nodiscard]] protocol::PriceQty best_bid() const noexcept {
        if (bids_.empty()) {
            return protocol::PriceQty{0, 0};
        }
        const auto& kv = *bids_.begin();
        return protocol::PriceQty{kv.first, kv.second.total_qty};
    }

    [[nodiscard]] protocol::PriceQty best_ask() const noexcept {
        if (asks_.empty()) {
            return protocol::PriceQty{0, 0};
        }
        const auto& kv = *asks_.begin();
        return protocol::PriceQty{kv.first, kv.second.total_qty};
    }

    template <std::size_t N = 5>
    void extract_top_levels(std::array<protocol::PriceQty, N>& bids_out, uint8_t& bid_cnt_out,
                            std::array<protocol::PriceQty, N>& asks_out,
                            uint8_t& ask_cnt_out) const noexcept {
        bids_out.fill(protocol::PriceQty{0, 0});
        asks_out.fill(protocol::PriceQty{0, 0});
        uint8_t b = 0;
        for (const auto& [px, lv] : bids_) {
            if (b >= N) {
                break;
            }
            bids_out[b++] = protocol::PriceQty{px, lv.total_qty};
        }
        bid_cnt_out = b;

        uint8_t a = 0;
        for (const auto& [px, lv] : asks_) {
            if (a >= N) {
                break;
            }
            asks_out[a++] = protocol::PriceQty{px, lv.total_qty};
        }
        ask_cnt_out = a;
    }

    [[nodiscard]] uint64_t top5_hash() const noexcept {
        std::array<protocol::PriceQty, 5> bids{};
        std::array<protocol::PriceQty, 5> asks{};
        uint8_t bl = 0;
        uint8_t al = 0;
        extract_top_levels<5>(bids, bl, asks, al);

        uint64_t h = core::kFnv1aOffsetBasis;
        h = core::fnv1a_mix(h, (static_cast<uint64_t>(bl) << 8) | al);
        h = core::fnv1a_mix(h, index_.size());
        h = core::fnv1a_mix(h, static_cast<uint64_t>(last_trade_price_ticks_));
        h = core::fnv1a_mix(h, static_cast<uint64_t>(last_trade_qty_));
        h = core::fnv1a_mix(h, static_cast<uint64_t>(total_volume_));
        for (std::size_t i = 0; i < 5; ++i) {
            h = core::fnv1a_mix(h, static_cast<uint64_t>(bids[i].price_ticks));
            h = core::fnv1a_mix(h, static_cast<uint64_t>(bids[i].qty));
            h = core::fnv1a_mix(h, static_cast<uint64_t>(asks[i].price_ticks));
            h = core::fnv1a_mix(h, static_cast<uint64_t>(asks[i].qty));
        }
        return h;
    }

    [[nodiscard]] std::size_t order_count() const noexcept { return index_.size(); }
    [[nodiscard]] int64_t last_trade_price() const noexcept { return last_trade_price_ticks_; }
    [[nodiscard]] int64_t last_trade_qty() const noexcept { return last_trade_qty_; }
    [[nodiscard]] int64_t total_volume() const noexcept { return total_volume_; }

private:
    bool reduce_by_it(std::unordered_map<uint64_t, OrderLocator>::iterator map_it,
                      int64_t applied) {
        const protocol::Side side = map_it->second.side;
        const int64_t px = map_it->second.price_ticks;
        auto ord_it = map_it->second.it;
        const bool remove = (applied >= ord_it->qty);

        if (side == protocol::Side::BUY) {
            auto lv_it = bids_.find(px);
            if (lv_it == bids_.end()) {
                return false;
            }
            lv_it->second.total_qty -= applied;
            if (remove) {
                lv_it->second.fifo.erase(ord_it);
                if (lv_it->second.fifo.empty()) {
                    bids_.erase(lv_it);
                }
            } else {
                ord_it->qty -= applied;
                return true;
            }
        } else {
            auto lv_it = asks_.find(px);
            if (lv_it == asks_.end()) {
                return false;
            }
            lv_it->second.total_qty -= applied;
            if (remove) {
                lv_it->second.fifo.erase(ord_it);
                if (lv_it->second.fifo.empty()) {
                    asks_.erase(lv_it);
                }
            } else {
                ord_it->qty -= applied;
                return true;
            }
        }
        index_.erase(map_it);
        return true;
    }

    uint32_t instrument_id_{0};
    std::map<int64_t, RefLevel, std::greater<int64_t>> bids_;
    std::map<int64_t, RefLevel> asks_;
    std::unordered_map<uint64_t, OrderLocator> index_;
    int64_t last_trade_price_ticks_{0};
    int64_t last_trade_qty_{0};
    int64_t total_volume_{0};
};

}  // namespace llts::md
