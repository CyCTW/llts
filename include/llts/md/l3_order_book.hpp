#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>

#include "llts/common/platform.hpp"
#include "llts/core/book_view.hpp"
#include "llts/memory/slab_pool.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::md {

struct TopOfBook {
    int64_t bid_price{0};
    int64_t bid_qty{0};
    int64_t ask_price{0};
    int64_t ask_qty{0};
    uint32_t bid_order_count{0};
    uint32_t ask_order_count{0};

    [[nodiscard]] bool has_bid() const noexcept { return bid_qty > 0; }
    [[nodiscard]] bool has_ask() const noexcept { return ask_qty > 0; }
    [[nodiscard]] bool has_both() const noexcept { return has_bid() && has_ask(); }

    [[nodiscard]] int64_t mid_price_ticks() const noexcept {
        if (!has_both()) {
            return has_bid() ? bid_price : ask_price;
        }
        return bid_price + (ask_price - bid_price) / 2;
    }

    [[nodiscard]] int64_t spread_ticks() const noexcept {
        return has_both() ? (ask_price - bid_price) : 0;
    }

    // Pure integer fixed-point Microprice = (bid_px * ask_qty + ask_px * bid_qty) / (bid_qty + ask_qty)
    [[nodiscard]] int64_t microprice_ticks() const noexcept {
        if (!has_both()) {
            return mid_price_ticks();
        }
        const __int128 num = static_cast<__int128>(bid_price) * static_cast<__int128>(ask_qty) +
                             static_cast<__int128>(ask_price) * static_cast<__int128>(bid_qty);
        const __int128 den = static_cast<__int128>(bid_qty) + static_cast<__int128>(ask_qty);
        return static_cast<int64_t>(num / den);
    }

    // Order Book Imbalance in basis points [-10000, +10000]:
    //   +10000 = 100% bid heavy, -10000 = 100% ask heavy.
    [[nodiscard]] int64_t imbalance_bps() const noexcept {
        const int64_t total = bid_qty + ask_qty;
        if (total <= 0) {
            return 0;
        }
        const __int128 num = static_cast<__int128>(bid_qty - ask_qty) * 10'000;
        return static_cast<int64_t>(num / static_cast<__int128>(total));
    }
};

// Fixed-size multi-level order-book depth snapshot (zero allocation, flat POD).
// Populated on demand by L3OrderBook::top_depth<N>() for strategies that implement the optional
// HasBookDepthHook (on_book_depth).
template <std::size_t N = 5>
struct BookDepth {
    TopOfBook tob{};
    std::array<protocol::PriceQty, N> bids{};
    std::array<protocol::PriceQty, N> asks{};
    uint8_t bid_levels{0};
    uint8_t ask_levels{0};

    [[nodiscard]] int64_t bid_depth_qty(std::size_t max_levels = N) const noexcept {
        const std::size_t lim = max_levels < bid_levels ? max_levels : bid_levels;
        int64_t sum = 0;
        for (std::size_t i = 0; i < lim; ++i) {
            sum += bids[i].qty;
        }
        return sum;
    }

    [[nodiscard]] int64_t ask_depth_qty(std::size_t max_levels = N) const noexcept {
        const std::size_t lim = max_levels < ask_levels ? max_levels : ask_levels;
        int64_t sum = 0;
        for (std::size_t i = 0; i < lim; ++i) {
            sum += asks[i].qty;
        }
        return sum;
    }

    // Multi-level order-book imbalance across up to `max_levels` levels in bps [-10000, +10000].
    [[nodiscard]] int64_t depth_imbalance_bps(std::size_t max_levels = N) const noexcept {
        const int64_t bq = bid_depth_qty(max_levels);
        const int64_t aq = ask_depth_qty(max_levels);
        const int64_t total = bq + aq;
        if (total <= 0) {
            return 0;
        }
        const __int128 num = static_cast<__int128>(bq - aq) * 10'000;
        return static_cast<int64_t>(num / static_cast<__int128>(total));
    }

    // Integer VWAP (in ticks) to sweep `qty` shares on the contra side across the visible levels.
    // Returns 0 if visible depth is insufficient to fill `qty` completely (or qty <= 0).
    [[nodiscard]] int64_t sweep_vwap_ticks(protocol::Side taker_side, int64_t qty) const noexcept {
        if (qty <= 0) {
            return 0;
        }
        const bool buy = taker_side == protocol::Side::BUY;
        const auto& levels = buy ? asks : bids;
        const std::size_t n = buy ? ask_levels : bid_levels;
        int64_t rem = qty;
        __int128 notional = 0;
        for (std::size_t i = 0; i < n && rem > 0; ++i) {
            const int64_t take = rem < levels[i].qty ? rem : levels[i].qty;
            if (take > 0) {
                notional += static_cast<__int128>(levels[i].price_ticks) * static_cast<__int128>(take);
                rem -= take;
            }
        }
        return rem == 0 ? static_cast<int64_t>(notional / static_cast<__int128>(qty)) : 0;
    }
};

// O(1) 100% Pre-allocated L3 Order Book:
//   1. Open-addressed hash table with backward-shift deletion (0 tombstones, O(1) lookup/erase)
//      mapping uint64_t order_id -> SlabObjectPool::Handle.
//   2. Intrusive doubly-linked FIFO queue per price level using SlabObjectPool nodes.
//   3. Contiguous Price Ladder + 2-level 64-bit Hierarchical Bitmap (4096 ticks = 64 x 64)
//      for O(1) Best Bid / Best Ask in ~4 CPU instructions via std::countl_zero / std::countr_zero.
//   4. Zero-allocation overflow price-level array + automatic re-anchoring when book drifts.
//   5. All storage is bounded. An order that does not fit is left out, and from then on the book is
//      incomplete(): its best price may be wrong. It stays so until clear(), because later
//      executions and cancels of the missing order cannot be told from the feed alone.
template <std::size_t MaxOrders = 65536,
          std::size_t HashCapacity = 131072,
          std::size_t LadderTicks = 4096,
          std::size_t MaxOverflowLevels = 256>
class L3OrderBook {
    static_assert(is_power_of_two(MaxOrders), "MaxOrders must be a power of 2");
    static_assert(is_power_of_two(HashCapacity), "HashCapacity must be a power of 2");
    static_assert(HashCapacity >= MaxOrders * 2, "HashCapacity should be >= 2 * MaxOrders");
    static_assert(LadderTicks == 4096, "2-level 64-bit bitmap covers exactly 64 * 64 = 4096 ticks");

public:
    static constexpr uint32_t kInvalidIdx = std::numeric_limits<uint32_t>::max();
    static constexpr uint32_t kOverflowMarker = 0x80000000U;
    static constexpr std::size_t kHashMask = HashCapacity - 1;
    static constexpr unsigned kHashShift =
        64U - static_cast<unsigned>(std::countr_zero(HashCapacity));

    struct OrderNode {
        uint64_t order_id{0};
        int64_t price_ticks{0};
        int64_t qty{0};
        uint64_t prev_raw{0};
        uint64_t next_raw{0};
        uint32_t level_idx{kInvalidIdx};
        protocol::Side side{protocol::Side::NONE};
    };

    using Pool = memory::SlabObjectPool<OrderNode, MaxOrders>;
    using Handle = typename Pool::Handle;

    struct PriceLevel {
        Handle head{};
        Handle tail{};
        int64_t price_ticks{0};
        int64_t total_qty{0};
        uint32_t order_count{0};
    };

    L3OrderBook() noexcept { clear(0, 1); }

    L3OrderBook(const L3OrderBook&) = delete;
    L3OrderBook& operator=(const L3OrderBook&) = delete;

    void clear(uint32_t instrument_id = 0, int64_t tick_size = 1) noexcept {
        instrument_id_ = instrument_id;
        tick_size_ = (tick_size > 0) ? tick_size : 1;
        anchor_price_ = 0;
        anchored_ = false;
        pool_.clear();
        hash_table_.fill(HashSlot{});
        bid_ladder_.reset();
        ask_ladder_.reset();
        bid_overflow_count_ = 0;
        ask_overflow_count_ = 0;
        last_trade_price_ticks_ = 0;
        last_trade_qty_ = 0;
        total_volume_ = 0;
        total_orders_ = 0;
        reanchor_count_ = 0;
        incomplete_ = false;
    }

    void set_anchor(int64_t center_price_ticks) noexcept {
        anchor_price_ =
            center_price_ticks - static_cast<int64_t>(LadderTicks / 2U) * tick_size_;
        anchored_ = true;
    }

    // Zero-allocation in-place re-anchoring around a new center price, preserving exact FIFO order.
    // The move is all or nothing: false (and an untouched book) if one side would have more levels
    // outside the new window than its overflow array holds.
    bool reanchor(int64_t new_center_price) noexcept {
        const int64_t new_anchor =
            new_center_price - static_cast<int64_t>(LadderTicks / 2U) * tick_size_;
        if (anchored_ && new_anchor == anchor_price_) {
            return true;
        }
        if (levels_outside(bid_ladder_, bid_overflow_, bid_overflow_count_, new_anchor) > MaxOverflowLevels ||
            levels_outside(ask_ladder_, ask_overflow_, ask_overflow_count_, new_anchor) > MaxOverflowLevels) {
            return false;
        }

        // Snapshot all active levels (both sides) into stack-bounded scratch arrays?
        // To avoid large stack frames, relocate side-by-side via a small temporary list of
        // active PriceLevels? Wait: we only ever have at most MaxOrders active levels,
        // and typically < 4096. Even better: re-map levels directly using a member scratch buffer
        // or swap levels in-place! Let's check: shifting a ladder in-place by `shift_ticks`:
        const int64_t old_anchor = anchor_price_;
        anchor_price_ = new_anchor;
        anchored_ = true;
        ++reanchor_count_;

        auto relocate_side = [&](SideLadder& ladder,
                                 std::array<PriceLevel, MaxOverflowLevels>& ov_arr,
                                 std::size_t& ov_cnt,
                                 bool is_bid) noexcept {
            // 1. Collect all active PriceLevels from overflow + ladder into scratch_levels_.
            std::size_t saved_cnt = 0;
            for (std::size_t i = 0; i < ov_cnt; ++i) {
                scratch_levels_[saved_cnt++] = ov_arr[i];
                ov_arr[i] = PriceLevel{};
            }
            ov_cnt = 0;

            uint64_t l1 = ladder.l1_mask;
            while (l1 != 0) {
                const uint32_t w = static_cast<uint32_t>(std::countr_zero(l1));
                uint64_t l2 = ladder.l2_masks[w];
                while (l2 != 0) {
                    const uint32_t b = static_cast<uint32_t>(std::countr_zero(l2));
                    const uint32_t idx = (w << 6) | b;
                    scratch_levels_[saved_cnt++] = ladder.levels[idx];
                    ladder.levels[idx] = PriceLevel{};
                    l2 &= (l2 - 1ULL);
                }
                ladder.l2_masks[w] = 0;
                l1 &= (l1 - 1ULL);
            }
            ladder.l1_mask = 0;
            (void)old_anchor;

            // 2. Re-place each saved level into the new ladder or sorted overflow array.
            for (std::size_t i = 0; i < saved_cnt; ++i) {
                PriceLevel lv = scratch_levels_[i];
                uint32_t new_idx = 0;
                if (price_to_ladder_idx(lv.price_ticks, new_idx)) {
                    ladder.levels[new_idx] = lv;
                    ladder.set_bit(new_idx);
                    Handle cur = lv.head;
                    while (!cur.is_null()) {
                        OrderNode* n = pool_.get(cur);
                        if (n == nullptr) {
                            break;
                        }
                        n->level_idx = new_idx;
                        cur = Handle::from_raw(n->next_raw);
                    }
                } else {  // always fits: checked above
                    std::size_t pos = ov_cnt;
                    for (std::size_t k = 0; k < ov_cnt; ++k) {
                        if (is_bid ? (lv.price_ticks > ov_arr[k].price_ticks)
                                   : (lv.price_ticks < ov_arr[k].price_ticks)) {
                            pos = k;
                            break;
                        }
                    }
                    for (std::size_t k = ov_cnt; k > pos; --k) {
                        ov_arr[k] = ov_arr[k - 1U];
                    }
                    ov_arr[pos] = lv;
                    ++ov_cnt;
                    Handle cur = lv.head;
                    while (!cur.is_null()) {
                        OrderNode* n = pool_.get(cur);
                        if (n == nullptr) {
                            break;
                        }
                        n->level_idx = kOverflowMarker;
                        cur = Handle::from_raw(n->next_raw);
                    }
                }
            }
        };

        relocate_side(bid_ladder_, bid_overflow_, bid_overflow_count_, true);
        relocate_side(ask_ladder_, ask_overflow_, ask_overflow_count_, false);
        return true;
    }

    // Add a new L3 resting order (FIFO tail insertion at its price level). false: invalid or known
    // order (the book is unchanged and right), or no room for it (the book is now incomplete()).
    [[nodiscard]] bool add_order(uint64_t order_id, protocol::Side side,
                                 int64_t price_ticks, int64_t qty) noexcept {
        if (LLTS_UNLIKELY(order_id == 0 || price_ticks <= 0 || qty <= 0 ||
                          (side != protocol::Side::BUY && side != protocol::Side::SELL))) {
            return false;
        }
        if (LLTS_UNLIKELY(!find_handle(order_id).is_null())) {
            return false;  // Duplicate order_id
        }
        if (LLTS_UNLIKELY(!anchored_ || total_orders_ == 0)) {
            set_anchor(price_ticks);
        }

        const Handle h = pool_.allocate(OrderNode{
            .order_id = order_id,
            .price_ticks = price_ticks,
            .qty = qty,
            .prev_raw = Handle{}.raw(),
            .next_raw = Handle{}.raw(),
            .level_idx = kInvalidIdx,
            .side = side,
        });
        if (LLTS_UNLIKELY(h.is_null())) {
            return does_not_fit();
        }

        if (LLTS_UNLIKELY(!insert_handle(order_id, h))) {
            (void)pool_.deallocate(h);
            return does_not_fit();
        }

        if (LLTS_UNLIKELY(!attach_to_level(h, side, price_ticks, qty))) {
            erase_handle(order_id);
            (void)pool_.deallocate(h);
            return does_not_fit();
        }
        ++total_orders_;
        return true;
    }

    // On-book execution: deducts executed_qty from resting order; removes node & clears
    // bitmap bit automatically if remaining qty hits 0. Also updates trade stats.
    [[nodiscard]] bool execute_order(uint64_t order_id, int64_t executed_qty,
                                     int64_t exec_price_ticks = 0) noexcept {
        if (LLTS_UNLIKELY(order_id == 0 || executed_qty <= 0)) {
            return false;
        }
        const Handle h = find_handle(order_id);
        if (LLTS_UNLIKELY(h.is_null())) {
            return false;
        }
        OrderNode* node = pool_.get(h);
        if (LLTS_UNLIKELY(node == nullptr)) {
            return false;
        }

        const int64_t applied = (executed_qty < node->qty) ? executed_qty : node->qty;
        last_trade_price_ticks_ = (exec_price_ticks > 0) ? exec_price_ticks : node->price_ticks;
        last_trade_qty_ = applied;
        total_volume_ += applied;

        return reduce_node_qty(h, node, applied);
    }

    // Non-Book Trade Print (ITCH 'P' / hidden/off-book trade):
    // Updates last trade price/qty and total volume ONLY; NEVER deducts resting book qty!
    void record_non_book_trade(int64_t price_ticks, int64_t qty) noexcept {
        if (qty <= 0) {
            return;
        }
        last_trade_price_ticks_ = price_ticks;
        last_trade_qty_ = qty;
        total_volume_ += qty;
    }

    // Partial cancel / reduce resting order quantity (preserves FIFO priority if qty remains > 0).
    [[nodiscard]] bool reduce_order(uint64_t order_id, int64_t canceled_qty) noexcept {
        if (LLTS_UNLIKELY(order_id == 0 || canceled_qty <= 0)) {
            return false;
        }
        const Handle h = find_handle(order_id);
        if (LLTS_UNLIKELY(h.is_null())) {
            return false;
        }
        OrderNode* node = pool_.get(h);
        if (LLTS_UNLIKELY(node == nullptr)) {
            return false;
        }
        const int64_t applied = (canceled_qty < node->qty) ? canceled_qty : node->qty;
        return reduce_node_qty(h, node, applied);
    }

    // Full delete of resting order.
    [[nodiscard]] bool delete_order(uint64_t order_id) noexcept {
        if (LLTS_UNLIKELY(order_id == 0)) {
            return false;
        }
        const Handle h = find_handle(order_id);
        if (LLTS_UNLIKELY(h.is_null())) {
            return false;
        }
        OrderNode* node = pool_.get(h);
        if (LLTS_UNLIKELY(node == nullptr)) {
            return false;
        }
        return reduce_node_qty(h, node, node->qty);
    }

    // Order Replace (ITCH 'U'): replaces orig_order_id with new_order_id, new_price_ticks, new_qty.
    // Preserves side from original order. If new_qty <= 0, deletes original order.
    [[nodiscard]] bool replace_order(uint64_t orig_order_id, uint64_t new_order_id,
                                     int64_t new_price_ticks, int64_t new_qty) noexcept {
        if (LLTS_UNLIKELY(orig_order_id == 0)) {
            return false;
        }
        const Handle h = find_handle(orig_order_id);
        if (LLTS_UNLIKELY(h.is_null())) {
            return false;
        }
        OrderNode* node = pool_.get(h);
        if (LLTS_UNLIKELY(node == nullptr)) {
            return false;
        }
        const protocol::Side side = node->side;
        if (new_qty <= 0 || new_price_ticks <= 0 || new_order_id == 0) {
            return reduce_node_qty(h, node, node->qty);
        }

        // Fast path: same order_id, same price, qty decrease -> keep FIFO priority in place!
        if (orig_order_id == new_order_id && node->price_ticks == new_price_ticks &&
            new_qty <= node->qty) {
            const int64_t diff = node->qty - new_qty;
            if (diff == 0) {
                return true;
            }
            return reduce_node_qty(h, node, diff);
        }

        // Standard ITCH Replace: remove old order and insert new order at tail of target price level.
        (void)reduce_node_qty(h, node, node->qty);
        return add_order(new_order_id, side, new_price_ticks, new_qty);
    }

    // Apply canonical MarketDeltaEvent directly into L3OrderBook.
    void apply_delta(const protocol::MarketDeltaEvent& evt) noexcept {
        const auto action = static_cast<protocol::MarketDeltaAction>(evt.action);
        const auto side = static_cast<protocol::Side>(evt.side);
        switch (action) {
            case protocol::MarketDeltaAction::ADD:
                (void)add_order(evt.order_ref, side, evt.price_ticks, evt.qty);
                break;
            case protocol::MarketDeltaAction::DELETE:
                if (evt.qty <= 0) {
                    (void)delete_order(evt.order_ref);
                } else {
                    (void)reduce_order(evt.order_ref, evt.qty);
                }
                break;
            case protocol::MarketDeltaAction::MODIFY: {
                // If order exists, replace in-place; otherwise treat as add (pair with prior delete).
                if (!find_handle(evt.order_ref).is_null()) {
                    (void)replace_order(evt.order_ref, evt.order_ref, evt.price_ticks, evt.qty);
                } else if (side != protocol::Side::NONE) {
                    (void)add_order(evt.order_ref, side, evt.price_ticks, evt.qty);
                }
                break;
            }
            case protocol::MarketDeltaAction::TRADE:
                if (evt.order_ref != 0) {
                    (void)execute_order(evt.order_ref, evt.qty, evt.price_ticks);
                } else {
                    record_non_book_trade(evt.price_ticks, evt.qty);
                }
                break;
            case protocol::MarketDeltaAction::CLEAR:
                clear(evt.instrument_id, tick_size_);
                break;
            case protocol::MarketDeltaAction::LEVEL_SET:
            case protocol::MarketDeltaAction::NONE:
                break;
        }
    }

    // O(1) Best Bid via 2-level 64-bit hierarchical bitmap (merged with overflow if present).
    [[nodiscard]] protocol::PriceQty best_bid(uint32_t* out_count = nullptr) const noexcept {
        protocol::PriceQty res{0, 0};
        uint32_t cnt = 0;

        const uint32_t idx = bid_ladder_.highest_set();
        if (idx != kInvalidIdx) {
            const PriceLevel& lv = bid_ladder_.levels[idx];
            res = protocol::PriceQty{lv.price_ticks, lv.total_qty};
            cnt = lv.order_count;
        }
        if (LLTS_UNLIKELY(bid_overflow_count_ > 0)) {
            const PriceLevel& ov = bid_overflow_[0];  // Descending sorted
            if (res.qty == 0 || ov.price_ticks > res.price_ticks) {
                res = protocol::PriceQty{ov.price_ticks, ov.total_qty};
                cnt = ov.order_count;
            }
        }
        if (out_count != nullptr) {
            *out_count = cnt;
        }
        return res;
    }

    // O(1) Best Ask via 2-level 64-bit hierarchical bitmap (merged with overflow if present).
    [[nodiscard]] protocol::PriceQty best_ask(uint32_t* out_count = nullptr) const noexcept {
        protocol::PriceQty res{0, 0};
        uint32_t cnt = 0;

        const uint32_t idx = ask_ladder_.lowest_set();
        if (idx != kInvalidIdx) {
            const PriceLevel& lv = ask_ladder_.levels[idx];
            res = protocol::PriceQty{lv.price_ticks, lv.total_qty};
            cnt = lv.order_count;
        }
        if (LLTS_UNLIKELY(ask_overflow_count_ > 0)) {
            const PriceLevel& ov = ask_overflow_[0];  // Ascending sorted
            if (res.qty == 0 || ov.price_ticks < res.price_ticks) {
                res = protocol::PriceQty{ov.price_ticks, ov.total_qty};
                cnt = ov.order_count;
            }
        }
        if (out_count != nullptr) {
            *out_count = cnt;
        }
        return res;
    }

    [[nodiscard]] TopOfBook top_of_book() const noexcept {
        uint32_t bc = 0;
        uint32_t ac = 0;
        const auto b = best_bid(&bc);
        const auto a = best_ask(&ac);
        return TopOfBook{
            .bid_price = b.price_ticks,
            .bid_qty = b.qty,
            .ask_price = a.price_ticks,
            .ask_qty = a.qty,
            .bid_order_count = bc,
            .ask_order_count = ac,
        };
    }

    // Extract Top-N Bid levels (descending) and Top-N Ask levels (ascending).
    template <std::size_t N = 5>
    void extract_top_levels(std::array<protocol::PriceQty, N>& bids_out, uint8_t& bid_cnt_out,
                            std::array<protocol::PriceQty, N>& asks_out,
                            uint8_t& ask_cnt_out) const noexcept {
        bids_out.fill(protocol::PriceQty{0, 0});
        asks_out.fill(protocol::PriceQty{0, 0});

        // Merge bitmap ladder bids + overflow bids (descending).
        uint32_t b_idx = bid_ladder_.highest_set();
        std::size_t b_ov = 0;
        uint8_t b_out = 0;
        while (b_out < N && (b_idx != kInvalidIdx || b_ov < bid_overflow_count_)) {
            const bool take_ladder =
                (b_idx != kInvalidIdx) &&
                (b_ov >= bid_overflow_count_ ||
                 bid_ladder_.levels[b_idx].price_ticks > bid_overflow_[b_ov].price_ticks);
            if (take_ladder) {
                const auto& lv = bid_ladder_.levels[b_idx];
                bids_out[b_out++] = protocol::PriceQty{lv.price_ticks, lv.total_qty};
                b_idx = bid_ladder_.prev_set(b_idx);
            } else {
                const auto& lv = bid_overflow_[b_ov++];
                bids_out[b_out++] = protocol::PriceQty{lv.price_ticks, lv.total_qty};
            }
        }
        bid_cnt_out = b_out;

        // Merge bitmap ladder asks + overflow asks (ascending).
        uint32_t a_idx = ask_ladder_.lowest_set();
        std::size_t a_ov = 0;
        uint8_t a_out = 0;
        while (a_out < N && (a_idx != kInvalidIdx || a_ov < ask_overflow_count_)) {
            const bool take_ladder =
                (a_idx != kInvalidIdx) &&
                (a_ov >= ask_overflow_count_ ||
                 ask_ladder_.levels[a_idx].price_ticks < ask_overflow_[a_ov].price_ticks);
            if (take_ladder) {
                const auto& lv = ask_ladder_.levels[a_idx];
                asks_out[a_out++] = protocol::PriceQty{lv.price_ticks, lv.total_qty};
                a_idx = ask_ladder_.next_set(a_idx);
            } else {
                const auto& lv = ask_overflow_[a_ov++];
                asks_out[a_out++] = protocol::PriceQty{lv.price_ticks, lv.total_qty};
            }
        }
        ask_cnt_out = a_out;
    }

    // Extract Top-N Bid levels (descending) and Top-N Ask levels (ascending) into a BookDepth<N>.
    template <std::size_t N = 5>
    [[nodiscard]] BookDepth<N> top_depth() const noexcept {
        BookDepth<N> d{};
        d.tob = top_of_book();
        extract_top_levels<N>(d.bids, d.bid_levels, d.asks, d.ask_levels);
        return d;
    }

    // Convert current L3 state into a canonical 256B MarketBook5Snapshot.
    [[nodiscard]] protocol::MarketBook5Snapshot to_book5_snapshot(
        uint64_t seq, uint64_t ts_ns, uint16_t src_id = 0,
        uint16_t flags = protocol::FLAG_END_OF_PACKET) const noexcept {
        protocol::MarketBook5Snapshot snap{};
        snap.header = protocol::make_header<protocol::MarketBook5Snapshot>(seq, ts_ns, src_id, flags);
        snap.instrument_id = instrument_id_;
        snap.exchange_seq = seq;
        snap.exchange_ts_ns = ts_ns;
        snap.last_trade_price_ticks = last_trade_price_ticks_;
        snap.last_trade_qty = last_trade_qty_;
        snap.total_volume = total_volume_;

        std::array<protocol::PriceQty, 5> bids{};
        std::array<protocol::PriceQty, 5> asks{};
        uint8_t bl = 0;
        uint8_t al = 0;
        extract_top_levels<5>(bids, bl, asks, al);
        snap.bid_levels = bl;
        snap.ask_levels = al;
        snap.bid_valid_mask = static_cast<uint8_t>((1U << bl) - 1U);
        snap.ask_valid_mask = static_cast<uint8_t>((1U << al) - 1U);
        for (std::size_t i = 0; i < 5; ++i) {
            snap.bids[i] = bids[i];
            snap.asks[i] = asks[i];
        }
        return snap;
    }

    // Export unified Phase 0 BookView.
    void populate_book_view(core::BookView& view, uint64_t seq = 0,
                            uint64_t ts_ns = 0) const noexcept {
        const auto snap = to_book5_snapshot(seq, ts_ns, 0, protocol::FLAG_END_OF_PACKET);
        view.apply_book5_snapshot(snap, [](const core::BookView&) noexcept {});
    }

    // Deterministic FNV-1a hash of Top-5 bids/asks + trade stats (matches ReferenceOrderBook).
    [[nodiscard]] uint64_t top5_hash() const noexcept {
        std::array<protocol::PriceQty, 5> bids{};
        std::array<protocol::PriceQty, 5> asks{};
        uint8_t bl = 0;
        uint8_t al = 0;
        extract_top_levels<5>(bids, bl, asks, al);

        uint64_t h = core::kFnv1aOffsetBasis;
        h = core::fnv1a_mix(h, (static_cast<uint64_t>(bl) << 8) | al);
        h = core::fnv1a_mix(h, total_orders_);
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

    // Restore trade statistics directly (used during L3 Snapshot gap recovery).
    void restore_trade_stats(int64_t last_trade_price_ticks, int64_t last_trade_qty,
                             int64_t total_volume) noexcept {
        last_trade_price_ticks_ = last_trade_price_ticks;
        last_trade_qty_ = last_trade_qty;
        total_volume_ = total_volume;
    }

    // Lookup order node (read-only).
    // Phase 4: software prefetch of the hash bucket an order id maps to (read intent, keep in
    // all cache levels). Pure hint: no architectural state change.
    LLTS_FORCE_INLINE void prefetch_order(uint64_t order_id) const noexcept {
        __builtin_prefetch(&hash_table_[hash_order_id(order_id)], 0, 3);
    }

    [[nodiscard]] const OrderNode* find_order(uint64_t order_id) const noexcept {
        const Handle h = find_handle(order_id);
        return h.is_null() ? nullptr : pool_.get(h);
    }

    [[nodiscard]] uint32_t instrument_id() const noexcept { return instrument_id_; }
    [[nodiscard]] int64_t tick_size() const noexcept { return tick_size_; }
    [[nodiscard]] int64_t anchor_price() const noexcept { return anchor_price_; }
    [[nodiscard]] std::size_t order_count() const noexcept { return total_orders_; }
    [[nodiscard]] int64_t last_trade_price() const noexcept { return last_trade_price_ticks_; }
    [[nodiscard]] int64_t last_trade_qty() const noexcept { return last_trade_qty_; }
    [[nodiscard]] int64_t total_volume() const noexcept { return total_volume_; }
    [[nodiscard]] std::size_t overflow_level_count() const noexcept {
        return bid_overflow_count_ + ask_overflow_count_;
    }
    [[nodiscard]] uint64_t reanchor_count() const noexcept { return reanchor_count_; }
    // An order has been left out since the last clear(): do not use the prices.
    [[nodiscard]] bool incomplete() const noexcept { return incomplete_; }
    // Orders left out over the lifetime of the object (clear() keeps the count).
    [[nodiscard]] uint64_t orders_left_out() const noexcept { return orders_left_out_; }

private:
    struct HashSlot {
        uint64_t order_id{0};
        Handle handle{};
    };

    struct SideLadder {
        uint64_t l1_mask{0};
        std::array<uint64_t, 64> l2_masks{};
        std::array<PriceLevel, LadderTicks> levels{};

        void reset() noexcept {
            // Only zero active levels using bitmap (fast!) when resetting partially,
            // or full clear on init.
            uint64_t l1 = l1_mask;
            while (l1 != 0) {
                const uint32_t w = static_cast<uint32_t>(std::countr_zero(l1));
                uint64_t l2 = l2_masks[w];
                while (l2 != 0) {
                    const uint32_t b = static_cast<uint32_t>(std::countr_zero(l2));
                    levels[(w << 6) | b] = PriceLevel{};
                    l2 &= (l2 - 1ULL);
                }
                l2_masks[w] = 0;
                l1 &= (l1 - 1ULL);
            }
            l1_mask = 0;
        }

        LLTS_FORCE_INLINE void set_bit(uint32_t idx) noexcept {
            const uint32_t w = idx >> 6;
            const uint32_t b = idx & 63U;
            l2_masks[w] |= (1ULL << b);
            l1_mask |= (1ULL << w);
        }

        LLTS_FORCE_INLINE void clear_bit(uint32_t idx) noexcept {
            const uint32_t w = idx >> 6;
            const uint32_t b = idx & 63U;
            l2_masks[w] &= ~(1ULL << b);
            if (l2_masks[w] == 0) {
                l1_mask &= ~(1ULL << w);
            }
        }

        // Active levels with an index in [lo, hi).
        [[nodiscard]] std::size_t count(std::size_t lo, std::size_t hi) const noexcept {
            std::size_t n = 0;
            for (std::size_t w = lo >> 6; w < l2_masks.size() && (w << 6) < hi; ++w) {
                uint64_t m = l2_masks[w];
                if (const std::size_t base = w << 6; lo > base) {
                    m &= ~0ULL << (lo - base);
                }
                if (const std::size_t end = (w + 1U) << 6; hi < end) {
                    m &= ~0ULL >> (end - hi);
                }
                n += static_cast<std::size_t>(std::popcount(m));
            }
            return n;
        }

        [[nodiscard]] LLTS_FORCE_INLINE uint32_t highest_set() const noexcept {
            if (LLTS_UNLIKELY(l1_mask == 0)) {
                return kInvalidIdx;
            }
            const uint32_t w = 63U - static_cast<uint32_t>(std::countl_zero(l1_mask));
            const uint32_t b = 63U - static_cast<uint32_t>(std::countl_zero(l2_masks[w]));
            return (w << 6) | b;
        }

        [[nodiscard]] LLTS_FORCE_INLINE uint32_t lowest_set() const noexcept {
            if (LLTS_UNLIKELY(l1_mask == 0)) {
                return kInvalidIdx;
            }
            const uint32_t w = static_cast<uint32_t>(std::countr_zero(l1_mask));
            const uint32_t b = static_cast<uint32_t>(std::countr_zero(l2_masks[w]));
            return (w << 6) | b;
        }

        [[nodiscard]] LLTS_FORCE_INLINE uint32_t prev_set(uint32_t idx) const noexcept {
            const uint32_t w = idx >> 6;
            const uint32_t b = idx & 63U;
            const uint64_t lower_bits = l2_masks[w] & ((1ULL << b) - 1ULL);
            if (lower_bits != 0) {
                return (w << 6) | (63U - static_cast<uint32_t>(std::countl_zero(lower_bits)));
            }
            const uint64_t lower_words = l1_mask & ((1ULL << w) - 1ULL);
            if (lower_words == 0) {
                return kInvalidIdx;
            }
            const uint32_t w2 = 63U - static_cast<uint32_t>(std::countl_zero(lower_words));
            const uint32_t b2 = 63U - static_cast<uint32_t>(std::countl_zero(l2_masks[w2]));
            return (w2 << 6) | b2;
        }

        [[nodiscard]] LLTS_FORCE_INLINE uint32_t next_set(uint32_t idx) const noexcept {
            const uint32_t w = idx >> 6;
            const uint32_t b = idx & 63U;
            const uint64_t higher_bits = (b < 63U) ? (l2_masks[w] & (~0ULL << (b + 1U))) : 0ULL;
            if (higher_bits != 0) {
                return (w << 6) | static_cast<uint32_t>(std::countr_zero(higher_bits));
            }
            const uint64_t higher_words = (w < 63U) ? (l1_mask & (~0ULL << (w + 1U))) : 0ULL;
            if (higher_words == 0) {
                return kInvalidIdx;
            }
            const uint32_t w2 = static_cast<uint32_t>(std::countr_zero(higher_words));
            const uint32_t b2 = static_cast<uint32_t>(std::countr_zero(l2_masks[w2]));
            return (w2 << 6) | b2;
        }
    };

    [[nodiscard]] LLTS_FORCE_INLINE static std::size_t hash_order_id(uint64_t id) noexcept {
        id ^= id >> 32;
        id *= 0x9E3779B97F4A7C15ULL;
        return static_cast<std::size_t>(id >> kHashShift) & kHashMask;
    }

    [[nodiscard]] LLTS_FORCE_INLINE Handle find_handle(uint64_t order_id) const noexcept {
        std::size_t idx = hash_order_id(order_id);
        for (std::size_t probe = 0; probe < HashCapacity; ++probe) {
            const HashSlot& slot = hash_table_[idx];
            if (slot.order_id == order_id) {
                return slot.handle;
            }
            if (slot.order_id == 0) {
                return Handle{};
            }
            idx = (idx + 1U) & kHashMask;
        }
        return Handle{};
    }

    [[nodiscard]] LLTS_FORCE_INLINE bool insert_handle(uint64_t order_id, Handle h) noexcept {
        std::size_t idx = hash_order_id(order_id);
        for (std::size_t probe = 0; probe < HashCapacity; ++probe) {
            HashSlot& slot = hash_table_[idx];
            if (slot.order_id == 0) {
                slot.order_id = order_id;
                slot.handle = h;
                return true;
            }
            if (LLTS_UNLIKELY(slot.order_id == order_id)) {
                return false;
            }
            idx = (idx + 1U) & kHashMask;
        }
        return false;
    }

    // Backward-shift deletion: zero tombstones -> probe lengths remain O(1) across 10M+ ops.
    LLTS_FORCE_INLINE void erase_handle(uint64_t order_id) noexcept {
        std::size_t idx = hash_order_id(order_id);
        for (std::size_t probe = 0; probe < HashCapacity; ++probe) {
            if (hash_table_[idx].order_id == 0) {
                return;
            }
            if (hash_table_[idx].order_id == order_id) {
                std::size_t hole = idx;
                std::size_t cur = (hole + 1U) & kHashMask;
                while (hash_table_[cur].order_id != 0) {
                    const std::size_t home = hash_order_id(hash_table_[cur].order_id);
                    const std::size_t dist_cur = (cur - home) & kHashMask;
                    const std::size_t dist_hole = (cur - hole) & kHashMask;
                    if (dist_cur >= dist_hole) {
                        hash_table_[hole] = hash_table_[cur];
                        hole = cur;
                    }
                    cur = (cur + 1U) & kHashMask;
                }
                hash_table_[hole] = HashSlot{};
                return;
            }
            idx = (idx + 1U) & kHashMask;
        }
    }

    [[nodiscard]] LLTS_FORCE_INLINE bool price_to_ladder_idx(int64_t price_ticks,
                                                             uint32_t& out_idx) const noexcept {
        return price_to_idx_at(anchor_price_, price_ticks, out_idx);
    }

    // Levels of one side that a window starting at `new_anchor` leaves to the overflow array.
    [[nodiscard]] std::size_t levels_outside(const SideLadder& ladder,
                                             const std::array<PriceLevel, MaxOverflowLevels>& ov_arr,
                                             std::size_t ov_cnt, int64_t new_anchor) const noexcept {
        constexpr auto kTicks = static_cast<int64_t>(LadderTicks);
        std::size_t outside = ladder.count(0, LadderTicks);
        if (const int64_t move = new_anchor - anchor_price_; move % tick_size_ == 0) {
            const int64_t shift = move / tick_size_;
            outside -= ladder.count(static_cast<std::size_t>(std::clamp(shift, int64_t{0}, kTicks)),
                                    static_cast<std::size_t>(std::clamp(kTicks + shift, int64_t{0}, kTicks)));
        }  // else: no old price is on the new grid
        for (std::size_t i = 0; i < ov_cnt; ++i) {
            uint32_t idx = 0;
            outside += price_to_idx_at(new_anchor, ov_arr[i].price_ticks, idx) ? 0U : 1U;
        }
        return outside;
    }

    [[nodiscard]] LLTS_FORCE_INLINE bool price_to_idx_at(int64_t anchor, int64_t price_ticks,
                                                         uint32_t& out_idx) const noexcept {
        if (price_ticks < anchor) {
            return false;
        }
        const int64_t diff = price_ticks - anchor;
        if (tick_size_ == 1) {
            if (diff < static_cast<int64_t>(LadderTicks)) {
                out_idx = static_cast<uint32_t>(diff);
                return true;
            }
            return false;
        }
        if ((diff % tick_size_) != 0) {
            return false;
        }
        const int64_t ticks = diff / tick_size_;
        if (ticks >= 0 && ticks < static_cast<int64_t>(LadderTicks)) {
            out_idx = static_cast<uint32_t>(ticks);
            return true;
        }
        return false;
    }

    void push_node_to_level(PriceLevel& lv, Handle h, OrderNode* node, int64_t price_ticks,
                            int64_t qty) noexcept {
        node->prev_raw = lv.tail.raw();
        node->next_raw = Handle{}.raw();
        if (lv.tail.is_null()) {
            lv.head = h;
            lv.tail = h;
            lv.price_ticks = price_ticks;
        } else {
            OrderNode* tail_node = pool_.get(lv.tail);
            if (tail_node != nullptr) {
                tail_node->next_raw = h.raw();
            }
            lv.tail = h;
        }
        lv.total_qty += qty;
        ++lv.order_count;
    }

    void unlink_node_from_level(PriceLevel& lv, OrderNode* node) noexcept {
        const Handle prev_h = Handle::from_raw(node->prev_raw);
        const Handle next_h = Handle::from_raw(node->next_raw);
        if (!prev_h.is_null()) {
            OrderNode* p = pool_.get(prev_h);
            if (p != nullptr) {
                p->next_raw = next_h.raw();
            }
        } else {
            lv.head = next_h;
        }
        if (!next_h.is_null()) {
            OrderNode* n = pool_.get(next_h);
            if (n != nullptr) {
                n->prev_raw = prev_h.raw();
            }
        } else {
            lv.tail = prev_h;
        }
        --lv.order_count;
    }

    [[nodiscard]] LLTS_COLD_NOINLINE bool does_not_fit() noexcept {
        incomplete_ = true;
        ++orders_left_out_;
        return false;
    }

    [[nodiscard]] bool attach_to_level(Handle h, protocol::Side side, int64_t price_ticks,
                                       int64_t qty) noexcept {
        OrderNode* node = pool_.get(h);
        uint32_t idx = 0;
        if (LLTS_LIKELY(price_to_ladder_idx(price_ticks, idx))) {
            SideLadder& ladder = (side == protocol::Side::BUY) ? bid_ladder_ : ask_ladder_;
            PriceLevel& lv = ladder.levels[idx];
            const bool was_empty = (lv.order_count == 0);
            push_node_to_level(lv, h, node, price_ticks, qty);
            node->level_idx = idx;
            if (was_empty) {
                ladder.set_bit(idx);
            }
            return true;
        }

        // Slow path: price outside current ladder window -> try auto-reanchor if overflow is getting full.
        const std::size_t ov_cnt =
            (side == protocol::Side::BUY) ? bid_overflow_count_ : ask_overflow_count_;
        if (ov_cnt >= MaxOverflowLevels / 2U) {
            if (reanchor(price_ticks) && price_to_ladder_idx(price_ticks, idx)) {
                SideLadder& ladder = (side == protocol::Side::BUY) ? bid_ladder_ : ask_ladder_;
                PriceLevel& lv = ladder.levels[idx];
                const bool was_empty = (lv.order_count == 0);
                push_node_to_level(lv, h, node, price_ticks, qty);
                node->level_idx = idx;
                if (was_empty) {
                    ladder.set_bit(idx);
                }
                return true;
            }
        }
        return attach_to_overflow(h, node, side, price_ticks, qty);
    }

    [[nodiscard]] bool attach_to_overflow(Handle h, OrderNode* node, protocol::Side side,
                                          int64_t price_ticks, int64_t qty) noexcept {
        const bool is_bid = (side == protocol::Side::BUY);
        auto& arr = is_bid ? bid_overflow_ : ask_overflow_;
        std::size_t& cnt = is_bid ? bid_overflow_count_ : ask_overflow_count_;

        std::size_t pos = cnt;
        for (std::size_t i = 0; i < cnt; ++i) {
            if (arr[i].price_ticks == price_ticks) {
                push_node_to_level(arr[i], h, node, price_ticks, qty);
                node->level_idx = kOverflowMarker;
                return true;
            }
            if (is_bid ? (price_ticks > arr[i].price_ticks) : (price_ticks < arr[i].price_ticks)) {
                pos = i;
                break;
            }
        }
        if (cnt >= MaxOverflowLevels) {
            return false;
        }
        for (std::size_t i = cnt; i > pos; --i) {
            arr[i] = arr[i - 1U];
        }
        arr[pos] = PriceLevel{};
        push_node_to_level(arr[pos], h, node, price_ticks, qty);
        node->level_idx = kOverflowMarker;
        ++cnt;
        return true;
    }

    [[nodiscard]] bool reduce_node_qty(Handle h, OrderNode* node, int64_t reduce_qty) noexcept {
        const bool is_bid = (node->side == protocol::Side::BUY);
        const bool fully_removed = (reduce_qty >= node->qty);

        if (LLTS_LIKELY(node->level_idx != kOverflowMarker)) {
            SideLadder& ladder = is_bid ? bid_ladder_ : ask_ladder_;
            PriceLevel& lv = ladder.levels[node->level_idx];
            lv.total_qty -= reduce_qty;
            if (fully_removed) {
                unlink_node_from_level(lv, node);
                if (lv.order_count == 0) {
                    lv.total_qty = 0;
                    lv.price_ticks = 0;
                    ladder.clear_bit(node->level_idx);
                }
            } else {
                node->qty -= reduce_qty;
                return true;
            }
        } else {
            auto& arr = is_bid ? bid_overflow_ : ask_overflow_;
            std::size_t& cnt = is_bid ? bid_overflow_count_ : ask_overflow_count_;
            std::size_t found = cnt;
            for (std::size_t i = 0; i < cnt; ++i) {
                if (arr[i].price_ticks == node->price_ticks) {
                    found = i;
                    break;
                }
            }
            if (LLTS_UNLIKELY(found == cnt)) {
                return false;
            }
            PriceLevel& lv = arr[found];
            lv.total_qty -= reduce_qty;
            if (fully_removed) {
                unlink_node_from_level(lv, node);
                if (lv.order_count == 0) {
                    for (std::size_t j = found + 1U; j < cnt; ++j) {
                        arr[j - 1U] = arr[j];
                    }
                    arr[cnt - 1U] = PriceLevel{};
                    --cnt;
                }
            } else {
                node->qty -= reduce_qty;
                return true;
            }
        }

        const uint64_t oid = node->order_id;
        erase_handle(oid);
        (void)pool_.deallocate(h);
        if (total_orders_ > 0) {
            --total_orders_;
        }
        return true;
    }

    uint32_t instrument_id_{0};
    int64_t tick_size_{1};
    int64_t anchor_price_{0};
    bool anchored_{false};

    Pool pool_{};
    std::array<HashSlot, HashCapacity> hash_table_{};
    SideLadder bid_ladder_{};
    SideLadder ask_ladder_{};
    std::array<PriceLevel, MaxOverflowLevels> bid_overflow_{};
    std::array<PriceLevel, MaxOverflowLevels> ask_overflow_{};
    std::array<PriceLevel, LadderTicks + MaxOverflowLevels> scratch_levels_{};
    std::size_t bid_overflow_count_{0};
    std::size_t ask_overflow_count_{0};

    int64_t last_trade_price_ticks_{0};
    int64_t last_trade_qty_{0};
    int64_t total_volume_{0};
    std::size_t total_orders_{0};
    uint64_t reanchor_count_{0};
    uint64_t orders_left_out_{0};
    bool incomplete_{false};
};

}  // namespace llts::md
