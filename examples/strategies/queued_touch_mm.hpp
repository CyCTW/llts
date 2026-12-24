#pragma once

// RD example 7 - passive two-sided market maker whose quotes wait in the host instead of being refused.
//
// Requirement: hold one quote per side at the touch and follow it as fast as the venue and the
// strategy's message rate allow, always towards the newest price; pull both quotes at once when the
// spread gets too tight; never exceed a hard inventory cap.
//
// What the host queue (strategy/order_queue.hpp) changes compared with join_touch_mm.hpp:
//   * queue_config() switches it on;
//   * on_order_state() is required: only there does a strategy see what waits and what was dropped;
//   * a quote is judged by where it is going (target_price()), not by whether a change is under way;
//   * it never retries: the host sends the newest price as soon as it may.
//
// Integer only, no allocation.

#include <algorithm>
#include <cstdint>

#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/strategy/order_queue.hpp"
#include "llts/strategy/own_order_book.hpp"

namespace llts::examples {

struct QueuedTouchMmConfig {
    uint32_t quote_qty{10};
    int64_t max_inventory{60};   // hard cap, also if everything open fills
    int64_t lean_unit_qty{20};   // one tick of lean per lean_unit_qty of inventory; 0 = none
    int64_t min_spread_ticks{1}; // below this both quotes are pulled
    // Without latency (closed loop) its own quotes move the touch at once; do not chase them forever.
    uint64_t min_requote_interval_ns{20'000};
    bool post_only{true};
    strategy::QueueConfig queue{.enabled = true, .ttl_ns = 10'000'000, .max_queued_new = 2};
};

class QueuedTouchMarketMaker {
public:
    explicit QueuedTouchMarketMaker(QueuedTouchMmConfig cfg = {}) noexcept : cfg_(cfg) {}

    [[nodiscard]] strategy::QueueConfig queue_config() const noexcept { return cfg_.queue; }

    void reset() noexcept {
        orders_.reset();
        next_quote_ns_ = 0;
        stats_ = {};
    }

    void on_book_update(const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns,
                        strategy::DecisionBatch& out) noexcept {
        out.count = 0;
        if (!tob.has_both() || now_ns < next_quote_ns_) {
            return;
        }
        if (tob.spread_ticks() < cfg_.min_spread_ticks) {
            pull(protocol::Side::BUY, out);
            pull(protocol::Side::SELL, out);
        } else {
            const int64_t lean = cfg_.lean_unit_qty > 0 ? net_pos / cfg_.lean_unit_qty : 0;
            quote(protocol::Side::BUY, std::min(tob.bid_price - lean, tob.ask_price - 1), cfg_.max_inventory - net_pos, out);
            quote(protocol::Side::SELL, std::max(tob.ask_price - lean, tob.bid_price + 1), cfg_.max_inventory + net_pos, out);
        }
        if (out.count != 0) {
            next_quote_ns_ = now_ns + cfg_.min_requote_interval_ns;
        }
    }

    void on_order_submitted(protocol::Side side, uint64_t id, int64_t px, uint32_t qty) noexcept {
        (void)orders_.on_order_submitted(side, id, px, qty);
    }
    void on_exec_report(const exec::OuchOutboundDecoded& rpt) noexcept {
        strategy::OwnFill f{};
        stats_.fills += orders_.on_exec_report(rpt, &f) ? 1U : 0U;
        stats_.rejects += rpt.type == exec::OuchOutboundType::REJECTED ? 1U : 0U;
    }
    void on_order_state(const strategy::OrderStateEvent& e) noexcept {
        orders_.on_order_state(e);
        stats_.sent += e.phase == strategy::OrderPhase::SENT ? 1U : 0U;
        stats_.queued += e.phase == strategy::OrderPhase::QUEUED ? 1U : 0U;
        stats_.superseded += e.phase == strategy::OrderPhase::SUPERSEDED ? 1U : 0U;
        // Dropped: too old, trading stopped, the core changed ... Nothing to do here. The order book
        // forgot the target, so the next update decides again from the current market.
        stats_.dropped += e.phase == strategy::OrderPhase::DROPPED ? 1U : 0U;
    }
    void on_decision_rejected(const strategy::StrategyDecision&, protocol::RejectReason) noexcept {
        ++stats_.local_rejects;
    }

    struct Stats {
        uint64_t fills{0};
        uint64_t sent{0};
        uint64_t queued{0};
        uint64_t superseded{0};  // a newer price replaced one that was still waiting
        uint64_t dropped{0};
        uint64_t local_rejects{0};
        uint64_t rejects{0};  // by the core or the venue, or dropped after having waited
    };
    [[nodiscard]] const Stats& stats() const noexcept { return stats_; }
    [[nodiscard]] const strategy::OwnOrderBook<16>& orders() const noexcept { return orders_; }

private:
    // `room`: how much more this side may take without exceeding the cap. An open quote was placed
    // within it and only fills use it up, so moving a quote needs no check; its total stays the same.
    void quote(protocol::Side side, int64_t px, int64_t room, strategy::DecisionBatch& out) noexcept {
        if (px <= 0) {
            return;
        }
        const strategy::OwnOrderView* o = orders_.first(side, strategy::leg::kCurrent);
        const exec::OuchTif tif = cfg_.post_only ? exec::OuchTif::POST_ONLY : strategy::kDefaultTif;
        if (o == nullptr) {
            if (const int64_t qty = std::min<int64_t>(cfg_.quote_qty, room); qty > 0) {
                out.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = side, .price_ticks = px,
                          .qty = static_cast<uint32_t>(qty), .tif = tif});
            }
        } else if (!o->cancel_requested() && o->target_price() != px) {
            out.push({.action = strategy::QuoteActionKind::REPLACE_ORDER, .side = side, .orig_clord_id = o->clord_id,
                      .price_ticks = px, .qty = static_cast<uint32_t>(o->cum_qty + o->leaves_qty), .tif = tif});
        }
    }
    // A cancel goes out at once, also while a replace is in flight or the rate is used up.
    void pull(protocol::Side side, strategy::DecisionBatch& out) noexcept {
        const strategy::OwnOrderView* o = orders_.first(side, strategy::leg::kCurrent);
        if (o != nullptr && !o->cancel_requested()) {
            out.push({.action = strategy::QuoteActionKind::CANCEL_ORDER, .side = side, .orig_clord_id = o->clord_id});
        }
    }

    QueuedTouchMmConfig cfg_{};
    strategy::OwnOrderBook<16> orders_{};
    uint64_t next_quote_ns_{0};
    Stats stats_{};
};

static_assert(strategy::StrategyConcept<QueuedTouchMarketMaker>);
static_assert(strategy::HasQueueConfig<QueuedTouchMarketMaker>);
static_assert(strategy::HasOrderStateHook<QueuedTouchMarketMaker>);

}  // namespace llts::examples
