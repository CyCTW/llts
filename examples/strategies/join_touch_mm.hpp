#pragma once

// RD example 1 - passive two-sided market maker with hard inventory control.
//
// Requirement: always quote both sides at (or one tick inside) the touch, re-price on every touch
// move (frequent cancel / replace), lean the quotes against inventory and stop adding to a side
// once |position| reaches a hard cap; flatten nothing aggressively.
//
// Uses only the public StrategyConcept + OwnOrderTracker. Integer only, no allocation.

#include <cstdint>

#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/strategy/own_order_tracker.hpp"

namespace llts::examples {

struct JoinTouchMmConfig {
    uint32_t quote_qty{10};
    int64_t max_inventory{60};          // hard cap: no more buying at +cap / selling at -cap
    int64_t lean_unit_qty{20};          // one tick of lean per lean_unit_qty of inventory
    int64_t improve_min_spread{4};      // improve by one tick when the market spread >= this
    uint64_t min_requote_interval_ns{20'000};
    bool post_only{true};               // maker-only quotes (per-order TIF, venue refuses takes)
};

class JoinTouchMarketMaker {
public:
    explicit JoinTouchMarketMaker(JoinTouchMmConfig cfg = {}) noexcept : cfg_(cfg) {}

    void reset() noexcept {
        orders_.reset();
        last_quote_ns_ = 0;
        stats_ = {};
    }

    void on_book_update(const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns,
                        strategy::DecisionBatch& out) noexcept {
        out.count = 0;
        if (!tob.has_both()) {
            return;
        }
        if (last_quote_ns_ != 0 && now_ns - last_quote_ns_ < cfg_.min_requote_interval_ns) {
            return;
        }
        const int64_t lean = cfg_.lean_unit_qty > 0 ? net_pos / cfg_.lean_unit_qty : 0;
        int64_t bid = tob.bid_price;
        int64_t ask = tob.ask_price;
        if (tob.spread_ticks() >= cfg_.improve_min_spread) {
            ++bid;
            --ask;
        }
        bid -= lean;  // long -> lower both quotes
        ask -= lean;
        if (bid >= tob.ask_price) {
            bid = tob.ask_price - 1;
        }
        if (ask <= tob.bid_price) {
            ask = tob.bid_price + 1;
        }
        manage_side(protocol::Side::BUY, net_pos < cfg_.max_inventory, bid, out);
        manage_side(protocol::Side::SELL, net_pos > -cfg_.max_inventory, ask, out);
        if (out.count != 0) {
            last_quote_ns_ = now_ns;
        }
    }

    void on_order_submitted(protocol::Side side, uint64_t id, int64_t px, uint32_t qty) noexcept {
        orders_.add(side, id, px, qty);
    }

    void on_exec_report(const exec::OuchOutboundDecoded& rpt) noexcept {
        strategy::OwnFill f{};
        if (orders_.on_exec_report(rpt, &f)) {
            ++stats_.fills;
        }
        if (rpt.type == exec::OuchOutboundType::REJECTED) {
            ++stats_.venue_rejects;  // e.g. POST_ONLY replace that would have crossed
        }
    }

    // Optional pipeline hook: a cancel / replace we marked as in flight never left the process
    // (local risk reject or THROTTLED) -> clear the mark so the side is re-decided next tick.
    void on_decision_rejected(const strategy::StrategyDecision& d, protocol::RejectReason) noexcept {
        ++stats_.local_rejects;
        if (d.action != strategy::QuoteActionKind::NEW_ORDER) {
            orders_.on_local_reject(d.orig_clord_id);
        }
    }

    struct Stats {
        uint64_t fills{0};
        uint64_t new_orders{0};
        uint64_t replaces{0};
        uint64_t cancels{0};
        uint64_t skipped_in_flight{0};
        uint64_t local_rejects{0};
        uint64_t venue_rejects{0};
    };
    [[nodiscard]] const Stats& stats() const noexcept { return stats_; }
    [[nodiscard]] const strategy::OwnOrderTracker<>& tracker() const noexcept { return orders_; }
    [[nodiscard]] const strategy::OwnOrderTracker<>& orders() const noexcept { return orders_; }

protected:
    [[nodiscard]] exec::OuchTif tif() const noexcept {
        return cfg_.post_only ? exec::OuchTif::POST_ONLY : strategy::kDefaultTif;
    }

    void manage_side(protocol::Side side, bool allowed, int64_t px, strategy::DecisionBatch& out) noexcept {
        const strategy::OwnOrder* o = orders_.working(side);
        if (o != nullptr && o->change_in_flight) {
            ++stats_.skipped_in_flight;
            return;
        }
        if (!allowed) {
            if (o != nullptr) {
                out.push({.action = strategy::QuoteActionKind::CANCEL_ORDER, .side = side,
                          .orig_clord_id = o->clord_id, .price_ticks = 0, .qty = 0});
                orders_.mark_change_sent(o->clord_id);
                ++stats_.cancels;
            }
            return;
        }
        if (px <= 0) {
            return;
        }
        if (o == nullptr) {
            out.push({.action = strategy::QuoteActionKind::NEW_ORDER, .side = side, .orig_clord_id = 0,
                      .price_ticks = px, .qty = cfg_.quote_qty, .tif = tif()});
            ++stats_.new_orders;
        } else if (o->price_ticks != px) {
            out.push({.action = strategy::QuoteActionKind::REPLACE_ORDER, .side = side,
                      .orig_clord_id = o->clord_id, .price_ticks = px, .qty = cfg_.quote_qty, .tif = tif()});
            orders_.mark_change_sent(o->clord_id);
            ++stats_.replaces;
        }
    }

    JoinTouchMmConfig cfg_{};
    strategy::OwnOrderTracker<> orders_{};
    uint64_t last_quote_ns_{0};
    Stats stats_{};
};

static_assert(strategy::StrategyConcept<JoinTouchMarketMaker>);
static_assert(strategy::HasDecisionRejectHook<JoinTouchMarketMaker>);

}  // namespace llts::examples
