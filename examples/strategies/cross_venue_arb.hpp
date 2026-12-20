#pragma once

// RD example 5 - same instrument on two venues, lead-lag arbitrage (MultiLegBacktester, 2 legs).
//
// Requirement: when one venue's bid is above the other venue's ask by at least min_edge_ticks,
// buy the cheap venue and sell the rich venue at the same instant with IOC limits at the touch.
// Keep the cross-venue net position flat: if only one leg fills, flatten the net on the leg
// whose fill is missing (IOC, aggressive by hedge_slippage_ticks). Per-venue position cap.

#include <array>
#include <cstddef>
#include <cstdint>

#include "llts/backtest/multi_leg.hpp"
#include "llts/strategy/own_order_tracker.hpp"

namespace llts::examples {

struct CrossVenueArbConfig {
    int64_t min_edge_ticks{1};
    uint32_t qty{10};
    int64_t max_position{50};       // per venue
    int64_t hedge_slippage_ticks{2};
};

class CrossVenueArb {
public:
    explicit CrossVenueArb(CrossVenueArbConfig cfg = {}) noexcept : cfg_(cfg) {}

    void reset() noexcept {
        legs_ = {};
        stats_ = {};
    }

    void on_leg_book(std::size_t leg, const md::TopOfBook& tob, int64_t, uint64_t, strategy::DecisionBatch&,
                     backtest::LegRouter& router) noexcept {
        if (leg > 1 || !tob.has_both()) {
            return;
        }
        legs_[leg].tob = tob;
        if (!legs_[0].tob.has_both() || !legs_[1].tob.has_both() || legs_[0].orders.live_count() != 0 ||
            legs_[1].orders.live_count() != 0) {
            return;
        }
        const int64_t net = legs_[0].pos + legs_[1].pos;
        if (net != 0) {  // legging risk: flatten the net on the leg that missed
            const std::size_t fix = std::abs(legs_[0].pos) < std::abs(legs_[1].pos) ? 0 : 1;
            const protocol::Side side = net > 0 ? protocol::Side::SELL : protocol::Side::BUY;
            send(router, fix, side, static_cast<uint32_t>(std::abs(net)), cfg_.hedge_slippage_ticks);
            ++stats_.rehedges;
            return;
        }
        for (std::size_t cheap = 0; cheap < 2; ++cheap) {
            const std::size_t rich = 1 - cheap;
            const int64_t edge = legs_[rich].tob.bid_price - legs_[cheap].tob.ask_price;
            if (edge >= cfg_.min_edge_ticks && legs_[cheap].pos + static_cast<int64_t>(cfg_.qty) <= cfg_.max_position &&
                legs_[rich].pos - static_cast<int64_t>(cfg_.qty) >= -cfg_.max_position) {
                const auto q = static_cast<uint32_t>(
                    std::min<int64_t>({static_cast<int64_t>(cfg_.qty), legs_[cheap].tob.ask_qty, legs_[rich].tob.bid_qty}));
                send(router, cheap, protocol::Side::BUY, q, 0);
                send(router, rich, protocol::Side::SELL, q, 0);
                ++stats_.arbs;
                stats_.edge_ticks += edge * q;
                return;
            }
        }
    }

    void on_leg_exec(std::size_t leg, const exec::OuchOutboundDecoded& rpt, backtest::LegRouter&) noexcept {
        strategy::OwnFill f{};
        if (leg <= 1 && legs_[leg].orders.on_exec_report(rpt, &f)) {
            legs_[leg].pos += f.side == protocol::Side::BUY ? f.qty : -f.qty;
            ++stats_.fills;
        }
    }
    void on_leg_submitted(std::size_t leg, protocol::Side s, uint64_t id, int64_t px, uint32_t q) noexcept {
        if (leg <= 1) {
            legs_[leg].orders.add(s, id, px, q);
        }
    }
    void on_leg_rejected(std::size_t, const strategy::StrategyDecision&, protocol::RejectReason) noexcept {
        ++stats_.local_rejects;
    }

    struct Stats {
        uint64_t arbs{0};
        int64_t edge_ticks{0};  // quoted edge x qty at decision time (before latency)
        uint64_t rehedges{0};
        uint64_t fills{0};
        uint64_t local_rejects{0};
    };
    [[nodiscard]] const Stats& stats() const noexcept { return stats_; }
    [[nodiscard]] int64_t position(std::size_t leg) const noexcept { return legs_[leg].pos; }
    [[nodiscard]] std::size_t live_orders(std::size_t leg) const noexcept { return legs_[leg].orders.live_count(); }

private:
    struct Leg {
        md::TopOfBook tob{};
        int64_t pos{0};
        strategy::OwnOrderTracker<> orders{};
    };

    void send(backtest::LegRouter& router, std::size_t leg, protocol::Side side, uint32_t qty, int64_t slip) noexcept {
        const md::TopOfBook& t = legs_[leg].tob;
        const int64_t px = side == protocol::Side::BUY ? t.ask_price + slip : t.bid_price - slip;
        (void)router.submit(leg, {.action = strategy::QuoteActionKind::NEW_ORDER, .side = side, .orig_clord_id = 0,
                                  .price_ticks = px, .qty = qty, .tif = exec::OuchTif::IOC});
    }

    CrossVenueArbConfig cfg_{};
    std::array<Leg, 2> legs_{};
    Stats stats_{};
};

}  // namespace llts::examples
