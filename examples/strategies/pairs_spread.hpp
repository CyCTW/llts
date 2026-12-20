#pragma once

// RD example 4 - two-instrument pairs trading (run with backtest::MultiLegBacktester, 2 legs).
//
// Requirement: legs 0 and 1 are two related instruments. Track spread = (mid0 - base0) -
// (mid1 - base1) (1:1 hedge ratio in ticks, bases = first mids), an integer EMA of it, and trade
// the deviation: spread rich -> sell leg 0 / buy leg 1, spread cheap -> the opposite, both with
// aggressive IOC limits sent through the LegRouter. Unwind both legs when the deviation is back
// inside exit_ticks. If one leg fills and the other does not (legging risk), re-hedge the
// imbalance on the lagging leg before anything else. Per-leg position cap.

#include <array>
#include <cstddef>
#include <cstdint>

#include "llts/backtest/multi_leg.hpp"
#include "llts/strategy/own_order_tracker.hpp"

namespace llts::examples {

struct PairsSpreadConfig {
    int64_t entry_ticks{3};
    int64_t exit_ticks{1};
    uint32_t qty{10};
    int64_t max_position{30};   // per leg
    int64_t slippage_ticks{1};
    uint32_t mean_shift{8};     // EMA alpha = 1/256
    uint64_t warmup_updates{200};
};

class PairsSpread {
public:
    explicit PairsSpread(PairsSpreadConfig cfg = {}) noexcept : cfg_(cfg) {}

    void reset() noexcept {
        legs_ = {};
        mean_q16_ = 0;
        updates_ = 0;
        stats_ = {};
    }

    void on_leg_book(std::size_t leg, const md::TopOfBook& tob, int64_t, uint64_t, strategy::DecisionBatch&,
                     backtest::LegRouter& router) noexcept {
        if (!tob.has_both() || leg > 1) {
            return;
        }
        Leg& L = legs_[leg];
        L.tob = tob;
        if (L.base == 0) {
            L.base = tob.mid_price_ticks();
        }
        if (legs_[0].base == 0 || legs_[1].base == 0) {
            return;
        }
        const int64_t spread = (legs_[0].tob.mid_price_ticks() - legs_[0].base) -
                               (legs_[1].tob.mid_price_ticks() - legs_[1].base);
        const int64_t s_q16 = spread * 65536;
        mean_q16_ = updates_ == 0 ? s_q16 : mean_q16_ + ((s_q16 - mean_q16_) >> cfg_.mean_shift);
        ++updates_;
        if (updates_ < cfg_.warmup_updates || legs_[0].orders.live_count() != 0 || legs_[1].orders.live_count() != 0) {
            return;  // one action at a time: wait for both IOCs to finish
        }
        // 1) legging risk first: positions must be opposite and equal
        const int64_t imbalance = legs_[0].pos + legs_[1].pos;
        if (imbalance != 0) {
            const std::size_t fix = legs_[0].pos != 0 && legs_[1].pos == 0 ? 1 : (std::abs(legs_[0].pos) > std::abs(legs_[1].pos) ? 1 : 0);
            // bring the smaller leg up to the larger leg's size (opposite sign)
            const int64_t want = fix == 1 ? -legs_[0].pos - legs_[1].pos : -legs_[1].pos - legs_[0].pos;
            send(router, fix, want > 0 ? protocol::Side::BUY : protocol::Side::SELL, static_cast<uint32_t>(std::abs(want)));
            ++stats_.rehedges;
            return;
        }
        const int64_t dev = (s_q16 - mean_q16_) / 65536;
        if (legs_[0].pos != 0) {
            if (std::abs(dev) <= cfg_.exit_ticks) {  // converged: unwind both legs
                const int64_t p0 = legs_[0].pos;
                send(router, 0, p0 > 0 ? protocol::Side::SELL : protocol::Side::BUY, static_cast<uint32_t>(std::abs(p0)));
                send(router, 1, p0 > 0 ? protocol::Side::BUY : protocol::Side::SELL, static_cast<uint32_t>(std::abs(p0)));
                ++stats_.unwinds;
                return;
            }
        }
        if (dev >= cfg_.entry_ticks && legs_[0].pos - static_cast<int64_t>(cfg_.qty) >= -cfg_.max_position) {
            send(router, 0, protocol::Side::SELL, cfg_.qty);  // leg 0 rich
            send(router, 1, protocol::Side::BUY, cfg_.qty);
            ++stats_.entries;
        } else if (dev <= -cfg_.entry_ticks && legs_[0].pos + static_cast<int64_t>(cfg_.qty) <= cfg_.max_position) {
            send(router, 0, protocol::Side::BUY, cfg_.qty);
            send(router, 1, protocol::Side::SELL, cfg_.qty);
            ++stats_.entries;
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
        uint64_t entries{0};
        uint64_t unwinds{0};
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
        int64_t base{0};
        int64_t pos{0};
        strategy::OwnOrderTracker<> orders{};
    };

    void send(backtest::LegRouter& router, std::size_t leg, protocol::Side side, uint32_t qty) noexcept {
        const md::TopOfBook& t = legs_[leg].tob;
        const int64_t px = side == protocol::Side::BUY ? t.ask_price + cfg_.slippage_ticks : t.bid_price - cfg_.slippage_ticks;
        (void)router.submit(leg, {.action = strategy::QuoteActionKind::NEW_ORDER, .side = side, .orig_clord_id = 0,
                                  .price_ticks = px, .qty = qty, .tif = exec::OuchTif::IOC});
    }

    PairsSpreadConfig cfg_{};
    std::array<Leg, 2> legs_{};
    int64_t mean_q16_{0};
    uint64_t updates_{0};
    Stats stats_{};
};

}  // namespace llts::examples
