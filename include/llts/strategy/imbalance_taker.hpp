#pragma once

// Phase 6: a minimal liquidity-TAKING strategy so the markout analysis has an aggressive
// counterpart to the passive market maker. When the top-of-book imbalance exceeds a threshold it
// sends one IOC limit at the opposite touch (run it with PipelineConfig::default_tif = IOC), then
// waits for the order to finish and a cooldown before the next signal. Integer only, no allocation.

#include <cstdint>

#include "llts/strategy/market_maker_mvp.hpp"

namespace llts::strategy {

struct ImbalanceTakerConfig {
    int64_t imbalance_threshold_bps{6'000};  // |bid_qty - ask_qty| / (bid_qty + ask_qty)
    uint32_t qty{10};
    int64_t max_position{60};
    uint64_t cooldown_ns{2'000'000};
};

class ImbalanceTaker {
public:
    explicit constexpr ImbalanceTaker(ImbalanceTakerConfig cfg = {}) noexcept : cfg_(cfg) {}

    void reset() noexcept {
        active_id_ = 0;
        last_signal_ns_ = 0;
        signals_ = 0;
    }

    void on_book_update(const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns, DecisionBatch& out) noexcept {
        out.count = 0;
        if (!tob.has_both() || active_id_ != 0) {
            return;
        }
        if (last_signal_ns_ != 0 && now_ns - last_signal_ns_ < cfg_.cooldown_ns) {
            return;
        }
        const int64_t imb = tob.imbalance_bps();
        if (imb >= cfg_.imbalance_threshold_bps && net_pos < cfg_.max_position) {
            out.push(StrategyDecision{.action = QuoteActionKind::NEW_ORDER,
                                      .side = protocol::Side::BUY,
                                      .orig_clord_id = 0,
                                      .price_ticks = tob.ask_price,
                                      .qty = cfg_.qty});
        } else if (imb <= -cfg_.imbalance_threshold_bps && net_pos > -cfg_.max_position) {
            out.push(StrategyDecision{.action = QuoteActionKind::NEW_ORDER,
                                      .side = protocol::Side::SELL,
                                      .orig_clord_id = 0,
                                      .price_ticks = tob.bid_price,
                                      .qty = cfg_.qty});
        }
        if (out.count != 0) {
            last_signal_ns_ = now_ns;
            ++signals_;
        }
    }

    void on_order_submitted(protocol::Side, uint64_t clord_id, int64_t, uint32_t) noexcept { active_id_ = clord_id; }

    void on_exec_report(const exec::OuchOutboundDecoded& rpt) noexcept {
        switch (rpt.type) {
            case exec::OuchOutboundType::EXECUTED:
                if (rpt.executed.leaves_qty == 0 && rpt.executed.client_order_id == active_id_) {
                    active_id_ = 0;
                }
                break;
            case exec::OuchOutboundType::CANCELED:
                if (rpt.canceled.leaves_qty == 0 && rpt.canceled.client_order_id == active_id_) {
                    active_id_ = 0;
                }
                break;
            case exec::OuchOutboundType::REJECTED:
                if (rpt.rejected.client_order_id == active_id_) {
                    active_id_ = 0;
                }
                break;
            default:
                break;
        }
    }

    [[nodiscard]] uint64_t signals() const noexcept { return signals_; }

private:
    ImbalanceTakerConfig cfg_{};
    uint64_t active_id_{0};
    uint64_t last_signal_ns_{0};
    uint64_t signals_{0};
};

static_assert(StrategyConcept<ImbalanceTaker>);

}  // namespace llts::strategy
