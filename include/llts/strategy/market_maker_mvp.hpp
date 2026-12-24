#pragma once

#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>

#include "llts/common/platform.hpp"
#include "llts/exec/order_state_machine.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::strategy {

enum class QuoteActionKind : uint8_t {
    NONE = 0,
    NEW_ORDER,
    CANCEL_ORDER,
    REPLACE_ORDER,
};

// Sentinel for StrategyDecision::tif: use PipelineConfig::default_tif.
inline constexpr exec::OuchTif kDefaultTif = static_cast<exec::OuchTif>(0xFF);

// May this decision wait in the host when it cannot be sent now? Only for strategies with a
// queue_config() (strategy/order_queue.hpp); the others are always refused, as with NEVER.
enum class QueuePolicy : uint8_t {
    STRATEGY_DEFAULT = 0,  // QueueConfig::enabled; IOC, FOK and MARKET never wait
    NEVER = 1,
    ALLOW = 2,  // IOC, FOK and MARKET too (MARKET gets its protection price when it is sent)
};

struct StrategyDecision {
    QuoteActionKind action{QuoteActionKind::NONE};
    protocol::Side side{protocol::Side::NONE};
    uint64_t orig_clord_id{0};
    int64_t price_ticks{0};
    uint32_t qty{0};
    // Per-order time-in-force for NEW_ORDER / REPLACE_ORDER (ignored for CANCEL_ORDER).
    // kDefaultTif = PipelineConfig::default_tif, so existing strategies are unchanged.
    exec::OuchTif tif{kDefaultTif};
    // Per-order order type for NEW_ORDER (LIMIT or MARKET; ignored for CANCEL / REPLACE).
    // Default LIMIT keeps all existing strategies and golden hashes unchanged.
    exec::OuchOrderType order_type{exec::OuchOrderType::LIMIT};
    QueuePolicy queue{QueuePolicy::STRATEGY_DEFAULT};
};
static_assert(sizeof(StrategyDecision) == 32);

// Fixed-capacity batch of at most 2 decisions per book tick (1 bid + 1 ask), zero allocation.
struct DecisionBatch {
    std::array<StrategyDecision, 2> items{};
    std::size_t count{0};

    void push(const StrategyDecision& d) noexcept {
        if (count < items.size()) {
            items[count++] = d;
        }
    }
};

// Static-polymorphism StrategyConcept (zero virtual calls, inlined directly in TradingPipeline).
template <typename S>
concept StrategyConcept = requires(S& strat,
                                   const md::TopOfBook& tob,
                                   int64_t net_pos,
                                   uint64_t now_ns,
                                   DecisionBatch& out,
                                   const exec::OuchOutboundDecoded& rpt) {
    { strat.on_book_update(tob, net_pos, now_ns, out) } noexcept -> std::same_as<void>;
    { strat.on_exec_report(rpt) } noexcept -> std::same_as<void>;
    { strat.on_order_submitted(protocol::Side::BUY, uint64_t{0}, int64_t{0}, uint32_t{0}) } noexcept
        -> std::same_as<void>;
    { strat.reset() } noexcept -> std::same_as<void>;
};

// Optional hook. A strategy that defines
//     void on_decision_rejected(const StrategyDecision& d, protocol::RejectReason why) noexcept;
// is told about every decision the pipeline did NOT put on the wire: local pre-trade risk / OMS
// rejects (RISK_LIMIT, KILL_SWITCH, TRADING_LOCKED, INVALID_PRICE, UNKNOWN_ORDER, ...) and
// THROTTLED (a cancel / replace for that order is still in flight; re-decide on a later tick).
// Without it these outcomes are silent: no on_order_submitted and no exec report will follow.
template <typename S>
concept HasDecisionRejectHook = requires(S& strat, const StrategyDecision& d, protocol::RejectReason why) {
    { strat.on_decision_rejected(d, why) } noexcept -> std::same_as<void>;
};

// Optional hook. A strategy that defines
//     void on_book_depth(const md::BookDepth<5>& depth, int64_t net_pos, uint64_t now_ns,
//                        DecisionBatch& out) noexcept;
// receives Top-5 bid/ask levels (plus TopOfBook) on every end-of-packet update instead of
// on_book_update(tob, ...). Strategies that do not define it pay zero cost (extract_top_levels is
// never called).
template <typename S>
concept HasBookDepthHook = requires(S& strat,
                                    const md::BookDepth<5>& depth,
                                    int64_t net_pos,
                                    uint64_t now_ns,
                                    DecisionBatch& out) {
    { strat.on_book_depth(depth, net_pos, now_ns, out) } noexcept -> std::same_as<void>;
};

struct MarketMakerConfig {
    int64_t half_spread_ticks{2};
    uint32_t quote_qty{10};
    int64_t skew_ticks_per_unit{1};  // Inventory skew sensitivity (ticks per skew_unit_qty)
    int64_t skew_unit_qty{20};       // Position step for 1 tick of inventory skew
    int64_t max_skew_ticks{10};      // Clamp max inventory skew
    int64_t requote_threshold_ticks{1};
    int64_t soft_position_limit{100};
    uint64_t min_requote_interval_ns{0};
};

// Pure fixed-point integer Inventory-Skewed Two-Sided Market Maker MVP.
// Zero floating-point arithmetic, zero virtual calls, zero dynamic allocations.
class InventorySkewedMarketMaker {
public:
    explicit constexpr InventorySkewedMarketMaker(MarketMakerConfig cfg = {}) noexcept
        : cfg_(cfg) {}

    void reset() noexcept {
        active_bid_id_ = 0;
        active_bid_px_ = 0;
        active_ask_id_ = 0;
        active_ask_px_ = 0;
        last_quote_ns_ = 0;
        decisions_emitted_ = 0;
    }

    void on_book_update(const md::TopOfBook& tob, int64_t net_pos, uint64_t now_ns,
                        DecisionBatch& out) noexcept {
        out.count = 0;
        if (!tob.has_both()) {
            return;
        }
        if (cfg_.min_requote_interval_ns > 0 && last_quote_ns_ > 0 &&
            now_ns >= last_quote_ns_ && (now_ns - last_quote_ns_) < cfg_.min_requote_interval_ns) {
            return;
        }

        // Pure integer microprice + inventory skew:
        //   Long inventory (net_pos > 0) -> negative skew -> lower bid & ask to encourage selling.
        //   Short inventory (net_pos < 0) -> positive skew -> raise bid & ask to encourage buying.
        const int64_t fair_px = tob.microprice_ticks();
        int64_t skew = 0;
        if (cfg_.skew_unit_qty > 0) {
            skew = -(net_pos * cfg_.skew_ticks_per_unit) / cfg_.skew_unit_qty;
            if (skew > cfg_.max_skew_ticks) {
                skew = cfg_.max_skew_ticks;
            } else if (skew < -cfg_.max_skew_ticks) {
                skew = -cfg_.max_skew_ticks;
            }
        }

        int64_t target_bid = fair_px - cfg_.half_spread_ticks + skew;
        int64_t target_ask = fair_px + cfg_.half_spread_ticks + skew;

        // Avoid crossing our own resting quote or quoting non-positive price.
        if (target_bid >= tob.ask_price) {
            target_bid = tob.ask_price - 1;
        }
        if (target_ask <= tob.bid_price) {
            target_ask = tob.bid_price + 1;
        }
        if (target_bid <= 0 || target_ask <= target_bid) {
            return;
        }

        const bool allow_bid = (net_pos < cfg_.soft_position_limit);
        const bool allow_ask = (net_pos > -cfg_.soft_position_limit);

        // Bid side quote management
        if (allow_bid) {
            if (active_bid_id_ == 0) {
                out.push(StrategyDecision{
                    .action = QuoteActionKind::NEW_ORDER,
                    .side = protocol::Side::BUY,
                    .orig_clord_id = 0,
                    .price_ticks = target_bid,
                    .qty = cfg_.quote_qty,
                });
            } else if (abs_diff(target_bid, active_bid_px_) >= cfg_.requote_threshold_ticks) {
                out.push(StrategyDecision{
                    .action = QuoteActionKind::REPLACE_ORDER,
                    .side = protocol::Side::BUY,
                    .orig_clord_id = active_bid_id_,
                    .price_ticks = target_bid,
                    .qty = cfg_.quote_qty,
                });
            }
        } else if (active_bid_id_ != 0) {
            out.push(StrategyDecision{
                .action = QuoteActionKind::CANCEL_ORDER,
                .side = protocol::Side::BUY,
                .orig_clord_id = active_bid_id_,
                .price_ticks = 0,
                .qty = 0,
            });
        }

        // Ask side quote management
        if (allow_ask) {
            if (active_ask_id_ == 0) {
                out.push(StrategyDecision{
                    .action = QuoteActionKind::NEW_ORDER,
                    .side = protocol::Side::SELL,
                    .orig_clord_id = 0,
                    .price_ticks = target_ask,
                    .qty = cfg_.quote_qty,
                });
            } else if (abs_diff(target_ask, active_ask_px_) >= cfg_.requote_threshold_ticks) {
                out.push(StrategyDecision{
                    .action = QuoteActionKind::REPLACE_ORDER,
                    .side = protocol::Side::SELL,
                    .orig_clord_id = active_ask_id_,
                    .price_ticks = target_ask,
                    .qty = cfg_.quote_qty,
                });
            }
        } else if (active_ask_id_ != 0) {
            out.push(StrategyDecision{
                .action = QuoteActionKind::CANCEL_ORDER,
                .side = protocol::Side::SELL,
                .orig_clord_id = active_ask_id_,
                .price_ticks = 0,
                .qty = 0,
            });
        }

        if (out.count > 0) {
            last_quote_ns_ = now_ns;
            decisions_emitted_ += out.count;
        }
    }

    void on_order_submitted(protocol::Side side, uint64_t new_clord_id, int64_t price_ticks,
                            uint32_t /*qty*/) noexcept {
        if (side == protocol::Side::BUY) {
            active_bid_id_ = new_clord_id;
            active_bid_px_ = price_ticks;
        } else if (side == protocol::Side::SELL) {
            active_ask_id_ = new_clord_id;
            active_ask_px_ = price_ticks;
        }
    }

    void on_exec_report(const exec::OuchOutboundDecoded& rpt) noexcept {
        switch (rpt.type) {
            case exec::OuchOutboundType::EXECUTED:
                if (rpt.executed.leaves_qty == 0) {
                    clear_if_matches(rpt.executed.client_order_id);
                }
                break;
            case exec::OuchOutboundType::CANCELED:
                if (rpt.canceled.leaves_qty == 0) {
                    clear_if_matches(rpt.canceled.client_order_id);
                }
                break;
            case exec::OuchOutboundType::REJECTED:
                if (rpt.rejected.orig_msg_type ==
                    static_cast<uint8_t>(exec::OuchInboundType::ENTER_ORDER)) {
                    clear_if_matches(rpt.rejected.client_order_id);
                }
                break;
            case exec::OuchOutboundType::REPLACED:
                if (rpt.replaced.orig_client_order_id == active_bid_id_) {
                    active_bid_id_ =
                        (rpt.replaced.leaves_qty > 0) ? rpt.replaced.new_client_order_id : 0;
                    active_bid_px_ = rpt.replaced.price_ticks;
                } else if (rpt.replaced.orig_client_order_id == active_ask_id_) {
                    active_ask_id_ =
                        (rpt.replaced.leaves_qty > 0) ? rpt.replaced.new_client_order_id : 0;
                    active_ask_px_ = rpt.replaced.price_ticks;
                }
                break;
            case exec::OuchOutboundType::ACCEPTED:
                break;
        }
    }

    [[nodiscard]] uint64_t active_bid_id() const noexcept { return active_bid_id_; }
    [[nodiscard]] uint64_t active_ask_id() const noexcept { return active_ask_id_; }
    [[nodiscard]] uint64_t decisions_emitted() const noexcept { return decisions_emitted_; }

private:
    [[nodiscard]] static constexpr int64_t abs_diff(int64_t a, int64_t b) noexcept {
        return (a >= b) ? (a - b) : (b - a);
    }

    void clear_if_matches(uint64_t cid) noexcept {
        if (cid == active_bid_id_) {
            active_bid_id_ = 0;
            active_bid_px_ = 0;
        } else if (cid == active_ask_id_) {
            active_ask_id_ = 0;
            active_ask_px_ = 0;
        }
    }

    MarketMakerConfig cfg_{};
    uint64_t active_bid_id_{0};
    int64_t active_bid_px_{0};
    uint64_t active_ask_id_{0};
    int64_t active_ask_px_{0};
    uint64_t last_quote_ns_{0};
    uint64_t decisions_emitted_{0};
};

static_assert(StrategyConcept<InventorySkewedMarketMaker>);

}  // namespace llts::strategy
