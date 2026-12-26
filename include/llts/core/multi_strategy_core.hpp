#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>

#include "llts/common/platform.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/pretrade_engine.hpp"

namespace llts::core {

// ---------------------------------------------------------------------------------------------
// Multi-strategy isolation inside llts-core:
//   - every strategy has its own budget (risk::RiskLimits: position, open orders, order size,
//     notional, collar, message rate, loss, STP) checked by its own risk::PreTradeRiskEngine -
//     the same engine, checks and priority TradingPipeline's OMS runs (R2-3); one strategy
//     exhausting its budget cannot consume another's;
//   - an account-wide limit sits on top (sum over strategies);
//   - cross-strategy self-trade prevention (STP) against all of the account's resting orders;
//   - mass cancel of one strategy (crash / watchdog) without touching the others;
//   - exec_id de-duplication and worst-case exposure accounting identical to Phase 2:
//     cancel sent != canceled; exposure is released only on a terminal report;
//   - RSK-01/02: optional Tier 1 gate (enable_inline_risk): every NEW additionally passes the
//     Phase 2 InlinePreTradeRisk checks the budget layer does not cover - multi-layer kill gates
//     (global / account / strategy / instrument), price collar + limit up/down, market-data
//     staleness (FLAG_STALE / age) and worst-case exposure including hw_reserved. llts_node
//     always enables it; the budget layer keeps position / STP / throttle bookkeeping.
//   - RSK-10 (Group C): native REPLACE. A replace is one venue message (OUCH Replace / FIX 35=G);
//     the order is PENDING_REPLACE until the venue answers REPLACED (successor takes over) or
//     refuses it (CANCEL_REJECTED on the original). While pending, the worst case of a
//     non-atomic replace is reserved: the original's leaves AND the successor's leaves can both
//     trade (atomic_replace = false, the default), or max(old, new) leaves for an atomic venue.
//     Only one change (cancel or replace) per order may be in flight; a cancel requested during
//     a pending replace is deferred and sent to whichever order survives.
// ---------------------------------------------------------------------------------------------

enum class StrategyState : uint8_t {
    INACTIVE = 0,
    ACTIVE = 1,
    FAULTED = 2,   // crashed / watchdog: no new orders, live orders being mass-canceled
    HALTED = 3,    // operator halt: no new orders, live orders untouched
};

enum class StpPolicy : uint8_t {
    REJECT_INCOMING = 0,  // reject the order that would cross an own resting order
    CANCEL_RESTING = 1,   // cancel the crossing resting order(s), let the incoming one go
};

// R2-3: the per-strategy budget IS the unified risk::RiskLimits; R2-6: short limits are
// magnitudes (max_short_pos = 200 allows -200; a negative value means the same).
using StrategyBudget = risk::RiskLimits;
using AccountLimits = risk::AccountLimits;

enum class CoreOrderState : uint8_t {
    EMPTY = 0,
    PENDING_NEW = 1,
    LIVE = 2,
    PENDING_CANCEL = 3,
    FILLED = 4,
    CANCELED = 5,
    REJECTED = 6,
    // RSK-03: link down / ack timeout / replayed after a core restart - the venue-side state is
    // not known. Exposure stays reserved; any report or a reconciliation resolves it.
    UNKNOWN = 7,
    // RSK-10: a replace of this order is in flight (successor id in repl_clord).
    PENDING_REPLACE = 8,
    // Terminal: the venue confirmed the replace, the successor order carries on.
    REPLACED = 9,
    // Successor id reserved by a pending replace (not live, no exposure of its own yet).
    PENDING_SUCCESSOR = 10,
};

[[nodiscard]] inline constexpr bool is_terminal(CoreOrderState s) noexcept {
    return s == CoreOrderState::FILLED || s == CoreOrderState::CANCELED || s == CoreOrderState::REJECTED ||
           s == CoreOrderState::REPLACED;
}

struct CoreOrder {
    uint64_t clord{0};
    int64_t price{0};
    int64_t qty{0};
    int64_t leaves{0};
    int64_t cum{0};
    uint32_t instrument{0};
    uint16_t strategy{0};
    uint8_t side{0};
    uint8_t venue{0};
    CoreOrderState state{CoreOrderState::EMPTY};
    CoreOrderState prev_state{CoreOrderState::EMPTY};  // state before it became UNKNOWN
    uint64_t sent_ns{0};                                // last NEW / CANCEL / REPLACE dispatch (ack timeout)
    // RSK-10 replace in flight (state PENDING_REPLACE, or UNKNOWN with prev_state PENDING_REPLACE)
    uint64_t repl_clord{0};
    int64_t repl_price{0};
    int64_t repl_qty{0};    // new TOTAL quantity (OUCH / FIX semantics: includes what already traded)
    int64_t repl_extra{0};  // additional exposure reserved while the replace is pending
    uint64_t pred_clord{0}; // PENDING_SUCCESSOR / successor: the order it replaces
    uint64_t root_clord{0}; // ... and the first order of the whole chain; 0: this one
    bool cancel_after_change{false};  // cancel requested while a replace was in flight
    // Core restart: a cancel was decided before the restart, but nobody knows whether it reached the
    // venue. Sent (again) once reconciliation finds the order live there.
    bool cancel_owed{false};
    uint8_t tif{0};
    bool cancel_doubted{false};  // the venue once refused its cancel as "unknown order" (see doubt_cancel)
    // intrusive per-(instrument, side) list of the account's resting orders (for STP)
    int32_t prev{-1};
    int32_t next{-1};
    bool in_book_list{false};
};

struct StrategyStats {
    uint64_t intents{0};
    uint64_t accepted{0};
    uint64_t rejected{0};
    uint64_t rejected_risk{0};
    uint64_t rejected_stp{0};
    uint64_t rejected_throttle{0};
    uint64_t rejected_state{0};
    uint64_t rejected_kill{0};      // Tier 1: multi-layer kill / halt gate
    uint64_t rejected_collar{0};    // Tier 1: price collar / limit up-down
    uint64_t rejected_stale_md{0};  // Tier 1: FLAG_STALE / md age
    uint64_t stp_cancels{0};
    uint64_t fills{0};
    uint64_t mass_canceled{0};
    uint64_t loss_kills{0};
    uint64_t replaces{0};           // REPLACE intents accepted and sent
    uint64_t replaced{0};           // venue confirmed (REPLACED)
    uint64_t replace_refused{0};    // venue refused (CANCEL_REJECTED on a pending replace)
    uint64_t rejected_change{0};    // CANCEL / REPLACE of an order with a change in flight (THROTTLED)
};

// Core -> ord-gw only, in header.flags of a CANCEL: the order has a replace in flight. If the gateway
// still holds that replace back (message limit), it must refuse it now; otherwise this is no message to
// the venue. The cancel itself follows once the replace is answered.
inline constexpr uint16_t kFlagRecallReplace = 0x0100;

// A fill as it was reported, to compare another one with the same ExecID.
struct FillContent {
    uint64_t clord{0};
    int64_t price{0};
    int32_t qty{0};
    int32_t leaves{0};
    uint8_t side{0};
    uint8_t refused{0};  // 1: this content was not counted
    uint8_t pad[6]{};
    uint64_t root{0};  // the first order of the replace chain
};
static_assert(sizeof(FillContent) == 40);

// Why a fill with an ExecID that was used before is neither the same fill nor counted.
enum class ExecConflict : uint32_t {
    NONE = 0,
    CONTENT = 1,     // same order, but another quantity, price, side or remaining quantity
    ORDER_GONE = 2,  // the record of its order was recycled: whether it is the same order cannot be told
    VENUE = 3,       // its order is at another venue
    TOO_MUCH = 4,    // its order had less left than that
};
[[nodiscard]] inline constexpr const char* exec_conflict_text(ExecConflict c) noexcept {
    switch (c) {
        case ExecConflict::NONE: return "none";
        case ExecConflict::CONTENT: return "same order, other content";
        case ExecConflict::ORDER_GONE: return "its order is no longer on record";
        case ExecConflict::VENUE: return "its order is at another venue";
        case ExecConflict::TOO_MUCH: return "more than its order had left";
    }
    return "?";
}
// Fills whose ExecID had been used before; part of the state, so it survives a takeover.
struct ExecReuse {
    uint64_t counted{0};    // fills of another order: counted
    uint64_t conflicts{0};  // not counted: the position may be wrong by them
    uint64_t evicted{0};    // ids that fell out of the full table: their fills would no longer be recognized
    uint64_t exec_id{0};    // the last conflict: its id, time, reason and both contents
    uint64_t ts_ns{0};
    uint64_t reason{0};     // ExecConflict
    FillContent first{}, second{};
};

// Output actions produced by the core for the order gateways.
struct CoreAction {
    enum class Kind : uint8_t { SEND_NEW = 1, SEND_CANCEL = 2, SEND_REPLACE = 3 };
    Kind kind{Kind::SEND_NEW};
    protocol::OrderIntent order{};
};

template <std::size_t MaxStrategies = 16, std::size_t MaxOrders = 16384, std::size_t MaxInstruments = 16,
          bool BranchlessRisk = false>
class MultiStrategyCore {
    static_assert(is_power_of_two(MaxOrders));

public:
    static constexpr std::size_t kHashCap = MaxOrders * 2U;
    static constexpr std::size_t kDedupCap = 65536;
    static constexpr std::size_t kDedupProbe = 64;
    static constexpr uint64_t kRootUnknown = ~0ULL;  // CoreOrder::root_clord of an adopted order
    static constexpr unsigned kVenueMask = 3;  // up to 4 venues

    using Tier1Risk = risk::InlinePreTradeRisk<MaxInstruments, 1, MaxStrategies>;

    MultiStrategyCore()
        : tier1_(std::make_unique<Tier1Risk>()),
          orders_(std::make_unique<CoreOrder[]>(MaxOrders)),
          cancel_ns_(std::make_unique<uint64_t[]>(MaxOrders)),
          index_(std::make_unique<int32_t[]>(kHashCap)),
          index_keys_(std::make_unique<uint64_t[]>(kHashCap)),
          dedup_(std::make_unique<uint64_t[]>(kDedupCap)),
          fills_(std::make_unique<FillContent[]>(kDedupCap)) {
        reset();
    }

    void reset() noexcept {
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            orders_[i] = CoreOrder{};
            cancel_ns_[i] = 0;
        }
        for (std::size_t i = 0; i < kHashCap; ++i) {
            index_[i] = -1;
            index_keys_[i] = 0;
        }
        for (std::size_t i = 0; i < kDedupCap; ++i) {
            dedup_[i] = 0;
            fills_[i] = FillContent{};
        }
        reuse_ = {};
        free_top_ = 0;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            free_list_[i] = static_cast<int32_t>(MaxOrders - 1U - i);
        }
        free_top_ = MaxOrders;
        for (auto& s : strat_) {
            s = StrategySlot{};
        }
        for (auto& a : acct_) {
            a = PosState{};
        }
        venue_pos_ = {};
        ref_px_.fill(0);
        mark_px_.fill(0);
        for (auto& b : book_heads_) {
            b = -1;
        }
        armed_ = false;
        tier1_->reset();
        tier1_->set_global_gate(risk::TradingGateState::HALTED);
        duplicate_execs_ = 0;
        unknown_reports_ = 0;
        live_orders_ = 0;
        unknown_orders_ = 0;
        rate_ready_ns_ = 0;
        recall_replaces_ = false;
    }

    void configure_strategy(uint16_t sid, const StrategyBudget& b) noexcept {
        if (sid >= MaxStrategies) {
            return;
        }
        StrategySlot& s = strat_[sid];
        s.risk.configure(b);
        // The armed gate of every slot engine follows the core's ARM / DISARM (RSK-07: the
        // core starts LOCKED), not the trading_armed field of the limits.
        s.risk.set_armed(armed_);
        s.state = StrategyState::ACTIVE;
    }

    // Live limit update (control plane): keeps the strategy's kill flag and rate tokens.
    void update_strategy_limits(uint16_t sid, const StrategyBudget& b) noexcept {
        if (sid < MaxStrategies) {
            strat_[sid].risk.update(b);
            strat_[sid].risk.set_armed(armed_);
        }
    }
    [[nodiscard]] const StrategyBudget& strategy_limits(uint16_t sid) const noexcept {
        return strat_[sid].risk.limits();
    }
    // Message limits above the strategies' own (account, connection): no NEW / REPLACE before `ns`.
    // 0 = no limit. Set by the owner of those limits before on_intent().
    void set_rate_gate(uint64_t ns) noexcept { rate_ready_ns_ = ns; }
    // The gateway may hold a REPLACE back: an order that must be canceled meanwhile asks for it back.
    void set_recall_replaces(bool on) noexcept { recall_replaces_ = on; }
    // Valid right after on_intent() refused a NEW / REPLACE with THROTTLED: when the rate limits
    // admit the next message. 0: refused because the order has a change in flight.
    [[nodiscard]] uint64_t throttled_until_ns() const noexcept { return throttled_until_ns_; }

    [[nodiscard]] bool strategy_killed(uint16_t sid) const noexcept {
        return sid < MaxStrategies && strat_[sid].risk.killed();
    }
    void clear_strategy_kill(uint16_t sid) noexcept {
        if (sid < MaxStrategies) {
            strat_[sid].risk.clear_kill();
        }
    }

    // Collar reference (BBO mid, ticks) for one instrument; 0 = unknown, collar skipped.
    void set_reference_price(uint32_t inst, int64_t mid_ticks) noexcept {
        if (inst < MaxInstruments) {
            ref_px_[inst] = mid_ticks;
        }
    }
    [[nodiscard]] int64_t reference_price(uint32_t inst) const noexcept {
        return inst < MaxInstruments ? ref_px_[inst] : 0;
    }

    // Loss limit: mark every strategy's position in `inst` at `mid_ticks`; a strategy whose
    // cash + pos * mid (summed over instruments with a known mark) is at or below
    // -max_loss_ticks has its kill flag tripped and its live orders canceled. Returns the
    // number of strategies killed now.
    template <typename Emit>
    uint32_t mark_to_market(uint32_t inst, int64_t mid_ticks, Emit&& emit) noexcept {
        if (inst >= MaxInstruments || mid_ticks <= 0) {
            return 0;
        }
        mark_px_[inst] = mid_ticks;
        uint32_t n = 0;
        for (uint16_t sid = 0; sid < MaxStrategies; ++sid) {
            n += check_loss(sid, emit) ? 1U : 0U;
        }
        return n;
    }
    [[nodiscard]] int64_t strategy_pnl_ticks(uint16_t sid) const noexcept {
        const StrategySlot& s = strat_[sid];
        __int128 pnl = 0;
        for (std::size_t i = 0; i < MaxInstruments; ++i) {
            pnl += static_cast<__int128>(s.pos[i].cash);
            if (mark_px_[i] > 0) {
                pnl += static_cast<__int128>(s.pos[i].pos) * mark_px_[i];
            }
        }
        return static_cast<int64_t>(pnl);
    }

    void set_account_limits(const AccountLimits& l) noexcept { acct_limits_ = l; }
    [[nodiscard]] const AccountLimits& account_limits() const noexcept { return acct_limits_; }
    void set_stp_policy(StpPolicy p) noexcept { stp_policy_ = p; }
    void set_trading_armed(bool armed) noexcept {
        armed_ = armed;
        for (auto& st : strat_) {
            st.risk.set_armed(armed);
        }
        tier1_->set_global_gate(armed ? risk::TradingGateState::ACTIVE : risk::TradingGateState::HALTED);
    }
    [[nodiscard]] bool trading_armed() const noexcept { return armed_; }

    // ---------------- RSK-01/02: Tier 1 inline pre-trade gate ----------------
    void enable_inline_risk(bool on) noexcept { tier1_on_ = on; }
    [[nodiscard]] bool inline_risk_enabled() const noexcept { return tier1_on_; }
    // Collar / limit band / size / worst-case position (incl. hw_reserved) / md age per
    // instrument. STP and throttling stay in the budget layer (the Tier 1 copies are disabled).
    void configure_instrument_risk(uint32_t inst, risk::InstrumentRiskConfig cfg) noexcept {
        cfg.stp_enabled = false;
        tier1_->configure_instrument(inst, cfg);
    }
    // Reference price + freshness. `stale` = FLAG_STALE seen or the feed is not BOOK_SYNCED.
    void on_market_data(uint32_t inst, int64_t ref_price_ticks, uint64_t now_ns, bool stale) noexcept {
        tier1_->on_market_data(inst, ref_price_ticks, now_ns,
                               stale ? risk::MdHealthState::STALE : risk::MdHealthState::VALID);
    }
    void set_md_stale(uint32_t inst) noexcept { tier1_->set_md_health(inst, risk::MdHealthState::STALE); }
    void set_hw_reserved(uint32_t inst, int64_t hw_buy, int64_t hw_sell) noexcept {
        tier1_->set_hw_reserved(inst, hw_buy, hw_sell);
    }
    void set_account_gate(risk::TradingGateState st) noexcept { tier1_->set_account_gate(0, st); }
    void set_strategy_gate(uint16_t sid, risk::TradingGateState st) noexcept { tier1_->set_strategy_gate(sid, st); }
    void set_instrument_gate(uint32_t inst, risk::TradingGateState st) noexcept {
        tier1_->set_instrument_gate(inst, st);
    }
    [[nodiscard]] const Tier1Risk& inline_risk() const noexcept { return *tier1_; }

    void set_strategy_state(uint16_t sid, StrategyState st) noexcept {
        if (sid < MaxStrategies) {
            strat_[sid].state = st;
        }
    }
    [[nodiscard]] StrategyState strategy_state(uint16_t sid) const noexcept {
        return sid < MaxStrategies ? strat_[sid].state : StrategyState::INACTIVE;
    }

    // Risk-check one strategy intent. NEW: accepted orders are registered PENDING_NEW and a
    // SEND_NEW action is emitted. CANCEL: PENDING_CANCEL + SEND_CANCEL (no exposure released).
    // `emit(const CoreAction&)` receives every gateway action (including STP cancels).
    template <typename Emit>
    protocol::RejectReason on_intent(const protocol::OrderIntent& in, uint64_t now_ns, Emit&& emit) noexcept {
        const uint16_t sid = in.strategy_id;
        if (LLTS_UNLIKELY(sid >= MaxStrategies || in.instrument_id >= MaxInstruments)) {
            return protocol::RejectReason::INVALID_QTY;
        }
        StrategySlot& s = strat_[sid];
        ++s.stats.intents;
        const auto action = static_cast<protocol::OrderAction>(in.action);
        if (action == protocol::OrderAction::CANCEL) {
            return request_cancel(in.orig_client_order_id != 0 ? in.orig_client_order_id : in.client_order_id, sid,
                                  emit);
        }
        if (action == protocol::OrderAction::REPLACE) {
            return request_replace(in, now_ns, emit);
        }
        if (action != protocol::OrderAction::NEW) {
            return reject(s, protocol::RejectReason::INVALID_ACTION, s.stats.rejected_risk);
        }
        if (LLTS_UNLIKELY(!armed_)) {
            return reject(s, protocol::RejectReason::TRADING_LOCKED, s.stats.rejected_state);
        }
        if (LLTS_UNLIKELY(s.state != StrategyState::ACTIVE)) {
            return reject(s, protocol::RejectReason::STRATEGY_FAULTED, s.stats.rejected_state);
        }
        const int64_t qty = in.qty;
        const auto side = static_cast<protocol::Side>(in.side);
        const protocol::RejectReason gate = s.risk.check_gates();
        if (gate != protocol::RejectReason::NONE) {
            return reject(s, gate, s.stats.rejected_state);
        }
        // Same engine, checks and priority as the pipeline OMS; the core supplies its own ledgers
        // (strategy exposure, account limit as the parent, account-wide resting orders for STP).
        PosState& sp = s.pos[in.instrument_id];
        PosState& ap = acct_[in.instrument_id];
        const risk::OrderCheck c{.side = side,
                                 .price_ticks = in.price_ticks,
                                 .qty = qty,
                                 .reserve = qty,
                                 .ref_price_ticks = ref_px_[in.instrument_id],
                                 .open_orders = s.open_orders,
                                 .count_open = true,
                                 .duplicate = in.client_order_id == 0 || find(in.client_order_id) >= 0,
                                 .parent_fits = !risk::rules::valid_side(side) ||
                                                risk::rules::position_fits(acct_limits_.max_long_pos,
                                                                           acct_limits_.max_short_pos,
                                                                           risk::Exposure{ap.pos, ap.pending_buy,
                                                                                          ap.pending_sell},
                                                                           side, qty)};
        // REJECT_INCOMING: a crossing order is refused (SELF_TRADE). CANCEL_RESTING: it passes and
        // the crossing resting orders are canceled below.
        const bool stp = s.risk.limits().self_trade_prevention;
        auto crosses = [&]() noexcept {
            return stp_policy_ == StpPolicy::REJECT_INCOMING && crosses_own(in.instrument_id, side, in.price_ticks);
        };
        protocol::RejectReason rej = s.risk.template check_order<BranchlessRisk>(
            c, risk::Exposure{sp.pos, sp.pending_buy, sp.pending_sell}, now_ns, crosses);
        if (rej == protocol::RejectReason::NONE && now_ns < rate_ready_ns_) [[unlikely]] {
            rej = protocol::RejectReason::THROTTLED;
        }
        if (rej != protocol::RejectReason::NONE) {
            throttled_until_ns_ = rej == protocol::RejectReason::THROTTLED ? next_message_ns(s) : 0;
            return reject(s, rej,
                          rej == protocol::RejectReason::THROTTLED    ? s.stats.rejected_throttle
                          : rej == protocol::RejectReason::SELF_TRADE ? s.stats.rejected_stp
                                                                      : s.stats.rejected_risk);
        }
        // Tier 1 (RSK-01/02, llts_node): the extra layers the shared engine does not cover -
        // multi-layer kill gates, limit up/down band, market-data staleness, hw_reserved
        // exposure - after the shared checks, before anything is reserved or canceled.
        if (tier1_on_) {
            // Tier 1 sees the account's exposure as tracked here (single account 0).
            tier1_->set_position_state(in.instrument_id, ap.pos, ap.pending_buy, ap.pending_sell);
            const risk::RiskOrderRequest req{
                .client_order_id = in.client_order_id,
                .orig_client_order_id = 0,
                .now_ns = now_ns,
                .price_ticks = in.price_ticks,
                .qty = qty,
                .orig_order_leaves_qty = 0,
                .instrument_id = in.instrument_id,
                .account_id = 0,
                .strategy_id = sid,
                .side = side,
                .action = protocol::OrderAction::NEW,
            };
            const risk::RiskRejectMask m = tier1_->evaluate(req);
            if (m != risk::kRiskOk) {
                if ((m & (risk::kRiskRejectHalted | risk::kRiskRejectReduceOnly)) != 0) {
                    return reject(s, protocol::RejectReason::KILL_SWITCH, s.stats.rejected_kill);
                }
                if ((m & risk::kRiskRejectStaleMd) != 0) {
                    return reject(s, protocol::RejectReason::RISK_LIMIT, s.stats.rejected_stale_md);
                }
                if ((m & risk::kRiskRejectPriceCollar) != 0) {
                    return reject(s, protocol::RejectReason::INVALID_PRICE, s.stats.rejected_collar);
                }
                return reject(s, protocol::RejectReason::RISK_LIMIT, s.stats.rejected_risk);
            }
        }
        const int32_t idx = alloc();
        if (idx < 0) {
            return reject(s, protocol::RejectReason::RISK_LIMIT, s.stats.rejected_risk);
        }
        if (stp && stp_policy_ == StpPolicy::CANCEL_RESTING) {
            cancel_crossing(in.instrument_id, side, in.price_ticks, emit);
        }
        s.risk.on_accepted(now_ns);
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        o = CoreOrder{};
        o.clord = in.client_order_id;
        o.price = in.price_ticks;
        o.qty = qty;
        o.leaves = qty;
        o.instrument = in.instrument_id;
        o.strategy = sid;
        o.side = in.side;
        o.venue = static_cast<uint8_t>(in.header.src_id);
        o.tif = in.tif;
        o.state = CoreOrderState::PENDING_NEW;
        o.sent_ns = now_ns;
        insert_index(o.clord, idx);
        book_link(idx);
        if (side == protocol::Side::BUY) {
            sp.pending_buy += qty;
            ap.pending_buy += qty;
        } else {
            sp.pending_sell += qty;
            ap.pending_sell += qty;
        }
        ++s.open_orders;
        ++live_orders_;
        ++s.stats.accepted;
        CoreAction act{CoreAction::Kind::SEND_NEW, in};
        emit(act);
        return protocol::RejectReason::NONE;
    }

    // Const preview of the shared pre-trade checks of a NEW (TradingPipeline::dry_run cache
    // warming): same gates and RiskEngine::check_order as on_intent, but nothing is reserved,
    // counted or rate-limited. Tier 1 is not evaluated.
    [[nodiscard]] protocol::RejectReason preview_new(const protocol::OrderIntent& in, uint64_t now_ns) const noexcept {
        const uint16_t sid = in.strategy_id;
        if (sid >= MaxStrategies || in.instrument_id >= MaxInstruments) {
            return protocol::RejectReason::INVALID_QTY;
        }
        const StrategySlot& s = strat_[sid];
        if (!armed_) {
            return protocol::RejectReason::TRADING_LOCKED;
        }
        if (s.state != StrategyState::ACTIVE) {
            return protocol::RejectReason::STRATEGY_FAULTED;
        }
        const protocol::RejectReason gate = s.risk.check_gates();
        if (gate != protocol::RejectReason::NONE) {
            return gate;
        }
        const auto side = static_cast<protocol::Side>(in.side);
        const PosState& sp = s.pos[in.instrument_id];
        const PosState& ap = acct_[in.instrument_id];
        const risk::OrderCheck c{.side = side,
                                 .price_ticks = in.price_ticks,
                                 .qty = in.qty,
                                 .reserve = in.qty,
                                 .ref_price_ticks = ref_px_[in.instrument_id],
                                 .open_orders = s.open_orders,
                                 .count_open = true,
                                 .duplicate = false,
                                 .parent_fits = !risk::rules::valid_side(side) ||
                                                risk::rules::position_fits(acct_limits_.max_long_pos,
                                                                           acct_limits_.max_short_pos,
                                                                           risk::Exposure{ap.pos, ap.pending_buy,
                                                                                          ap.pending_sell},
                                                                           side, in.qty)};
        auto crosses = [&]() noexcept {
            return s.risk.limits().self_trade_prevention && stp_policy_ == StpPolicy::REJECT_INCOMING &&
                   crosses_own(in.instrument_id, side, in.price_ticks);
        };
        return s.risk.template check_order<BranchlessRisk>(
            c, risk::Exposure{sp.pos, sp.pending_buy, sp.pending_sell}, now_ns, crosses);
    }

    // The requester may still know the order by an id the venue has already replaced (its CANCEL
    // crossed the REPLACED) or by a successor id the venue has not confirmed yet: the cancel
    // always goes to the order that carries on, never nowhere.
    template <typename Emit>
    protocol::RejectReason request_cancel(uint64_t clord, uint16_t requester, Emit&& emit) noexcept {
        int32_t idx = find(clord);
        if (idx < 0) {
            return protocol::RejectReason::UNKNOWN_ORDER;
        }
        if (requester < MaxStrategies && orders_[static_cast<std::size_t>(idx)].strategy != requester) {
            return protocol::RejectReason::UNKNOWN_ORDER;  // isolation: cannot cancel others' orders
        }
        idx = surviving(idx);
        if (idx < 0) {
            return protocol::RejectReason::NONE;  // finished
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (o.state == CoreOrderState::PENDING_CANCEL ||
            (o.state == CoreOrderState::UNKNOWN && o.prev_state == CoreOrderState::PENDING_CANCEL)) {
            return protocol::RejectReason::NONE;
        }
        if (o.state == CoreOrderState::PENDING_REPLACE ||
            (o.state == CoreOrderState::UNKNOWN && o.prev_state == CoreOrderState::PENDING_REPLACE)) {
            defer_cancel(o, emit);
            return protocol::RejectReason::NONE;
        }
        if (o.state == CoreOrderState::UNKNOWN) {
            o.prev_state = CoreOrderState::PENDING_CANCEL;  // stays UNKNOWN until resolved
        } else {
            o.state = CoreOrderState::PENDING_CANCEL;
        }
        send_cancel(o, emit);
        return protocol::RejectReason::NONE;
    }

    // RSK-10: native REPLACE (in.orig_client_order_id -> in.client_order_id, new price and new
    // TOTAL quantity). Same gates and checks as a NEW (rate token, collar, size, notional,
    // worst-case position incl. the pending replace reserve, STP at the new price, Tier 1);
    // emits SEND_REPLACE. The original stays PENDING_REPLACE until the venue answers.
    template <typename Emit>
    protocol::RejectReason request_replace(const protocol::OrderIntent& in, uint64_t now_ns, Emit&& emit) noexcept {
        const uint16_t sid = in.strategy_id;
        StrategySlot& s = strat_[sid];
        const int32_t idx = find(in.orig_client_order_id);
        if (idx < 0) {
            return reject(s, protocol::RejectReason::UNKNOWN_ORDER, s.stats.rejected_state);
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (o.strategy != sid || is_terminal(o.state) || o.state == CoreOrderState::PENDING_SUCCESSOR) {
            return reject(s, protocol::RejectReason::UNKNOWN_ORDER, s.stats.rejected_state);
        }
        if (o.state != CoreOrderState::LIVE && o.state != CoreOrderState::PENDING_NEW) {
            // PENDING_CANCEL / PENDING_REPLACE / UNKNOWN: one change at a time (no re-pricing
            // of a pending replace).
            throttled_until_ns_ = 0;
            return reject(s, protocol::RejectReason::THROTTLED, s.stats.rejected_change);
        }
        if (LLTS_UNLIKELY(!armed_)) {
            return reject(s, protocol::RejectReason::TRADING_LOCKED, s.stats.rejected_state);
        }
        if (LLTS_UNLIKELY(s.state != StrategyState::ACTIVE)) {
            return reject(s, protocol::RejectReason::STRATEGY_FAULTED, s.stats.rejected_state);
        }
        const protocol::RejectReason gate = s.risk.check_gates();
        if (gate != protocol::RejectReason::NONE) {
            return reject(s, gate, s.stats.rejected_state);
        }
        const auto side = static_cast<protocol::Side>(o.side);
        const int64_t new_leaves = in.qty - o.cum;
        const int64_t extra = replace_reserve(o.leaves, new_leaves);
        PosState& sp = s.pos[o.instrument];
        PosState& ap = acct_[o.instrument];
        const risk::OrderCheck c{.side = side,
                                 .price_ticks = in.price_ticks,
                                 .qty = in.qty,
                                 .reserve = extra,
                                 .ref_price_ticks = ref_px_[o.instrument],
                                 .open_orders = s.open_orders,
                                 .count_open = false,
                                 .duplicate = in.client_order_id == 0 || find(in.client_order_id) >= 0,
                                 .parent_fits = extra == 0 ||
                                                risk::rules::position_fits(acct_limits_.max_long_pos,
                                                                           acct_limits_.max_short_pos,
                                                                           risk::Exposure{ap.pos, ap.pending_buy,
                                                                                          ap.pending_sell},
                                                                           side, extra)};
        if (new_leaves <= 0) {
            return reject(s, protocol::RejectReason::INVALID_QTY, s.stats.rejected_risk);
        }
        const bool stp = s.risk.limits().self_trade_prevention;
        auto crosses = [&]() noexcept {
            return stp_policy_ == StpPolicy::REJECT_INCOMING && crosses_own(o.instrument, side, in.price_ticks);
        };
        protocol::RejectReason rej = s.risk.template check_order<BranchlessRisk>(
            c, risk::Exposure{sp.pos, sp.pending_buy, sp.pending_sell}, now_ns, crosses);
        if (rej == protocol::RejectReason::NONE && now_ns < rate_ready_ns_) [[unlikely]] {
            rej = protocol::RejectReason::THROTTLED;
        }
        if (rej != protocol::RejectReason::NONE) {
            throttled_until_ns_ = rej == protocol::RejectReason::THROTTLED ? next_message_ns(s) : 0;
            return reject(s, rej,
                          rej == protocol::RejectReason::THROTTLED    ? s.stats.rejected_throttle
                          : rej == protocol::RejectReason::SELF_TRADE ? s.stats.rejected_stp
                                                                      : s.stats.rejected_risk);
        }
        if (tier1_on_) {
            tier1_->set_position_state(o.instrument, ap.pos, ap.pending_buy, ap.pending_sell);
            const risk::RiskOrderRequest req{
                .client_order_id = in.client_order_id,
                .orig_client_order_id = o.clord,
                .now_ns = now_ns,
                .price_ticks = in.price_ticks,
                .qty = new_leaves,
                .orig_order_leaves_qty = o.leaves,
                .instrument_id = o.instrument,
                .account_id = 0,
                .strategy_id = sid,
                .side = side,
                .action = protocol::OrderAction::REPLACE,
            };
            const risk::RiskRejectMask m = tier1_->evaluate(req);
            if (m != risk::kRiskOk) {
                if ((m & (risk::kRiskRejectHalted | risk::kRiskRejectReduceOnly)) != 0) {
                    return reject(s, protocol::RejectReason::KILL_SWITCH, s.stats.rejected_kill);
                }
                if ((m & risk::kRiskRejectStaleMd) != 0) {
                    return reject(s, protocol::RejectReason::RISK_LIMIT, s.stats.rejected_stale_md);
                }
                if ((m & risk::kRiskRejectPriceCollar) != 0) {
                    return reject(s, protocol::RejectReason::INVALID_PRICE, s.stats.rejected_collar);
                }
                return reject(s, protocol::RejectReason::RISK_LIMIT, s.stats.rejected_risk);
            }
        }
        const int32_t sidx = alloc();
        if (sidx < 0) {
            return reject(s, protocol::RejectReason::RISK_LIMIT, s.stats.rejected_risk);
        }
        if (stp && stp_policy_ == StpPolicy::CANCEL_RESTING) {
            cancel_crossing(o.instrument, side, in.price_ticks, emit);
        }
        s.risk.on_accepted(now_ns);
        // Successor id is reserved now: a report for it (even one overtaking REPLACED) resolves.
        CoreOrder& succ = orders_[static_cast<std::size_t>(sidx)];
        succ = CoreOrder{};
        succ.clord = in.client_order_id;
        succ.price = in.price_ticks;
        succ.qty = in.qty;
        succ.instrument = o.instrument;
        succ.strategy = sid;
        succ.side = o.side;
        succ.venue = o.venue;
        succ.tif = in.tif;
        succ.state = CoreOrderState::PENDING_SUCCESSOR;
        succ.pred_clord = o.clord;
        succ.root_clord = o.root_clord != 0 ? o.root_clord : o.clord;
        insert_index(succ.clord, sidx);
        // o may have moved? No: orders_ is a fixed array, references stay valid.
        o.state = CoreOrderState::PENDING_REPLACE;
        o.repl_clord = in.client_order_id;
        o.repl_price = in.price_ticks;
        o.repl_qty = in.qty;
        o.repl_extra = extra;
        o.cancel_after_change = false;
        o.sent_ns = now_ns;
        reserve(sp, ap, side == protocol::Side::BUY, extra);
        ++s.stats.replaces;
        ++s.stats.accepted;
        CoreAction act{};
        act.kind = CoreAction::Kind::SEND_REPLACE;
        act.order = in;
        act.order.header.src_id = o.venue;
        act.order.side = o.side;
        act.order.instrument_id = o.instrument;
        emit(act);
        return protocol::RejectReason::NONE;
    }

    void set_atomic_replace(bool atomic) noexcept { atomic_replace_ = atomic; }
    [[nodiscard]] bool atomic_replace() const noexcept { return atomic_replace_; }

    // Strategy crashed or hung: block new orders and cancel every live order it owns.
    // Positions stay on the books (they are real); exposure is released as cancels confirm.
    template <typename Emit>
    uint32_t mass_cancel_strategy(uint16_t sid, Emit&& emit) noexcept {
        if (sid >= MaxStrategies) {
            return 0;
        }
        strat_[sid].state = StrategyState::FAULTED;
        uint32_t n = 0;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            CoreOrder& o = orders_[i];
            if (o.strategy == sid && mark_cancel_sent(o, emit)) {
                send_cancel(o, emit);
                ++n;
            }
        }
        strat_[sid].stats.mass_canceled += n;
        return n;
    }

    // Kill switch for one strategy (pipeline kill switch / operator): trips its kill flag (every
    // later NEW / REPLACE is refused with KILL_SWITCH, cancels still pass) and, optionally,
    // cancels its live orders. The strategy stays ACTIVE. Returns cancels emitted now.
    template <typename Emit>
    uint32_t kill_strategy(uint16_t sid, bool mass_cancel, Emit&& emit) noexcept {
        if (sid >= MaxStrategies) {
            return 0;
        }
        strat_[sid].risk.trip_kill();
        return mass_cancel ? cancel_strategy(sid, emit) : 0;
    }

    // Cancel every live order of one strategy (orders with a replace in flight are canceled as
    // soon as it resolves) without changing its state or kill flag. Returns cancels emitted now.
    template <typename Emit>
    uint32_t cancel_strategy(uint16_t sid, Emit&& emit) noexcept {
        if (sid >= MaxStrategies) {
            return 0;
        }
        uint32_t n = 0;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            CoreOrder& o = orders_[i];
            if (o.strategy == sid && mark_cancel_sent(o, emit)) {
                send_cancel(o, emit);
                ++n;
            }
        }
        strat_[sid].stats.mass_canceled += n;
        return n;
    }

    // A stopped strategy: its process is down, a limit killed it, or its gate is closed. It opens nothing.
    [[nodiscard]] bool strategy_stopped(uint16_t sid) const noexcept {
        return sid < MaxStrategies && (strat_[sid].state == StrategyState::FAULTED || strat_[sid].risk.killed() ||
                                       tier1_->strategy_gate(sid) == risk::TradingGateState::HALTED);
    }
    // Orders of stopped strategies that work at the venue without a cancel on its way: the venue refused
    // it, or the order turned up after the stop. They are canceled (again), a refused one every `retry_ns`.
    template <typename Emit>
    uint32_t cancel_stopped(uint64_t now_ns, uint64_t retry_ns, Emit&& emit) noexcept {
        uint32_t n = 0;
        if (!stopped_with_orders()) {
            return n;
        }
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            CoreOrder& o = orders_[i];
            if (left_by_stopped(o, now_ns, retry_ns) && mark_cancel_sent(o, emit)) {
                send_cancel(o, emit);
                ++strat_[o.strategy].stats.mass_canceled;
                ++n;
            }
        }
        return n;
    }
    [[nodiscard]] bool stopped_cancel_due(uint64_t now_ns, uint64_t retry_ns) const noexcept {
        const bool any = stopped_with_orders();
        for (std::size_t i = 0; any && i < MaxOrders; ++i) {
            if (left_by_stopped(orders_[i], now_ns, retry_ns)) {
                return true;
            }
        }
        return false;
    }

    // Loss limit re-evaluated at the last mark of every instrument (after a fill).
    template <typename Emit>
    uint32_t recheck_loss(Emit&& emit) noexcept {
        uint32_t n = 0;
        for (uint16_t sid = 0; sid < MaxStrategies; ++sid) {
            n += check_loss(sid, emit) ? 1U : 0U;
        }
        return n;
    }

    template <typename Emit>
    uint32_t mass_cancel_all(Emit&& emit) noexcept {
        uint32_t n = 0;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            CoreOrder& o = orders_[i];
            if (mark_cancel_sent(o, emit)) {
                send_cancel(o, emit);
                ++n;
            }
        }
        return n;
    }

    // ---------------- RSK-03: UNKNOWN (link down / ack timeout / unreconciled replay) ----------------

    // Session to `venue` lost (ord-gw crash / logout): every non-terminal order routed there
    // becomes UNKNOWN. Returns the number of orders newly marked.
    uint32_t mark_venue_unknown(uint8_t venue) noexcept {
        uint32_t n = 0;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            CoreOrder& o = orders_[i];
            if (o.venue == venue && to_unknown(o)) {
                ++n;
            }
        }
        return n;
    }
    // Every non-terminal order (core restarted from its journal: nothing is known until the
    // gateways' views have been reconciled). A cancel the dead core had decided on is owed: it may
    // have died before sending it, and the gateways refuse whatever it left in the order rings.
    uint32_t mark_all_unknown() noexcept {
        uint32_t n = 0;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            CoreOrder& o = orders_[i];
            n += to_unknown(o) ? 1U : 0U;
            if (o.state == CoreOrderState::UNKNOWN && o.prev_state == CoreOrderState::PENDING_CANCEL) {
                o.cancel_owed = true;  // (a replace in flight carries cancel_after_change instead)
            }
        }
        return n;
    }
    // Reconciliation found the order live at the venue: send the cancel it is owed, if any.
    template <typename Emit>
    bool send_owed_cancel(uint64_t clord, Emit&& emit) noexcept {
        const int32_t idx = find(clord);
        if (idx < 0) {
            return false;
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (!o.cancel_owed || is_terminal(o.state) || o.state == CoreOrderState::PENDING_SUCCESSOR) {
            return false;
        }
        o.state = CoreOrderState::PENDING_CANCEL;
        send_cancel(o, emit);
        return true;
    }
    // Time of the input being applied (recorded, so a replay sees the same). 0 = unknown, ignored.
    void set_now(uint64_t now_ns) noexcept {
        if (now_ns != 0) {
            now_ns_ = now_ns;
        }
    }
    [[nodiscard]] uint64_t now() const noexcept { return now_ns_; }
    // PENDING_NEW / PENDING_CANCEL / PENDING_REPLACE without any venue answer for `timeout_ns`. A
    // cancel that times out may be lost: it is owed again if reconciliation finds the order live.
    // Returns a bit set of the venues that got new UNKNOWN orders (bit v = venue v), so the caller
    // can reconcile exactly those.
    // `held_since[v]`: a cancel decided at that time or later may still wait in the gateway of venue v
    // for a message limit. It has not been sent, so its answer is not late.
    static constexpr std::array<uint64_t, 2> kNoneHeld{~0ULL, ~0ULL};
    uint32_t mark_ack_timeouts(uint64_t now_ns, uint64_t timeout_ns,
                               const std::array<uint64_t, 2>& held_since = kNoneHeld) noexcept {
        uint32_t venues = 0;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            CoreOrder& o = orders_[i];
            if (cancel_held(i, held_since)) {
                o.sent_ns = std::max(o.sent_ns, now_ns);
                continue;
            }
            if (ack_overdue(o, now_ns, timeout_ns) && to_unknown(o)) {
                o.cancel_owed |= o.prev_state == CoreOrderState::PENDING_CANCEL;
                venues |= 1U << (o.venue & 31U);
            }
        }
        return venues;
    }
    // Whether mark_ack_timeouts() has something to do: an answer is overdue, or the clock of a cancel
    // the gateway still holds has to move on. That is done well before the timeout, because the cancel
    // may be sent just after, and its answer then gets what is left of it.
    [[nodiscard]] bool ack_scan_due(uint64_t now_ns, uint64_t timeout_ns,
                                    const std::array<uint64_t, 2>& held_since) const noexcept {
        for (std::size_t i = 0; live_orders_ != 0 && i < MaxOrders; ++i) {
            if (ack_overdue(orders_[i], now_ns, cancel_held(i, held_since) ? timeout_ns / 4 : timeout_ns)) {
                return true;
            }
        }
        return false;
    }
    // The venue refused the cancel because it does not know the order, which is open here. Either it just
    // ended and the report is on its way, or it never got there. The cancel stays unanswered: overdue at
    // `due_ns`, then reconciled (and sent again if the order is there). Only the first time.
    bool doubt_cancel(uint64_t clord, uint64_t due_ns, uint64_t timeout_ns) noexcept {
        const int32_t idx = find(clord);
        if (idx < 0) {
            return false;
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        const bool unknown = o.state == CoreOrderState::UNKNOWN && o.prev_state == CoreOrderState::PENDING_CANCEL;
        if (o.cancel_doubted || (o.state != CoreOrderState::PENDING_CANCEL && !unknown) || due_ns <= timeout_ns) {
            return false;
        }
        o.cancel_doubted = true;
        o.cancel_owed = true;  // refused, so any reconciliation that finds the order sends it again
        cancel_ns_[static_cast<std::size_t>(idx)] = 0;  // no gateway holds it back any more
        o.sent_ns = due_ns - timeout_ns;
        return true;
    }
    // A cancel just sent is held to a message limit: decided at `decided_ns`, it can go at `due_ns`.
    void cancel_delayed(uint64_t clord, uint64_t decided_ns, uint64_t due_ns) noexcept {
        if (const int32_t idx = find(clord); idx >= 0) {
            cancel_ns_[static_cast<std::size_t>(idx)] = decided_ns;
            orders_[static_cast<std::size_t>(idx)].sent_ns = due_ns;
        }
    }
    // Reconciliation found the order in the gateway's live view: it exists, restore the state it
    // had before it became UNKNOWN. Returns true if it was UNKNOWN.
    bool resolve_unknown_live(uint64_t clord) noexcept {
        const int32_t idx = find(clord);
        if (idx < 0) {
            return false;
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (o.state != CoreOrderState::UNKNOWN) {
            return false;
        }
        leave_unknown(o, resume_state(o));
        return true;
    }
    [[nodiscard]] uint64_t unknown_orders() const noexcept { return unknown_orders_; }

    // Apply one execution report. Returns false for duplicates / unknown orders.
    // `emit` receives the cancels deferred while a replace was in flight (RSK-10).
    bool on_exec(const protocol::ExecutionReport& r) noexcept {
        return on_exec(r, [](const CoreAction&) noexcept {});
    }

    template <typename Emit>
    bool on_exec(const protocol::ExecutionReport& r, Emit&& emit) noexcept {
        const auto et = static_cast<protocol::ExecType>(r.exec_type);
        const int32_t idx = find(r.client_order_id);
        if (et != protocol::ExecType::REPLACED && r.exec_id != 0 && !admit_exec(r, idx)) {
            return false;
        }
        if (idx < 0) {
            ++unknown_reports_;
            return false;
        }
        CoreOrder* op = &orders_[static_cast<std::size_t>(idx)];
        if (op->state == CoreOrderState::PENDING_SUCCESSOR) {
            // A report on the successor overtook REPLACED (or refused the replacement id).
            const int32_t pidx = find(op->pred_clord);
            if (pidx < 0) {
                return false;
            }
            if (et == protocol::ExecType::NEW_ACK || et == protocol::ExecType::NONE) {
                return true;
            }
            if (et == protocol::ExecType::REJECTED || et == protocol::ExecType::CANCEL_REJECTED) {
                return refuse_replace(pidx, emit);
            }
            int64_t succ_leaves = r.leaves_qty;
            if (et == protocol::ExecType::PARTIAL_FILL || et == protocol::ExecType::FILL) {
                succ_leaves += r.last_qty;
            } else if (et == protocol::ExecType::CANCELED || et == protocol::ExecType::EXPIRED) {
                succ_leaves = r.last_qty > 0 ? r.last_qty : 0;
            }
            if (!complete_replace(pidx, succ_leaves, 0, emit)) {
                return false;
            }
            op = &orders_[static_cast<std::size_t>(idx)];
        }
        CoreOrder& o = *op;
        if (is_terminal(o.state)) {
            return late_fill(o, r);
        }
        StrategySlot& s = strat_[o.strategy];
        PosState& sp = s.pos[o.instrument];
        PosState& ap = acct_[o.instrument];
        const bool buy = o.side == static_cast<uint8_t>(protocol::Side::BUY);
        if (o.state == CoreOrderState::UNKNOWN && et != protocol::ExecType::NONE) {
            // Any venue answer resolves UNKNOWN; terminal reports close it below.
            leave_unknown(o, resume_state(o));
        }
        switch (et) {
            case protocol::ExecType::NEW_ACK:
                if (o.state == CoreOrderState::PENDING_NEW) {
                    o.state = CoreOrderState::LIVE;
                }
                if (o.state == CoreOrderState::LIVE) {
                    o.sent_ns = 0;  // (a cancel or replace sent since then still waits for its own answer)
                }
                return true;
            case protocol::ExecType::PARTIAL_FILL:
            case protocol::ExecType::FILL: {
                int64_t q = r.last_qty;
                if (q <= 0) {
                    return false;
                }
                if (q > o.leaves) {
                    q = o.leaves;
                }
                o.leaves -= q;
                o.cum += q;
                const int64_t px = r.last_price_ticks > 0 ? r.last_price_ticks : o.price;
                if (buy) {
                    sp.pending_buy -= q;
                    ap.pending_buy -= q;
                    sp.pos += q;
                    ap.pos += q;
                    venue_pos_[o.venue & kVenueMask][o.instrument] += q;
                    sp.cash -= px * q;
                } else {
                    sp.pending_sell -= q;
                    ap.pending_sell -= q;
                    sp.pos -= q;
                    ap.pos -= q;
                    venue_pos_[o.venue & kVenueMask][o.instrument] -= q;
                    sp.cash += px * q;
                }
                ++s.stats.fills;
                if (o.leaves == 0) {
                    drop_pending_replace(o, sp, ap, buy);
                    close(idx, CoreOrderState::FILLED);
                } else if (o.state == CoreOrderState::PENDING_NEW) {
                    o.state = CoreOrderState::LIVE;
                }
                return true;
            }
            case protocol::ExecType::CANCELED:
            case protocol::ExecType::EXPIRED:
            case protocol::ExecType::REJECTED:
                drop_pending_replace(o, sp, ap, buy);
                release(o, sp, ap, buy);
                close(idx, et == protocol::ExecType::REJECTED ? CoreOrderState::REJECTED : CoreOrderState::CANCELED);
                return true;
            case protocol::ExecType::CANCEL_REJECTED:
                if (o.state == CoreOrderState::PENDING_REPLACE) {
                    return refuse_replace(idx, emit);
                }
                if (o.state == CoreOrderState::PENDING_CANCEL) {
                    o.state = CoreOrderState::LIVE;
                }
                o.sent_ns = strategy_stopped(o.strategy) ? now_ns_ : 0;  // (cancel_stopped() counts from here)
                return true;
            case protocol::ExecType::REPLACED:
                // client_order_id = original, exec_id = successor id, leaves_qty = successor's
                // leaves as the venue computed them, last_price_ticks = new price.
                if (o.state != CoreOrderState::PENDING_REPLACE || (r.exec_id != 0 && r.exec_id != o.repl_clord)) {
                    ++unknown_reports_;
                    return false;
                }
                return complete_replace(idx, r.leaves_qty, r.last_price_ticks, emit);
            case protocol::ExecType::NONE:
                return false;
        }
        return false;
    }

    // What a closed order may still have traded. 0: nothing, or not closed.
    [[nodiscard]] int64_t closed_leaves(uint64_t clord) const noexcept {
        const int32_t idx = find(clord);
        if (idx < 0 || !is_terminal(orders_[static_cast<std::size_t>(idx)].state)) {
            return 0;
        }
        const CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        return o.qty - traded(o);
    }
    // Orders are closed in a sequence: has `clord` been closed since closed_count() was `since`?
    [[nodiscard]] uint64_t closed_count() const noexcept { return retired_head_; }
    [[nodiscard]] bool closed_since(uint64_t clord, uint64_t since) const noexcept {
        const int32_t idx = find(clord);
        for (uint64_t n = since > retired_tail_ ? since : retired_tail_; idx >= 0 && n < retired_head_; ++n) {
            if (retired_[n & (MaxOrders - 1U)] == idx) {
                return true;
            }
        }
        return false;
    }
    // Reconciliation: the venue has an order the core closed. It works again, with the larger of what the
    // ledger and the venue say is open: fills the core has yet to see are still to be subtracted.
    bool take_back(uint64_t clord, int64_t at_venue) noexcept {
        const int32_t idx = find(clord);
        if (idx < 0 || !is_terminal(orders_[static_cast<std::size_t>(idx)].state) || at_venue <= 0) {
            return false;
        }
        for (uint64_t n = retired_tail_; n < retired_head_; ++n) {
            if (retired_[n & (MaxOrders - 1U)] == idx) {  // no longer a slot to recycle
                retired_[n & (MaxOrders - 1U)] = retired_[retired_tail_ & (MaxOrders - 1U)];
                ++retired_tail_;
                break;
            }
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        o.cum = traded(o);
        o.leaves = o.qty - o.cum > at_venue ? o.qty - o.cum : at_venue;
        o.state = CoreOrderState::LIVE;
        o.prev_state = CoreOrderState::EMPTY;
        o.sent_ns = 0;
        o.repl_clord = 0;
        o.cancel_after_change = false;
        o.cancel_owed = false;
        o.cancel_doubted = false;
        StrategySlot& s = strat_[o.strategy];
        reserve(s.pos[o.instrument], acct_[o.instrument], o.side == static_cast<uint8_t>(protocol::Side::BUY), o.leaves);
        ++s.open_orders;
        ++live_orders_;
        book_link(idx);
        return true;
    }

    // Successor id of a pending replace of `clord` (0 = none).
    [[nodiscard]] uint64_t pending_replacement(uint64_t clord) const noexcept {
        const int32_t idx = find(clord);
        if (idx < 0) {
            return 0;
        }
        const CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        const bool pending = o.state == CoreOrderState::PENDING_REPLACE ||
                             (o.state == CoreOrderState::UNKNOWN && o.prev_state == CoreOrderState::PENDING_REPLACE);
        return pending ? o.repl_clord : 0;
    }

    // Reconciliation: the gateway never saw the replace (no successor in its view) - undo it
    // locally, as if the venue had refused it. Returns true if a replace was pending.
    template <typename Emit>
    bool revert_unsent_replace(uint64_t clord, Emit&& emit) noexcept {
        const int32_t idx = find(clord);
        if (idx < 0) {
            return false;
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (o.state == CoreOrderState::UNKNOWN && o.prev_state == CoreOrderState::PENDING_REPLACE) {
            leave_unknown(o, CoreOrderState::PENDING_REPLACE);
        }
        if (o.state != CoreOrderState::PENDING_REPLACE) {
            return false;
        }
        return refuse_replace(idx, emit);
    }

    // ---------------- recovery (journal replay / reconciliation) ----------------

    // An order of the venue that is not on record here. It may be the successor of one that once was.
    bool adopt_order(const protocol::OrderIntent& in) noexcept {
        if (!restore_order(in)) {
            return false;
        }
        orders_[static_cast<std::size_t>(find(in.client_order_id))].root_clord = kRootUnknown;
        return true;
    }

    // Re-register an order exactly as journaled (no risk checks: it was already sent).
    bool restore_order(const protocol::OrderIntent& in) noexcept {
        if (in.strategy_id >= MaxStrategies || in.instrument_id >= MaxInstruments || find(in.client_order_id) >= 0) {
            return false;
        }
        const int32_t idx = alloc();
        if (idx < 0) {
            return false;
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        o = CoreOrder{};
        o.clord = in.client_order_id;
        o.price = in.price_ticks;
        o.qty = in.qty;
        o.leaves = in.qty;
        o.instrument = in.instrument_id;
        o.strategy = in.strategy_id;
        o.side = in.side;
        o.venue = static_cast<uint8_t>(in.header.src_id);
        o.state = CoreOrderState::PENDING_NEW;
        insert_index(o.clord, idx);
        book_link(idx);
        StrategySlot& s = strat_[o.strategy];
        PosState& sp = s.pos[o.instrument];
        PosState& ap = acct_[o.instrument];
        if (o.side == static_cast<uint8_t>(protocol::Side::BUY)) {
            sp.pending_buy += o.qty;
            ap.pending_buy += o.qty;
        } else {
            sp.pending_sell += o.qty;
            ap.pending_sell += o.qty;
        }
        ++s.open_orders;
        ++live_orders_;
        return true;
    }

    void restore_cancel(uint64_t clord) noexcept {
        const int32_t idx = find(clord);
        if (idx < 0) {
            return;
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (o.state == CoreOrderState::PENDING_REPLACE ||
            (o.state == CoreOrderState::UNKNOWN && o.prev_state == CoreOrderState::PENDING_REPLACE)) {
            o.cancel_after_change = true;
        } else if (o.state == CoreOrderState::UNKNOWN) {
            o.prev_state = CoreOrderState::PENDING_CANCEL;
        } else if (!is_terminal(o.state) && o.state != CoreOrderState::PENDING_SUCCESSOR) {
            o.state = CoreOrderState::PENDING_CANCEL;
        }
    }

    // Re-register a replace exactly as journaled (no risk checks: it was already sent).
    bool restore_replace(const protocol::OrderIntent& in) noexcept {
        const int32_t idx = find(in.orig_client_order_id);
        if (idx < 0 || find(in.client_order_id) >= 0) {
            return false;
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (is_terminal(o.state) || o.state == CoreOrderState::PENDING_SUCCESSOR) {
            return false;
        }
        const int32_t sidx = alloc();
        if (sidx < 0) {
            return false;
        }
        CoreOrder& succ = orders_[static_cast<std::size_t>(sidx)];
        succ = CoreOrder{};
        succ.clord = in.client_order_id;
        succ.price = in.price_ticks;
        succ.qty = in.qty;
        succ.instrument = o.instrument;
        succ.strategy = o.strategy;
        succ.side = o.side;
        succ.venue = o.venue;
        succ.tif = in.tif;
        succ.state = CoreOrderState::PENDING_SUCCESSOR;
        succ.pred_clord = o.clord;
        succ.root_clord = o.root_clord != 0 ? o.root_clord : o.clord;
        insert_index(succ.clord, sidx);
        if (o.state == CoreOrderState::UNKNOWN) {
            o.prev_state = CoreOrderState::PENDING_REPLACE;
        } else {
            o.state = CoreOrderState::PENDING_REPLACE;
        }
        o.repl_clord = in.client_order_id;
        o.repl_price = in.price_ticks;
        o.repl_qty = in.qty;
        o.repl_extra = replace_reserve(o.leaves, in.qty - o.cum);
        o.cancel_after_change = false;
        StrategySlot& s = strat_[o.strategy];
        reserve(s.pos[o.instrument], acct_[o.instrument], o.side == static_cast<uint8_t>(protocol::Side::BUY),
                o.repl_extra);
        ++s.stats.replaces;
        return true;
    }

    // Reconciliation: the venue side has no record of this order -> it never reached the
    // wire. Release its exposure and close it.
    bool force_close_unsent(uint64_t clord) noexcept {
        const int32_t idx = find(clord);
        if (idx < 0) {
            return false;
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (is_terminal(o.state) || o.state == CoreOrderState::PENDING_SUCCESSOR) {
            return false;
        }
        StrategySlot& s = strat_[o.strategy];
        const bool buy = o.side == static_cast<uint8_t>(protocol::Side::BUY);
        drop_pending_replace(o, s.pos[o.instrument], acct_[o.instrument], buy);
        release(o, s.pos[o.instrument], acct_[o.instrument], buy);
        close(idx, CoreOrderState::REJECTED);
        return true;
    }

    [[nodiscard]] int32_t owner_of(uint64_t clord) const noexcept {
        const int32_t idx = find(clord);
        return idx < 0 ? -1 : static_cast<int32_t>(orders_[static_cast<std::size_t>(idx)].strategy);
    }

    // ---------------- queries ----------------
    [[nodiscard]] const CoreOrder* order(uint64_t clord) const noexcept {
        const int32_t idx = find(clord);
        return idx < 0 ? nullptr : &orders_[static_cast<std::size_t>(idx)];
    }
    [[nodiscard]] int64_t strategy_position(uint16_t sid, uint32_t inst) const noexcept {
        return strat_[sid].pos[inst].pos;
    }
    [[nodiscard]] int64_t strategy_pending_buy(uint16_t sid, uint32_t inst) const noexcept {
        return strat_[sid].pos[inst].pending_buy;
    }
    [[nodiscard]] int64_t strategy_pending_sell(uint16_t sid, uint32_t inst) const noexcept {
        return strat_[sid].pos[inst].pending_sell;
    }
    [[nodiscard]] int64_t strategy_cash(uint16_t sid, uint32_t inst) const noexcept { return strat_[sid].pos[inst].cash; }
    [[nodiscard]] int64_t account_position(uint32_t inst) const noexcept { return acct_[inst].pos; }
    // The part of it that was traded at one venue.
    [[nodiscard]] int64_t venue_position(unsigned venue, uint32_t inst) const noexcept {
        return venue_pos_[venue & kVenueMask][inst];
    }
    [[nodiscard]] int64_t account_pending_buy(uint32_t inst) const noexcept { return acct_[inst].pending_buy; }
    [[nodiscard]] int64_t account_pending_sell(uint32_t inst) const noexcept { return acct_[inst].pending_sell; }
    [[nodiscard]] uint32_t open_orders(uint16_t sid) const noexcept { return strat_[sid].open_orders; }
    [[nodiscard]] const StrategyStats& stats(uint16_t sid) const noexcept { return strat_[sid].stats; }
    [[nodiscard]] uint64_t duplicate_execs() const noexcept { return duplicate_execs_; }
    // GW-01: a fill id already applied (from the gateway or from the venue drop copy).
    enum class ExecMatch : uint8_t {
        NEW,          // an id not seen before
        REPEATED,     // a report seen before
        OTHER_ORDER,  // the id was used before, for another order: a fill of its own
        CONFLICT,     // the id was used before and this is something else, but it cannot be counted safely
    };
    // What on_exec() will make of this report.
    [[nodiscard]] ExecMatch match_exec(const protocol::ExecutionReport& r) const noexcept {
        if (r.exec_id == 0 || LLTS_LIKELY(!dedup_contains(r.exec_id))) {
            return ExecMatch::NEW;
        }
        return match_used(r, find(r.client_order_id)).match;
    }
    // A fill from the drop copy that conflicts goes no further: count it here.
    void note_conflict(const protocol::ExecutionReport& r) noexcept { (void)admit_used(r, find(r.client_order_id)); }
    [[nodiscard]] const ExecReuse& exec_reuse() const noexcept { return reuse_; }

    // ---- SUP-04 / Group C decision 5: core state snapshot ------------------------------------
    // Every member is a trivially copyable value or a fixed-size array, written field by field
    // (no padding-sensitive whole-object copies of non-trivial types). W: put(const void*, size);
    // R: get(void*, size) -> bool. load_state() fails closed on a short read.
    template <class W>
    void save_state(W& w) const {
        static_assert(std::is_trivially_copyable_v<CoreOrder> && std::is_trivially_copyable_v<StrategySlot> &&
                      std::is_trivially_copyable_v<PosState> && std::is_trivially_copyable_v<AccountLimits> &&
                      std::is_trivially_copyable_v<Tier1Risk>);
        w.put(tier1_.get(), sizeof(Tier1Risk));
        w.put(&tier1_on_, sizeof(tier1_on_));
        w.put(orders_.get(), sizeof(CoreOrder) * MaxOrders);
        w.put(cancel_ns_.get(), sizeof(uint64_t) * MaxOrders);
        w.put(index_.get(), sizeof(int32_t) * kHashCap);
        w.put(index_keys_.get(), sizeof(uint64_t) * kHashCap);
        w.put(dedup_.get(), sizeof(uint64_t) * kDedupCap);
        w.put(fills_.get(), sizeof(FillContent) * kDedupCap);
        w.put(&reuse_, sizeof(reuse_));
        put_all(w, free_list_, free_top_, retired_, retired_head_, retired_tail_, strat_, acct_, venue_pos_, book_heads_, acct_limits_,
                ref_px_, mark_px_, stp_policy_, atomic_replace_, armed_, duplicate_execs_, unknown_reports_,
                live_orders_, unknown_orders_, recall_replaces_);
    }
    template <class R>
    bool load_state(R& r) {
        return r.get(tier1_.get(), sizeof(Tier1Risk)) && r.get(&tier1_on_, sizeof(tier1_on_)) &&
               r.get(orders_.get(), sizeof(CoreOrder) * MaxOrders) &&
               r.get(cancel_ns_.get(), sizeof(uint64_t) * MaxOrders) && r.get(index_.get(), sizeof(int32_t) * kHashCap) &&
               r.get(index_keys_.get(), sizeof(uint64_t) * kHashCap) && r.get(dedup_.get(), sizeof(uint64_t) * kDedupCap) &&
               r.get(fills_.get(), sizeof(FillContent) * kDedupCap) && r.get(&reuse_, sizeof(reuse_)) &&
               get_all(r, free_list_, free_top_, retired_, retired_head_, retired_tail_, strat_, acct_, venue_pos_, book_heads_,
                       acct_limits_, ref_px_, mark_px_, stp_policy_, atomic_replace_, armed_, duplicate_execs_,
                       unknown_reports_, live_orders_, unknown_orders_, recall_replaces_);
    }
    template <class W, class... T>
    static void put_all(W& w, const T&... v) {
        static_assert((std::is_trivially_copyable_v<T> && ...));
        (w.put(&v, sizeof(T)), ...);
    }
    template <class R, class... T>
    static bool get_all(R& r, T&... v) {
        static_assert((std::is_trivially_copyable_v<T> && ...));
        return (r.get(&v, sizeof(T)) && ...);
    }
    [[nodiscard]] uint64_t unknown_reports() const noexcept { return unknown_reports_; }
    [[nodiscard]] uint64_t live_orders() const noexcept { return live_orders_; }

    template <typename Fn>
    void for_each_live(Fn&& fn) const noexcept {
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            const CoreOrder& o = orders_[i];
            if (o.state != CoreOrderState::EMPTY && o.state != CoreOrderState::PENDING_SUCCESSOR &&
                !is_terminal(o.state)) {
                fn(o);
            }
        }
    }

private:
    struct PosState {
        int64_t pos{0};
        int64_t pending_buy{0};
        int64_t pending_sell{0};
        int64_t cash{0};  // strategy ledgers only: -sum(buy px*q) + sum(sell px*q)
    };

    struct alignas(kCacheLineSize) StrategySlot {
        StrategyState state{StrategyState::INACTIVE};
        uint32_t open_orders{0};
        risk::PreTradeRiskEngine risk{};
        std::array<PosState, MaxInstruments> pos{};
        StrategyStats stats{};
    };

    static protocol::RejectReason reject(StrategySlot& s, protocol::RejectReason r, uint64_t& bucket) noexcept {
        ++s.stats.rejected;
        ++bucket;
        return r;
    }

    // The only way a cancel leaves the engine, and the only place that starts its ack clock: at the
    // input that sends it, whether it was asked for just now, waited for a replace to be answered,
    // or is sent again. A message limit that delays it moves the start: see cancel_delayed().
    template <typename Emit>
    void send_cancel(CoreOrder& o, Emit&& emit) noexcept {
        o.cancel_owed = false;
        o.sent_ns = now_ns_;
        emit(make_cancel_action(o));
    }

    static CoreAction make_cancel_action(const CoreOrder& o) noexcept {
        CoreAction a{};
        a.kind = CoreAction::Kind::SEND_CANCEL;
        a.order.header = protocol::make_header<protocol::OrderIntent>(0, 0, o.venue);
        a.order.client_order_id = o.clord;
        a.order.orig_client_order_id = o.clord;
        a.order.price_ticks = o.price;
        a.order.qty = o.leaves;
        a.order.instrument_id = o.instrument;
        a.order.side = o.side;
        a.order.action = static_cast<uint8_t>(protocol::OrderAction::CANCEL);
        a.order.strategy_id = static_cast<uint8_t>(o.strategy);
        return a;
    }

    [[nodiscard]] uint64_t next_message_ns(const StrategySlot& s) const noexcept {
        const uint64_t own = s.risk.next_token_ns();
        return rate_ready_ns_ > own ? rate_ready_ns_ : own;
    }

    // Traded so far, for a closed order. A successor inherits what its predecessor traded once the replace
    // completes; one that was refused never did.
    [[nodiscard]] int64_t traded(const CoreOrder& o) const noexcept {
        const int32_t p = o.pred_clord != 0 ? find(o.pred_clord) : -1;
        const int64_t before = p < 0 ? 0 : orders_[static_cast<std::size_t>(p)].cum;
        return before > o.cum ? before : o.cum;
    }
    // A fill of an order that is closed here (a ghost, a refused successor, canceled). The venue did
    // trade, so the position moves; nothing was reserved for it any more.
    LLTS_COLD_NOINLINE bool late_fill(CoreOrder& o, const protocol::ExecutionReport& r) noexcept {
        const auto et = static_cast<protocol::ExecType>(r.exec_type);
        if ((et != protocol::ExecType::FILL && et != protocol::ExecType::PARTIAL_FILL) || r.exec_id == 0) {
            return false;
        }
        o.cum = traded(o);
        const int64_t q = r.last_qty < o.qty - o.cum ? r.last_qty : o.qty - o.cum;
        if (q <= 0) {
            return false;
        }
        o.cum += q;
        const int64_t signed_q = o.side == static_cast<uint8_t>(protocol::Side::BUY) ? q : -q;
        StrategySlot& s = strat_[o.strategy];
        s.pos[o.instrument].pos += signed_q;
        s.pos[o.instrument].cash -= (r.last_price_ticks > 0 ? r.last_price_ticks : o.price) * signed_q;
        acct_[o.instrument].pos += signed_q;
        venue_pos_[o.venue & kVenueMask][o.instrument] += signed_q;
        ++s.stats.fills;
        return true;
    }
    void release(CoreOrder& o, PosState& sp, PosState& ap, bool buy) noexcept {
        if (buy) {
            sp.pending_buy -= o.leaves;
            ap.pending_buy -= o.leaves;
        } else {
            sp.pending_sell -= o.leaves;
            ap.pending_sell -= o.leaves;
        }
        o.leaves = 0;
    }

    void close(int32_t idx, CoreOrderState st) noexcept {
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (o.state == CoreOrderState::UNKNOWN && unknown_orders_ > 0) {
            --unknown_orders_;
        }
        o.state = st;
        book_unlink(idx);
        StrategySlot& s = strat_[o.strategy];
        if (s.open_orders > 0) {
            --s.open_orders;
        }
        if (live_orders_ > 0) {
            --live_orders_;
        }
        // Keep the slot (and its index entry) so late duplicates still resolve to a terminal
        // order; recycle only when the free list runs dry.
        retired_[retired_head_ & (MaxOrders - 1U)] = idx;
        ++retired_head_;
    }

    // Cancel requested for a live order: PENDING_NEW / LIVE -> PENDING_CANCEL; UNKNOWN stays
    // UNKNOWN (remembering the cancel). Returns true if a cancel must be emitted.
    template <typename Emit>
    bool mark_cancel_sent(CoreOrder& o, Emit& emit) noexcept {
        if (o.state == CoreOrderState::PENDING_NEW || o.state == CoreOrderState::LIVE) {
            o.state = CoreOrderState::PENDING_CANCEL;
            return true;
        }
        if (o.state == CoreOrderState::PENDING_REPLACE ||
            (o.state == CoreOrderState::UNKNOWN && o.prev_state == CoreOrderState::PENDING_REPLACE)) {
            defer_cancel(o, emit);
            return false;
        }
        if (o.state == CoreOrderState::UNKNOWN && o.prev_state != CoreOrderState::PENDING_CANCEL) {
            o.prev_state = CoreOrderState::PENDING_CANCEL;
            return true;
        }
        return false;
    }

    [[nodiscard]] bool stopped_with_orders() const noexcept {
        for (uint16_t sid = 0; live_orders_ != 0 && sid < MaxStrategies; ++sid) {
            if (strat_[sid].open_orders != 0 && strategy_stopped(sid)) {
                return true;
            }
        }
        return false;
    }
    [[nodiscard]] bool left_by_stopped(const CoreOrder& o, uint64_t now_ns, uint64_t retry_ns) const noexcept {
        return o.state == CoreOrderState::LIVE && strategy_stopped(o.strategy) &&
               (o.sent_ns == 0 || (now_ns > o.sent_ns && now_ns - o.sent_ns > retry_ns));
    }
    [[nodiscard]] bool cancel_held(std::size_t i, const std::array<uint64_t, 2>& held_since) const noexcept {
        const CoreOrder& o = orders_[i];
        return o.state == CoreOrderState::PENDING_CANCEL && cancel_ns_[i] != 0 && o.venue < held_since.size() &&
               cancel_ns_[i] >= held_since[o.venue];
    }
    [[nodiscard]] static bool ack_overdue(const CoreOrder& o, uint64_t now_ns, uint64_t timeout_ns) noexcept {
        return (o.state == CoreOrderState::PENDING_NEW || o.state == CoreOrderState::PENDING_CANCEL ||
                o.state == CoreOrderState::PENDING_REPLACE) &&
               o.sent_ns != 0 && now_ns > o.sent_ns && now_ns - o.sent_ns > timeout_ns;
    }
    // A replace is in flight: the cancel goes to whichever order survives it.
    template <typename Emit>
    void defer_cancel(CoreOrder& o, Emit& emit) noexcept {
        if (recall_replaces_ && !o.cancel_after_change) {
            CoreAction a = make_cancel_action(o);
            a.order.header.flags |= kFlagRecallReplace;
            emit(a);
        }
        o.cancel_after_change = true;
    }

    bool to_unknown(CoreOrder& o) noexcept {
        if (o.state != CoreOrderState::PENDING_NEW && o.state != CoreOrderState::LIVE &&
            o.state != CoreOrderState::PENDING_CANCEL && o.state != CoreOrderState::PENDING_REPLACE) {
            return false;
        }
        o.prev_state = o.state;
        o.state = CoreOrderState::UNKNOWN;
        ++unknown_orders_;
        return true;
    }

    void leave_unknown(CoreOrder& o, CoreOrderState to) noexcept {
        if (o.state == CoreOrderState::UNKNOWN) {
            o.state = to;
            // a change that is still open gets a full timeout from here
            o.sent_ns = to == CoreOrderState::PENDING_CANCEL || to == CoreOrderState::PENDING_REPLACE ? now_ns_ : 0;
            if (unknown_orders_ > 0) {
                --unknown_orders_;
            }
        }
    }

    // State an UNKNOWN order returns to once the venue side is known again.
    [[nodiscard]] static CoreOrderState resume_state(const CoreOrder& o) noexcept {
        if (o.prev_state == CoreOrderState::PENDING_CANCEL || o.prev_state == CoreOrderState::PENDING_REPLACE) {
            return o.prev_state;
        }
        return CoreOrderState::LIVE;
    }

    // The live order that `idx` turned into: itself, the end of its chain of confirmed replaces,
    // or - for a successor id still waiting for REPLACED - the original that carries the pending
    // replace. -1 if nothing of it is left alive.
    [[nodiscard]] int32_t surviving(int32_t idx) const noexcept {
        for (std::size_t n = 0; idx >= 0 && n < MaxOrders; ++n) {
            const CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
            if (o.state == CoreOrderState::REPLACED) {
                idx = find(o.repl_clord);  // recycled slot: the successor finished long ago
            } else if (o.state == CoreOrderState::PENDING_SUCCESSOR) {
                idx = find(o.pred_clord);
            } else {
                return is_terminal(o.state) ? -1 : idx;
            }
        }
        return -1;
    }

    // Extra exposure a pending replace needs on top of the original's leaves.
    [[nodiscard]] int64_t replace_reserve(int64_t old_leaves, int64_t new_leaves) const noexcept {
        if (new_leaves <= 0) {
            return 0;
        }
        if (atomic_replace_) {
            return new_leaves > old_leaves ? new_leaves - old_leaves : 0;
        }
        return new_leaves;  // non-atomic worst case: the original AND the successor both trade
    }

    static void reserve(PosState& sp, PosState& ap, bool buy, int64_t q) noexcept {
        if (q == 0) {
            return;
        }
        if (buy) {
            sp.pending_buy += q;
            ap.pending_buy += q;
        } else {
            sp.pending_sell += q;
            ap.pending_sell += q;
        }
    }

    // The successor id of a replace that will never happen: terminal, never counted as live.
    void retire_successor(uint64_t clord) noexcept {
        const int32_t sidx = find(clord);
        if (sidx < 0) {
            return;
        }
        CoreOrder& succ = orders_[static_cast<std::size_t>(sidx)];
        if (succ.state != CoreOrderState::PENDING_SUCCESSOR) {
            return;
        }
        succ.state = CoreOrderState::REJECTED;
        retired_[retired_head_ & (MaxOrders - 1U)] = sidx;
        ++retired_head_;
    }

    // The original ends (fill / cancel / reject / ghost) while a replace is pending: release the
    // replace reserve and retire the successor id.
    void drop_pending_replace(CoreOrder& o, PosState& sp, PosState& ap, bool buy) noexcept {
        const bool pending = o.state == CoreOrderState::PENDING_REPLACE ||
                             (o.state == CoreOrderState::UNKNOWN && o.prev_state == CoreOrderState::PENDING_REPLACE);
        if (!pending) {
            return;
        }
        reserve(sp, ap, buy, -o.repl_extra);
        o.repl_extra = 0;
        retire_successor(o.repl_clord);
        o.repl_clord = 0;
        o.cancel_after_change = false;
    }

    // Venue refused the replace: the original stays as it was.
    template <typename Emit>
    bool refuse_replace(int32_t idx, Emit& emit) noexcept {
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (o.state == CoreOrderState::UNKNOWN && o.prev_state == CoreOrderState::PENDING_REPLACE) {
            leave_unknown(o, CoreOrderState::PENDING_REPLACE);
        }
        if (o.state != CoreOrderState::PENDING_REPLACE) {
            return false;
        }
        StrategySlot& s = strat_[o.strategy];
        const bool cancel = o.cancel_after_change;
        drop_pending_replace(o, s.pos[o.instrument], acct_[o.instrument],
                             o.side == static_cast<uint8_t>(protocol::Side::BUY));
        o.state = CoreOrderState::LIVE;
        o.sent_ns = 0;
        ++s.stats.replace_refused;
        if (cancel && mark_cancel_sent(o, emit)) {
            send_cancel(o, emit);
        }
        return true;
    }

    // Venue confirmed the replace: the successor takes over with `succ_leaves`.
    template <typename Emit>
    bool complete_replace(int32_t idx, int64_t succ_leaves, int64_t px, Emit& emit) noexcept {
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (o.state == CoreOrderState::UNKNOWN && o.prev_state == CoreOrderState::PENDING_REPLACE) {
            leave_unknown(o, CoreOrderState::PENDING_REPLACE);
        }
        if (o.state != CoreOrderState::PENDING_REPLACE) {
            return false;
        }
        const int32_t sidx = find(o.repl_clord);
        if (sidx < 0 || orders_[static_cast<std::size_t>(sidx)].state != CoreOrderState::PENDING_SUCCESSOR) {
            return false;
        }
        StrategySlot& s = strat_[o.strategy];
        PosState& sp = s.pos[o.instrument];
        PosState& ap = acct_[o.instrument];
        const bool buy = o.side == static_cast<uint8_t>(protocol::Side::BUY);
        if (succ_leaves < 0) {
            succ_leaves = 0;
        }
        reserve(sp, ap, buy, succ_leaves - o.leaves - o.repl_extra);
        CoreOrder& succ = orders_[static_cast<std::size_t>(sidx)];
        succ.leaves = succ_leaves;
        succ.cum = o.cum;
        succ.qty = o.repl_qty;
        succ.price = px > 0 ? px : o.repl_price;
        succ.state = CoreOrderState::LIVE;
        succ.sent_ns = 0;
        const bool cancel = o.cancel_after_change;
        o.leaves = 0;
        o.repl_extra = 0;
        o.cancel_after_change = false;
        close(idx, CoreOrderState::REPLACED);
        ++s.open_orders;
        ++live_orders_;
        book_link(sidx);
        ++s.stats.replaced;
        if (succ_leaves == 0) {
            close(sidx, CoreOrderState::FILLED);
            return true;
        }
        if (cancel && mark_cancel_sent(succ, emit)) {
            send_cancel(succ, emit);  // the cancel deferred while the replace was pending
        }
        return true;
    }

    template <typename Emit>
    bool check_loss(uint16_t sid, Emit& emit) noexcept {
        StrategySlot& s = strat_[sid];
        if (s.state == StrategyState::INACTIVE || s.risk.limits().max_loss_ticks <= 0 || s.risk.killed()) {
            return false;
        }
        if (!s.risk.loss_breached(strategy_pnl_ticks(sid))) {
            return false;
        }
        s.risk.trip_kill();
        ++s.stats.loss_kills;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            CoreOrder& o = orders_[i];
            if (o.strategy == sid && mark_cancel_sent(o, emit)) {
                send_cancel(o, emit);
                ++s.stats.mass_canceled;
            }
        }
        return true;
    }

    [[nodiscard]] bool crosses_own(uint32_t inst, protocol::Side side, int64_t px) const noexcept {
        // BUY crosses own SELL at price <= px; SELL crosses own BUY at price >= px. An order with
        // a cancel in flight still counts: it can trade until the venue confirms the cancel
        // (same rule as the pipeline's local STP index).
        const std::size_t opp = book_slot(inst, side == protocol::Side::BUY ? protocol::Side::SELL : protocol::Side::BUY);
        for (int32_t i = book_heads_[opp]; i >= 0; i = orders_[static_cast<std::size_t>(i)].next) {
            const CoreOrder& o = orders_[static_cast<std::size_t>(i)];
            if (risk::rules::crosses(side, px, false, static_cast<protocol::Side>(o.side), o.price)) {
                return true;
            }
            // A pending replace can trade at its old and at its new price.
            if (o.state == CoreOrderState::PENDING_REPLACE &&
                risk::rules::crosses(side, px, false, static_cast<protocol::Side>(o.side), o.repl_price)) {
                return true;
            }
        }
        return false;
    }

    template <typename Emit>
    void cancel_crossing(uint32_t inst, protocol::Side side, int64_t px, Emit& emit) noexcept {
        const std::size_t opp = book_slot(inst, side == protocol::Side::BUY ? protocol::Side::SELL : protocol::Side::BUY);
        for (int32_t i = book_heads_[opp]; i >= 0; i = orders_[static_cast<std::size_t>(i)].next) {
            CoreOrder& o = orders_[static_cast<std::size_t>(i)];
            if (o.state == CoreOrderState::PENDING_CANCEL) {
                continue;
            }
            if ((side == protocol::Side::BUY ? o.price <= px : o.price >= px) && mark_cancel_sent(o, emit)) {
                ++strat_[o.strategy].stats.stp_cancels;
                send_cancel(o, emit);
            }
        }
    }

    [[nodiscard]] static std::size_t book_slot(uint32_t inst, protocol::Side side) noexcept {
        return static_cast<std::size_t>(inst) * 2U + (side == protocol::Side::SELL ? 1U : 0U);
    }

    void book_link(int32_t idx) noexcept {
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        const std::size_t b = book_slot(o.instrument, static_cast<protocol::Side>(o.side));
        o.prev = -1;
        o.next = book_heads_[b];
        if (o.next >= 0) {
            orders_[static_cast<std::size_t>(o.next)].prev = idx;
        }
        book_heads_[b] = idx;
        o.in_book_list = true;
    }

    void book_unlink(int32_t idx) noexcept {
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (!o.in_book_list) {
            return;
        }
        const std::size_t b = book_slot(o.instrument, static_cast<protocol::Side>(o.side));
        if (o.prev >= 0) {
            orders_[static_cast<std::size_t>(o.prev)].next = o.next;
        } else {
            book_heads_[b] = o.next;
        }
        if (o.next >= 0) {
            orders_[static_cast<std::size_t>(o.next)].prev = o.prev;
        }
        o.prev = o.next = -1;
        o.in_book_list = false;
    }

    // ---- order slot allocation ----
    int32_t alloc() noexcept {
        const int32_t idx = alloc_slot();
        if (recall_replaces_ && idx >= 0) {
            cancel_ns_[static_cast<std::size_t>(idx)] = 0;
        }
        return idx;
    }
    int32_t alloc_slot() noexcept {
        if (free_top_ == 0) {
            // Recycle the oldest retired (terminal) slot.
            while (retired_tail_ < retired_head_) {
                const int32_t idx = retired_[retired_tail_ & (MaxOrders - 1U)];
                ++retired_tail_;
                CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
                if (is_terminal(o.state)) {
                    erase_index(o.clord);
                    o = CoreOrder{};
                    return idx;
                }
            }
            return -1;
        }
        return free_list_[--free_top_];
    }

    // ---- clord -> slot open-addressing index (linear probe, tombstone-free deletion) ----
    [[nodiscard]] static std::size_t hash(uint64_t k) noexcept {
        k ^= k >> 33;
        k *= 0xFF51AFD7ED558CCDULL;
        k ^= k >> 33;
        return static_cast<std::size_t>(k) & (kHashCap - 1U);
    }

    [[nodiscard]] int32_t find(uint64_t clord) const noexcept {
        if (clord == 0) {
            return -1;
        }
        std::size_t h = hash(clord);
        for (std::size_t n = 0; n < kHashCap; ++n) {
            if (index_[h] < 0) {
                return -1;
            }
            if (index_keys_[h] == clord) {
                return index_[h];
            }
            h = (h + 1U) & (kHashCap - 1U);
        }
        return -1;
    }

    void insert_index(uint64_t clord, int32_t idx) noexcept {
        std::size_t h = hash(clord);
        while (index_[h] >= 0) {
            h = (h + 1U) & (kHashCap - 1U);
        }
        index_[h] = idx;
        index_keys_[h] = clord;
    }

    void erase_index(uint64_t clord) noexcept {
        std::size_t h = hash(clord);
        while (index_[h] >= 0 && index_keys_[h] != clord) {
            h = (h + 1U) & (kHashCap - 1U);
        }
        if (index_[h] < 0) {
            return;
        }
        index_[h] = -1;
        index_keys_[h] = 0;
        // Backward-shift deletion keeps probe chains intact.
        std::size_t j = (h + 1U) & (kHashCap - 1U);
        while (index_[j] >= 0) {
            const std::size_t ideal = hash(index_keys_[j]);
            const bool move = (j > h) ? (ideal <= h || ideal > j) : (ideal <= h && ideal > j);
            if (move) {
                index_[h] = index_[j];
                index_keys_[h] = index_keys_[j];
                index_[j] = -1;
                index_keys_[j] = 0;
                h = j;
            }
            j = (j + 1U) & (kHashCap - 1U);
        }
    }

    [[nodiscard]] bool dedup_contains(uint64_t exec_id) const noexcept {
        std::size_t h = hash(exec_id) & (kDedupCap - 1U);
        for (std::size_t n = 0; n < kDedupProbe; ++n) {
            if (dedup_[h] == exec_id) {
                return true;
            }
            if (dedup_[h] == 0) {
                return false;
            }
            h = (h + 1U) & (kDedupCap - 1U);
        }
        return false;
    }

    // May the report be applied? Remembers it. The contents are looked at only if the id is known.
    bool admit_exec(const protocol::ExecutionReport& r, int32_t idx) noexcept {
        std::size_t h = hash(r.exec_id) & (kDedupCap - 1U);
        for (std::size_t n = 0; n < kDedupProbe; ++n) {
            if (LLTS_UNLIKELY(dedup_[h] == r.exec_id)) {
                return admit_used(r, idx);
            }
            if (dedup_[h] == 0) {
                dedup_[h] = r.exec_id;
                fills_[h] = content(r, idx);
                return true;
            }
            h = (h + 1U) & (kDedupCap - 1U);
        }
        evict_for(r, idx);
        return true;
    }

    [[nodiscard]] FillContent content(const protocol::ExecutionReport& r, int32_t idx) const noexcept {
        FillContent f{};
        f.clord = r.client_order_id;
        f.price = r.last_price_ticks;
        f.qty = r.last_qty;
        f.leaves = r.leaves_qty;
        f.side = r.side;
        f.root = r.client_order_id;
        if (idx >= 0) {
            const CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
            f.side = r.side != 0 ? r.side : o.side;
            f.root = o.root_clord != 0 && o.root_clord != kRootUnknown ? o.root_clord : o.clord;
        }
        return f;
    }

    // The gateway and the drop copy report the same fill, but not every field: OUCH has no side, and a price
    // or what is left may be missing. A missing field is no difference.
    [[nodiscard]] static bool same_content(const FillContent& a, const FillContent& b) noexcept {
        const auto differ = [](auto x, auto y) { return x > 0 && y > 0 && x != y; };
        return a.qty == b.qty && !differ(a.price, b.price) && !differ(a.leaves, b.leaves) && !differ(a.side, b.side);
    }

    struct Used {
        ExecMatch match;
        ExecConflict why;
        std::size_t with;  // slot of the content it was compared with
    };
    LLTS_COLD_NOINLINE Used match_used(const protocol::ExecutionReport& r, int32_t idx) const noexcept {
        const auto et = static_cast<protocol::ExecType>(r.exec_type);
        const FillContent now = content(r, idx);
        constexpr std::size_t kNone = kDedupCap;
        std::size_t other = kNone, same_order = kNone;
        std::size_t h = hash(r.exec_id) & (kDedupCap - 1U);
        for (std::size_t n = 0; n < kDedupProbe && dedup_[h] != 0; ++n, h = (h + 1U) & (kDedupCap - 1U)) {
            if (dedup_[h] != r.exec_id) {
                continue;
            }
            const FillContent& f = fills_[h];
            if (f.clord == now.clord || f.root == now.root) {
                if (same_content(f, now)) {
                    return {ExecMatch::REPEATED, ExecConflict::NONE, h};
                }
                same_order = h;
            } else {
                other = h;
            }
        }
        if (et != protocol::ExecType::FILL && et != protocol::ExecType::PARTIAL_FILL) {
            return {ExecMatch::REPEATED, ExecConflict::NONE, 0};  // only fills are told apart
        }
        if (same_order != kNone) {
            return {ExecMatch::CONFLICT, ExecConflict::CONTENT, same_order};
        }
        if (idx < 0 || orders_[static_cast<std::size_t>(idx)].root_clord == kRootUnknown) {
            return {ExecMatch::CONFLICT, ExecConflict::ORDER_GONE, other};
        }
        const CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (static_cast<uint8_t>(r.exec_id >> 56U) != o.venue) {
            return {ExecMatch::CONFLICT, ExecConflict::VENUE, other};
        }
        if (r.last_qty <= 0 || r.last_qty > can_trade(o)) {
            return {ExecMatch::CONFLICT, ExecConflict::TOO_MUCH, other};
        }
        return {ExecMatch::OTHER_ORDER, ExecConflict::NONE, other};
    }

    // What the venue may still trade of an order, also if it is closed here.
    [[nodiscard]] int64_t can_trade(const CoreOrder& o) const noexcept {
        if (o.state == CoreOrderState::PENDING_SUCCESSOR) {
            const int32_t p = find(o.pred_clord);
            return p < 0 ? 0 : orders_[static_cast<std::size_t>(p)].repl_qty - orders_[static_cast<std::size_t>(p)].cum;
        }
        return is_terminal(o.state) ? o.qty - traded(o) : o.leaves;
    }

    LLTS_COLD_NOINLINE bool admit_used(const protocol::ExecutionReport& r, int32_t idx) noexcept {
        const Used u = match_used(r, idx);
        if (u.match == ExecMatch::REPEATED) {
            ++duplicate_execs_;
            return false;
        }
        // Remember this content under the same id as well: it may be repeated, too.
        FillContent now = content(r, idx);
        const bool counted = u.match == ExecMatch::OTHER_ORDER;
        now.refused = counted ? 0 : 1;
        if (counted) {
            ++reuse_.counted;
        } else {
            ++reuse_.conflicts;
            reuse_.exec_id = r.exec_id;
            reuse_.ts_ns = r.header.ts_ns;
            reuse_.reason = static_cast<uint64_t>(u.why);
            reuse_.first = fills_[u.with];
            reuse_.second = now;
        }
        std::size_t h = hash(r.exec_id) & (kDedupCap - 1U);
        for (std::size_t n = 0; n < kDedupProbe; ++n, h = (h + 1U) & (kDedupCap - 1U)) {
            if (dedup_[h] == 0) {
                dedup_[h] = r.exec_id;
                fills_[h] = now;
                return counted;
            }
        }
        evict_for(r, idx);
        fills_[hash(r.exec_id) & (kDedupCap - 1U)] = now;
        return counted;
    }

    // No room near its place: the id that is there is forgotten.
    LLTS_COLD_NOINLINE void evict_for(const protocol::ExecutionReport& r, int32_t idx) noexcept {
        const std::size_t h = hash(r.exec_id) & (kDedupCap - 1U);
        ++reuse_.evicted;
        dedup_[h] = r.exec_id;
        fills_[h] = content(r, idx);
    }

    std::unique_ptr<Tier1Risk> tier1_;
    bool tier1_on_{false};
    std::unique_ptr<CoreOrder[]> orders_;
    // Message limits, by slot: when the order's cancel was decided (sent_ns: when it can go). Kept out of
    // CoreOrder, which is on the hot path and fits a cache line.
    std::unique_ptr<uint64_t[]> cancel_ns_;
    std::unique_ptr<int32_t[]> index_;
    std::unique_ptr<uint64_t[]> index_keys_;
    std::unique_ptr<uint64_t[]> dedup_;
    std::unique_ptr<FillContent[]> fills_;  // same slot: what the id was used for
    ExecReuse reuse_{};
    std::array<int32_t, MaxOrders> free_list_{};
    std::size_t free_top_{0};
    std::array<int32_t, MaxOrders> retired_{};
    uint64_t retired_head_{0};
    uint64_t retired_tail_{0};
    std::array<StrategySlot, MaxStrategies> strat_{};
    std::array<PosState, MaxInstruments> acct_{};
    std::array<std::array<int64_t, MaxInstruments>, kVenueMask + 1U> venue_pos_{};
    std::array<int32_t, MaxInstruments * 2U> book_heads_{};
    AccountLimits acct_limits_{};
    std::array<int64_t, MaxInstruments> ref_px_{};
    std::array<int64_t, MaxInstruments> mark_px_{};
    StpPolicy stp_policy_{StpPolicy::REJECT_INCOMING};
    bool atomic_replace_{false};
    bool armed_{false};
    uint64_t throttled_until_ns_{0};
    uint64_t rate_ready_ns_{0};
    bool recall_replaces_{false};
    uint64_t duplicate_execs_{0};
    uint64_t unknown_reports_{0};
    uint64_t live_orders_{0};
    uint64_t unknown_orders_{0};
    uint64_t now_ns_{0};  // set by every input before it decides anything: not part of a snapshot
};

// Deficit round robin over N strategy intent queues: each round every strategy may dequeue at
// most `quantum` intents, so a flooding strategy cannot starve the others.
// pop(sid, OrderIntent&) -> bool ; handle(const OrderIntent&)
template <std::size_t MaxStrategies = 16>
class FairIntentScheduler {
public:
    explicit FairIntentScheduler(uint32_t quantum = 4) noexcept : quantum_(quantum) {}

    void set_active(uint16_t sid, bool active) noexcept {
        if (sid < MaxStrategies) {
            active_[sid] = active;
        }
    }

    template <typename Pop, typename Handle>
    uint32_t run_round(Pop&& pop, Handle&& handle) noexcept {
        uint32_t total = 0;
        for (std::size_t k = 0; k < MaxStrategies; ++k) {
            const auto sid = static_cast<uint16_t>((start_ + k) % MaxStrategies);
            if (!active_[sid]) {
                continue;
            }
            protocol::OrderIntent in{};
            for (uint32_t q = 0; q < quantum_ && pop(sid, in); ++q) {
                handle(in);
                ++served_[sid];
                ++total;
            }
        }
        start_ = (start_ + 1U) % MaxStrategies;  // rotate who goes first
        return total;
    }

    [[nodiscard]] uint64_t served(uint16_t sid) const noexcept { return served_[sid]; }

private:
    uint32_t quantum_{4};
    std::size_t start_{0};
    std::array<bool, MaxStrategies> active_{};
    std::array<uint64_t, MaxStrategies> served_{};
};

}  // namespace llts::core
