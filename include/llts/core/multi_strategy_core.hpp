#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>

#include "llts/common/platform.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"

namespace llts::core {

// ---------------------------------------------------------------------------------------------
// Multi-strategy isolation inside llts-core:
//   - every strategy has its own budget (position, open orders, order size, notional, message
//     rate) and its own risk state; one strategy exhausting its budget cannot consume another's;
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

struct StrategyBudget {
    int64_t max_long{1000};      // per instrument: pos + pending_buy + qty <= max_long
    int64_t max_short{1000};     // per instrument: pos - pending_sell - qty >= -max_short
    int64_t max_order_qty{100};
    int64_t max_notional_ticks{1'000'000'000'000LL};
    uint32_t max_open_orders{256};
    uint64_t max_msgs_per_sec{0};  // 0 = unlimited
    uint64_t burst{0};
};

struct AccountLimits {
    int64_t max_long{10'000};
    int64_t max_short{10'000};
};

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
};

[[nodiscard]] inline constexpr bool is_terminal(CoreOrderState s) noexcept {
    return s == CoreOrderState::FILLED || s == CoreOrderState::CANCELED || s == CoreOrderState::REJECTED;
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
    uint64_t sent_ns{0};                                // last NEW / CANCEL dispatch (ack timeout)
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
};

// Output actions produced by the core for the order gateways.
struct CoreAction {
    enum class Kind : uint8_t { SEND_NEW = 1, SEND_CANCEL = 2 };
    Kind kind{Kind::SEND_NEW};
    protocol::OrderIntent order{};
};

template <std::size_t MaxStrategies = 16, std::size_t MaxOrders = 16384, std::size_t MaxInstruments = 16>
class MultiStrategyCore {
    static_assert(is_power_of_two(MaxOrders));

public:
    static constexpr std::size_t kHashCap = MaxOrders * 2U;
    static constexpr std::size_t kDedupCap = 65536;

    using Tier1Risk = risk::InlinePreTradeRisk<MaxInstruments, 1, MaxStrategies>;

    MultiStrategyCore()
        : tier1_(std::make_unique<Tier1Risk>()),
          orders_(std::make_unique<CoreOrder[]>(MaxOrders)),
          index_(std::make_unique<int32_t[]>(kHashCap)),
          index_keys_(std::make_unique<uint64_t[]>(kHashCap)),
          dedup_(std::make_unique<uint64_t[]>(kDedupCap)) {
        reset();
    }

    void reset() noexcept {
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            orders_[i] = CoreOrder{};
        }
        for (std::size_t i = 0; i < kHashCap; ++i) {
            index_[i] = -1;
            index_keys_[i] = 0;
        }
        for (std::size_t i = 0; i < kDedupCap; ++i) {
            dedup_[i] = 0;
        }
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
    }

    void configure_strategy(uint16_t sid, const StrategyBudget& b) noexcept {
        if (sid >= MaxStrategies) {
            return;
        }
        StrategySlot& s = strat_[sid];
        s.budget = b;
        s.bucket.configure(b.max_msgs_per_sec, b.burst);
        s.state = StrategyState::ACTIVE;
    }

    void set_account_limits(const AccountLimits& l) noexcept { acct_limits_ = l; }
    void set_stp_policy(StpPolicy p) noexcept { stp_policy_ = p; }
    void set_trading_armed(bool armed) noexcept {
        armed_ = armed;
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
        if (action != protocol::OrderAction::NEW) {
            return reject(s, protocol::RejectReason::INVALID_QTY, s.stats.rejected_risk);
        }
        if (LLTS_UNLIKELY(!armed_)) {
            return reject(s, protocol::RejectReason::TRADING_LOCKED, s.stats.rejected_state);
        }
        if (LLTS_UNLIKELY(s.state != StrategyState::ACTIVE)) {
            return reject(s, protocol::RejectReason::STRATEGY_FAULTED, s.stats.rejected_state);
        }
        const int64_t qty = in.qty;
        const auto side = static_cast<protocol::Side>(in.side);
        if (qty <= 0 || qty > s.budget.max_order_qty || in.price_ticks <= 0 ||
            (side != protocol::Side::BUY && side != protocol::Side::SELL)) {
            return reject(s, protocol::RejectReason::INVALID_QTY, s.stats.rejected_risk);
        }
        if (find(in.client_order_id) >= 0) {
            return reject(s, protocol::RejectReason::DUPLICATE_ORDER, s.stats.rejected_risk);
        }
        const __int128 notional = static_cast<__int128>(in.price_ticks) * static_cast<__int128>(qty);
        if (notional > static_cast<__int128>(s.budget.max_notional_ticks)) {
            return reject(s, protocol::RejectReason::RISK_LIMIT, s.stats.rejected_risk);
        }
        if (s.open_orders >= s.budget.max_open_orders) {
            return reject(s, protocol::RejectReason::RISK_LIMIT, s.stats.rejected_risk);
        }
        // Strategy-level worst case (per instrument)
        PosState& sp = s.pos[in.instrument_id];
        PosState& ap = acct_[in.instrument_id];
        if (side == protocol::Side::BUY) {
            if (sp.pos + sp.pending_buy + qty > s.budget.max_long ||
                ap.pos + ap.pending_buy + qty > acct_limits_.max_long) {
                return reject(s, protocol::RejectReason::RISK_LIMIT, s.stats.rejected_risk);
            }
        } else {
            if (sp.pos - sp.pending_sell - qty < -s.budget.max_short ||
                ap.pos - ap.pending_sell - qty < -acct_limits_.max_short) {
                return reject(s, protocol::RejectReason::RISK_LIMIT, s.stats.rejected_risk);
            }
        }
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
        if (!s.bucket.can_consume(now_ns)) {
            return reject(s, protocol::RejectReason::THROTTLED, s.stats.rejected_throttle);
        }
        // Cross-strategy STP against the account's resting orders on the opposite side.
        if (crosses_own(in.instrument_id, side, in.price_ticks)) {
            if (stp_policy_ == StpPolicy::REJECT_INCOMING) {
                return reject(s, protocol::RejectReason::SELF_TRADE, s.stats.rejected_stp);
            }
            cancel_crossing(in.instrument_id, side, in.price_ticks, emit);
        }
        const int32_t idx = alloc();
        if (idx < 0) {
            return reject(s, protocol::RejectReason::RISK_LIMIT, s.stats.rejected_risk);
        }
        s.bucket.consume(now_ns);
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

    template <typename Emit>
    protocol::RejectReason request_cancel(uint64_t clord, uint16_t requester, Emit&& emit) noexcept {
        const int32_t idx = find(clord);
        if (idx < 0) {
            return protocol::RejectReason::UNKNOWN_ORDER;
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (requester < MaxStrategies && o.strategy != requester) {
            return protocol::RejectReason::UNKNOWN_ORDER;  // isolation: cannot cancel others' orders
        }
        if (is_terminal(o.state) || o.state == CoreOrderState::PENDING_CANCEL ||
            (o.state == CoreOrderState::UNKNOWN && o.prev_state == CoreOrderState::PENDING_CANCEL)) {
            return protocol::RejectReason::NONE;
        }
        if (o.state == CoreOrderState::UNKNOWN) {
            o.prev_state = CoreOrderState::PENDING_CANCEL;  // stays UNKNOWN until resolved
        } else {
            o.state = CoreOrderState::PENDING_CANCEL;
        }
        emit(make_cancel_action(o));
        return protocol::RejectReason::NONE;
    }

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
            if (o.strategy == sid && mark_cancel_sent(o)) {
                emit(make_cancel_action(o));
                ++n;
            }
        }
        strat_[sid].stats.mass_canceled += n;
        return n;
    }

    template <typename Emit>
    uint32_t mass_cancel_all(Emit&& emit) noexcept {
        uint32_t n = 0;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            CoreOrder& o = orders_[i];
            if (mark_cancel_sent(o)) {
                emit(make_cancel_action(o));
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
    // gateways' views have been reconciled).
    uint32_t mark_all_unknown() noexcept {
        uint32_t n = 0;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            n += to_unknown(orders_[i]) ? 1U : 0U;
        }
        return n;
    }
    // PENDING_NEW / PENDING_CANCEL older than `timeout_ns` without any venue answer. Returns a
    // bit set of the venues that got new UNKNOWN orders (bit v = venue v), so the caller can
    // reconcile exactly those.
    uint32_t mark_ack_timeouts(uint64_t now_ns, uint64_t timeout_ns) noexcept {
        uint32_t venues = 0;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            CoreOrder& o = orders_[i];
            if ((o.state == CoreOrderState::PENDING_NEW || o.state == CoreOrderState::PENDING_CANCEL) && o.sent_ns != 0 &&
                now_ns > o.sent_ns && now_ns - o.sent_ns > timeout_ns && to_unknown(o)) {
                venues |= 1U << (o.venue & 31U);
            }
        }
        return venues;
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
        leave_unknown(o, o.prev_state == CoreOrderState::PENDING_CANCEL ? CoreOrderState::PENDING_CANCEL
                                                                          : CoreOrderState::LIVE);
        return true;
    }
    [[nodiscard]] uint64_t unknown_orders() const noexcept { return unknown_orders_; }

    // Apply one execution report. Returns false for duplicates / unknown orders.
    bool on_exec(const protocol::ExecutionReport& r) noexcept {
        if (r.exec_id != 0 && !dedup_insert(r.exec_id)) {
            ++duplicate_execs_;
            return false;
        }
        const int32_t idx = find(r.client_order_id);
        if (idx < 0) {
            ++unknown_reports_;
            return false;
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (is_terminal(o.state)) {
            return false;
        }
        StrategySlot& s = strat_[o.strategy];
        PosState& sp = s.pos[o.instrument];
        PosState& ap = acct_[o.instrument];
        const bool buy = o.side == static_cast<uint8_t>(protocol::Side::BUY);
        if (o.state == CoreOrderState::UNKNOWN && r.exec_type != static_cast<uint8_t>(protocol::ExecType::NONE)) {
            // Any venue answer resolves UNKNOWN; terminal reports close it below.
            leave_unknown(o, o.prev_state == CoreOrderState::PENDING_CANCEL ? CoreOrderState::PENDING_CANCEL
                                                                              : CoreOrderState::LIVE);
        }
        switch (static_cast<protocol::ExecType>(r.exec_type)) {
            case protocol::ExecType::NEW_ACK:
                if (o.state == CoreOrderState::PENDING_NEW) {
                    o.state = CoreOrderState::LIVE;
                }
                o.sent_ns = 0;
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
                if (buy) {
                    sp.pending_buy -= q;
                    ap.pending_buy -= q;
                    sp.pos += q;
                    ap.pos += q;
                } else {
                    sp.pending_sell -= q;
                    ap.pending_sell -= q;
                    sp.pos -= q;
                    ap.pos -= q;
                }
                ++s.stats.fills;
                if (o.leaves == 0) {
                    close(idx, CoreOrderState::FILLED);
                } else if (o.state == CoreOrderState::PENDING_NEW) {
                    o.state = CoreOrderState::LIVE;
                }
                return true;
            }
            case protocol::ExecType::CANCELED:
            case protocol::ExecType::EXPIRED:
            case protocol::ExecType::REJECTED:
                release(o, sp, ap, buy);
                close(idx, static_cast<protocol::ExecType>(r.exec_type) == protocol::ExecType::REJECTED
                               ? CoreOrderState::REJECTED
                               : CoreOrderState::CANCELED);
                return true;
            case protocol::ExecType::CANCEL_REJECTED:
                if (o.state == CoreOrderState::PENDING_CANCEL) {
                    o.state = CoreOrderState::LIVE;
                }
                o.sent_ns = 0;
                return true;
            case protocol::ExecType::NONE:
                return false;
        }
        return false;
    }

    // ---------------- recovery (journal replay / reconciliation) ----------------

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
        if (o.state == CoreOrderState::UNKNOWN) {
            o.prev_state = CoreOrderState::PENDING_CANCEL;
        } else if (!is_terminal(o.state)) {
            o.state = CoreOrderState::PENDING_CANCEL;
        }
    }

    // Reconciliation: the venue side has no record of this order -> it never reached the
    // wire. Release its exposure and close it.
    bool force_close_unsent(uint64_t clord) noexcept {
        const int32_t idx = find(clord);
        if (idx < 0) {
            return false;
        }
        CoreOrder& o = orders_[static_cast<std::size_t>(idx)];
        if (is_terminal(o.state)) {
            return false;
        }
        StrategySlot& s = strat_[o.strategy];
        release(o, s.pos[o.instrument], acct_[o.instrument], o.side == static_cast<uint8_t>(protocol::Side::BUY));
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
    [[nodiscard]] int64_t account_position(uint32_t inst) const noexcept { return acct_[inst].pos; }
    [[nodiscard]] int64_t account_pending_buy(uint32_t inst) const noexcept { return acct_[inst].pending_buy; }
    [[nodiscard]] int64_t account_pending_sell(uint32_t inst) const noexcept { return acct_[inst].pending_sell; }
    [[nodiscard]] uint32_t open_orders(uint16_t sid) const noexcept { return strat_[sid].open_orders; }
    [[nodiscard]] const StrategyStats& stats(uint16_t sid) const noexcept { return strat_[sid].stats; }
    [[nodiscard]] uint64_t duplicate_execs() const noexcept { return duplicate_execs_; }
    [[nodiscard]] uint64_t unknown_reports() const noexcept { return unknown_reports_; }
    [[nodiscard]] uint64_t live_orders() const noexcept { return live_orders_; }

    template <typename Fn>
    void for_each_live(Fn&& fn) const noexcept {
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            const CoreOrder& o = orders_[i];
            if (o.state != CoreOrderState::EMPTY && !is_terminal(o.state)) {
                fn(o);
            }
        }
    }

private:
    struct PosState {
        int64_t pos{0};
        int64_t pending_buy{0};
        int64_t pending_sell{0};
    };

    struct alignas(kCacheLineSize) StrategySlot {
        StrategyState state{StrategyState::INACTIVE};
        uint32_t open_orders{0};
        StrategyBudget budget{};
        risk::IntegerTokenBucket bucket{};
        std::array<PosState, MaxInstruments> pos{};
        StrategyStats stats{};
    };

    static protocol::RejectReason reject(StrategySlot& s, protocol::RejectReason r, uint64_t& bucket) noexcept {
        ++s.stats.rejected;
        ++bucket;
        return r;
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
    bool mark_cancel_sent(CoreOrder& o) noexcept {
        if (o.state == CoreOrderState::PENDING_NEW || o.state == CoreOrderState::LIVE) {
            o.state = CoreOrderState::PENDING_CANCEL;
            return true;
        }
        if (o.state == CoreOrderState::UNKNOWN && o.prev_state != CoreOrderState::PENDING_CANCEL) {
            o.prev_state = CoreOrderState::PENDING_CANCEL;
            return true;
        }
        return false;
    }

    bool to_unknown(CoreOrder& o) noexcept {
        if (o.state != CoreOrderState::PENDING_NEW && o.state != CoreOrderState::LIVE &&
            o.state != CoreOrderState::PENDING_CANCEL) {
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
            o.sent_ns = 0;
            if (unknown_orders_ > 0) {
                --unknown_orders_;
            }
        }
    }

    [[nodiscard]] bool crosses_own(uint32_t inst, protocol::Side side, int64_t px) const noexcept {
        // BUY crosses own SELL at price <= px; SELL crosses own BUY at price >= px.
        const std::size_t opp = book_slot(inst, side == protocol::Side::BUY ? protocol::Side::SELL : protocol::Side::BUY);
        for (int32_t i = book_heads_[opp]; i >= 0; i = orders_[static_cast<std::size_t>(i)].next) {
            const CoreOrder& o = orders_[static_cast<std::size_t>(i)];
            if (o.state == CoreOrderState::PENDING_CANCEL) {
                continue;
            }
            if (side == protocol::Side::BUY ? o.price <= px : o.price >= px) {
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
            if ((side == protocol::Side::BUY ? o.price <= px : o.price >= px) && mark_cancel_sent(o)) {
                ++strat_[o.strategy].stats.stp_cancels;
                emit(make_cancel_action(o));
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

    bool dedup_insert(uint64_t exec_id) noexcept {
        std::size_t h = hash(exec_id) & (kDedupCap - 1U);
        for (std::size_t n = 0; n < 64; ++n) {
            if (dedup_[h] == exec_id) {
                return false;
            }
            if (dedup_[h] == 0) {
                dedup_[h] = exec_id;
                return true;
            }
            h = (h + 1U) & (kDedupCap - 1U);
        }
        dedup_[hash(exec_id) & (kDedupCap - 1U)] = exec_id;  // bounded window: overwrite
        return true;
    }

    std::unique_ptr<Tier1Risk> tier1_;
    bool tier1_on_{false};
    std::unique_ptr<CoreOrder[]> orders_;
    std::unique_ptr<int32_t[]> index_;
    std::unique_ptr<uint64_t[]> index_keys_;
    std::unique_ptr<uint64_t[]> dedup_;
    std::array<int32_t, MaxOrders> free_list_{};
    std::size_t free_top_{0};
    std::array<int32_t, MaxOrders> retired_{};
    uint64_t retired_head_{0};
    uint64_t retired_tail_{0};
    std::array<StrategySlot, MaxStrategies> strat_{};
    std::array<PosState, MaxInstruments> acct_{};
    std::array<int32_t, MaxInstruments * 2U> book_heads_{};
    AccountLimits acct_limits_{};
    StpPolicy stp_policy_{StpPolicy::REJECT_INCOMING};
    bool armed_{false};
    uint64_t duplicate_execs_{0};
    uint64_t unknown_reports_{0};
    uint64_t live_orders_{0};
    uint64_t unknown_orders_{0};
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
