#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <type_traits>

#include "llts/common/fixed_point_price.hpp"
#include "llts/common/platform.hpp"
#include "llts/core/book_view.hpp"
#include "llts/core/oms_risk.hpp"
#include "llts/exec/order_id_codec.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::exec {

// Extended pre-trade risk configuration including Price Collar & Kill Flag.
struct PreTradeRiskConfig {
    int64_t max_long_pos{1000};
    int64_t max_short_pos{-1000};
    int64_t max_order_qty{500};
    int64_t max_notional_ticks{100'000'000'000LL};
    int64_t price_collar_bps{500};  // 500 bps = 5.00% max deviation from ref_price (0 = disabled)
    bool trading_armed{false};      // RSK-07: Fail-Safe Default (TRADING=LOCKED until explicitly armed)
    bool kill_flag{false};
};

enum class OrderState : uint8_t {
    EMPTY = 0,
    PENDING_NEW = 1,
    WORKING = 2,
    PARTIALLY_FILLED = 3,
    PENDING_CANCEL = 4,
    PENDING_REPLACE = 5,
    FILLED = 6,
    CANCELED = 7,
    REJECTED = 8,
    REPLACED = 9,
    UNKNOWN = 10,
};

[[nodiscard]] inline constexpr bool is_terminal_state(OrderState s) noexcept {
    return s == OrderState::FILLED || s == OrderState::CANCELED ||
           s == OrderState::REJECTED || s == OrderState::REPLACED;
}

enum class OmsEventKind : uint8_t {
    ACCEPTED = 0,
    EXECUTED = 1,
    CANCELED = 2,
    REPLACED = 3,
    REJECTED = 4,
    CANCEL_REJECTED = 5,
    REPLACE_REJECTED = 6,
};

inline constexpr std::size_t kOrderStateCount = 11;
inline constexpr std::size_t kOmsEventKindCount = 7;

// Transition actions for the table-driven Out-of-Order Fault-Tolerant OMS state machine.
enum class TransitionAction : uint8_t {
    IGNORE = 0,
    ACK_LIVE,          // PendingNew -> Working (or absorb late Ack if already filled/pending!)
    APPLY_FILL,        // Works even in PendingNew (Fill before Ack!), PendingCancel, PendingReplace!
    APPLY_CANCEL,      // Terminal cancel, release exact reserved_exposure
    APPLY_REPLACE,     // Link old -> new ClOrdID, adjust leaves_qty = max(0, new_qty - cum_qty)
    APPLY_REJECT,      // Terminal reject on New
    APPLY_CANCEL_REJ,  // Revert PendingCancel -> Working / PartiallyFilled (keep exposure!)
    APPLY_REPLACE_REJ, // Revert PendingReplace -> Working / PartiallyFilled, release extra reserve!
    APPLY_FILL_TO_SUCCESSOR,  // Late fill on a REPLACED id: executed at the venue BEFORE the replace;
                              // book it and carry it to the replacement order (cum/leaves/reserve).
};

// Compile-time 11 x 7 State Transition Table (zero heap, cache-resident, fully auditable).
inline constexpr std::array<std::array<TransitionAction, kOmsEventKindCount>, kOrderStateCount>
    kOmsTransitionTable = {{
        // EMPTY
        {TransitionAction::IGNORE, TransitionAction::IGNORE, TransitionAction::IGNORE,
         TransitionAction::IGNORE, TransitionAction::IGNORE, TransitionAction::IGNORE,
         TransitionAction::IGNORE},
        // PENDING_NEW  (Fill-before-Accepted supported!)
        {TransitionAction::ACK_LIVE, TransitionAction::APPLY_FILL, TransitionAction::APPLY_CANCEL,
         TransitionAction::IGNORE, TransitionAction::APPLY_REJECT, TransitionAction::IGNORE,
         TransitionAction::IGNORE},
        // WORKING
        {TransitionAction::IGNORE, TransitionAction::APPLY_FILL, TransitionAction::APPLY_CANCEL,
         TransitionAction::APPLY_REPLACE, TransitionAction::IGNORE, TransitionAction::IGNORE,
         TransitionAction::IGNORE},
        // PARTIALLY_FILLED (Late Accepted safely absorbed!)
        {TransitionAction::ACK_LIVE, TransitionAction::APPLY_FILL, TransitionAction::APPLY_CANCEL,
         TransitionAction::APPLY_REPLACE, TransitionAction::IGNORE, TransitionAction::IGNORE,
         TransitionAction::IGNORE},
        // PENDING_CANCEL (In-flight Fill + late CancelReject supported!)
        // REJECTED: the venue refused the NEW order itself while our cancel was on the wire
        // (cancel sent before the reject arrived) -> terminal, release the whole reservation.
        {TransitionAction::ACK_LIVE, TransitionAction::APPLY_FILL, TransitionAction::APPLY_CANCEL,
         TransitionAction::IGNORE, TransitionAction::APPLY_REJECT, TransitionAction::APPLY_CANCEL_REJ,
         TransitionAction::IGNORE},
        // PENDING_REPLACE (In-flight Fill during Replace + Replaced/ReplaceReject supported!)
        // REJECTED: NEW refused (e.g. POST_ONLY would cross) while a replace was on the wire.
        {TransitionAction::ACK_LIVE, TransitionAction::APPLY_FILL, TransitionAction::APPLY_CANCEL,
         TransitionAction::APPLY_REPLACE, TransitionAction::APPLY_REJECT, TransitionAction::IGNORE,
         TransitionAction::APPLY_REPLACE_REJ},
        // FILLED (Terminal: late Ack or CancelReject absorbed without mutating state!)
        {TransitionAction::IGNORE, TransitionAction::IGNORE, TransitionAction::IGNORE,
         TransitionAction::IGNORE, TransitionAction::IGNORE, TransitionAction::IGNORE,
         TransitionAction::IGNORE},
        // CANCELED (Terminal)
        {TransitionAction::IGNORE, TransitionAction::IGNORE, TransitionAction::IGNORE,
         TransitionAction::IGNORE, TransitionAction::IGNORE, TransitionAction::IGNORE,
         TransitionAction::IGNORE},
        // REJECTED (Terminal)
        {TransitionAction::IGNORE, TransitionAction::IGNORE, TransitionAction::IGNORE,
         TransitionAction::IGNORE, TransitionAction::IGNORE, TransitionAction::IGNORE,
         TransitionAction::IGNORE},
        // REPLACED (Terminal on old ClOrdID; a fill that crossed the REPLACED on a reordering exec
        // path is still real: carried to the successor ClOrdID)
        {TransitionAction::IGNORE, TransitionAction::APPLY_FILL_TO_SUCCESSOR, TransitionAction::IGNORE,
         TransitionAction::IGNORE, TransitionAction::IGNORE, TransitionAction::IGNORE,
         TransitionAction::IGNORE},
        // UNKNOWN (Accepts late fills/cancels for reconciliation)
        {TransitionAction::ACK_LIVE, TransitionAction::APPLY_FILL, TransitionAction::APPLY_CANCEL,
         TransitionAction::APPLY_REPLACE, TransitionAction::APPLY_REJECT,
         TransitionAction::APPLY_CANCEL_REJ, TransitionAction::APPLY_REPLACE_REJ},
    }};

struct ManagedOrder {
    uint64_t client_order_id{0};
    uint64_t pending_replace_clord_id{0};
    uint64_t exchange_order_ref{0};
    uint32_t instrument_id{0};
    protocol::Side side{protocol::Side::NONE};
    OrderState state{OrderState::EMPTY};
    int64_t price_ticks{0};
    int64_t pending_replace_price_ticks{0};
    int64_t orig_qty{0};
    int64_t pending_replace_qty{0};
    int64_t cum_qty{0};
    int64_t leaves_qty{0};
    // Exact exposure currently reserved in Risk ledger for this order slot!
    // During PENDING_REPLACE, reserved_qty covers worst-case max(leaves_qty, replace_qty - cum_qty).
    int64_t reserved_qty{0};
    bool ack_received{false};
    bool occupied{false};

    [[nodiscard]] bool is_terminal() const noexcept { return is_terminal_state(state); }
};

// Table-driven, out-of-order fault-tolerant OMS + worst-case exposure Pre-trade Risk Gate.
// Direct O(1) indexing via OrderIdCodec::slot_index<MaxOrders>(clord_id) with linear probing fallback.
//
// Phase 4 single-variable A/B switches (bench_phase4 [4]); both variants are bit-identical:
//   BranchlessRisk : evaluate every pre-trade check unconditionally into a failure bit mask and
//                    pick the highest-priority reason with countr_zero (no early-exit branches).
//   KeySoA         : hot/cold split - client_order_id keys live in a dense uint64_t array that
//                    the open-addressing probe walks, instead of the 96 B ManagedOrder records.
template <std::size_t MaxOrders = 4096, std::size_t DedupTableSize = 16384,
          bool BranchlessRisk = false, bool KeySoA = false>
class OrderStateMachine {
    static_assert(is_power_of_two(MaxOrders));
    static_assert(is_power_of_two(DedupTableSize));

public:
    explicit OrderStateMachine(PreTradeRiskConfig cfg = {}) noexcept { reset(cfg); }

    void reset(PreTradeRiskConfig cfg = {}) noexcept {
        cfg_ = cfg;
        active_orders_.fill(ManagedOrder{});
        if constexpr (KeySoA) {
            keys_.fill(0);
        }
        recent_terminal_.fill(ManagedOrder{});
        dedup_.clear();
        net_position_ = 0;
        pending_buy_qty_ = 0;
        pending_sell_qty_ = 0;
        cash_ticks_ = 0;
        total_filled_buy_ = 0;
        total_filled_sell_ = 0;
        active_order_count_ = 0;
        total_orders_submitted_ = 0;
        total_orders_rejected_ = 0;
        total_fills_ = 0;
        duplicate_execs_ = 0;
        changes_deferred_ = 0;
        late_change_rejects_ = 0;
        unattributed_rejects_ = 0;
        unattributed_reports_ = 0;
        implicit_replaces_ = 0;
        out_of_order_events_ = 0;
    }

    void trip_kill_flag() noexcept { cfg_.kill_flag = true; }
    void clear_kill_flag() noexcept { cfg_.kill_flag = false; }
    void set_trading_armed(bool armed) noexcept { cfg_.trading_armed = armed; }
    // Live control-plane risk parameter update (e.g. RCU hot-reload) without clearing orders or
    // positions. Preserves the active kill_flag unless the caller explicitly clears it.
    void update_risk_config(const PreTradeRiskConfig& next) noexcept {
        const bool keep_kill = cfg_.kill_flag;
        cfg_ = next;
        cfg_.kill_flag = keep_kill || next.kill_flag;
    }

    // Pure (const) pre-trade evaluation: same checks, same priority as submit_new, no mutation.
    // Used by submit_new itself and by the dry_run cache-warming path.
    [[nodiscard]] protocol::RejectReason evaluate_new(uint32_t /*instrument_id*/, uint64_t clord_id,
                                                      protocol::Side side, int64_t price_ticks,
                                                      int64_t qty,
                                                      int64_t ref_price_ticks = 0) const noexcept {
        if constexpr (BranchlessRisk) {
            return evaluate_new_branchless(clord_id, side, price_ticks, qty, ref_price_ticks);
        } else {
            return evaluate_new_branchy(clord_id, side, price_ticks, qty, ref_price_ticks);
        }
    }

    // Pre-trade Risk Gate + register new order in PENDING_NEW.
    // `ref_price_ticks` (optional BBO mid): when > 0 and price_collar_bps > 0, enforces Price Collar.
    [[nodiscard]] protocol::RejectReason submit_new(
        uint64_t clord_id, uint32_t instrument_id, protocol::Side side,
        int64_t price_ticks, int64_t qty, int64_t ref_price_ticks = 0) noexcept {
        const protocol::RejectReason rej =
            evaluate_new(instrument_id, clord_id, side, price_ticks, qty, ref_price_ticks);
        if (rej != protocol::RejectReason::NONE) {
            ++total_orders_rejected_;
            return rej;
        }
        // evaluate_new proved the worst-case exposure fits: reserve it.
        force_add_exposure(side, qty);

        ManagedOrder* slot = allocate_slot(clord_id);
        if (slot == nullptr) {
            release_exposure(side, qty);
            ++total_orders_rejected_;
            return protocol::RejectReason::RISK_LIMIT;
        }

        *slot = ManagedOrder{
            .client_order_id = clord_id,
            .pending_replace_clord_id = 0,
            .exchange_order_ref = 0,
            .instrument_id = instrument_id,
            .side = side,
            .state = OrderState::PENDING_NEW,
            .price_ticks = price_ticks,
            .pending_replace_price_ticks = 0,
            .orig_qty = qty,
            .pending_replace_qty = 0,
            .cum_qty = 0,
            .leaves_qty = qty,
            .reserved_qty = qty,
            .ack_received = false,
            .occupied = true,
        };
        commit_key(slot);
        ++active_order_count_;
        ++total_orders_submitted_;
        return protocol::RejectReason::NONE;
    }

    // At most ONE change request (cancel or replace) may be in flight per order. While the venue
    // has not answered the previous one, the order's identity at the venue is undetermined: a
    // second REPLACE/CANCEL would still name the old ClOrdID, and once the first replace lands the
    // venue no longer knows that id -> a late "too late to replace/cancel" UNKNOWN_ORDER reject
    // (and, for cancel-during-replace, a REPLACED that PENDING_CANCEL would have to ignore,
    // orphaning the replacement at the venue). The caller must retry against whatever id
    // survives the in-flight change (REPLACED -> new id, REPLACE_REJ -> same id).
    [[nodiscard]] static constexpr bool change_in_flight(OrderState s) noexcept {
        return s == OrderState::PENDING_REPLACE || s == OrderState::PENDING_CANCEL;
    }

    // Request Cancel: transitions to PENDING_CANCEL WITHOUT releasing any reserved exposure!
    // THROTTLED = a cancel/replace for this order is already in flight (nothing to send).
    [[nodiscard]] protocol::RejectReason request_cancel(uint64_t orig_clord_id) noexcept {
        ManagedOrder* ord = find_order(orig_clord_id);
        if (ord == nullptr || ord->is_terminal()) {
            return protocol::RejectReason::UNKNOWN_ORDER;
        }
        if (change_in_flight(ord->state)) {
            ++changes_deferred_;
            return protocol::RejectReason::THROTTLED;
        }
        ord->state = OrderState::PENDING_CANCEL;
        return protocol::RejectReason::NONE;
    }

    // Request Replace (Cancel/Replace):
    // Reserves additional worst-case exposure if new_qty > orig_qty (or worst-case old/new overlap).
    // THROTTLED = a cancel/replace for this order is already in flight (see change_in_flight).
    [[nodiscard]] protocol::RejectReason request_replace(
        uint64_t orig_clord_id, uint64_t new_clord_id, int64_t new_price_ticks,
        int64_t new_qty, int64_t ref_price_ticks = 0) noexcept {
        if (cfg_.kill_flag) {
            return protocol::RejectReason::KILL_SWITCH;
        }
        if (!cfg_.trading_armed) {
            return protocol::RejectReason::TRADING_LOCKED;
        }
        ManagedOrder* ord = find_order(orig_clord_id);
        if (ord == nullptr || ord->is_terminal()) {
            return protocol::RejectReason::UNKNOWN_ORDER;
        }
        if (change_in_flight(ord->state)) {
            ++changes_deferred_;
            return protocol::RejectReason::THROTTLED;
        }
        if (new_clord_id == 0 || find_order(new_clord_id) != nullptr) {
            return protocol::RejectReason::DUPLICATE_ORDER;
        }
        if (new_price_ticks <= 0) {
            return protocol::RejectReason::INVALID_PRICE;
        }
        if (new_qty <= 0 || new_qty > cfg_.max_order_qty) {
            return protocol::RejectReason::INVALID_QTY;
        }
        if (ref_price_ticks > 0 && cfg_.price_collar_bps > 0) {
            const int64_t diff = (new_price_ticks > ref_price_ticks)
                                     ? (new_price_ticks - ref_price_ticks)
                                     : (ref_price_ticks - new_price_ticks);
            const __int128 max_dev = (static_cast<__int128>(ref_price_ticks) *
                                      static_cast<__int128>(cfg_.price_collar_bps)) /
                                     10'000;
            if (static_cast<__int128>(diff) > max_dev) {
                return protocol::RejectReason::INVALID_PRICE;
            }
        }
        const auto notional =
            common::FixedPointPrice::from_ticks(new_price_ticks).checked_notional_ticks(new_qty);
        if (!notional.has_value() || *notional > cfg_.max_notional_ticks) {
            return protocol::RejectReason::RISK_LIMIT;
        }

        // Worst-case exposure during Replace transition:
        // Target remaining qty if replace succeeds is max(0, new_qty - cum_qty);
        // Worst-case exposure must cover max(current_reserved, target_remaining).
        const int64_t target_leaves = (new_qty > ord->cum_qty) ? (new_qty - ord->cum_qty) : 0;
        const int64_t worst_case_need =
            (target_leaves > ord->reserved_qty) ? target_leaves : ord->reserved_qty;
        const int64_t extra_reserve = worst_case_need - ord->reserved_qty;
        if (extra_reserve > 0) {
            if (!try_reserve_exposure(ord->side, extra_reserve)) {
                return protocol::RejectReason::RISK_LIMIT;
            }
            ord->reserved_qty += extra_reserve;
        }

        ord->pending_replace_clord_id = new_clord_id;
        ord->pending_replace_price_ticks = new_price_ticks;
        ord->pending_replace_qty = new_qty;
        ord->state = OrderState::PENDING_REPLACE;
        return protocol::RejectReason::NONE;
    }

    // ---------------- Inbound Exchange Events (OUCH or Canonical) ----------------

    bool on_accepted(const OuchAccepted& msg) noexcept {
        ManagedOrder* ord = find_order(msg.client_order_id);
        if (ord == nullptr) {
            return false;
        }
        const auto act = table_action(ord->state, OmsEventKind::ACCEPTED);
        if (act == TransitionAction::IGNORE) {
            if (!ord->ack_received) {
                ord->ack_received = true;
                ord->exchange_order_ref = msg.exchange_order_ref;
                ++out_of_order_events_;
            }
            return false;
        }
        ord->ack_received = true;
        ord->exchange_order_ref = msg.exchange_order_ref;
        if (ord->state == OrderState::PENDING_NEW) {
            ord->state = (ord->cum_qty > 0) ? OrderState::PARTIALLY_FILLED : OrderState::WORKING;
        } else {
            // Late Accepted arrived after Fill or PendingCancel/PendingReplace -> keep current state!
            ++out_of_order_events_;
        }
        return true;
    }

    bool on_executed(const OuchExecuted& msg) noexcept {
        if (msg.exec_id != 0 && !dedup_.insert_if_new(msg.exec_id)) {
            ++duplicate_execs_;
            return false;
        }
        ManagedOrder* ord = find_order(msg.client_order_id);
        if (ord == nullptr) {
            // Fill on a replacement ClOrdID whose REPLACED is still behind it on the exec path.
            ord = adopt_pending_replacement(msg.client_order_id, msg.timestamp_ns);
            if (ord == nullptr) {
                ++unattributed_reports_;
                return false;
            }
        }
        const int64_t fill_qty = static_cast<int64_t>(msg.exec_qty);
        if (fill_qty <= 0) {
            return false;
        }
        const auto act = table_action(ord->state, OmsEventKind::EXECUTED);
        if (act == TransitionAction::APPLY_FILL_TO_SUCCESSOR) {
            // A pre-replace fill may arrive even after A -> B -> C. Follow the retired
            // links and apply it once to the live descendant, using the original fill price.
            ++out_of_order_events_;
            const auto side = ord->side;
            for (std::size_t i = 0; i < MaxOrders && ord != nullptr && ord->state == OrderState::REPLACED; ++i) {
                ord->cum_qty += fill_qty;
                ord = find_order(ord->pending_replace_clord_id);
            }
            if (ord == nullptr || ord->is_terminal()) {
                // The successor has since closed. There is no live reserve left to release.
                apply_fill_to_risk(side, fill_qty, 0, msg.exec_price_ticks);
                ++total_fills_;
                return true;
            }
        } else if (act != TransitionAction::APPLY_FILL) {
            return false;
        }

        // Detect Fill arriving before Accepted!
        if (ord->state == OrderState::PENDING_NEW && !ord->ack_received) {
            ++out_of_order_events_;
        }

        const int64_t applied = (fill_qty <= ord->leaves_qty) ? fill_qty : ord->leaves_qty;
        ord->cum_qty += applied;
        ord->leaves_qty -= applied;

        // Release fill_qty from order's reserved_qty & update net_position + cash_ticks.
        const int64_t rel_from_res = (applied <= ord->reserved_qty) ? applied : ord->reserved_qty;
        ord->reserved_qty -= rel_from_res;
        apply_fill_to_risk(ord->side, applied, rel_from_res, msg.exec_price_ticks);
        ++total_fills_;

        if (ord->leaves_qty == 0) {
            // If there was any extra replace reservation remaining, release it on full fill!
            if (ord->reserved_qty > 0) {
                release_exposure(ord->side, ord->reserved_qty);
                ord->reserved_qty = 0;
            }
            ord->state = OrderState::FILLED;
            if (active_order_count_ > 0) {
                --active_order_count_;
            }
            retire_active_order(ord->client_order_id);
        } else if (ord->state == OrderState::PENDING_NEW || ord->state == OrderState::WORKING) {
            ord->state = OrderState::PARTIALLY_FILLED;
        }
        // Note: if PENDING_CANCEL or PENDING_REPLACE with leaves > 0, stay in PENDING_*!
        return true;
    }

    bool on_canceled(const OuchCanceled& msg) noexcept {
        ManagedOrder* ord = find_order(msg.client_order_id);
        if (ord == nullptr) {
            // Cancel (e.g. cancel-on-disconnect) of a replacement whose REPLACED is still behind it.
            ord = adopt_pending_replacement(msg.client_order_id, msg.timestamp_ns);
            if (ord == nullptr) {
                ++unattributed_reports_;
                return false;
            }
        }
        const auto act = table_action(ord->state, OmsEventKind::CANCELED);
        if (act != TransitionAction::APPLY_CANCEL) {
            return false;
        }
        if (ord->reserved_qty > 0) {
            release_exposure(ord->side, ord->reserved_qty);
            ord->reserved_qty = 0;
        }
        ord->leaves_qty = 0;
        ord->state = OrderState::CANCELED;
        if (active_order_count_ > 0) {
            --active_order_count_;
        }
        retire_active_order(ord->client_order_id);
        return true;
    }

    bool on_replaced(const OuchReplaced& msg) noexcept {
        ManagedOrder* old_ord = find_order(msg.orig_client_order_id);
        if (old_ord == nullptr) {
            return false;
        }
        const auto act = table_action(old_ord->state, OmsEventKind::REPLACED);
        if (act != TransitionAction::APPLY_REPLACE) {
            if (old_ord->state == OrderState::REPLACED &&
                old_ord->pending_replace_clord_id == msg.new_client_order_id) {
                // Already applied implicitly (a report on the new id overtook this REPLACED):
                // only the venue's order reference was unknown until now.
                if (ManagedOrder* succ = find_order(msg.new_client_order_id); succ != nullptr) {
                    succ->exchange_order_ref = msg.exchange_order_ref;
                }
            }
            return false;
        }

        if (old_ord->state == OrderState::PENDING_REPLACE &&
            old_ord->pending_replace_clord_id != msg.new_client_order_id) {
            ++unattributed_reports_;
            return false;  // stale/mismatched acknowledgement must not steal the pending link
        }

        // Compute exact new remaining quantity accounting for any fills that occurred in-flight!
        const int64_t new_total_qty = static_cast<int64_t>(msg.qty);
        const int64_t new_leaves =
            (new_total_qty > old_ord->cum_qty) ? (new_total_qty - old_ord->cum_qty) : 0;

        // Reconcile reserved exposure: adjust difference between old_ord->reserved_qty and new_leaves.
        const int64_t prev_reserved = old_ord->reserved_qty;
        if (new_leaves < prev_reserved) {
            release_exposure(old_ord->side, prev_reserved - new_leaves);
        } else if (new_leaves > prev_reserved) {
            // Exchange accepted more than reserved (shouldn't happen when request_replace ran,
            // but keep ledger exact!).
            force_add_exposure(old_ord->side, new_leaves - prev_reserved);
        }

        const protocol::Side side = old_ord->side;
        const uint32_t inst = old_ord->instrument_id;
        const int64_t cum_qty = old_ord->cum_qty;

        // Transition old order to terminal REPLACED and retire it from active table. The retired
        // record keeps its successor id, so a late fill on the old id can be carried over.
        old_ord->reserved_qty = 0;
        old_ord->leaves_qty = 0;
        old_ord->pending_replace_clord_id = msg.new_client_order_id;
        old_ord->state = OrderState::REPLACED;
        retire_active_order(msg.orig_client_order_id);

        if (new_leaves == 0) {
            if (active_order_count_ > 0) {
                --active_order_count_;
            }
            return true;
        }

        // Allocate slot for new_client_order_id inheriting cum_qty & exact new_leaves reservation.
        ManagedOrder* new_ord = allocate_slot(msg.new_client_order_id);
        if (new_ord == nullptr) {
            release_exposure(side, new_leaves);
            if (active_order_count_ > 0) {
                --active_order_count_;
            }
            return false;
        }
        *new_ord = ManagedOrder{
            .client_order_id = msg.new_client_order_id,
            .pending_replace_clord_id = 0,
            .exchange_order_ref = msg.exchange_order_ref,
            .instrument_id = inst,
            .side = side,
            .state = (cum_qty > 0) ? OrderState::PARTIALLY_FILLED : OrderState::WORKING,
            .price_ticks = msg.price_ticks,
            .pending_replace_price_ticks = 0,
            .orig_qty = new_total_qty,
            .pending_replace_qty = 0,
            .cum_qty = cum_qty,
            .leaves_qty = new_leaves,
            .reserved_qty = new_leaves,
            .ack_received = true,
            .occupied = true,
        };
        commit_key(new_ord);
        return true;
    }

    bool on_rejected(const OuchRejected& msg) noexcept {
        ManagedOrder* ord = find_order(msg.client_order_id);
        if (ord == nullptr) {
            ++unattributed_rejects_;
            return false;
        }
        const bool is_change = msg.orig_msg_type == static_cast<uint8_t>(OuchInboundType::CANCEL_ORDER) ||
                               msg.orig_msg_type == static_cast<uint8_t>(OuchInboundType::REPLACE_ORDER);
        if (is_change && msg.reason == protocol::RejectReason::UNKNOWN_ORDER && ord->is_terminal()) {
            // Cancel/replace that crossed a fill / cancel / replace of the same order on the
            // wire: the venue had already retired the id (FIFO exec path -> the OMS has already
            // seen that terminal report). Benign race, not a business reject.
            ++late_change_rejects_;
            return false;
        }

        if (msg.orig_msg_type == static_cast<uint8_t>(OuchInboundType::CANCEL_ORDER)) {
            const auto act = table_action(ord->state, OmsEventKind::CANCEL_REJECTED);
            if (act == TransitionAction::APPLY_CANCEL_REJ) {
                ord->state =
                    (ord->cum_qty > 0) ? OrderState::PARTIALLY_FILLED : OrderState::WORKING;
                return true;
            }
            return false;
        }

        if (msg.orig_msg_type == static_cast<uint8_t>(OuchInboundType::REPLACE_ORDER)) {
            const auto act = table_action(ord->state, OmsEventKind::REPLACE_REJECTED);
            if (act == TransitionAction::APPLY_REPLACE_REJ) {
                // Release any extra reservation added for the rejected replace!
                if (ord->reserved_qty > ord->leaves_qty) {
                    release_exposure(ord->side, ord->reserved_qty - ord->leaves_qty);
                    ord->reserved_qty = ord->leaves_qty;
                }
                ord->pending_replace_clord_id = 0;
                ord->pending_replace_qty = 0;
                ord->pending_replace_price_ticks = 0;
                ord->state =
                    (ord->cum_qty > 0) ? OrderState::PARTIALLY_FILLED : OrderState::WORKING;
                return true;
            }
            return false;
        }

        // New order rejected
        const auto act = table_action(ord->state, OmsEventKind::REJECTED);
        if (act != TransitionAction::APPLY_REJECT) {
            return false;
        }
        if (ord->reserved_qty > 0) {
            release_exposure(ord->side, ord->reserved_qty);
            ord->reserved_qty = 0;
        }
        ord->leaves_qty = 0;
        ord->pending_replace_clord_id = 0;
        ord->pending_replace_qty = 0;
        ord->pending_replace_price_ticks = 0;
        ord->state = OrderState::REJECTED;
        if (active_order_count_ > 0) {
            --active_order_count_;
        }
        retire_active_order(ord->client_order_id);
        return true;
    }

    // Unified dispatch from decoded OUCH outbound report.
    bool on_ouch_outbound(const OuchOutboundDecoded& msg) noexcept {
        switch (msg.type) {
            case OuchOutboundType::ACCEPTED:
                return on_accepted(msg.accepted);
            case OuchOutboundType::EXECUTED:
                return on_executed(msg.executed);
            case OuchOutboundType::CANCELED:
                return on_canceled(msg.canceled);
            case OuchOutboundType::REPLACED:
                return on_replaced(msg.replaced);
            case OuchOutboundType::REJECTED:
                return on_rejected(msg.rejected);
        }
        return false;
    }

    // Direct O(1) lookup via OrderIdCodec::slot_index (zero global hash map!)
    // Checks active_orders_ (backward-shift open-addressed table, load factor ~0.5%) first,
    // then O(1) direct-mapped recent_terminal_ cache for terminal/late out-of-order lookups.
    [[nodiscard]] const ManagedOrder* find_order(uint64_t clord_id) const noexcept {
        if (clord_id == 0) {
            return nullptr;
        }
        const std::size_t home = OrderIdCodec::slot_index<MaxOrders>(clord_id);
        std::size_t idx = home;
        if constexpr (KeySoA) {
            const uint64_t want = key_of(clord_id);
            for (std::size_t probe = 0; probe < MaxOrders; ++probe) {
                const uint64_t k = keys_[idx];
                if (k == 0) {
                    break;
                }
                if (k == want) {
                    return &active_orders_[idx];
                }
                idx = (idx + 1U) & (MaxOrders - 1U);
            }
        } else {
            for (std::size_t probe = 0; probe < MaxOrders; ++probe) {
                const ManagedOrder& o = active_orders_[idx];
                if (!o.occupied) {
                    break;
                }
                if (o.client_order_id == clord_id) {
                    return &o;
                }
                idx = (idx + 1U) & (MaxOrders - 1U);
            }
        }
        const ManagedOrder& term = recent_terminal_[home];
        if (term.occupied && term.client_order_id == clord_id) {
            return &term;
        }
        return nullptr;
    }

    [[nodiscard]] ManagedOrder* find_order(uint64_t clord_id) noexcept {
        return const_cast<ManagedOrder*>(
            static_cast<const OrderStateMachine*>(this)->find_order(clord_id));
    }

    [[nodiscard]] int64_t net_position() const noexcept { return net_position_; }
    [[nodiscard]] int64_t pending_buy_qty() const noexcept { return pending_buy_qty_; }
    [[nodiscard]] int64_t pending_sell_qty() const noexcept { return pending_sell_qty_; }
    [[nodiscard]] int64_t cash_ticks() const noexcept { return cash_ticks_; }
    [[nodiscard]] int64_t mark_to_market_pnl_ticks(int64_t mark_price_ticks) const noexcept {
        return cash_ticks_ + net_position_ * mark_price_ticks;
    }
    [[nodiscard]] int64_t total_filled_buy() const noexcept { return total_filled_buy_; }
    [[nodiscard]] int64_t total_filled_sell() const noexcept { return total_filled_sell_; }
    [[nodiscard]] uint64_t active_order_count() const noexcept { return active_order_count_; }

    // RSK-03: LinkDown / Timeout -> UNKNOWN (exposure stays reserved). The UNKNOWN row of the
    // transition table then accepts the late reports (or reconciliation) that resolve it.
    // Session lost: every non-terminal order becomes UNKNOWN. Returns the number marked.
    uint32_t on_link_down() noexcept {
        uint32_t n = 0;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            if (slot_occupied(i) && mark_unknown(active_orders_[i])) {
                ++n;
            }
        }
        return n;
    }
    // No acknowledgement for one order within the caller's timeout (PENDING_* only).
    bool on_ack_timeout(uint64_t clord_id) noexcept {
        ManagedOrder* o = find_order(clord_id);
        if (o == nullptr || (o->state != OrderState::PENDING_NEW && o->state != OrderState::PENDING_CANCEL &&
                             o->state != OrderState::PENDING_REPLACE)) {
            return false;
        }
        return mark_unknown(*o);
    }
    [[nodiscard]] uint64_t unknown_order_count() const noexcept {
        uint64_t n = 0;
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            n += (slot_occupied(i) && active_orders_[i].state == OrderState::UNKNOWN) ? 1U : 0U;
        }
        return n;
    }
    [[nodiscard]] uint64_t total_orders_submitted() const noexcept {
        return total_orders_submitted_;
    }
    [[nodiscard]] uint64_t total_orders_rejected() const noexcept { return total_orders_rejected_; }
    [[nodiscard]] uint64_t total_fills() const noexcept { return total_fills_; }
    [[nodiscard]] uint64_t duplicate_execs() const noexcept { return duplicate_execs_; }
    // cancel/replace requests refused because another change for the order was still in flight
    [[nodiscard]] uint64_t changes_deferred() const noexcept { return changes_deferred_; }
    // UNKNOWN_ORDER on a cancel/replace whose order the OMS already holds as terminal (benign)
    [[nodiscard]] uint64_t late_change_rejects() const noexcept { return late_change_rejects_; }
    // venue rejects naming a ClOrdID the OMS cannot find at all
    [[nodiscard]] uint64_t unattributed_rejects() const noexcept { return unattributed_rejects_; }
    // fills / cancels naming a ClOrdID the OMS cannot attribute to any order (should stay 0)
    [[nodiscard]] uint64_t unattributed_reports() const noexcept { return unattributed_reports_; }
    // REPLACED applied implicitly because a report on the replacement id arrived first
    [[nodiscard]] uint64_t implicit_replaces() const noexcept { return implicit_replaces_; }
    [[nodiscard]] uint64_t out_of_order_events() const noexcept { return out_of_order_events_; }
    [[nodiscard]] const PreTradeRiskConfig& config() const noexcept { return cfg_; }

    // Visit every non-terminal order (operational paths such as mass cancel; linear scan of the
    // MaxOrders slots, never on the per-event hot path).
    template <typename Fn>
    void for_each_open(Fn&& fn) const noexcept {
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            if (slot_occupied(i) && !active_orders_[i].is_terminal()) {
                fn(active_orders_[i]);
            }
        }
    }

private:
    static bool mark_unknown(ManagedOrder& o) noexcept {
        if (o.state == OrderState::EMPTY || o.state == OrderState::UNKNOWN || is_terminal_state(o.state)) {
            return false;
        }
        o.state = OrderState::UNKNOWN;  // reserved_qty untouched: exposure kept until resolved
        return true;
    }

    // A report names `new_id`, unknown to the table: if it is the replacement requested by an
    // order still in PENDING_REPLACE, the venue has already executed that replace and its
    // REPLACED is behind on the (reordering) exec path. Apply the replace now from the requested
    // terms (the same computation the REPLACED would trigger) and return the new order; the late
    // REPLACED is then absorbed by the REPLACED-state row. Rare path: linear scan.
    [[nodiscard]] ManagedOrder* adopt_pending_replacement(uint64_t new_id, uint64_t ts_ns) noexcept {
        if (new_id == 0) {
            return nullptr;
        }
        for (std::size_t i = 0; i < MaxOrders; ++i) {
            if (!slot_occupied(i)) {
                continue;
            }
            const ManagedOrder& o = active_orders_[i];
            if (o.state != OrderState::PENDING_REPLACE || o.pending_replace_clord_id != new_id) {
                continue;
            }
            const int64_t leaves = o.pending_replace_qty > o.cum_qty ? o.pending_replace_qty - o.cum_qty : 0;
            const OuchReplaced implicit{
                .timestamp_ns = ts_ns,
                .orig_client_order_id = o.client_order_id,
                .new_client_order_id = new_id,
                .exchange_order_ref = 0,
                .qty = static_cast<uint32_t>(o.pending_replace_qty),
                .price_ticks = o.pending_replace_price_ticks,
                .leaves_qty = static_cast<uint32_t>(leaves),
            };
            if (!on_replaced(implicit)) {
                return nullptr;
            }
            ++implicit_replaces_;
            ++out_of_order_events_;
            return find_order(new_id);
        }
        return nullptr;
    }

    [[nodiscard]] static constexpr TransitionAction table_action(OrderState st,
                                                                 OmsEventKind ev) noexcept {
        return kOmsTransitionTable[static_cast<std::size_t>(st)][static_cast<std::size_t>(ev)];
    }

    [[nodiscard]] bool try_reserve_exposure(protocol::Side side, int64_t qty) noexcept {
        if (side == protocol::Side::BUY) {
            const __int128 worst_long = static_cast<__int128>(net_position_) +
                                        static_cast<__int128>(pending_buy_qty_) +
                                        static_cast<__int128>(qty);
            if (worst_long > cfg_.max_long_pos) {
                return false;
            }
            pending_buy_qty_ += qty;
            return true;
        }
        const __int128 worst_short = static_cast<__int128>(net_position_) -
                                     static_cast<__int128>(pending_sell_qty_) -
                                     static_cast<__int128>(qty);
        if (worst_short < cfg_.max_short_pos) {
            return false;
        }
        pending_sell_qty_ += qty;
        return true;
    }

    void force_add_exposure(protocol::Side side, int64_t qty) noexcept {
        if (side == protocol::Side::BUY) {
            pending_buy_qty_ += qty;
        } else if (side == protocol::Side::SELL) {
            pending_sell_qty_ += qty;
        }
    }

    void release_exposure(protocol::Side side, int64_t qty) noexcept {
        if (qty <= 0) {
            return;
        }
        if (side == protocol::Side::BUY) {
            pending_buy_qty_ = (pending_buy_qty_ >= qty) ? (pending_buy_qty_ - qty) : 0;
        } else if (side == protocol::Side::SELL) {
            pending_sell_qty_ = (pending_sell_qty_ >= qty) ? (pending_sell_qty_ - qty) : 0;
        }
    }

    void apply_fill_to_risk(protocol::Side side, int64_t filled_qty, int64_t release_qty,
                            int64_t exec_price_ticks) noexcept {
        if (side == protocol::Side::BUY) {
            net_position_ += filled_qty;
            total_filled_buy_ += filled_qty;
            cash_ticks_ -= filled_qty * exec_price_ticks;
        } else if (side == protocol::Side::SELL) {
            net_position_ -= filled_qty;
            total_filled_sell_ += filled_qty;
            cash_ticks_ += filled_qty * exec_price_ticks;
        }
        release_exposure(side, release_qty);
    }

    [[nodiscard]] static constexpr uint64_t key_of(uint64_t clord_id) noexcept {
        // 0 marks an empty key slot; an (invalid) zero id still occupies its slot.
        return clord_id == 0 ? ~0ULL : clord_id;
    }

    void commit_key(const ManagedOrder* slot) noexcept {
        if constexpr (KeySoA) {
            const auto i = static_cast<std::size_t>(slot - active_orders_.data());
            keys_[i] = key_of(slot->client_order_id);
        } else {
            (void)slot;
        }
    }

    [[nodiscard]] bool slot_occupied(std::size_t i) const noexcept {
        if constexpr (KeySoA) {
            return keys_[i] != 0;
        } else {
            return active_orders_[i].occupied;
        }
    }

    [[nodiscard]] uint64_t slot_key(std::size_t i) const noexcept {
        if constexpr (KeySoA) {
            return keys_[i] == ~0ULL ? 0ULL : keys_[i];
        } else {
            return active_orders_[i].client_order_id;
        }
    }

    [[nodiscard]] protocol::RejectReason evaluate_new_branchy(uint64_t clord_id, protocol::Side side,
                                                              int64_t price_ticks, int64_t qty,
                                                              int64_t ref_price_ticks) const noexcept {
        if (cfg_.kill_flag) {
            return protocol::RejectReason::KILL_SWITCH;
        }
        if (!cfg_.trading_armed) {
            return protocol::RejectReason::TRADING_LOCKED;
        }
        if (clord_id == 0 || find_order(clord_id) != nullptr) {
            return protocol::RejectReason::DUPLICATE_ORDER;
        }
        if (price_ticks <= 0) {
            return protocol::RejectReason::INVALID_PRICE;
        }
        if (qty <= 0 || qty > cfg_.max_order_qty ||
            (side != protocol::Side::BUY && side != protocol::Side::SELL)) {
            return protocol::RejectReason::INVALID_QTY;
        }
        // Price Collar check (pure integer arithmetic, zero float!)
        if (ref_price_ticks > 0 && cfg_.price_collar_bps > 0) {
            const int64_t diff = (price_ticks > ref_price_ticks)
                                     ? (price_ticks - ref_price_ticks)
                                     : (ref_price_ticks - price_ticks);
            const __int128 max_dev = (static_cast<__int128>(ref_price_ticks) *
                                      static_cast<__int128>(cfg_.price_collar_bps)) /
                                     10'000;
            if (static_cast<__int128>(diff) > max_dev) {
                return protocol::RejectReason::INVALID_PRICE;
            }
        }
        // Notional check (__int128 overflow-safe)
        const auto notional =
            common::FixedPointPrice::from_ticks(price_ticks).checked_notional_ticks(qty);
        if (!notional.has_value() || *notional > cfg_.max_notional_ticks) {
            return protocol::RejectReason::RISK_LIMIT;
        }
        // Worst-case position limit (checked, not reserved)
        if (!exposure_fits(side, qty)) {
            return protocol::RejectReason::RISK_LIMIT;
        }
        return protocol::RejectReason::NONE;
    }

    // Every check is computed unconditionally (the only loop left is the duplicate probe);
    // failures become bits ordered by priority, the first one wins via countr_zero.
    [[nodiscard]] protocol::RejectReason evaluate_new_branchless(uint64_t clord_id, protocol::Side side,
                                                                 int64_t price_ticks, int64_t qty,
                                                                 int64_t ref_price_ticks) const noexcept {
        const bool is_buy = side == protocol::Side::BUY;
        const bool is_sell = side == protocol::Side::SELL;
        const __int128 px = price_ticks;
        const __int128 q = qty;
        const __int128 ref = ref_price_ticks;
        const __int128 diff = px > ref ? px - ref : ref - px;
        const __int128 max_dev = (ref * static_cast<__int128>(cfg_.price_collar_bps)) / 10'000;
        const __int128 notional = px * q;
        const __int128 worst_long = static_cast<__int128>(net_position_) +
                                    static_cast<__int128>(pending_buy_qty_) + q;
        const __int128 worst_short = static_cast<__int128>(net_position_) -
                                     static_cast<__int128>(pending_sell_qty_) - q;
        const bool dup = (clord_id == 0) | (find_order(clord_id) != nullptr);
        const bool collar = (ref_price_ticks > 0) & (cfg_.price_collar_bps > 0) & (diff > max_dev);
        const bool notional_bad = (notional > static_cast<__int128>(cfg_.max_notional_ticks)) |
                                  (notional < static_cast<__int128>(INT64_MIN));
        const bool exposure_bad = (is_buy & (worst_long > cfg_.max_long_pos)) |
                                  (!is_buy & (worst_short < cfg_.max_short_pos));
        const uint32_t mask =
            (static_cast<uint32_t>(cfg_.kill_flag) << 0U) |
            (static_cast<uint32_t>(!cfg_.trading_armed) << 1U) |
            (static_cast<uint32_t>(dup) << 2U) |
            (static_cast<uint32_t>(price_ticks <= 0) << 3U) |
            (static_cast<uint32_t>((qty <= 0) | (qty > cfg_.max_order_qty) | !(is_buy | is_sell)) << 4U) |
            (static_cast<uint32_t>(collar) << 5U) |
            (static_cast<uint32_t>(notional_bad) << 6U) |
            (static_cast<uint32_t>(exposure_bad) << 7U) |
            (1U << 8U);  // sentinel -> NONE
        static constexpr protocol::RejectReason kByBit[9] = {
            protocol::RejectReason::KILL_SWITCH,     protocol::RejectReason::TRADING_LOCKED,
            protocol::RejectReason::DUPLICATE_ORDER, protocol::RejectReason::INVALID_PRICE,
            protocol::RejectReason::INVALID_QTY,     protocol::RejectReason::INVALID_PRICE,
            protocol::RejectReason::RISK_LIMIT,      protocol::RejectReason::RISK_LIMIT,
            protocol::RejectReason::NONE,
        };
        return kByBit[static_cast<std::size_t>(std::countr_zero(mask))];
    }

    [[nodiscard]] bool exposure_fits(protocol::Side side, int64_t qty) const noexcept {
        if (side == protocol::Side::BUY) {
            const __int128 worst_long = static_cast<__int128>(net_position_) +
                                        static_cast<__int128>(pending_buy_qty_) +
                                        static_cast<__int128>(qty);
            return worst_long <= cfg_.max_long_pos;
        }
        const __int128 worst_short = static_cast<__int128>(net_position_) -
                                     static_cast<__int128>(pending_sell_qty_) -
                                     static_cast<__int128>(qty);
        return worst_short >= cfg_.max_short_pos;
    }

    ManagedOrder* allocate_slot(uint64_t clord_id) noexcept {
        std::size_t idx = OrderIdCodec::slot_index<MaxOrders>(clord_id);
        for (std::size_t probe = 0; probe < MaxOrders; ++probe) {
            if (!slot_occupied(idx)) {
                return &active_orders_[idx];
            }
            idx = (idx + 1U) & (MaxOrders - 1U);
        }
        return nullptr;
    }

    // Move terminal order to O(1) direct-mapped recent_terminal_ cache and erase from
    // active_orders_ via backward-shift deletion (0 tombstones forever -> O(1) probe!).
    void retire_active_order(uint64_t clord_id) noexcept {
        constexpr std::size_t kMask = MaxOrders - 1U;
        const std::size_t home = OrderIdCodec::slot_index<MaxOrders>(clord_id);
        std::size_t idx = home;
        for (std::size_t probe = 0; probe < MaxOrders; ++probe) {
            if (!slot_occupied(idx)) {
                return;
            }
            if (slot_key(idx) == clord_id) {
                recent_terminal_[home] = active_orders_[idx];

                std::size_t hole = idx;
                std::size_t cur = (hole + 1U) & kMask;
                while (slot_occupied(cur)) {
                    const std::size_t cur_home =
                        OrderIdCodec::slot_index<MaxOrders>(slot_key(cur));
                    const std::size_t dist_cur = (cur - cur_home) & kMask;
                    const std::size_t dist_hole = (cur - hole) & kMask;
                    if (dist_cur >= dist_hole) {
                        active_orders_[hole] = active_orders_[cur];
                        if constexpr (KeySoA) {
                            keys_[hole] = keys_[cur];
                        }
                        hole = cur;
                    }
                    cur = (cur + 1U) & kMask;
                }
                active_orders_[hole] = ManagedOrder{};
                if constexpr (KeySoA) {
                    keys_[hole] = 0;
                }
                return;
            }
            idx = (idx + 1U) & kMask;
        }
    }

    PreTradeRiskConfig cfg_{};
    std::array<ManagedOrder, MaxOrders> active_orders_{};
    struct Empty {};
    // KeySoA: dense probe keys (0 = empty slot). Zero bytes when the switch is off.
    [[no_unique_address]] std::conditional_t<KeySoA, std::array<uint64_t, MaxOrders>, Empty> keys_{};
    std::array<ManagedOrder, MaxOrders> recent_terminal_{};
    core::ExecIdDedupSet<DedupTableSize> dedup_{};

    int64_t net_position_{0};
    int64_t pending_buy_qty_{0};
    int64_t pending_sell_qty_{0};
    int64_t cash_ticks_{0};
    int64_t total_filled_buy_{0};
    int64_t total_filled_sell_{0};
    uint64_t active_order_count_{0};
    uint64_t total_orders_submitted_{0};
    uint64_t total_orders_rejected_{0};
    uint64_t total_fills_{0};
    uint64_t duplicate_execs_{0};
    uint64_t changes_deferred_{0};
    uint64_t late_change_rejects_{0};
    uint64_t unattributed_rejects_{0};
    uint64_t unattributed_reports_{0};
    uint64_t implicit_replaces_{0};
    uint64_t out_of_order_events_{0};
};

}  // namespace llts::exec
