#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>

#include "llts/common/fixed_point_price.hpp"
#include "llts/common/platform.hpp"
#include "llts/core/book_view.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/risk/pretrade_engine.hpp"

namespace llts::core {

// Phase 0 reference risk manager (DeterministicRuntime). Short limit is a magnitude, like every
// short limit in LLTS (R2-6): 1000 allows -1000; a negative value is the legacy spelling of the same.
struct RiskConfig {
    int64_t max_long_pos{1000};
    int64_t max_short_pos{1000};
    int64_t max_order_qty{500};
    int64_t max_notional_ticks{100'000'000'000LL};
    bool trading_armed{false};  // RSK-07: Fail-Safe Default (TRADING=LOCKED until explicitly armed)
};

// Worst-case in-flight exposure reservation pre-trade risk manager.
// Invariants:
//   - net_position + pending_buy_qty <= max_long_pos
//   - net_position - pending_sell_qty >= -|max_short_pos|
//   - PendingCancel NEVER releases reserved exposure; exposure is released ONLY on
//     confirmed Fill / PartialFill / Canceled / Rejected / Expired reports.
class WorstCaseRiskManager {
public:
    explicit WorstCaseRiskManager(RiskConfig cfg = {}) noexcept : cfg_(cfg) {}

    void reset(RiskConfig cfg) noexcept {
        cfg_ = cfg;
        net_position_ = 0;
        pending_buy_qty_ = 0;
        pending_sell_qty_ = 0;
        total_filled_buy_ = 0;
        total_filled_sell_ = 0;
        kill_switch_ = false;
    }

    void set_trading_armed(bool armed) noexcept { cfg_.trading_armed = armed; }
    void trip_kill_switch() noexcept { kill_switch_ = true; }
    void clear_kill_switch() noexcept { kill_switch_ = false; }

    [[nodiscard]] protocol::RejectReason check_and_reserve(
        protocol::Side side, int64_t price_ticks, int64_t qty) noexcept {
        if (kill_switch_) {
            return protocol::RejectReason::KILL_SWITCH;
        }
        if (!cfg_.trading_armed) {
            return protocol::RejectReason::TRADING_LOCKED;
        }
        if (price_ticks <= 0) {
            return protocol::RejectReason::INVALID_PRICE;
        }
        if (qty <= 0 || qty > cfg_.max_order_qty) {
            return protocol::RejectReason::INVALID_QTY;
        }
        const auto notional =
            common::FixedPointPrice::from_ticks(price_ticks).checked_notional_ticks(qty);
        if (!notional.has_value() || *notional > cfg_.max_notional_ticks) {
            return protocol::RejectReason::RISK_LIMIT;
        }

        if (side == protocol::Side::BUY) {
            const __int128 worst_long = static_cast<__int128>(net_position_) +
                                        static_cast<__int128>(pending_buy_qty_) +
                                        static_cast<__int128>(qty);
            if (worst_long > cfg_.max_long_pos) {
                return protocol::RejectReason::RISK_LIMIT;
            }
            pending_buy_qty_ += qty;
            return protocol::RejectReason::NONE;
        }
        if (side == protocol::Side::SELL) {
            const __int128 worst_short = static_cast<__int128>(net_position_) -
                                         static_cast<__int128>(pending_sell_qty_) -
                                         static_cast<__int128>(qty);
            if (worst_short < -static_cast<__int128>(risk::short_limit(cfg_.max_short_pos))) {
                return protocol::RejectReason::RISK_LIMIT;
            }
            pending_sell_qty_ += qty;
            return protocol::RejectReason::NONE;
        }
        return protocol::RejectReason::INVALID_QTY;
    }

    void on_fill(protocol::Side side, int64_t filled_qty) noexcept {
        if (filled_qty <= 0) {
            return;
        }
        if (side == protocol::Side::BUY) {
            net_position_ += filled_qty;
            total_filled_buy_ += filled_qty;
            pending_buy_qty_ = (pending_buy_qty_ >= filled_qty) ? (pending_buy_qty_ - filled_qty) : 0;
        } else if (side == protocol::Side::SELL) {
            net_position_ -= filled_qty;
            total_filled_sell_ += filled_qty;
            pending_sell_qty_ =
                (pending_sell_qty_ >= filled_qty) ? (pending_sell_qty_ - filled_qty) : 0;
        }
    }

    void on_release(protocol::Side side, int64_t released_qty) noexcept {
        if (released_qty <= 0) {
            return;
        }
        if (side == protocol::Side::BUY) {
            pending_buy_qty_ =
                (pending_buy_qty_ >= released_qty) ? (pending_buy_qty_ - released_qty) : 0;
        } else if (side == protocol::Side::SELL) {
            pending_sell_qty_ =
                (pending_sell_qty_ >= released_qty) ? (pending_sell_qty_ - released_qty) : 0;
        }
    }

    [[nodiscard]] int64_t net_position() const noexcept { return net_position_; }
    [[nodiscard]] int64_t pending_buy_qty() const noexcept { return pending_buy_qty_; }
    [[nodiscard]] int64_t pending_sell_qty() const noexcept { return pending_sell_qty_; }
    [[nodiscard]] int64_t total_reserved_exposure() const noexcept {
        return pending_buy_qty_ + pending_sell_qty_;
    }
    [[nodiscard]] int64_t total_filled_buy() const noexcept { return total_filled_buy_; }
    [[nodiscard]] int64_t total_filled_sell() const noexcept { return total_filled_sell_; }
    [[nodiscard]] const RiskConfig& config() const noexcept { return cfg_; }

private:
    RiskConfig cfg_{};
    int64_t net_position_{0};
    int64_t pending_buy_qty_{0};
    int64_t pending_sell_qty_{0};
    int64_t total_filled_buy_{0};
    int64_t total_filled_sell_{0};
    bool kill_switch_{false};
};

// Fixed-capacity open-addressed hash set for O(1) zero-allocation exec_id deduplication.
template <std::size_t TableSize = 4096>
class ExecIdDedupSet {
    static_assert(is_power_of_two(TableSize));

public:
    void clear() noexcept {
        keys_.fill(0);
        count_ = 0;
    }

    // Returns true if inserted (new exec_id), false if already seen (duplicate).
    [[nodiscard]] bool insert_if_new(uint64_t exec_id) noexcept {
        if (exec_id == 0) {
            return true;
        }
        std::size_t idx = hash(exec_id) & (TableSize - 1);
        for (std::size_t probe = 0; probe < TableSize; ++probe) {
            const uint64_t cur = keys_[idx];
            if (cur == exec_id) {
                return false;
            }
            if (cur == 0) {
                keys_[idx] = exec_id;
                ++count_;
                return true;
            }
            idx = (idx + 1) & (TableSize - 1);
        }
        // Table full fallback: overwrite slot so hot path never allocates or stalls.
        keys_[hash(exec_id) & (TableSize - 1)] = exec_id;
        return true;
    }

    [[nodiscard]] std::size_t count() const noexcept { return count_; }

private:
    [[nodiscard]] static constexpr std::size_t hash(uint64_t x) noexcept {
        x ^= x >> 33;
        x *= 0xff51afd7ed558ccdULL;
        x ^= x >> 33;
        x *= 0xc4ceb9fe1a85ec53ULL;
        x ^= x >> 33;
        return static_cast<std::size_t>(x);
    }

    std::array<uint64_t, TableSize> keys_{};
    std::size_t count_{0};
};

struct OmsOrder {
    uint64_t client_order_id{0};
    uint32_t instrument_id{0};
    protocol::Side side{protocol::Side::NONE};
    protocol::OrderStatus status{protocol::OrderStatus::NONE};
    int64_t price_ticks{0};
    int64_t orig_qty{0};
    int64_t cum_qty{0};
    int64_t leaves_qty{0};
    bool cancel_requested{false};
    bool occupied{false};

    [[nodiscard]] bool is_terminal() const noexcept {
        return status == protocol::OrderStatus::FILLED ||
               status == protocol::OrderStatus::CANCELED ||
               status == protocol::OrderStatus::REJECTED;
    }
};

// Zero-allocation table-driven OMS + inline worst-case exposure pre-trade risk.
// Never recursively sends reports; caller routes approved OrderIntents through
// an explicit deferred event queue.
template <std::size_t MaxOrders = 1024, std::size_t DedupTableSize = 4096>
class OmsEngine {
    static_assert(is_power_of_two(MaxOrders));

public:
    explicit OmsEngine(RiskConfig cfg = {}) noexcept : risk_(cfg) {}

    void reset(RiskConfig cfg = {}) noexcept {
        risk_.reset(cfg);
        orders_.fill(OmsOrder{});
        dedup_.clear();
        active_order_count_ = 0;
        total_orders_accepted_ = 0;
        total_orders_rejected_ = 0;
        total_fills_processed_ = 0;
        duplicate_exec_count_ = 0;
        ledger_checksum_ = kFnv1aOffsetBasis;
    }

    // Validate & register a NEW OrderIntent.
    // Returns RejectReason::NONE if approved and ready to enqueue to matching engine.
    [[nodiscard]] protocol::RejectReason submit_new(const protocol::OrderIntent& intent) noexcept {
        if (find_order(intent.client_order_id) != nullptr) {
            ++total_orders_rejected_;
            return protocol::RejectReason::DUPLICATE_ORDER;
        }
        const auto side = static_cast<protocol::Side>(intent.side);
        const auto reject = risk_.check_and_reserve(side, intent.price_ticks, intent.qty);
        if (reject != protocol::RejectReason::NONE) {
            ++total_orders_rejected_;
            return reject;
        }
        OmsOrder* slot = allocate_order_slot(intent.client_order_id);
        if (slot == nullptr) {
            risk_.on_release(side, intent.qty);
            ++total_orders_rejected_;
            return protocol::RejectReason::RISK_LIMIT;
        }
        *slot = OmsOrder{
            .client_order_id = intent.client_order_id,
            .instrument_id = intent.instrument_id,
            .side = side,
            .status = protocol::OrderStatus::PENDING_NEW,
            .price_ticks = intent.price_ticks,
            .orig_qty = intent.qty,
            .cum_qty = 0,
            .leaves_qty = intent.qty,
            .cancel_requested = false,
            .occupied = true,
        };
        ++active_order_count_;
        ++total_orders_accepted_;
        mix_ledger(1ULL, intent.client_order_id, static_cast<uint64_t>(intent.price_ticks),
                   static_cast<uint64_t>(intent.qty));
        return protocol::RejectReason::NONE;
    }

    // Request cancellation of an existing live order.
    // CRITICAL INVARIANT: transitions to PENDING_CANCEL WITHOUT releasing risk exposure!
    [[nodiscard]] protocol::RejectReason request_cancel(uint64_t orig_clord_id) noexcept {
        OmsOrder* ord = find_order(orig_clord_id);
        if (ord == nullptr) {
            return protocol::RejectReason::UNKNOWN_ORDER;
        }
        if (ord->is_terminal()) {
            return protocol::RejectReason::NONE;
        }
        ord->cancel_requested = true;
        ord->status = protocol::OrderStatus::PENDING_CANCEL;
        mix_ledger(2ULL, orig_clord_id, static_cast<uint64_t>(ord->leaves_qty), 0ULL);
        return protocol::RejectReason::NONE;
    }

    // Process an ExecutionReport from the exchange / replay journal.
    // Returns true if state changed, false if ignored (e.g. duplicate exec_id).
    bool on_execution_report(const protocol::ExecutionReport& rpt) noexcept {
        const auto exec_type = static_cast<protocol::ExecType>(rpt.exec_type);

        // Deduplicate fills/cancels/acks by non-zero exec_id.
        if (rpt.exec_id != 0 && !dedup_.insert_if_new(rpt.exec_id)) {
            ++duplicate_exec_count_;
            return false;
        }

        OmsOrder* ord = find_order(rpt.client_order_id);
        if (ord == nullptr) {
            return false;
        }

        switch (exec_type) {
            case protocol::ExecType::NEW_ACK:
                if (ord->status == protocol::OrderStatus::PENDING_NEW) {
                    ord->status = protocol::OrderStatus::WORKING;
                }
                mix_ledger(10ULL, rpt.client_order_id, rpt.exec_id,
                           static_cast<uint64_t>(ord->leaves_qty));
                return true;

            case protocol::ExecType::PARTIAL_FILL:
            case protocol::ExecType::FILL: {
                const int64_t fill_qty = static_cast<int64_t>(rpt.last_qty);
                if (fill_qty <= 0 || ord->is_terminal()) {
                    return false;
                }
                const int64_t applied_qty = (fill_qty <= ord->leaves_qty) ? fill_qty : ord->leaves_qty;
                ord->cum_qty += applied_qty;
                ord->leaves_qty -= applied_qty;
                risk_.on_fill(ord->side, applied_qty);
                ++total_fills_processed_;

                if (ord->leaves_qty == 0) {
                    ord->status = protocol::OrderStatus::FILLED;
                    if (active_order_count_ > 0) {
                        --active_order_count_;
                    }
                } else if (ord->status != protocol::OrderStatus::PENDING_CANCEL) {
                    ord->status = protocol::OrderStatus::PARTIALLY_FILLED;
                }
                mix_ledger(11ULL, rpt.client_order_id, rpt.exec_id,
                           (static_cast<uint64_t>(applied_qty) << 32) |
                               static_cast<uint64_t>(ord->leaves_qty));
                return true;
            }

            case protocol::ExecType::CANCELED:
            case protocol::ExecType::EXPIRED: {
                if (ord->is_terminal()) {
                    return false;
                }
                const int64_t released = ord->leaves_qty;
                ord->leaves_qty = 0;
                ord->status = protocol::OrderStatus::CANCELED;
                risk_.on_release(ord->side, released);
                if (active_order_count_ > 0) {
                    --active_order_count_;
                }
                mix_ledger(12ULL, rpt.client_order_id, rpt.exec_id,
                           static_cast<uint64_t>(released));
                return true;
            }

            case protocol::ExecType::REJECTED: {
                if (ord->is_terminal()) {
                    return false;
                }
                const int64_t released = ord->leaves_qty;
                ord->leaves_qty = 0;
                ord->status = protocol::OrderStatus::REJECTED;
                risk_.on_release(ord->side, released);
                if (active_order_count_ > 0) {
                    --active_order_count_;
                }
                mix_ledger(13ULL, rpt.client_order_id, rpt.exec_id,
                           static_cast<uint64_t>(released));
                return true;
            }

            case protocol::ExecType::REPLACED:
                // Phase 0 ledger has no replace: price / qty changes are out of scope here.
                return false;

            case protocol::ExecType::CANCEL_REJECTED:
                // If order already filled or canceled, keep terminal state.
                if (!ord->is_terminal() && ord->status == protocol::OrderStatus::PENDING_CANCEL) {
                    ord->status = (ord->cum_qty > 0) ? protocol::OrderStatus::PARTIALLY_FILLED
                                                     : protocol::OrderStatus::WORKING;
                }
                mix_ledger(14ULL, rpt.client_order_id, rpt.exec_id,
                           static_cast<uint64_t>(ord->leaves_qty));
                return true;

            case protocol::ExecType::NONE:
                return false;
        }
        return false;
    }

    [[nodiscard]] const OmsOrder* find_order(uint64_t clord_id) const noexcept {
        if (clord_id == 0) {
            return nullptr;
        }
        std::size_t idx = hash_id(clord_id) & (MaxOrders - 1);
        for (std::size_t probe = 0; probe < MaxOrders; ++probe) {
            const OmsOrder& o = orders_[idx];
            if (!o.occupied) {
                return nullptr;
            }
            if (o.client_order_id == clord_id) {
                return &o;
            }
            idx = (idx + 1) & (MaxOrders - 1);
        }
        return nullptr;
    }

    [[nodiscard]] OmsOrder* find_order(uint64_t clord_id) noexcept {
        return const_cast<OmsOrder*>(static_cast<const OmsEngine*>(this)->find_order(clord_id));
    }

    [[nodiscard]] int64_t total_open_leaves() const noexcept {
        int64_t leaves = 0;
        for (const auto& o : orders_) {
            if (o.occupied && !o.is_terminal()) {
                leaves += o.leaves_qty;
            }
        }
        return leaves;
    }

    [[nodiscard]] const WorstCaseRiskManager& risk() const noexcept { return risk_; }
    [[nodiscard]] WorstCaseRiskManager& risk() noexcept { return risk_; }
    [[nodiscard]] uint64_t active_order_count() const noexcept { return active_order_count_; }
    [[nodiscard]] uint64_t total_orders_accepted() const noexcept { return total_orders_accepted_; }
    [[nodiscard]] uint64_t total_orders_rejected() const noexcept { return total_orders_rejected_; }
    [[nodiscard]] uint64_t total_fills_processed() const noexcept { return total_fills_processed_; }
    [[nodiscard]] uint64_t duplicate_exec_count() const noexcept { return duplicate_exec_count_; }

    [[nodiscard]] uint64_t state_hash() const noexcept {
        uint64_t h = ledger_checksum_;
        h = fnv1a_mix(h, static_cast<uint64_t>(risk_.net_position()));
        h = fnv1a_mix(h, static_cast<uint64_t>(risk_.pending_buy_qty()));
        h = fnv1a_mix(h, static_cast<uint64_t>(risk_.pending_sell_qty()));
        h = fnv1a_mix(h, active_order_count_);
        h = fnv1a_mix(h, total_orders_accepted_);
        h = fnv1a_mix(h, total_fills_processed_);
        h = fnv1a_mix(h, duplicate_exec_count_);
        return h;
    }

private:
    [[nodiscard]] static constexpr std::size_t hash_id(uint64_t x) noexcept {
        x ^= x >> 33;
        x *= 0xff51afd7ed558ccdULL;
        x ^= x >> 33;
        return static_cast<std::size_t>(x);
    }

    OmsOrder* allocate_order_slot(uint64_t clord_id) noexcept {
        std::size_t idx = hash_id(clord_id) & (MaxOrders - 1);
        for (std::size_t probe = 0; probe < MaxOrders; ++probe) {
            if (!orders_[idx].occupied) {
                return &orders_[idx];
            }
            idx = (idx + 1) & (MaxOrders - 1);
        }
        // Reclaim a terminal slot if table is full (keeps long-running replay zero-alloc).
        idx = hash_id(clord_id) & (MaxOrders - 1);
        for (std::size_t probe = 0; probe < MaxOrders; ++probe) {
            if (orders_[idx].is_terminal()) {
                return &orders_[idx];
            }
            idx = (idx + 1) & (MaxOrders - 1);
        }
        return nullptr;
    }

    void mix_ledger(uint64_t tag, uint64_t a, uint64_t b, uint64_t c) noexcept {
        ledger_checksum_ = fnv1a_mix(ledger_checksum_, tag);
        ledger_checksum_ = fnv1a_mix(ledger_checksum_, a);
        ledger_checksum_ = fnv1a_mix(ledger_checksum_, b);
        ledger_checksum_ = fnv1a_mix(ledger_checksum_, c);
    }

    WorstCaseRiskManager risk_{};
    std::array<OmsOrder, MaxOrders> orders_{};
    ExecIdDedupSet<DedupTableSize> dedup_{};
    uint64_t active_order_count_{0};
    uint64_t total_orders_accepted_{0};
    uint64_t total_orders_rejected_{0};
    uint64_t total_fills_processed_{0};
    uint64_t duplicate_exec_count_{0};
    uint64_t ledger_checksum_{kFnv1aOffsetBasis};
};

}  // namespace llts::core
