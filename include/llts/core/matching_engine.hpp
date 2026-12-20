#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

#include "llts/core/book_view.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::core {

// Minimal single-core deterministic Price-Time (FIFO) Matching Engine.
// CRITICAL DESIGN RULE: Never recursively calls OMS or strategy callbacks inside
// submit_order() / cancel_order(). All ExecutionReports are emitted into an
// explicit output sink/queue for deferred event-loop dispatch.
template <std::size_t MaxRestingOrders = 256>
class MiniMatchingEngine {
public:
    struct RestingOrder {
        uint64_t client_order_id{0};
        uint64_t arrival_seq{0};
        uint32_t instrument_id{0};
        protocol::Side side{protocol::Side::NONE};
        int64_t price_ticks{0};
        int64_t leaves_qty{0};
        uint16_t src_id{0};
        bool active{false};
    };

    void reset() noexcept {
        book_.fill(RestingOrder{});
        next_arrival_seq_ = 1;
        next_exec_id_ = 1000;
        next_out_seq_ = 1;
        client_new_orders_received_ = 0;
        total_trades_executed_ = 0;
        total_traded_volume_ = 0;
        match_checksum_ = kFnv1aOffsetBasis;
    }

    // Submit a new order (client_src_id == 1 for client/OMS, >1 for counterparty).
    // All resulting ExecutionReports for tracked client orders are passed to `emit_report`.
    template <typename EmitReportFn>
    void submit_order(const protocol::OrderIntent& intent,
                      uint64_t now_ns,
                      EmitReportFn&& emit_report) noexcept {
        const bool is_client = (intent.header.src_id == 1);
        if (is_client) {
            ++client_new_orders_received_;
        }

        const auto side = static_cast<protocol::Side>(intent.side);
        if (intent.price_ticks <= 0 || intent.qty <= 0 ||
            (side != protocol::Side::BUY && side != protocol::Side::SELL)) {
            if (is_client) {
                emit_report(make_report(intent.client_order_id, intent.instrument_id, side,
                                        protocol::ExecType::REJECTED,
                                        protocol::OrderStatus::REJECTED, 0, 0, 0,
                                        protocol::RejectReason::INVALID_QTY, now_ns));
            }
            return;
        }

        if (is_client) {
            emit_report(make_report(intent.client_order_id, intent.instrument_id, side,
                                    protocol::ExecType::NEW_ACK, protocol::OrderStatus::WORKING,
                                    intent.price_ticks, 0, intent.qty,
                                    protocol::RejectReason::NONE, now_ns));
        }

        int64_t remaining = intent.qty;

        // Match aggressively in strict Price-Time (FIFO) priority.
        while (remaining > 0) {
            const int best_idx = find_best_match(intent.instrument_id, side, intent.price_ticks);
            if (best_idx < 0) {
                break;
            }
            RestingOrder& passive = book_[static_cast<std::size_t>(best_idx)];
            const int64_t trade_qty = (remaining < passive.leaves_qty) ? remaining : passive.leaves_qty;
            const int64_t trade_px = passive.price_ticks;
            const uint64_t exec_id = next_exec_id_++;

            remaining -= trade_qty;
            passive.leaves_qty -= trade_qty;
            ++total_trades_executed_;
            total_traded_volume_ += trade_qty;

            match_checksum_ = fnv1a_mix(match_checksum_, exec_id);
            match_checksum_ = fnv1a_mix(match_checksum_, static_cast<uint64_t>(trade_px));
            match_checksum_ = fnv1a_mix(match_checksum_, static_cast<uint64_t>(trade_qty));

            // Emit fill for passive resting order if it belongs to client.
            if (passive.src_id == 1) {
                const auto et = (passive.leaves_qty == 0) ? protocol::ExecType::FILL
                                                          : protocol::ExecType::PARTIAL_FILL;
                const auto st = (passive.leaves_qty == 0) ? protocol::OrderStatus::FILLED
                                                          : protocol::OrderStatus::PARTIALLY_FILLED;
                emit_report(make_report(passive.client_order_id, passive.instrument_id,
                                        passive.side, et, st, trade_px, trade_qty,
                                        passive.leaves_qty, protocol::RejectReason::NONE, now_ns,
                                        exec_id));
            }
            if (passive.leaves_qty == 0) {
                passive.active = false;
            }

            // Emit fill for incoming aggressive order if it belongs to client.
            if (is_client) {
                const auto et = (remaining == 0) ? protocol::ExecType::FILL
                                                 : protocol::ExecType::PARTIAL_FILL;
                const auto st = (remaining == 0) ? protocol::OrderStatus::FILLED
                                                 : protocol::OrderStatus::PARTIALLY_FILLED;
                emit_report(make_report(intent.client_order_id, intent.instrument_id, side, et, st,
                                        trade_px, trade_qty, remaining,
                                        protocol::RejectReason::NONE, now_ns, exec_id + 1000000000ULL));
            }
        }

        // Rest any remaining quantity (unless IOC).
        const auto tif = static_cast<protocol::TimeInForce>(intent.tif);
        if (remaining > 0) {
            if (tif == protocol::TimeInForce::IOC) {
                if (is_client) {
                    emit_report(make_report(intent.client_order_id, intent.instrument_id, side,
                                            protocol::ExecType::EXPIRED,
                                            protocol::OrderStatus::CANCELED, 0, 0, 0,
                                            protocol::RejectReason::NONE, now_ns));
                }
            } else {
                RestingOrder* slot = allocate_resting_slot();
                if (slot != nullptr) {
                    *slot = RestingOrder{
                        .client_order_id = intent.client_order_id,
                        .arrival_seq = next_arrival_seq_++,
                        .instrument_id = intent.instrument_id,
                        .side = side,
                        .price_ticks = intent.price_ticks,
                        .leaves_qty = remaining,
                        .src_id = intent.header.src_id,
                        .active = true,
                    };
                }
            }
        }
    }

    template <typename EmitReportFn>
    void cancel_order(uint64_t orig_clord_id, uint64_t now_ns,
                      EmitReportFn&& emit_report) noexcept {
        for (auto& ord : book_) {
            if (ord.active && ord.client_order_id == orig_clord_id) {
                ord.active = false;
                if (ord.src_id == 1) {
                    emit_report(make_report(ord.client_order_id, ord.instrument_id, ord.side,
                                            protocol::ExecType::CANCELED,
                                            protocol::OrderStatus::CANCELED, ord.price_ticks, 0, 0,
                                            protocol::RejectReason::NONE, now_ns));
                }
                return;
            }
        }
        // Order already gone (filled or unknown): emit CANCEL_REJECTED.
        emit_report(make_report(orig_clord_id, 0, protocol::Side::NONE,
                                protocol::ExecType::CANCEL_REJECTED,
                                protocol::OrderStatus::NONE, 0, 0, 0,
                                protocol::RejectReason::UNKNOWN_ORDER, now_ns));
    }

    [[nodiscard]] uint64_t client_new_orders_received() const noexcept {
        return client_new_orders_received_;
    }
    [[nodiscard]] uint64_t total_trades_executed() const noexcept { return total_trades_executed_; }
    [[nodiscard]] int64_t total_traded_volume() const noexcept { return total_traded_volume_; }
    [[nodiscard]] uint64_t match_checksum() const noexcept { return match_checksum_; }

    [[nodiscard]] std::size_t active_resting_count() const noexcept {
        std::size_t c = 0;
        for (const auto& o : book_) {
            if (o.active) {
                ++c;
            }
        }
        return c;
    }

private:
    [[nodiscard]] int find_best_match(uint32_t instrument_id,
                                      protocol::Side aggressor_side,
                                      int64_t limit_price) const noexcept {
        int best = -1;
        const protocol::Side passive_side =
            (aggressor_side == protocol::Side::BUY) ? protocol::Side::SELL : protocol::Side::BUY;

        for (std::size_t i = 0; i < MaxRestingOrders; ++i) {
            const auto& o = book_[i];
            if (!o.active || o.instrument_id != instrument_id || o.side != passive_side) {
                continue;
            }
            const bool crosses = (aggressor_side == protocol::Side::BUY)
                                     ? (o.price_ticks <= limit_price)
                                     : (o.price_ticks >= limit_price);
            if (!crosses) {
                continue;
            }
            if (best < 0) {
                best = static_cast<int>(i);
                continue;
            }
            const auto& cur_best = book_[static_cast<std::size_t>(best)];
            const bool better_price = (aggressor_side == protocol::Side::BUY)
                                          ? (o.price_ticks < cur_best.price_ticks)
                                          : (o.price_ticks > cur_best.price_ticks);
            const bool same_price_earlier =
                (o.price_ticks == cur_best.price_ticks) && (o.arrival_seq < cur_best.arrival_seq);
            if (better_price || same_price_earlier) {
                best = static_cast<int>(i);
            }
        }
        return best;
    }

    RestingOrder* allocate_resting_slot() noexcept {
        for (auto& o : book_) {
            if (!o.active) {
                return &o;
            }
        }
        return nullptr;
    }

    protocol::ExecutionReport make_report(uint64_t clord_id,
                                          uint32_t instrument_id,
                                          protocol::Side side,
                                          protocol::ExecType exec_type,
                                          protocol::OrderStatus status,
                                          int64_t last_px,
                                          int64_t last_qty,
                                          int64_t leaves_qty,
                                          protocol::RejectReason reason,
                                          uint64_t now_ns,
                                          uint64_t explicit_exec_id = 0) noexcept {
        const uint64_t eid = (explicit_exec_id != 0) ? explicit_exec_id : next_exec_id_++;
        protocol::ExecutionReport rpt{};
        rpt.header = protocol::make_header<protocol::ExecutionReport>(
            next_out_seq_++, now_ns, /*src_id=*/100, protocol::FLAG_END_OF_PACKET);
        rpt.client_order_id = clord_id;
        rpt.exec_id = eid;
        rpt.last_price_ticks = last_px;
        rpt.last_qty = static_cast<int32_t>(last_qty);
        rpt.leaves_qty = static_cast<int32_t>(leaves_qty);
        rpt.instrument_id = instrument_id;
        rpt.exec_type = static_cast<uint8_t>(exec_type);
        rpt.order_status = static_cast<uint8_t>(status);
        rpt.side = static_cast<uint8_t>(side);
        rpt.reject_reason = static_cast<uint8_t>(reason);
        return rpt;
    }

    std::array<RestingOrder, MaxRestingOrders> book_{};
    uint64_t next_arrival_seq_{1};
    uint64_t next_exec_id_{1000};
    uint64_t next_out_seq_{1};
    uint64_t client_new_orders_received_{0};
    uint64_t total_trades_executed_{0};
    int64_t total_traded_volume_{0};
    uint64_t match_checksum_{kFnv1aOffsetBasis};
};

}  // namespace llts::core
