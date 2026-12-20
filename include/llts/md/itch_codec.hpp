#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "llts/common/endian.hpp"
#include "llts/common/platform.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::md {

// ITCH 5.0-style binary message types (Big-Endian on wire, decoded zero-copy to Little-Endian).
enum class ItchMsgType : uint8_t {
    SYSTEM_EVENT = static_cast<uint8_t>('S'),
    ADD_ORDER = static_cast<uint8_t>('A'),
    ORDER_EXECUTED = static_cast<uint8_t>('E'),
    ORDER_CANCEL = static_cast<uint8_t>('X'),
    ORDER_DELETE = static_cast<uint8_t>('D'),
    ORDER_REPLACE = static_cast<uint8_t>('U'),
    NON_BOOK_TRADE = static_cast<uint8_t>('P'),
    BOOK5_SNAPSHOT = static_cast<uint8_t>('B'),
};

inline constexpr std::size_t kItchSystemEventSize = 12;
inline constexpr std::size_t kItchAddOrderSize = 36;
inline constexpr std::size_t kItchOrderExecutedSize = 31;
inline constexpr std::size_t kItchOrderCancelSize = 23;
inline constexpr std::size_t kItchOrderDeleteSize = 19;
inline constexpr std::size_t kItchOrderReplaceSize = 39;
inline constexpr std::size_t kItchNonBookTradeSize = 48;
inline constexpr std::size_t kItchBook5SnapshotSize = 216;
inline constexpr std::size_t kItchMaxMessageSize = kItchBook5SnapshotSize;

enum class ItchDecodeStatus : uint8_t {
    OK = 0,
    EMPTY_BUFFER,
    TRUNCATED,
    UNKNOWN_TYPE,
    INVALID_FIELD,
    BUFFER_TOO_SMALL,
};

struct ItchSystemEvent {
    uint16_t stock_locate{0};
    uint16_t tracking_number{0};
    uint64_t timestamp_ns{0};
    uint8_t event_code{0};
};

struct ItchAddOrder {
    uint16_t stock_locate{0};
    uint16_t tracking_number{0};
    uint64_t timestamp_ns{0};
    uint64_t order_ref{0};
    protocol::Side side{protocol::Side::NONE};
    uint32_t shares{0};
    uint32_t instrument_id{0};
    int64_t price_ticks{0};
};

struct ItchOrderExecuted {
    uint16_t stock_locate{0};
    uint16_t tracking_number{0};
    uint64_t timestamp_ns{0};
    uint64_t order_ref{0};
    uint32_t executed_shares{0};
    uint64_t match_number{0};
};

struct ItchOrderCancel {
    uint16_t stock_locate{0};
    uint16_t tracking_number{0};
    uint64_t timestamp_ns{0};
    uint64_t order_ref{0};
    uint32_t canceled_shares{0};
};

struct ItchOrderDelete {
    uint16_t stock_locate{0};
    uint16_t tracking_number{0};
    uint64_t timestamp_ns{0};
    uint64_t order_ref{0};
};

struct ItchOrderReplace {
    uint16_t stock_locate{0};
    uint16_t tracking_number{0};
    uint64_t timestamp_ns{0};
    uint64_t orig_order_ref{0};
    uint64_t new_order_ref{0};
    uint32_t shares{0};
    int64_t price_ticks{0};
};

struct ItchNonBookTrade {
    uint16_t stock_locate{0};
    uint16_t tracking_number{0};
    uint64_t timestamp_ns{0};
    uint64_t order_ref{0};
    protocol::Side side{protocol::Side::NONE};
    uint32_t shares{0};
    uint32_t instrument_id{0};
    int64_t price_ticks{0};
    uint64_t match_number{0};
};

// Decoded tagged union for zero-allocation dispatch.
struct ItchDecoded {
    ItchMsgType type{ItchMsgType::SYSTEM_EVENT};
    union {
        ItchSystemEvent system_event;
        ItchAddOrder add_order;
        ItchOrderExecuted order_executed;
        ItchOrderCancel order_cancel;
        ItchOrderDelete order_delete;
        ItchOrderReplace order_replace;
        ItchNonBookTrade non_book_trade;
        protocol::MarketBook5Snapshot book5_snapshot;
    };

    ItchDecoded() noexcept : system_event{} {}
};

[[nodiscard]] LLTS_FORCE_INLINE uint8_t side_to_wire(protocol::Side s) noexcept {
    if (s == protocol::Side::BUY) {
        return static_cast<uint8_t>('B');
    }
    if (s == protocol::Side::SELL) {
        return static_cast<uint8_t>('S');
    }
    return static_cast<uint8_t>('?');
}

[[nodiscard]] LLTS_FORCE_INLINE protocol::Side wire_to_side(uint8_t c) noexcept {
    if (c == static_cast<uint8_t>('B')) {
        return protocol::Side::BUY;
    }
    if (c == static_cast<uint8_t>('S')) {
        return protocol::Side::SELL;
    }
    return protocol::Side::NONE;
}

class ItchEncoder {
public:
    [[nodiscard]] static std::size_t encode_system_event(
        const ItchSystemEvent& msg, uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kItchSystemEventSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(ItchMsgType::SYSTEM_EVENT);
        common::store_be16(out + 1, msg.stock_locate);
        common::store_be16(out + 3, msg.tracking_number);
        common::store_be48(out + 5, msg.timestamp_ns);
        out[11] = msg.event_code;
        return kItchSystemEventSize;
    }

    [[nodiscard]] static std::size_t encode_add_order(
        const ItchAddOrder& msg, uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kItchAddOrderSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(ItchMsgType::ADD_ORDER);
        common::store_be16(out + 1, msg.stock_locate);
        common::store_be16(out + 3, msg.tracking_number);
        common::store_be48(out + 5, msg.timestamp_ns);
        common::store_be64(out + 11, msg.order_ref);
        out[19] = side_to_wire(msg.side);
        common::store_be32(out + 20, msg.shares);
        common::store_be32(out + 24, msg.instrument_id);
        common::store_be64_signed(out + 28, msg.price_ticks);
        return kItchAddOrderSize;
    }

    [[nodiscard]] static std::size_t encode_order_executed(
        const ItchOrderExecuted& msg, uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kItchOrderExecutedSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(ItchMsgType::ORDER_EXECUTED);
        common::store_be16(out + 1, msg.stock_locate);
        common::store_be16(out + 3, msg.tracking_number);
        common::store_be48(out + 5, msg.timestamp_ns);
        common::store_be64(out + 11, msg.order_ref);
        common::store_be32(out + 19, msg.executed_shares);
        common::store_be64(out + 23, msg.match_number);
        return kItchOrderExecutedSize;
    }

    [[nodiscard]] static std::size_t encode_order_cancel(
        const ItchOrderCancel& msg, uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kItchOrderCancelSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(ItchMsgType::ORDER_CANCEL);
        common::store_be16(out + 1, msg.stock_locate);
        common::store_be16(out + 3, msg.tracking_number);
        common::store_be48(out + 5, msg.timestamp_ns);
        common::store_be64(out + 11, msg.order_ref);
        common::store_be32(out + 19, msg.canceled_shares);
        return kItchOrderCancelSize;
    }

    [[nodiscard]] static std::size_t encode_order_delete(
        const ItchOrderDelete& msg, uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kItchOrderDeleteSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(ItchMsgType::ORDER_DELETE);
        common::store_be16(out + 1, msg.stock_locate);
        common::store_be16(out + 3, msg.tracking_number);
        common::store_be48(out + 5, msg.timestamp_ns);
        common::store_be64(out + 11, msg.order_ref);
        return kItchOrderDeleteSize;
    }

    [[nodiscard]] static std::size_t encode_order_replace(
        const ItchOrderReplace& msg, uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kItchOrderReplaceSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(ItchMsgType::ORDER_REPLACE);
        common::store_be16(out + 1, msg.stock_locate);
        common::store_be16(out + 3, msg.tracking_number);
        common::store_be48(out + 5, msg.timestamp_ns);
        common::store_be64(out + 11, msg.orig_order_ref);
        common::store_be64(out + 19, msg.new_order_ref);
        common::store_be32(out + 27, msg.shares);
        common::store_be64_signed(out + 31, msg.price_ticks);
        return kItchOrderReplaceSize;
    }

    [[nodiscard]] static std::size_t encode_non_book_trade(
        const ItchNonBookTrade& msg, uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kItchNonBookTradeSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(ItchMsgType::NON_BOOK_TRADE);
        common::store_be16(out + 1, msg.stock_locate);
        common::store_be16(out + 3, msg.tracking_number);
        common::store_be48(out + 5, msg.timestamp_ns);
        common::store_be64(out + 11, msg.order_ref);
        out[19] = side_to_wire(msg.side);
        common::store_be32(out + 20, msg.shares);
        common::store_be32(out + 24, msg.instrument_id);
        common::store_be64_signed(out + 28, msg.price_ticks);
        common::store_be64(out + 36, msg.match_number);
        common::store_be32(out + 44, 0U);
        return kItchNonBookTradeSize;
    }

    [[nodiscard]] static std::size_t encode_book5_snapshot(
        const protocol::MarketBook5Snapshot& snap, uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kItchBook5SnapshotSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(ItchMsgType::BOOK5_SNAPSHOT);
        out[1] = snap.bid_levels;
        out[2] = snap.ask_levels;
        out[3] = snap.bid_valid_mask;
        out[4] = snap.ask_valid_mask;
        out[5] = 0;
        out[6] = 0;
        out[7] = 0;
        common::store_be32(out + 8, snap.instrument_id);
        common::store_be64(out + 12, snap.exchange_seq);
        common::store_be64(out + 20, snap.exchange_ts_ns);
        common::store_be64_signed(out + 28, snap.last_trade_price_ticks);
        common::store_be64_signed(out + 36, snap.last_trade_qty);
        common::store_be64_signed(out + 44, snap.total_volume);
        common::store_be32(out + 52, 0U);
        for (std::size_t i = 0; i < 5; ++i) {
            const std::size_t b_off = 56U + i * 16U;
            common::store_be64_signed(out + b_off, snap.bids[i].price_ticks);
            common::store_be64_signed(out + b_off + 8U, snap.bids[i].qty);
            const std::size_t a_off = 136U + i * 16U;
            common::store_be64_signed(out + a_off, snap.asks[i].price_ticks);
            common::store_be64_signed(out + a_off + 8U, snap.asks[i].qty);
        }
        return kItchBook5SnapshotSize;
    }
};

// Phase 4 A/B switch: Hints=true marks every validation failure as unlikely
// (__builtin_expect, what [[unlikely]] lowers to). Clang folds the constant ternary at codegen,
// so each instantiation carries exactly one form.
#define LLTS_HINTED_UNLIKELY(H, c) ((H) ? __builtin_expect(!!(c), 0) : !!(c))
#define LLTS_HINTED_LIKELY(H, c) ((H) ? __builtin_expect(!!(c), 1) : !!(c))

class ItchDecoder {
public:
    template <bool Hints = false>
    [[nodiscard]] static ItchDecodeStatus decode(
        const uint8_t* data, std::size_t len, ItchDecoded& out,
        uint64_t seq = 0, uint64_t recv_ts_ns = 0, uint16_t src_id = 0,
        uint16_t flags = protocol::FLAG_END_OF_PACKET) noexcept {
        if (LLTS_HINTED_UNLIKELY(Hints, data == nullptr || len == 0)) {
            return ItchDecodeStatus::EMPTY_BUFFER;
        }
        const auto msg_type = static_cast<ItchMsgType>(data[0]);
        switch (msg_type) {
            case ItchMsgType::SYSTEM_EVENT: {
                if (LLTS_HINTED_UNLIKELY(Hints, len < kItchSystemEventSize)) {
                    return ItchDecodeStatus::TRUNCATED;
                }
                out.type = ItchMsgType::SYSTEM_EVENT;
                out.system_event = ItchSystemEvent{
                    .stock_locate = common::load_be16(data + 1),
                    .tracking_number = common::load_be16(data + 3),
                    .timestamp_ns = common::load_be48(data + 5),
                    .event_code = data[11],
                };
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::ADD_ORDER: {
                if (LLTS_HINTED_UNLIKELY(Hints, len < kItchAddOrderSize)) {
                    return ItchDecodeStatus::TRUNCATED;
                }
                const auto side = wire_to_side(data[19]);
                if (LLTS_HINTED_UNLIKELY(Hints, side == protocol::Side::NONE)) {
                    return ItchDecodeStatus::INVALID_FIELD;
                }
                out.type = ItchMsgType::ADD_ORDER;
                out.add_order = ItchAddOrder{
                    .stock_locate = common::load_be16(data + 1),
                    .tracking_number = common::load_be16(data + 3),
                    .timestamp_ns = common::load_be48(data + 5),
                    .order_ref = common::load_be64(data + 11),
                    .side = side,
                    .shares = common::load_be32(data + 20),
                    .instrument_id = common::load_be32(data + 24),
                    .price_ticks = common::load_be64_signed(data + 28),
                };
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::ORDER_EXECUTED: {
                if (LLTS_HINTED_UNLIKELY(Hints, len < kItchOrderExecutedSize)) {
                    return ItchDecodeStatus::TRUNCATED;
                }
                out.type = ItchMsgType::ORDER_EXECUTED;
                out.order_executed = ItchOrderExecuted{
                    .stock_locate = common::load_be16(data + 1),
                    .tracking_number = common::load_be16(data + 3),
                    .timestamp_ns = common::load_be48(data + 5),
                    .order_ref = common::load_be64(data + 11),
                    .executed_shares = common::load_be32(data + 19),
                    .match_number = common::load_be64(data + 23),
                };
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::ORDER_CANCEL: {
                if (LLTS_HINTED_UNLIKELY(Hints, len < kItchOrderCancelSize)) {
                    return ItchDecodeStatus::TRUNCATED;
                }
                out.type = ItchMsgType::ORDER_CANCEL;
                out.order_cancel = ItchOrderCancel{
                    .stock_locate = common::load_be16(data + 1),
                    .tracking_number = common::load_be16(data + 3),
                    .timestamp_ns = common::load_be48(data + 5),
                    .order_ref = common::load_be64(data + 11),
                    .canceled_shares = common::load_be32(data + 19),
                };
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::ORDER_DELETE: {
                if (LLTS_HINTED_UNLIKELY(Hints, len < kItchOrderDeleteSize)) {
                    return ItchDecodeStatus::TRUNCATED;
                }
                out.type = ItchMsgType::ORDER_DELETE;
                out.order_delete = ItchOrderDelete{
                    .stock_locate = common::load_be16(data + 1),
                    .tracking_number = common::load_be16(data + 3),
                    .timestamp_ns = common::load_be48(data + 5),
                    .order_ref = common::load_be64(data + 11),
                };
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::ORDER_REPLACE: {
                if (LLTS_HINTED_UNLIKELY(Hints, len < kItchOrderReplaceSize)) {
                    return ItchDecodeStatus::TRUNCATED;
                }
                out.type = ItchMsgType::ORDER_REPLACE;
                out.order_replace = ItchOrderReplace{
                    .stock_locate = common::load_be16(data + 1),
                    .tracking_number = common::load_be16(data + 3),
                    .timestamp_ns = common::load_be48(data + 5),
                    .orig_order_ref = common::load_be64(data + 11),
                    .new_order_ref = common::load_be64(data + 19),
                    .shares = common::load_be32(data + 27),
                    .price_ticks = common::load_be64_signed(data + 31),
                };
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::NON_BOOK_TRADE: {
                if (LLTS_HINTED_UNLIKELY(Hints, len < kItchNonBookTradeSize)) {
                    return ItchDecodeStatus::TRUNCATED;
                }
                const auto side = wire_to_side(data[19]);
                if (LLTS_HINTED_UNLIKELY(Hints, side == protocol::Side::NONE)) {
                    return ItchDecodeStatus::INVALID_FIELD;
                }
                out.type = ItchMsgType::NON_BOOK_TRADE;
                out.non_book_trade = ItchNonBookTrade{
                    .stock_locate = common::load_be16(data + 1),
                    .tracking_number = common::load_be16(data + 3),
                    .timestamp_ns = common::load_be48(data + 5),
                    .order_ref = common::load_be64(data + 11),
                    .side = side,
                    .shares = common::load_be32(data + 20),
                    .instrument_id = common::load_be32(data + 24),
                    .price_ticks = common::load_be64_signed(data + 28),
                    .match_number = common::load_be64(data + 36),
                };
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::BOOK5_SNAPSHOT: {
                if (LLTS_HINTED_UNLIKELY(Hints, len < kItchBook5SnapshotSize)) {
                    return ItchDecodeStatus::TRUNCATED;
                }
                const uint8_t bid_lvls = data[1];
                const uint8_t ask_lvls = data[2];
                if (LLTS_HINTED_UNLIKELY(Hints, bid_lvls > 5U || ask_lvls > 5U)) {
                    return ItchDecodeStatus::INVALID_FIELD;
                }
                out.type = ItchMsgType::BOOK5_SNAPSHOT;
                protocol::MarketBook5Snapshot snap{};
                snap.header = protocol::make_header<protocol::MarketBook5Snapshot>(
                    seq, recv_ts_ns, src_id, flags);
                snap.bid_levels = bid_lvls;
                snap.ask_levels = ask_lvls;
                snap.bid_valid_mask = data[3];
                snap.ask_valid_mask = data[4];
                snap.instrument_id = common::load_be32(data + 8);
                snap.exchange_seq = common::load_be64(data + 12);
                snap.exchange_ts_ns = common::load_be64(data + 20);
                snap.last_trade_price_ticks = common::load_be64_signed(data + 28);
                snap.last_trade_qty = common::load_be64_signed(data + 36);
                snap.total_volume = common::load_be64_signed(data + 44);
                for (std::size_t i = 0; i < 5; ++i) {
                    const std::size_t b_off = 56U + i * 16U;
                    snap.bids[i] = protocol::PriceQty{
                        .price_ticks = common::load_be64_signed(data + b_off),
                        .qty = common::load_be64_signed(data + b_off + 8U),
                    };
                    const std::size_t a_off = 136U + i * 16U;
                    snap.asks[i] = protocol::PriceQty{
                        .price_ticks = common::load_be64_signed(data + a_off),
                        .qty = common::load_be64_signed(data + a_off + 8U),
                    };
                }
                out.book5_snapshot = snap;
                return ItchDecodeStatus::OK;
            }
        }
        return ItchDecodeStatus::UNKNOWN_TYPE;
    }

    // Boundary translation: convert decoded ITCH message into canonical MarketDeltaEvent
    // (or MarketBook5Snapshot via callbacks). Anti-Torn-Book flags are preserved.
    // Note: OrderReplace emits Delete(orig_order_ref, FLAG_BATCH_CONT) + Add(new_order_ref, flags).
    template <typename OnDeltaFn, typename OnSnapFn>
    static ItchDecodeStatus decode_to_canonical(
        const uint8_t* data, std::size_t len, uint64_t seq, uint64_t recv_ts_ns,
        uint16_t src_id, uint16_t flags, OnDeltaFn&& on_delta, OnSnapFn&& on_snap) noexcept {
        ItchDecoded msg{};
        const auto st = decode(data, len, msg, seq, recv_ts_ns, src_id, flags);
        if (st != ItchDecodeStatus::OK) {
            return st;
        }
        switch (msg.type) {
            case ItchMsgType::ADD_ORDER: {
                protocol::MarketDeltaEvent evt{};
                evt.header = protocol::make_header<protocol::MarketDeltaEvent>(
                    seq, recv_ts_ns, src_id, flags);
                evt.order_ref = msg.add_order.order_ref;
                evt.price_ticks = msg.add_order.price_ticks;
                evt.qty = static_cast<int64_t>(msg.add_order.shares);
                evt.exchange_ts_ns = msg.add_order.timestamp_ns;
                evt.instrument_id = msg.add_order.instrument_id;
                evt.side = static_cast<uint8_t>(msg.add_order.side);
                evt.action = static_cast<uint8_t>(protocol::MarketDeltaAction::ADD);
                on_delta(evt);
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::ORDER_EXECUTED: {
                protocol::MarketDeltaEvent evt{};
                evt.header = protocol::make_header<protocol::MarketDeltaEvent>(
                    seq, recv_ts_ns, src_id, flags);
                evt.order_ref = msg.order_executed.order_ref;
                evt.price_ticks = 0;
                evt.qty = static_cast<int64_t>(msg.order_executed.executed_shares);
                evt.exchange_ts_ns = msg.order_executed.timestamp_ns;
                evt.instrument_id = msg.order_executed.stock_locate;
                evt.side = static_cast<uint8_t>(protocol::Side::NONE);
                evt.action = static_cast<uint8_t>(protocol::MarketDeltaAction::TRADE);
                on_delta(evt);
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::ORDER_CANCEL: {
                protocol::MarketDeltaEvent evt{};
                evt.header = protocol::make_header<protocol::MarketDeltaEvent>(
                    seq, recv_ts_ns, src_id, flags);
                evt.order_ref = msg.order_cancel.order_ref;
                evt.qty = static_cast<int64_t>(msg.order_cancel.canceled_shares);
                evt.exchange_ts_ns = msg.order_cancel.timestamp_ns;
                evt.instrument_id = msg.order_cancel.stock_locate;
                evt.action = static_cast<uint8_t>(protocol::MarketDeltaAction::DELETE);
                on_delta(evt);
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::ORDER_DELETE: {
                protocol::MarketDeltaEvent evt{};
                evt.header = protocol::make_header<protocol::MarketDeltaEvent>(
                    seq, recv_ts_ns, src_id, flags);
                evt.order_ref = msg.order_delete.order_ref;
                evt.qty = 0;  // 0 = full delete
                evt.exchange_ts_ns = msg.order_delete.timestamp_ns;
                evt.instrument_id = msg.order_delete.stock_locate;
                evt.action = static_cast<uint8_t>(protocol::MarketDeltaAction::DELETE);
                on_delta(evt);
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::ORDER_REPLACE: {
                // Emit atomic pair: Delete old (BATCH_CONT) + Add new (caller flags).
                protocol::MarketDeltaEvent del{};
                del.header = protocol::make_header<protocol::MarketDeltaEvent>(
                    seq, recv_ts_ns, src_id, protocol::FLAG_BATCH_CONT);
                del.order_ref = msg.order_replace.orig_order_ref;
                del.qty = 0;
                del.exchange_ts_ns = msg.order_replace.timestamp_ns;
                del.instrument_id = msg.order_replace.stock_locate;
                del.action = static_cast<uint8_t>(protocol::MarketDeltaAction::DELETE);
                on_delta(del);

                protocol::MarketDeltaEvent add{};
                add.header = protocol::make_header<protocol::MarketDeltaEvent>(
                    seq, recv_ts_ns, src_id, flags);
                add.order_ref = msg.order_replace.new_order_ref;
                add.price_ticks = msg.order_replace.price_ticks;
                add.qty = static_cast<int64_t>(msg.order_replace.shares);
                add.exchange_ts_ns = msg.order_replace.timestamp_ns;
                add.instrument_id = msg.order_replace.stock_locate;
                add.action = static_cast<uint8_t>(protocol::MarketDeltaAction::MODIFY);
                on_delta(add);
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::NON_BOOK_TRADE: {
                protocol::MarketDeltaEvent evt{};
                evt.header = protocol::make_header<protocol::MarketDeltaEvent>(
                    seq, recv_ts_ns, src_id, flags);
                evt.order_ref = 0;  // 0 marks Non-Book Trade Print (must NOT deduct resting book!)
                evt.price_ticks = msg.non_book_trade.price_ticks;
                evt.qty = static_cast<int64_t>(msg.non_book_trade.shares);
                evt.exchange_ts_ns = msg.non_book_trade.timestamp_ns;
                evt.instrument_id = msg.non_book_trade.instrument_id;
                evt.side = static_cast<uint8_t>(msg.non_book_trade.side);
                evt.action = static_cast<uint8_t>(protocol::MarketDeltaAction::TRADE);
                on_delta(evt);
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::BOOK5_SNAPSHOT: {
                on_snap(msg.book5_snapshot);
                return ItchDecodeStatus::OK;
            }
            case ItchMsgType::SYSTEM_EVENT: {
                return ItchDecodeStatus::OK;
            }
        }
        return ItchDecodeStatus::UNKNOWN_TYPE;
    }
};

}  // namespace llts::md
