#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "llts/common/endian.hpp"
#include "llts/common/platform.hpp"
#include "llts/exec/soupbintcp_codec.hpp"
#include "llts/md/itch_codec.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::exec {

// OUCH 5.0-style fixed-length binary order entry & execution report protocol (Big-Endian on wire).

enum class OuchInboundType : uint8_t {
    ENTER_ORDER = static_cast<uint8_t>('O'),
    REPLACE_ORDER = static_cast<uint8_t>('U'),
    CANCEL_ORDER = static_cast<uint8_t>('X'),
};

enum class OuchOutboundType : uint8_t {
    ACCEPTED = static_cast<uint8_t>('A'),
    EXECUTED = static_cast<uint8_t>('E'),
    CANCELED = static_cast<uint8_t>('C'),
    REPLACED = static_cast<uint8_t>('U'),
    REJECTED = static_cast<uint8_t>('J'),
};

enum class OuchOrderType : uint8_t {
    LIMIT = 0,
    MARKET = 1,
};

enum class OuchTif : uint8_t {
    DAY = 0,
    IOC = 1,
    FOK = 2,
    GTC = 3,
    POST_ONLY = 4,  // GTX / Maker-Only
};

enum class StpMode : uint8_t {
    NONE = 0,
    CANCEL_NEWEST = 1,
    CANCEL_OLDEST = 2,
};

inline constexpr std::size_t kOuchEnterOrderSize = 44;
inline constexpr std::size_t kOuchReplaceOrderSize = 36;
inline constexpr std::size_t kOuchCancelOrderSize = 17;

inline constexpr std::size_t kOuchAcceptedSize = 44;
inline constexpr std::size_t kOuchExecutedSize = 45;
inline constexpr std::size_t kOuchCanceledSize = 30;
inline constexpr std::size_t kOuchReplacedSize = 49;
inline constexpr std::size_t kOuchRejectedSize = 23;

enum class OuchDecodeStatus : uint8_t {
    OK = 0,
    EMPTY_BUFFER,
    TRUNCATED,
    UNKNOWN_TYPE,
    INVALID_FIELD,
};

// Inbound (Client -> Exchange) messages
struct OuchEnterOrder {
    uint64_t client_order_id{0};
    protocol::Side side{protocol::Side::NONE};
    uint32_t qty{0};
    uint32_t instrument_id{0};
    int64_t price_ticks{0};
    OuchTif tif{OuchTif::DAY};
    OuchOrderType order_type{OuchOrderType::LIMIT};
    StpMode stp_mode{StpMode::NONE};
    uint8_t strategy_id{0};
    uint32_t firm_id{0};
    uint64_t account_id{0};
};

struct OuchReplaceOrder {
    uint64_t orig_client_order_id{0};
    uint64_t new_client_order_id{0};
    uint32_t qty{0};
    int64_t price_ticks{0};
    OuchTif tif{OuchTif::DAY};
    uint32_t instrument_id{0};
};

struct OuchCancelOrder {
    uint64_t orig_client_order_id{0};
    uint32_t qty{0};  // 0 = full cancel; >0 = reduce to target qty
    uint32_t instrument_id{0};
};

// Outbound (Exchange -> Client) messages
struct OuchAccepted {
    uint64_t timestamp_ns{0};
    uint64_t client_order_id{0};
    uint64_t exchange_order_ref{0};
    protocol::Side side{protocol::Side::NONE};
    uint32_t qty{0};
    uint32_t instrument_id{0};
    int64_t price_ticks{0};
    OuchTif tif{OuchTif::DAY};
    uint8_t order_state{1};  // 1=Live, 2=Dead
};

struct OuchExecuted {
    uint64_t timestamp_ns{0};
    uint64_t client_order_id{0};
    uint64_t exec_id{0};
    uint32_t exec_qty{0};
    int64_t exec_price_ticks{0};
    uint32_t leaves_qty{0};
    uint32_t instrument_id{0};
};

struct OuchCanceled {
    uint64_t timestamp_ns{0};
    uint64_t client_order_id{0};
    uint32_t canceled_qty{0};
    uint32_t leaves_qty{0};
    uint8_t reason{0};
    uint32_t instrument_id{0};
};

struct OuchReplaced {
    uint64_t timestamp_ns{0};
    uint64_t orig_client_order_id{0};
    uint64_t new_client_order_id{0};
    uint64_t exchange_order_ref{0};
    uint32_t qty{0};
    int64_t price_ticks{0};
    uint32_t leaves_qty{0};
};

struct OuchRejected {
    uint64_t timestamp_ns{0};
    uint64_t client_order_id{0};
    protocol::RejectReason reason{protocol::RejectReason::NONE};
    uint8_t orig_msg_type{0};  // 'O'=New, 'X'=Cancel, 'U'=Replace
    uint32_t instrument_id{0};
};

struct OuchInboundDecoded {
    OuchInboundType type{OuchInboundType::ENTER_ORDER};
    union {
        OuchEnterOrder enter;
        OuchReplaceOrder replace;
        OuchCancelOrder cancel;
    };
    OuchInboundDecoded() noexcept : enter{} {}
};

struct OuchOutboundDecoded {
    OuchOutboundType type{OuchOutboundType::ACCEPTED};
    union {
        OuchAccepted accepted;
        OuchExecuted executed;
        OuchCanceled canceled;
        OuchReplaced replaced;
        OuchRejected rejected;
    };
    OuchOutboundDecoded() noexcept : accepted{} {}
};

// Fixed byte offsets within OuchEnterOrder wire layout (used by Pre-built Template):
//   [0]      'O'
//   [1..8]   client_order_id (8B BE)
//   [9]      side ('B'/'S')
//   [10..13] qty (4B BE)
//   [14..17] instrument_id (4B BE)
//   [18..25] price_ticks (8B BE signed)
//   [26]     tif (1B)
//   [27]     order_type (1B)
//   [28]     stp_mode (1B)
//   [29]     strategy_id (1B)
//   [30..33] firm_id (4B BE)
//   [34..41] account_id (8B BE)
//   [42..43] reserved (2B)
struct OuchEnterOffsets {
    static constexpr std::size_t kType = 0;
    static constexpr std::size_t kClOrdId = 1;
    static constexpr std::size_t kSide = 9;
    static constexpr std::size_t kQty = 10;
    static constexpr std::size_t kInstrumentId = 14;
    static constexpr std::size_t kPriceTicks = 18;
    static constexpr std::size_t kTif = 26;
    static constexpr std::size_t kOrderType = 27;
    static constexpr std::size_t kStpMode = 28;
    static constexpr std::size_t kStrategyId = 29;
    static constexpr std::size_t kFirmId = 30;
    static constexpr std::size_t kAccountId = 34;
};

// Pre-built SoupBinTCP + OUCH EnterOrder wire template!
// Static headers/fields (SoupBinTCP length + 'U' + 'O' + instrument_id + firm + account + tif)
// are populated ONCE at startup. On the hot path, only 4 variable fields (ClOrdID, Side, Qty, Price)
// are overwritten at compile-time offsets — zero framing overhead, single cache line!
class alignas(64) OuchEnterOrderTemplate {
public:
    static constexpr std::size_t kFramedSize = kSoupHeaderSize + kOuchEnterOrderSize;

    OuchEnterOrderTemplate() noexcept {
        init(0, OuchTif::DAY, OuchOrderType::LIMIT, StpMode::NONE, 0, 0, 0);
    }

    void init(uint32_t instrument_id, OuchTif tif, OuchOrderType order_type, StpMode stp_mode,
              uint8_t strategy_id, uint32_t firm_id, uint64_t account_id) noexcept {
        buf_.fill(0);
        // Pre-populate SoupBinTCP header: [2B len = 1 + 44][1B 'U']
        common::store_be16(buf_.data(), static_cast<uint16_t>(1U + kOuchEnterOrderSize));
        buf_[2] = static_cast<uint8_t>(SoupPacketType::UNSEQUENCED_DATA);

        uint8_t* p = buf_.data() + kSoupHeaderSize;
        p[OuchEnterOffsets::kType] = static_cast<uint8_t>(OuchInboundType::ENTER_ORDER);
        common::store_be32(p + OuchEnterOffsets::kInstrumentId, instrument_id);
        p[OuchEnterOffsets::kTif] = static_cast<uint8_t>(tif);
        p[OuchEnterOffsets::kOrderType] = static_cast<uint8_t>(order_type);
        p[OuchEnterOffsets::kStpMode] = static_cast<uint8_t>(stp_mode);
        p[OuchEnterOffsets::kStrategyId] = strategy_id;
        common::store_be32(p + OuchEnterOffsets::kFirmId, firm_id);
        common::store_be64(p + OuchEnterOffsets::kAccountId, account_id);
    }

    // Per-order TIF override (one byte); callers restore the default afterwards.
    LLTS_FORCE_INLINE void set_tif(OuchTif tif) noexcept {
        buf_[kSoupHeaderSize + OuchEnterOffsets::kTif] = static_cast<uint8_t>(tif);
    }

    // Per-order order-type override (one byte, LIMIT / MARKET); callers restore LIMIT afterwards.
    LLTS_FORCE_INLINE void set_order_type(OuchOrderType order_type) noexcept {
        buf_[kSoupHeaderSize + OuchEnterOffsets::kOrderType] = static_cast<uint8_t>(order_type);
    }

    // Hot-path patch: overwrites ONLY the 4 dynamic fields at compile-time offsets!
    LLTS_FORCE_INLINE const uint8_t* patch(uint64_t clord_id, protocol::Side side,
                                           uint32_t qty, int64_t price_ticks) noexcept {
        uint8_t* p = buf_.data() + kSoupHeaderSize;
        common::store_be64(p + OuchEnterOffsets::kClOrdId, clord_id);
        p[OuchEnterOffsets::kSide] = md::side_to_wire(side);
        common::store_be32(p + OuchEnterOffsets::kQty, qty);
        common::store_be64_signed(p + OuchEnterOffsets::kPriceTicks, price_ticks);
        return buf_.data();
    }

    LLTS_FORCE_INLINE void patch_to(uint8_t* dst, uint64_t clord_id, protocol::Side side,
                                    uint32_t qty, int64_t price_ticks) const noexcept {
        std::memcpy(dst, buf_.data(), kFramedSize);
        uint8_t* p = dst + kSoupHeaderSize;
        common::store_be64(p + OuchEnterOffsets::kClOrdId, clord_id);
        p[OuchEnterOffsets::kSide] = md::side_to_wire(side);
        common::store_be32(p + OuchEnterOffsets::kQty, qty);
        common::store_be64_signed(p + OuchEnterOffsets::kPriceTicks, price_ticks);
    }

    [[nodiscard]] const uint8_t* data() const noexcept { return buf_.data(); }
    [[nodiscard]] static constexpr std::size_t size() noexcept { return kFramedSize; }

private:
    std::array<uint8_t, kFramedSize> buf_{};
};

class OuchCodec {
public:
    // ---------------- Inbound Encoders ----------------
    [[nodiscard]] static std::size_t encode_enter(const OuchEnterOrder& m,
                                                  uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kOuchEnterOrderSize) {
            return 0;
        }
        out[OuchEnterOffsets::kType] = static_cast<uint8_t>(OuchInboundType::ENTER_ORDER);
        common::store_be64(out + OuchEnterOffsets::kClOrdId, m.client_order_id);
        out[OuchEnterOffsets::kSide] = md::side_to_wire(m.side);
        common::store_be32(out + OuchEnterOffsets::kQty, m.qty);
        common::store_be32(out + OuchEnterOffsets::kInstrumentId, m.instrument_id);
        common::store_be64_signed(out + OuchEnterOffsets::kPriceTicks, m.price_ticks);
        out[OuchEnterOffsets::kTif] = static_cast<uint8_t>(m.tif);
        out[OuchEnterOffsets::kOrderType] = static_cast<uint8_t>(m.order_type);
        out[OuchEnterOffsets::kStpMode] = static_cast<uint8_t>(m.stp_mode);
        out[OuchEnterOffsets::kStrategyId] = m.strategy_id;
        common::store_be32(out + OuchEnterOffsets::kFirmId, m.firm_id);
        common::store_be64(out + OuchEnterOffsets::kAccountId, m.account_id);
        out[42] = 0;
        out[43] = 0;
        return kOuchEnterOrderSize;
    }

    [[nodiscard]] static std::size_t encode_replace(const OuchReplaceOrder& m,
                                                    uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kOuchReplaceOrderSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(OuchInboundType::REPLACE_ORDER);
        common::store_be64(out + 1, m.orig_client_order_id);
        common::store_be64(out + 9, m.new_client_order_id);
        common::store_be32(out + 17, m.qty);
        common::store_be64_signed(out + 21, m.price_ticks);
        out[29] = static_cast<uint8_t>(m.tif);
        common::store_be32(out + 30, m.instrument_id);
        out[34] = 0;
        out[35] = 0;
        return kOuchReplaceOrderSize;
    }

    [[nodiscard]] static std::size_t encode_cancel(const OuchCancelOrder& m,
                                                   uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kOuchCancelOrderSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(OuchInboundType::CANCEL_ORDER);
        common::store_be64(out + 1, m.orig_client_order_id);
        common::store_be32(out + 9, m.qty);
        common::store_be32(out + 13, m.instrument_id);
        return kOuchCancelOrderSize;
    }

    // ---------------- Outbound Encoders ----------------
    [[nodiscard]] static std::size_t encode_accepted(const OuchAccepted& m,
                                                     uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kOuchAcceptedSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(OuchOutboundType::ACCEPTED);
        common::store_be64(out + 1, m.timestamp_ns);
        common::store_be64(out + 9, m.client_order_id);
        common::store_be64(out + 17, m.exchange_order_ref);
        out[25] = md::side_to_wire(m.side);
        common::store_be32(out + 26, m.qty);
        common::store_be32(out + 30, m.instrument_id);
        common::store_be64_signed(out + 34, m.price_ticks);
        out[42] = static_cast<uint8_t>(m.tif);
        out[43] = m.order_state;
        return kOuchAcceptedSize;
    }

    [[nodiscard]] static std::size_t encode_executed(const OuchExecuted& m,
                                                     uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kOuchExecutedSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(OuchOutboundType::EXECUTED);
        common::store_be64(out + 1, m.timestamp_ns);
        common::store_be64(out + 9, m.client_order_id);
        common::store_be64(out + 17, m.exec_id);
        common::store_be32(out + 25, m.exec_qty);
        common::store_be64_signed(out + 29, m.exec_price_ticks);
        common::store_be32(out + 37, m.leaves_qty);
        common::store_be32(out + 41, m.instrument_id);
        return kOuchExecutedSize;
    }

    [[nodiscard]] static std::size_t encode_canceled(const OuchCanceled& m,
                                                     uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kOuchCanceledSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(OuchOutboundType::CANCELED);
        common::store_be64(out + 1, m.timestamp_ns);
        common::store_be64(out + 9, m.client_order_id);
        common::store_be32(out + 17, m.canceled_qty);
        common::store_be32(out + 21, m.leaves_qty);
        out[25] = m.reason;
        common::store_be32(out + 26, m.instrument_id);
        return kOuchCanceledSize;
    }

    [[nodiscard]] static std::size_t encode_replaced(const OuchReplaced& m,
                                                     uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kOuchReplacedSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(OuchOutboundType::REPLACED);
        common::store_be64(out + 1, m.timestamp_ns);
        common::store_be64(out + 9, m.orig_client_order_id);
        common::store_be64(out + 17, m.new_client_order_id);
        common::store_be64(out + 25, m.exchange_order_ref);
        common::store_be32(out + 33, m.qty);
        common::store_be64_signed(out + 37, m.price_ticks);
        common::store_be32(out + 45, m.leaves_qty);
        return kOuchReplacedSize;
    }

    [[nodiscard]] static std::size_t encode_rejected(const OuchRejected& m,
                                                     uint8_t* out, std::size_t cap) noexcept {
        if (out == nullptr || cap < kOuchRejectedSize) {
            return 0;
        }
        out[0] = static_cast<uint8_t>(OuchOutboundType::REJECTED);
        common::store_be64(out + 1, m.timestamp_ns);
        common::store_be64(out + 9, m.client_order_id);
        out[17] = static_cast<uint8_t>(m.reason);
        out[18] = m.orig_msg_type;
        common::store_be32(out + 19, m.instrument_id);
        return kOuchRejectedSize;
    }

    // ---------------- Inbound Decoder ----------------
    [[nodiscard]] static OuchDecodeStatus decode_inbound(
        const uint8_t* data, std::size_t len, OuchInboundDecoded& out) noexcept {
        if (data == nullptr || len == 0) {
            return OuchDecodeStatus::EMPTY_BUFFER;
        }
        switch (static_cast<OuchInboundType>(data[0])) {
            case OuchInboundType::ENTER_ORDER: {
                if (len < kOuchEnterOrderSize) {
                    return OuchDecodeStatus::TRUNCATED;
                }
                const auto side = md::wire_to_side(data[OuchEnterOffsets::kSide]);
                if (side == protocol::Side::NONE) {
                    return OuchDecodeStatus::INVALID_FIELD;
                }
                if (data[OuchEnterOffsets::kTif] > static_cast<uint8_t>(OuchTif::POST_ONLY) ||
                    data[OuchEnterOffsets::kOrderType] > static_cast<uint8_t>(OuchOrderType::MARKET) ||
                    data[OuchEnterOffsets::kStpMode] > static_cast<uint8_t>(StpMode::CANCEL_OLDEST)) {
                    return OuchDecodeStatus::INVALID_FIELD;
                }
                out.type = OuchInboundType::ENTER_ORDER;
                out.enter = OuchEnterOrder{
                    .client_order_id = common::load_be64(data + OuchEnterOffsets::kClOrdId),
                    .side = side,
                    .qty = common::load_be32(data + OuchEnterOffsets::kQty),
                    .instrument_id = common::load_be32(data + OuchEnterOffsets::kInstrumentId),
                    .price_ticks = common::load_be64_signed(data + OuchEnterOffsets::kPriceTicks),
                    .tif = static_cast<OuchTif>(data[OuchEnterOffsets::kTif]),
                    .order_type = static_cast<OuchOrderType>(data[OuchEnterOffsets::kOrderType]),
                    .stp_mode = static_cast<StpMode>(data[OuchEnterOffsets::kStpMode]),
                    .strategy_id = data[OuchEnterOffsets::kStrategyId],
                    .firm_id = common::load_be32(data + OuchEnterOffsets::kFirmId),
                    .account_id = common::load_be64(data + OuchEnterOffsets::kAccountId),
                };
                return OuchDecodeStatus::OK;
            }
            case OuchInboundType::REPLACE_ORDER: {
                if (len < kOuchReplaceOrderSize) {
                    return OuchDecodeStatus::TRUNCATED;
                }
                if (data[29] > static_cast<uint8_t>(OuchTif::POST_ONLY)) {
                    return OuchDecodeStatus::INVALID_FIELD;
                }
                out.type = OuchInboundType::REPLACE_ORDER;
                out.replace = OuchReplaceOrder{
                    .orig_client_order_id = common::load_be64(data + 1),
                    .new_client_order_id = common::load_be64(data + 9),
                    .qty = common::load_be32(data + 17),
                    .price_ticks = common::load_be64_signed(data + 21),
                    .tif = static_cast<OuchTif>(data[29]),
                    .instrument_id = common::load_be32(data + 30),
                };
                return OuchDecodeStatus::OK;
            }
            case OuchInboundType::CANCEL_ORDER: {
                if (len < kOuchCancelOrderSize) {
                    return OuchDecodeStatus::TRUNCATED;
                }
                out.type = OuchInboundType::CANCEL_ORDER;
                out.cancel = OuchCancelOrder{
                    .orig_client_order_id = common::load_be64(data + 1),
                    .qty = common::load_be32(data + 9),
                    .instrument_id = common::load_be32(data + 13),
                };
                return OuchDecodeStatus::OK;
            }
        }
        return OuchDecodeStatus::UNKNOWN_TYPE;
    }

    // ---------------- Outbound Decoder ----------------
    [[nodiscard]] static OuchDecodeStatus decode_outbound(
        const uint8_t* data, std::size_t len, OuchOutboundDecoded& out) noexcept {
        if (data == nullptr || len == 0) {
            return OuchDecodeStatus::EMPTY_BUFFER;
        }
        switch (static_cast<OuchOutboundType>(data[0])) {
            case OuchOutboundType::ACCEPTED: {
                if (len < kOuchAcceptedSize) {
                    return OuchDecodeStatus::TRUNCATED;
                }
                const auto side = md::wire_to_side(data[25]);
                if (side == protocol::Side::NONE ||
                    data[42] > static_cast<uint8_t>(OuchTif::POST_ONLY)) {
                    return OuchDecodeStatus::INVALID_FIELD;
                }
                out.type = OuchOutboundType::ACCEPTED;
                out.accepted = OuchAccepted{
                    .timestamp_ns = common::load_be64(data + 1),
                    .client_order_id = common::load_be64(data + 9),
                    .exchange_order_ref = common::load_be64(data + 17),
                    .side = side,
                    .qty = common::load_be32(data + 26),
                    .instrument_id = common::load_be32(data + 30),
                    .price_ticks = common::load_be64_signed(data + 34),
                    .tif = static_cast<OuchTif>(data[42]),
                    .order_state = data[43],
                };
                return OuchDecodeStatus::OK;
            }
            case OuchOutboundType::EXECUTED: {
                if (len < kOuchExecutedSize) {
                    return OuchDecodeStatus::TRUNCATED;
                }
                out.type = OuchOutboundType::EXECUTED;
                out.executed = OuchExecuted{
                    .timestamp_ns = common::load_be64(data + 1),
                    .client_order_id = common::load_be64(data + 9),
                    .exec_id = common::load_be64(data + 17),
                    .exec_qty = common::load_be32(data + 25),
                    .exec_price_ticks = common::load_be64_signed(data + 29),
                    .leaves_qty = common::load_be32(data + 37),
                    .instrument_id = common::load_be32(data + 41),
                };
                return OuchDecodeStatus::OK;
            }
            case OuchOutboundType::CANCELED: {
                if (len < kOuchCanceledSize) {
                    return OuchDecodeStatus::TRUNCATED;
                }
                out.type = OuchOutboundType::CANCELED;
                out.canceled = OuchCanceled{
                    .timestamp_ns = common::load_be64(data + 1),
                    .client_order_id = common::load_be64(data + 9),
                    .canceled_qty = common::load_be32(data + 17),
                    .leaves_qty = common::load_be32(data + 21),
                    .reason = data[25],
                    .instrument_id = common::load_be32(data + 26),
                };
                return OuchDecodeStatus::OK;
            }
            case OuchOutboundType::REPLACED: {
                if (len < kOuchReplacedSize) {
                    return OuchDecodeStatus::TRUNCATED;
                }
                out.type = OuchOutboundType::REPLACED;
                out.replaced = OuchReplaced{
                    .timestamp_ns = common::load_be64(data + 1),
                    .orig_client_order_id = common::load_be64(data + 9),
                    .new_client_order_id = common::load_be64(data + 17),
                    .exchange_order_ref = common::load_be64(data + 25),
                    .qty = common::load_be32(data + 33),
                    .price_ticks = common::load_be64_signed(data + 37),
                    .leaves_qty = common::load_be32(data + 45),
                };
                return OuchDecodeStatus::OK;
            }
            case OuchOutboundType::REJECTED: {
                if (len < kOuchRejectedSize) {
                    return OuchDecodeStatus::TRUNCATED;
                }
                out.type = OuchOutboundType::REJECTED;
                out.rejected = OuchRejected{
                    .timestamp_ns = common::load_be64(data + 1),
                    .client_order_id = common::load_be64(data + 9),
                    .reason = static_cast<protocol::RejectReason>(data[17]),
                    .orig_msg_type = data[18],
                    .instrument_id = common::load_be32(data + 19),
                };
                return OuchDecodeStatus::OK;
            }
        }
        return OuchDecodeStatus::UNKNOWN_TYPE;
    }

    // Helper: frame any encoded OUCH message inside SoupBinTCP.
    [[nodiscard]] static std::size_t frame_inbound(const uint8_t* ouch_payload, std::size_t len,
                                                   uint8_t* out, std::size_t cap) noexcept {
        return SoupBinTcpCodec::encode_frame(SoupPacketType::UNSEQUENCED_DATA, ouch_payload, len,
                                             out, cap);
    }

    [[nodiscard]] static std::size_t frame_outbound(const uint8_t* ouch_payload, std::size_t len,
                                                    uint8_t* out, std::size_t cap) noexcept {
        return SoupBinTcpCodec::encode_frame(SoupPacketType::SEQUENCED_DATA, ouch_payload, len,
                                             out, cap);
    }
};

}  // namespace llts::exec
