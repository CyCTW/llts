#pragma once

// AUTO-GENERATED FILE — DO NOT EDIT DIRECTLY.
// Source: schema/canonical_events.yaml
// Generator: scripts/codegen/gen_schema.py

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace llts::protocol {

inline constexpr uint8_t kSchemaVersion = 1;
inline constexpr std::size_t kBlockSize = 64;
inline constexpr std::size_t kMaxSpanSlots = 4;
inline constexpr uint64_t kSchemaHash = 0xDD8FB5DC034BDAFDULL;

enum class EventType : uint16_t {
    NONE = 0,
    PADDING = 1,
    MARKET_DELTA = 10,
    MARKET_BOOK5_SNAPSHOT = 11,
    ORDER_INTENT = 20,
    EXECUTION_REPORT = 21,
    CONTROL_COMMAND = 30,
    HW_AUDIT = 40,
};

enum EventFlags : uint16_t {
    FLAG_NONE = 0x0000,
    FLAG_END_OF_PACKET = 0x0001,
    FLAG_BATCH_CONT = 0x0002,
    FLAG_REPLAY = 0x0004,
    FLAG_STALE = 0x0008,
    FLAG_PADDING = 0x0010,
};

enum class Side : uint8_t {
    NONE = 0,
    BUY = 1,
    SELL = 2,
};

enum class MarketDeltaAction : uint8_t {
    NONE = 0,
    ADD = 1,
    MODIFY = 2,
    DELETE = 3,
    TRADE = 4,
    CLEAR = 5,
    LEVEL_SET = 6,
};

enum class OrderAction : uint8_t {
    NONE = 0,
    NEW = 1,
    CANCEL = 2,
    REPLACE = 3,
};

enum class TimeInForce : uint8_t {
    DAY = 0,
    IOC = 1,
    FOK = 2,
    GTC = 3,
};

enum class ExecType : uint8_t {
    NONE = 0,
    NEW_ACK = 1,
    PARTIAL_FILL = 2,
    FILL = 3,
    CANCELED = 4,
    REJECTED = 5,
    CANCEL_REJECTED = 6,
    EXPIRED = 7,
    REPLACED = 8,
};

enum class OrderStatus : uint8_t {
    NONE = 0,
    PENDING_NEW = 1,
    WORKING = 2,
    PARTIALLY_FILLED = 3,
    PENDING_CANCEL = 4,
    FILLED = 5,
    CANCELED = 6,
    REJECTED = 7,
    UNKNOWN = 8,
    PENDING_REPLACE = 9,
};

enum class RejectReason : uint8_t {
    NONE = 0,
    RISK_LIMIT = 1,
    KILL_SWITCH = 2,
    INVALID_PRICE = 3,
    INVALID_QTY = 4,
    UNKNOWN_ORDER = 5,
    TRADING_LOCKED = 6,
    DUPLICATE_ORDER = 7,
    SELF_TRADE = 8,
    THROTTLED = 9,
    STRATEGY_FAULTED = 10,
    FENCED = 11,
    NO_ROUTE = 12,
    INVALID_ACTION = 13,
};

enum class ControlCmdType : uint16_t {
    NONE = 0,
    ARM_TRADING = 1,
    DISARM_TRADING = 2,
    KILL_SWITCH = 3,
    UPDATE_PARAM = 4,
    LOCK_NEW_ORDERS = 5,
    CANCEL_ALL = 6,
    RELOAD_CONFIG = 7,
    STRATEGY_FAULTED = 8,
    MASS_CANCEL_STRATEGY = 9,
    RECONCILE_REQUEST = 10,
    CORE_FAILOVER = 11,
};

enum class ControlScope : uint8_t {
    GLOBAL = 0,
    STRATEGY = 1,
    INSTRUMENT = 2,
    GATEWAY = 3,
};

enum class HwAuditCode : uint8_t {
    NONE = 0,
    RULE_FIRED = 1,
    RISK_BLOCKED = 2,
    WATCHDOG_TRIP = 3,
    BANK_COMMIT = 4,
    KILL_ASSERTED = 5,
};

struct EventHeader {
    uint64_t seq;
    uint64_t ts_ns;
    uint16_t type;
    uint16_t flags;
    uint16_t src_id;
    uint8_t schema_ver;
    uint8_t slot_count;
};
static_assert(sizeof(EventHeader) == 24);
static_assert(std::is_trivially_copyable_v<EventHeader>);
static_assert(std::is_standard_layout_v<EventHeader>);
static_assert(offsetof(EventHeader, seq) == 0);
static_assert(offsetof(EventHeader, ts_ns) == 8);
static_assert(offsetof(EventHeader, type) == 16);
static_assert(offsetof(EventHeader, flags) == 18);
static_assert(offsetof(EventHeader, src_id) == 20);
static_assert(offsetof(EventHeader, schema_ver) == 22);
static_assert(offsetof(EventHeader, slot_count) == 23);

struct PriceQty {
    int64_t price_ticks;
    int64_t qty;
};
static_assert(sizeof(PriceQty) == 16);
static_assert(std::is_trivially_copyable_v<PriceQty>);
static_assert(std::is_standard_layout_v<PriceQty>);
static_assert(offsetof(PriceQty, price_ticks) == 0);
static_assert(offsetof(PriceQty, qty) == 8);

struct MarketDeltaEvent {
    static constexpr EventType kEventType = EventType::MARKET_DELTA;
    static constexpr uint8_t kSlotCount = 1;
    static constexpr std::size_t kByteSize = kBlockSize * kSlotCount;

    EventHeader header;
    uint64_t order_ref;
    int64_t price_ticks;
    int64_t qty;
    uint64_t exchange_ts_ns;
    uint32_t instrument_id;
    uint8_t side;
    uint8_t action;
    uint8_t level_idx;
    uint8_t reserved;
};
static_assert(sizeof(MarketDeltaEvent) == kBlockSize * 1);
static_assert(std::is_trivially_copyable_v<MarketDeltaEvent>);
static_assert(std::is_standard_layout_v<MarketDeltaEvent>);
static_assert(offsetof(MarketDeltaEvent, header) == 0);
static_assert(offsetof(MarketDeltaEvent, order_ref) == 24);
static_assert(offsetof(MarketDeltaEvent, price_ticks) == 32);
static_assert(offsetof(MarketDeltaEvent, qty) == 40);
static_assert(offsetof(MarketDeltaEvent, exchange_ts_ns) == 48);
static_assert(offsetof(MarketDeltaEvent, instrument_id) == 56);
static_assert(offsetof(MarketDeltaEvent, side) == 60);
static_assert(offsetof(MarketDeltaEvent, action) == 61);
static_assert(offsetof(MarketDeltaEvent, level_idx) == 62);
static_assert(offsetof(MarketDeltaEvent, reserved) == 63);

struct OrderIntent {
    static constexpr EventType kEventType = EventType::ORDER_INTENT;
    static constexpr uint8_t kSlotCount = 1;
    static constexpr std::size_t kByteSize = kBlockSize * kSlotCount;

    EventHeader header;
    uint64_t client_order_id;
    uint64_t orig_client_order_id;
    int64_t price_ticks;
    int64_t qty;
    uint32_t instrument_id;
    uint8_t side;
    uint8_t action;
    uint8_t tif;
    uint8_t strategy_id;
};
static_assert(sizeof(OrderIntent) == kBlockSize * 1);
static_assert(std::is_trivially_copyable_v<OrderIntent>);
static_assert(std::is_standard_layout_v<OrderIntent>);
static_assert(offsetof(OrderIntent, header) == 0);
static_assert(offsetof(OrderIntent, client_order_id) == 24);
static_assert(offsetof(OrderIntent, orig_client_order_id) == 32);
static_assert(offsetof(OrderIntent, price_ticks) == 40);
static_assert(offsetof(OrderIntent, qty) == 48);
static_assert(offsetof(OrderIntent, instrument_id) == 56);
static_assert(offsetof(OrderIntent, side) == 60);
static_assert(offsetof(OrderIntent, action) == 61);
static_assert(offsetof(OrderIntent, tif) == 62);
static_assert(offsetof(OrderIntent, strategy_id) == 63);

struct ExecutionReport {
    static constexpr EventType kEventType = EventType::EXECUTION_REPORT;
    static constexpr uint8_t kSlotCount = 1;
    static constexpr std::size_t kByteSize = kBlockSize * kSlotCount;

    EventHeader header;
    uint64_t client_order_id;
    uint64_t exec_id;
    int64_t last_price_ticks;
    int32_t last_qty;
    int32_t leaves_qty;
    uint32_t instrument_id;
    uint8_t exec_type;
    uint8_t order_status;
    uint8_t side;
    uint8_t reject_reason;
};
static_assert(sizeof(ExecutionReport) == kBlockSize * 1);
static_assert(std::is_trivially_copyable_v<ExecutionReport>);
static_assert(std::is_standard_layout_v<ExecutionReport>);
static_assert(offsetof(ExecutionReport, header) == 0);
static_assert(offsetof(ExecutionReport, client_order_id) == 24);
static_assert(offsetof(ExecutionReport, exec_id) == 32);
static_assert(offsetof(ExecutionReport, last_price_ticks) == 40);
static_assert(offsetof(ExecutionReport, last_qty) == 48);
static_assert(offsetof(ExecutionReport, leaves_qty) == 52);
static_assert(offsetof(ExecutionReport, instrument_id) == 56);
static_assert(offsetof(ExecutionReport, exec_type) == 60);
static_assert(offsetof(ExecutionReport, order_status) == 61);
static_assert(offsetof(ExecutionReport, side) == 62);
static_assert(offsetof(ExecutionReport, reject_reason) == 63);

struct ControlCommand {
    static constexpr EventType kEventType = EventType::CONTROL_COMMAND;
    static constexpr uint8_t kSlotCount = 1;
    static constexpr std::size_t kByteSize = kBlockSize * kSlotCount;

    EventHeader header;
    uint64_t command_id;
    uint64_t param0;
    uint64_t param1;
    int64_t value_ticks;
    uint32_t target_id;
    uint16_t cmd_type;
    uint8_t scope;
    uint8_t reserved;
};
static_assert(sizeof(ControlCommand) == kBlockSize * 1);
static_assert(std::is_trivially_copyable_v<ControlCommand>);
static_assert(std::is_standard_layout_v<ControlCommand>);
static_assert(offsetof(ControlCommand, header) == 0);
static_assert(offsetof(ControlCommand, command_id) == 24);
static_assert(offsetof(ControlCommand, param0) == 32);
static_assert(offsetof(ControlCommand, param1) == 40);
static_assert(offsetof(ControlCommand, value_ticks) == 48);
static_assert(offsetof(ControlCommand, target_id) == 56);
static_assert(offsetof(ControlCommand, cmd_type) == 60);
static_assert(offsetof(ControlCommand, scope) == 62);
static_assert(offsetof(ControlCommand, reserved) == 63);

struct HwAuditEvent {
    static constexpr EventType kEventType = EventType::HW_AUDIT;
    static constexpr uint8_t kSlotCount = 1;
    static constexpr std::size_t kByteSize = kBlockSize * kSlotCount;

    EventHeader header;
    uint64_t hw_ts_ns;
    uint64_t trigger_rule_id;
    uint64_t client_order_id;
    int64_t price_ticks;
    int32_t qty;
    uint16_t instrument_id;
    uint8_t audit_code;
    uint8_t hw_flags;
};
static_assert(sizeof(HwAuditEvent) == kBlockSize * 1);
static_assert(std::is_trivially_copyable_v<HwAuditEvent>);
static_assert(std::is_standard_layout_v<HwAuditEvent>);
static_assert(offsetof(HwAuditEvent, header) == 0);
static_assert(offsetof(HwAuditEvent, hw_ts_ns) == 24);
static_assert(offsetof(HwAuditEvent, trigger_rule_id) == 32);
static_assert(offsetof(HwAuditEvent, client_order_id) == 40);
static_assert(offsetof(HwAuditEvent, price_ticks) == 48);
static_assert(offsetof(HwAuditEvent, qty) == 56);
static_assert(offsetof(HwAuditEvent, instrument_id) == 60);
static_assert(offsetof(HwAuditEvent, audit_code) == 62);
static_assert(offsetof(HwAuditEvent, hw_flags) == 63);

struct MarketBook5Snapshot {
    static constexpr EventType kEventType = EventType::MARKET_BOOK5_SNAPSHOT;
    static constexpr uint8_t kSlotCount = 4;
    static constexpr std::size_t kByteSize = kBlockSize * kSlotCount;

    EventHeader header;
    uint32_t instrument_id;
    uint8_t bid_levels;
    uint8_t ask_levels;
    uint8_t bid_valid_mask;
    uint8_t ask_valid_mask;
    uint64_t exchange_seq;
    uint64_t exchange_ts_ns;
    int64_t last_trade_price_ticks;
    int64_t last_trade_qty;
    int64_t total_volume;
    int64_t turnover_ticks;
    int64_t open_interest;
    uint64_t reserved;
    PriceQty bids[5];
    PriceQty asks[5];
};
static_assert(sizeof(MarketBook5Snapshot) == kBlockSize * 4);
static_assert(std::is_trivially_copyable_v<MarketBook5Snapshot>);
static_assert(std::is_standard_layout_v<MarketBook5Snapshot>);
static_assert(offsetof(MarketBook5Snapshot, header) == 0);
static_assert(offsetof(MarketBook5Snapshot, instrument_id) == 24);
static_assert(offsetof(MarketBook5Snapshot, bid_levels) == 28);
static_assert(offsetof(MarketBook5Snapshot, ask_levels) == 29);
static_assert(offsetof(MarketBook5Snapshot, bid_valid_mask) == 30);
static_assert(offsetof(MarketBook5Snapshot, ask_valid_mask) == 31);
static_assert(offsetof(MarketBook5Snapshot, exchange_seq) == 32);
static_assert(offsetof(MarketBook5Snapshot, exchange_ts_ns) == 40);
static_assert(offsetof(MarketBook5Snapshot, last_trade_price_ticks) == 48);
static_assert(offsetof(MarketBook5Snapshot, last_trade_qty) == 56);
static_assert(offsetof(MarketBook5Snapshot, total_volume) == 64);
static_assert(offsetof(MarketBook5Snapshot, turnover_ticks) == 72);
static_assert(offsetof(MarketBook5Snapshot, open_interest) == 80);
static_assert(offsetof(MarketBook5Snapshot, reserved) == 88);
static_assert(offsetof(MarketBook5Snapshot, bids) == 96);
static_assert(offsetof(MarketBook5Snapshot, asks) == 176);

struct alignas(64) RawSlotBlock {
    uint8_t bytes[kBlockSize];
};
static_assert(sizeof(RawSlotBlock) == kBlockSize);
static_assert(std::is_trivially_copyable_v<RawSlotBlock>);

struct PaddingEvent {
    static constexpr EventType kEventType = EventType::PADDING;
    static constexpr uint8_t kSlotCount = 1;
    EventHeader header;
    uint8_t pad[kBlockSize - sizeof(EventHeader)];
};
static_assert(sizeof(PaddingEvent) == kBlockSize);
static_assert(std::is_trivially_copyable_v<PaddingEvent>);
static_assert(offsetof(PaddingEvent, header) == 0);

template <typename EventT>
[[nodiscard]] inline constexpr EventHeader make_header(
    uint64_t seq, uint64_t ts_ns, uint16_t src_id = 0, uint16_t flags = FLAG_NONE) noexcept {
    return EventHeader{
        .seq = seq,
        .ts_ns = ts_ns,
        .type = static_cast<uint16_t>(EventT::kEventType),
        .flags = flags,
        .src_id = src_id,
        .schema_ver = kSchemaVersion,
        .slot_count = EventT::kSlotCount,
    };
}

}  // namespace llts::protocol
