"""AUTO-GENERATED FILE — DO NOT EDIT DIRECTLY.

Source: schema/canonical_events.yaml
Generator: scripts/codegen/gen_schema.py
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import IntEnum, IntFlag
import struct
from typing import Any

SCHEMA_VERSION: int = 1
BLOCK_SIZE: int = 64
SCHEMA_HASH: int = 0xDD8FB5DC034BDAFD

class EventType(IntEnum):
    NONE = 0
    PADDING = 1
    MARKET_DELTA = 10
    MARKET_BOOK5_SNAPSHOT = 11
    ORDER_INTENT = 20
    EXECUTION_REPORT = 21
    CONTROL_COMMAND = 30
    HW_AUDIT = 40


class EventFlags(IntFlag):
    FLAG_NONE = 0x0000
    FLAG_END_OF_PACKET = 0x0001
    FLAG_BATCH_CONT = 0x0002
    FLAG_REPLAY = 0x0004
    FLAG_STALE = 0x0008
    FLAG_PADDING = 0x0010


class Side(IntEnum):
    NONE = 0
    BUY = 1
    SELL = 2


class MarketDeltaAction(IntEnum):
    NONE = 0
    ADD = 1
    MODIFY = 2
    DELETE = 3
    TRADE = 4
    CLEAR = 5
    LEVEL_SET = 6


class OrderAction(IntEnum):
    NONE = 0
    NEW = 1
    CANCEL = 2
    REPLACE = 3


class TimeInForce(IntEnum):
    DAY = 0
    IOC = 1
    FOK = 2
    GTC = 3


class ExecType(IntEnum):
    NONE = 0
    NEW_ACK = 1
    PARTIAL_FILL = 2
    FILL = 3
    CANCELED = 4
    REJECTED = 5
    CANCEL_REJECTED = 6
    EXPIRED = 7
    REPLACED = 8


class OrderStatus(IntEnum):
    NONE = 0
    PENDING_NEW = 1
    WORKING = 2
    PARTIALLY_FILLED = 3
    PENDING_CANCEL = 4
    FILLED = 5
    CANCELED = 6
    REJECTED = 7
    UNKNOWN = 8
    PENDING_REPLACE = 9


class RejectReason(IntEnum):
    NONE = 0
    RISK_LIMIT = 1
    KILL_SWITCH = 2
    INVALID_PRICE = 3
    INVALID_QTY = 4
    UNKNOWN_ORDER = 5
    TRADING_LOCKED = 6
    DUPLICATE_ORDER = 7
    SELF_TRADE = 8
    THROTTLED = 9
    STRATEGY_FAULTED = 10
    FENCED = 11
    NO_ROUTE = 12
    INVALID_ACTION = 13


class ControlCmdType(IntEnum):
    NONE = 0
    ARM_TRADING = 1
    DISARM_TRADING = 2
    KILL_SWITCH = 3
    UPDATE_PARAM = 4
    LOCK_NEW_ORDERS = 5
    CANCEL_ALL = 6
    RELOAD_CONFIG = 7
    STRATEGY_FAULTED = 8
    MASS_CANCEL_STRATEGY = 9
    RECONCILE_REQUEST = 10
    CORE_FAILOVER = 11


class ControlScope(IntEnum):
    GLOBAL = 0
    STRATEGY = 1
    INSTRUMENT = 2
    GATEWAY = 3


class HwAuditCode(IntEnum):
    NONE = 0
    RULE_FIRED = 1
    RISK_BLOCKED = 2
    WATCHDOG_TRIP = 3
    BANK_COMMIT = 4
    KILL_ASSERTED = 5


@dataclass(slots=True)
class EventHeader:
    _STRUCT = struct.Struct("<QQHHHBB")
    BYTE_SIZE = 24
    seq: int = 0
    ts_ns: int = 0
    type: int = 0
    flags: int = 0
    src_id: int = 0
    schema_ver: int = 0
    slot_count: int = 0

    def to_tuple(self) -> tuple[int, ...]:
        return (self.seq, self.ts_ns, self.type, self.flags, self.src_id, self.schema_ver, self.slot_count,)

    def pack(self) -> bytes:
        return self._STRUCT.pack(*self.to_tuple())

    @classmethod
    def from_tuple(cls, vals: tuple[int, ...]) -> EventHeader:
        return cls(*vals)

    @classmethod
    def unpack(cls, data: bytes | memoryview, offset: int = 0) -> EventHeader:
        return cls(*cls._STRUCT.unpack_from(data, offset))


@dataclass(slots=True)
class PriceQty:
    _STRUCT = struct.Struct("<qq")
    BYTE_SIZE = 16
    price_ticks: int = 0
    qty: int = 0

    def to_tuple(self) -> tuple[int, ...]:
        return (self.price_ticks, self.qty,)

    def pack(self) -> bytes:
        return self._STRUCT.pack(*self.to_tuple())

    @classmethod
    def from_tuple(cls, vals: tuple[int, ...]) -> PriceQty:
        return cls(*vals)

    @classmethod
    def unpack(cls, data: bytes | memoryview, offset: int = 0) -> PriceQty:
        return cls(*cls._STRUCT.unpack_from(data, offset))


@dataclass(slots=True)
class MarketDeltaEvent:
    _STRUCT = struct.Struct("<QQHHHBBQqqQIBBBB")
    EVENT_TYPE = EventType.MARKET_DELTA
    SLOT_COUNT = 1
    BYTE_SIZE = 64
    header: EventHeader = field(default_factory=EventHeader)
    order_ref: int = 0
    price_ticks: int = 0
    qty: int = 0
    exchange_ts_ns: int = 0
    instrument_id: int = 0
    side: int = 0
    action: int = 0
    level_idx: int = 0
    reserved: int = 0

    def pack(self) -> bytes:
        flat: list[int] = []
        flat.extend(self.header.to_tuple())
        flat.append(self.order_ref)
        flat.append(self.price_ticks)
        flat.append(self.qty)
        flat.append(self.exchange_ts_ns)
        flat.append(self.instrument_id)
        flat.append(self.side)
        flat.append(self.action)
        flat.append(self.level_idx)
        flat.append(self.reserved)
        return self._STRUCT.pack(*flat)

    @classmethod
    def unpack(cls, data: bytes | memoryview, offset: int = 0) -> MarketDeltaEvent:
        raw = cls._STRUCT.unpack_from(data, offset)
        idx = 0
        header_val = EventHeader.from_tuple(raw[idx:idx + 7])
        idx += 7
        order_ref_val = raw[idx]
        idx += 1
        price_ticks_val = raw[idx]
        idx += 1
        qty_val = raw[idx]
        idx += 1
        exchange_ts_ns_val = raw[idx]
        idx += 1
        instrument_id_val = raw[idx]
        idx += 1
        side_val = raw[idx]
        idx += 1
        action_val = raw[idx]
        idx += 1
        level_idx_val = raw[idx]
        idx += 1
        reserved_val = raw[idx]
        idx += 1
        return cls(header=header_val, order_ref=order_ref_val, price_ticks=price_ticks_val, qty=qty_val, exchange_ts_ns=exchange_ts_ns_val, instrument_id=instrument_id_val, side=side_val, action=action_val, level_idx=level_idx_val, reserved=reserved_val)


@dataclass(slots=True)
class OrderIntent:
    _STRUCT = struct.Struct("<QQHHHBBQQqqIBBBB")
    EVENT_TYPE = EventType.ORDER_INTENT
    SLOT_COUNT = 1
    BYTE_SIZE = 64
    header: EventHeader = field(default_factory=EventHeader)
    client_order_id: int = 0
    orig_client_order_id: int = 0
    price_ticks: int = 0
    qty: int = 0
    instrument_id: int = 0
    side: int = 0
    action: int = 0
    tif: int = 0
    strategy_id: int = 0

    def pack(self) -> bytes:
        flat: list[int] = []
        flat.extend(self.header.to_tuple())
        flat.append(self.client_order_id)
        flat.append(self.orig_client_order_id)
        flat.append(self.price_ticks)
        flat.append(self.qty)
        flat.append(self.instrument_id)
        flat.append(self.side)
        flat.append(self.action)
        flat.append(self.tif)
        flat.append(self.strategy_id)
        return self._STRUCT.pack(*flat)

    @classmethod
    def unpack(cls, data: bytes | memoryview, offset: int = 0) -> OrderIntent:
        raw = cls._STRUCT.unpack_from(data, offset)
        idx = 0
        header_val = EventHeader.from_tuple(raw[idx:idx + 7])
        idx += 7
        client_order_id_val = raw[idx]
        idx += 1
        orig_client_order_id_val = raw[idx]
        idx += 1
        price_ticks_val = raw[idx]
        idx += 1
        qty_val = raw[idx]
        idx += 1
        instrument_id_val = raw[idx]
        idx += 1
        side_val = raw[idx]
        idx += 1
        action_val = raw[idx]
        idx += 1
        tif_val = raw[idx]
        idx += 1
        strategy_id_val = raw[idx]
        idx += 1
        return cls(header=header_val, client_order_id=client_order_id_val, orig_client_order_id=orig_client_order_id_val, price_ticks=price_ticks_val, qty=qty_val, instrument_id=instrument_id_val, side=side_val, action=action_val, tif=tif_val, strategy_id=strategy_id_val)


@dataclass(slots=True)
class ExecutionReport:
    _STRUCT = struct.Struct("<QQHHHBBQQqiiIBBBB")
    EVENT_TYPE = EventType.EXECUTION_REPORT
    SLOT_COUNT = 1
    BYTE_SIZE = 64
    header: EventHeader = field(default_factory=EventHeader)
    client_order_id: int = 0
    exec_id: int = 0
    last_price_ticks: int = 0
    last_qty: int = 0
    leaves_qty: int = 0
    instrument_id: int = 0
    exec_type: int = 0
    order_status: int = 0
    side: int = 0
    reject_reason: int = 0

    def pack(self) -> bytes:
        flat: list[int] = []
        flat.extend(self.header.to_tuple())
        flat.append(self.client_order_id)
        flat.append(self.exec_id)
        flat.append(self.last_price_ticks)
        flat.append(self.last_qty)
        flat.append(self.leaves_qty)
        flat.append(self.instrument_id)
        flat.append(self.exec_type)
        flat.append(self.order_status)
        flat.append(self.side)
        flat.append(self.reject_reason)
        return self._STRUCT.pack(*flat)

    @classmethod
    def unpack(cls, data: bytes | memoryview, offset: int = 0) -> ExecutionReport:
        raw = cls._STRUCT.unpack_from(data, offset)
        idx = 0
        header_val = EventHeader.from_tuple(raw[idx:idx + 7])
        idx += 7
        client_order_id_val = raw[idx]
        idx += 1
        exec_id_val = raw[idx]
        idx += 1
        last_price_ticks_val = raw[idx]
        idx += 1
        last_qty_val = raw[idx]
        idx += 1
        leaves_qty_val = raw[idx]
        idx += 1
        instrument_id_val = raw[idx]
        idx += 1
        exec_type_val = raw[idx]
        idx += 1
        order_status_val = raw[idx]
        idx += 1
        side_val = raw[idx]
        idx += 1
        reject_reason_val = raw[idx]
        idx += 1
        return cls(header=header_val, client_order_id=client_order_id_val, exec_id=exec_id_val, last_price_ticks=last_price_ticks_val, last_qty=last_qty_val, leaves_qty=leaves_qty_val, instrument_id=instrument_id_val, exec_type=exec_type_val, order_status=order_status_val, side=side_val, reject_reason=reject_reason_val)


@dataclass(slots=True)
class ControlCommand:
    _STRUCT = struct.Struct("<QQHHHBBQQQqIHBB")
    EVENT_TYPE = EventType.CONTROL_COMMAND
    SLOT_COUNT = 1
    BYTE_SIZE = 64
    header: EventHeader = field(default_factory=EventHeader)
    command_id: int = 0
    param0: int = 0
    param1: int = 0
    value_ticks: int = 0
    target_id: int = 0
    cmd_type: int = 0
    scope: int = 0
    reserved: int = 0

    def pack(self) -> bytes:
        flat: list[int] = []
        flat.extend(self.header.to_tuple())
        flat.append(self.command_id)
        flat.append(self.param0)
        flat.append(self.param1)
        flat.append(self.value_ticks)
        flat.append(self.target_id)
        flat.append(self.cmd_type)
        flat.append(self.scope)
        flat.append(self.reserved)
        return self._STRUCT.pack(*flat)

    @classmethod
    def unpack(cls, data: bytes | memoryview, offset: int = 0) -> ControlCommand:
        raw = cls._STRUCT.unpack_from(data, offset)
        idx = 0
        header_val = EventHeader.from_tuple(raw[idx:idx + 7])
        idx += 7
        command_id_val = raw[idx]
        idx += 1
        param0_val = raw[idx]
        idx += 1
        param1_val = raw[idx]
        idx += 1
        value_ticks_val = raw[idx]
        idx += 1
        target_id_val = raw[idx]
        idx += 1
        cmd_type_val = raw[idx]
        idx += 1
        scope_val = raw[idx]
        idx += 1
        reserved_val = raw[idx]
        idx += 1
        return cls(header=header_val, command_id=command_id_val, param0=param0_val, param1=param1_val, value_ticks=value_ticks_val, target_id=target_id_val, cmd_type=cmd_type_val, scope=scope_val, reserved=reserved_val)


@dataclass(slots=True)
class HwAuditEvent:
    _STRUCT = struct.Struct("<QQHHHBBQQQqiHBB")
    EVENT_TYPE = EventType.HW_AUDIT
    SLOT_COUNT = 1
    BYTE_SIZE = 64
    header: EventHeader = field(default_factory=EventHeader)
    hw_ts_ns: int = 0
    trigger_rule_id: int = 0
    client_order_id: int = 0
    price_ticks: int = 0
    qty: int = 0
    instrument_id: int = 0
    audit_code: int = 0
    hw_flags: int = 0

    def pack(self) -> bytes:
        flat: list[int] = []
        flat.extend(self.header.to_tuple())
        flat.append(self.hw_ts_ns)
        flat.append(self.trigger_rule_id)
        flat.append(self.client_order_id)
        flat.append(self.price_ticks)
        flat.append(self.qty)
        flat.append(self.instrument_id)
        flat.append(self.audit_code)
        flat.append(self.hw_flags)
        return self._STRUCT.pack(*flat)

    @classmethod
    def unpack(cls, data: bytes | memoryview, offset: int = 0) -> HwAuditEvent:
        raw = cls._STRUCT.unpack_from(data, offset)
        idx = 0
        header_val = EventHeader.from_tuple(raw[idx:idx + 7])
        idx += 7
        hw_ts_ns_val = raw[idx]
        idx += 1
        trigger_rule_id_val = raw[idx]
        idx += 1
        client_order_id_val = raw[idx]
        idx += 1
        price_ticks_val = raw[idx]
        idx += 1
        qty_val = raw[idx]
        idx += 1
        instrument_id_val = raw[idx]
        idx += 1
        audit_code_val = raw[idx]
        idx += 1
        hw_flags_val = raw[idx]
        idx += 1
        return cls(header=header_val, hw_ts_ns=hw_ts_ns_val, trigger_rule_id=trigger_rule_id_val, client_order_id=client_order_id_val, price_ticks=price_ticks_val, qty=qty_val, instrument_id=instrument_id_val, audit_code=audit_code_val, hw_flags=hw_flags_val)


@dataclass(slots=True)
class MarketBook5Snapshot:
    _STRUCT = struct.Struct("<QQHHHBBIBBBBQQqqqqqQqqqqqqqqqqqqqqqqqqqq")
    EVENT_TYPE = EventType.MARKET_BOOK5_SNAPSHOT
    SLOT_COUNT = 4
    BYTE_SIZE = 256
    header: EventHeader = field(default_factory=EventHeader)
    instrument_id: int = 0
    bid_levels: int = 0
    ask_levels: int = 0
    bid_valid_mask: int = 0
    ask_valid_mask: int = 0
    exchange_seq: int = 0
    exchange_ts_ns: int = 0
    last_trade_price_ticks: int = 0
    last_trade_qty: int = 0
    total_volume: int = 0
    turnover_ticks: int = 0
    open_interest: int = 0
    reserved: int = 0
    bids: list[PriceQty] = field(default_factory=lambda: [PriceQty() for _ in range(5)])
    asks: list[PriceQty] = field(default_factory=lambda: [PriceQty() for _ in range(5)])

    def pack(self) -> bytes:
        flat: list[int] = []
        flat.extend(self.header.to_tuple())
        flat.append(self.instrument_id)
        flat.append(self.bid_levels)
        flat.append(self.ask_levels)
        flat.append(self.bid_valid_mask)
        flat.append(self.ask_valid_mask)
        flat.append(self.exchange_seq)
        flat.append(self.exchange_ts_ns)
        flat.append(self.last_trade_price_ticks)
        flat.append(self.last_trade_qty)
        flat.append(self.total_volume)
        flat.append(self.turnover_ticks)
        flat.append(self.open_interest)
        flat.append(self.reserved)
        if len(self.bids) != 5:
            raise ValueError("MarketBook5Snapshot.bids must have length 5")
        for item in self.bids:
            flat.extend(item.to_tuple())
        if len(self.asks) != 5:
            raise ValueError("MarketBook5Snapshot.asks must have length 5")
        for item in self.asks:
            flat.extend(item.to_tuple())
        return self._STRUCT.pack(*flat)

    @classmethod
    def unpack(cls, data: bytes | memoryview, offset: int = 0) -> MarketBook5Snapshot:
        raw = cls._STRUCT.unpack_from(data, offset)
        idx = 0
        header_val = EventHeader.from_tuple(raw[idx:idx + 7])
        idx += 7
        instrument_id_val = raw[idx]
        idx += 1
        bid_levels_val = raw[idx]
        idx += 1
        ask_levels_val = raw[idx]
        idx += 1
        bid_valid_mask_val = raw[idx]
        idx += 1
        ask_valid_mask_val = raw[idx]
        idx += 1
        exchange_seq_val = raw[idx]
        idx += 1
        exchange_ts_ns_val = raw[idx]
        idx += 1
        last_trade_price_ticks_val = raw[idx]
        idx += 1
        last_trade_qty_val = raw[idx]
        idx += 1
        total_volume_val = raw[idx]
        idx += 1
        turnover_ticks_val = raw[idx]
        idx += 1
        open_interest_val = raw[idx]
        idx += 1
        reserved_val = raw[idx]
        idx += 1
        bids_items: list[PriceQty] = []
        for _ in range(5):
            bids_items.append(PriceQty.from_tuple(raw[idx:idx + 2]))
            idx += 2
        asks_items: list[PriceQty] = []
        for _ in range(5):
            asks_items.append(PriceQty.from_tuple(raw[idx:idx + 2]))
            idx += 2
        return cls(header=header_val, instrument_id=instrument_id_val, bid_levels=bid_levels_val, ask_levels=ask_levels_val, bid_valid_mask=bid_valid_mask_val, ask_valid_mask=ask_valid_mask_val, exchange_seq=exchange_seq_val, exchange_ts_ns=exchange_ts_ns_val, last_trade_price_ticks=last_trade_price_ticks_val, last_trade_qty=last_trade_qty_val, total_volume=total_volume_val, turnover_ticks=turnover_ticks_val, open_interest=open_interest_val, reserved=reserved_val, bids=bids_items, asks=asks_items)


MESSAGE_TYPES: dict[EventType, type[Any]] = {
    EventType.MARKET_DELTA: MarketDeltaEvent,
    EventType.ORDER_INTENT: OrderIntent,
    EventType.EXECUTION_REPORT: ExecutionReport,
    EventType.CONTROL_COMMAND: ControlCommand,
    EventType.HW_AUDIT: HwAuditEvent,
    EventType.MARKET_BOOK5_SNAPSHOT: MarketBook5Snapshot,
}


def unpack_event(data: bytes | memoryview, offset: int = 0) -> tuple[Any, int]:
    """Unpack one canonical event from buffer; returns (event, bytes_consumed)."""
    hdr = EventHeader.unpack(data, offset)
    if hdr.schema_ver != SCHEMA_VERSION:
        raise ValueError(f"Schema version mismatch: got {hdr.schema_ver}, expected {SCHEMA_VERSION}")
    evt_type = EventType(hdr.type)
    if evt_type == EventType.PADDING:
        return hdr, hdr.slot_count * BLOCK_SIZE
    cls = MESSAGE_TYPES.get(evt_type)
    if cls is None:
        raise ValueError(f"Unknown EventType: {hdr.type}")
    if hdr.slot_count != cls.SLOT_COUNT:
        raise ValueError(f"Slot count mismatch for {cls.__name__}: got {hdr.slot_count}, expected {cls.SLOT_COUNT}")
    return cls.unpack(data, offset), cls.BYTE_SIZE


def unpack_stream(data: bytes | memoryview) -> list[Any]:
    """Decode a contiguous stream of canonical events."""
    events: list[Any] = []
    offset = 0
    total = len(data)
    while offset < total:
        evt, consumed = unpack_event(data, offset)
        events.append(evt)
        offset += consumed
    return events
