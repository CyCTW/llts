#!/usr/bin/env python3
"""Verify C++ <-> Python canonical event binary interoperability & schema sync."""

from __future__ import annotations

from pathlib import Path
import struct
import subprocess
import sys
import tempfile

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "scripts" / "codegen"))

import llts_events as ev  # noqa: E402


def main() -> int:
    if len(sys.argv) < 2:
        print(f"Usage: {sys.argv[0]} <path_to_test_schema_interop_dump>", file=sys.stderr)
        return 1
    dumper_bin = Path(sys.argv[1])

    # 1. Verify committed generated bindings match YAML single source of truth.
    chk = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" / "codegen" / "gen_schema.py"), "--check"],
        check=False,
    )
    if chk.returncode != 0:
        print("[FAIL] Schema codegen --check failed!", file=sys.stderr)
        return 1

    # 2. Run C++ dumper and decode with Python generated codec.
    with tempfile.TemporaryDirectory() as tmpdir:
        bin_path = Path(tmpdir) / "canonical_events.bin"
        run = subprocess.run([str(dumper_bin), str(bin_path)], check=False)
        if run.returncode != 0:
            print(f"[FAIL] C++ dumper exited with {run.returncode}", file=sys.stderr)
            return 2
        raw = bin_path.read_bytes()

    cpp_hash = struct.unpack_from("<Q", raw, 0)[0]
    assert cpp_hash == ev.SCHEMA_HASH, (
        f"SCHEMA_HASH mismatch: C++=0x{cpp_hash:016X}, Py=0x{ev.SCHEMA_HASH:016X}"
    )

    stream = raw[8:]
    # 5 single-slot events (5*64=320) + 1 four-slot snapshot (256) = 576 bytes.
    assert len(stream) == 576, f"Unexpected stream length: {len(stream)}"

    events = ev.unpack_stream(stream)
    assert len(events) == 6, f"Expected 6 events, got {len(events)}"

    delta, intent, rpt, cmd, hw, snap = events

    assert isinstance(delta, ev.MarketDeltaEvent)
    assert delta.header.seq == 1
    assert delta.header.flags == (ev.EventFlags.FLAG_END_OF_PACKET | ev.EventFlags.FLAG_REPLAY)
    assert delta.order_ref == 0x1122334455667788
    assert delta.price_ticks == 1_234_500
    assert delta.qty == 250
    assert delta.side == ev.Side.BUY
    assert delta.action == ev.MarketDeltaAction.ADD

    assert isinstance(intent, ev.OrderIntent)
    assert intent.client_order_id == 900001
    assert intent.orig_client_order_id == 900000
    assert intent.price_ticks == 1_234_600
    assert intent.action == ev.OrderAction.REPLACE
    assert intent.tif == ev.TimeInForce.IOC
    assert intent.strategy_id == 5

    assert isinstance(rpt, ev.ExecutionReport)
    assert rpt.exec_id == 0xABCDEF0123456789
    assert rpt.last_qty == 4
    assert rpt.leaves_qty == 6
    assert rpt.exec_type == ev.ExecType.PARTIAL_FILL
    assert rpt.order_status == ev.OrderStatus.PARTIALLY_FILLED

    assert isinstance(cmd, ev.ControlCommand)
    assert cmd.command_id == 77
    assert cmd.value_ticks == -50_000
    assert cmd.cmd_type == ev.ControlCmdType.UPDATE_PARAM
    assert cmd.scope == ev.ControlScope.STRATEGY

    assert isinstance(hw, ev.HwAuditEvent)
    assert hw.trigger_rule_id == 0x0001000200030004
    assert hw.audit_code == ev.HwAuditCode.RULE_FIRED
    assert hw.hw_flags == 0x03

    assert isinstance(snap, ev.MarketBook5Snapshot)
    assert snap.header.slot_count == 4
    assert snap.header.flags == (ev.EventFlags.FLAG_END_OF_PACKET | ev.EventFlags.FLAG_STALE)
    assert snap.bid_levels == 5 and snap.ask_levels == 5
    assert snap.bid_valid_mask == 0x1F and snap.ask_valid_mask == 0x1F
    assert snap.exchange_seq == 888888
    assert snap.turnover_ticks == 617_250_000_000
    for i in range(5):
        assert snap.bids[i].price_ticks == 1_234_400 - i * 100
        assert snap.bids[i].qty == 100 * (i + 1)
        assert snap.asks[i].price_ticks == 1_234_600 + i * 100
        assert snap.asks[i].qty == 150 * (i + 1)

    # 3. Re-pack in Python and verify byte-for-byte identity with C++ binary output!
    repacked = b"".join(item.pack() for item in events)
    assert repacked == stream, "Python re-packed bytes differ from C++ binary stream!"

    print(
        f"[  OK  ] C++ <-> Python binary interop passed "
        f"(6 event types, 576B, SCHEMA_HASH=0x{ev.SCHEMA_HASH:016X})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
