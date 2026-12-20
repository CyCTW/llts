#!/usr/bin/env python3
"""LLTS Canonical Event Schema Code Generator (Python stdlib only).

Reads schema/canonical_events.yaml and generates:
  1. include/llts/protocol/canonical_events.hpp
  2. scripts/codegen/llts_events.py
  3. include/llts/hal/hal_constants.hpp   (Phase 5 HAL contract constants)
  4. rtl/llts_pkg.sv                      (Phase 5 SystemVerilog package)

Usage:
  python3 scripts/codegen/gen_schema.py           # regenerate files
  python3 scripts/codegen/gen_schema.py --check   # verify files are up-to-date
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path
import sys
from typing import Any

PRIMITIVE_TYPES: dict[str, tuple[int, int, str]] = {
    # type_name: (size_bytes, align_bytes, python_struct_fmt)
    "uint8_t": (1, 1, "B"),
    "int8_t": (1, 1, "b"),
    "uint16_t": (2, 2, "H"),
    "int16_t": (2, 2, "h"),
    "uint32_t": (4, 4, "I"),
    "int32_t": (4, 4, "i"),
    "uint64_t": (8, 8, "Q"),
    "int64_t": (8, 8, "q"),
}


def parse_scalar(raw: str) -> Any:
    val = raw.strip()
    if (val.startswith('"') and val.endswith('"')) or (
        val.startswith("'") and val.endswith("'")
    ):
        return val[1:-1]
    low = val.lower()
    if low == "true":
        return True
    if low == "false":
        return False
    if low in ("null", "~"):
        return None
    if low.startswith("0x"):
        return int(val, 16)
    try:
        return int(val, 10)
    except ValueError:
        return val


def parse_simple_yaml(text: str) -> Any:
    """Minimal indentation-based YAML parser (stdlib only) for schema files."""
    tokens: list[tuple[int, str]] = []
    for raw_line in text.splitlines():
        # Strip comments outside quotes
        line = raw_line.split("#", 1)[0].rstrip()
        if not line.strip():
            continue
        indent = len(line) - len(line.lstrip(" "))
        tokens.append((indent, line.strip()))

    def parse_block(idx: int, min_indent: int) -> tuple[Any, int]:
        if idx >= len(tokens):
            return {}, idx
        indent, content = tokens[idx]
        if content.startswith("- "):
            return parse_list(idx, indent)
        return parse_map(idx, indent)

    def parse_list(idx: int, list_indent: int) -> tuple[list[Any], int]:
        items: list[Any] = []
        while idx < len(tokens):
            indent, content = tokens[idx]
            if indent < list_indent or not content.startswith("- "):
                break
            if indent > list_indent:
                raise ValueError(f"Unexpected indent in list at token: {content}")
            rest = content[2:].strip()
            idx += 1
            if ":" in rest:
                key, val_part = rest.split(":", 1)
                item_map: dict[str, Any] = {}
                key = key.strip()
                val_part = val_part.strip()
                if val_part:
                    item_map[key] = parse_scalar(val_part)
                else:
                    nested, idx = parse_block(idx, list_indent + 2)
                    item_map[key] = nested
                # Read remaining keys belonging to this list item map
                while idx < len(tokens) and tokens[idx][0] > list_indent:
                    sub_indent, sub_content = tokens[idx]
                    if sub_content.startswith("- "):
                        break
                    sk, sv = sub_content.split(":", 1)
                    sk = sk.strip()
                    sv = sv.strip()
                    idx += 1
                    if sv:
                        item_map[sk] = parse_scalar(sv)
                    else:
                        nested, idx = parse_block(idx, sub_indent + 1)
                        item_map[sk] = nested
                items.append(item_map)
            elif rest:
                items.append(parse_scalar(rest))
            else:
                nested, idx = parse_block(idx, list_indent + 2)
                items.append(nested)
        return items, idx

    def parse_map(idx: int, map_indent: int) -> tuple[dict[str, Any], int]:
        mapping: dict[str, Any] = {}
        while idx < len(tokens):
            indent, content = tokens[idx]
            if indent < map_indent or content.startswith("- "):
                break
            if indent > map_indent:
                raise ValueError(f"Unexpected indent in map at token: {content}")
            key, val_part = content.split(":", 1)
            key = key.strip()
            val_part = val_part.strip()
            idx += 1
            if val_part:
                mapping[key] = parse_scalar(val_part)
            else:
                nested, idx = parse_block(idx, map_indent + 1)
                mapping[key] = nested
        return mapping, idx

    result, _ = parse_block(0, 0)
    return result


def compute_layouts(schema: dict[str, Any]) -> tuple[dict[str, dict[str, Any]], int]:
    """Validate alignments, compute exact byte offsets, and calculate SCHEMA_HASH."""
    block_size = int(schema["block_size"])
    substruct_layouts: dict[str, dict[str, Any]] = {}

    def layout_struct(spec: dict[str, Any], expected_size: int) -> dict[str, Any]:
        offset = 0
        max_align = 1
        laid_out_fields: list[dict[str, Any]] = []
        for field in spec["fields"]:
            fname = field["name"]
            ftype = field["type"]
            count = int(field.get("count", 1))
            if ftype in PRIMITIVE_TYPES:
                elem_size, elem_align, py_fmt = PRIMITIVE_TYPES[ftype]
                is_substruct = False
            elif ftype in substruct_layouts:
                sub = substruct_layouts[ftype]
                elem_size = sub["size"]
                elem_align = sub["align"]
                py_fmt = sub["py_fmt"]
                is_substruct = True
            else:
                raise ValueError(f"Unknown field type '{ftype}' in {spec['name']}.{fname}")

            if offset % elem_align != 0:
                raise ValueError(
                    f"Implicit padding detected before {spec['name']}.{fname} "
                    f"(offset={offset}, align={elem_align}). Add explicit padding/reorder fields."
                )
            total_size = elem_size * count
            laid_out_fields.append(
                {
                    "name": fname,
                    "type": ftype,
                    "count": count,
                    "offset": offset,
                    "size": total_size,
                    "elem_size": elem_size,
                    "align": elem_align,
                    "py_fmt": py_fmt,
                    "is_substruct": is_substruct,
                }
            )
            offset += total_size
            max_align = max(max_align, elem_align)

        if offset % max_align != 0:
            raise ValueError(
                f"Tail padding detected in {spec['name']} (offset={offset}, align={max_align})."
            )
        if offset != expected_size:
            raise ValueError(
                f"Size mismatch for {spec['name']}: computed {offset} bytes, expected {expected_size} bytes."
            )

        flat_py_fmt = "".join(f["py_fmt"] * f["count"] for f in laid_out_fields)
        return {
            "name": spec["name"],
            "size": offset,
            "align": max_align,
            "fields": laid_out_fields,
            "py_fmt": flat_py_fmt,
        }

    for sub in schema["substructs"]:
        substruct_layouts[sub["name"]] = layout_struct(sub, int(sub["size"]))

    message_layouts: dict[str, dict[str, Any]] = {}
    for msg in schema["messages"]:
        slot_count = int(msg["slot_count"])
        expected_size = slot_count * block_size
        layout = layout_struct(msg, expected_size)
        layout["slot_count"] = slot_count
        layout["event_type"] = msg["event_type"]
        message_layouts[msg["name"]] = layout

    canonical_digest_obj = {
        "schema_version": schema["schema_version"],
        "block_size": block_size,
        "endian": schema["endian"],
        "enums": schema["enums"],
        "substructs": substruct_layouts,
        "messages": message_layouts,
    }
    digest = hashlib.sha256(
        json.dumps(canonical_digest_obj, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).digest()
    schema_hash = int.from_bytes(digest[:8], "little")
    return {"substructs": substruct_layouts, "messages": message_layouts}, schema_hash


def generate_cpp(schema: dict[str, Any], layouts: dict[str, Any], schema_hash: int) -> str:
    lines: list[str] = []
    lines.append("#pragma once")
    lines.append("")
    lines.append("// AUTO-GENERATED FILE — DO NOT EDIT DIRECTLY.")
    lines.append("// Source: schema/canonical_events.yaml")
    lines.append("// Generator: scripts/codegen/gen_schema.py")
    lines.append("")
    lines.append("#include <cstddef>")
    lines.append("#include <cstdint>")
    lines.append("#include <type_traits>")
    lines.append("")
    lines.append("namespace llts::protocol {")
    lines.append("")
    lines.append(f"inline constexpr uint8_t kSchemaVersion = {int(schema['schema_version'])};")
    lines.append(f"inline constexpr std::size_t kBlockSize = {int(schema['block_size'])};")
    lines.append(f"inline constexpr std::size_t kMaxSpanSlots = 4;")
    lines.append(f"inline constexpr uint64_t kSchemaHash = 0x{schema_hash:016X}ULL;")
    lines.append("")

    # Enums
    for enum in schema["enums"]:
        ename = enum["name"]
        underlying = enum["underlying"]
        is_bitmask = bool(enum.get("bitmask", False))
        if is_bitmask:
            lines.append(f"enum {ename} : {underlying} {{")
        else:
            lines.append(f"enum class {ename} : {underlying} {{")
        for v in enum["values"]:
            val_int = int(v["value"])
            if is_bitmask:
                lines.append(f"    {v['name']} = 0x{val_int:04X},")
            else:
                lines.append(f"    {v['name']} = {val_int},")
        lines.append("};")
        lines.append("")

    # Substructs
    for sub in schema["substructs"]:
        layout = layouts["substructs"][sub["name"]]
        lines.append(f"struct {layout['name']} {{")
        for f in layout["fields"]:
            if f["count"] > 1:
                lines.append(f"    {f['type']} {f['name']}[{f['count']}];")
            else:
                lines.append(f"    {f['type']} {f['name']};")
        lines.append("};")
        lines.append(f"static_assert(sizeof({layout['name']}) == {layout['size']});")
        lines.append(f"static_assert(std::is_trivially_copyable_v<{layout['name']}>);")
        lines.append(f"static_assert(std::is_standard_layout_v<{layout['name']}>);")
        for f in layout["fields"]:
            lines.append(
                f"static_assert(offsetof({layout['name']}, {f['name']}) == {f['offset']});"
            )
        lines.append("")

    # Messages
    for msg in schema["messages"]:
        layout = layouts["messages"][msg["name"]]
        sname = layout["name"]
        slot_count = layout["slot_count"]
        lines.append(f"struct {sname} {{")
        lines.append(f"    static constexpr EventType kEventType = EventType::{layout['event_type']};")
        lines.append(f"    static constexpr uint8_t kSlotCount = {slot_count};")
        lines.append(f"    static constexpr std::size_t kByteSize = kBlockSize * kSlotCount;")
        lines.append("")
        for f in layout["fields"]:
            if f["count"] > 1:
                lines.append(f"    {f['type']} {f['name']}[{f['count']}];")
            else:
                lines.append(f"    {f['type']} {f['name']};")
        lines.append("};")
        lines.append(f"static_assert(sizeof({sname}) == kBlockSize * {slot_count});")
        lines.append(f"static_assert(std::is_trivially_copyable_v<{sname}>);")
        lines.append(f"static_assert(std::is_standard_layout_v<{sname}>);")
        for f in layout["fields"]:
            lines.append(f"static_assert(offsetof({sname}, {f['name']}) == {f['offset']});")
        lines.append("")

    # Raw 64-byte slot block & padding frame helper
    lines.append("struct alignas(64) RawSlotBlock {")
    lines.append("    uint8_t bytes[kBlockSize];")
    lines.append("};")
    lines.append("static_assert(sizeof(RawSlotBlock) == kBlockSize);")
    lines.append("static_assert(std::is_trivially_copyable_v<RawSlotBlock>);")
    lines.append("")
    lines.append("struct PaddingEvent {")
    lines.append("    static constexpr EventType kEventType = EventType::PADDING;")
    lines.append("    static constexpr uint8_t kSlotCount = 1;")
    lines.append("    EventHeader header;")
    lines.append("    uint8_t pad[kBlockSize - sizeof(EventHeader)];")
    lines.append("};")
    lines.append("static_assert(sizeof(PaddingEvent) == kBlockSize);")
    lines.append("static_assert(std::is_trivially_copyable_v<PaddingEvent>);")
    lines.append("static_assert(offsetof(PaddingEvent, header) == 0);")
    lines.append("")
    lines.append("template <typename EventT>")
    lines.append("[[nodiscard]] inline constexpr EventHeader make_header(")
    lines.append("    uint64_t seq, uint64_t ts_ns, uint16_t src_id = 0, uint16_t flags = FLAG_NONE) noexcept {")
    lines.append("    return EventHeader{")
    lines.append("        .seq = seq,")
    lines.append("        .ts_ns = ts_ns,")
    lines.append("        .type = static_cast<uint16_t>(EventT::kEventType),")
    lines.append("        .flags = flags,")
    lines.append("        .src_id = src_id,")
    lines.append("        .schema_ver = kSchemaVersion,")
    lines.append("        .slot_count = EventT::kSlotCount,")
    lines.append("    };")
    lines.append("}")
    lines.append("")
    lines.append("}  // namespace llts::protocol")
    lines.append("")
    return "\n".join(lines)


def generate_python(schema: dict[str, Any], layouts: dict[str, Any], schema_hash: int) -> str:
    lines: list[str] = []
    lines.append('"""AUTO-GENERATED FILE — DO NOT EDIT DIRECTLY.')
    lines.append("")
    lines.append("Source: schema/canonical_events.yaml")
    lines.append("Generator: scripts/codegen/gen_schema.py")
    lines.append('"""')
    lines.append("")
    lines.append("from __future__ import annotations")
    lines.append("")
    lines.append("from dataclasses import dataclass, field")
    lines.append("from enum import IntEnum, IntFlag")
    lines.append("import struct")
    lines.append("from typing import Any")
    lines.append("")
    lines.append(f"SCHEMA_VERSION: int = {int(schema['schema_version'])}")
    lines.append(f"BLOCK_SIZE: int = {int(schema['block_size'])}")
    lines.append(f"SCHEMA_HASH: int = 0x{schema_hash:016X}")
    lines.append("")

    # Enums
    for enum in schema["enums"]:
        ename = enum["name"]
        base = "IntFlag" if enum.get("bitmask", False) else "IntEnum"
        lines.append(f"class {ename}({base}):")
        for v in enum["values"]:
            val_int = int(v["value"])
            if base == "IntFlag":
                lines.append(f"    {v['name']} = 0x{val_int:04X}")
            else:
                lines.append(f"    {v['name']} = {val_int}")
        lines.append("")
        lines.append("")

    # Substructs
    for sub in schema["substructs"]:
        layout = layouts["substructs"][sub["name"]]
        sname = layout["name"]
        fmt = "<" + layout["py_fmt"]
        lines.append("@dataclass(slots=True)")
        lines.append(f"class {sname}:")
        lines.append(f'    _STRUCT = struct.Struct("{fmt}")')
        lines.append(f"    BYTE_SIZE = {layout['size']}")
        for f in layout["fields"]:
            lines.append(f"    {f['name']}: int = 0")
        lines.append("")
        lines.append("    def to_tuple(self) -> tuple[int, ...]:")
        field_exprs = ", ".join(f"self.{f['name']}" for f in layout["fields"])
        lines.append(f"        return ({field_exprs},)")
        lines.append("")
        lines.append("    def pack(self) -> bytes:")
        lines.append("        return self._STRUCT.pack(*self.to_tuple())")
        lines.append("")
        lines.append("    @classmethod")
        lines.append(f"    def from_tuple(cls, vals: tuple[int, ...]) -> {sname}:")
        lines.append("        return cls(*vals)")
        lines.append("")
        lines.append("    @classmethod")
        lines.append(f"    def unpack(cls, data: bytes | memoryview, offset: int = 0) -> {sname}:")
        lines.append("        return cls(*cls._STRUCT.unpack_from(data, offset))")
        lines.append("")
        lines.append("")

    # Messages
    for msg in schema["messages"]:
        layout = layouts["messages"][msg["name"]]
        sname = layout["name"]
        fmt = "<" + layout["py_fmt"]
        lines.append("@dataclass(slots=True)")
        lines.append(f"class {sname}:")
        lines.append(f'    _STRUCT = struct.Struct("{fmt}")')
        lines.append(f"    EVENT_TYPE = EventType.{layout['event_type']}")
        lines.append(f"    SLOT_COUNT = {layout['slot_count']}")
        lines.append(f"    BYTE_SIZE = {layout['size']}")
        for f in layout["fields"]:
            if f["is_substruct"]:
                if f["count"] > 1:
                    lines.append(
                        f"    {f['name']}: list[{f['type']}] = field("
                        f"default_factory=lambda: [{f['type']}() for _ in range({f['count']})])"
                    )
                else:
                    lines.append(f"    {f['name']}: {f['type']} = field(default_factory={f['type']})")
            else:
                if f["count"] > 1:
                    lines.append(
                        f"    {f['name']}: list[int] = field(default_factory=lambda: [0] * {f['count']})"
                    )
                else:
                    lines.append(f"    {f['name']}: int = 0")
        lines.append("")
        lines.append("    def pack(self) -> bytes:")
        lines.append("        flat: list[int] = []")
        for f in layout["fields"]:
            if f["is_substruct"]:
                if f["count"] > 1:
                    lines.append(f"        if len(self.{f['name']}) != {f['count']}:")
                    lines.append(
                        f'            raise ValueError("{sname}.{f["name"]} must have length {f["count"]}")'
                    )
                    lines.append(f"        for item in self.{f['name']}:")
                    lines.append("            flat.extend(item.to_tuple())")
                else:
                    lines.append(f"        flat.extend(self.{f['name']}.to_tuple())")
            else:
                if f["count"] > 1:
                    lines.append(f"        flat.extend(self.{f['name']})")
                else:
                    lines.append(f"        flat.append(self.{f['name']})")
        lines.append("        return self._STRUCT.pack(*flat)")
        lines.append("")
        lines.append("    @classmethod")
        lines.append(f"    def unpack(cls, data: bytes | memoryview, offset: int = 0) -> {sname}:")
        lines.append("        raw = cls._STRUCT.unpack_from(data, offset)")
        lines.append("        idx = 0")
        ctor_args: list[str] = []
        for f in layout["fields"]:
            fname = f["name"]
            if f["is_substruct"]:
                sub_arity = len(layouts["substructs"][f["type"]]["fields"])
                if f["count"] > 1:
                    lines.append(f"        {fname}_items: list[{f['type']}] = []")
                    lines.append(f"        for _ in range({f['count']}):")
                    lines.append(
                        f"            {fname}_items.append({f['type']}.from_tuple(raw[idx:idx + {sub_arity}]))"
                    )
                    lines.append(f"            idx += {sub_arity}")
                    ctor_args.append(f"{fname}={fname}_items")
                else:
                    lines.append(
                        f"        {fname}_val = {f['type']}.from_tuple(raw[idx:idx + {sub_arity}])"
                    )
                    lines.append(f"        idx += {sub_arity}")
                    ctor_args.append(f"{fname}={fname}_val")
            else:
                if f["count"] > 1:
                    cnt = f["count"]
                    lines.append(f"        {fname}_val = list(raw[idx:idx + {cnt}])")
                    lines.append(f"        idx += {cnt}")
                    ctor_args.append(f"{fname}={fname}_val")
                else:
                    lines.append(f"        {fname}_val = raw[idx]")
                    lines.append("        idx += 1")
                    ctor_args.append(f"{fname}={fname}_val")
        lines.append(f"        return cls({', '.join(ctor_args)})")
        lines.append("")
        lines.append("")

    # Registry & stream decoder
    lines.append("MESSAGE_TYPES: dict[EventType, type[Any]] = {")
    for msg in schema["messages"]:
        lines.append(f"    EventType.{msg['event_type']}: {msg['name']},")
    lines.append("}")
    lines.append("")
    lines.append("")
    lines.append("def unpack_event(data: bytes | memoryview, offset: int = 0) -> tuple[Any, int]:")
    lines.append('    """Unpack one canonical event from buffer; returns (event, bytes_consumed)."""')
    lines.append("    hdr = EventHeader.unpack(data, offset)")
    lines.append("    if hdr.schema_ver != SCHEMA_VERSION:")
    lines.append(
        '        raise ValueError(f"Schema version mismatch: got {hdr.schema_ver}, expected {SCHEMA_VERSION}")'
    )
    lines.append("    evt_type = EventType(hdr.type)")
    lines.append("    if evt_type == EventType.PADDING:")
    lines.append("        return hdr, hdr.slot_count * BLOCK_SIZE")
    lines.append("    cls = MESSAGE_TYPES.get(evt_type)")
    lines.append("    if cls is None:")
    lines.append('        raise ValueError(f"Unknown EventType: {hdr.type}")')
    lines.append("    if hdr.slot_count != cls.SLOT_COUNT:")
    lines.append(
        '        raise ValueError(f"Slot count mismatch for {cls.__name__}: got {hdr.slot_count}, expected {cls.SLOT_COUNT}")'
    )
    lines.append("    return cls.unpack(data, offset), cls.BYTE_SIZE")
    lines.append("")
    lines.append("")
    lines.append("def unpack_stream(data: bytes | memoryview) -> list[Any]:")
    lines.append('    """Decode a contiguous stream of canonical events."""')
    lines.append("    events: list[Any] = []")
    lines.append("    offset = 0")
    lines.append("    total = len(data)")
    lines.append("    while offset < total:")
    lines.append("        evt, consumed = unpack_event(data, offset)")
    lines.append("        events.append(evt)")
    lines.append("        offset += consumed")
    lines.append("    return events")
    lines.append("")
    return "\n".join(lines)


def generate_hal_cpp(schema: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append("#pragma once")
    lines.append("")
    lines.append("// AUTO-GENERATED FILE — DO NOT EDIT DIRECTLY.")
    lines.append("// Source: schema/canonical_events.yaml (hal_constants)")
    lines.append("// Generator: scripts/codegen/gen_schema.py")
    lines.append("// The same constants are emitted to rtl/llts_pkg.sv so C++ and RTL cannot drift.")
    lines.append("")
    lines.append("#include <cstdint>")
    lines.append("")
    lines.append("namespace llts::hal {")
    lines.append("")
    for c in schema.get("hal_constants", []):
        ctype = c["type"]
        val = int(c["value"])
        suffix = "ULL" if ctype == "uint64_t" else ("U" if ctype.startswith("uint") else "")
        lines.append(f"inline constexpr {ctype} k{to_camel(c['name'])} = 0x{val:X}{suffix};")
    lines.append("")
    lines.append("}  // namespace llts::hal")
    lines.append("")
    return "\n".join(lines)


def to_camel(name: str) -> str:
    return "".join(part.capitalize() for part in name.lower().split("_"))


SV_RESERVED = {"type", "logic", "bit", "byte", "int", "reg", "wire", "input", "output", "module",
               "begin", "end", "case", "default", "struct", "packed", "enum", "string"}


def sv_ident(name: str) -> str:
    return name + "_" if name in SV_RESERVED else name


SV_WIDTH = {"uint8_t": 8, "int8_t": 8, "uint16_t": 16, "int16_t": 16, "uint32_t": 32,
            "int32_t": 32, "uint64_t": 64, "int64_t": 64}


def generate_sv(schema: dict[str, Any], layouts: dict[str, Any], schema_hash: int) -> str:
    """SystemVerilog package: enums, HAL constants and byte-exact packed structs.

    Packed structs list fields in *reverse* declaration order so that byte k of the C++
    little-endian struct lands at bits [8k+7:8k] of the packed vector (AXI byte-lane order).
    """
    lines: list[str] = []
    lines.append("// AUTO-GENERATED FILE — DO NOT EDIT DIRECTLY.")
    lines.append("// Source: schema/canonical_events.yaml")
    lines.append("// Generator: scripts/codegen/gen_schema.py")
    lines.append("/* verilator lint_off UNUSEDPARAM */")
    lines.append("package llts_pkg;")
    lines.append("")
    lines.append(f"  localparam logic [7:0]  SCHEMA_VERSION = 8'd{int(schema['schema_version'])};")
    lines.append(f"  localparam int unsigned BLOCK_SIZE = {int(schema['block_size'])};")
    lines.append(f"  localparam logic [63:0] SCHEMA_HASH = 64'h{schema_hash:016X};")
    lines.append("")
    for enum in schema["enums"]:
        ename = enum["name"]
        width = SV_WIDTH[enum["underlying"]]
        prefix = re.sub(r"(?<!^)(?=[A-Z])", "_", ename).upper()
        lines.append(f"  typedef enum logic [{width - 1}:0] {{")
        vals = enum["values"]
        for i, v in enumerate(vals):
            comma = "," if i + 1 < len(vals) else ""
            lines.append(f"    {prefix}_{v['name']} = {width}'d{int(v['value'])}{comma}")
        lines.append(f"  }} {prefix.lower()}_e;")
        lines.append("")
    for c in schema.get("hal_constants", []):
        width = int(c["width"])
        lines.append(f"  localparam logic [{width - 1}:0] {c['name']} = {width}'h{int(c['value']):X};")
    lines.append("")

    def emit_struct(name: str, layout: dict[str, Any]) -> None:
        sv_name = re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower() + "_t"
        lines.append(f"  // {name}: {layout['size']} bytes, byte k at bits [8k+7:8k]")
        lines.append("  typedef struct packed {")
        for f in reversed(layout["fields"]):
            if f["is_substruct"]:
                sub_t = re.sub(r"(?<!^)(?=[A-Z])", "_", f["type"]).lower() + "_t"
                if f["count"] > 1:
                    lines.append(f"    {sub_t} [{f['count'] - 1}:0] {sv_ident(f['name'])};  // off {f['offset']}")
                else:
                    lines.append(f"    {sub_t} {sv_ident(f['name'])};  // off {f['offset']}")
            else:
                w = SV_WIDTH[f["type"]] * f["count"]
                lines.append(f"    logic [{w - 1}:0] {sv_ident(f['name'])};  // off {f['offset']}")
        lines.append(f"  }} {sv_name};")
        lines.append("")

    for name, layout in layouts["substructs"].items():
        emit_struct(name, layout)
    for name, layout in layouts["messages"].items():
        emit_struct(name, layout)
    lines.append("endpackage")
    lines.append("/* verilator lint_on UNUSEDPARAM */")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate LLTS canonical event bindings.")
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify generated files match schema without modifying them.",
    )
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parents[2]
    schema_path = repo_root / "schema" / "canonical_events.yaml"
    cpp_out = repo_root / "include" / "llts" / "protocol" / "canonical_events.hpp"
    py_out = repo_root / "scripts" / "codegen" / "llts_events.py"
    hal_out = repo_root / "include" / "llts" / "hal" / "hal_constants.hpp"
    sv_out = repo_root / "rtl" / "llts_pkg.sv"

    schema = parse_simple_yaml(schema_path.read_text(encoding="utf-8"))
    layouts, schema_hash = compute_layouts(schema)

    cpp_code = generate_cpp(schema, layouts, schema_hash)
    py_code = generate_python(schema, layouts, schema_hash)
    hal_code = generate_hal_cpp(schema)
    sv_code = generate_sv(schema, layouts, schema_hash)

    if args.check:
        ok = True
        for path, expected in ((cpp_out, cpp_code), (py_out, py_code), (hal_out, hal_code),
                               (sv_out, sv_code)):
            if not path.exists() or path.read_text(encoding="utf-8") != expected:
                print(f"[OUT OF DATE] {path.relative_to(repo_root)}", file=sys.stderr)
                ok = False
        if not ok:
            print("Run: python3 scripts/codegen/gen_schema.py", file=sys.stderr)
            return 1
        print(f"[OK] Schema bindings up-to-date (SCHEMA_HASH=0x{schema_hash:016X})")
        return 0

    cpp_out.parent.mkdir(parents=True, exist_ok=True)
    py_out.parent.mkdir(parents=True, exist_ok=True)
    hal_out.parent.mkdir(parents=True, exist_ok=True)
    sv_out.parent.mkdir(parents=True, exist_ok=True)
    cpp_out.write_text(cpp_code, encoding="utf-8")
    py_out.write_text(py_code, encoding="utf-8")
    hal_out.write_text(hal_code, encoding="utf-8")
    sv_out.write_text(sv_code, encoding="utf-8")
    for out in (cpp_out, py_out, hal_out, sv_out):
        print(f"Generated {out.relative_to(repo_root)}")
    print(f"SCHEMA_HASH = 0x{schema_hash:016X}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
