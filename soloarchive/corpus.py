"""Deterministic stress corpus and bad-sample builders.

Corpus shape (the task's 100k-record scenario):

* 100,000 varint-delimited proto3 records;
* every record carries registered scalar field ``1`` = record id (``i``) and
  an *unregistered* length-delimited field ``9999`` with deterministic bytes
  (unknown fields must survive import/export/redaction byte-for-byte);
* record ``special_index`` additionally carries dotted path ``2.9``:
  root field ``2`` (message) -> field ``9`` (bytes) = ``blob_size`` MiB of
  deterministic high-entropy data (default 12 MiB; hard sample bound 16 MiB).
"""

from __future__ import annotations

import zlib
from dataclasses import dataclass
from typing import Optional

from .package import (
    FLAG_COMPRESSED,
    FLAG_REGION_LEN,
    build_package,
)
from .wire import encode_varint, frame_bytes

MIB = 1024 * 1024
DEFAULT_RECORDS = 100_000
DEFAULT_BLOB_MIB = 12
SPECIAL_INDEX = 77_777
UNKNOWN_FIELD = 9999
BIG_PARENT_FIELD = 2
BIG_BLOB_FIELD = 9
BLOB_SEED = 0x29_09_2026


def splitmix64_bytes(seed: int, n: int) -> bytes:
    """Deterministic high-quality pseudo-random bytes (SplitMix64 stream)."""
    mask = (1 << 64) - 1
    out = bytearray()
    state = seed & mask
    while len(out) < n:
        state = (state + 0x9E3779B97F4A7C15) & mask
        z = state
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9 & mask
        z = (z ^ (z >> 27)) * 0x94D049BB133111EB & mask
        z ^= z >> 31
        out.extend(z.to_bytes(8, "little"))
    return bytes(out[:n])


def high_entropy_blob(size: int = DEFAULT_BLOB_MIB * MIB,
                      seed: int = BLOB_SEED) -> bytes:
    return splitmix64_bytes(seed, size)


def unknown_payload(i: int) -> bytes:
    """Deterministic 24-byte payload for the unregistered field 9999."""
    return b"U" + f"{i:08d}".encode("ascii") + splitmix64_bytes(
        0x5EED ^ (i * 0x9E3779B1), 15)


def _tag(field_number: int, wire_type: int) -> bytes:
    return encode_varint((field_number << 3) | wire_type)


def build_normal_record(i: int) -> bytes:
    """Record with f1=id and the unknown f9999 marker."""
    body = bytearray()
    body += _tag(1, 0) + encode_varint(i)
    payload = unknown_payload(i)
    body += _tag(UNKNOWN_FIELD, 2) + encode_varint(len(payload)) + payload
    return bytes(body)


def build_special_record(i: int, blob: bytes) -> bytes:
    """Normal record plus the nested ``2 -> 9`` high-entropy bytes."""
    body = bytearray(build_normal_record(i))
    nested = _tag(BIG_BLOB_FIELD, 2) + encode_varint(len(blob)) + blob
    body += _tag(BIG_PARENT_FIELD, 2) + encode_varint(len(nested)) + nested
    return bytes(body)


def build_corpus(records: int = DEFAULT_RECORDS,
                 blob_size: int = DEFAULT_BLOB_MIB * MIB,
                 special_index: int = SPECIAL_INDEX,
                 blob: Optional[bytes] = None) -> tuple[bytes, bytes, dict]:
    """Build the raw varint-delimited corpus stream.

    Returns ``(stream_bytes, blob_bytes, meta)``.
    """
    if blob is None:
        blob = high_entropy_blob(blob_size)
    out = bytearray()
    for i in range(records):
        if i == special_index:
            record = build_special_record(i, blob)
        else:
            record = build_normal_record(i)
        out += frame_bytes(record)
    meta = {
        "records": records,
        "special_index": special_index,
        "blob_size": len(blob),
        "blob_sha256": _sha256_hex(blob),
        "stream_bytes": len(out),
        "unknown_field": UNKNOWN_FIELD,
        "big_path": f"{BIG_PARENT_FIELD}.{BIG_BLOB_FIELD}",
    }
    return bytes(out), blob, meta


def sha256_hex(data: bytes) -> str:
    return _sha256_hex(data)


def _sha256_hex(data: bytes) -> str:
    import hashlib
    return hashlib.sha256(data).hexdigest()


def entropy_bits_per_byte(data: bytes, sample: Optional[int] = None) -> float:
    """Shannon entropy (bits/byte), optionally over a deterministic sample."""
    import math
    if sample is not None and len(data) > sample:
        step = max(1, len(data) // sample)
        data = data[::step]
    counts = [0] * 256
    for b in data:
        counts[b] += 1
    n = len(data)
    ent = 0.0
    for c in counts:
        if c:
            p = c / n
            ent -= p * math.log2(p)
    return ent


# ---------------------------------------------------------------------------
# Bad samples — each targets one entry in the required 422 catalog.
# ---------------------------------------------------------------------------

@dataclass
class BadCase:
    name: str
    body: bytes
    expect_reason: str          # stable reason code substring
    expect_keyword: str         # Chinese keyword that must appear in response
    channel: str = "trace"      # channel the case is POSTed to
    schema: Optional[list] = None  # descriptors to register on that channel
    note: str = ""
    fmt: str = "auto"           # import format hint: auto/raw/package


def _package_with_region(region: bytes, *, extra_tail: bytes = b"",
                        compressed: bool = False,
                        declare_length: bool = True) -> bytes:
    pkg = build_package(region, compressed=compressed,
                        declare_length=declare_length)
    if extra_tail:
        # build_package with declare_length embeds the exact region length, so
        # appending bytes creates a clean 余尾 envelope.
        pkg += extra_tail
    return pkg


def build_bad_cases(bomb_expand: int = 128 * MIB) -> list[BadCase]:
    valid_record = _tag(1, 0) + encode_varint(1)
    valid_frame = frame_bytes(valid_record)
    cases: list[BadCase] = []

    # 1. magic mismatch -----------------------------------------------------
    cases.append(BadCase(
        "bad_magic",
        b"BADMAGIC" + bytes([1, 0x00]) + valid_frame,
        "bad_magic", "魔数",
        note="魔数校验错", fmt="package"))

    # 2. truncation: frame length runs past the stream ---------------------
    cases.append(BadCase(
        "truncated_frame_length",
        encode_varint(100) + b"\x08\x01",
        "truncated", "截断",
        note="声明帧长超出剩余字节"))

    # 3. truncation: unfinished varint length prefix ----------------------
    cases.append(BadCase(
        "truncated_varint_prefix",
        b"\x80",
        "truncated", "截断",
        note="varint 长度前缀在 EOF 处未结束"))

    # 4. trailing bytes after a length-bound region -----------------------
    cases.append(BadCase(
        "trailing_bytes",
        _package_with_region(valid_frame, extra_tail=b"\xde\xad\xbe\xef\x00"),
        "trailing_bytes", "余尾",
        note="声明区域之后存在多余字节", fmt="package"))

    # 5. decompression over limit (highly compressible bomb) --------------
    bomb_payload = zlib.compress(b"\x00" * bomb_expand, level=6)
    bomb_pkg = (b"SOLOARC1" + bytes([1, FLAG_COMPRESSED | FLAG_REGION_LEN])
                + encode_varint(len(bomb_payload)) + bomb_payload)
    cases.append(BadCase(
        "decompression_limit",
        bomb_pkg,
        "decompression_limit", "解压超限",
        note=f"zlib 流解压后约 {bomb_expand // MIB} MiB，超过服务端上限",
        fmt="package"))

    # 6. over-64-bit varint in a frame length prefix ----------------------
    cases.append(BadCase(
        "varint_overflow_frame",
        b"\x80" * 10 + b"\x01",  # 11-byte LEB128 -> overflow
        "varint_overflow", "64 位",
        note="帧长 varint 使用 11 字节"))

    # 7. over-64-bit varint inside a record tag ---------------------------
    bad_tag_record = b"\x80" * 10 + b"\x01"
    cases.append(BadCase(
        "varint_overflow_tag",
        frame_bytes(bad_tag_record),
        "varint_overflow", "64 位",
        note="字段标签 varint 超过 64 位"))

    # 8. bad field number: zero -------------------------------------------
    cases.append(BadCase(
        "bad_field_number_zero",
        frame_bytes(b"\x00"),
        "bad_field_number", "字段号",
        note="tag 解码出字段号 0"))

    # 9. bad field number: beyond 2^29-1 ----------------------------------
    huge_tag = encode_varint((1 << 29) << 3)
    cases.append(BadCase(
        "bad_field_number_too_large",
        frame_bytes(huge_tag + encode_varint(0)),
        "bad_field_number", "字段号",
        note="字段号 2^29 超出上限"))

    # 10. illegal wire types 3 / 6 ----------------------------------------
    cases.append(BadCase(
        "bad_wire_type_group3",
        frame_bytes(_tag(1, 3)),
        "bad_wire_type", "线型",
        note="wire type 3（group）已废弃且被禁止"))
    cases.append(BadCase(
        "bad_wire_type_6",
        frame_bytes(_tag(1, 6)),
        "bad_wire_type", "线型",
        note="wire type 6 未定义"))

    # 11. wire type mismatch against registered int field -----------------
    mismatch_record = _tag(1, 2) + encode_varint(1) + b"\x00"
    cases.append(BadCase(
        "wire_type_mismatch_int",
        frame_bytes(mismatch_record),
        "wire_type_mismatch", "失配",
        channel="trace",
        schema=[{"number": 1, "name": "id", "type": "int"}],
        note="已登记 int(wire0) 却收到 wire2"))

    # 12. out-of-parent bounds --------------------------------------------
    oob_record = _tag(1, 2) + encode_varint(50) + b"ab"
    cases.append(BadCase(
        "out_of_parent_bounds",
        frame_bytes(oob_record),
        "out_of_parent_bounds", "父界",
        note="长度声明 50 但父消息只给 2 字节"))

    # 13. depth > 16 (chain of 17 registered messages) --------------------
    leaf = _tag(9, 2) + encode_varint(1) + b"x"
    deep17 = leaf
    chain_schema = []
    for _ in range(17):
        deep17 = _tag(1, 2) + encode_varint(len(deep17)) + deep17
    # Build nested schema tree: 17 message levels of field 1, leaf f9 bytes.
    node = {"number": 1, "name": "deep", "type": "message", "fields": []}
    cur = node
    for level in range(16):
        child = {"number": 1, "name": f"d{level}", "type": "message",
                 "fields": []}
        cur["fields"].append(child)
        cur = child
    cur["fields"].append({"number": 9, "name": "leaf", "type": "bytes"})
    cases.append(BadCase(
        "depth_exceeded_17",
        frame_bytes(deep17),
        "depth_exceeded", "16 层",
        channel="badlab",
        schema=[node],
        note="17 层已登记子消息嵌套，超过 16 层上限"))

    # 14. bad UTF-8 in registered string field ----------------------------
    utf8_record = _tag(3, 2) + encode_varint(2) + b"\xff\xfe"
    cases.append(BadCase(
        "bad_utf8",
        frame_bytes(utf8_record),
        "bad_utf8", "UTF-8",
        channel="badlab",
        schema=[{"number": 3, "name": "note", "type": "string"}],
        note="登记为 string 的字段含非法 UTF-8"))

    return cases


def build_depth_ok_case(depth: int = 16) -> tuple[bytes, list[dict]]:
    """A chain of exactly ``depth`` nested messages (must be accepted)."""
    leaf = _tag(9, 2) + encode_varint(1) + b"x"
    record = leaf
    for _ in range(depth):
        record = _tag(1, 2) + encode_varint(len(record)) + record
    node = {"number": 1, "name": "deep", "type": "message", "fields": []}
    cur = node
    for level in range(depth - 1):
        child = {"number": 1, "name": f"d{level}", "type": "message",
                 "fields": []}
        cur["fields"].append(child)
        cur = child
    cur["fields"].append({"number": 9, "name": "leaf", "type": "bytes"})
    return frame_bytes(record), [node]


def build_last_value_stream() -> bytes:
    """Two records; first has field 1 encoded twice (last value wins)."""
    dup = _tag(1, 0) + encode_varint(1) + _tag(1, 0) + encode_varint(9)
    other = _tag(1, 0) + encode_varint(1)
    return frame_bytes(dup) + frame_bytes(other)
