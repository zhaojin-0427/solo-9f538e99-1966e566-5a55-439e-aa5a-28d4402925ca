"""Varint-delimited proto3 wire codec and structural validation.

The archived stream is a sequence of *frames*: each frame is a varint
(LEB128) length prefix followed by one proto3-encoded message.  This module
is deliberately strict: every malformed construct raises :class:`WireError`
with a stable ``reason`` code and a Chinese explanation (the HTTP layer
maps these to HTTP 422).

Wire types understood:

* 0 -> varint
* 1 -> fixed64
* 2 -> length-delimited (string / bytes / embedded message)
* 5 -> fixed32

Wire types 3/4 (proto2 groups) and 6/7 are rejected.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterator, Optional, Sequence

# ---------------------------------------------------------------------------
# Limits (the task's safety bounds)
# ---------------------------------------------------------------------------

UINT64_MAX = (1 << 64) - 1
MAX_VARINT_BYTES = 10  # a uint64 LEB128 uses at most 10 bytes
MAX_FIELD_NUMBER = (1 << 29) - 1
MAX_NESTING_DEPTH = 16  # registered message nesting allowed below a root record
MAX_DOTTED_PATH_LEN = 16

# Stable machine-readable reason codes.  The Chinese ``message`` always keeps
# the keyword used by the task specification so substring checks work.
REASON_BAD_MAGIC = "bad_magic"
REASON_BAD_HEADER = "bad_header"
REASON_TRUNCATED = "truncated"
REASON_TRAILING = "trailing_bytes"
REASON_DECOMPRESS_LIMIT = "decompression_limit"
REASON_DECOMPRESS_FAILED = "decompress_failed"
REASON_VARINT_OVERFLOW = "varint_overflow"
REASON_BAD_FIELD_NUMBER = "bad_field_number"
REASON_BAD_WIRE_TYPE = "bad_wire_type"
REASON_WIRE_MISMATCH = "wire_type_mismatch"
REASON_OUT_OF_BOUNDS = "out_of_parent_bounds"
REASON_DEPTH = "depth_exceeded"
REASON_BAD_UTF8 = "bad_utf8"
REASON_BAD_PARAMS = "bad_params"
REASON_NOT_FOUND = "not_found"
REASON_CONFLICT = "field_number_conflict"
REASON_PAYLOAD_LIMIT = "payload_too_large"


class WireError(Exception):
    """Any wire/package parsing failure.  ``reason`` is a stable code."""

    def __init__(self, reason: str, message: str, **context: object) -> None:
        super().__init__(message)
        self.reason = reason
        self.message = message
        self.context = context

    def to_dict(self) -> dict:
        return {"reason": self.reason, "message": self.message, **self.context}


# ---------------------------------------------------------------------------
# Varint primitives
# ---------------------------------------------------------------------------

def encode_varint(value: int) -> bytes:
    """Encode a non-negative integer as a minimal unsigned LEB128 varint."""
    if not isinstance(value, int) or value < 0:
        raise WireError(REASON_BAD_PARAMS, f"varint 值必须是非负整数，收到 {value!r}")
    if value > UINT64_MAX:
        raise WireError(REASON_VARINT_OVERFLOW,
                        "varint 超过 64 位（值大于 UINT64_MAX）")
    out = bytearray()
    while True:
        b = value & 0x7F
        value >>= 7
        if value:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def decode_varint(buf, pos: int, end: Optional[int] = None) -> tuple[int, int]:
    """Decode one unsigned LEB128 varint at ``pos``.

    ``buf`` may be ``bytes`` or ``memoryview``.  Returns ``(value, new_pos)``.
    Raises :class:`WireError` for truncation or >64-bit overflow.
    """
    n = len(buf) if end is None else end
    result = 0
    shift = 0
    while True:
        if pos >= n:
            raise WireError(REASON_TRUNCATED,
                            "截断：varint 长度前缀在读取完成前结束",
                            offset=pos)
        b = buf[pos]
        pos += 1
        if shift == 63:
            # Tenth byte of a uint64 varint: only its lowest payload bit may
            # be set (it carries bit 63); a continuation bit means an 11th byte
            # and any larger payload means the value exceeds 64 bits.
            if b & 0x80:
                raise WireError(REASON_VARINT_OVERFLOW,
                                "超 64 位 varint：第 10 字节仍带续位（需要第 11 字节）",
                                offset=pos - 1)
            payload = b & 0x7F
            if payload > 1:
                raise WireError(REASON_VARINT_OVERFLOW,
                                "超 64 位 varint：最高位载荷超出 uint64 范围",
                                offset=pos - 1)
            return result | (payload << 63), pos
        if shift >= 64:  # pragma: no cover - defensive
            raise WireError(REASON_VARINT_OVERFLOW,
                            "超 64 位 varint：编码超过 10 字节", offset=pos - 1)
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, pos
        shift += 7


# ---------------------------------------------------------------------------
# Frame stream (varint-delimited proto3 messages)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Frame:
    index: int          # ordinal of the record in the stream
    start: int          # offset of the varint length prefix
    header_end: int     # offset immediately after the length varint
    end: int            # offset immediately after the record
    length: int         # declared record length


def iter_frames(region, start: int = 0, end: Optional[int] = None) -> Iterator[Frame]:
    """Yield :class:`Frame` boundaries for a varint-delimited stream.

    The caller owns semantic validation of each record.  Frame framing itself
    is strict: a length that runs past the buffer is *truncation*.
    """
    n = len(region) if end is None else end
    pos = start
    index = 0
    while pos < n:
        length, header_end = decode_varint(region, pos, n)
        record_end = header_end + length
        if record_end > n:
            raise WireError(
                REASON_TRUNCATED,
                f"截断：第 {index} 条记录声明长度 {length} 字节，"
                f"但流中只剩 {n - header_end} 字节（越出流末尾）",
                record_index=index, offset=pos, declared_length=length,
                available=n - header_end,
            )
        yield Frame(index, pos, header_end, record_end, length)
        pos = record_end
        index += 1


def frame_bytes(record: bytes) -> bytes:
    """Wrap one encoded proto3 message as a varint-delimited frame."""
    return encode_varint(len(record)) + record


# ---------------------------------------------------------------------------
# Field-level structural validation
# ---------------------------------------------------------------------------

# Canonical registry type -> protobuf wire type that the encoder must use.
TYPE_WIRE = {
    "int": 0,
    "string": 2,
    "bytes": 2,
    "message": 2,
}


def _valid_utf8(buf, start: int, end: int) -> bool:
    try:
        bytes(buf[start:end]).decode("utf-8", errors="strict")
        return True
    except UnicodeDecodeError:
        return False


def validate_message(buf, start: int, end: int, depth: int = 0,
                     children: Optional[dict] = None,
                     record_index: Optional[int] = None) -> None:
    """Strictly validate one encoded proto3 message.

    ``children`` maps field number -> registry descriptor for the *current*
    message (schema-aware checks).  Unknown fields are only frame-checked and
    preserved opaquely — their payloads are never interpreted.
    """
    children = children or {}
    pos = start
    while pos < end:
        tag_pos = pos
        tag, value_pos = decode_varint(buf, pos, end)
        field_number = tag >> 3
        wire_type = tag & 0x07

        if field_number == 0 or field_number > MAX_FIELD_NUMBER:
            raise WireError(
                REASON_BAD_FIELD_NUMBER,
                f"坏字段号：字段号 {field_number} 不在 1..{MAX_FIELD_NUMBER} 范围内",
                offset=tag_pos, record_index=record_index, field_number=field_number,
            )

        if wire_type not in (0, 1, 2, 5):
            raise WireError(
                REASON_BAD_WIRE_TYPE,
                f"非法线型：字段 {field_number} 的 wire type={wire_type}，"
                f"只允许 0(varint)/1(fixed64)/2(length-delimited)/5(fixed32)",
                offset=tag_pos, record_index=record_index, field_number=field_number,
                wire_type=wire_type,
            )

        desc = children.get(field_number)

        if wire_type == 0:
            _value, pos = decode_varint(buf, value_pos, end)
            if desc is not None and TYPE_WIRE.get(desc["type"]) != 0:
                raise WireError(
                    REASON_WIRE_MISMATCH,
                    f"线型失配：已登记字段 {desc.get('path', field_number)} "
                    f"类型为 {desc['type']}（应为 wire=2），实际收到 wire=0 varint",
                    offset=tag_pos, record_index=record_index,
                    path=desc.get("path"), expected_wire=TYPE_WIRE.get(desc["type"]),
                    actual_wire=0,
                )
        elif wire_type == 1:
            if value_pos + 8 > end:
                raise WireError(REASON_TRUNCATED,
                                 f"截断：字段 {field_number} fixed64 值不完整",
                                 offset=tag_pos, record_index=record_index)
            pos = value_pos + 8
            if desc is not None and TYPE_WIRE.get(desc["type"]) != 1 and desc["type"] == "int":
                # Registered int uses varint (wire 0); fixed64 is a mismatch.
                raise WireError(
                    REASON_WIRE_MISMATCH,
                    f"线型失配：已登记整型字段 {desc.get('path', field_number)} "
                    f"应为 wire=0 varint，实际收到 wire=1 fixed64",
                    offset=tag_pos, record_index=record_index,
                    path=desc.get("path"), expected_wire=0, actual_wire=1)
            if desc is not None and desc["type"] in ("string", "bytes", "message"):
                raise WireError(
                    REASON_WIRE_MISMATCH,
                    f"线型失配：已登记字段 {desc.get('path', field_number)} "
                    f"类型为 {desc['type']}（应为 wire=2），实际收到 wire=1 fixed64",
                    offset=tag_pos, record_index=record_index,
                    path=desc.get("path"), expected_wire=2, actual_wire=1)
        elif wire_type == 5:
            if value_pos + 4 > end:
                raise WireError(REASON_TRUNCATED,
                                 f"截断：字段 {field_number} fixed32 值不完整",
                                 offset=tag_pos, record_index=record_index)
            pos = value_pos + 4
            if desc is not None and desc["type"] in ("string", "bytes", "message"):
                raise WireError(
                    REASON_WIRE_MISMATCH,
                    f"线型失配：已登记字段 {desc.get('path', field_number)} "
                    f"类型为 {desc['type']}（应为 wire=2），实际收到 wire=5 fixed32",
                    offset=tag_pos, record_index=record_index,
                    path=desc.get("path"), expected_wire=2, actual_wire=5)
        else:  # wire_type == 2, length-delimited
            length, length_end = decode_varint(buf, value_pos, end)
            value_start = length_end
            value_end = value_start + length
            if value_end > end:
                raise WireError(
                    REASON_OUT_OF_BOUNDS,
                    f"越父界：字段 {field_number} 声明长度 {length} 超出其父消息边界"
                    f"（父消息结束于 {end}，字段结束于 {value_end}）",
                    offset=tag_pos, record_index=record_index, field_number=field_number,
                    declared_length=length, parent_end=end, value_end=value_end,
                )
            pos = value_end

            if desc is not None:
                dtype = desc["type"]
                if dtype == "int":
                    raise WireError(
                        REASON_WIRE_MISMATCH,
                        f"线型失配：已登记整型字段 {desc.get('path', field_number)} "
                        f"应为 wire=0 varint，实际收到 wire=2 length-delimited",
                        offset=tag_pos, record_index=record_index,
                        path=desc.get("path"), expected_wire=0, actual_wire=2)
                if dtype == "string" and not _valid_utf8(buf, value_start, value_end):
                    raise WireError(
                        REASON_BAD_UTF8,
                        f"坏 UTF-8：已登记字符串字段 {desc.get('path', field_number)} "
                        f"的字节不是合法 UTF-8",
                        offset=value_start, record_index=record_index,
                        path=desc.get("path"), length=length)
                if dtype == "message":
                    next_depth = depth + 1
                    if next_depth > MAX_NESTING_DEPTH:
                        raise WireError(
                            REASON_DEPTH,
                            f"嵌套超过 {MAX_NESTING_DEPTH} 层："
                            f"沿已登记子消息路径到达第 {next_depth} 层",
                            offset=value_start, record_index=record_index,
                            path=desc.get("path"), depth=next_depth,
                            max_depth=MAX_NESTING_DEPTH)
                    validate_message(buf, value_start, value_end,
                                     depth=next_depth,
                                     children=desc.get("children_map") or {},
                                     record_index=record_index)

    # A message is exactly consumed: the loop condition guarantees pos == end.


def validate_framed_stream(region, root_children: Optional[dict] = None,
                           max_records: Optional[int] = None) -> list[Frame]:
    """Validate every frame of a varint-delimited stream.

    Returns the list of :class:`Frame` boundaries on success.  The whole stream
    is validated before the caller commits anything (import atomicity).
    """
    frames = list(iter_frames(region))
    if max_records is not None and len(frames) > max_records:
        raise WireError(REASON_PAYLOAD_LIMIT,
                        f"记录数超过上限 {max_records}", frame_count=len(frames))
    for fr in frames:
        validate_message(region, fr.header_end, fr.end, depth=0,
                         children=root_children or {}, record_index=fr.index)
    return frames


def validate_framed(region, root_children: Optional[dict] = None,
                    max_records: Optional[int] = None) -> int:
    """Stream-validate a framed region without retaining frame objects.

    Returns the number of records.  This is the hot path for the 100k-record
    corpus so RSS stays bounded.
    """
    count = 0
    for fr in iter_frames(region):
        if max_records is not None and count >= max_records:
            raise WireError(REASON_PAYLOAD_LIMIT,
                            f"记录数超过上限 {max_records}", frame_count=count)
        validate_message(region, fr.header_end, fr.end, depth=0,
                         children=root_children or {}, record_index=fr.index)
        count += 1
    return count


# ---------------------------------------------------------------------------
# Dotted-path persistent redaction (length-correct field removal)
# ---------------------------------------------------------------------------

def parse_dotted_path(path) -> list[int]:
    """Parse ``"2.9"`` / ``[2, 9]`` into a list of field numbers."""
    if isinstance(path, int):
        parts = [path]
    elif isinstance(path, Sequence) and not isinstance(path, (str, bytes)):
        parts = list(path)
    elif isinstance(path, str):
        if not path.strip():
            raise WireError(REASON_BAD_PARAMS, "点号路径不能为空")
        raw = path.split(".")
        parts = []
        for token in raw:
            token = token.strip()
            if not token or not token.isdigit():
                raise WireError(REASON_BAD_PARAMS,
                                f"坏参：点号路径 {path!r} 的每一段必须是正整数字段号",
                                path=path)
            parts.append(int(token))
    else:
        raise WireError(REASON_BAD_PARAMS, f"坏参：无法识别的路径 {path!r}", path=path)
    if not (1 <= len(parts) <= MAX_DOTTED_PATH_LEN):
        raise WireError(REASON_BAD_PARAMS,
                        f"点号路径层数必须在 1..{MAX_DOTTED_PATH_LEN} 之间，收到 {len(parts)} 段",
                        path=path)
    for number in parts:
        if not (1 <= number <= MAX_FIELD_NUMBER):
            raise WireError(REASON_BAD_FIELD_NUMBER,
                            f"坏字段号：路径段 {number} 超出 1..{MAX_FIELD_NUMBER}", path=path)
    return parts


def erase_path_in_message(record, path_parts: Sequence[int]) -> bytes:
    """Remove *all* occurrences of the dotted field path from one record.

    ``record`` may be ``bytes`` or a ``memoryview`` (large blobs are walked
    zero-copy).  Every surviving field encoding (tag + value) is copied
    verbatim — including unregistered/unknown fields and non-minimal varint
    spellings.  Enclosing length prefixes are rebuilt from the new byte counts,
    so outer lengths stay correct at every nesting level.
    """
    parts = list(path_parts)
    if not parts:
        raise WireError(REASON_BAD_PARAMS, "抹除路径不能为空")

    def rebuild(buf, depth: int) -> bytes:
        target = parts[depth]
        last = depth == len(parts) - 1
        out = bytearray()
        pos = 0
        end = len(buf)
        while pos < end:
            tag, value_pos = decode_varint(buf, pos, end)
            field_number = tag >> 3
            wire_type = tag & 0x07
            if wire_type == 0:
                _v, next_pos = decode_varint(buf, value_pos, end)
                out.extend(buf[pos:next_pos])  # tag + varint value, verbatim
                pos = next_pos
            elif wire_type == 1:
                if value_pos + 8 > end:
                    raise WireError(REASON_TRUNCATED, "重写时发现 fixed64 越界")
                out.extend(buf[pos:value_pos + 8])
                pos = value_pos + 8
            elif wire_type == 5:
                if value_pos + 4 > end:
                    raise WireError(REASON_TRUNCATED, "重写时发现 fixed32 越界")
                out.extend(buf[pos:value_pos + 4])
                pos = value_pos + 4
            else:
                length, length_end = decode_varint(buf, value_pos, end)
                value_start = length_end
                value_end = value_start + length
                if value_end > end:
                    raise WireError(REASON_OUT_OF_BOUNDS,
                                    "重写时发现长度越父界", field_number=field_number)
                if field_number == target:
                    if last:
                        # Drop this field occurrence entirely.
                        pos = value_end
                        continue
                    # Descend into the length-delimited child and rebuild it.
                    # A memoryview slice stays zero-copy even for the 12 MiB
                    # high-entropy blob carrier.
                    new_child = rebuild(buf[value_start:value_end], depth + 1)
                    out.extend(encode_varint((field_number << 3) | 2))
                    out.extend(encode_varint(len(new_child)))
                    out.extend(new_child)
                else:
                    # Copy the complete original field (tag+length+value).
                    out.extend(buf[pos:value_end])
                pos = value_end
        return bytes(out)

    return rebuild(record, 0)


def extract_last_scalar(record: bytes, path_parts: Sequence[int]):
    """Return the *last* scalar value at a dotted path.

    Proto3 scalar merge semantics: repeated singular encodings take the last
    value.  Only varint (wire 0) final values are returned as Python ints;
    string/bytes final values return ``bytes``.  Returns ``(found, value)``.
    """
    parts = list(path_parts)

    def walk(buf: bytes, depth: int):
        target = parts[depth]
        last = depth == len(parts) - 1
        found = False
        value = None
        pos = 0
        end = len(buf)
        while pos < end:
            tag, value_pos = decode_varint(buf, pos, end)
            fn = tag >> 3
            wt = tag & 0x07
            if wt == 0:
                val, next_pos = decode_varint(buf, value_pos, end)
                if fn == target and last:
                    found, value = True, val
                pos = next_pos
            elif wt == 1:
                pos = value_pos + 8
            elif wt == 5:
                pos = value_pos + 4
            else:
                length, length_end = decode_varint(buf, value_pos, end)
                vs, ve = length_end, length_end + length
                if ve > end:
                    raise WireError(REASON_OUT_OF_BOUNDS, "筛选时发现越父界")
                if fn == target:
                    if last:
                        found, value = True, bytes(buf[vs:ve])
                    else:
                        child_found, child_value = walk(buf[vs:ve], depth + 1)
                        if child_found:
                            found, value = True, child_value
                pos = ve
        return found, value

    return walk(record, 0)


def path_present(record: bytes, path_parts: Sequence[int]) -> bool:
    """Whether a dotted numeric path resolves to at least one field."""
    found, _ = extract_last_scalar(record, path_parts)
    # extract_last_scalar only records leaf values; for an intermediate path
    # whose final segment is a message, walk handles it when last=True and the
    # final wire is length-delimited -> returns bytes.  For path "2.9" where
    # 9 is bytes this works.  For a path ending at a message we also get bytes.
    return found
