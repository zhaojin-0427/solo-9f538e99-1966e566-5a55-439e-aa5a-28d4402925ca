"""Single-file archive package container ("单文件包").

Layout (all multi-byte integers use protobuf-style unsigned varints):

```
offset  size      field
0       8         magic = b"SOLOARC1"
8       1         format version = 1
9       1         flags bit0: framed region is raw zlib-compressed
                  flags bit1: a region-length varint follows the fixed header
10      varint    (only when flags & 0x02) exact byte length of the region
...     variable  framed region: concatenated varint-delimited proto3 frames
```

When bit1 is absent the region runs to end of file.  The canonical on-disk
archive written by the store uses ``flags = 0`` (region to EOF, uncompressed),
so an exported package is directly the persistent file byte-for-byte.

Import accepts:

* a full package with the ``SOLOARC1`` magic (compressed and/or length-bound);
* a bare varint-delimited proto3 stream (magic auto-detection).
"""

from __future__ import annotations

import zlib
from dataclasses import dataclass
from typing import Optional

from .wire import (
    REASON_BAD_MAGIC,
    REASON_BAD_HEADER,
    REASON_DECOMPRESS_FAILED,
    REASON_DECOMPRESS_LIMIT,
    REASON_TRAILING,
    REASON_TRUNCATED,
    WireError,
    decode_varint,
    encode_varint,
)

MAGIC = b"SOLOARC1"
MAGIC_LEN = len(MAGIC)  # 8
FORMAT_VERSION = 1
FLAG_COMPRESSED = 0x01
FLAG_REGION_LEN = 0x02
KNOWN_FLAGS = FLAG_COMPRESSED | FLAG_REGION_LEN
FIXED_HEADER_LEN = MAGIC_LEN + 2  # magic + version + flags


@dataclass(frozen=True)
class Package:
    region: object         # the (possibly decompressed) framed stream: bytes|memoryview
    compressed: bool
    region_length: Optional[int]
    trailing: bytes
    header_len: int


def build_package(region: bytes, *, compressed: bool = False,
                  declare_length: bool = False) -> bytes:
    """Serialize a package containing ``region`` (the framed stream)."""
    flags = 0
    body = bytearray(MAGIC)
    body.append(FORMAT_VERSION)
    if compressed:
        flags |= FLAG_COMPRESSED
        region = zlib.compress(region, level=6)
    if declare_length:
        flags |= FLAG_REGION_LEN
    body.append(flags)
    if declare_length:
        body.extend(encode_varint(len(region)))
    body.extend(region)
    return bytes(body)


def build_canonical_file(region: bytes) -> bytes:
    """The persistent per-channel file: fixed header + uncompressed region."""
    return MAGIC + bytes([FORMAT_VERSION, 0x00]) + region


def _decompress_capped(payload: bytes, max_bytes: int) -> bytes:
    """Streaming zlib decompression that aborts once output exceeds cap.

    Output is pulled in 64 KiB pieces via ``max_length`` so a compression bomb
    cannot materialize a giant ``bytes`` object before the limit check.  When
    the output cap truncates a call, the unconsumed input is handed back via
    ``unconsumed_tail`` and fed again (the documented streaming pattern).
    """
    decompressor = zlib.decompressobj()
    out = bytearray()
    chunk = 1 << 16
    data = payload

    def _account(piece: bytes) -> None:
        if piece and len(out) + len(piece) > max_bytes:
            raise WireError(
                REASON_DECOMPRESS_LIMIT,
                f"解压超限：解压后数据超过上限 {max_bytes} 字节"
                f"（约 {max_bytes // (1024 * 1024)} MiB），已拒绝该流",
                limit_bytes=max_bytes)
        if piece:
            out.extend(piece)

    try:
        # Feed all compressed input, always honouring the output piece cap and
        # re-feeding whatever the previous call could not consume.
        while data:
            piece = decompressor.decompress(data, chunk)
            data = decompressor.unconsumed_tail
            _account(piece)
        # Drain any output still buffered inside the decompressor.
        while not decompressor.eof:
            piece = decompressor.decompress(b"", chunk)
            _account(piece)
            if len(piece) < chunk:
                break
        tail = decompressor.flush()
        _account(tail)
        if not decompressor.eof:
            raise WireError(REASON_DECOMPRESS_FAILED,
                            "解压失败：zlib 流缺少结束标记（可能被截断）")
    except zlib.error as exc:
        raise WireError(REASON_DECOMPRESS_FAILED,
                        f"解压失败：zlib 数据损坏：{exc}") from exc
    return bytes(out)


def parse_package(data, *, max_decompressed_bytes: int = 64 * 1024 * 1024,
                  assume_package: bool = False) -> Package:
    """Parse an uploaded package or a bare framed stream.

    ``data`` may be ``bytes``/``memoryview``.  Returns a :class:`Package`
    whose ``region`` is always the *uncompressed* framed stream.
    """
    mv = memoryview(data)
    if not assume_package and bytes(mv[:MAGIC_LEN]) != MAGIC:
        # Bare varint-delimited proto3 stream.  Keep the memoryview so large
        # streams are not copied while scanning/rewriting.
        return Package(region=mv, compressed=False,
                       region_length=None, trailing=b"", header_len=0)

    if len(mv) < FIXED_HEADER_LEN:
        raise WireError(REASON_TRUNCATED,
                        f"截断：包头部不足 {FIXED_HEADER_LEN} 字节（魔数/版本/标志不完整）",
                        available=len(mv))
    if bytes(mv[:MAGIC_LEN]) != MAGIC:
        raise WireError(REASON_BAD_MAGIC,
                        f"魔数校验错：期望 {MAGIC!r}（{MAGIC_LEN} 字节），"
                        f"实际开头为 {bytes(mv[:MAGIC_LEN])!r}",
                        expected_magic=MAGIC.hex(),
                        actual_prefix=bytes(mv[:min(MAGIC_LEN, len(mv))]).hex())

    version = mv[MAGIC_LEN]
    flags = mv[MAGIC_LEN + 1]
    if version != FORMAT_VERSION:
        raise WireError(REASON_BAD_HEADER,
                        f"魔数/版本校验错：不支持的包版本 {version}（期望 {FORMAT_VERSION}）",
                        version=version)
    if flags & ~KNOWN_FLAGS:
        raise WireError(REASON_BAD_HEADER,
                        f"包标志含未知位 0x{flags:02x}（已知位 0x{KNOWN_FLAGS:02x}）")

    pos = FIXED_HEADER_LEN
    declared_len: Optional[int] = None
    if flags & FLAG_REGION_LEN:
        declared_len, pos = decode_varint(mv, pos, len(mv))
        region_end = pos + declared_len
        if region_end > len(mv):
            raise WireError(
                REASON_TRUNCATED,
                f"截断：头部声明区域长度 {declared_len} 字节，"
                f"但包在 {len(mv)} 字节处结束（缺少 {region_end - len(mv)} 字节）",
                declared_length=declared_len, available=len(mv))
        trailing = bytes(mv[region_end:])
        if trailing:
            raise WireError(
                REASON_TRAILING,
                f"余尾：声明区域结束后仍有 {len(trailing)} 个多余字节"
                f"（开头 {trailing[:16].hex()}）",
                trailing_bytes=len(trailing), trailing_prefix=trailing[:16].hex())
        region_view = mv[pos:region_end]
    else:
        region_view = mv[pos:]

    if flags & FLAG_COMPRESSED:
        region = _decompress_capped(bytes(region_view), max_decompressed_bytes)
    else:
        region = region_view  # zero-copy memoryview into the input buffer

    return Package(region=region, compressed=bool(flags & FLAG_COMPRESSED),
                   region_length=declared_len, trailing=b"", header_len=pos)


def is_package(data) -> bool:
    return len(data) >= MAGIC_LEN and bytes(memoryview(data)[:MAGIC_LEN]) == MAGIC
