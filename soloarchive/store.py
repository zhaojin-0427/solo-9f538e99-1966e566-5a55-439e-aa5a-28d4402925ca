"""Persistent storage for channels.

Each channel owns one canonical single-file package at
``<data_dir>/channels/<channel>.arc``::

    MAGIC(8) | version(1)=1 | flags(1)=0 | varint-framed proto3 stream...

Writes are append-only for imports (after a full validation pass), while
dotted-path erasure rewrites the whole file to a temp file in the same
directory and atomically ``os.replace`` es it.  An export stream that already
opened the old inode keeps reading the previous version after the replace
(Linux unlinked-inode semantics), which the suspension scenario relies on.

``state.json`` holds the channel list and schemas; the archive files are the
source of truth for record bytes and are re-scanned on startup.
"""

from __future__ import annotations

import json
import os
import shutil
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from .package import MAGIC, FIXED_HEADER_LEN, build_canonical_file, parse_package
from .schema import SchemaRegistry
from .wire import (
    REASON_NOT_FOUND,
    WireError,
    erase_path_in_message,
    extract_last_scalar,
    iter_frames,
    parse_dotted_path,
    validate_framed,
)

STATE_FILE = "state.json"
CHANNELS_DIR = "channels"
TMP_DIR = "tmp"


def trim_heap() -> None:
    """Best-effort release of freed glibc heap pages (RSS hygiene).

    The 100k-record passes allocate and free large buffers; calling
    ``malloc_trim`` after a commit/rewrite keeps the resident set close to
    the live working set.  No-op on non-glibc platforms.
    """
    try:
        import ctypes
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


class StoreError(Exception):
    def __init__(self, status: int, reason: str, message: str, **ctx):
        super().__init__(message)
        self.status = status
        self.reason = reason
        self.message = message
        self.context = ctx


def not_found(message: str, **ctx) -> StoreError:
    return StoreError(404, REASON_NOT_FOUND, message, **ctx)


@dataclass
class Channel:
    name: str
    schema: SchemaRegistry = field(default_factory=SchemaRegistry)
    record_count: int = 0
    created_at: str = ""
    updated_at: str = ""
    package_id: str = ""

    def to_state(self) -> dict:
        return {
            "name": self.name,
            "schema": self.schema.to_state(),
            "record_count": self.record_count,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "package_id": self.package_id,
        }


class Store:
    def __init__(self, data_dir: str | os.PathLike):
        self.data_dir = Path(data_dir)
        self.channels_dir = self.data_dir / CHANNELS_DIR
        self.tmp_dir = self.data_dir / TMP_DIR
        self.channels_dir.mkdir(parents=True, exist_ok=True)
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.data_dir / STATE_FILE

        self._global_lock = threading.RLock()
        self._channel_locks: dict[str, threading.RLock] = {}
        self._locks_guard = threading.Lock()
        self.channels: dict[str, Channel] = {}

        self._cleanup_stale_temps()
        self._load_state()
        self.reconcile()

    # -- helpers -----------------------------------------------------------

    def lock_for(self, name: str) -> threading.RLock:
        with self._locks_guard:
            lock = self._channel_locks.get(name)
            if lock is None:
                lock = threading.RLock()
                self._channel_locks[name] = lock
            return lock

    def archive_path(self, name: str) -> Path:
        return self.channels_dir / f"{name}.arc"

    def _cleanup_stale_temps(self) -> None:
        """Remove rewrite temp files left by a crashed previous process."""
        for pattern in ("*.arc.tmp-*", "*.tmp"):
            for path in self.channels_dir.glob(pattern):
                try:
                    path.unlink()
                except OSError:
                    pass
        for path in self.tmp_dir.glob("*"):
            try:
                if path.is_file():
                    path.unlink()
            except OSError:
                pass

    def _load_state(self) -> None:
        if not self.state_path.exists():
            return
        try:
            raw = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            # Corrupt state must not prevent serving; archives remain usable.
            return
        for item in raw.get("channels", []):
            name = item.get("name")
            if not name:
                continue
            ch = Channel(
                name=name,
                schema=SchemaRegistry.from_state(item.get("schema", [])),
                record_count=int(item.get("record_count", 0)),
                created_at=item.get("created_at", ""),
                updated_at=item.get("updated_at", ""),
                package_id=item.get("package_id", ""),
            )
            self.channels[name] = ch

    def persist_state(self) -> None:
        with self._global_lock:
            payload = {
                "version": 1,
                "updated_at": _now_iso(),
                "channels": [ch.to_state() for ch in sorted(
                    self.channels.values(), key=lambda c: c.name)],
            }
            tmp = self.state_path.with_name(STATE_FILE + ".tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2),
                           encoding="utf-8")
            os.replace(tmp, self.state_path)

    def reconcile(self) -> None:
        """Re-scan archive files so counts/bytes survive restarts."""
        with self._global_lock:
            # Discover archive files not present in state.
            for arc in self.channels_dir.glob("*.arc"):
                name = arc.name[:-4]
                if name not in self.channels:
                    ch = Channel(name=name, created_at=_now_iso(),
                                package_id=f"PKG-{uuid.uuid4().hex[:16].upper()}")
                    self.channels[name] = ch
            for name, ch in list(self.channels.items()):
                arc = self.archive_path(name)
                if not arc.exists():
                    if ch.record_count:
                        ch.record_count = 0
                    continue
                try:
                    data = arc.read_bytes()
                    pkg = parse_package(data)
                    ch.record_count = validate_framed(
                        pkg.region, ch.schema.root_children_map())
                    if not ch.package_id:
                        ch.package_id = f"PKG-{uuid.uuid4().hex[:16].upper()}"
                except WireError:
                    # Keep the channel but do not crash startup on a bad file;
                    # the import/erase APIs surface parse errors on use.
                    pass
            self.persist_state()

    # -- channel management ------------------------------------------------

    def create_channel(self, name: str) -> Channel:
        name = _validate_channel_name(name)
        with self._global_lock:
            existing = self.channels.get(name)
            if existing is not None:
                raise StoreError(409, "channel_exists",
                                 f"通道 {name!r} 已存在", channel=name)
            ch = Channel(name=name, created_at=_now_iso(), updated_at=_now_iso(),
                         package_id=f"PKG-{uuid.uuid4().hex[:16].upper()}")
            self.channels[name] = ch
            self.persist_state()
            return ch

    def get_channel(self, name: str) -> Channel:
        _validate_channel_name(name)
        ch = self.channels.get(name)
        if ch is None:
            raise not_found(f"未知通道 {name!r}：请先登记通道或上传归档", channel=name)
        return ch

    def get_or_create_channel(self, name: str) -> Channel:
        """Return the channel, creating an in-memory one if absent.

        Schema registration persists it immediately; import persists it only
        after the whole upload validates and commits (and rolls the transient
        channel back on failure).
        """
        name = _validate_channel_name(name)
        with self._global_lock:
            ch = self.channels.get(name)
            if ch is None:
                ch = Channel(name=name, created_at=_now_iso(),
                              updated_at=_now_iso(),
                              package_id=f"PKG-{uuid.uuid4().hex[:16].upper()}")
                self.channels[name] = ch
            return ch

    def list_channels(self) -> list[dict]:
        with self._global_lock:
            result = []
            for ch in sorted(self.channels.values(), key=lambda c: c.name):
                arc = self.archive_path(ch.name)
                result.append({
                    "name": ch.name,
                    "record_count": ch.record_count,
                    "schema_paths": sorted(ch.schema.flat_paths().keys(),
                                          key=lambda p: [int(x) for x in p.split(".")]),
                    "storage_bytes": arc.stat().st_size if arc.exists() else 0,
                    "package_id": ch.package_id,
                    "created_at": ch.created_at,
                    "updated_at": ch.updated_at,
                })
            return result

    def delete_channel(self, name: str) -> None:
        ch = self.get_channel(name)
        with self.lock_for(name):
            arc = self.archive_path(name)
            if arc.exists():
                arc.unlink()
            for p in self.channels_dir.glob(f"{name}.arc.tmp-*"):
                try:
                    p.unlink()
                except OSError:
                    pass
            with self._global_lock:
                self.channels.pop(name, None)
                self.persist_state()
        with self._locks_guard:
            self._channel_locks.pop(name, None)

    # -- usage / PID-facing accounting ------------------------------------

    def storage_bytes(self) -> int:
        total = 0
        for root in (self.data_dir,):
            for dirpath, _dirnames, filenames in os.walk(root):
                for fn in filenames:
                    try:
                        total += (Path(dirpath) / fn).stat().st_size
                    except OSError:
                        pass
        return total

    def storage_block_bytes(self) -> int:
        """Disk blocks actually allocated (st_blocks * 512), directory view."""
        total = 0
        for dirpath, _dirnames, filenames in os.walk(self.data_dir):
            for fn in filenames:
                try:
                    st = (Path(dirpath) / fn).stat()
                    total += st.st_blocks * 512
                except OSError:
                    pass
        return total

    def channel_bytes(self, name: str) -> int:
        arc = self.archive_path(name)
        return arc.stat().st_size if arc.exists() else 0

    def volume_info(self) -> dict:
        usage = shutil.disk_usage(self.data_dir)
        used = self.storage_bytes()
        return {
            "data_dir": str(self.data_dir),
            "storage_bytes": used,
            "storage_mib": round(used / (1024 * 1024), 3),
            "allocated_blocks_bytes": self.storage_block_bytes(),
            "volume_total_bytes": usage.total,
            "volume_free_bytes": usage.free,
        }

    def volume_info_scoped(self, name: str) -> dict:
        """Volume accounting focused on one channel's single-file package."""
        arc = self.archive_path(name)
        size = arc.stat().st_size if arc.exists() else 0
        block_bytes = arc.stat().st_blocks * 512 if arc.exists() else 0
        info = self.volume_info()
        info.update({
            "channel": name,
            "package_file": str(arc.relative_to(self.data_dir)),
            "package_bytes": size,
            "package_mib": round(size / (1024 * 1024), 3),
            "package_allocated_blocks_bytes": block_bytes,
        })
        return info

    # -- import -------------------------------------------------------------

    def import_stream(self, name: str, body: bytes,
                     max_decompressed: int,
                     force_format: Optional[str] = None) -> dict:
        name = _validate_channel_name(name)
        existing = self.channels.get(name)
        root_map = existing.schema.root_children_map() if existing else {}

        # 1) Envelope + full structural/schema validation BEFORE any channel
        #    or file mutation, so a 422 leaves PID and all data untouched.
        pkg = self._parse_input(body, max_decompressed, force_format)
        record_count = validate_framed(pkg.region, root_map)

        # 2) Commit (implicitly creating the channel on first successful import).
        ch = self.get_or_create_channel(name)
        lock = self.lock_for(name)
        with lock:
            arc = self.archive_path(name)
            existed = arc.exists()
            if not existed:
                with open(arc, "wb") as f:
                    f.write(MAGIC + bytes([1, 0x00]))
                    f.flush()
                    os.fsync(f.fileno())
            region = pkg.region
            with open(arc, "ab") as f:
                for fr in iter_frames(region):
                    f.write(region[fr.start:fr.end])
                f.flush()
                os.fsync(f.fileno())

            ch.record_count += record_count
            ch.updated_at = _now_iso()
            if not ch.package_id:
                ch.package_id = f"PKG-{uuid.uuid4().hex[:16].upper()}"
            self.persist_state()
            trim_heap()
            return {
                "channel": name,
                "records_imported": record_count,
                "frames": record_count,
                "package_existed": existed,
                "storage_bytes": arc.stat().st_size,
                "package_id": ch.package_id,
                "compressed_input": pkg.compressed,
            }

    def _parse_input(self, body: bytes, max_decompressed: int,
                     force_format: Optional[str]):
        """Parse an upload according to explicit format or magic auto-detect."""
        fmt = (force_format or "auto").lower()
        if fmt in ("raw", "stream", "bin", "proto"):
            from .package import Package
            return Package(region=body, compressed=False,
                           region_length=None, trailing=b"", header_len=0)
        if fmt in ("package", "arc", "file", "wrap", "wrapper"):
            return parse_package(body, max_decompressed_bytes=max_decompressed,
                                 assume_package=True)
        return parse_package(body, max_decompressed_bytes=max_decompressed)

    def validate_only(self, body: bytes, channel: Optional[str],
                     max_decompressed: int,
                     force_format: Optional[str] = None) -> dict:
        root_map = {}
        if channel:
            ch = self.channels.get(channel)
            if ch is not None:
                root_map = ch.schema.root_children_map()
        pkg = self._parse_input(body, max_decompressed, force_format)
        count = validate_framed(pkg.region, root_map)
        return {"valid": True, "records": count,
                "compressed": pkg.compressed,
                "region_bytes": len(pkg.region)}

    # -- export -------------------------------------------------------------

    def open_export(self, name: str, fmt: str):
        """Open the canonical archive for streaming.

        Returns ``(file_object, length, is_package)``.  The caller streams
        exactly ``length`` bytes and closes the file.  Opening the file before
        responding gives a stable old inode even if an erase renames a new
        file mid-stream.
        """
        ch = self.get_channel(name)
        arc = self.archive_path(name)
        if not arc.exists():
            if fmt == "raw":
                import io
                return io.BytesIO(b""), 0, False
            import io
            return io.BytesIO(build_canonical_file(b"")), FIXED_HEADER_LEN, True
        f = open(arc, "rb")
        try:
            size = os.fstat(f.fileno()).st_size
            if fmt == "raw":
                f.seek(FIXED_HEADER_LEN)
                return f, max(0, size - FIXED_HEADER_LEN), False
            return f, size, True
        except Exception:
            f.close()
            raise

    # -- erase --------------------------------------------------------------

    def erase_path(self, name: str, path_str: str) -> dict:
        ch = self.get_channel(name)
        parts = parse_dotted_path(path_str)
        node = ch.schema.get_path_parts(parts)
        if node is None:
            raise not_found(
                f"未知已登记点号路径 {path_str!r}：只能抹除按通道登记过的路径",
                channel=name, path=path_str)

        lock = self.lock_for(name)
        with lock:
            arc = self.archive_path(name)
            if not arc.exists():
                return {"channel": name, "path": path_str,
                        "records_scanned": 0, "records_changed": 0,
                        "bytes_before": 0, "bytes_after": 0,
                        "storage_bytes": 0}

            data = arc.read_bytes()
            pkg = parse_package(data)
            # Stream frame boundaries instead of materializing 100k Frame
            # objects; pkg.region is a zero-copy memoryview into ``data``.
            new_region = bytearray()
            changed = 0
            scanned = 0
            for fr in iter_frames(pkg.region):
                record = pkg.region[fr.header_end:fr.end]  # memoryview slice
                new_record = erase_path_in_message(record, parts)
                # Erasing always drops at least one field encoding, so the
                # rebuilt record is strictly shorter when the path existed.
                if len(new_record) != fr.length:
                    changed += 1
                new_region.extend(_encode_len(len(new_record)))
                new_region.extend(new_record)
                scanned += 1

            new_size = FIXED_HEADER_LEN + len(new_region)
            tmp = self.channels_dir / (
                f".{name}.arc.tmp-{os.getpid()}-{threading.get_ident()}")
            try:
                with open(tmp, "wb") as f:
                    f.write(MAGIC + bytes([1, 0x00]))
                    f.write(new_region)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, arc)  # atomic on same filesystem
            except Exception:
                try:
                    tmp.unlink()
                except OSError:
                    pass
                raise

            ch.updated_at = _now_iso()
            self.persist_state()
            trim_heap()
            return {
                "channel": name,
                "path": path_str,
                "records_scanned": scanned,
                "records_changed": changed,
                "bytes_before": len(data),
                "bytes_after": new_size,
                "coexist_peak_estimate": len(data) + new_size,
                "storage_bytes": arc.stat().st_size,
                "package_id": ch.package_id,
            }

    # -- filter -------------------------------------------------------------

    def filter_scalar(self, name: str, path_str: str, op: str, value_raw: str,
                       limit: int) -> dict:
        ch = self.get_channel(name)
        parts = parse_dotted_path(path_str)
        node = ch.schema.get_path_parts(parts)
        if node is None:
            raise not_found(
                f"未知已登记点号路径 {path_str!r}：筛选路径必须先登记",
                channel=name, path=path_str)
        if node.type not in ("int", "string"):
            raise StoreError(422, "bad_params",
                              f"坏参：路径 {path_str} 类型为 {node.type}，"
                              f"标量筛选仅支持 int/string")

        op = (op or "eq").lower()
        if op not in ("eq", "ne", "gt", "gte", "lt", "lte", "contains"):
            raise StoreError(422, "bad_params",
                             f"坏参：不支持的比较运算符 {op!r}；"
                             f"可选 eq/ne/gt/gte/lt/lte/contains")

        if node.type == "int":
            try:
                target = int(value_raw)
            except (TypeError, ValueError):
                raise StoreError(422, "bad_params",
                                 f"坏参：整型筛选值必须是整数，收到 {value_raw!r}")
            if not (0 <= target <= (1 << 64) - 1):
                raise StoreError(422, "bad_params", "坏参：整型筛选值超出 uint64")
        else:
            target = value_raw.encode("utf-8")

        arc = self.archive_path(name)
        region = b""
        if arc.exists():
            pkg = parse_package(arc.read_bytes())
            region = pkg.region

        matches: list[dict] = []
        truncated = False
        for fr in iter_frames(region):
            record = region[fr.header_end:fr.end]  # memoryview slice
            found, last_value = extract_last_scalar(record, parts)
            if not found:
                continue
            if node.type == "int":
                hit = _compare_int(last_value, op, target)
                shown = last_value
            else:
                text = bytes(last_value)
                if op == "contains":
                    hit = target in text
                else:
                    try:
                        actual = text.decode("utf-8")
                        wanted = target.decode("utf-8")
                    except UnicodeDecodeError:
                        hit = False
                    else:
                        hit = _compare_str(actual, op, wanted)
                shown = text.decode("utf-8", errors="replace")
            if hit:
                matches.append({"index": fr.index, "value": shown})
                if len(matches) >= limit:
                    truncated = True
                    break
        return {
            "channel": name,
            "path": path_str,
            "type": node.type,
            "op": op,
            "value": value_raw if node.type == "int" else value_raw,
            "limit": limit,
            "count": len(matches),
            "truncated": truncated,
            "matches": matches,
            "pid": os.getpid(),
            "storage_bytes": self.channel_bytes(name),
        }


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _encode_len(n: int) -> bytes:
    from .wire import encode_varint
    return encode_varint(n)


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _validate_channel_name(name: str) -> str:
    if not isinstance(name, str):
        raise StoreError(422, "bad_params", "坏参：通道名必须是字符串")
    name = name.strip()
    if not name or len(name) > 64:
        raise StoreError(422, "bad_params", "坏参：通道名长度须在 1..64 之间")
    if name in (".", "..") or "/" in name or "\\" in name or "\x00" in name:
        raise StoreError(422, "bad_params",
                         f"坏参：通道名 {name!r} 含非法字符（禁止路径分隔符）")
    for ch in name:
        if ord(ch) < 0x20:
            raise StoreError(422, "bad_params", "坏参：通道名含控制字符")
    return name


def _compare_int(actual: int, op: str, target: int) -> bool:
    return {
        "eq": actual == target,
        "ne": actual != target,
        "gt": actual > target,
        "gte": actual >= target,
        "lt": actual < target,
        "lte": actual <= target,
    }[op]


def _compare_str(actual: str, op: str, target: str) -> bool:
    return {
        "eq": actual == target,
        "ne": actual != target,
        "gt": actual > target,
        "gte": actual >= target,
        "lt": actual < target,
        "lte": actual <= target,
    }[op]
