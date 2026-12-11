"""Stdlib-only HTTP server for the Solo Archive service.

Run directly::

    python -m soloarchive.server --data-dir /data --host 0.0.0.0 --port 8080

or via ``python soloarchive/server.py`` (the script bootstraps the package
path).  Optional ``--alt-port`` serves the same API on a second port (used by
Compose to also publish the conventional 8000 port).
"""

from __future__ import annotations

# Allow ``python /path/to/soloarchive/server.py`` as well as
# ``python -m soloarchive.server`` (Docker CMD).
if __package__ in (None, ""):
    import os as _os
    import sys as _sys
    _sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
    __package__ = "soloarchive"

import argparse
import json
import os
import resource
import signal
import sys
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Optional
from urllib.parse import parse_qs, unquote, urlsplit

from . import __version__
from .corpus import MIB
from .schema import SchemaConflict
from .store import Store, StoreError
from .wire import WireError

MAX_UPLOAD_BYTES = 64 * MIB
DEFAULT_MAX_DECOMPRESSED_MB = 64
FILTER_DEFAULT_LIMIT = 100
FILTER_MAX_LIMIT = 10_000

STARTED_AT = time.time()
SERVER_START_MONOTONIC = time.monotonic()


# ---------------------------------------------------------------------------
# Process / resource introspection ("PID 与卷占")
# ---------------------------------------------------------------------------

def read_rss_kib() -> tuple[int, int]:
    """Return (current VmRSS KiB, peak VmHWM KiB) from /proc/self/status."""
    rss = hwm = 0
    try:
        text = Path("/proc/self/status").read_text(encoding="ascii",
                                                    errors="ignore")
        for line in text.splitlines():
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1])
            elif line.startswith("VmHWM:"):
                hwm = int(line.split()[1])
    except OSError:
        usage = resource.getrusage(resource.RUSAGE_SELF)
        rss = hwm = usage.ru_maxrss  # KiB on Linux
    return rss, hwm


def process_status(store: Store) -> dict:
    rss_kib, hwm_kib = read_rss_kib()
    vol = store.volume_info()
    records = sum(c.record_count for c in store.channels.values())
    return {
        "ok": True,
        "service": "solo-archive",
        "format": "solo-arc/1",
        "version": __version__,
        "pid": os.getpid(),
        "ppid": os.getppid(),
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(STARTED_AT)),
        "uptime_seconds": round(time.monotonic() - SERVER_START_MONOTONIC, 2),
        "rss_bytes": rss_kib * 1024,
        "rss_mib": round(rss_kib / 1024, 2),
        "rss_peak_bytes": hwm_kib * 1024,
        "rss_peak_mib": round(hwm_kib / 1024, 2),
        "channels": len(store.channels),
        "records": records,
        **vol,
    }


INDEX_HTML = """<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<title>Solo Archive 留痕归档服务</title>
<style>body{font-family:system-ui,sans-serif;max-width:980px;margin:2rem auto;padding:0 1rem;color:#1a2233}
code,pre{background:#f4f6fa;border-radius:6px}code{padding:.1em .35em}pre{padding:.9rem;overflow:auto;font-size:13px;line-height:1.5}
h1{border-bottom:3px solid #2b6cb0;padding-bottom:.4rem}h2{margin-top:2rem;color:#2b6cb0}
table{border-collapse:collapse;width:100%;font-size:14px}td,th{border:1px solid #d5dbe7;padding:.45rem .6rem;text-align:left}
th{background:#f4f6fa}.ok{color:#15803d}.warn{color:#b45309}</style></head>
<body>
<h1>Solo Archive · 调用留痕归档服务</h1>
<p>varint 定界 proto3 流 → 单文件包（魔数 <code>SOLOARC1</code>），按通道登记 schema，
支持导入导出、标量末值筛选、PID/卷占查询与按点号路径持久抹除（自动重写外层长度，保留未知字段）。</p>
<p><a href="/api/status">/api/status</a> · <a href="/api/channels">/api/channels</a> ·
<a href="/api/health">/api/health</a></p>

<h2>核心端点</h2>
<table>
<tr><th>方法</th><th>路径</th><th>说明</th></tr>
<tr><td>GET</td><td><code>/api/health</code> · <code>/api/status</code> · <code>/api/pid</code> · <code>/api/usage</code></td><td>健康、PID、RSS 与卷占</td></tr>
<tr><td>POST</td><td><code>/api/channels</code></td><td>创建通道 <code>{"name":"trace"}</code></td></tr>
<tr><td>GET</td><td><code>/api/channels</code></td><td>通道列表与统计</td></tr>
<tr><td>GET</td><td><code>/api/channels/{ch}</code></td><td>通道详情 + schema</td></tr>
<tr><td>POST/PUT</td><td><code>/api/channels/{ch}/schema</code></td><td>登记/追加字段；body <code>{"fields":[{...}]}</code>，类型 int/string/bytes/message，支持 <code>path:"2.9"</code> 或嵌套 <code>fields</code></td></tr>
<tr><td>POST</td><td><code>/api/channels/{ch}/fields</code></td><td>登记单个字段描述</td></tr>
<tr><td>GET</td><td><code>/api/channels/{ch}/schema</code></td><td>已登记 schema（树 + 点号路径）</td></tr>
<tr><td>POST</td><td><code>/api/channels/{ch}/import</code></td><td>上传单文件包或裸 varint 流（<code>application/octet-stream</code>），全量校验后提交</td></tr>
<tr><td>POST</td><td><code>/api/validate</code></td><td>只校验不入库（可带 <code>?channel=</code>）</td></tr>
<tr><td>GET</td><td><code>/api/channels/{ch}/export</code></td><td>导出单文件包（默认魔数封装）；<code>?format=raw</code> 导出裸 varint 流</td></tr>
<tr><td>GET</td><td><code>/api/channels/{ch}/package</code> · <code>/stream</code></td><td>包 / 裸流别名</td></tr>
<tr><td>POST</td><td><code>/api/channels/{ch}/erase</code></td><td>按已登记点号路径持久抹除 <code>{"path":"2.9"}</code>（或 <code>{"paths":[...]}</code>）</td></tr>
<tr><td>GET/POST</td><td><code>/api/channels/{ch}/filter</code></td><td>按标量末值筛选 <code>?path=1&amp;op=eq&amp;value=12345</code></td></tr>
<tr><td>GET</td><td><code>/api/channels/{ch}/usage</code></td><td>通道字节数、记录数与 PID</td></tr>
<tr><td>DELETE</td><td><code>/api/channels/{ch}</code></td><td>删除通道及其单文件包</td></tr>
</table>

<h2>状态码</h2>
<table>
<tr><th>码</th><th>含义</th></tr>
<tr><td>200</td><td>成功（所有动作端点均返回 200）</td></tr>
<tr><td>404</td><td>未知通道 / 未登记点号路径</td></tr>
<tr><td>409</td><td>改旧号：同一字段路径以不同类型/名称重复登记</td></tr>
<tr><td>422</td><td>坏参、魔数错、截断、余尾、解压超限、超 64 位 varint、坏字段号、非法/失配线型、越父界、超 16 层、坏 UTF-8；响应含 <code>reason</code> 与中文 <code>message</code></td></tr>
</table>

<h2>包格式</h2>
<pre>魔数 8B "SOLOARC1" | 版本 1B=1 | 标志 1B (bit0 zlib, bit1 区域长度) | [varint 区域长度] | varint 定界 proto3 帧...</pre>
<p>未知字段按原始编码逐字节保留；抹除仅删除目标字段并重算所有受影响的长度前缀。数据目录由 Docker 卷持久化，重启后仍在。</p>
</body></html>
"""


class ArchiveHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "SoloArchive/1.0"
    store: Store = None  # injected by build_server
    max_decompressed: int = DEFAULT_MAX_DECOMPRESSED_MB * MIB

    # Quieter logs; errors still go to stderr via log_message override.
    def log_message(self, fmt, *args):  # noqa: A003 - stdlib signature
        sys.stderr.write(f"[http] {self.address_string()} {fmt % args}\n")

    # -- low-level response helpers ---------------------------------------

    def _send_json(self, status: int, payload: dict,
                   extra_headers: Optional[dict] = None) -> None:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Archive-Pid", str(os.getpid()))
        self.send_header("Cache-Control", "no-store")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def _send_error(self, status: int, reason: str, message: str,
                    **context) -> None:
        # Error paths may have skipped reading the request body (e.g. unknown
        # channel before JSON parsing); never reuse such a connection, or the
        # unread body bytes would be parsed as the next request line.
        self.close_connection = True
        payload = {
            "ok": False,
            "error": {"code": reason, "reason": reason,
                      "message": message, **context},
            "reason": reason,
            "code": reason,
            "detail": message,
            "message": message,
            "pid": os.getpid(),
        }
        self._send_json(status, payload)

    def _read_body(self) -> bytes:
        te = self.headers.get("Transfer-Encoding", "") or ""
        if "chunked" in te.lower():
            return self._read_chunked()
        cl = self.headers.get("Content-Length")
        if cl is None:
            return b""
        try:
            length = int(cl)
        except ValueError:
            raise StoreError(422, "bad_params", f"坏参：非法 Content-Length {cl!r}")
        if length < 0:
            raise StoreError(422, "bad_params", "坏参：负 Content-Length")
        if length > MAX_UPLOAD_BYTES:
            raise StoreError(422, "payload_too_large",
                             f"上传体 {length} 字节超过上限 {MAX_UPLOAD_BYTES} 字节"
                             f"（{MAX_UPLOAD_BYTES // MIB} MiB）")
        return self.rfile.read(length)

    def _read_chunked(self) -> bytes:
        out = bytearray()
        while True:
            size_line = self.rfile.readline(65536)
            if not size_line:
                break
            size_str = size_line.split(b";", 1)[0].strip()
            try:
                size = int(size_str, 16)
            except ValueError:
                raise StoreError(422, "bad_params", "坏参：非法 chunk 长度")
            if size == 0:
                self.rfile.readline()
                break
            out.extend(self.rfile.read(size))
            self.rfile.readline()  # CRLF
            if len(out) > MAX_UPLOAD_BYTES:
                raise StoreError(422, "payload_too_large", "chunked 上传超过上限")
        return bytes(out)

    def _read_json(self) -> dict:
        raw = self._read_body()
        if not raw:
            raise StoreError(422, "bad_params", "坏参：请求体为空，需要 JSON 对象")
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise StoreError(422, "bad_params",
                             f"坏参：JSON 解析失败：{exc}")
        if not isinstance(data, dict):
            raise StoreError(422, "bad_params", "坏参：JSON 请求体必须是对象")
        return data

    @property
    def query(self) -> dict:
        return {k: v[0] for k, v in parse_qs(urlsplit(self.path).query,
                                              keep_blank_values=True).items()}

    def _input_format(self, q: dict) -> Optional[str]:
        fmt = q.get("format") or self.headers.get("X-Archive-Format")
        if not fmt:
            ctype = (self.headers.get("Content-Type") or "").lower()
            if "x-solo-arc" in ctype or "application/x-solo-arc" in ctype:
                fmt = "package"
        return fmt

    @staticmethod
    def _export_format(q: dict, default: str = "package") -> str:
        fmt = (q.get("format") or default).lower()
        if fmt in ("raw", "stream", "bin", "proto"):
            return "raw"
        if fmt in ("package", "arc", "file", "wrap", "wrapper"):
            return "package"
        raise StoreError(422, "bad_params",
                         f"坏参：未知 export format={fmt!r}（raw/package）")

    def _channel_arg(self, match) -> str:
        name = unquote(match.group(1))
        return name

    # -- dispatch ----------------------------------------------------------

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch()

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch()

    def do_PUT(self) -> None:  # noqa: N802
        self._dispatch()

    def do_DELETE(self) -> None:  # noqa: N802
        self._dispatch()

    def _dispatch(self) -> None:
        try:
            parsed = urlsplit(self.path)
            path = unquote(parsed.path)
            path = _normalize_prefix(path)
            q = self.query
            self._route(self.command, path, q)
        except StoreError as exc:
            self._send_error(exc.status, exc.reason, exc.message, **exc.context)
        except SchemaConflict as exc:
            self._send_error(409, "field_number_conflict", str(exc),
                             path=exc.path, existing_type=exc.existing,
                             incoming_type=exc.incoming)
        except WireError as exc:
            self._send_error(422, exc.reason, exc.message, **exc.context)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        except Exception as exc:  # noqa: BLE001 - never leak a trace to client
            traceback.print_exc()
            try:
                self._send_error(500, "internal_error",
                                 f"服务内部错误：{exc}")
            except Exception:
                self.close_connection = True

    def _route(self, method: str, path: str, q: dict) -> None:
        st = self.store

        if path == "/" and method == "GET":
            body = INDEX_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if path in ("/health", "/healthz", "/ready") and method == "GET":
            self._send_json(200, {"ok": True, "status": "ok",
                                  "service": "solo-archive", "pid": os.getpid(),
                                  "time": time.time()})
            return

        if path in ("/status", "/stats", "/usage", "/api-status") and method == "GET":
            self._send_json(200, process_status(st))
            return

        if path in ("/pid",) and method == "GET":
            rss_kib, hwm_kib = read_rss_kib()
            self._send_json(200, {"ok": True, "pid": os.getpid(),
                                  "ppid": os.getppid(),
                                  "rss_bytes": rss_kib * 1024,
                                  "rss_peak_bytes": hwm_kib * 1024})
            return

        if path in ("/volume", "/volumes") and method == "GET":
            self._send_json(200, {"ok": True, "pid": os.getpid(),
                                  **st.volume_info()})
            return

        if path == "/channels":
            if method == "GET":
                self._send_json(200, {"ok": True, "channels": st.list_channels(),
                                      "pid": os.getpid()})
                return
            if method == "POST":
                data = self._read_json()
                name = data.get("name", data.get("channel"))
                if name is None:
                    raise StoreError(422, "bad_params",
                                     "坏参：创建通道需要 {'name': '通道名'}")
                ch = st.create_channel(str(name))
                self._send_json(200, {"ok": True, "channel": ch.name,
                                      "package_id": ch.package_id,
                                      "created_at": ch.created_at,
                                      "pid": os.getpid()})
                return

        m = _match(r"^/channels/([^/]+)$", path)
        if m:
            name = self._channel_arg(m)
            if method == "GET":
                ch = st.get_channel(name)
                self._send_json(200, {
                    "ok": True, "channel": ch.name,
                    "package_id": ch.package_id,
                    "record_count": ch.record_count,
                    "schema": ch.schema.to_state(),
                    "schema_paths": ch.schema.flat_paths(),
                    **st.volume_info_scoped(name),
                    "created_at": ch.created_at, "updated_at": ch.updated_at,
                    "pid": os.getpid()})
                return
            if method == "DELETE":
                st.delete_channel(name)
                self._send_json(200, {"ok": True, "deleted": name,
                                      "pid": os.getpid()})
                return

        m = _match(r"^/channels/([^/]+)/usage$", path)
        if m and method == "GET":
            name = self._channel_arg(m)
            ch = st.get_channel(name)
            rss_kib, hwm_kib = read_rss_kib()
            self._send_json(200, {"ok": True, "channel": name,
                                  "pid": os.getpid(),
                                  "process_rss_bytes": rss_kib * 1024,
                                  "process_rss_peak_bytes": hwm_kib * 1024,
                                  "record_count": ch.record_count,
                                  **st.volume_info_scoped(name)})
            return

        m = _match(r"^/channels/([^/]+)/schema$", path)
        if m:
            name = self._channel_arg(m)
            if method == "GET":
                ch = st.get_channel(name)
                self._send_json(200, {"ok": True, "channel": name,
                                      "schema": ch.schema.to_state(),
                                      "paths": ch.schema.flat_paths(),
                                      "pid": os.getpid()})
                return
            if method in ("POST", "PUT"):
                ch = st.get_or_create_channel(name)
                data = self._read_json()
                descriptors = data.get("fields", data.get("schema", data.get("items")))
                if descriptors is None and ("number" in data or "path" in data
                                           or "type" in data):
                    descriptors = [data]
                if not isinstance(descriptors, list) or not descriptors:
                    raise StoreError(422, "bad_params",
                                     "坏参：需要 {'fields': [字段描述, ...]} 非空数组")
                result = ch.schema.register_many(descriptors)
                ch.updated_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                st.persist_state()
                self._send_json(200, {"ok": True, "channel": name, **result,
                                     "schema": ch.schema.to_state(),
                                     "pid": os.getpid()})
                return

        m = _match(r"^/channels/([^/]+)/fields$", path)
        if m and method == "POST":
            name = self._channel_arg(m)
            ch = st.get_or_create_channel(name)
            data = self._read_json()
            result = ch.schema.register_many([data])
            st.persist_state()
            self._send_json(200, {"ok": True, "channel": name, **result,
                                   "schema": ch.schema.to_state(),
                                   "pid": os.getpid()})
            return

        m = _match(r"^/channels/([^/]+)/(?:import|ingest|upload|packages?|"
                   r"append-binary|records?|stream)$",
                   path)
        if m and method == "POST":
            name = self._channel_arg(m)
            body = self._read_body()
            if not body:
                raise StoreError(422, "bad_params",
                                 "坏参：导入请求体为空（需要单文件包或 varint 定界流）")
            result = st.import_stream(name, body, self.max_decompressed,
                                      force_format=self._input_format(q))
            self._send_json(200, {"ok": True, **result, "pid": os.getpid()})
            return

        if path == "/validate" and method == "POST":
            body = self._read_body()
            if not body:
                raise StoreError(422, "bad_params", "坏参：校验请求体为空")
            channel = q.get("channel") or self.headers.get("X-Channel")
            result = st.validate_only(body, channel, self.max_decompressed,
                                      force_format=self._input_format(q))
            self._send_json(200, {"ok": True, **result, "pid": os.getpid()})
            return

        m = _match(r"^/channels/([^/]+)/validate$", path)
        if m and method == "POST":
            name = self._channel_arg(m)
            body = self._read_body()
            result = st.validate_only(body, name, self.max_decompressed,
                                      force_format=self._input_format(q))
            self._send_json(200, {"ok": True, "channel": name, **result,
                                   "pid": os.getpid()})
            return

        m = _match(r"^/channels/([^/]+)/(export|package|stream|download)$", path)
        if m and method == "GET":
            name = self._channel_arg(m)
            kind = m.group(2)
            default_fmt = "raw" if kind == "stream" else "package"
            fmt = self._export_format(q, default_fmt)
            self._handle_export(name, fmt)
            return

        m = _match(r"^/channels/([^/]+)/(erase|redact|purge|remove-field|delete-field)$",
                   path)
        if m and method == "POST":
            name = self._channel_arg(m)
            data = self._read_json()
            paths = data.get("paths")
            if paths is None:
                paths = [data.get("path", data.get("field", data.get("dotted_path")))]
            if isinstance(paths, str):
                paths = [paths]
            if not isinstance(paths, list) or not paths or any(
                    p is None for p in paths):
                raise StoreError(422, "bad_params",
                                 "坏参：抹除需要 {'path': '2.9'} 或 {'paths': ['2.9']}")
            results = [st.erase_path(name, str(p)) for p in paths]
            self._send_json(200, {"ok": True, "channel": name,
                                  "erase": results if len(results) > 1 else results[0],
                                  "results": results,
                                  "pid": os.getpid()})
            return

        m = _match(r"^/channels/([^/]+)/(filter|query|records|search)$", path)
        if m and method in ("GET", "POST"):
            name = self._channel_arg(m)
            if method == "POST":
                data = self._read_json()
                path_str = data.get("path", data.get("field"))
                op = data.get("op", "eq")
                value = data.get("value", data.get("target"))
                limit = int(data.get("limit", FILTER_DEFAULT_LIMIT))
            else:
                path_str = q.get("path", q.get("field"))
                op = q.get("op", "eq")
                value = q.get("value", q.get("v"))
                try:
                    limit = int(q.get("limit", FILTER_DEFAULT_LIMIT))
                except ValueError:
                    raise StoreError(422, "bad_params", "坏参：limit 必须是整数")
            if path_str is None or value is None:
                raise StoreError(422, "bad_params",
                                 "坏参：筛选需要 path 与 value，例如 ?path=1&op=eq&value=123")
            limit = max(1, min(limit, FILTER_MAX_LIMIT))
            result = st.filter_scalar(name, str(path_str), str(op),
                                      str(value), limit)
            self._send_json(200, {"ok": True, **result})
            return

        # Alias-style top-level routes for compatibility.
        m = _match(r"^/import/([^/]+)$", path)
        if m and method == "POST":
            name = self._channel_arg(m)
            body = self._read_body()
            result = st.import_stream(name, body, self.max_decompressed,
                                      force_format=self._input_format(q))
            self._send_json(200, {"ok": True, **result, "pid": os.getpid()})
            return

        m = _match(r"^/export/([^/]+)$", path)
        if m and method == "GET":
            name = self._channel_arg(m)
            self._handle_export(name, "package")
            return

        # -- Top-level aliases that take the channel as a parameter ---------
        if path in ("/schema", "/register", "/fields") and method == "POST":
            data = self._read_json()
            ch_name = data.get("channel") or data.get("channel_name") or q.get("channel")
            if not ch_name:
                raise StoreError(422, "bad_params",
                                 "坏参：登记 schema 需要 {'channel': '通道名', 'fields': [...]}")
            ch = st.get_or_create_channel(str(ch_name))
            descriptors = data.get("fields", data.get("schema", data.get("items")))
            if descriptors is None and ("number" in data or "path" in data
                                         or "type" in data):
                descriptors = [data]
            if not isinstance(descriptors, list) or not descriptors:
                raise StoreError(422, "bad_params",
                                 "坏参：需要 {'fields': [字段描述, ...]} 非空数组")
            result = ch.schema.register_many(descriptors)
            st.persist_state()
            self._send_json(200, {"ok": True, "channel": ch.name, **result,
                                  "pid": os.getpid()})
            return

        if path in ("/import", "/ingest", "/upload") and method == "POST":
            ch_name = q.get("channel") or self.headers.get("X-Channel")
            if not ch_name:
                raise StoreError(422, "bad_params",
                                 "坏参：顶层导入需要 ?channel=通道名 或 X-Channel 头")
            body = self._read_body()
            if not body:
                raise StoreError(422, "bad_params",
                                 "坏参：导入请求体为空（需要单文件包或 varint 定界流）")
            result = st.import_stream(str(ch_name), body, self.max_decompressed,
                                      force_format=self._input_format(q))
            self._send_json(200, {"ok": True, **result, "pid": os.getpid()})
            return

        if path == "/export" and method == "GET":
            ch_name = q.get("channel") or self.headers.get("X-Channel")
            if not ch_name:
                raise StoreError(422, "bad_params",
                                 "坏参：顶层导出需要 ?channel=通道名")
            self._handle_export(str(ch_name), self._export_format(q, "package"))
            return

        if path in ("/erase", "/redact", "/purge") and method == "POST":
            data = self._read_json()
            ch_name = data.get("channel") or q.get("channel")
            if not ch_name:
                raise StoreError(422, "bad_params",
                                 "坏参：抹除需要 channel 与 path，例如 "
                                 "{'channel': 'trace', 'path': '2.9'}")
            paths = data.get("paths")
            if paths is None:
                paths = [data.get("path", data.get("field"))]
            if isinstance(paths, str):
                paths = [paths]
            if not isinstance(paths, list) or not paths or any(p is None for p in paths):
                raise StoreError(422, "bad_params",
                                 "坏参：需要 {'channel':..., 'path': '2.9'}")
            results = [st.erase_path(str(ch_name), str(p)) for p in paths]
            self._send_json(200, {"ok": True, "channel": str(ch_name),
                                  "erase": results if len(results) > 1 else results[0],
                                  "results": results, "pid": os.getpid()})
            return

        if path == "/filter" and method in ("GET", "POST"):
            if method == "POST":
                data = self._read_json()
                ch_name = data.get("channel")
                path_str = data.get("path", data.get("field"))
                op = data.get("op", "eq")
                value = data.get("value", data.get("target"))
                limit = int(data.get("limit", FILTER_DEFAULT_LIMIT))
            else:
                ch_name = q.get("channel")
                path_str = q.get("path", q.get("field"))
                op = q.get("op", "eq")
                value = q.get("value", q.get("v"))
                try:
                    limit = int(q.get("limit", FILTER_DEFAULT_LIMIT))
                except ValueError:
                    raise StoreError(422, "bad_params", "坏参：limit 必须是整数")
            if not ch_name:
                raise StoreError(422, "bad_params", "坏参：筛选需要 ?channel= 通道名")
            if path_str is None or value is None:
                raise StoreError(422, "bad_params",
                                 "坏参：筛选需要 path 与 value")
            limit = max(1, min(limit, FILTER_MAX_LIMIT))
            result = st.filter_scalar(str(ch_name), str(path_str), str(op),
                                      str(value), limit)
            self._send_json(200, {"ok": True, **result})
            return

        if path == "/metrics" and method == "GET":
            self._send_json(200, process_status(st))
            return

        self._send_error(404, "not_found",
                          f"未找到端点 {method} {path}；参见 GET / 的 API 目录",
                          method=method, path=path)

    # -- streaming export ---------------------------------------------------

    def _handle_export(self, name: str, fmt: str) -> None:
        f, length, is_package = self.store.open_export(name, fmt)
        try:
            self.send_response(200)
            ctype = ("application/octet-stream" if fmt == "raw"
                     else "application/x-solo-arc")
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(length))
            self.send_header("Content-Disposition",
                             f'attachment; filename="{name}.{"arc" if fmt == "package" else "bin"}"')
            self.send_header("X-Archive-Format", "solo-arc/1")
            self.send_header("X-Export-Format", fmt)
            self.send_header("X-Archive-Pid", str(os.getpid()))
            self.end_headers()
            remaining = length
            while remaining > 0:
                chunk = f.read(min(64 * 1024, remaining))
                if not chunk:
                    break
                self.wfile.write(chunk)
                self.wfile.flush()
                remaining -= len(chunk)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        finally:
            try:
                f.close()
            except OSError:
                pass


def _match(pattern: str, path: str):
    import re
    return re.match(pattern, path)


def _normalize_prefix(path: str) -> str:
    import re
    path = re.sub(r"^/(?:api/v1|api|v1)(?=/|$)", "", path)
    if not path.startswith("/"):
        path = "/" + path
    return path or "/"


# ---------------------------------------------------------------------------
# Server bootstrap
# ---------------------------------------------------------------------------

def build_server(store: Store, host: str, port: int,
                 max_decompressed_mb: int) -> ThreadingHTTPServer:
    handler = type("BoundArchiveHandler", (ArchiveHandler,),
                   {"store": store,
                    "max_decompressed": max_decompressed_mb * MIB})
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True
    httpd.allow_reuse_address = True
    return httpd


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Solo Archive trace archive service")
    parser.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int,
                        default=int(os.environ.get("PORT", "8080")))
    parser.add_argument("--alt-port", type=int,
                        default=int(os.environ.get("ALT_PORT", "0") or "0"))
    parser.add_argument("--data-dir",
                        default=os.environ.get("DATA_DIR", "./data"))
    parser.add_argument("--max-decompressed-mb", type=int,
                        default=int(os.environ.get("ARCHIVE_MAX_DECOMPRESSED_MB",
                                                  str(DEFAULT_MAX_DECOMPRESSED_MB))))
    args = parser.parse_args(argv)

    store = Store(args.data_dir)
    servers = [build_server(store, args.host, args.port,
                            args.max_decompressed_mb)]
    if args.alt_port and args.alt_port != args.port:
        servers.append(build_server(store, args.host, args.alt_port,
                                    args.max_decompressed_mb))

    urls = ", ".join(f"http://{args.host}:{s.server_address[1]}" for s in servers)
    sys.stderr.write(f"[solo-archive] data_dir={args.data_dir} pid={os.getpid()} "
                     f"listening on {urls}\n")
    sys.stderr.flush()

    stop_event = threading.Event()

    def _shutdown(signum, frame):  # noqa: ARG001
        stop_event.set()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    threads = [threading.Thread(target=s.serve_forever, name=f"http-{i}",
                                daemon=True)
               for i, s in enumerate(servers)]
    for t in threads:
        t.start()
    try:
        while not stop_event.wait(0.2):
            pass
    finally:
        for s in servers:
            s.shutdown()
            s.server_close()
        sys.stderr.write("[solo-archive] stopped\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
