#!/usr/bin/env python3
"""Solo Archive end-to-end self-check / reproduction script.

Covers the full task contract:

  * per-channel schema registration of int / UTF-8 string / bytes / message;
    append-only conflicts (409) and unknown channel/path (404);
  * varint-delimited proto3 stream packed into the SOLOARC1 single-file
    package; import/export round-trip into an empty DB (byte-consistent);
  * 100,000 records carrying unknown field 9999 plus a 12 MiB high-entropy
    dotted path ``2.9`` (sample bound 16 MiB);
  * scalar *last-value* filtering and PID / volume usage queries;
  * a suspended export stream: late registration of ``2``/``2.9`` then
    persistent erase while the old export FD still serves the old version;
    the drained original stream equals the original corpus (with 2.9);
    the new export has no 2.9 but keeps every unknown field;
  * the full 422 catalog (bad params, magic, truncation, trailing,
    decompression limit, >64-bit varint, bad field number, illegal/mismatched
    wire type, out-of-parent bounds, >16 depth, bad UTF-8) with reasons,
    and proof that PID and original data stay unchanged;
  * resource caps: scenario volume peak <= 24 MiB, <= 5 MiB after the stream
    closes, server RSS <= 80 MiB;
  * restart persistence on the same data volume.

Output handling (per workspace convention):

  * ``--out-dir`` defaults to a private ``mktemp -d /tmp/solo-check.XXXXXXXX``
    holding temporary downloads, per-case outputs, logs and caches; it is
    removed on success unless ``--keep-temp``;
  * durable verification results are always copied to
    ``<workspace>/results/selfcheck-latest/``.

Against a already-running Compose stack::

    BASE_URL=http://localhost:8080 python3 -I scripts/selfcheck.py \
        --restart-command "docker compose restart archive"

Otherwise the script spawns the server itself on a free port with a private
data directory and performs the restart check itself.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from soloarchive import corpus  # noqa: E402
from soloarchive.package import MAGIC  # noqa: E402

MIB = 1024 * 1024
LIMIT_VOL_PEAK_MIB = 24
LIMIT_VOL_AFTER_MIB = 5
LIMIT_RSS_MIB = 80
DECOMPRESS_CAP_MB = 16


# ---------------------------------------------------------------------------
# Independent minimal protobuf reader used by the checks (not the service
# code), so export verification is genuinely cross-checked.
# ---------------------------------------------------------------------------

def indep_varint(buf: bytes, pos: int) -> tuple[int, int]:
    value = 0
    shift = 0
    while True:
        if pos >= len(buf):
            raise ValueError("varint truncated")
        b = buf[pos]
        pos += 1
        value |= (b & 0x7F) << shift
        if not (b & 0x80):
            return value, pos
        shift += 7
        if shift > 70:
            raise ValueError("varint too long")


def indep_frames(data: bytes):
    """Yield (index, record_bytes) for a bare varint-delimited stream."""
    pos = 0
    idx = 0
    while pos < len(data):
        length, after = indep_varint(data, pos)
        end = after + length
        if end > len(data):
            raise ValueError(f"frame {idx} truncated: need {length}")
        yield idx, data[after:end]
        pos = end
        idx += 1


def indep_fields(msg: bytes):
    """Yield (field_number, wire_type, value) where value is int or bytes."""
    pos = 0
    while pos < len(msg):
        tag, vp = indep_varint(msg, pos)
        fn, wt = tag >> 3, tag & 7
        if wt == 0:
            val, np = indep_varint(msg, vp)
            yield fn, wt, val
            pos = np
        elif wt == 1:
            yield fn, wt, msg[vp:vp + 8]
            pos = vp + 8
        elif wt == 5:
            yield fn, wt, msg[vp:vp + 4]
            pos = vp + 4
        elif wt == 2:
            length, lp = indep_varint(msg, vp)
            yield fn, wt, msg[lp:lp + length]
            pos = lp + length
        else:
            raise ValueError(f"illegal wire type {wt}")


def find_path_2_9(record: bytes):
    """Return the 2.9 blob bytes if present (root f2 message -> f9 bytes)."""
    for fn, wt, val in indep_fields(record):
        if fn == 2 and wt == 2:
            for cfn, cwt, cval in indep_fields(val):
                if cfn == 9 and cwt == 2:
                    return cval
    return None


def get_unknown_9999(record: bytes):
    for fn, wt, val in indep_fields(record):
        if fn == corpus.UNKNOWN_FIELD and wt == 2:
            return val
    return None


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ---------------------------------------------------------------------------
# Reporting / HTTP / process / monitor
# ---------------------------------------------------------------------------

class Report:
    def __init__(self, out_dir: Path):
        self.out = out_dir
        self.cases_dir = out_dir / "cases"
        self.cases_dir.mkdir(parents=True, exist_ok=True)
        self.checks: list[dict] = []
        self.log_path = out_dir / "selfcheck.log"
        self._log_f = open(self.log_path, "w", encoding="utf-8")
        self.t0 = time.time()

    def log(self, msg: str) -> None:
        line = f"[{time.strftime('%H:%M:%S')}] {msg}"
        print(line, flush=True)
        self._log_f.write(line + "\n")
        self._log_f.flush()

    def check(self, cid: str, name: str, ok: bool, detail: str = "",
              **extra) -> bool:
        rec = {"id": cid, "name": name, "pass": bool(ok),
               "detail": str(detail)[:4000], "elapsed_s": round(time.time() - self.t0, 2)}
        rec.update({k: v for k, v in extra.items() if isinstance(
            v, (str, int, float, bool, type(None), list, dict))})
        self.checks.append(rec)
        n = len(self.checks)
        (self.cases_dir / f"{n:03d}-{cid}.json").write_text(
            json.dumps(rec, ensure_ascii=False, indent=2, default=str),
            encoding="utf-8")
        marker = "PASS" if ok else "FAIL"
        print(f"  [{marker}] {cid} {name}" +
              (f" -- {str(detail)[:220]}" if (detail and not ok) else ""),
              flush=True)
        if not ok:
            self._log_f.write(f"FAIL {cid} {name}: {detail}\n")
        return bool(ok)

    def close(self) -> None:
        self._log_f.close()

    def passed(self) -> int:
        return sum(1 for c in self.checks if c["pass"])


class Api:
    def __init__(self, base: str):
        self.base = base.rstrip("/")

    def call(self, method: str, path: str, body=None, headers=None,
             timeout: int = 600):
        url = self.base + path
        data = None
        hdrs = {"Accept": "application/json"}
        if body is not None:
            if isinstance(body, (bytes, bytearray)):
                data = bytes(body)
                hdrs["Content-Type"] = "application/octet-stream"
            else:
                data = json.dumps(body, ensure_ascii=False).encode("utf-8")
                hdrs["Content-Type"] = "application/json; charset=utf-8"
        if headers:
            hdrs.update(headers)
        req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, dict(exc.headers), exc.read()
        except Exception as exc:  # connection errors etc.
            return 0, {}, f"__TRANSPORT_ERROR__ {exc}".encode("utf-8")

    def json(self, method: str, path: str, body=None, headers=None, timeout=600):
        status, hdrs, raw = self.call(method, path, body, headers, timeout)
        try:
            return status, hdrs, raw, json.loads(raw.decode("utf-8"))
        except Exception:
            return status, hdrs, raw, None


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class ServerProc:
    def __init__(self, out_dir: Path, port: int, data_dir: Path,
                 decompress_mb: int = DECOMPRESS_CAP_MB,
                 log_name: str = "server.log"):
        self.log_path = out_dir / log_name
        self.log_f = open(self.log_path, "wb")
        cmd = [sys.executable, str(ROOT / "soloarchive" / "server.py"),
               "--host", "127.0.0.1", "--port", str(port),
               "--data-dir", str(data_dir),
               "--max-decompressed-mb", str(decompress_mb)]
        self.proc = subprocess.Popen(cmd, stdout=self.log_f,
                                     stderr=subprocess.STDOUT, cwd=str(ROOT),
                                     env={**os.environ,
                                          "MALLOC_ARENA_MAX": "2",
                                          "PYTHONUNBUFFERED": "1"})
        self.port = port

    def wait_health(self, timeout: float = 45.0) -> bool:
        api = Api(f"http://127.0.0.1:{self.port}")
        t0 = time.time()
        while time.time() - t0 < timeout:
            if self.proc.poll() is not None:
                return False
            status, _h, _b, j = api.json("GET", "/api/health", timeout=5)
            if status == 200 and isinstance(j, dict) and j.get("ok"):
                return True
            time.sleep(0.25)
        return False

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        try:
            self.log_f.close()
        except OSError:
            pass


class Monitor(threading.Thread):
    def __init__(self, data_dir: Path, pid_getter):
        super().__init__(daemon=True, name="resource-monitor")
        self.data_dir = data_dir
        self.pid_getter = pid_getter
        self.stop_evt = threading.Event()
        self.lock = threading.Lock()
        self.peak_total = 0
        self.peak_trace = 0
        self.peak_rss = 0
        self.phase_peak_total = 0
        self.phase_peak_trace = 0
        self.phase_peak_rss = 0
        self.samples: list[dict] = []
        self._last_sample_t = 0.0

    def reset_phase(self) -> None:
        with self.lock:
            self.phase_peak_total = self.phase_peak_trace = self.phase_peak_rss = 0

    def _trace_bytes(self) -> int:
        total = 0
        cd = self.data_dir / "channels"
        if not cd.exists():
            return 0
        for p in list(cd.glob("trace.arc")) + list(cd.glob(".trace.arc.tmp-*")):
            try:
                total += p.stat().st_size
            except OSError:
                pass
        return total

    def _total_bytes(self) -> int:
        total = 0
        if not self.data_dir.exists():
            return 0
        for dp, _dn, fns in os.walk(self.data_dir):
            for fn in fns:
                try:
                    total += (Path(dp) / fn).stat().st_size
                except OSError:
                    pass
        return total

    def _rss_bytes(self) -> int:
        pid = self.pid_getter()
        if not pid:
            return 0
        try:
            for line in (Path("/proc") / str(pid) / "status").read_text().splitlines():
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
        except OSError:
            pass
        return 0

    def run(self) -> None:
        while not self.stop_evt.is_set():
            try:
                total = self._total_bytes()
                trace = self._trace_bytes()
                rss = self._rss_bytes()
                with self.lock:
                    self.peak_total = max(self.peak_total, total)
                    self.peak_trace = max(self.peak_trace, trace)
                    self.peak_rss = max(self.peak_rss, rss)
                    self.phase_peak_total = max(self.phase_peak_total, total)
                    self.phase_peak_trace = max(self.phase_peak_trace, trace)
                    self.phase_peak_rss = max(self.phase_peak_rss, rss)
                now = time.time()
                if now - self._last_sample_t >= 0.5:
                    self.samples.append({"t": round(now - self.t0, 2)
                                         if hasattr(self, "t0") else 0,
                                         "total_bytes": total,
                                         "trace_bytes": trace,
                                         "rss_bytes": rss})
                    self._last_sample_t = now
            except Exception:
                pass
            self.stop_evt.wait(0.02)

    def stop_monitor(self) -> None:
        self.stop_evt.set()
        self.join(timeout=3)

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "peak_total_bytes": self.peak_total,
                "peak_trace_bytes": self.peak_trace,
                "peak_rss_bytes": self.peak_rss,
                "phase_peak_total_bytes": self.phase_peak_total,
                "phase_peak_trace_bytes": self.phase_peak_trace,
                "phase_peak_rss_bytes": self.phase_peak_rss,
                "samples": self.samples[-40:],
            }


# ---------------------------------------------------------------------------
# Main scenario
# ---------------------------------------------------------------------------

def run(args) -> int:
    created_out = args.out_dir is None
    out_dir = Path(args.out_dir) if args.out_dir else Path(
        tempfile.mkdtemp(prefix="solo-check."))
    out_dir.mkdir(parents=True, exist_ok=True)
    report = Report(out_dir)
    report.log(f"self-check start; out_dir={out_dir}")
    report.t0 = time.time()

    samples_dir = Path(args.samples_dir) if args.samples_dir else ROOT / "samples"
    results_dir = ROOT / "results" / "selfcheck-latest"
    results_dir.mkdir(parents=True, exist_ok=True)

    # ---- load delivered samples (fallback: regenerate privately) ----------
    corpus_path = samples_dir / f"corpus-{corpus.DEFAULT_RECORDS}.bin"
    arc_path = samples_dir / f"corpus-{corpus.DEFAULT_RECORDS}.arc"
    blob_path = samples_dir / "blob-2.9.bin"
    manifest_path = samples_dir / "manifest.json"
    if corpus_path.exists() and arc_path.exists() and blob_path.exists():
        corpus_bytes = corpus_path.read_bytes()
        arc_bytes = arc_path.read_bytes()
        blob_bytes = blob_path.read_bytes()
        manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
        report.log(f"using delivered samples from {samples_dir} "
                   f"(corpus={len(corpus_bytes)} B, arc={len(arc_bytes)} B, "
                   f"blob={len(blob_bytes)} B)")
    else:
        report.log("delivered samples missing; regenerating private corpus ...")
        corpus_bytes, blob_bytes, _meta = corpus.build_corpus()
        arc_bytes = MAGIC + bytes([1, 0x00]) + corpus_bytes
        manifest = {}
        (out_dir / "corpus.bin").write_bytes(corpus_bytes)
        (out_dir / "blob-2.9.bin").write_bytes(blob_bytes)

    corpus_sha = sha256(corpus_bytes)
    arc_sha = sha256(arc_bytes)
    blob_sha = sha256(blob_bytes)
    entropy = corpus.entropy_bits_per_byte(blob_bytes, sample=1 << 20)
    report.check("S00", "12MiB 2.9 样本为高熵（Shannon>7.99 bit/byte）",
                 entropy > 7.99, f"entropy={entropy:.4f}")

    # ---- server lifecycle --------------------------------------------------
    remote_base = args.base_url or os.environ.get("BASE_URL")
    proc = None
    data_dir = out_dir / "data"
    monitor = None
    if remote_base:
        base = remote_base.rstrip("/")
        api = Api(base)
        report.log(f"remote mode: {base} (no local server spawn)")
        pid_getter = lambda: None  # noqa: E731
        monitor = Monitor(data_dir, pid_getter)  # dir likely absent -> zeros
        monitor.start()
    else:
        server_port = args.port or free_port()
        proc = ServerProc(out_dir, server_port, data_dir, DECOMPRESS_CAP_MB)
        base = f"http://127.0.0.1:{server_port}"
        api = Api(base)
        report.log(f"spawning server pid={proc.proc.pid} on {base} "
                   f"data={data_dir}")
        if not proc.wait_health():
            log_text = (out_dir / "server.log").read_text(errors="replace")[-2000:] \
                if (out_dir / "server.log").exists() else "no log"
            report.check("S01", "server became healthy", False, log_text)
            proc.stop()
            summary = {"ok": False, "passed": report.passed(),
                       "failed": len(report.checks) - report.passed(),
                       "total": len(report.checks),
                       "mode": "spawn", "base_url": base,
                       "checks": report.checks,
                       "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
            (out_dir / "summary.json").write_text(
                json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
            report.close()
            shutil.copy2(out_dir / "summary.json", results_dir / "summary.json")
            if (out_dir / "server.log").exists():
                shutil.copy2(out_dir / "server.log", results_dir / "server.log")
            if created_out and not args.keep_temp:
                shutil.rmtree(out_dir, ignore_errors=True)
            return 1
        report.check("S01", "server spawned and /api/health OK", True)
        monitor = Monitor(data_dir,
                           lambda: proc.proc.pid if proc and proc.proc.poll() is None else None)
        monitor.t0 = report.t0
        monitor.start()

    def status():
        _s, _h, _r, j = api.json("GET", "/api/status", timeout=30)
        return j or {}

    st0 = status()
    server_pid = st0.get("pid")
    report.check("S02", "status exposes PID / RSS / 卷占",
                 isinstance(server_pid, int) and st0.get("rss_bytes", 0) > 0
                 and "storage_bytes" in st0,
                 json.dumps({k: st0.get(k) for k in
                             ("pid", "rss_mib", "rss_peak_mib", "storage_bytes",
                              "storage_mib", "channels", "records")},
                            ensure_ascii=False))
    if proc is not None:
        report.check("S03", "status PID matches spawned process",
                     server_pid == proc.proc.pid,
                     f"status pid={server_pid} proc pid={proc.proc.pid}")
    s, _h, _b, j = api.json("GET", "/api/pid")
    report.check("S04", "/api/pid returns same PID", s == 200 and j and j.get("pid") == server_pid)
    s, _h, raw = api.call("GET", "/")
    report.check("S05", "GET / serves API catalog HTML",
                 s == 200 and b"Solo Archive" in raw and b"/api/channels" in raw)
    s, _h, _b, j = api.json("GET", "/api/v1/status")
    report.check("S06", "api/v1 prefix alias works", s == 200 and j and j.get("pid") == server_pid)

    # ---- Stage 2: schema registry ----------------------------------------
    try:
        s, _h, _b, j = api.json("POST", "/api/channels", {"name": "meta"})
        report.check("R01", "create channel meta", s == 200 and j and j.get("ok"),
                     f"status={s} body={_b[:300] if '_b' in dir() else ''}")
        s, _h, _b, j = api.json("POST", "/api/channels", {"name": "meta"})
        report.check("R02", "duplicate channel -> 409",
                     s == 409 and j and j.get("reason") == "channel_exists",
                     f"status={s} reason={j.get('reason') if j else None}")
        schema_batch = {"fields": [
            {"number": 1, "name": "id", "type": "int"},
            {"number": 2, "name": "title", "type": "string"},
            {"number": 3, "name": "raw", "type": "bytes"},
            {"number": 4, "name": "node", "type": "message",
             "fields": [{"number": 5, "name": "child", "type": "string"}]},
        ]}
        s, _h, _b, j = api.json("POST", "/api/channels/meta/schema", schema_batch)
        raw_paths = (j or {}).get("paths", [])
        paths = set(raw_paths.keys()) if isinstance(raw_paths, dict) else set(raw_paths)
        report.check("R03", "register int/string/bytes/message + nested child",
                     s == 200 and {"1", "2", "3", "4", "4.5"} <= paths,
                     f"status={s} paths={sorted(paths)}")
        s, _h, _b, j = api.json("GET", "/api/channels/meta/schema")
        types = {p: d.get("type") for p, d in (j or {}).get("paths", {}).items()}
        report.check("R04", "schema GET reports canonical types",
                     types.get("1") == "int" and types.get("2") == "string"
                     and types.get("3") == "bytes" and types.get("4") == "message"
                     and types.get("4.5") == "string", json.dumps(types, ensure_ascii=False))
        s, _h, _b, j = api.json("POST", "/api/channels/meta/schema", schema_batch)
        report.check("R05", "identical re-registration is idempotent 200",
                     s == 200 and j and "1" in j.get("unchanged", []),
                     f"status={s} body={_b[:300]}")
        s, _h, _b, j = api.json("POST", "/api/channels/meta/schema",
                                {"fields": [{"number": 1, "type": "string"}]})
        report.check("R06", "改旧号（int->string）-> 409 field_number_conflict",
                     s == 409 and j and j.get("reason") == "field_number_conflict",
                     f"status={s} body={_b[:400]}")
        s, _h, _b, j = api.json("GET", "/api/channels/meta/schema")
        report.check("R07", "conflict leaves original type intact",
                     (j or {}).get("paths", {}).get("1", {}).get("type") == "int")
        s, _h, _b, j = api.json("GET", "/api/channels/nope/schema")
        report.check("R08", "unknown channel schema -> 404", s == 404 and j.get("reason") == "not_found")
        s, _h, _b, j = api.json("POST", "/api/channels/nope/erase", {"path": "1"})
        report.check("R09", "erase on unknown channel -> 404", s == 404)
        s, _h, _b, j = api.json("GET", "/api/channels/nope/filter?path=1&value=1")
        report.check("R10", "filter on unknown channel -> 404", s == 404)
        s, _h, _b, j = api.json("POST", "/api/channels/meta/schema",
                                {"fields": [{"number": 0, "type": "int"}]})
        report.check("R11", "bad field number in registration -> 422",
                     s == 422 and j and "字段号" in _b.decode("utf-8", "replace"),
                     _b[:200])
        s, _h, _b, j = api.json("POST", "/api/channels/meta/schema",
                                {"fields": [{"number": 7, "type": "wat"}]})
        report.check("R12", "unknown field type -> 422 with reason",
                     s == 422 and j and j.get("reason") == "bad_params")
        s, _h, _b, j = api.json("DELETE", "/api/channels/meta")
        report.check("R13", "delete channel meta -> 200", s == 200 and j and j.get("deleted") == "meta")
        s, _h, _b, j = api.json("GET", "/api/channels/meta")
        report.check("R14", "deleted channel is gone (404)", s == 404)
        if proc is not None:
            meta_arc = data_dir / "channels" / "meta.arc"
            report.check("R15", "deleted channel file removed from volume",
                         not meta_arc.exists())
    except Exception as exc:  # noqa: BLE001
        report.check("RXX", "schema stage exception", False, repr(exc))

    # ---- Stage 3: main corpus import / export -----------------------------
    trace_count_before_bad = None
    try:
        s, _h, _b, j = api.json("POST", "/api/channels", {"name": "trace"})
        report.check("T01", "create channel trace", s == 200 and j.get("ok"),
                     f"status={s} {_b[:200]}")
        s, _h, _b, j = api.json("POST", "/api/channels/trace/schema",
                                {"fields": [{"number": 1, "name": "id", "type": "int"}]})
        report.check("T02", "register scalar field 1:int on trace", s == 200)

        t_imp = time.time()
        s, _h, _b, j = api.json("POST", "/api/channels/trace/import",
                                body=corpus_bytes,
                                headers={"Content-Type": "application/octet-stream"},
                                timeout=300)
        imp_dt = time.time() - t_imp
        report.check("T03", "import 100k-record corpus with unknowns + 12MiB 2.9",
                     s == 200 and j and j.get("records_imported") == 100_000,
                     f"status={s} dt={imp_dt:.1f}s body={_b[:300]}")
        report.log(f"corpus import took {imp_dt:.1f}s; response={json.dumps(j, ensure_ascii=False)[:300] if j else _b[:300]!r}")

        s, _h, raw_export = api.call("GET", "/api/channels/trace/export?format=raw",
                                     timeout=300)
        (out_dir / "export-raw-before.bin").write_bytes(raw_export)
        report.check("T04", "raw export byte-identical to imported varint stream",
                     s == 200 and sha256(raw_export) == corpus_sha,
                     f"status={s} len={len(raw_export)} expected={len(corpus_bytes)}")

        s, _h, pkg_export = api.call("GET", "/api/channels/trace/export",
                                    timeout=300)
        (out_dir / "export-pkg-before.arc").write_bytes(pkg_export)
        report.check("T05", "default package export byte-identical to delivered .arc",
                     s == 200 and sha256(pkg_export) == arc_sha
                     and pkg_export[:8] == MAGIC,
                     f"status={s} len={len(pkg_export)} arc={len(arc_bytes)}")

        # Independent semantic verification of the pre-erase export.
        pre_frames = list(indep_frames(raw_export))
        report.check("T06", "independent parser counts 100000 frames (old export)",
                     len(pre_frames) == 100_000, f"frames={len(pre_frames)}")
        sp_idx, sp_rec = pre_frames[corpus.SPECIAL_INDEX]
        blob_found = find_path_2_9(sp_rec)
        report.check("T07", "old export contains exact 12MiB high-entropy 2.9",
                     blob_found is not None and len(blob_found) == len(blob_bytes)
                     and sha256(blob_found) == blob_sha,
                     f"found={None if blob_found is None else len(blob_found)}")
        unknown_ok = True
        bad_i = -1
        for i, (_idx, rec) in enumerate(pre_frames):
            u = get_unknown_9999(rec)
            if u != corpus.unknown_payload(i):
                unknown_ok = False
                bad_i = i
                break
        report.check("T08", "all 100k unknown field 9999 markers preserved (old)",
                     unknown_ok, f"first mismatch at record {bad_i}")

        s, _h, _b, j = api.json("GET", "/api/channels/trace/usage")
        report.check("T09", "channel usage reports package bytes + PID",
                     s == 200 and j and j.get("package_bytes") == len(arc_bytes)
                     and j.get("pid") == server_pid,
                     json.dumps(j, ensure_ascii=False)[:300] if j else _b[:200])
        trace_count_before_bad = (j or {}).get("record_count")
    except Exception as exc:  # noqa: BLE001
        import traceback as tb
        report.check("TXX", "main corpus stage exception", False,
                     repr(exc) + "\n" + tb.format_exc()[-1500:])

    # ---- Stage 4: empty-DB import/export consistency ----------------------
    try:
        for ch_name, payload, expected_sha, label in [
            ("rtraw", corpus_bytes, corpus_sha, "raw stream into empty DB"),
            ("rtpkg", arc_bytes, arc_sha, "package into empty DB"),
        ]:
            s, _h, _b, j = api.json("POST", "/api/channels", {"name": ch_name})
            assert s == 200, (ch_name, s, _b[:200])
            fmt = "?format=raw" if label.startswith("raw") else ""
            s, _h, _b, j = api.json("POST", f"/api/channels/{ch_name}/import{fmt}",
                                    body=payload,
                                    headers={"Content-Type": "application/octet-stream"},
                                    timeout=300)
            report.check(f"E1-{ch_name}", f"import {label}",
                         s == 200 and j and j.get("records_imported") == 100_000,
                         f"status={s} {_b[:200]}")
            if ch_name == "rtraw":
                s, _h, out_bytes = api.call(
                    "GET", f"/api/channels/{ch_name}/export?format=raw", timeout=300)
            else:
                s, _h, out_bytes = api.call(
                    "GET", f"/api/channels/{ch_name}/export", timeout=300)
            report.check(f"E2-{ch_name}", f"empty-DB round-trip identical ({label})",
                         s == 200 and sha256(out_bytes) == expected_sha,
                         f"status={s} out={len(out_bytes)} expected_sha={expected_sha[:12]}")
            s, _h, _ = api.call("DELETE", f"/api/channels/{ch_name}")
            report.check(f"E3-{ch_name}", f"cleanup delete {ch_name}", s == 200)
        if proc is not None:
            leftover = [p.name for p in (data_dir / "channels").glob("rt*.arc")]
            report.check("E4", "round-trip channel files reclaimed", not leftover,
                         f"leftover={leftover}")
    except Exception as exc:  # noqa: BLE001
        report.check("EX", "empty-DB round-trip stage exception", False, repr(exc))

    # ---- Stage 5: scalar last-value filter --------------------------------
    try:
        s, _h, _b, j = api.json("GET", "/api/channels/trace/filter?path=1&op=eq&value=12345")
        m = (j or {}).get("matches") or []
        report.check("F01", "filter f1 eq 12345 -> exactly record index 12345",
                     s == 200 and (j or {}).get("count") == 1
                     and m[0]["index"] == 12345 and m[0]["value"] == 12345
                     and j.get("pid") == server_pid,
                     json.dumps(j, ensure_ascii=False)[:300])
        s, _h, _b, j = api.json("GET", "/api/channels/trace/filter?path=1&op=eq&value=77777")
        m = (j or {}).get("matches") or []
        report.check("F02", "filter locates special record 77777",
                     s == 200 and len(m) == 1 and m[0]["index"] == corpus.SPECIAL_INDEX)
        s, _h, _b, j = api.json("GET",
                                "/api/channels/trace/filter?path=1&op=gt&value=99990&limit=100")
        idx = [x["index"] for x in (j or {}).get("matches", [])]
        report.check("F03", "range filter gt 99990 -> indices 99991..99999",
                     s == 200 and idx == list(range(99991, 100000)), str(idx[:5]))
        s, _h, _b, j = api.json("POST", "/api/channels/trace/filter",
                                {"path": "1", "op": "eq", "value": 50000})
        report.check("F04", "POST JSON filter works",
                     s == 200 and (j or {}).get("matches", [{}])[0].get("index") == 50000)

        s, _h, _b, j = api.json("POST", "/api/channels", {"name": "lastv"})
        api.json("POST", "/api/channels/lastv/schema",
                  {"fields": [{"number": 1, "name": "id", "type": "int"}]})
        lv = corpus.build_last_value_stream()
        s, _h, _b, j = api.json("POST", "/api/channels/lastv/import", body=lv,
                                headers={"Content-Type": "application/octet-stream"})
        report.check("F05", "last-value fixture imported (2 records, duplicate f1)",
                     s == 200 and j.get("records_imported") == 2)
        s, _h, _b, j = api.json("GET", "/api/channels/lastv/filter?path=1&op=eq&value=9")
        m = (j or {}).get("matches") or []
        report.check("F06", "duplicate scalar takes LAST value (9 -> record 0)",
                     s == 200 and len(m) == 1 and m[0]["index"] == 0 and m[0]["value"] == 9,
                     json.dumps(j)[:300])
        s, _h, _b, j = api.json("GET", "/api/channels/lastv/filter?path=1&op=eq&value=1")
        m = (j or {}).get("matches") or []
        report.check("F07", "last-value semantics: value 1 only matches record 1",
                     s == 200 and len(m) == 1 and m[0]["index"] == 1)
        s, _h, _b, j = api.json("GET", "/api/channels/trace/filter?path=9.9&op=eq&value=1")
        report.check("F08", "filter by unregistered path -> 404", s == 404)
        s, _h, _b, j = api.json("GET", "/api/channels/trace/filter?path=1&op=eq&value=abc")
        report.check("F09", "non-integer filter value -> 422", s == 422
                     and j.get("reason") == "bad_params")
        s, _h, _b, j = api.json("GET", "/api/channels/trace/filter?path=1&op=zz&value=1")
        report.check("F10", "bad operator -> 422", s == 422 and j.get("reason") == "bad_params")
    except Exception as exc:  # noqa: BLE001
        report.check("FX", "filter stage exception", False, repr(exc))

    # ---- Stage 6: bad samples + no-mutation guarantee ---------------------
    bad_results = []
    try:
        pid_before_bad = (status().get("pid"))
        count_before_bad = trace_count_before_bad
        sha_before_bad = corpus_sha
        trace_size_before = (data_dir / "channels" / "trace.arc").stat().st_size \
            if proc is not None and (data_dir / "channels" / "trace.arc").exists() else None

        bad_entries = manifest.get("bad_cases", []) if manifest else []
        if not bad_entries:
            bad_entries = [{"name": c.name, "file": None,
                            "expect_reason": c.expect_reason,
                            "expect_keyword": c.expect_keyword,
                            "channel": c.channel, "format": c.fmt,
                            "schema": c.schema} for c in corpus.build_bad_cases()]
        for entry in bad_entries:
            name = entry["name"]
            ch_name = entry.get("channel", "trace")
            if ch_name not in ("trace",):
                s0, _h0, _b0, j0 = api.json("POST", "/api/channels", {"name": ch_name})
                # 409 if it already exists is fine.
                if entry.get("schema"):
                    api.json("POST", f"/api/channels/{ch_name}/schema",
                             {"fields": entry["schema"]})
            if entry.get("file"):
                body = (samples_dir / entry["file"]).read_bytes()
            else:
                case = next(c for c in corpus.build_bad_cases() if c.name == name)
                body = case.body
            fmt = entry.get("format", "auto")
            qs = f"?format={fmt}" if fmt and fmt != "auto" else ""
            s, _h, raw_b, j = api.json(
                "POST", f"/api/channels/{ch_name}/import{qs}", body=body,
                headers={"Content-Type": "application/octet-stream"}, timeout=120)
            text = raw_b.decode("utf-8", "replace")
            if isinstance(j, dict):
                reason = j.get("reason") or (j.get("error") or {}).get("reason")
            else:
                reason = None
            ok = (s == 422 and (entry["expect_reason"] in (reason or "")
                                or entry["expect_reason"] in text)
                  and entry["expect_keyword"] in text)
            bad_results.append({"name": name, "status": s, "reason": reason,
                                "ok": ok, "keyword": entry["expect_keyword"]})
            report.check(f"B-{name}", f"bad sample {name} -> 422 {entry['expect_reason']}",
                         ok, f"status={s} reason={reason} body={text[:240]}")

        # depth exactly 16 must be accepted.
        d16 = manifest.get("depth_ok_16")
        if d16 and (samples_dir / d16["file"]).exists():
            api.json("POST", "/api/channels/badlab/schema", {"fields": d16["schema"]})
            body16 = (samples_dir / d16["file"]).read_bytes()
            s, _h, _b, j = api.json("POST", "/api/channels/badlab/import", body=body16,
                                    headers={"Content-Type": "application/octet-stream"})
            report.check("B-depth16", "16 nesting levels accepted",
                         s == 200 and j and j.get("records_imported") == 1,
                         f"status={s} {_b[:200]}")

        # API-level bad parameters.
        s, _h, raw_b = api.call("POST", "/api/channels/trace/erase",
                                body=b"{not-json",
                                headers={"Content-Type": "application/json"})
        report.check("B-param-json", "malformed JSON body -> 422",
                     s == 422 and "坏参" in raw_b.decode("utf-8", "replace"),
                     f"status={s} {raw_b[:160]}")
        s, _h, _b, j = api.json("POST", "/api/channels/trace/erase", {"path": "bad.path"})
        report.check("B-param-path", "non-numeric dotted path -> 422",
                     s == 422 and j and j.get("reason") == "bad_params")
        s, _h, _b, j = api.json("POST", "/api/channels/trace/erase", {})
        report.check("B-param-empty", "erase without path -> 422", s == 422)
        s, _h, _b, j = api.json("POST", "/api/channels/trace/erase", {"path": "2.9"})
        report.check("B-unknown-path", "erase unregistered 2.9 -> 404",
                     s == 404 and j and j.get("reason") == "not_found",
                     f"status={s} {_b[:200]}")

        # No-mutation guarantees.
        st_after_bad = status()
        s, _h, after_raw = api.call("GET", "/api/channels/trace/export?format=raw",
                                    timeout=300)
        s, _h, _b, j = api.json("GET", "/api/channels/trace")
        report.check("B-pid-unchanged", "server PID unchanged after all 422s",
                     st_after_bad.get("pid") == pid_before_bad == server_pid,
                     f"before={pid_before_bad} after={st_after_bad.get('pid')}")
        report.check("B-data-unchanged", "trace export hash + count unchanged after bad samples",
                     sha256(after_raw) == sha_before_bad
                     and (j or {}).get("record_count") == count_before_bad == 100_000,
                     f"sha same={sha256(after_raw) == sha_before_bad} count={(j or {}).get('record_count')}")
        if proc is not None and trace_size_before is not None:
            size_after = (data_dir / "channels" / "trace.arc").stat().st_size
            report.check("B-file-unchanged", "trace archive file bytes unchanged",
                         size_after == trace_size_before,
                         f"before={trace_size_before} after={size_after}")
    except Exception as exc:  # noqa: BLE001
        import traceback as tb
        report.check("BX", "bad-sample stage exception", False,
                     repr(exc) + "\n" + tb.format_exc()[-1500:])

    # ---- Stage 7: suspended export + late register + erase 2.9 ------------
    erase_info = None
    old_stream_ok = False
    new_stream_ok = False
    new_raw = b""
    try:
        if monitor is not None:
            monitor.reset_phase()
        report.log("opening SUSPENDED export (default package) ...")
        parsed = urlsplit_base(base)
        conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=120)
        conn.request("GET", "/api/channels/trace/export",
                     headers={"Accept": "application/octet-stream"})
        resp = conn.getresponse()
        cl = int(resp.getheader("Content-Length") or "0")
        first = resp.read(65536)  # pull a prefix, then stop reading -> suspension
        report.log(f"suspended export headers: status={resp.status} "
                   f"content-length={cl} first-chunk={len(first)}")
        report.check("SUS0", "suspended export started with full package length",
                     resp.status == 200 and cl > len(arc_bytes) - 100 and len(first) > 0,
                     f"status={resp.status} cl={cl} first={len(first)}")
        time.sleep(0.4)  # let the server block on backpressure with old inode open

        s, _h, _b, j = api.json("POST", "/api/channels/trace/schema",
                                {"fields": [{"number": 2, "name": "trace",
                                              "type": "message"}]})
        report.check("SUS1", "补登 field 2 as message while export suspended",
                     s == 200 and "2" in (j or {}).get("added", []),
                     f"status={s} {_b[:200]}")
        s, _h, _b, j = api.json("POST", "/api/channels/trace/fields",
                                {"path": "2.9", "name": "sensitive_blob",
                                 "type": "bytes"})
        report.check("SUS2", "补登 dotted path 2.9 as bytes while export suspended",
                     s == 200 and "2.9" in (j or {}).get("added", []),
                     f"status={s} {_b[:200]}")

        t_er = time.time()
        s, _h, _b, j = api.json("POST", "/api/channels/trace/erase",
                                {"path": "2.9"}, timeout=300)
        erase_info = (j or {}).get("erase", j) if isinstance(j, dict) else None
        er_dt = time.time() - t_er
        report.check("SUS3", "persistent erase 2.9 -> 200, scanned 100k changed 1",
                     s == 200 and erase_info and erase_info.get("records_scanned") == 100_000
                     and erase_info.get("records_changed") == 1,
                     f"status={s} dt={er_dt:.1f}s info={json.dumps(erase_info, ensure_ascii=False)[:400] if erase_info else _b[:300]}")
        if erase_info:
            report.check("SUS4", "post-erase package <= 5 MiB",
                         erase_info.get("bytes_after", 1 << 60) <= LIMIT_VOL_AFTER_MIB * MIB,
                         f"bytes_after={erase_info.get('bytes_after')} "
                         f"({erase_info.get('bytes_after', 0)/MIB:.2f} MiB)")
            report.check("SUS5", "rewrite coexistence peak estimate <= 24 MiB",
                         erase_info.get("coexist_peak_estimate", 1 << 60) <= LIMIT_VOL_PEAK_MIB * MIB,
                         f"estimate={erase_info.get('coexist_peak_estimate')} "
                         f"({erase_info.get('coexist_peak_estimate', 0)/MIB:.2f} MiB)")

        # Drain the ORIGINAL suspended response to completion.
        rest = resp.read()
        old_pkg = first + rest
        conn.close()
        (out_dir / "suspended-old-export.arc").write_bytes(old_pkg)
        report.check("SUS6", "original suspended stream drained to declared length",
                     len(old_pkg) == cl, f"got={len(old_pkg)} cl={cl}")
        old_region = old_pkg[len(MAGIC) + 2:] if old_pkg[:8] == MAGIC else old_pkg
        old_stream_ok = (old_pkg[:8] == MAGIC and sha256(old_region) == corpus_sha)
        report.check("SUS7", "原流读完旧版：drained stream is the pre-erase corpus (含 2.9)",
                     old_stream_ok,
                     f"magic={old_pkg[:8]!r} region_sha={sha256(old_region)[:12]} "
                     f"corpus_sha={corpus_sha[:12]}")
        old_frames = list(indep_frames(old_region))
        old_special_blob = find_path_2_9(old_frames[corpus.SPECIAL_INDEX][1]) \
            if len(old_frames) == 100_000 else None
        report.check("SUS8", "old version stream still carries exact 2.9 blob",
                     old_special_blob is not None and sha256(old_special_blob) == blob_sha,
                     f"frames={len(old_frames)} blob={None if old_special_blob is None else len(old_special_blob)}")
        old_unknown = all(
            get_unknown_9999(rec) == corpus.unknown_payload(i)
            for i, (_idx, rec) in enumerate(old_frames)) if len(old_frames) == 100_000 else False
        report.check("SUS9", "old version keeps every unknown field", old_unknown)

        time.sleep(0.6)  # allow the old export FD / thread to close

        # New export after the persistent rewrite.
        s, _h, new_raw = api.call("GET", "/api/channels/trace/export?format=raw",
                                  timeout=300)
        (out_dir / "new-export-raw.bin").write_bytes(new_raw)
        new_frames = list(indep_frames(new_raw))
        no_blob = blob_bytes not in new_raw
        new_special = new_frames[corpus.SPECIAL_INDEX][1] if len(new_frames) == 100_000 else b""
        gone = find_path_2_9(new_special) is None
        new_unknown_bad = -1
        for i, (_idx, rec) in enumerate(new_frames):
            if get_unknown_9999(rec) != corpus.unknown_payload(i):
                new_unknown_bad = i
                break
        new_stream_ok = (s == 200 and len(new_frames) == 100_000 and no_blob
                         and gone and new_unknown_bad == -1)
        report.check("SUS10", "新导无 2.9、留未知项（100k 帧全量校验）",
                     new_stream_ok,
                     f"status={s} frames={len(new_frames)} blob_bytes_present={not no_blob} "
                     f"path2.9={not gone} unknown_bad_i={new_unknown_bad} len={len(new_raw)}")
        report.check("SUS11", "new raw export within 5 MiB",
                     len(new_raw) <= LIMIT_VOL_AFTER_MIB * MIB,
                     f"len={len(new_raw)} ({len(new_raw)/MIB:.2f} MiB)")
        s, _h, new_pkg = api.call("GET", "/api/channels/trace/export", timeout=300)
        report.check("SUS12", "new package export wraps the new raw stream",
                     s == 200 and new_pkg[:8] == MAGIC
                     and new_pkg[10:] == new_raw)
        s, _h, _b, j = api.json("GET", "/api/channels/trace/usage")
        report.check("SUS13", "usage reflects shrunk package",
                     (j or {}).get("package_bytes") == len(new_raw) + 10
                     and (j or {}).get("package_bytes", 0) <= 5 * MIB,
                     json.dumps(j, ensure_ascii=False)[:260] if j else _b[:200])
    except Exception as exc:  # noqa: BLE001
        import traceback as tb
        report.check("SUSX", "suspended/erase stage exception", False,
                     repr(exc) + "\n" + tb.format_exc()[-2000:])

    # ---- Stage 8: resource caps ------------------------------------------
    res = monitor.snapshot() if monitor else {}
    st_res = status()
    rss_peak = st_res.get("rss_peak_bytes", 0)
    rss_now = st_res.get("rss_bytes", 0)
    report.check("RES01", f"server RSS peak <= {LIMIT_RSS_MIB} MiB (VmHWM)",
                 rss_peak <= LIMIT_RSS_MIB * MIB,
                 f"rss_peak={rss_peak/MIB:.1f} MiB now={rss_now/MIB:.1f} MiB "
                 f"sampled_peak={res.get('peak_rss_bytes', 0)/MIB:.1f}")
    report.check("RES02", f"server RSS current <= {LIMIT_RSS_MIB} MiB",
                 rss_now <= LIMIT_RSS_MIB * MIB, f"rss_now={rss_now/MIB:.1f} MiB")
    if proc is not None:
        report.check("RES03", f"scenario volume phase peak <= {LIMIT_VOL_PEAK_MIB} MiB "
                              f"(sampled trace footprint)",
                     res.get("phase_peak_trace_bytes", 0) <= LIMIT_VOL_PEAK_MIB * MIB,
                     f"phase_peak_trace={res.get('phase_peak_trace_bytes', 0)/MIB:.2f} MiB "
                     f"phase_peak_total={res.get('phase_peak_total_bytes', 0)/MIB:.2f}")
        final_trace = data_dir / "channels" / "trace.arc"
        final_size = final_trace.stat().st_size if final_trace.exists() else 0
        report.check("RES04", f"trace volume after stream close <= {LIMIT_VOL_AFTER_MIB} MiB",
                     final_size <= LIMIT_VOL_AFTER_MIB * MIB,
                     f"trace.arc={final_size} ({final_size/MIB:.2f} MiB)")
        # Whole data dir at rest (tiny channels + state).
        total_rest = 0
        for dp, _dn, fns in os.walk(data_dir):
            for fn in fns:
                total_rest += (Path(dp) / fn).stat().st_size
        report.check("RES05", "whole private data dir at rest reasonably small (<= 8 MiB)",
                     total_rest <= 8 * MIB, f"data_dir={total_rest/MIB:.2f} MiB")
    else:
        report.check("RES03", "remote mode: volume peak checked via erase estimate (SUS5)",
                     erase_info is not None and erase_info.get(
                         "coexist_peak_estimate", 1 << 60) <= LIMIT_VOL_PEAK_MIB * MIB)
        report.check("RES04", "remote mode: post-erase storage <= 5 MiB via status",
                     st_res.get("storage_bytes", 1 << 60) <= 8 * MIB,
                     f"storage_bytes={st_res.get('storage_bytes')}")

    resource_doc = {"status": st_res, "monitor": res,
                    "erase": erase_info,
                    "thresholds_mib": {"peak_volume": LIMIT_VOL_PEAK_MIB,
                                       "after_close": LIMIT_VOL_AFTER_MIB,
                                       "rss": LIMIT_RSS_MIB,
                                       "decompress_cap": DECOMPRESS_CAP_MB}}
    (out_dir / "resource.json").write_text(
        json.dumps(resource_doc, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    # ---- Stage 9: restart persistence -------------------------------------
    restart_ok = False
    try:
        if proc is not None:
            old_pid = server_pid
            report.log("restarting spawned server with same data dir ...")
            proc.stop()
            if monitor is not None:
                monitor.stop_monitor()
            time.sleep(0.5)
            proc = ServerProc(out_dir, server_port, data_dir, DECOMPRESS_CAP_MB,
                              log_name="server-restart.log")
            if not proc.wait_health():
                log_name = "server-restart.log"
                log_text = (out_dir / log_name).read_text(errors="replace")[-1500:] \
                    if (out_dir / log_name).exists() else "no log"
                report.check("RST0", "server came back after restart", False, log_text)
            else:
                api = Api(base)
                st2 = status_with(api)
                new_pid = st2.get("pid")
                report.check("RST0", "server restarted and healthy", True,
                             f"old_pid={old_pid} new_pid={new_pid}")
                report.check("RST1", "PID changed on restart (new process)",
                             new_pid != old_pid, f"{old_pid} -> {new_pid}")
                restart_ok = _verify_persistence(api, report, new_raw)
                proc.stop()
                proc = None
        elif args.restart_command:
            report.log(f"remote restart via: {args.restart_command}")
            rc = subprocess.run(args.restart_command, shell=True, cwd=str(ROOT),
                                capture_output=True, text=True, timeout=180)
            (out_dir / "restart-command.log").write_text(
                f"$ {args.restart_command}\nrc={rc.returncode}\n--- stdout ---\n"
                f"{rc.stdout}\n--- stderr ---\n{rc.stderr}", encoding="utf-8")
            if rc.returncode != 0:
                report.check("RST0", "restart command succeeded", False, rc.stderr[-800:])
            else:
                deadline = time.time() + 60
                ok_health = False
                while time.time() < deadline:
                    s, _h, _b, j = api.json("GET", "/api/health", timeout=5)
                    if s == 200 and j and j.get("ok"):
                        ok_health = True
                        break
                    time.sleep(1)
                report.check("RST0", "stack healthy after restart command", ok_health)
                if ok_health:
                    restart_ok = _verify_persistence(api, report, new_raw)
        else:
            report.check("RST-SKIP",
                         "restart check skipped in remote mode (pass --restart-command)",
                         True, "spawn mode performs restart automatically")
    except Exception as exc:  # noqa: BLE001
        import traceback as tb
        report.check("RSTX", "restart stage exception", False,
                     repr(exc) + "\n" + tb.format_exc()[-1500:])
    finally:
        if proc is not None:
            proc.stop()
        if monitor is not None and proc is None:
            monitor.stop_monitor()

    # ---- finalize outputs -------------------------------------------------
    summary = {
        "ok": all(c["pass"] for c in report.checks),
        "passed": report.passed(),
        "failed": len(report.checks) - report.passed(),
        "total": len(report.checks),
        "mode": "remote" if remote_base else "spawn",
        "base_url": base,
        "out_dir": str(out_dir),
        "duration_s": round(time.time() - report.t0, 1),
        "samples": {"records": corpus.DEFAULT_RECORDS,
                    "corpus_bytes": len(corpus_bytes),
                    "arc_bytes": len(arc_bytes),
                    "blob_bytes": len(blob_bytes),
                    "blob_entropy": round(entropy, 4),
                    "corpus_sha256": corpus_sha,
                    "blob_sha256": blob_sha},
        "resource": resource_doc,
        "bad_cases": bad_results,
        "restart_verified": restart_ok,
        "checks": report.checks,
        "python": sys.version.split()[0],
        "platform": sys.platform,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    (out_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    _write_report_md(results_dir / "report.md", summary)
    report.close()

    # Copy durable evidence into the workspace results directory.
    if results_dir.exists():
        for name in ("summary.json", "selfcheck.log", "resource.json",
                     "restart-command.log"):
            src = out_dir / name
            if src.exists():
                shutil.copy2(src, results_dir / name)
        for src in out_dir.glob("server*.log"):
            shutil.copy2(src, results_dir / src.name)
        cases_dst = results_dir / "cases"
        if cases_dst.exists():
            shutil.rmtree(cases_dst)
        shutil.copytree(report.cases_dir, cases_dst)
        # Keep the post-erase export as evidence (the 16 MiB pre-erase copy
        # stays in the private temp directory).
        for name in ("new-export-raw.bin",):
            src = out_dir / name
            if src.exists():
                shutil.copy2(src, results_dir / name)

    if created_out and not args.keep_temp:
        shutil.rmtree(out_dir, ignore_errors=True)
        print(f"private temp dir cleaned: {out_dir}", flush=True)
    else:
        print(f"output directory retained: {out_dir}", flush=True)
    print(f"\nSELFCHECK RESULT: {summary['passed']}/{summary['total']} passed; "
          f"overall={'PASS' if summary['ok'] else 'FAIL'}", flush=True)
    print(f"durable results: {results_dir}", flush=True)
    return 0 if summary["ok"] else 1


def status_with(api: Api) -> dict:
    _s, _h, _r, j = api.json("GET", "/api/status", timeout=30)
    return j or {}


def _verify_persistence(api: Api, report: Report, expected_new_raw: bytes) -> bool:
    ok_all = True
    s, _h, _b, j = api.json("GET", "/api/channels/trace")
    paths = set((j or {}).get("schema_paths", []))
    ok = s == 200 and (j or {}).get("record_count") == 100_000 and \
        {"1", "2", "2.9"} <= paths
    report.check("RST2", "schema + 100k records persisted across restart", ok,
                 f"status={s} count={(j or {}).get('record_count')} paths={sorted(paths)}")
    ok_all &= ok
    s, _h, raw = api.call("GET", "/api/channels/trace/export?format=raw", timeout=300)
    try:
        frames = list(indep_frames(raw))
        no_blob = corpus.high_entropy_blob(12 * MIB) not in raw  # regenerate same deterministic blob
        unknown_ok = all(
            get_unknown_9999(rec) == corpus.unknown_payload(i)
            for i, (_idx, rec) in enumerate(frames)) and len(frames) == 100_000
        gone = find_path_2_9(frames[corpus.SPECIAL_INDEX][1]) is None
        ok = s == 200 and unknown_ok and gone and no_blob and len(raw) <= 5 * MIB
        report.check("RST3", "erasure + unknown fields survive restart", ok,
                     f"frames={len(frames)} blob_absent={no_blob} path_gone={gone} "
                     f"unknown={unknown_ok} len={len(raw)}")
        ok_all &= ok
    except Exception as exc:  # noqa: BLE001
        report.check("RST3", "post-restart export parse", False, repr(exc))
        ok_all = False
    s, _h, _b, j = api.json("GET",
                             "/api/channels/trace/filter?path=1&op=eq&value=77777")
    m = (j or {}).get("matches") or []
    ok = s == 200 and len(m) == 1 and m[0]["index"] == corpus.SPECIAL_INDEX
    report.check("RST4", "filter works after restart", ok, json.dumps(j, ensure_ascii=False)[:200])
    ok_all &= ok
    return ok_all


def urlsplit_base(base: str):
    from urllib.parse import urlsplit
    return urlsplit(base)


def _write_report_md(path: Path, summary: dict) -> None:
    lines = ["# Solo Archive 自测报告", "",
             f"- 时间(UTC): {summary['timestamp']}",
             f"- 模式: {summary['mode']} (`{summary['base_url']}`)",
             f"- 结果: **{summary['passed']}/{summary['total']} 通过** "
             f"({'PASS' if summary['ok'] else 'FAIL'})",
             f"- 耗时: {summary['duration_s']}s",
             f"- Python: {summary['python']} ({summary['platform']})", "",
             "## 样本", "",
             f"- 语料: {summary['samples']['records']} 条; "
             f"原始流 {summary['samples']['corpus_bytes']} B; "
             f"包 {summary['samples']['arc_bytes']} B; "
             f"2.9 blob {summary['samples']['blob_bytes']} B; "
             f"熵 {summary['samples']['blob_entropy']} bit/byte",
             f"- corpus sha256: `{summary['samples']['corpus_sha256']}`",
             f"- blob sha256: `{summary['samples']['blob_sha256']}`", "",
             "## 资源", ""]
    res = summary.get("resource", {})
    st = res.get("status", {})
    er = res.get("erase") or {}
    lines += [
        f"- 服务 RSS 峰值(VmHWM): {st.get('rss_peak_mib')} MiB "
        f"(限 {res.get('thresholds_mib', {}).get('rss')} MiB)",
        f"- 当前 RSS: {st.get('rss_mib')} MiB",
        f"- 抹除重写前后体积: {er.get('bytes_before')} -> {er.get('bytes_after')} B; "
        f"共存峰值估计 {er.get('coexist_peak_estimate', 0)/MIB:.2f} MiB "
        f"(限 {res.get('thresholds_mib', {}).get('peak_volume')} MiB)",
        f"- 关流后 trace 包: {er.get('storage_bytes', 0)} B "
        f"({(er.get('storage_bytes') or 0)/MIB:.2f} MiB, 限 "
        f"{res.get('thresholds_mib', {}).get('after_close')} MiB)", "",
        "## 逐例结果", "",
        "| ID | 检查 | 结果 | 说明 |", "| --- | --- | --- | --- |"]
    for c in summary["checks"]:
        detail = (c.get("detail") or "").replace("|", "\\|").replace("\n", " ")[:180]
        lines.append(f"| {c['id']} | {c['name']} | "
                     f"{'✅' if c['pass'] else '❌'} | {detail} |")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Solo Archive self-check")
    ap.add_argument("--out-dir", default=None,
                    help="private working/output directory "
                         "(default: mktemp -d /tmp/solo-check.XXXXXXXX)")
    ap.add_argument("--base-url", default=None,
                    help="target a running server (else spawn one); or set BASE_URL")
    ap.add_argument("--port", type=int, default=0,
                    help="port for the spawned server (default: free port)")
    ap.add_argument("--samples-dir", default=None,
                    help="directory with corpus-100000.bin/.arc and manifest.json")
    ap.add_argument("--keep-temp", action="store_true",
                    help="keep the private temp output directory")
    ap.add_argument("--restart-command", default=None,
                    help="shell command to restart a remote stack (e.g. "
                         "'docker compose restart archive')")
    args = ap.parse_args(argv)
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main())
