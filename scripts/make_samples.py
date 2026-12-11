#!/usr/bin/env python3
"""Generate the task's required sample corpus and bad-case fixtures.

Outputs (default: /workspace/samples):

* ``corpus-100k.bin``        — 100,000-record varint-delimited proto3 stream
                               with unknown field 9999 in every record and the
                               12 MiB high-entropy dotted path ``2.9`` in the
                               record at index 77777.
* ``corpus-100k.arc``        — same stream wrapped in the SOLOARC1 package.
* ``blob-2.9.bin``           — the standalone 12 MiB high-entropy payload.
* ``bad/<case>.bin``         — every 422 bad-sample fixture.
* ``manifest.json``          — sizes, sha256 and expected error catalog.

Usage:  python3 scripts/make_samples.py [--out samples] [--records 100000]
                                       [--blob-mib 12]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from soloarchive import corpus  # noqa: E402
from soloarchive.package import build_package  # noqa: E402


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def write_file(path: Path, data: bytes) -> dict:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return {"file": str(path), "bytes": len(data), "sha256": sha256_file(path)}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ROOT / "samples"))
    ap.add_argument("--records", type=int, default=corpus.DEFAULT_RECORDS)
    ap.add_argument("--blob-mib", type=int, default=corpus.DEFAULT_BLOB_MIB)
    ap.add_argument("--special-index", type=int, default=corpus.SPECIAL_INDEX)
    args = ap.parse_args()

    out = Path(args.out)
    bad_dir = out / "bad"
    bad_dir.mkdir(parents=True, exist_ok=True)

    print(f"[make-samples] building {args.records} records + "
          f"{args.blob_mib} MiB high-entropy 2.9 blob ...")
    stream, blob, meta = corpus.build_corpus(
        records=args.records,
        blob_size=args.blob_mib * corpus.MIB,
        special_index=args.special_index)

    artifacts = {}
    artifacts["corpus_raw"] = write_file(out / f"corpus-{args.records}.bin", stream)
    artifacts["corpus_package"] = write_file(
        out / f"corpus-{args.records}.arc",
        build_package(stream, declare_length=False))
    artifacts["blob_2_9"] = write_file(out / "blob-2.9.bin", blob)

    entropy = corpus.entropy_bits_per_byte(blob, sample=1 << 20)
    import zlib
    ratio = len(zlib.compress(blob[: 4 * corpus.MIB], level=6)) / (4 * corpus.MIB)
    print(f"[make-samples] blob entropy={entropy:.4f} bits/byte "
          f"(sampled), first-4MiB zlib ratio={ratio:.3f}")

    bad_manifest = []
    cases = corpus.build_bad_cases()
    for case in cases:
        info = write_file(bad_dir / f"{case.name}.bin", case.body)
        bad_manifest.append({
            "name": case.name,
            "file": f"bad/{case.name}.bin",
            "bytes": len(case.body),
            "sha256": info["sha256"],
            "expect_status": 422,
            "expect_reason": case.expect_reason,
            "expect_keyword": case.expect_keyword,
            "channel": case.channel,
            "format": case.fmt,
            "schema": case.schema,
            "note": case.note,
        })

    depth16_body, depth16_schema = corpus.build_depth_ok_case(16)
    write_file(bad_dir / "depth_ok_16.bin", depth16_body)

    manifest = {
        "format": "solo-arc/1",
        "magic": "SOLOARC1",
        "corpus": meta,
        "entropy_bits_per_byte_sampled": round(entropy, 4),
        "blob_zlib_ratio_first_4mib": round(ratio, 4),
        "limits": {
            "blob_sample_max_mib": 16,
            "max_nesting_depth": 16,
            "max_varint_bytes": 10,
            "valid_wire_types": [0, 1, 2, 5],
        },
        "artifacts": artifacts,
        "bad_cases": bad_manifest,
        "depth_ok_16": {
            "file": "bad/depth_ok_16.bin",
            "bytes": len(depth16_body),
            "schema": depth16_schema,
            "expect_status": 200,
        },
    }
    (out / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[make-samples] wrote {len(artifacts)} corpus artifacts and "
          f"{len(bad_manifest)} bad cases to {out}")
    print(f"[make-samples] manifest: {out / 'manifest.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
