#!/usr/bin/env bash
# Run the Solo Archive service directly from the workspace (no Docker needed).
#
#   ./scripts/run_local.sh                 # 0.0.0.0:8080, data in ./.data
#   PORT=18080 DATA_DIR=/tmp/arc ./scripts/run_local.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export MALLOC_ARENA_MAX="${MALLOC_ARENA_MAX:-2}"

ARGS=(--host "${HOST:-0.0.0.0}"
      --port "${PORT:-8080}"
      --data-dir "${DATA_DIR:-$ROOT/.data}")
if [ -n "${ALT_PORT:-}" ]; then
  ARGS+=(--alt-port "$ALT_PORT")
fi
if [ -n "${ARCHIVE_MAX_DECOMPRESSED_MB:-}" ]; then
  ARGS+=(--max-decompressed-mb "$ARCHIVE_MAX_DECOMPRESSED_MB")
fi

exec python3 -m soloarchive.server "${ARGS[@]}" "$@"
