#!/usr/bin/env bash
# Bring up the stack with Docker Compose and run the full self-check against
# the published service, including a `docker compose restart` persistence
# check.  Requires docker + the compose plugin (or docker-compose).
#
#   ./scripts/compose_check.sh
#   OUT_DIR=/tmp/solo-manual ./scripts/compose_check.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mkdir -p results

COMPOSE=(docker compose)
if ! docker compose version >/dev/null 2>&1; then
  if command -v docker-compose >/dev/null 2>&1; then
    COMPOSE=(docker-compose)
  else
    echo "ERROR: docker compose (or docker-compose) is required" >&2
    exit 2
  fi
fi

BASE_URL="${BASE_URL:-http://localhost:8080}"
export BASE_URL

echo "[compose-check] building and starting stack ..."
"${COMPOSE[@]}" up -d --build

cleanup_logs() {
  "${COMPOSE[@]}" logs --no-color archive > results/compose-server.log 2>&1 || true
}
trap cleanup_logs EXIT

echo "[compose-check] waiting for health at $BASE_URL/api/health ..."
healthy=0
for _ in $(seq 1 90); do
  if python3 -I - "$BASE_URL/api/health" <<'PY' >/dev/null 2>&1
import sys, urllib.request
try:
    r = urllib.request.urlopen(sys.argv[1], timeout=3)
    sys.exit(0 if r.status == 200 else 1)
except Exception:
    sys.exit(1)
PY
  then
    healthy=1
    echo "[compose-check] service healthy"
    break
  fi
  sleep 1
done
if [ "$healthy" -ne 1 ]; then
  echo "ERROR: service did not become healthy; recent logs:" >&2
  "${COMPOSE[@]}" logs --no-color --tail=100 archive >&2 || true
  exit 1
fi

RESTART_CMD="${COMPOSE[*]} restart archive"
echo "[compose-check] running self-check (restart command: $RESTART_CMD)"
if [ -n "${OUT_DIR:-}" ]; then
  python3 -I scripts/selfcheck.py --base-url "$BASE_URL" \
    --out-dir "$OUT_DIR" --restart-command "$RESTART_CMD"
else
  python3 -I scripts/selfcheck.py --base-url "$BASE_URL" \
    --restart-command "$RESTART_CMD"
fi

echo "[compose-check] OK; evidence in results/selfcheck-latest/ and results/compose-server.log"
