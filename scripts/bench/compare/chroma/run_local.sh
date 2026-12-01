#!/usr/bin/env bash
# Local Kosha vs Chroma vector kNN + filtered kNN comparison.
#
# Starts a local release kosha-server and a local Chroma HTTP server on
# loopback, ingests a deterministic clustered vector corpus (default 10k x 384-d
# f32, seed 42), measures ingest, unfiltered kNN, and metadata-filtered kNN
# (latency + recall@10 vs exact brute force), and writes results.json under
# scripts/bench/compare/out/chroma/.
#
# This is a single-machine local microbench. It does not replace the 10M MS
# MARCO scale benchmarks in docs/benchmarks.md.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../../.." && pwd)"
OUT_BASE="$ROOT/scripts/bench/compare/out"
OUT="$OUT_BASE/chroma"
VENV="${CHROMA_VENV:-$OUT_BASE/.venv-chroma}"

KOSHA_PORT="${KOSHA_PORT:-18080}"
CHROMA_PORT="${CHROMA_PORT:-18000}"
KOSHA_BIN="${KOSHA_BIN:-$ROOT/target/release/kosha-server}"

if [[ ! -x "$KOSHA_BIN" ]]; then
  echo "Building release kosha-server..."
  (cd "$ROOT" && cargo build --release -p kosha-server)
fi

if [[ ! -x "$VENV/bin/python" ]]; then
  echo "Creating virtualenv at $VENV..."
  if command -v uv >/dev/null 2>&1; then
    uv venv --python 3.11 "$VENV" 2>/dev/null || uv venv "$VENV"
    uv pip install --python "$VENV" chromadb numpy requests
  else
    python3 -m venv "$VENV"
    "$VENV/bin/pip" install -q chromadb numpy requests
  fi
fi

KOSHA_DATA="$OUT/kosha-data"
CHROMA_DATA="$OUT/chroma-data"
rm -rf "$KOSHA_DATA" "$CHROMA_DATA"
mkdir -p "$KOSHA_DATA" "$CHROMA_DATA"

KOSHA_PID=""
CHROMA_PID=""
cleanup() {
  if [[ -n "$KOSHA_PID" ]]; then
    kill "$KOSHA_PID" 2>/dev/null || true
    wait "$KOSHA_PID" 2>/dev/null || true
  fi
  if [[ -n "$CHROMA_PID" ]]; then
    kill "$CHROMA_PID" 2>/dev/null || true
    wait "$CHROMA_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

echo "Starting kosha-server on 127.0.0.1:$KOSHA_PORT..."
KOSHA_AUTH=disabled \
KOSHA_ROLE=standalone \
KOSHA_HTTP_PORT="$KOSHA_PORT" \
KOSHA_DATA_DIR="$KOSHA_DATA" \
KOSHA_FLUSH_THRESHOLD=50000 \
KOSHA_FLUSH_MAX_AGE_MS=0 \
KOSHA_COMPACTION_INTERVAL_MS=0 \
  "$KOSHA_BIN" >"$OUT/kosha.log" 2>&1 &
KOSHA_PID=$!

echo "Starting chroma server on 127.0.0.1:$CHROMA_PORT..."
ANONYMIZED_TELEMETRY=False \
  "$VENV/bin/chroma" run \
    --path "$CHROMA_DATA" \
    --host 127.0.0.1 \
    --port "$CHROMA_PORT" \
    >"$OUT/chroma.log" 2>&1 &
CHROMA_PID=$!

echo "Waiting for Kosha and Chroma health checks..."
for _ in $(seq 1 60); do
  K_OK=0
  C_OK=0
  curl -sf "http://127.0.0.1:$KOSHA_PORT/healthz" >/dev/null 2>&1 && K_OK=1
  if curl -sf "http://127.0.0.1:$CHROMA_PORT/api/v2/heartbeat" >/dev/null 2>&1 \
     || curl -sf "http://127.0.0.1:$CHROMA_PORT/api/v1/heartbeat" >/dev/null 2>&1; then
    C_OK=1
  fi
  if [[ "$K_OK" -eq 1 && "$C_OK" -eq 1 ]]; then
    break
  fi
  sleep 1
done

curl -sf "http://127.0.0.1:$KOSHA_PORT/healthz" >/dev/null || {
  echo "kosha-server failed to start; tail of $OUT/kosha.log:" >&2
  tail -n 40 "$OUT/kosha.log" >&2
  exit 1
}
if ! curl -sf "http://127.0.0.1:$CHROMA_PORT/api/v2/heartbeat" >/dev/null \
   && ! curl -sf "http://127.0.0.1:$CHROMA_PORT/api/v1/heartbeat" >/dev/null; then
  echo "chroma server failed to start; tail of $OUT/chroma.log:" >&2
  tail -n 40 "$OUT/chroma.log" >&2
  exit 1
fi

"$VENV/bin/python" "$HERE/bench_chroma.py" \
  --kosha-host "http://127.0.0.1:$KOSHA_PORT" \
  --chroma-host 127.0.0.1 \
  --chroma-port "$CHROMA_PORT" \
  --kosha-data-dir "$KOSHA_DATA" \
  --chroma-data-dir "$CHROMA_DATA" \
  --out "$OUT/results.json" \
  "$@"
