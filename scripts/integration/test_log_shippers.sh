#!/usr/bin/env bash
# End-to-end log-shipper compatibility verification (#705):
# Starts a local kosha-server and runs real Fluent Bit and Vector containers
# pointing at root `/_bulk` with zero Kosha-specific configuration.
#
# Usage:
#   KOSHA_BIN=target/release/kosha-server bash scripts/integration/test_log_shippers.sh

set -euo pipefail

KOSHA_BIN="${KOSHA_BIN:-target/debug/kosha-server}"
PORT="${KOSHA_TEST_PORT:-18705}"
API_KEY="${KOSHA_TEST_API_KEY:-sk-shipper-test-key}"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/kosha-shippers-XXXXXX")"
SERVER_PID=""

cleanup() {
  if [[ -n "${SERVER_PID}" ]]; then
    kill "${SERVER_PID}" 2>/dev/null || true
    wait "${SERVER_PID}" 2>/dev/null || true
  fi
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

if [[ ! -x "${KOSHA_BIN}" ]]; then
  echo "Building kosha-server..."
  cargo build -p kosha-server --bin kosha-server
  KOSHA_BIN="target/debug/kosha-server"
fi

ulimit -n 8192 2>/dev/null || true

KOSHA_DATA_DIR="${TMP_DIR}/data" \
KOSHA_HTTP_PORT="${PORT}" \
KOSHA_API_KEYS="dev:${API_KEY}" \
KOSHA_DEFAULT_CONSISTENCY=strong \
  "${KOSHA_BIN}" >"${TMP_DIR}/server.log" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 50); do
  if curl -fsS "http://127.0.0.1:${PORT}/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.2
done

echo "==> Checking root ES handshake (GET / and GET /_cluster/health)"
curl -fsS "http://127.0.0.1:${PORT}/" | grep -q '"lucene_version"'
curl -fsS "http://127.0.0.1:${PORT}/_cluster/health" | grep -q '"status"'

echo "==> Checking ApiKey auth + root /_bulk with Fluent Bit _type:_doc"
curl -fsS -X POST "http://127.0.0.1:${PORT}/_bulk" \
  -H "Authorization: ApiKey ${API_KEY}" \
  -H "Content-Type: application/x-ndjson" \
  --data-binary $'{"index":{"_index":"smoke-logs","_type":"_doc"}}\n{"@timestamp":"2026-12-01T00:00:00Z","service":"smoke","message":"ok"}\n' \
  | grep -q '"errors":false'

if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  HOST_ADDR="host.docker.internal"
  DOCKER_NET_ARGS=()
  if [[ "$(uname -s)" == "Linux" ]]; then
    HOST_ADDR="127.0.0.1"
    DOCKER_NET_ARGS=(--network host)
  fi

  echo "==> Shipping 20 events via fluent/fluent-bit -> http://${HOST_ADDR}:${PORT}/_bulk"
  docker run --rm "${DOCKER_NET_ARGS[@]}" fluent/fluent-bit:3.1 \
    /fluent-bit/bin/fluent-bit \
      -i dummy -p 'dummy={"service":"fluentbit","level":"INFO","message":"shipper test"}' -p samples=20 \
      -o es \
      -p "Host=${HOST_ADDR}" \
      -p "Port=${PORT}" \
      -p "Index=fluentbit-logs" \
      -p "Suppress_Type_Name=Off" \
      -p "HTTP_User=kosha" \
      -p "HTTP_Passwd=${API_KEY}" \
      -p "Compress=gzip" \
      -p "Retry_Limit=2"

  sleep 1
  FLB_HITS="$(curl -fsS -H "Authorization: Bearer ${API_KEY}" \
    "http://127.0.0.1:${PORT}/fluentbit-logs/_count" | sed -n 's/.*"count":\([0-9]*\).*/\1/p')"
  echo "    Fluent Bit indexed count: ${FLB_HITS:-0}"
  [[ "${FLB_HITS:-0}" -ge 20 ]]

  echo "==> Shipping 20 events via timberio/vector -> http://${HOST_ADDR}:${PORT}/_bulk"
  cat >"${TMP_DIR}/vector.toml" <<EOF
[sources.gen]
type = "demo_logs"
format = "json"
count = 20

[sinks.es]
type = "elasticsearch"
inputs = ["gen"]
endpoints = ["http://${HOST_ADDR}:${PORT}"]
bulk.index = "vector-logs"
compression = "gzip"
auth.strategy = "basic"
auth.user = "kosha"
auth.password = "${API_KEY}"
EOF
  docker run --rm "${DOCKER_NET_ARGS[@]}" \
    -v "${TMP_DIR}/vector.toml:/etc/vector/vector.toml:ro" \
    timberio/vector:0.42.0-alpine --config /etc/vector/vector.toml

  sleep 1
  VEC_HITS="$(curl -fsS -H "Authorization: Bearer ${API_KEY}" \
    "http://127.0.0.1:${PORT}/vector-logs/_count" | sed -n 's/.*"count":\([0-9]*\).*/\1/p')"
  echo "    Vector indexed count: ${VEC_HITS:-0}"
  [[ "${VEC_HITS:-0}" -ge 20 ]]
else
  echo "Docker unavailable; skipped container shipper checks (wire checks passed)."
fi

echo "PASS: all log shipper compatibility checks succeeded."
