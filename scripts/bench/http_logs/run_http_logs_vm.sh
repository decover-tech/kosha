#!/bin/bash
# Single-node http_logs benchmark on the bench VM (#701): runs Kosha,
# OpenSearch 3.10.1, and Elasticsearch 9.5.7 on the same hardware and enforces
# exact cross-engine hit-count parity (#83).
#
# Usage: run_http_logs_vm.sh <out-dir> [docs] [days] [iterations]
set -euo pipefail

OUT="${1:?usage: run_http_logs_vm.sh <out-dir> [docs] [days] [iterations]}"
DOCS="${2:-1000000}"
DAYS="${3:-30}"
ITERATIONS="${4:-30}"
HERE="$(cd "$(dirname "$0")" && pwd)"
BM25_DIR="$HERE/../bm25_scale"
PY="${PY:-$HOME/venv311/bin/python3}"
CORPUS_DIR="${HTTP_LOGS_CORPUS_DIR:-}"

sudo mkdir -p "$OUT"
sudo chown -R "$(id -u):$(id -g)" "$OUT"

CORPUS_ARGS=()
if [ -n "$CORPUS_DIR" ] && [ -d "$CORPUS_DIR" ]; then
  CORPUS_ARGS=(--corpus-dir "$CORPUS_DIR")
fi

# 1. Kosha (already running on :8080 from the workflow setup step, with HPA off
#    and KOSHA_FLUSH_MAX_AGE_MS=0 pinned during query timing).
echo "=== http_logs: Kosha ($DOCS docs, $DAYS days) ==="
$PY "$HERE/run_http_logs.py" \
  --engine kosha \
  --host http://127.0.0.1:8080 \
  --api-key "${KOSHA_API_KEY:-sk-bench}" \
  --namespace http-logs \
  --docs "$DOCS" --days "$DAYS" --iterations "$ITERATIONS" \
  --recreate \
  "${CORPUS_ARGS[@]}" \
  --out "$OUT/kosha.json"

# Stop Kosha before starting Lucene engines (31g heap shares the same 128 GiB VM).
sudo docker rm -f kosha pg opensearch elasticsearch >/dev/null 2>&1 || true
sudo sysctl -w vm.max_map_count=262144 >/dev/null

for ENGINE in opensearch elasticsearch; do
  DATA="/data/lucene/http_logs_$ENGINE"
  sudo rm -rf "$DATA"
  sudo mkdir -p "$DATA"
  sudo chown -R 1000:1000 "$DATA"

  eval "$($PY "$BM25_DIR/lucene_compare.py" docker-cmd "$ENGINE" "$DATA")"
  echo "=== http_logs: starting $ENGINE ==="
  "${docker_cmd[@]}" >/dev/null

  for i in $(seq 60); do
    curl -sf "http://127.0.0.1:9200/" >/dev/null && break
    sleep 3
    if [ "$i" -eq 60 ]; then
      echo "$ENGINE never answered on :9200"
      sudo docker logs --tail 200 "$ENGINE" || true
      exit 1
    fi
  done

  $PY "$HERE/run_http_logs.py" \
    --engine "$ENGINE" \
    --host http://127.0.0.1:9200 \
    --namespace http-logs \
    --docs "$DOCS" --days "$DAYS" --iterations "$ITERATIONS" \
    --shards 8 \
    --recreate \
    --parity-against "$OUT/kosha.json" \
    "${CORPUS_ARGS[@]}" \
    --out "$OUT/$ENGINE.json"

  sudo docker rm -f "$ENGINE" >/dev/null 2>&1 || true
done

echo "HTTP-LOGS-BENCH-COMPLETE $OUT"
