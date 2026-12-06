#!/bin/bash
# Single-node http_logs benchmark on the bench VM (#701): runs Kosha,
# OpenSearch 3.10.1, and Elasticsearch 9.5.7 on the same hardware and enforces
# exact cross-engine hit-count parity (#83).
#
# Environment configuration (all have publication-ready defaults):
#   HTTP_LOGS_CORPUS          real_12m (default) | real_25m | real_54m | real_66m | real_full | synthetic
#   HTTP_LOGS_DOCS            doc cap (0 = full selected real preset; default 1000000 for synthetic)
#   HTTP_LOGS_DAYS            synthetic retention span in days (default 30)
#   HTTP_LOGS_ITERATIONS      warm query iterations per query (default 50)
#   HTTP_LOGS_COLD_ITERATIONS independent cold iterations per query (default 5)
#   HTTP_LOGS_WARMUP_ITERS    unmeasured warmup passes before warm timing (default 5)
#   HTTP_LOGS_PROBES          time-to-searchable probes (default 20)
#   HTTP_LOGS_BATCH_SIZE      events per bulk/documents HTTP request (default 5000)
#   HTTP_LOGS_CONCURRENCY     concurrent ingest HTTP workers (default 8)
#   HTTP_LOGS_SHARDS          Lucene shard count (default 8)
#   HTTP_LOGS_KOSHA_SHARDS    Kosha shard count (default 8, matching Lucene)
#   HTTP_LOGS_KOSHA_INGEST    Kosha ingest mode: bulk (default) | native
#   HTTP_LOGS_ENGINES         comma-separated engines (default kosha,opensearch,elasticsearch)
#
# Usage: run_http_logs_vm.sh <out-dir>
set -euo pipefail

OUT="${1:?usage: run_http_logs_vm.sh <out-dir>}"
HERE="$(cd "$(dirname "$0")" && pwd)"
BM25_DIR="$HERE/../bm25_scale"
PY="${PY:-$HOME/venv311/bin/python3}"

CORPUS="${HTTP_LOGS_CORPUS:-real_12m}"
DOCS="${HTTP_LOGS_DOCS:-0}"
DAYS="${HTTP_LOGS_DAYS:-30}"
ITERATIONS="${HTTP_LOGS_ITERATIONS:-50}"
COLD_ITERATIONS="${HTTP_LOGS_COLD_ITERATIONS:-5}"
WARMUP_ITERS="${HTTP_LOGS_WARMUP_ITERS:-5}"
PROBES="${HTTP_LOGS_PROBES:-20}"
BATCH_SIZE="${HTTP_LOGS_BATCH_SIZE:-5000}"
CONCURRENCY="${HTTP_LOGS_CONCURRENCY:-8}"
LUCENE_SHARDS="${HTTP_LOGS_SHARDS:-8}"
KOSHA_SHARDS="${HTTP_LOGS_KOSHA_SHARDS:-8}"
KOSHA_INGEST="${HTTP_LOGS_KOSHA_INGEST:-bulk}"
ENGINES_CSV="${HTTP_LOGS_ENGINES:-kosha,opensearch,elasticsearch}"
S3_BUCKET="${KOSHA_S3_BUCKET:-decoverai-bench-kosha-segments}"
S3_PREFIX="${KOSHA_S3_PREFIX:-segments/}"
CORPUS_CACHE_S3="${HTTP_LOGS_CORPUS_CACHE_S3:-s3://decoverai-bench-corpus-cache/http_logs}"
BASE_URL="https://dbyiw3u3rf9yr.cloudfront.net/corpora/http_logs"

sudo mkdir -p "$OUT/server"
sudo chown -R "$(id -u):$(id -g)" "$OUT"

echo "=== http_logs config: corpus=$CORPUS docs=$DOCS iters=$ITERATIONS cold_iters=$COLD_ITERATIONS probes=$PROBES batch=$BATCH_SIZE conc=$CONCURRENCY shards=$LUCENE_SHARDS kosha_shards=$KOSHA_SHARDS kosha_ingest=$KOSHA_INGEST engines=$ENGINES_CSV ==="

# Prepare corpus directory (download & decompress real OpenSearch Benchmark http_logs files).
CORPUS_ARGS=()
if [ "$CORPUS" != "synthetic" ]; then
  FILES=()
  case "$CORPUS" in
    real_12m) FILES=(documents-181998.json.bz2 documents-191998.json.bz2) ;;
    real_25m) FILES=(documents-181998.json.bz2 documents-191998.json.bz2 documents-201998.json.bz2) ;;
    real_54m) FILES=(documents-181998.json.bz2 documents-191998.json.bz2 documents-201998.json.bz2 documents-211998.json.bz2 documents-221998.json.bz2) ;;
    real_66m) FILES=(documents-181998.json.bz2 documents-191998.json.bz2 documents-201998.json.bz2 documents-211998.json.bz2 documents-221998.json.bz2 documents-231998.json.bz2) ;;
    real_full) FILES=(documents-181998.json.bz2 documents-191998.json.bz2 documents-201998.json.bz2 documents-211998.json.bz2 documents-221998.json.bz2 documents-231998.json.bz2 documents-241998.json.bz2) ;;
    *) echo "unknown HTTP_LOGS_CORPUS=$CORPUS" >&2; exit 1 ;;
  esac

  RAW_DIR="/data/http_logs_raw"
  ACTIVE_DIR="/data/http_logs_active/$CORPUS"
  sudo mkdir -p "$RAW_DIR" "$ACTIVE_DIR"
  sudo chown -R "$(id -u):$(id -g)" /data/http_logs_raw /data/http_logs_active
  rm -f "$ACTIVE_DIR"/*

  echo "=== preparing real OpenSearch Benchmark http_logs ($CORPUS: ${#FILES[@]} file(s)) ==="
  for f in "${FILES[@]}"; do
    BZ="$RAW_DIR/$f"
    JSON="$RAW_DIR/${f%.bz2}"
    if [ ! -s "$JSON" ]; then
      if [ ! -s "$BZ" ]; then
        echo "  fetching $f ..."
        if ! aws s3 cp --only-show-errors "$CORPUS_CACHE_S3/$f" "$BZ" 2>/dev/null; then
          curl -fsSL "$BASE_URL/$f" -o "$BZ.tmp"
          mv "$BZ.tmp" "$BZ"
          aws s3 cp --only-show-errors "$BZ" "$CORPUS_CACHE_S3/$f" 2>/dev/null || true
        fi
      fi
    fi
  done

  # Decompress all missing .json files in parallel so timed ingest never blocks on bz2.
  PIDS=()
  for f in "${FILES[@]}"; do
    BZ="$RAW_DIR/$f"
    JSON="$RAW_DIR/${f%.bz2}"
    if [ ! -s "$JSON" ]; then
      echo "  decompressing $f -> $(basename "$JSON") ..."
      (
        if command -v pbzip2 >/dev/null 2>&1; then
          pbzip2 -dc "$BZ" > "$JSON.tmp"
        elif command -v lbzip2 >/dev/null 2>&1; then
          lbzip2 -dc "$BZ" > "$JSON.tmp"
        else
          bzip2 -dc "$BZ" > "$JSON.tmp"
        fi
        mv "$JSON.tmp" "$JSON"
      ) &
      PIDS+=("$!")
    fi
  done
  for pid in "${PIDS[@]}"; do
    wait "$pid"
  done

  for f in "${FILES[@]}"; do
    ln -sf "$RAW_DIR/${f%.bz2}" "$ACTIVE_DIR/${f%.bz2}"
  done
  ls -lh "$ACTIVE_DIR"/
  CORPUS_ARGS=(--corpus-dir "$ACTIVE_DIR")
else
  if [ "$DOCS" = "0" ]; then
    DOCS="1000000"
  fi
fi

# Helper: check if engine is enabled in ENGINES_CSV.
engine_enabled() {
  case ",$ENGINES_CSV," in
    *",$1,"*) return 0 ;;
    *) return 1 ;;
  esac
}

# Helper scripts for genuine cold cache resets (written to /tmp so shell quoting stays clean).
KOSHA_COLD_HOOK="/tmp/http_logs_cold_kosha.sh"
cat > "$KOSHA_COLD_HOOK" <<'EOF'
#!/bin/bash
set -euo pipefail
sudo docker stop kosha >/dev/null
# Remove all local segment files, span caches, and WAL while keeping _upload_journal
# (only confirmed segment IDs, zero segment data) so boot does not re-LIST S3.
sudo find /data/kosha/data -mindepth 1 -maxdepth 1 ! -name '_upload_journal' -exec rm -rf {} + 2>/dev/null || true
sync
echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
sudo docker start kosha >/dev/null
for i in $(seq 120); do
  curl -sf http://127.0.0.1:8080/v1/readyz >/dev/null 2>&1 && exit 0
  sleep 1
done
echo "kosha /v1/readyz never came back after cold restart" >&2
sudo docker logs --tail 100 kosha >&2 || true
exit 1
EOF
chmod +x "$KOSHA_COLD_HOOK"

PARITY_REPORTS=()

# 1. Kosha (already running on :8080 from workflow setup step, HPA off,
#    KOSHA_FLUSH_MAX_AGE_MS=0, KOSHA_WARMUP_USAGE=off).
if engine_enabled kosha; then
  echo "=== http_logs: Kosha (corpus=$CORPUS docs=$DOCS shards=$KOSHA_SHARDS ingest=$KOSHA_INGEST) ==="
  # Delete any leftover http-logs namespace + S3 objects from a prior run on a kept VM
  # so S3 storage accounting only reflects this run.
  curl -sf -X DELETE -H "Authorization: Bearer ${KOSHA_API_KEY:-sk-bench}" \
    "http://127.0.0.1:8080/v1/namespaces/http-logs?confirm=true" >/dev/null 2>&1 || true
  aws s3 rm --recursive --only-show-errors "s3://$S3_BUCKET/${S3_PREFIX%/}/default/http-logs/" 2>/dev/null || true
  aws s3 rm --recursive --only-show-errors "s3://$S3_BUCKET/${S3_PREFIX%/}/http-logs/" 2>/dev/null || true

  sudo docker inspect --format '{{range .Config.Env}}{{println .}}{{end}}' kosha > "$OUT/server/kosha.env" || true
  KOSHA_PID="$(sudo docker inspect -f '{{.State.Pid}}' kosha)"
  echo "  kosha container pid=$KOSHA_PID"

  $PY "$HERE/run_http_logs.py" \
    --engine kosha \
    --host http://127.0.0.1:8080 \
    --api-key "${KOSHA_API_KEY:-sk-bench}" \
    --admin-api-key "${KOSHA_ADMIN_API_KEY:-sk-bench-admin}" \
    --namespace http-logs \
    --docs "$DOCS" --days "$DAYS" \
    --shards "$KOSHA_SHARDS" \
    --kosha-ingest "$KOSHA_INGEST" \
    --batch-size "$BATCH_SIZE" --concurrency "$CONCURRENCY" \
    --cold-iterations "$COLD_ITERATIONS" --warmup-iterations "$WARMUP_ITERS" \
    --iterations "$ITERATIONS" --probes "$PROBES" \
    --cold-hook "$KOSHA_COLD_HOOK" \
    --server-pid "$KOSHA_PID" \
    --data-dir /data/kosha/data \
    --s3-bucket "$S3_BUCKET" --s3-prefix "$S3_PREFIX" \
    --recreate \
    "${CORPUS_ARGS[@]}" \
    --out "$OUT/kosha.json"

  sudo docker logs --timestamps kosha 2>&1 | gzip > "$OUT/server/kosha.log.gz" || true
  PARITY_REPORTS+=(--parity-against "$OUT/kosha.json")
fi

# Stop Kosha & Postgres before starting Lucene engines (31g heap + page cache needs the 128 GiB VM).
if engine_enabled opensearch || engine_enabled elasticsearch; then
  sudo docker rm -f kosha pg opensearch elasticsearch >/dev/null 2>&1 || true
  sudo sysctl -w vm.max_map_count=262144 >/dev/null
fi

for ENGINE in opensearch elasticsearch; do
  engine_enabled "$ENGINE" || continue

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

  ENG_PID="$(sudo docker inspect -f '{{.State.Pid}}' "$ENGINE")"
  echo "  $ENGINE container pid=$ENG_PID"

  LUCENE_PRE_HOOK="/tmp/http_logs_cold_pre_${ENGINE}.sh"
  cat > "$LUCENE_PRE_HOOK" <<EOF
#!/bin/bash
set -euo pipefail
sudo docker restart "$ENGINE" >/dev/null
for i in \$(seq 60); do
  curl -sf "http://127.0.0.1:9200/_cluster/health?wait_for_status=yellow&timeout=5s" >/dev/null 2>&1 && break
  sleep 2
  if [ "\$i" -eq 60 ]; then
    echo "$ENGINE never came back after cold restart" >&2
    sudo docker logs --tail 100 "$ENGINE" >&2 || true
    exit 1
  fi
done
curl -sf -X POST "http://127.0.0.1:9200/http-logs/_cache/clear" >/dev/null
sync
echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
EOF
  chmod +x "$LUCENE_PRE_HOOK"

  LUCENE_COLD_HOOK="/tmp/http_logs_cold_${ENGINE}.sh"
  cat > "$LUCENE_COLD_HOOK" <<'EOF'
#!/bin/bash
set -euo pipefail
curl -sf -X POST "http://127.0.0.1:9200/http-logs/_cache/clear" >/dev/null
sync
echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
EOF
  chmod +x "$LUCENE_COLD_HOOK"

  $PY "$HERE/run_http_logs.py" \
    --engine "$ENGINE" \
    --host http://127.0.0.1:9200 \
    --namespace http-logs \
    --docs "$DOCS" --days "$DAYS" \
    --shards "$LUCENE_SHARDS" \
    --batch-size "$BATCH_SIZE" --concurrency "$CONCURRENCY" \
    --cold-iterations "$COLD_ITERATIONS" --warmup-iterations "$WARMUP_ITERS" \
    --iterations "$ITERATIONS" --probes "$PROBES" \
    --cold-pre-hook "$LUCENE_PRE_HOOK" \
    --cold-hook "$LUCENE_COLD_HOOK" \
    --server-pid "$ENG_PID" \
    --data-dir "$DATA" \
    --recreate \
    ${PARITY_REPORTS[@]+"${PARITY_REPORTS[@]}"} \
    "${CORPUS_ARGS[@]}" \
    --out "$OUT/$ENGINE.json"

  sudo docker logs --timestamps "$ENGINE" 2>&1 | gzip > "$OUT/server/$ENGINE.log.gz" || true
  PARITY_REPORTS+=(--parity-against "$OUT/$ENGINE.json")
  sudo docker rm -f "$ENGINE" >/dev/null 2>&1 || true
done

# Final combined report & cross-engine parity check across all generated engine JSONs.
REPORT_FILES=()
for eng in kosha opensearch elasticsearch; do
  [ -f "$OUT/$eng.json" ] && REPORT_FILES+=("$OUT/$eng.json")
done
if [ "${#REPORT_FILES[@]}" -gt 0 ]; then
  $PY "$HERE/http_logs_spec.py" report "${REPORT_FILES[@]}" | tee "$OUT/summary.md"
fi

echo "HTTP-LOGS-BENCH-COMPLETE $OUT"
