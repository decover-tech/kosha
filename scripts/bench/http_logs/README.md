# `http_logs` Log-Analytics Benchmark (#701)

Side-by-side log-analytics benchmark comparing **Kosha**, **OpenSearch 3.10.1**, and **Elasticsearch 9.5.7** on the same single-node hardware and corpus (real OpenSearch Benchmark `http_logs` presets `real_12m` / `real_25m` / `real_54m` / `real_66m` / `real_full`, or the deterministic multi-day synthetic generator).

## What it measures
1. **Sustained ingest:** events/sec (multi-process `ProcessPoolExecutor` client to avoid Python's GIL), bulk batch p50/p90/p99 latency, and full container cgroup CPU & RSS.
2. **Time until searchable:** p50/p90/p99 from write acknowledgement to visibility in search (Kosha strong inline tail vs Lucene `refresh_interval=1s`).
3. **Dashboard query latency (true cold & warm, p50/p90/p99):**
   - `recent_status_{15m,24h,7d}`: `range(@timestamp)` + `term(status=200)`, sorted `@timestamp desc`, top 100.
   - `date_hist_terms_{15m,24h,7d}`: `date_histogram` (`1m`/`1h`) + `terms(status)` + `terms(request)`.
   - `size_percentiles_24h`: `percentiles(size)` `[50, 90, 95, 99]` over 24h.
   - `request_text_search_24h`: full-text `match(request="post")` within 24h (`kosha_standard` analyzer on Lucene for exact parity).
4. **Storage & list-price cost:** S3 bytes + per-file breakdown for Kosha (`$0.023/GB-month` S3 Standard) vs on-disk Lucene store bytes for OpenSearch/Elasticsearch (`$0.08/GB-month` gp3 EBS).
5. **Parity gate (#83):** fails if any cold or warm query returns `total_hits == 0`, errors > 0, empty aggregations, or mismatched `total_hits` across engines.

## Local run (against a running `kosha-server`)

```bash
python3 scripts/bench/http_logs/run_http_logs.py \
  --engine kosha \
  --host http://127.0.0.1:8080 \
  --api-key sk-kosha-dev \
  --namespace http-logs-bench \
  --docs 100000 --days 30 --iterations 20 \
  --recreate \
  --out /tmp/kosha-http-logs.json
```

## Full VM run (via `.github/workflows/benchmark.yml`)

```bash
# 12.41M real events / 10.0 days (default preset)
gh workflow run benchmark.yml --ref main \
  -f suite=http_logs -f run_recall_check=false -f keep_vm=false \
  -f http_logs_opts="corpus=real_12m docs=0 iterations=50 cold_iterations=5 warmup=5 probes=20 batch=5000 conc=12"

# 53.82M real events / 30.2 days (30-day retention check)
gh workflow run benchmark.yml --ref main \
  -f suite=http_logs -f run_recall_check=false -f keep_vm=false \
  -f http_logs_opts="corpus=real_54m docs=0 iterations=30 cold_iterations=3 warmup=3 probes=20 batch=5000 conc=12"
```

Recorded `m7i.8xlarge` results and ranked bottlenecks live in [docs/benchmarks.md](../../../docs/benchmarks.md#log-analytics-http_logs-701).
