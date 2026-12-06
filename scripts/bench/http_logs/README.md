# `http_logs` Log-Analytics Benchmark (#701)

Side-by-side log-analytics benchmark comparing **Kosha**, **OpenSearch 3.10.1**, and **Elasticsearch 9.5.7** on the same single-node hardware and corpus (OpenSearch Benchmark `http_logs` or the deterministic multi-day synthetic generator).

## What it measures
1. **Sustained ingest:** events/sec, bulk batch p50/p90/p99 latency, server CPU & RSS.
2. **Time until searchable:** p50/p90/p99 from write acknowledgement to visibility in search.
3. **Dashboard query latency (cold & warm, p50/p90/p99):**
   - `recent_status_{15m,24h,7d}`: `range(@timestamp)` + `term(status=200)`, sorted `@timestamp desc`, top 100.
   - `date_hist_terms_{15m,24h,7d}`: `date_histogram` (`1m`/`1h`) + `terms(status)` + `terms(request)`.
   - `size_percentiles_24h`: `percentiles(size)` `[50, 90, 95, 99]` over 24h.
   - `request_text_search_24h`: full-text `match(request="images")` within 24h.
4. **Storage & list-price cost:** bytes stored and list-price $/GB-month retained (S3 Standard `$0.023` vs gp3 EBS `$0.08`).
5. **Parity gate (#83):** fails if any query returns `total_hits == 0`, errors > 0, or mismatched `total_hits` across engines.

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
gh workflow run benchmark.yml --ref main -f suite=http_logs -f keep_vm=false
```
