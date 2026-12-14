# HTTP CPU per query benchmark

This harness measures server process user + system CPU seconds per completed
query, QPS, p50/p95/p99, errors, and peak process thread count. It checks ordered
IDs, scores (rounded to eight decimals), and total hits against the first binary
on every response. Scalar/prepared BM25 bit equality is separately unit tested.

Contended-host observations and limitations: [before/after report](results/README.md).

Requirements: release `kosha-server` binaries, Python 3.9+, `psutil`.
Build both revisions with the same Rust toolchain, profile, and features. Preserve
the binaries separately before building the next revision. The checked-in run
compares the #1005 merge (`42ee8dc3`) with this change, default server features.

```sh
cargo build --release -p kosha-server
# Copy each revision's binary to /tmp/kosha-before and /tmp/kosha-after.
cat > /tmp/query-cases.json <<'JSON'
[
  {"label": "before", "binary": "/tmp/kosha-before", "env": {}},
  {"label": "after", "binary": "/tmp/kosha-after", "env": {}}
]
JSON
python3 scripts/bench/query_cpu/run.py \
  --cases /tmp/query-cases.json --data-dir /tmp/query-cpu-fixture \
  --output /tmp/query-cpu-results.json --prepare --seconds 5 --repeats 3
```

`--prepare` requires an empty directory. Subsequent runs omit it and must use the
same `--segments`, `--docs-per-segment`, and `--dims`. Never use application data.
The server disables authentication and must run on an isolated development host.
Application environment variables are removed before starting each server;
per-case `env` supplies explicit experiments. Result caching, compaction, and
automatic flushes are disabled. Each prepared write batch is explicitly flushed.

The deterministic fixture has 24 × 1,000 documents in `large` and 2 × 1,000 in
`small`, text/keyword fields, and 32-dimensional vectors. Each cell cycles both
namespaces evenly and eight queries: single/multiple-term BM25, filtered BM25,
vector, or hybrid. Every query is warmed three times before measurements.
Defaults test 1, 4, 16, and 32 clients; repeat order alternates before/after.
Reports include binary hashes, environment overrides, answer signatures, and
individual runs. Compare medians per workload/concurrency, not pooled percentiles.

Limits: local warm storage, a small synthetic corpus, closed-loop clients, and
short cells do not predict cold S3 or production performance. Python clients can
become the bottleneck; inspect reported client CPU seconds. Peak threads includes
all server threads, not just query workers. Mac performance/efficiency cores and
background work introduce variance. Use a dedicated production-like host with
longer cells before rollout, including cold/mixed caches, larger/skewed segments,
real vector dimensions, overload/error rates, and per-tenant queue latency.

The new defaults are two workers per shared lane, automatic task grain, and
min(available CPU parallelism, 32) admitted searches. Restore the previous
scheduling policy with `KOSHA_SEARCH_THREADS_PER_QUERY=0`,
`KOSHA_SEARCH_SEGMENT_BATCH_SIZE=1`, `KOSHA_MAX_CONCURRENT_SEARCHES=32`.
BM25 arithmetic preparation and posting-block batching remain enabled.
