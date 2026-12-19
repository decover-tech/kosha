# Measuring warm posting pruning across segments

Can a global threshold eliminate enough vector reads to justify maintaining it?
Use the same immutable snapshot, request vectors, filters, k, worker pool,
candidate budget and query order in each arm. Warm the decoded postings
with the ranged fetch path enabled. Bypass whole-response caching. Check
`knn_postings_cached` against `knn_postings` on every measured request.

Enable `KOSHA_KNN_FILTERED_GLOBAL_RESCORE=1`, retain strict i8 bounds and
keep the experimental bound stop disabled. Restart the searcher for each
setting of `KOSHA_KNN_GLOBAL_FLOOR`.

| Mode | What to measure |
|---|---|
| `off` (default) | Record ordered IDs, score bits, recall against exhaustive filtered search, visits, existing `knn_bound_skips` and wall time. |
| `oracle` | Keep all baseline scoring. Test the remaining eligible cached posting certificates against the final global kth lower bound before exact rescoring. `knn_oracle_postings`, `knn_oracle_rows` and `knn_oracle_bytes` report the additional work this would avoid. |
| `progressive` | Publish a monotone kth lower bound after each successful supported segment. Other workers read the latest available bound while scanning cached suffixes. `knn_floor_skips` counts realized additional skips already included in `knn_bound_skips`. Compare wall time to the baseline. |

Both experimental modes report `knn_floor_ready_after`, the number of
participating segment probes completed when k lower bounds first became
available. Zero means the threshold never became available. The publishing
order can change the amount of pruning with parallel workers.

## Scope and accounting

- The query owns the heap. Only successful, unit-normalized cosine probes
  contribute. RaBitQ, compact scans and exact plans do not publish.
- A segment must first establish its own k acceptable hits in the existing
  prefix. This preserves the decision to refill. Cold misses, short
  prefixes, unsupported postings and refill scans follow the original path.
- A skip requires the same radius screen and measured payload envelope as
  the local test. Equality stays competitive. The skipped candidates have
  upper bounds strictly below a threshold already supported by k retained
  lower bounds. Removing them cannot lower the final global kth bound.
- The oracle measures the ceiling for this particular suffix rule. It
  counts each passing vector once, including integer-screen rejects. Bytes
  cover logical vector inputs only, excluding IDs, scales and metadata.
  Building a missing envelope reads the payload. Run the oracle separately
  since it warms envelopes, records one small sample per eligible posting
  and adds synchronization. Its timings do not predict production savings.

Reject comparisons with any changed ordered ID, score bit, degraded
segment, or mismatched plan. Include hard queries and short filtered pages.
A small oracle count rules out large savings from this certificate alone.

## Reproducible local check

Run `cargo test --locked -p kosha-query -p kosha-segment --lib global_floor -- --nocapture`.
The deterministic test uses one worker so the strong segment publishes
first. It exercises the favorable case with tied local scores. Measure a
representative workload separately before enabling the optimization.
