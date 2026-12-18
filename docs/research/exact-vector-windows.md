# Exact vector read windows

Enable `KOSHA_KNN_BATCH_EXACT_READS=1` on an isolated S3 query replica. The default is off. The switch is independent of posting batching, shared reads and deferred metadata. No reindexing or file format changes are needed.

The planner still chooses the search mode. On eligible plain filtered queries, exact segments keep the sorted, live candidate selection as vector run offsets. Adaptive plans reuse their cost calculation. Ordinary exact and mixed plans also prepare runs when the selected subset fits 100,000 candidates and 96 MiB of raw vectors. Whole local files, explicit full scans, unavailable headers, model mismatches and unsupported query shapes keep their existing paths.

Token and phrase filters load the inverted index up front. Once their candidate sets are available, exact reads can use the same windows as term filters. With `KOSHA_KNN_DEFER_METADATA=1`, these searches can postpone document offsets until ranking even if exact read batching is disabled. An ID predicate anywhere in either filter tree requires offsets before scoring. Hybrid rankings also keep their original path.

A window contains up to 256 missing coalesced ranges, at most 32 MiB, with existing request and process hydration limits still enforced. A segment can span windows. Each window holds any unqueued spans until scoring finishes. Per-segment reduction uses the existing exact score and document sequence ordering. A failed prepared read marks the segment lost, including previously scored windows. Deadline checks run between windows and at shared-read waits. They cannot interrupt an in-progress object-store request.

## Measurements

Use `timings=true` with the result cache bypassed. The client stopwatch and `timings.total_ms` measure the full request. The search log separates `query_pool_wait_ms`, `knn_plan_ms`, `knn_exact_fetch_ms` and `knn_exact_local_ms`. Fetch includes shared waits. Local includes cached reads, decoding, arithmetic and merging. Both are components of score time. The candidate and range worker microseconds accumulate across parallel workers and must not be added to wall time. Planned ranges can exceed actual GETs because of sharing and intervening cache hits.

Run the synthetic server benchmark on the same host for both paths.

```sh
KOSHA_BENCH_S3_LATENCY_MS=5 RAYON_NUM_THREADS=4 cargo test --locked -p kosha-server --features s3,postgres --bin kosha-server -- exact_batch_comparison --ignored --nocapture
```

One Apple M3 Pro debug run with deferred metadata, a 5 ms delay per fake object-store request, 95 segments, 768 dimensions, k=60 and contiguous candidates gave these results. Ordered pages, scores, physical GET counts and transferred bytes matched.

| Eligible vectors | Dispatches before / after | Total before / after | All GETs each | Bytes each |
| --- | --- | --- | --- | --- |
| 12,834 | 95 / 2 | 1,124 / 315 ms | 594 | 47,225,300 |
| 7,277 | 95 / 1 | 1,048 / 274 ms | 594 | 29,860,836 |

Set `KOSHA_BENCH_SPARSE=1` on the same command to generate gaps over 64 KiB, force adaptive pricing, enable shared reads and run two or three phrasings concurrently. The fixture checks ordered results against the unbatched control. Each request has its own scoring state. The physical GET split among simultaneous searches depends on scheduling.

## Release gate

Use the same manifest, filters and candidate budget for an isolated replay. Alternate control and candidate order. Compare ordered IDs and scores, failed or degraded segments, physical GETs, bytes, memory and latency for each search and the slowest member of each group. Include mixed plans and pressure from a second tenant. Require grouped and warm p95 under five seconds, cold p95 under fifteen seconds and no timeout, degraded result or memory kill before considering routing changes.
