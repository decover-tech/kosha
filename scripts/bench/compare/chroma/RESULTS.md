# Local Kosha vs Chroma results

Single-machine local microbench comparing **Kosha** (`kosha-server`, release
build) and **Chroma** (`chromadb==1.5.9`, local HTTP server) on 10,000 × 384-d
clustered float32 vectors with structured metadata.

> [!NOTE]
> This is a single-client local microbench at 10k vectors where both indexes fit
> in RAM. It does **not** replace the 10M MS MARCO scale benchmarks in
> [docs/benchmarks.md](../../../../docs/benchmarks.md).

## Environment

| | |
| --- | --- |
| Date (UTC) | `2026-11-30T03:36:13Z` |
| Machine | Apple M3 Pro (11 cores), 18 GiB RAM, `macOS-26.5.2-arm64` |
| Kosha | `kosha-server` `0.2.0`, release build from git `a4d82f9` (`KOSHA_ROLE=standalone`, `KOSHA_AUTH=disabled`, single flush) |
| Chroma | `chromadb==1.5.9` (`chroma run` local HTTP server, `chromadb.HttpClient`) |
| Corpus | 10,000 docs × 384-d f32 unit-normalized vectors (50 Gaussian clusters, noise scale `0.45 / sqrt(384)`, seed `42`) |
| Queries | 100 queries × 5 timed passes = 500 timed queries per workload (+ 1 untimed warmup pass), `k=10`, cosine, IDs + scores/distances only |
| Index settings | Kosha: SPFresh/IVF (`num_candidates=100`, `no_cache=true`). Chroma: HNSW (`space=cosine`, defaults `M=16`, `ef_construction=100`, `ef_search=100`) |

## Ingest and disk footprint

Batched upserts (500 docs/batch) over loopback HTTP, followed by a single
`/flush` on Kosha.

| Engine | Upsert | Flush | Total | Throughput | On-disk data dir |
| --- | ---: | ---: | ---: | ---: | ---: |
| Kosha | 2.00 s | 0.37 s | **2.37 s** | 4,223 docs/s | 31.2 MiB (`32,755,396` B) |
| Chroma | 1.57 s | — | **1.57 s** | 6,381 docs/s | 21.6 MiB (`22,636,880` B) |

## Query latency and recall@10

Recall@10 and top-1 match rate are measured against exact brute-force cosine
similarity (`query_vecs @ doc_vecs.T` in NumPy). Every phase had `0` errors and
`0` zero-hit queries.

| Workload | Selectivity | Engine | p50 | p90 | p95 | p99 | Mean | Recall@10 | Top-1 |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Unfiltered kNN (`k=10`) | 100% | Kosha | 1.02 ms | 1.19 ms | 1.24 ms | 1.42 ms | 1.05 ms | 1.0000 | 1.0000 |
| Unfiltered kNN (`k=10`) | 100% | Chroma | **0.82 ms** | 1.12 ms | 1.45 ms | 1.91 ms | 0.90 ms | 1.0000 | 1.0000 |
| Equality-filtered kNN (`category == "catX"`) | 10.0% | Kosha | **2.09 ms** | 2.65 ms | 2.81 ms | 3.23 ms | 2.17 ms | 1.0000 | 1.0000 |
| Equality-filtered kNN (`category == "catX"`) | 10.0% | Chroma | 4.76 ms | 6.61 ms | 7.47 ms | 10.97 ms | 5.17 ms | 1.0000 | 1.0000 |
| Compound-filtered kNN (`category == "catX" AND year >= 2023`) | 5.01% | Kosha | **1.60 ms** | 2.95 ms | 3.91 ms | 8.39 ms | 2.44 ms | 1.0000 | 1.0000 |
| Compound-filtered kNN (`category == "catX" AND year >= 2023`) | 5.01% | Chroma | 6.19 ms | 6.89 ms | 7.16 ms | 7.54 ms | 6.29 ms | 1.0000 | 1.0000 |

## Notes

- **Recall parity**: Both engines achieved `1.0000` recall@10 and `1.0000` top-1
  match rate across all three workloads on this clustered 384-d corpus.
- **Unfiltered kNN**: Chroma's in-memory HNSW edges out Kosha at p50 (0.82 ms vs
  1.02 ms), while Kosha has lower p99 tail latency (1.42 ms vs 1.91 ms).
- **Filtered kNN**: Kosha is **2.3× faster at p50** on the 10% equality filter
  (2.09 ms vs 4.76 ms; 3.4× at p99) and **3.9× faster at p50** on the 5%
  compound equality + range filter (1.60 ms vs 6.19 ms). Kosha's compound
  filtered workload had one 141.7 ms max outlier that lifted its p99 to 8.39 ms.
- **Ingest & disk**: Chroma ingested 10k vectors faster (1.57 s vs 2.37 s) and
  used less local disk (21.6 MiB vs 31.2 MiB, which includes Kosha's WAL and
  immutable segment files).
- **Reproduce**: `scripts/bench/compare/chroma/run_local.sh` (see
  [README.md](README.md)).
