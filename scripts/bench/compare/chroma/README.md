# Local Kosha vs Chroma comparison

A small single-machine harness comparing **Kosha** and **Chroma** on vector kNN
and metadata-filtered kNN. It does **not** replace the 10M MS MARCO scale
benchmarks in [docs/benchmarks.md](../../../../docs/benchmarks.md); it answers
a narrower local question: on one machine, given the same clustered 384-d
corpus and exact brute-force ground truth, how do Kosha and Chroma compare on
ingest throughput, query latency, recall@10, and on-disk footprint?

## What it runs

| Piece | Setting |
| --- | --- |
| Kosha | Local release `kosha-server` (`KOSHA_ROLE=standalone`, `KOSHA_AUTH=disabled`, `KOSHA_FLUSH_THRESHOLD=50000`, `KOSHA_FLUSH_MAX_AGE_MS=0`, `KOSHA_COMPACTION_INTERVAL_MS=0`), single flush after ingest |
| Chroma | Local HTTP server (`chroma run --path ...`) via `chromadb.HttpClient` |
| Corpus | 10,000 synthetic docs × 384-d float32 unit-normalized vectors (50 Gaussian clusters, seed 42) with `category` (10 values), `tier` (2 values), and `year` (`2020..2025`) |
| Queries | 100 query vectors from the same distribution, 1 untimed warmup pass + 5 timed passes (500 timed queries per workload), `k=10`, IDs + scores/distances only |
| Workloads | 1. Unfiltered kNN (cosine)<br>2. Equality-filtered kNN (`category == "catX"`, ~10% selectivity)<br>3. Compound-filtered kNN (`category == "catX" AND year >= 2023`, ~5% selectivity) |
| Index params | Kosha: SPFresh/IVF (`num_candidates=100`, `no_cache=true`, `source_includes=[]`). Chroma: HNSW (`space=cosine`, defaults `M=16`, `ef_construction=100`, `ef_search=100`, `include=["distances"]`) |
| Ground truth | Exact brute-force cosine similarity in NumPy (`query_vecs @ doc_vecs.T`) |

## Fairness notes

- Both engines run as local HTTP servers on `127.0.0.1` with persistent
  client connections so loopback HTTP overhead is present on both sides.
- Kosha result caching is explicitly disabled (`no_cache: true`) so repeated
  passes measure actual vector search rather than cache hits.
- Both engines return IDs and scores/distances only (no stored vectors or
  document payloads).
- This is a single-client sequential microbench at 10k vectors. At 10k vectors
  both indexes fit comfortably in RAM; it does not test S3 cold reads,
  multi-tenant isolation, or multi-million-vector scale.

## Run

```bash
scripts/bench/compare/chroma/run_local.sh
```

Override corpus size or Kosha binary if desired:

```bash
KOSHA_BIN=target/release/kosha-server \
  scripts/bench/compare/chroma/run_local.sh --docs 10000 --dim 384 --reps 5
```

Outputs (data directories, server logs, and `results.json`) are written under
the gitignored `scripts/bench/compare/out/chroma/`.

Recorded local results live in [RESULTS.md](RESULTS.md).
