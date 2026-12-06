# Benchmarks

How the numbers in the README were produced, which comparisons do not exist yet, and how to rerun both harnesses. The Kosha rows and the August OpenSearch rows are copied from [scripts/bench/bm25_scale/RESULTS.md](../scripts/bench/bm25_scale/RESULTS.md) or from [DESIGN.md](../DESIGN.md). The 2026-11-29 same-corpus rows are copied from the benchmark workflow logs named in that table. Nothing here was filled in by guesswork.

## What to quote

Next to other engines, quote the 2026-11-28/29 same-corpus table under [Same-corpus OpenSearch and Elasticsearch](#same-corpus-opensearch-and-elasticsearch) (Kosha, OpenSearch, Elasticsearch, Lance). The Kosha-only rows below are the earlier November runs, kept for history and for kNN.

Kosha, 8 QPS open loop, top 10, 30 minutes per phase, recorded 2026-11-20/21 on `main` after pulls #362 and #373.

| Workload | Phase | p50 | p90 | p99 | Errors | Run |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| BM25, 10M MS MARCO passages | fresh pod after warmup, result cache off | 32.7 ms | 74.5 ms | 201 ms | 0 | [44843615336](https://github.com/decover-tech/Kosha/actions/runs/44843615336) |
| BM25, same | fresh pod after warmup, result cache off | 29.0 ms | 66.4 ms | 175 ms | 0 | [44892212058](https://github.com/decover-tech/Kosha/actions/runs/44892212058) |
| BM25, same | warm, result cache off | 29.0 ms | 63.5 ms | 170 ms | 0 | 44892212058 |
| BM25, same | warm, result cache on | 1.7 ms | 12.1 ms | 66 ms | 0 | 44892212058 |
| kNN, 10M × 1024-d f32, `k=10`, `num_candidates=100` | fresh pod after warmup, cache off | 88.5 ms | 113 ms | 607 ms | 263 (`429`) | [44876437446](https://github.com/decover-tech/Kosha/actions/runs/44876437446) |
| kNN, same | warm, cache on | 88.0 ms | 111 ms | 222 ms | 0 | 44876437446 |

Recall@10 of that kNN run against exact brute force, 100 queries: mean 0.90, median 1.0, minimum 0.5, top-1 100%.

"Fresh pod" waits until `/readyz`, which is after the namespace has been preloaded. It is not an on-demand cold read. The BM25 preload of the 23 GB working set took 7.3 minutes on that run. The vector namespace (~249 GB) took 1h55m and the following run hit the 2h warmup timeout. Warm cache-on and cache-off kNN medians match, so those kNN responses do not look like result-cache hits.

Per-request logs for runs from 44892212058 on are archived under `runs/<run_id>/` in the bench corpus bucket, which is private.

### Hardware and build

The benchmark workflow (`.github/workflows/benchmark.yml`) provisions the VM described in [scripts/bench/bm25_scale/vm/README.md](../scripts/bench/bm25_scale/vm/README.md): an `m7i.8xlarge` (32 vCPU, 128 GB) with the segment bucket in the same region. The November result rows cite the Actions run id and do not repeat the instance type, so treat "m7i.8xlarge" as the workflow's machine, not a line item restated on those rows.

The server image is the repo's Dockerfile. The workflow can pass `KOSHA_RUSTFLAGS`. The November note says the runs are `main` plus #362 and #373. Kosha's crate version at the time of this write-up is `0.1.0` (`Cargo.toml`). The Docker image that CI publishes for a `v*` tag is `decoverai/kosha` (see [development.md](development.md#which-docker-image)).

### Dataset

BM25 and the vector runs use Cohere's MS MARCO v2.1 passage corpus (`fetch_msmarco.py`, `fetch_msmarco_embeddings.py` under [scripts/bench/bm25_scale](../scripts/bench/bm25_scale)). The 10M BM25 load is the `segment` text column, real MS MARCO queries cycled in dataset order, 10,000,000 docs, about 9.91 GB of text, 167 segments in the August write-up and 200 segments in the November tail analysis. The vector corpus is 1024-dimensional f32. turbopuffer's own vector page disagrees with itself on shape (1024-d vs 768-d f16); Kosha's corpus is 1024-d f32.

An earlier synthetic corpus (`generate_corpus.py --docs 10000000 --avg-bytes 900 --seed 42`, Zipf vocabulary of 50,000 terms) is what the OpenSearch row below was loaded with. It is reproducible from that command. It is not MS MARCO.

### OpenSearch, and why it is not in the same table

Recorded 2026-08-06, [RESULTS.md](../scripts/bench/bm25_scale/RESULTS.md):

| | p50 | p90 | p99 |
| --- | ---: | ---: | ---: |
| OpenSearch warm | 12.3 ms | 24.8 ms | 62.1 ms |
| OpenSearch "cold" | 18.5 ms | 38.2 ms | 98.1 ms |

Domain: staging OpenSearch, 2× `r8g.large.search`, index `bm25-bench-10m`, 5 shards / 1 replica, BM25 `k1=1.2` / `b=0.75`, forcemerged to 5 segments per shard. 961/961 successes, about 8.0 QPS. The OpenSearch version of that domain is not written down in the results file.

The "cold" phase only calls `POST /_cache/clear`. There was no node-shell access to drop the OS page cache, so the cold number is a weaker condition than a process restart. The results file says the warm numbers are the ones to use, and that Kosha's attempt on this same synthetic namespace was aborted. No clean Kosha percentile exists for that corpus.

Do not subtract these from the MS MARCO rows.

### Same-corpus OpenSearch and Elasticsearch

Recorded 2026-11-29 on one `m7i.8xlarge`, the same 10M MS MARCO corpus (the bench corpus cache's `msmarco-10m`), the same `queries.txt` (1,677 queries), open-loop 8 QPS, top 10, 1,800 seconds per phase, ids only (`_source: false`). Client latency is `query_bench.py`'s percentile. 14,401 requests, 0 errors, 0 zero-hit responses in every phase. Request-cache hit deltas were 0 in every phase, including the defaults phases, so those two phases are not a result-cache comparison. Kosha's cache-on row above is a result-cache hit path.

| Engine | Phase | p50 | p90 | p99 | Run |
| --- | --- | ---: | ---: | ---: | --- |
| OpenSearch 3.10.1 | warm, request cache off | 6.6 ms | 8.6 ms | 10.7 ms | [46225911925](https://github.com/decover-tech/kosha/actions/runs/46225911925) |
| OpenSearch 3.10.1 | warm, request cache at default | 6.4 ms | 8.4 ms | 10.6 ms | 46225911925 |
| Elasticsearch 9.5.7 | warm, request cache off | 6.4 ms | 9.8 ms | 13.3 ms | [46230873683](https://github.com/decover-tech/kosha/actions/runs/46230873683) |
| Elasticsearch 9.5.7 | warm, request cache at default | 6.4 ms | 9.7 ms | 13.2 ms | 46230873683 |
| Kosha (segments on S3, warmed to RAM + local disk) | warm, result cache off | 13.8 ms | 23.7 ms | 36.3 ms | [46119479389](https://github.com/decover-tech/kosha/actions/runs/46119479389) |
| Kosha | warm, result cache on | 2.1 ms | 9.8 ms | 24.5 ms | 46119479389 |
| Lance 14.0.3 on S3, Iceberg REST catalog, top-10 ids read from S3 per query | warm, no result cache | 41.2 ms | 68.9 ms | 116.9 ms | [46238888714](https://github.com/decover-tech/kosha/actions/runs/46238888714) |
| Lance, same | cold first pass (1,678 requests) | 109.2 ms | 173.1 ms | 362.8 ms | 46238888714 |

One node, heap `-Xms31g -Xmx31g`, 8 primary shards, 0 replicas, `refresh_interval: -1`, one refresh, then `_forcemerge?max_num_segments=1`. BM25 `k1=1.2` / `b=0.75`. Analyzer `kosha_standard` (whitespace, lowercase, ASCII edge punctuation), not Lucene's `standard` analyzer. Security off. The query cache stayed at the engine default. Translog durability and the codec stayed at the engine default.

OpenSearch store size 19.93 GB, bulk 174.1 s, refresh 3.5 s, force-merge 103.2 s. Both force-merge calls reported 8/8 shards successful, and `_stats` still said 175 segments. Elasticsearch store size 9.88 GB, bulk 160.2 s, refresh 3.2 s, force-merge 73.0 s, 8 segments. Elasticsearch refused `search.concurrent_segment_search.enabled` (not a recognized persistent setting). OpenSearch accepted `search.concurrent_segment_search.mode=all`. Lucene versions reported by the nodes: OpenSearch 10.6.0, Elasticsearch 10.5.2.

The Kosha rows are a same-campaign `suite=bm25` run (`mode=restore`, `bm25_docs=10m`, `warm_gate=queries`, `return_fields=ids`) on 2026-11-28 at 76aa3bd; the other engines ran on 2026-11-29 at 440022a / 1631178, and only bench scripts changed between those commits. They replace the 44892212058 rows above as the numbers to quote next to the Lucene engines. Kosha's published index is about 200 segments and a 48 GiB in-process segment cache. These engines use a 31 GiB heap and the page cache, and OpenSearch was still on 175 segments. Ranking was not compared. The August table above is a different corpus and a different cluster.

Both engines, one node, heap `-Xms31g -Xmx31g` (the compressed-oops ceiling; the rest of the 128 GiB is the page cache). Index: 8 primary shards, 0 replicas, `refresh_interval: -1` for the load and for the measured window, one `_refresh`, then `_forcemerge?max_num_segments=1` (one segment per shard). BM25 `k1=1.2` / `b=0.75`. Analyzer `kosha_standard`: whitespace, lowercase, ASCII punctuation stripped from token edges, empty tokens dropped — Kosha's `standard` chain, not Lucene's `standard` analyzer. Translog durability and the codec stay at each engine's default. Security is off. `search.concurrent_segment_search` is set to OpenSearch `mode=all` and Elasticsearch `enabled=true`; with one segment per shard that setting does not add threads inside a shard, and the 8 shards are the per-query parallelism. A refusal from either engine is stored on `load.json` and the run continues.

Two warm phases, warmup not included in the percentile. `warm_nocache` disables the request cache (`index.requests.cache.enable=false`) and sends `request_cache=false`. `warm_defaults` turns that setting back on and does not pass `request_cache`. The query cache is left at the engine default. `index.queries.cache.enabled` is static, and OpenSearch 3.10.1 rejects a settings update that includes it (run 46221508057, after a finished 10M load). A scoring `match` does not use the query cache. A default request cache does not store a `size: 10` hit list; each phase JSON records the cache hit and miss deltas. Hits are `_id` and `_score` only when the workflow `return_fields` is `ids` (the current Kosha default). `track_total_hits` is 10,000.

Client latency is `query_bench.py`'s open loop and its percentile, including the time to read and parse the body. A 200 with failed shards or `timed_out` is an error. The page cache is not dropped. This is not a cold-from-S3 number: the Lucene index is the data.

List-price assumptions recorded on `load.json`, not a bill: `m7i.8xlarge` Linux on-demand in us-east-1 at $1.6128/hour (public price on 2026-11-28); the harness's 1,000 GB root volume; gp3 at $0.08/GB-month (the rate cited in [docs/research/389-cost-tiering.md](research/389-cost-tiering.md)), which is $80/month for that volume. Index bytes are filled in by the run. Multiplying them by $0.08 is still a list price.

Same machine, one campaign, `keep_vm` until the last run. `duration=1800` is the 30-minute phase behind the Kosha rows and behind the 2026-11-29 rows. `suite=lucene` runs both engines in one job and can fill the 350-minute limit at that duration, so the runs above were dispatched separately.

```bash
gh workflow run benchmark.yml --ref main \
  -f suite=bm25 -f mode=restore -f bm25_docs=10m \
  -f qps=8 -f duration=1800 -f warm_gate=queries -f return_fields=ids \
  -f keep_vm=true

gh workflow run benchmark.yml --ref main \
  -f suite=opensearch -f qps=8 -f duration=1800 \
  -f return_fields=ids -f keep_vm=true

gh workflow run benchmark.yml --ref main \
  -f suite=elasticsearch -f qps=8 -f duration=1800 \
  -f return_fields=ids -f keep_vm=false
```

`suite=none` with `keep_vm` left false tears a kept VM down. Shard count defaults to 8 (`LUCENE_SHARDS` on `run_lucene.sh`); it is not a workflow input.

Fairness, for anyone quoting the 2026-11-29 table next to the November Kosha rows:

- Kosha's cited warm row is a different boot (Actions run 44892212058). Re-run `suite=bm25` in the same campaign for a same-day pair. That November run waited for `/readyz` after a preload and may have returned stored fields; the commands above use `warm_gate=queries` and `return_fields=ids`, which is what the Lucene phases copy.
- Kosha scores its ~200 segments in parallel. The harness asks for 8 shards force-merged to 1 segment each. Elasticsearch got there (8 segments). OpenSearch's two force-merge calls both reported 8/8 shards successful and `_stats` still said 175 segments, so that run could also search inside a shard (`mode=all` was accepted). Eight shards is the harness default, not a tuned result.
- Kosha's bench pins a 48 GiB segment cache inside the process. The Lucene heap is 31 GiB, with the page cache holding the index. Same machine, different split.
- Replicas are 0 because the node is alone. The August row's replica and its 2× `r8g.large.search` domain do not apply.
- Ranking is not compared. The analyzer is aligned with Kosha `standard` so the token stream is the same kind of work, not so the top-10 ids match.
- Elasticsearch 9.5.7 is Elastic License 2.0 and is pulled at runtime. OpenSearch 3.10.1 is Apache-2.0.

### Lance over an Iceberg REST catalog

**Fairness correction (2026-11-30, [#698](https://github.com/decover-tech/kosha/issues/698)).** The Kosha and Lance warm rows above did not do the same work per query. Kosha's `warm_gate=queries` warmup loads its working set into memory and local disk before timing, so its timed queries do not read postings or stored ids from S3. The Lance warm phase projected `id` in the search, so every query read the 10 external ids from the data files on S3. An external reproduction on pylance 14.0.3 split the 41.2 ms p50 into about 10.5 ms of BM25 ranking and 30.9 ms of id reads from S3. With a resident `_rowid -> id` map, it measured Lance 15.0.0 at 6.2 ms p50 (2 partitions) and 3.8 ms (17 partitions). Don't quote the 41.2 ms row as Lance's warm latency. Two changes to the harness:

- `run_lance.sh` adds a `warm_nocache_idmap` phase (`query_bench_lance.py --id-source map`). It builds the id map once, before timing, and records the map's build time and Arrow bytes. The search returns only `_rowid` and `_score`, and the summary's `split_ms` gives ranking and id-lookup percentiles separately. The original `warm_nocache` (`--id-source take`) still runs for comparison.
- Kosha phase JSONs now include `remote_fetches`: posting and doc-store object-store fetches (ranged GETs and whole files, plus bytes) in the measured window, diffed from `/v1/stats`. A warm row should be labeled "on S3" only if that count is non-zero.

This harness still does not run a sustained-throughput or peak-RSS phase. The external run measured one at a 180 s hold: Kosha 174.8 QPS at C32 (40.6% HTTP 429 at C64), Lance 1,204–1,438 QPS, and peak RSS of 11.0 GiB vs 6.6–8.6 GiB. That phase is tracked in #698.


Recorded 2026-11-29, run [46238888714](https://github.com/decover-tech/kosha/actions/runs/46238888714), `suite=lance` (`vm/run_lance.sh`). The rows are in the same-corpus table above. pylance 14.0.3, lance-namespace 0.13.0, lance-namespace-impls 0.4.2. The table lives on S3 in the bench stack's segment bucket. It is declared in, and found through, `apache/iceberg-rest-fixture:1.10.1`. Iceberg's spec only allows Parquet, ORC and Avro data files, so this is a Lance table cataloged in Iceberg, not Lance files inside an Iceberg table. Load: 10,000,000 rows written in 738 s, one INVERTED (BM25) index built in 67 s, 14.6 GB on S3.

- **Analyzer.** The indexed column is the passage with Kosha's `standard@1` edge trim already applied. The index then uses Lance's whitespace tokenizer, lowercase, and no stemming, stop words or folding. Queries get the same trim.
- **Phases.** Each phase is its own process. `cold_first_pass` starts with empty Lance caches and makes one pass over the 1,677 queries; its 1,678 requests made 48,876 object-store reads (1.74 GB). `warm_nocache` runs `prewarm_index` and one unmeasured pass, then 1,800 s with a 64 GiB index cache. It still made 80,530 object-store reads over 14,401 requests (about 5.6 per query), because fetching the top-10 ids reads the data files. Lance has no result cache.
- **Client.** The client calls Lance in-process, with no HTTP hop, which slightly favors Lance against the Kosha and Lucene clients.
- **Catalog shims.** lance-namespace's Iceberg implementation calls `/v1/<warehouse>/...`, and the reference fixture only routes `/v1/...`, so `iceberg_prefix_proxy.py` strips that segment. It sits on the catalog path only, never the query path. The table's S3 location comes from the catalog. Lance is then given that URI, because with pylance 14.0.3 a namespace client on an `s3://` path crashes in a storage-options callback (run 46236430104).

### turbopuffer's published figures

turbopuffer's full-text figures (warm 13/18/29 ms, cold 316/381/559 ms) are for **1M docs, ~300 MB**, not 10M. Their vector figures (warm 14/17/27 ms) are for 10M docs. Older sections of RESULTS.md compared Kosha at 10M BM25 against the 1M full-text figures. The results file's 2026-11-21 correction says to treat the 10M BM25 rows as a scale result, not a like-for-like comparison. A 1M slice is a workflow input (`bm25_docs: 1m`) and had not been published as a result row when this page was written. All turbopuffer numbers are vendor-reported.

### Elasticsearch

Measured 2026-11-29. The same-corpus table above is run [46230873683](https://github.com/decover-tech/kosha/actions/runs/46230873683), Elasticsearch 9.5.7, single node. The image is Elastic License 2.0 and is pulled at runtime, not vendored.

### Cost

This repo does not contain a measured production cost ratio against OpenSearch or Elasticsearch.

[DESIGN.md](../DESIGN.md) §16 prints planning figures of about $0.16–0.24/GB-month for SSD-backed OpenSearch volumes and about $0.023/GB-month for S3 Standard, plus latency targets (warm p50 ≤ 80 ms, p99 ≤ 300 ms). The same section says those figures are directional planning targets, not measured benchmarks. Dividing the storage prices is not a result the document stands behind, and it is not a bill from DecoverAI's cluster.

[scripts/bench/render_report.py](../scripts/bench/render_report.py) builds an HTML report with an illustrative AWS price model (S3 Standard vs gp3 per GB, and a duty-cycle compute table). The script's own note says the cost figures are estimates from public list prices and DESIGN.md's target architecture, not measurements of a running deployment, and that the microbench corpus is small. The checked-in tree does not include a rendered report with filled-in dollar totals.

## Rerun the publication-scale harness

Full protocol, warm-gate modes, and the CI workflow inputs are in [scripts/bench/bm25_scale/README.md](../scripts/bench/bm25_scale/README.md). Short version:

1. Fetch MS MARCO with `scripts/bench/bm25_scale/fetch_msmarco.py` (and `fetch_msmarco_embeddings.py` for the vector suite). The synthetic stand-in is `generate_corpus.py --docs 10000000 --avg-bytes 900 --seed 42`.
2. Build segments with the offline builder, or load through `load_corpus.py`. On the server set `KOSHA_FLUSH_THRESHOLD` high (the README suggests `50000`), `KOSHA_FLUSH_MAX_AGE_MS=0`, and `KOSHA_COMPACTION_INTERVAL_MS=0` during the load so the idle flush and the compaction scheduler do not cut the run apart.
3. Dispatch `.github/workflows/benchmark.yml` (`workflow_dispatch`). Default suite is both BM25 and vector, `mode=restore` from a snapshot, `qps=8`. `duration=1800` is the publication-length phase; the workflow default of 300 is a short check. The job needs the bench AWS credentials and the infra repo token named in the workflow file. It tears the VM down on success.
4. OpenSearch or Elasticsearch on the same corpus: dispatch `suite=opensearch` or `suite=elasticsearch` as in the section above (`run_lucene.sh` on the bench VM). `load_corpus_opensearch.py` and `query_bench_opensearch.py` are the pieces that script runs. The 2026-11-29 table above is that same-corpus run.

Query the engine the way the harness does: open-loop 8 QPS, top 10, BM25 `operator: or` on the MS MARCO workload (the August runs were AND, and the results file records that AND returned zero hits on about a third of natural-language queries).

## Rerun a small comparison on one machine

[scripts/bench/compare](../scripts/bench/compare/README.md) starts OpenSearch 2.18.0 and `decoverai/kosha:0.1.0`, generates a few thousand synthetic documents, and runs [scripts/bench/run_benchmark.py](../scripts/bench/run_benchmark.py) against both. That measures one laptop-sized corpus. It does not replace the table above. The publication-scale single-node run is the Lucene suite in the benchmark workflow, described above. The result file in `scripts/bench/compare` is a placeholder until someone runs that laptop script and commits the machine description with the JSON.

`run_benchmark.py` is also the older single-client microbench (lexical and kNN). It expects you to pass `--corpus` and `--queries` and to already have both servers listening. It does not send an API key, so the Kosha process has to be started with `KOSHA_AUTH=disabled` or the compare compose file.

[scripts/bench/compare/chroma](../scripts/bench/compare/chroma/README.md) is a small local vector comparison against Chroma (`chromadb==1.5.9` HTTP server vs release `kosha-server` standalone) on 10,000 × 384-d synthetic clustered vectors with exact brute-force recall@10 for unfiltered, equality-filtered (10% selectivity), and compound-filtered (~5% selectivity) kNN. Recorded local results live in [scripts/bench/compare/chroma/RESULTS.md](../scripts/bench/compare/chroma/RESULTS.md).

## Log analytics (`http_logs`, #701)

[scripts/bench/http_logs](../scripts/bench/http_logs/README.md) compares Kosha, OpenSearch 3.10.1, and Elasticsearch 9.5.7 on the same single-node hardware and log workload (OpenSearch Benchmark `http_logs` corpus or deterministic 30-day synthetic generator).

What it measures per engine:
1. **Sustained ingest:** events/sec, bulk batch p50/p90/p99 latency, server CPU and RSS.
2. **Time until searchable:** p50/p90/p99 from write acknowledgement to visibility in search.
3. **Dashboard query latency (cold & warm, p50/p90/p99):**
   - `recent_status_{15m,24h,7d}`: `range(@timestamp)` + `term(status=200)`, sorted `@timestamp desc`, top 100.
   - `date_hist_terms_{15m,24h,7d}`: `date_histogram` (`1m`/`1h`) + `terms(status)` + `terms(request)`.
   - `size_percentiles_24h`: `percentiles(size)` over 24h.
   - `request_text_search_24h`: full-text `match(request)` within 24h.
4. **Storage & list-price holding cost:** stored bytes and list-price $/GB-month retained (S3 Standard `$0.023/GB-month` for Kosha vs gp3 `$0.08/GB-month` for OpenSearch/Elasticsearch).
5. **Parity gate (#83):** fails if any query returns zero hits, errors > 0, or mismatched `total_hits` across engines.

Run the single-node VM comparison across all three engines via `.github/workflows/benchmark.yml`:

```bash
gh workflow run benchmark.yml --ref main -f suite=http_logs -f keep_vm=false
```

### Pre-optimization baseline bottlenecks (2026-12-05, Phase S kickoff)

Before landing `#702`/`#703`/`#704`/`#709`, local writer microbenches and code inspection identified the ranked bottlenecks guiding Phase S:
1. **Segment sprawl under log firehose (`#703`, `log_firehose` bench):** 4 threads × 5s at default `flush_threshold=1000` achieved 27.6k events/sec locally but cut **128 segments in 5s** (~25.6 tiny segments/sec), while strong reads under continuous writes trigger full on-disk `SegmentWriter` tail rebuilds.
2. **Wide-schema file & footer cliff (`#704`, `wide_schema` bench, 5,000 fields × 5,000 docs):** enabling v2 columnar filters (`KOSHA_FILTERS_WRITE_VERSION=2`) increased flush time **5.7×** (124 ms → 708 ms), `footer.json` **5.1×** (0.27 MB → 1.39 MB), and segment open **5.1×** (0.69 ms → 3.49 ms) due to 5,000 individual `.col` files and O(N) TOC lookups.
3. **Cold footer fetch & lexical+range leak (`#702`):** `ManifestEntry` carries no timestamp bounds, so cold queries fetch `footer.json` for every historical segment, and lexical+range queries still hydrate/open pruned segments as `StatsOnly` for namespace BM25 `df`.
4. **Cross-window compaction widening (`#709`):** `select_live_inputs` merges by doc count/bytes without time buckets, widening segment time ranges over retention history.

Publication-scale `m7i.8xlarge` Kosha vs OpenSearch vs Elasticsearch rows will be filled in here after the first `suite=http_logs` workflow run completes.
