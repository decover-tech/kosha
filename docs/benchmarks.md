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

Recorded 2026-12-06 on one `m7i.8xlarge` (32 vCPU, 128 GiB RAM, 1,000 GB gp3 root volume, us-east-1) via `.github/workflows/benchmark.yml` (`suite=http_logs`, [scripts/bench/http_logs](../scripts/bench/http_logs/README.md)) against the real OpenSearch Benchmark `http_logs` corpus (1998 World Cup web-server logs, `https://dbyiw3u3rf9yr.cloudfront.net/corpora/http_logs/`). Kosha persists segments to S3 in the same region; OpenSearch 3.10.1 and Elasticsearch 9.5.7 keep their indexes on local gp3 disk.

Two retention-scale points were measured back to back on the same machine, at `f1c9882c` (`main` after Phase S #702–#709 + #913/#914/#885; only bench harness scripts added on top):

- **12.41M events / 10.02 days** (`documents-181998` + `documents-191998`, 1.66 GiB raw JSON): run [47618645267](https://github.com/decover-tech/kosha/actions/runs/47618645267) (50 warm iterations, 5 independent cold iterations per query, 20 searchable probes).
- **53.82M events / 30.17 days** (`documents-181998`..`221998`, 7.21 GiB raw JSON, full 30-day retention window): run [47619715752](https://github.com/decover-tech/kosha/actions/runs/47619715752) (30 warm iterations, 3 independent cold iterations per query, 20 searchable probes).

Every query in both runs passed the `#83` parity gate: `errors == 0`, `total_hits > 0`, non-empty aggregations, and exact `total_hits` agreement across Kosha, OpenSearch 3.10.1, and Elasticsearch 9.5.7 on both cold and warm phases.

### Ingest, time-to-searchable, and storage

| Scale | Engine | Events/sec | Batch p50 / p99 (ms) | Writer CPU avg / max | Writer RSS max | Searchable p50 / p99 (ms) | Stored size (segs) | Est. $/mo (list) | Run |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 12.41M / 10.0d | Kosha (S3) | 176,225 | 64.1 / 1,516.0 | 223% / 400% | 2.11 GiB | 16.3 / 17.0 | 3,768.0 MiB (224) | $0.0846 ($0.023/GB) | [47618645267](https://github.com/decover-tech/kosha/actions/runs/47618645267) |
| 12.41M / 10.0d | OpenSearch 3.10.1 (gp3) | 461,091 | 62.5 / 200.1 | 1,581% / 2,379% | 32.99 GiB | 997.8 / 1,575.4 | 1,235.6 MiB (93) | $0.0965 ($0.080/GB) | [47618645267](https://github.com/decover-tech/kosha/actions/runs/47618645267) |
| 12.41M / 10.0d | Elasticsearch 9.5.7 (gp3) | 476,916 | 57.0 / 203.3 | 1,303% / 3,129% | 33.37 GiB | 993.0 / 1,001.7 | 1,364.8 MiB (278) | $0.1066 ($0.080/GB) | [47618645267](https://github.com/decover-tech/kosha/actions/runs/47618645267) |
| 53.82M / 30.2d | Kosha (S3) | 163,414 | 62.6 / 1,579.6 | 207% / 454% | 4.24 GiB | 62.0 / 63.5 | 16,262.7 MiB (982) | $0.3653 ($0.023/GB) | [47619715752](https://github.com/decover-tech/kosha/actions/runs/47619715752) |
| 53.82M / 30.2d | OpenSearch 3.10.1 (gp3) | 472,032 | 62.2 / 171.0 | 1,498% / 2,504% | 33.43 GiB | 1,000.8 / 1,700.9 | 4,496.6 MiB (118) | $0.3513 ($0.080/GB) | [47619715752](https://github.com/decover-tech/kosha/actions/runs/47619715752) |
| 53.82M / 30.2d | Elasticsearch 9.5.7 (gp3) | 499,443 | 56.5 / 167.7 | 1,135% / 3,061% | 33.53 GiB | 982.5 / 992.6 | 4,366.5 MiB (342) | $0.3411 ($0.080/GB) | [47619715752](https://github.com/decover-tech/kosha/actions/runs/47619715752) |

Zero HTTP 429 backpressure rejections occurred on any engine. Ingest used 12 client worker processes (`ProcessPoolExecutor`, eliminating Python's single-core GIL cap) sending 5,000-event batches (`POST /v1/namespaces/http-logs/documents` on Kosha; `POST /_bulk` with auto-generated `_id` on OpenSearch/Elasticsearch). CPU and RSS are summed across each container's full cgroup (so Elasticsearch's Java child process under `/bin/tini` is measured identically to OpenSearch and Kosha). Kosha's searchable latency reflects default `strong` consistency (read-your-writes inline tail, `#255`/`#703`), whereas OpenSearch and Elasticsearch run at `refresh_interval=1s`.

Kosha S3 storage breakdown at 53.82M events (`16,262.7 MiB` across `12,810` objects / `982` segments; identical proportions at 12.41M): `doc_store.bin` **11,651.6 MiB (71.6%)**, `filters-*.col` **1,883.0 MiB (11.6%)**, `doc_store.offsets` **1,693.9 MiB (10.4%)**, `postings-*.bin` **968.2 MiB (6.0%)**, `inverted.idx` **48.5 MiB (0.3%)**, `footer.json` + `filters.toc` + `_COMMIT` **17.5 MiB (0.1%)**.

### Dashboard query latency — 12.41M events / 10.02 days ([run 47618645267](https://github.com/decover-tech/kosha/actions/runs/47618645267))

All warm phases ran with result/request cache disabled (`no_cache: true` / `request_cache=false`), after 5 unmeasured warmup passes. Kosha's warm `remote_fetches` delta was **0 requests / 0 bytes** in both runs (warmed to RAM + local disk).

| Phase | Query | Exact hits | Kosha p50 / p90 / p99 (ms) | OpenSearch p50 / p90 / p99 (ms) | Elasticsearch p50 / p90 / p99 (ms) | Kosha notes |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| warm | `recent_status_15m` | 8,348 | 6.2 / 6.5 / 6.7 | 5.8 / 6.3 / 7.7 | 6.6 / 7.2 / 9.1 | pruned 223/224 |
| warm | `recent_status_24h` | 757,972 | 56.6 / 61.8 / 64.0 | 11.4 / 12.6 / 13.2 | 12.7 / 14.2 / 14.4 | pruned 207/224, score 49.7ms |
| warm | `recent_status_7d` | 8,502,427 | 301.5 / 311.7 / 320.1 | 29.8 / 37.4 / 43.1 | 48.6 / 53.9 / 55.6 | pruned 47/224, score 257.0ms |
| warm | `date_hist_terms_15m` | 9,537 | 5.0 / 5.3 / 5.8 | 5.7 / 6.2 / 6.6 | 8.0 / 8.8 / 9.8 | pruned 223/224 |
| warm | `date_hist_terms_24h` | 856,126 | 28.8 / 30.6 / 31.2 | 16.7 / 19.3 / 20.2 | 20.5 / 22.0 / 23.8 | pruned 207/224, mat 10.5ms |
| warm | `date_hist_terms_7d` | 9,697,882 | 215.2 / 218.1 / 220.0 | 83.3 / 91.7 / 115.6 | 145.7 / 148.2 / 180.6 | pruned 47/224, score 73.3ms, mat 134.5ms |
| warm | `size_percentiles_24h` | 856,126 | 13.8 / 14.6 / 17.2 | 23.2 / 25.2 / 25.7 | 26.7 / 28.4 / 31.6 | pruned 207/224 |
| warm | `request_text_search_24h` | 1,926 | 4.9 / 5.7 / 5.9 | 5.1 / 5.8 / 7.4 | 5.3 / 5.9 / 7.3 | pruned 207/224 |
| cold | `recent_status_15m` | 8,348 | 239.1 / 263.8 / 273.0 | 25.6 / 121.7 / 176.7 | 33.4 / 276.4 / 422.0 | S3 3.0 MiB (3 rounds), hyd 160ms |
| cold | `recent_status_24h` | 757,972 | 424.5 / 434.9 / 439.3 | 25.2 / 41.3 / 46.7 | 27.4 / 56.8 / 69.8 | S3 42.2 MiB (3 rounds), hyd 283ms |
| cold | `recent_status_7d` | 8,502,427 | 1,464.7 / 1,775.2 / 1,929.9 | 49.2 / 112.0 / 141.1 | 66.6 / 122.7 / 154.1 | S3 459.7 MiB (3 rounds), hyd 1,018ms |
| cold | `date_hist_terms_15m` | 9,537 | 223.6 / 238.7 / 242.6 | 20.9 / 97.7 / 121.8 | 50.4 / 200.8 / 252.9 | S3 3.4 MiB (2 rounds), hyd 172ms |
| cold | `date_hist_terms_24h` | 856,126 | 436.8 / 530.7 / 553.9 | 30.9 / 55.3 / 69.4 | 41.2 / 72.8 / 89.4 | S3 48.6 MiB (2 rounds), hyd 322ms |
| cold | `date_hist_terms_7d` | 9,697,882 | 1,391.5 / 1,697.1 / 1,716.8 | 99.5 / 130.1 / 147.4 | 166.6 / 236.5 / 246.4 | S3 530.5 MiB (2 rounds), hyd 1,079ms |
| cold | `size_percentiles_24h` | 856,126 | 351.6 / 386.1 / 387.9 | 29.5 / 120.5 / 175.1 | 32.0 / 250.2 / 381.1 | S3 42.2 MiB (2 rounds), hyd 297ms |
| cold | `request_text_search_24h` | 1,926 | 450.2 / 561.5 / 563.5 | 48.5 / 73.7 / 88.8 | 14.5 / 72.0 / 106.2 | S3 37.7 MiB (4 rounds), hyd 375ms |

### Dashboard query latency — 53.82M events / 30.17 days ([run 47619715752](https://github.com/decover-tech/kosha/actions/runs/47619715752))

| Phase | Query | Exact hits | Kosha p50 / p90 / p99 (ms) | OpenSearch p50 / p90 / p99 (ms) | Elasticsearch p50 / p90 / p99 (ms) | Kosha notes |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| warm | `recent_status_15m` | 23,793 | 15.1 / 15.5 / 15.7 | 6.9 / 8.7 / 9.8 | 7.7 / 9.0 / 10.7 | pruned 980/982 |
| warm | `recent_status_24h` | 348,627 | 44.3 / 52.1 / 53.7 | 9.5 / 10.1 / 12.7 | 9.8 / 10.6 / 11.0 | pruned 974/982, score 36.9ms |
| warm | `recent_status_7d` | 10,493,704 | 354.0 / 363.3 / 366.7 | 41.0 / 51.8 / 54.8 | 50.3 / 58.6 / 60.7 | pruned 750/982, score 305.8ms |
| warm | `date_hist_terms_15m` | 29,475 | 11.1 / 11.5 / 11.8 | 7.3 / 7.8 / 8.4 | 9.8 / 10.9 / 11.5 | pruned 980/982 |
| warm | `date_hist_terms_24h` | 418,067 | 23.3 / 27.0 / 27.5 | 12.5 / 14.1 / 14.9 | 14.0 / 14.6 / 15.0 | pruned 974/982, mat 6.0ms |
| warm | `date_hist_terms_7d` | 12,661,393 | 287.6 / 291.3 / 293.3 | 94.0 / 107.4 / 120.2 | 185.7 / 187.2 / 189.7 | pruned 750/982, score 93.1ms, mat 183.1ms |
| warm | `size_percentiles_24h` | 418,067 | 15.6 / 16.9 / 17.6 | 13.8 / 14.9 / 16.4 | 13.9 / 14.9 / 15.4 | pruned 974/982 |
| warm | `request_text_search_24h` | 111 | 6.7 / 7.9 / 8.5 | 4.8 / 5.4 / 11.7 | 5.4 / 5.8 / 6.7 | pruned 974/982 |
| cold | `recent_status_15m` | 23,793 | 257.6 / 284.6 / 290.6 | 25.3 / 168.8 / 201.0 | 31.3 / 373.6 / 450.6 | S3 3.7 MiB (3 rounds), hyd 170ms |
| cold | `recent_status_24h` | 348,627 | 343.4 / 372.2 / 378.7 | 25.3 / 35.4 / 37.6 | 27.3 / 52.5 / 58.1 | S3 19.7 MiB (3 rounds), hyd 224ms |
| cold | `recent_status_7d` | 10,493,704 | 2,155.4 / 2,321.6 / 2,359.0 | 112.4 / 183.6 / 199.6 | 81.1 / 150.3 / 165.9 | S3 580.7 MiB (3 rounds), hyd 1,635ms |
| cold | `date_hist_terms_15m` | 29,475 | 216.4 / 403.1 / 445.1 | 49.3 / 195.2 / 228.0 | 227.1 / 313.2 / 332.6 | S3 4.3 MiB (2 rounds), hyd 166ms |
| cold | `date_hist_terms_24h` | 418,067 | 318.9 / 326.0 / 327.6 | 41.0 / 52.3 / 54.9 | 58.1 / 70.3 / 73.1 | S3 23.1 MiB (2 rounds), hyd 248ms |
| cold | `date_hist_terms_7d` | 12,661,393 | 2,119.1 / 2,225.7 / 2,249.7 | 126.6 / 161.1 / 168.9 | 225.8 / 272.5 / 283.0 | S3 675.5 MiB (2 rounds), hyd 1,714ms |
| cold | `size_percentiles_24h` | 418,067 | 272.9 / 311.6 / 320.3 | 18.8 / 123.8 / 147.5 | 20.6 / 382.4 / 463.8 | S3 19.7 MiB (2 rounds), hyd 219ms |
| cold | `request_text_search_24h` | 111 | 454.3 / 588.3 / 618.5 | 14.0 / 68.1 / 80.2 | 14.9 / 95.2 / 113.3 | S3 17.0 MiB (4 rounds), hyd 355ms |

### Methodology & fairness notes

- **Engine configuration.** Single node, HPA off. Kosha ran `KOSHA_FLUSH_THRESHOLD=50000`, `KOSHA_FLUSH_MAX_AGE_MS=0`, `KOSHA_COMPACTION_INTERVAL_MS=0`, `KOSHA_WARMUP_USAGE=off`, `KOSHA_FILTERS_WRITE_VERSION=2` (per-field columnar filters with numeric zone maps), `KOSHA_POSTING_SHARD_LAYOUT=sized`, `KOSHA_FLUSH_WORKERS=8`, `KOSHA_MAX_CONCURRENT_FLUSH_WRITERS=8`, 1 namespace (`shards=1`), 48 GiB segment cache, span promotion off. OpenSearch 3.10.1 and Elasticsearch 9.5.7 ran `-Xms31g -Xmx31g`, 8 primary shards, 0 replicas, `refresh_interval=1s`, security off, `_refresh` + `_flush` after ingest (no force-merge, reflecting live log indexes).
- **Analyzer alignment.** Lucene's `request` field used the `kosha_standard` custom analyzer (same as the MS MARCO BM25 comparison above) so `request_text_search_24h` (`"post"`) matches the exact same documents across all three engines.
- **Cold-reset protocol.** Before every cold query iteration, Kosha stopped the container, deleted all local segment files/WAL under `/data/kosha/data` (keeping only `_upload_journal` so boot skips S3 LIST), dropped the Linux page cache (`sync && echo 3 > /proc/sys/vm/drop_caches`), restarted, and waited for `/v1/readyz` — so every cold query pulled fresh bytes from S3 (`fully_cached_count=0`). OpenSearch and Elasticsearch restarted the container once before the cold phase, then cleared index caches (`POST /http-logs/_cache/clear`) and dropped the Linux page cache before every cold query iteration so Lucene faulted index pages cold from gp3 EBS.
- **Retention scaling (#702 check).** Growing retention from 10.0 days (12.41M events, 224 segments) to 30.2 days (53.82M events, 982 segments) kept Kosha's cold `15m` latency (`224–239 ms` → `216–258 ms`) and cold S3 read volume (`3.0–3.4 MiB` → `3.7–4.3 MiB`) flat as manifest `time_bounds` pruned 980/982 segments before hydration.

### Ranked bottlenecks from #701 (post-Phase-S measurements)

1. **Uncompressed `doc_store.bin` (71.6% of S3) + bulky `doc_store.offsets` (10.4%) negate Kosha's 3.5× S3 vs gp3 price advantage.** At 53.82M events, Kosha stored `16.26 GiB` (3.6–3.7× Lucene's `4.37–4.50 GiB`), leaving estimated list-price storage cost at `$0.365/mo` vs `$0.341–0.351/mo` on gp3. `doc_store.bin` (`11.65 GiB`) stores verbose typed JSON per document without block compression (`#388` per-record zstd is off by default and needs 16–64 KiB block compression + compact field encoding for small log rows), and `doc_store.offsets` costs ~33 B/doc (`1.69 GiB`).
2. **Cold filter-only & agg-only queries hydrate unused `doc_store.offsets` and `inverted.idx` across every unpruned segment (60–70% of cold S3 bytes wasted).** On 30.2-day cold `date_hist_terms_7d` (`max_results: 0`, `query_text: ""`, 232 unpruned segments), Kosha pulled `675.5 MiB` from S3 (`hydrate=1,714 ms`, total `2,119 ms`); `~401 MiB` (~59%) was `doc_store.offsets` (~1.73 MiB/seg) + `inverted.idx`, neither of which is read when `max_results == 0` and `query_text == ""`. Cold `recent_status_7d` similarly pulled `~401 MiB` of `doc_store.offsets` across 232 segments (`580.7 MiB` total) even though `page_gets=1` only materialized 100 hits from 1 segment.
3. **Warm `recent_status_7d` (`@timestamp desc`, top 100) is 7.0–8.6× slower than Lucene (`354.0 ms` vs `41.0 / 50.3 ms`, `score=305.8 ms`).** In `crates/kosha-query/src/lib.rs` (`has_only_filter`), filter-only sorted queries still compute BM25 `score_term()` and insert all 10.5M matching docs into a `DocScores` map, then allocate `HitCandidate`s before per-segment top-100 truncation, instead of scanning the filter bitset directly with a bounded numeric top-K heap (and skipping older segments' sort extraction once top-100 are sealed by `time_bounds`).
4. **Warm `date_hist_terms_7d` spends 64% of its time (`183.1 ms` of `287.6 ms` at 30.2d) in single-threaded `terms(request)` map merging.** `has_only_filter` still populates `DocScores` for all 12.66M docs when `max_results == 0` (`score=93.1 ms`), and the reduce phase merges 232 unpruned per-segment `HashMap<String, usize>` tables sequentially on one thread (`materialize=183.1 ms`) without Lucene-style per-segment `shard_size` pruning or parallel tree reduction.
5. **Single-namespace ingest tops out at 163–176k ev/s (2.7–3.1× behind 8-shard Lucene at 461–499k ev/s) while using only 2.1–2.2 of 32 vCPUs.** Per CPU core Kosha is 2.1–2.7× more efficient (~79k ev/s/core vs 29–44k) and uses 8–16× less RAM (`2.1–4.2 GiB` vs `33.0–33.5 GiB`), but single-namespace write locking + synchronous flush-on-write backpressure (`batch p99 = 1,516–1,580 ms` vs `p50 = 63–64 ms`) caps CPU utilization at 2–4 cores. Writer RSS also grew linearly (`2.11 GiB` → `4.24 GiB`, ~54 B/doc) due to `IdIndex` on native `/documents` (missing an explicit `append_only` option, while `/_bulk` double-serializes JSON).
6. **Uncompacted segment count adds linear metadata/lookup overhead (`224` → `982` segments).** Warm `15m` rose from `5.0–6.2 ms` to `11.1–15.1 ms` (warm `hydrate` check `0.5 ms` → `2.5 ms`) and `time_to_searchable` (`ids` filter across all segments) rose from `16.3 ms` to `62.0 ms`. Enabling TWCS compaction (`#709`) or raising `KOSHA_FLUSH_THRESHOLD` bounds 30-day segment count.

Rerun via `.github/workflows/benchmark.yml` (defaults to `corpus=real_12m`, 12.41M real events):

```bash
gh workflow run benchmark.yml --ref main \
  -f suite=http_logs -f run_recall_check=false -f keep_vm=false \
  -f http_logs_opts="corpus=real_54m docs=0 iterations=30 cold_iterations=3 warmup=3 probes=20 batch=5000 conc=12"
```

### Pre-optimization baseline bottlenecks (2026-12-05, Phase S kickoff)

Before landing `#702`/`#703`/`#704`/`#709`, local writer microbenches and code inspection identified the initial bottlenecks guiding Phase S:
1. **Segment sprawl under log firehose (`#703`, `log_firehose` bench):** 4 threads × 5s at default `flush_threshold=1000` achieved 27.6k events/sec locally but cut **128 segments in 5s** (~25.6 tiny segments/sec), while strong reads under continuous writes trigger full on-disk `SegmentWriter` tail rebuilds.
2. **Wide-schema file & footer cliff (`#704`, `wide_schema` bench, 5,000 fields × 5,000 docs):** enabling v2 columnar filters (`KOSHA_FILTERS_WRITE_VERSION=2`) increased flush time **5.7×** (124 ms → 708 ms), `footer.json` **5.1×** (0.27 MB → 1.39 MB), and segment open **5.1×** (0.69 ms → 3.49 ms) due to 5,000 individual `.col` files and O(N) TOC lookups.
3. **Cold footer fetch & lexical+range leak (`#702`):** `ManifestEntry` carries no timestamp bounds, so cold queries fetch `footer.json` for every historical segment, and lexical+range queries still hydrate/open pruned segments as `StatsOnly` for namespace BM25 `df`.
4. **Cross-window compaction widening (`#709`):** `select_live_inputs` merges by doc count/bytes without time buckets, widening segment time ranges over retention history.
