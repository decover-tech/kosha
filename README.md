# Kosha

[![CI](https://github.com/decover-tech/Kosha/actions/workflows/ci.yml/badge.svg)](https://github.com/decover-tech/Kosha/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

**Apache-2.0 search engine in Rust. S3 is the source of truth, local NVMe is a cache, and compute nodes are disposable.** BM25, kNN, and hybrid search behind an Elasticsearch-shaped API.

DecoverAI built Kosha to replace Elasticsearch. It is not a faster Lucene cluster. Durable segments live in object storage, a query node is a cache in front of that bucket, and losing a node means warming another cache. Idle data costs storage bytes, not a hot shard.

Architecture: [DESIGN.md](DESIGN.md). What the server actually promises, and what it does not: [docs/guarantees.md](docs/guarantees.md).

**Using Claude Code or Codex?** Connect to managed Kosha Cloud in one command: [Kosha Cloud quickstart](docs/cloud-quickstart.md).

## Benchmarks: BM25 at 10M documents

Same 10M MS MARCO passages, same single `m7i.8xlarge`, same open-loop client at 8 QPS, top 10, ids only, 30 minutes per phase. Every phase: 14,401 requests, 0 errors, 0 zero-hit queries. Client-side latency in ms. Every row is a warm phase with no result cache, except Lance's cold first pass. Kosha's segments live on S3, but its warmup gate loads the working set into memory and local disk before timing, so its timed queries do not read postings or stored ids from S3. OpenSearch and Elasticsearch hold the whole index on local disk. In the Lance rows, every query read its top-10 ids from the data files on S3 (see below).

| Engine | Data | Phase | p50 | p90 | p99 |
| --- | --- | --- | ---: | ---: | ---: |
| **Kosha** | 10M · S3, warmed to RAM + local disk | result cache off | **13.8** | **23.7** | **36.3** |
| OpenSearch 3.10.1 \* | 10M · local disk | caches off | 6.6 | 8.6 | 10.7 |
| OpenSearch 3.10.1 \* | 10M · local disk | defaults | 6.4 | 8.4 | 10.6 |
| Elasticsearch 9.5.7 | 10M · local disk | caches off | 6.4 | 9.8 | 13.3 |
| Elasticsearch 9.5.7 | 10M · local disk | defaults | 6.4 | 9.7 | 13.2 |
| Lance 14.0.3 + Iceberg | 10M · S3, ids read from S3 per query | warm | 41.2 | 68.9 | 116.9 |
| Lance 14.0.3 + Iceberg | 10M · S3 | cold first pass | 109.2 | 173.1 | 362.8 |
| _Turbopuffer †_ | _1M · published_ | _warm_ | _13_ | _18_ | _29_ |
| _Turbopuffer †_ | _1M · published_ | _cold_ | _316_ | _381_ | _559_ |

Kosha's median is about 2× behind the Lucene engines. The Lance rows are not a like-for-like warm comparison: about 31 ms of Lance's 41 ms median was the per-query S3 read of the 10 external ids, and BM25 ranking took about 10.5 ms. An external reproduction that kept Lance's ids in memory measured Lance 15.0.0 at 3.8–6.2 ms p50. The harness now runs that setup too (`warm_nocache_idmap`); see [#698](https://github.com/decover-tech/kosha/issues/698). Kosha's result-cache-on numbers are left out of this table: with a repeated query set they mostly measure cache hits. That's the gap we're closing. OpenSearch and Elasticsearch don't cache top-10 hit lists, so their "defaults" rows match "caches off".

\* Measured on an index that wasn't fully merged (175 segments instead of 8); a rerun is pending.

† Turbopuffer's own [published figures](https://turbopuffer.com/docs/performance): 1M docs, conditions not stated. Not like-for-like.

Runs: Kosha [46119479389](https://github.com/decover-tech/kosha/actions/runs/46119479389), OpenSearch [46225911925](https://github.com/decover-tech/kosha/actions/runs/46225911925), Elasticsearch [46230873683](https://github.com/decover-tech/kosha/actions/runs/46230873683), Lance [46238888714](https://github.com/decover-tech/kosha/actions/runs/46238888714). How each engine was run, the caveats, and the commands to reproduce: [docs/benchmarks.md](docs/benchmarks.md). Vector (kNN) search has no cross-engine comparison yet.

## Why it exists

Elasticsearch and OpenSearch fuse compute and storage. Every data node holds its shards, scaling queries means moving those shards, and an idle tenant still occupies heap and disk. Recovery is a cluster operation.

Kosha splits those roles. Segment files in S3 are the only copy that has to survive. Each process keeps a read-through NVMe cache. Adding a query node is starting a process near the bucket. The API is close to the Elasticsearch JSON that applications already send, translated by the [Python client](clients/python); it is not a full Query DSL. The gaps are listed in [the compatibility matrix](docs/compat/opensearch.md) and under [What is not supported yet](#what-is-not-supported-yet).

## 60-second quickstart

The published image is [`decoverai/kosha`](https://hub.docker.com/r/decoverai/kosha) (`:latest` and the version, e.g. `:0.10.0`, for releases, `:main` on every merge to `main`). The server refuses to start until it has an API key. This container keeps segments on its own disk and the catalog in memory: stop the container and the data is gone. For a durable self-hosted stack with generated credentials, use [deploy/selfhost](deploy/selfhost/README.md); for engine development, [the development compose file](docs/development.md#local-s3-minio).

```bash
docker run --rm -p 8080:8080 \
  -e KOSHA_API_KEY=sk-kosha-dev \
  -e KOSHA_ROLE=standalone \
  decoverai/kosha:latest
```

In another shell:

```bash
curl -s localhost:8080/healthz

curl -s -X POST localhost:8080/v1/namespaces/demo/documents \
  -H 'content-type: application/json' \
  -H 'authorization: Bearer sk-kosha-dev' \
  -d '{"documents":[
    {"id":"1","fields":[{"name":"title","field_type":"Text","value":"breach of contract"}]},
    {"id":"2","fields":[{"name":"title","field_type":"Text","value":"merger antitrust review"}]}
  ]}'

curl -s -X POST localhost:8080/v1/namespaces/demo/flush \
  -H 'content-type: application/json' \
  -H 'authorization: Bearer sk-kosha-dev' \
  -d '{}'

curl -s -X POST localhost:8080/v1/namespaces/demo/search \
  -H 'content-type: application/json' \
  -H 'authorization: Bearer sk-kosha-dev' \
  -d '{"query_text":"breach","max_results":10}'
```

The search body returns a `results` array. Each hit has `doc_id` and `score`.

## From an application

Install an SDK, set `KOSHA_HOST` and `KOSHA_API_KEY`, and write ordinary documents. The same code runs against managed Kosha and a self-hosted server.

```bash
pip install kosha-client          # or: npm install @decover/kosha
                                  # or: go get github.com/decover-tech/kosha/clients/go
export KOSHA_HOST=http://localhost:8080 KOSHA_API_KEY=sk-kosha-dev
```

```python
from kosha_client import F, Kosha

docs = Kosha().namespace("demo")
docs.upsert([{"id": "1", "title": "breach of contract", "status": "open"}])
print(docs.search("breach", filter=F.eq("status", "open"))["hits"])
```

No flush is needed before reading. TypeScript and Go are the same calls ([clients/examples/quickstart](clients/examples/quickstart)); the contract is [clients/SDK.md](clients/SDK.md). For a durable self-hosted server that generates its credentials and writes them out for the SDKs, run [deploy/selfhost/bootstrap.sh](deploy/selfhost). The CLI walkthrough is [docs/quickstart.md](docs/quickstart.md).

## Vector search numbers

Kosha only; there is no matched cross-engine kNN run yet. 10M documents × 1024-d f32, `k=10`, `num_candidates=100`, warm, result cache on, 8 QPS, run [44876437446](https://github.com/decover-tech/Kosha/actions/runs/44876437446): p50 88.0 ms, p90 111 ms, p99 222 ms. Recall@10 against exact search on 100 queries: mean 0.90, median 1.0. Details and older runs: [docs/benchmarks.md](docs/benchmarks.md).

There is no measured "Nx cheaper than OpenSearch" result in this repo. [DESIGN.md](DESIGN.md) §16 prints per-GB planning figures and labels them as targets, not measurements.

## Clients and docs

| | | |
| --- | --- | --- |
| Server image | [Docker Hub `decoverai/kosha`](https://hub.docker.com/r/decoverai/kosha) | `docker pull decoverai/kosha:latest` |
| Python | [PyPI `kosha-client`](https://pypi.org/project/kosha-client/) | `pip install kosha-client` |
| TypeScript | [`clients/typescript`](clients/typescript) | `npm install @decover/kosha` |
| Go | [`clients/go`](clients/go) | `go get github.com/decover-tech/kosha/clients/go` |
| Rust | [`clients/rust`](clients/rust) | `cargo add kosha-client` |
| Java (JVM / Kotlin / Scala) | [`clients/java`](clients/java) | `com.decoverai:kosha-client:0.1.0` (Maven Central) |
| Ruby | [`clients/ruby`](clients/ruby) | `gem install kosha-client` |
| C# / .NET | [`clients/dotnet`](clients/dotnet) | `dotnet add package Decover.Kosha` |
| PHP | [`clients/php`](clients/php) | `composer require decover/kosha` |
| AI framework adapters | [`clients/examples/ai-adapters`](clients/examples/ai-adapters) | Vercel AI SDK, LangChain / LangChain.js, LlamaIndex, Mastra, OpenAI / Anthropic tool-use |
| CLI | not on crates.io yet | `cargo install --path crates/kosha-cli` |

Which image name is the one CI publishes, and why an older `ravidecoverai/kosha` tag still exists: [docs/development.md](docs/development.md#which-docker-image).

| Topic | |
| --- | --- |
| Kosha Cloud quickstart (Claude Code & Codex) | [docs/cloud-quickstart.md](docs/cloud-quickstart.md) |
| Feature reference (query, indexing, analyzers, vectors) | [docs/reference/features.md](docs/reference/features.md) |
| HTTP API, including delete | [docs/reference/http-api.md](docs/reference/http-api.md) |
| Elasticsearch / OpenSearch compatibility | [docs/compat/opensearch.md](docs/compat/opensearch.md) |
| Migrating from Elasticsearch, OpenSearch, Turbopuffer, LanceDB, Qdrant, Pinecone, Weaviate, Meilisearch, Typesense or Parquet/JSONL | [docs/migration/README.md](docs/migration/README.md) |
| Configuration | [docs/configuration.md](docs/configuration.md) |
| Guarantees and limits | [docs/guarantees.md](docs/guarantees.md) |
| Authorization, WAL, upgrade order | [docs/reference/auth.md](docs/reference/auth.md) |
| Exports, schema changes | [docs/reference/exports.md](docs/reference/exports.md), [docs/reference/schema.md](docs/reference/schema.md) |
| Build, test, Docker, layout | [docs/development.md](docs/development.md) |
| How DecoverAI replaced Elasticsearch | [docs/blog/how-we-replaced-elasticsearch.md](docs/blog/how-we-replaced-elasticsearch.md) |
| Kubernetes | [k8s/README.md](k8s/README.md) |

Multi-tenant cells install from [`k8s/saas`](k8s/saas). A single-customer stack installs from `k8s/base`. Upgrades have to follow the manifest and WAL order in [docs/reference/auth.md](docs/reference/auth.md#s3-wal-kosha_wal_modes3). See [docs/deployment-model.md](docs/deployment-model.md).

## What works today

BM25 (including phrases, fuzzy, per-field boosts, and block-max WAND), filtered kNN, hybrid reciprocal rank fusion, filters, highlighting, a bounded set of aggregations, compaction, and a Postgres control plane. The tables, request shapes, and limits are [docs/reference/features.md](docs/reference/features.md).

For opt-in read-your-writes tokens and pinned-view coverage, see
[read snapshots](docs/read-snapshots.md).

### What is not supported yet

- A full Elasticsearch Query DSL. `script_score`, `query_string`, nested documents, and a lot of the rest are rejected by the Python client rather than silently dropped. The matrix is [docs/compat/opensearch.md](docs/compat/opensearch.md).
- gRPC. The proto describes it; HTTP/JSON is the transport that runs.
- Several analyzer features: synonyms, n-grams, full Unicode case folding.
- A namespace-level centroid index. Each segment still has its own vector postings.
- The longer list, including rerank and fuzzy limits, is in [docs/reference/features.md](docs/reference/features.md#not-supported-yet).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Apache-2.0. See [LICENSE](LICENSE).
