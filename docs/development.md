# Development

Repository layout and how to build, test, and run Kosha locally. Moved from the README.
Configuration of every `KOSHA_*` variable is [configuration.md](configuration.md).

## Repository layout

    crates/
      kosha-core            shared types, data model, filter/query DSL, analyzers
      kosha-segment         segment format: inverted index, doc store, filter
                            columns, blooms, posting-based vector index
      kosha-vector-spfresh  vector clustering used to build vector.idx, plus an
                            incremental SPFresh/LIRE prototype
      kosha-write           WAL, per-namespace buffer, flush-to-segment, compaction
      kosha-cache           NVMe SSD read-through cache (DESIGN.md §9)
      kosha-query           BM25 + WAND, kNN/ANN, RRF fusion, filters, sorting,
                            highlighting, aggregations, segment cache
      kosha-control         namespace registry + manifest store (in-memory or
                            Postgres), hydration leases, SQL migrations
      kosha-server          HTTP /v1 API, auth, S3 upload/hydration, warmup,
                            compaction scheduler, `migrate`
      kosha-cli             remote `kosha` CLI (profiles, search, index, curl)
      kosha-build-segments  offline parallel segment builder
    clients/
      python/kosha_client   OpenSearch-compatible Python client
                            (spec → codegen → thin client)
      python/README.md      how the client is structured
      typescript/           TypeScript SDK (@decover/kosha)
      go/                   Go SDK (github.com/decover-tech/kosha/clients/go)
      conformance/          shared SDK conformance cases, fault proxy, retry policy
    proto/
      buf.yaml              Buf module config
      kosha/v1/kosha.proto  canonical API contract (source of truth)
    gen/                    generated stubs + OpenAPI spec (git-ignored)
    tools/codegen/          code generation scripts and docs
    scripts/conformance/    end-to-end BM25 + filter correctness suite
    scripts/integration/    ingest + query pods over MinIO + Postgres (CI job)
    scripts/bench/          large-scale benchmark harness
    docs/                   configuration reference, development guides
    DESIGN.md               architecture document

[CONTRIBUTING.md](../CONTRIBUTING.md#where-does-my-change-go) maps each crate to the kind of
change that belongs in it.

## Development

Prerequisites: Rust stable (via [rustup](https://rustup.rs) — the repo pins the
channel via `rust-toolchain.toml`), Docker, and optionally `pre-commit`.

    cargo build                                                # build the workspace
    cargo test --all-features                                  # tests, incl. s3/postgres code (CI gate)
    cargo fmt --all -- --check                                 # formatting (CI gate)
    cargo clippy --all-targets --all-features -- -D warnings   # linting (CI gate)
    pre-commit install                                         # optional: run gates on commit

Every `KOSHA_*` environment variable the server reads, with its default and units, is listed
in [docs/configuration.md](configuration.md). [CONTRIBUTING.md](../CONTRIBUTING.md) covers
the full contributor workflow: crate map, feature flags, benchmarks and PR conventions.

The Postgres CAS integration test races independent writers and checks retries.
Run it against a dedicated disposable database:

    KOSHA_TEST_DATABASE_URL=postgres://... cargo test -p kosha-control --features postgres --test postgres_cas --test orgs -- --ignored

To measure single-document upsert write amplification against a real 500 MiB
segment (including its stored filter payload):

    cargo bench -p kosha-write --bench upsert_write_amplification

### Local S3 (MinIO)

    docker compose up -d minio createbuckets

The `minio` service serves an S3-compatible API on `localhost:9000` (web
console on `:9001`, credentials `kosha` / `kosha-dev-secret`) with the
`dsearch-dev` bucket auto-created. It runs [RustFS](https://github.com/rustfs/rustfs)
under the old service name: the `minio/minio` and `minio/mc` images are no
longer published.

### Which Docker image

The image CI publishes for public pulls is
[`decoverai/kosha`](https://hub.docker.com/r/decoverai/kosha) on Docker Hub.
`.github/workflows/release.yml` sets `DOCKERHUB_IMAGE: decoverai/kosha`. A
push to `main` moves `:main` (amd64). A `v*` tag also pushes `:latest`, the
full version, and the minor version, as a multi-arch manifest (amd64 and
arm64). Production Kubernetes (`k8s/prod/kustomization.yaml`) and the EKS
deploy action use the same name. Staging pulls a different registry: ECR
`decover/kosha`, not Docker Hub.

`ravidecoverai/kosha` is a second Docker Hub repository. It is not named
anywhere in this repo. As of 2026-11-28 its `:latest`, `:0.1`, and `:0.1.0`
tags were last updated on 2026-07-25, and its `:main` tag was updated on
2026-11-27. The release workflow in this checkout does not push there.
Use `decoverai/kosha` for the current server. The July tags on the other
name are an older build.

The server will not start until it has a credential. A bare
`docker run decoverai/kosha:latest` exits. Pass `KOSHA_API_KEY`, or set
`KOSHA_AUTH=disabled` for a local process that should accept every request
as tenant `dev`. The container below keeps segments on its own disk and the
catalog in memory.

    docker pull decoverai/kosha:latest
    docker run --rm -p 8080:8080 \
      -e KOSHA_API_KEY=sk-kosha-dev \
      -e KOSHA_ROLE=standalone \
      decoverai/kosha:latest
    curl localhost:8080/healthz   # -> ok

Indexing and the first search are in the README. The same binary built from
this checkout needs the key as well:

    docker build -t kosha:latest .
    docker run --rm -p 8080:8080 \
      -e KOSHA_API_KEY=sk-kosha-dev \
      -e KOSHA_ROLE=standalone \
      kosha:latest

Or bring up the whole local stack (S3 + Postgres + server): `docker compose up --build`.
That compose file builds the image itself (`image: kosha:latest`) and sets
`KOSHA_API_KEY=sk-kosha-dev`.

### Run alongside the Decover backend (Tilt)

The backend repo's Tilt setup builds and deploys `kosha` into the local k8s
cluster as `kosha-service` (`:8080` HTTP, `:50051` gRPC). See
[docs/local-development.md](local-development.md) — including how the
OpenSearch → Kosha swap will work once the read/write path lands.

### Search CPU scheduling and batching

`KOSHA_SEARCH_THREADS_PER_QUERY=2` (the default) uses shared two-worker search lanes.
The total search-lane worker count is bounded by the process's available CPU
parallelism, rather than growing with HTTP handler count. Other server pools
(indexing, global Rayon, and I/O) are separate; this is not a process-wide CPU
quota. `0` retains the global-pool baseline. Requests share lanes and existing
HTTP admission limits still apply; the scheduler does not promise tenant fairness.
Initial hydration and HTTP admission happen before entering a lane. Waiting
requests cannot occupy scoring workers; reranking and response construction also
run outside the lanes.

`KOSHA_SEARCH_SEGMENT_BATCH_SIZE=0` (the default) adapts the task grain to
segment count, current pool width, and active search count. Tiny namespaces
and single-task map/scoring passes run inline. Explicit values 1–64 fix the
grain. The global-WAND queue retains highest-bound-first ordering while
reducing its worker count. BM25 also prepares term-invariant arithmetic once
per list and scores single-term posting blocks in compact batches; this does
not change scoring arithmetic or require SIMD.

HTTP admission defaults to min(available CPU parallelism, 32) runnable searches.
`KOSHA_MAX_CONCURRENT_SEARCHES` still overrides it, independently of lane width;
I/O-heavy workloads may benefit from higher admission concurrency. To restore
the previous scheduling policy set threads=0, batch=1, and max searches=32.

See [the HTTP benchmark](../scripts/bench/query_cpu/README.md) for a reproducible
before/after CPU/query comparison, raw measurements, and limitations.

Compare `(threads, batch)` settings `(0, 1)`, `(1, 1)`, `(2, 1)`, `(2, 4)`,
and `(4, 4)` on the same server and corpus. Restart between settings (both
variables are read once), disable result caching, warm the working set, and
include concurrent clients and mixed small/large namespaces. Record server
CPU seconds divided by completed queries, throughput, p50/p99, error rates,
and worker count. Check returned IDs and scores against the baseline.
Do not select defaults from single-client latency alone.

For a local segment-batching microbenchmark, build once:

```sh
cargo bench -p kosha-query --bench search_latency --no-run
```

Run the executable Cargo prints (replace `<bench-executable>` below):

```sh
RAYON_NUM_THREADS=2 KOSHA_SEARCH_SEGMENT_BATCH_SIZE=1 <bench-executable> --bench broad_query_multiseg --warm-up-time 1 --measurement-time 2 --save-baseline batch1
RAYON_NUM_THREADS=2 KOSHA_SEARCH_SEGMENT_BATCH_SIZE=4 <bench-executable> --bench broad_query_multiseg --warm-up-time 1 --measurement-time 2 --baseline batch1
```

Run sequentially without concurrent builds or tests. This measures warm query
latency, not HTTP scheduler throughput or CPU per query; the standalone query
benchmark uses `RAYON_NUM_THREADS`, not the server's
`KOSHA_SEARCH_THREADS_PER_QUERY` setting.

Initial local check (2026-12-12, release build, two Rayon workers,
53 segments × 1,000 documents, 30 samples, 1 s warmup / 2 s measurement):

| Warm BM25 path | Batch 1 estimate | Batch 4 estimate |
| --- | ---: | ---: |
| Global WAND floor | 1.895 ms | 2.019 ms |
| Per-segment WAND floor | 1.999 ms | 1.963 ms |

Criterion reported a regression for the global-floor path and an improvement
for the per-segment path. This short local comparison is mixed evidence;
it does not establish production CPU/query or concurrent-throughput gains.
Both production defaults remain unchanged pending those measurements.
