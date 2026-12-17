# Changelog

Server releases of Kosha (`kosha-server`, the `decoverai/kosha` image and the
workspace crates). The clients keep their own changelogs under `clients/*/`.

A `v*` tag publishes `decoverai/kosha:X.Y.Z`, `:X.Y` and `:latest`
(`.github/workflows/release.yml`).

## [Unreleased]

### Fixed

- Compaction no longer takes memory beyond what the pod has. Every merge
  group reserves its estimated peak (vectors, filter values, per-document
  structures) from a pod-wide budget before it hydrates
  (`KOSHA_COMPACTION_MEMORY_BUDGET_BYTES`, default: cgroup limit minus 1/10
  minus memory in use): groups queue first come, first served, a group
  larger than the budget is cut to the inputs that fit, instead of two
  concurrent merges running the indexer into the OOM killer. New
  `kosha_compaction_memory_*` metrics. Limitation: a group whose two
  smallest inputs alone exceed the whole budget still runs, alone (WARN
  line, `outcome="alone"`), and can still be OOM-killed; lower
  `KOSHA_COMPACT_MAX_SEGMENT_BYTES` or raise the pod limit if it appears.

## [0.10.1] - 2026-12-16

- Added native filter, nested top hits and reverse-nested aggregations for document overviews (#1051).
- Searches using fields newly enabled for indexing return HTTP 409 until the remaining segments are reindexed (#1052).
- Repeated filtered overviews reuse per-segment summaries. Hot namespaces precompute changes after appends, deletions and compaction. The first search after a restart may need to rebuild summaries (#1053).

## [0.10.0] - 2026-12-16

Everything merged to `main` since `0.9.0` (`#999`–`#1047`, superseding patch tags `0.9.1`–`0.9.6`). Highlights include: major query and ingest memory reductions (single-entry lexical+kNN segment cache, encoded-size filter columns, paged doc-store record spans, elimination of columnar row stores and full-state write clones, live-memory admission ahead of scoring slots), strong-read correctness & explicit read snapshots (`return_read_token` / `read_after`), `Uint` / `Bytes` field types and numeric document IDs, unified cold-read planning, O(page) `_id`-ordered paging, and production warmup/cache/compaction hardening.

### Upgrade notes

- **Rolling upgrade order for strong-read version-alias protection (`#1035`)**: upgrade **ingest pods before query pods**. `UnindexedTail` adds an additive `base_published` field; an older query pod treats the new writer's `stale` answer as a normal fallback, whereas an older ingest pod does not send `base_published` yet.
- **`Bytes` field type (`#825`, `#1000`, API `1.17.0`)**: `Bytes` is written to the WAL and doc store under a new field type code that servers older than `0.10.0` cannot read (WAL replay fails; the doc store reads the field back as `Text`). Upgrade every pod before writing `Bytes` fields, and do not roll back past `0.10.0` afterwards.
- **API contract `1.17.0` → `1.19.0`**:
  - `1.17.0`: `Uint` and stored-only `Bytes` field types, plus non-negative integer document IDs on every route that takes IDs (`#825`, `#1000`).
  - `1.18.0`: opt-in `return_read_token` on writes and `read_after` on `POST` search for explicit read-snapshot coverage (`#1008`).
  - `1.19.0`: non-retryable `429` (`details.reason = "query_exceeds_hydration_ceiling"`, `retryable: false`, no `Retry-After`) when a single segment file or range exceeds `KOSHA_HYDRATE_REQUEST_MAX_BYTES`, distinct from transient `"search_hydration_limit"` sheds (`#1019` / `#1047`).
- **No new Postgres migrations** since `0.9.0`.

### Memory, segment cache & admission

- **Single segment-cache entry per segment (`#1025` / `#1045`, OS1)**: key `SegmentCache` by `(namespace, segment)` instead of `(namespace, segment, load_vectors)` and lazily enable vectors on existing lexical readers via `SegmentReader::enable_vectors()`, avoiding duplicate lexical readers and kNN/keyword eviction churn.
- **Paged doc-store record spans (`#1026`, OS2)**: keep `doc_store.offsets` record spans on disk via positional reads rather than resident in every open reader, releasing handles on disk-cache eviction.
- **Encoded-size decoded filter columns (`#1021` / `#1047`, OS3)**: keep decoded filter columns packed (`ColumnDocs` / `ColumnOrds` views) close to their on-disk size (~5–7× heap reduction per column).
- **No retained row-shaped filter store on columnar segments (`#1028`, `#1039` / `#1045`, OS5)**: `rank_by` builds candidate-only rows from shared decoded columns; admin `rebuild-filter-blooms` reads one string column at a time (115 MB → 6 MB peak).
- **Complete live-memory ledger accounting & slot-free waiting (`#1020` / `#1045`, `#1024` / `#1047`, RC4 & RC5)**: charge cache-hit lazy loads, decoded field lengths, queued span writes, sparse kNN, and `/complete`; pin resident readers counted by admission; reserve live memory ahead of taking a scoring slot (`memory_wait_timeout` / `kosha_search_memory_wait_rejections_total`).
- **Segment-coherent disk eviction & streaming offsets rebuild (`#1037`)**: never evict `doc_store.offsets` / `vector.offsets` sidecars while their data file is tracked; stream `doc_store.bin` when rebuilding missing offsets.
- **Prod query watermark tuning (`#1032`)**: lower `kosha-query` live-bytes watermark (`40 -> 32 GiB`) and segment cache (`32 -> 28 GiB`).

### Write path, strong reads & compaction

- **Eliminate O(namespace) clones on writes (`#1034`, `#1042` / `#1045`)**: materialized upserts, partial replacements, delete-by-ID, and replacement size estimates no longer deep-copy the `IdIndex` or clone the entire `NamespaceState` under the state lock.
- **Strong-read base identity & publication-wait observability (`#1035`, `#1034` / `#1045`)**: reject remote tails whose unpublished local version aliases a compaction's published version number and kick publication; time `view_ms` and `publication_wait_ms` on `search timing:` lines and export `kosha_strong_publication_wait_seconds`, `kosha_strong_read_fallbacks_total`, and `kosha_strong_read_unavailable_total`.
- **Compaction rebase carries remote deletes (`#1018`, RC3)**: carry ingest deletes onto an unpublished merge output on rebase instead of aborting publication, with bounded doc-seq maps.
- **Ingest isolation & S3 resilience (`#1004`, `#1015`, `#1017` / `#1023` / `#1041` / `#1046`)**: resolve tenant KMS SSE outside Tokio `block_on` and harden flush workers; target condition hydration; exempt `/metrics` from global in-flight cap; key `KOSHA_HTTP_MAX_INFLIGHT_PER_NAMESPACE` by tenant and normalized target namespace across native and OpenSearch routes without verifying JWTs on the async side.
- **Manifest entry sizes & batched S3 GC (`#1001`, `#1009`)**: batch S3 segment GC deletes (1,000 keys/call) and persist `size_bytes` on `ManifestEntry`.

### Search, kNN, cold reads & warmup

- **Unified cold-read planning & mega-matter hydration (`#1006`, `#1012`, `#1019` / `#1047`)**: unify cold-read planning across postings, vectors, filters, and doc stores; eliminate mega-matter ceiling livelock and add columnar filter backfill; distinguish non-retryable hydration-ceiling sheds and register shed namespaces for warmup.
- **kNN recall, routing & latency (`#1010`, `#1013`, `#1014`, `#1027`, `#1030` / `#1047`)**: enable namespace vector routing, global bound-driven rescoring for filtered kNN, global tie-cap & sparse-vector selectivity, `vector_field_count` + global byte cap for exact kNN, and cap filter-widened f32 probe budgets at `KOSHA_KNN_BUDGET_MAX_CAP`.
- **Query CPU & paging performance (`#1005`, `#1007`, `#1038`)**: bound shared search worker pools, batch BM25 scoring, and serve `_id`-ordered filter-only paging in O(page) instead of O(rows after cursor).
- **Warmup resilience (`#1036`)**: skip incomplete local segments instead of full-opening them, back off corrupt-open failures, and return evicted bytes to the warm budget.

### Features, observability, operations & CI

- **New field types & explicit read snapshots (`#1000`, `#1008`)**: `Uint` and stored-only `Bytes` field types, numeric document IDs, and `return_read_token` / `read_after` explicit read snapshots.
- **Observability (`#1043`, `#1029` / `#1031` / `#1046`)**: report top-k segment skips (`wand_segments_*`, `wand_ceiling_opens` + Prometheus counters), caller `User-Agent`, and process `rss_mb` / `rss_anon_mb` / `heap_allocated_mb` on slow `search timing:` lines.
- **Deploy, ops & CI (`#999`, `#1003`, `#1011`, `#1016` / `#1017` / `#1046`, `#1022` / `#1047`)**: dedicated `kosha-query` prod node pool, nightly benchmark Slack reporting, 4PC `deploy-eks` image-tag override and amd64/no-surge/dry-run-GC overlay fixes, `configuration_doc` & conformance window-cap fixes, and unique `tempfile`/PID scratch directories across all test suites.

## [0.9.0] - 2026-12-10

Everything merged to `main` since 0.8.0 plus the full set of reliability,
performance, and security improvements from the 4-way legal eDiscovery
benchmark (`#982`–`#991`). Highlights include: automatic `RLIMIT_NOFILE`
raising and standalone control-plane persistence, atomic `if_exists` partial
patches, sized posting shards / `i8` vector postings / zstd `doc_store` by
default, 3.7×–48.7× query/kNN/aggregation speedups, targeted fair-semaphore
admission at 32 permits, default-on query/tenant safety caps, encrypted local
WAL and hot-reloading tenant KMS keys, and data-plane DLS/FLS + JWT auth +
`KOSHA_ENV=production` fail-closed hardening.

### Upgrade notes

- **New Postgres migrations `020_ip_allowlists_org_scope.sql` &
  `021_api_key_dls_fls.sql`** add org-scoped IP allowlists (`#812`) and
  nullable `mandatory_filter JSONB` and `excluded_fields TEXT[]` columns to
  `kosha.api_keys` (`#991`). Applied automatically at boot or via
  `make db-migrate`.
- **Storage format defaults (`#985`, `#986`)**: `kosha-server` now defaults
  to `KOSHA_POSTING_SHARD_LAYOUT=sized`, `KOSHA_VECTOR_QUANTIZATION=i8`,
  `KOSHA_DOC_STORE_COMPRESSION=zstd`, and `KOSHA_VECTOR_REASSIGN_RADIUS=32`.
  Every previous value remains selectable via environment variable.
- **Safety defaults (`#989`, `#990`)**:
  - `KOSHA_MAX_RESULTS`, `KOSHA_MAX_KNN_K`, `KOSHA_MAX_KNN_NUM_CANDIDATES`,
    and `KOSHA_MAX_AGG_BUCKETS` default to `10000` (`0` disables).
  - Built-in per-tenant fallback caps default to `32` concurrent queries and
    `2000` QPS (`KOSHA_DEFAULT_TENANT_CONCURRENT_QUERIES`,
    `KOSHA_DEFAULT_TENANT_QPS`; `0` disables), layered below billing plans
    and `KOSHA_TENANT_LIMITS_FILE`.
  - `KOSHA_DELETION_PURGE_INTERVAL_MS` defaults to `60000` ms (`0`/`off`
    disables).
  - `KOSHA_MAX_CONCURRENT_SEARCHES` defaults to `32` (`#988`).
- **Production hardening profile (`#991`)**: Set `KOSHA_ENV=production` to
  refuse startup unless auth is enabled, `KOSHA_INTERNAL_TLS=required`,
  legacy routes are off, bootstrap admin key is disabled when configured,
  deletion purge is active, and S3 SSE (`AES256`/`aws:kms`) is set when
  `KOSHA_S3_BUCKET` is used.

### Reliability & durability (`#982`–`#984`)

- Automatically raise soft `RLIMIT_NOFILE` at startup (`KOSHA_NOFILE_TARGET`,
  default `65536`) and classify `EMFILE`/`ENFILE` as retryable HTTP `503`
  with `Retry-After: 1` (`#982`).
- Add atomic `if_exists: true` (skip missing documents without creating
  partial stubs) and `value: null` field removal on `POST /replace` (`#983`).
- Persist standalone local control-plane manifests atomically in
  `$KOSHA_DATA_DIR/_control/state.json` (with `fsync` + atomic rename and
  recovery fallback) so namespaces survive process restarts without
  `DATABASE_URL` (`#984`).

### Performance & storage (`#985`–`#988`, `#979`)

- Default `kosha-server` to sized posting shards, `i8` quantized vector
  postings, and `zstd` compressed `doc_store` — cutting segment file count
  by 92% (`1,658 -> 136`) and disk footprint by 39% (`654 -> 398 MiB`) while
  improving ingest throughput by 39% (`#985`).
- Cap filtered exact kNN scans by read budget (`KOSHA_KNN_EXACT_MAX_BYTES`,
  default 16 MiB), parallelize fused sidecar vector scoring via `rayon` +
  `pread`, and default `vector_reassign_radius=32` — speeding up 20%-filtered
  kNN p95 by 37.8× (`77.55 -> 2.05 ms`) at `1.000` Recall@10 (`#986`).
- Accelerate composite + metric aggregations (`68.21 -> 1.40 ms`, 48.7×),
  document collapse (`12.86 -> 1.59 ms`, 8.1×), wildcard/prefix filters
  (`9.87 -> 0.96 ms`, 10.3×), hybrid RRF (`13.93 -> 2.07 ms`, 6.7×), and
  sorted filter top-k (`6.04 -> 2.03 ms`, 3.0×) (`#987`).
- Replace `Condvar::notify_all()` with targeted per-ticket `Thread::unpark()`
  wakeups in `FairSemaphore`, raise default `KOSHA_MAX_CONCURRENT_SEARCHES`
  to `32`, and expose `exec_ms`/`queue_wait_ms` + `x-kosha-queue-wait-ms`
  — nearly doubling BM25 C32 throughput (`1,071 -> 2,081 QPS`, p99
  `103.9 -> 43.9 ms`) (`#988`).
- Absorb loose vectors during compaction without extra centroid copies and
  stream multivec files (`#979`).

### Security & access control (`#989`–`#991`)

- Enforce default query cardinality caps (`max_results`, `knn.k`,
  `knn.num_candidates`, `aggs` buckets) and built-in per-tenant fallback
  QPS/concurrency quotas (`#989`).
- Default deletion purge ON (60 s), hot-reload `KOSHA_S3_TENANT_KMS_KEYS_FILE`
  without restart, and support AES-256-GCM local WAL encryption via
  `KOSHA_LOCAL_ENCRYPTION_KEY` (`#990`).
- Add data-plane Document-Level Security (`mandatory_filter`) and Field-Level
  Security (`excluded_fields`) across API keys and JWTs, HS256/RS256/ES256
  JWT authentication (`KOSHA_JWT_*`), and `KOSHA_ENV=production` startup
  hardening checks (`#991`).

### Features & ecosystem merged since 0.8.0 (`#941`–`#981`)

- Phase Z multi-cloud & engine expansion (`#812`–`#816`, `#981`):
  - Multi-cloud `ObjectStore` trait and native GCS JSON API v1 backend (`#816`).
  - Native Euclidean (`euclidean_squared`) and dot-product vector distance
    metrics (`#815`).
  - Lindera CJK tokenizers behind the `cjk` feature (`#814`).
  - Complete regex filter syntax and prefix scan (`#813`).
  - Per-org and per-key IP allowlists (`#812`).
- Geo bounding-box/polygon filters, `_geo_distance` sort, and segment pruning
  (`#944`).
- Type-ahead `match_bool_prefix`, `edge_ngram`, and `/complete` API (`#945`).
- Sinhala analyzer, Tamil stopwords, and multi-language query fixes (`#946`).
- Tenant-scoped query-time synonym sets and `search_analyzer` (`#947`).
- Version-checked deletes and versioned tombstones (`#948`).
- Bundled `multilingual-e5-small@1` ONNX embedder and XLM-R `<pad>` token
  support (`#949`, `#950`).
- `kosha migrate` engine with Elasticsearch/OpenSearch, Turbopuffer, LanceDB,
  Qdrant, Pinecone, Weaviate, Meilisearch, Typesense, and file/object-store
  connectors plus unified `kosha migrate verify` parity/recall verifier
  (`#961`–`#968`, `#972`, `#976`).
- Phase W SDK expansion (TS/Go GA, AI adapters, Java/Ruby/.NET/PHP SDKs;
  `#758`–`#765`, `#977`) and Phase Y PrivateLink & namespace pinning
  (`#807`, `#808`, `#978`).
- MCP server `grep` tool, tool titles, root docs redirect, and automated MCP
  Registry publishing (`#956`, `#957`, `#960`, `#970`, `#971`, `#974`).
- Grafana Logs/time-series panel fixes (`#941`) and migration 018
  `organizations(id)` foreign-key fix (`#980`).

## [0.8.0] - 2026-12-08

Everything merged to `main` since 0.7.0. It includes the four `0.7.x` hotfixes
(0.7.1–0.7.4; #923, #926, #929, #932), which were built from `main`'s PRs and
are listed under their own headings below. The new work is: write-path and
namespace-deletion durability fixes, retryable error classification, graceful
shutdown, split-mode indexer throughput, `http_logs` ingest and scan
performance, Postgres session and migration timeouts, and opt-in f16 vector
postings. The public HTTP API contract stays at 1.10.1. The admin API adds
`POST /v1/admin/backfill-inverted-prefix`.

### Upgrade notes

- Boot migrations are now recorded in `kosha.schema_migrations`. A migration
  runs again only when its recorded text differs. A current schema takes no
  table lock at boot (#895).
- Postgres sessions now set bounded `statement_timeout`, `lock_timeout` and
  `idle_in_transaction_session_timeout` (`KOSHA_PG_STATEMENT_TIMEOUT_MS`,
  `KOSHA_PG_LOCK_TIMEOUT_MS`, `KOSHA_PG_IDLE_IN_TRANSACTION_TIMEOUT_MS`;
  #920). `KOSHA_PG_MIGRATION_LOCK_TIMEOUT_SECS` bounds the boot migration
  lock wait (#895).
- `k8s/prod` sizes ingest for an i4i.4xlarge node: 4 CPU / 64Gi requests,
  13 CPU / 110Gi limits, and a 3 TB cache bound (#884). Deploy only after
  the prod ingest node group runs i4i.4xlarge.
- `KOSHA_VECTOR_QUANTIZATION=f16` (opt-in, #888) writes vector index
  version 9 (10 at `KOSHA_VECTOR_WRITE_VERSION=5`). Releases before 0.8.0
  cannot read it, so set it only after every pod runs 0.8.0.

### Writes, WAL and namespace deletion

- WAL writer and delete races (#886):
  - An idle old writer's lone write can no longer land after a replacement
    writer's seal is reclaimed.
  - A multi-writer delete window is bounded.
  - A split-mode indexer never resurrects a deleted namespace.
- Writes are serialized against `DELETE /v1/namespaces/{ns}`. A write that
  arrives during a delete no longer re-creates the namespace or its shards
  inside the delete. A sharded delete also sweeps orphan shard rows (#936).
- A sharded write that one touched shard's backlog refuses (429
  `overloaded`, `publication_backlog` or `unindexed_backlog`) is refused
  whole, before any shard applies its part. `_bulk` reports each item's own
  shard status (#935).
- A sharded write, conditional write, scripted update or delete-by-filter
  that partly applied answers `outcome: "unknown"` instead of one shard's
  retryable error, so it is not replayed twice (#887).
- Split mode: an adopted indexer commit no longer gets a second copy of
  writes held by a flush round or by restored documents (#890).
- Split-mode WAL indexer:
  - Records that a failed commit left applied are published on the next
    tick. They are never committed twice after another indexer takes the
    namespace over (#912).
  - A round's WAL records are applied in one pass instead of
    O(records × buffer) (#891).
  - A WAL tail is indexed in pipelined rounds sized by
    `KOSHA_WAL_ROUND_BYTES` (#896).
  - A takeover reads segment id files only, not whole segments (#894).
- Append-only local WAL: a deleted namespace whose records share a WAL file
  with another namespace's records is no longer replayed after a restart,
  including after it was re-created and deleted again (#940).

### Errors, timeouts and shutdown

- S3 GETs, including ranged reads, have deadlines
  (`KOSHA_S3_GET_FIRST_BYTE_TIMEOUT_MS`, `KOSHA_S3_GET_MIN_BYTES_PER_SEC`).
  Control-store failures are classified as retryable 503 `control_store`
  (#887).
- On SIGTERM, builds in progress (flush, compaction, WAL indexer) can
  publish within `KOSHA_HTTP_SHUTDOWN_GRACE_SECS`, instead of dying with the
  process (#889).
- Two #852 follow-ups (#889):
  - The manifest refresher backs off on failures.
  - A delete forgets deletion vectors it already uploaded.
- `kosha-server` builds again without the `s3` feature (#940).
- S3 GET request metrics are counted again after
  `with_request_counts` (#940).

### Compaction

- A compaction pass that merged nothing because a transient S3 size listing
  failed (`503 SlowDown`, a timeout, a dropped connection), its planned
  inputs did not hydrate, or they left the manifest or local disk mid-pass
  no longer parks the namespace until its manifest changes. Before, it was
  parked at an unchanged version, so after writes stopped it was never
  compacted again. The pass now fails: the scheduler backs off (one
  interval, doubling to 600 s) and retries, and
  `GET /v1/admin/compaction-status` shows `last_error`. A permanent listing
  refusal (403) and a pass that finds nothing to merge still park it (#934).
- `POST /v1/admin/compact-namespace`: such a pass now answers the retryable
  `503 unavailable` with `Retry-After` and `details.reason` naming the cause
  (`object_store` for a failed listing, `hydration_failed`,
  `manifest_changed`, `input_evicted`, `namespace_not_loaded`) instead of
  `200` with `merged: false`; an async job ends `failed` with the
  error. Retry it. A pass that merged at least one group is still a `200`.
- Multiple indexer replicas no longer starve each other at
  `KOSHA_COMPACTION_MAX_CONCURRENT=1`. A replica that cannot take the lease
  on its first due namespace tries the next one (#919).

### Ingest and query performance

- `http_logs` ingest (#922):
  - Local flush and S3 publication pipeline per namespace
    (`KOSHA_FLUSH_WORKERS`, `KOSHA_FLUSH_BACKLOG_FACTOR`).
  - Direct `_bulk` and `append_only` `/documents` paths.
  - zstd and 8-shard `http_logs`.
- `http_logs` ingest and scans (#927):
  - O(1) `unindexed_usage`.
  - A `RwLock` namespace map.
  - A striped append-only local WAL (`KOSHA_WAL_STRIPES`,
    `KOSHA_LOCAL_WAL_ROLL_BYTES`).
  - A faster `_bulk` response path.
  - Faster 7-day scans and selective cold S3 hydration.
- Segment-cache hits are O(1) via recency stamps (#931). Postings-cache
  hits keep exact LRU order under the exclusive lock (#940).
- Posting spans are read with one positional read, and a one-off full decode
  borrows its bytes (#921).
- Opt-in f16 vector posting entries (`KOSHA_VECTOR_QUANTIZATION=f16`): -24%
  per 1536-d segment (#888).
- The v9 blocked inverted dictionary and `inverted.prefix`, with online
  backfill (#923, #925). Unseen BM25 and composite-query latency (#926).
  Hot-NVMe warm-up (#929, #932). See 0.7.1–0.7.4.

### Operations

- `k8s/stage` writers use sized posting shards
  (`KOSHA_POSTING_SHARD_LAYOUT=sized`, #881).
- A staging test run can hold the automatic deploy from `main` (#882).
- CI runs on Tachyon runners (#878).
- Docs: the #913 build-cap comments are corrected (#917). The `http_logs`
  benchmark results and harness fixes are in (#918).

## [0.7.4] - 2026-12-06

Hotfix on the `0.7.x` line carrying PR #932 (Hot-NVMe `posting_blob_presence` fast path & zero-clone cache updates, plus class-first `warm::plan` ordering):

- **Eliminate `22–40 ms` Hot-NVMe per-query `hydrate` overhead (#932)**:
  - `ensure_query_dict_and_postings` now records `"inverted.idx"` alongside
    confirmed local posting shards and short-circuits cached whole-file
    segments at the top of the loop with zero disk `stat()` syscalls and zero
    S3 GETs (previously 0% presence hits on v9 blocked Hot-NVMe segments).
  - Unseen terms on whole-file segments skip re-statting already-cached files
    and only verify newly touched shards.
  - `ensure_query_dict_and_postings`, `ensure_query_postings`, and
    `ensure_posting_blobs_local` drop their `Arc` read snapshot before locking
    `posting_blob_presence`, so `Arc::make_mut` mutates in place instead of
    deep-cloning the entire namespace presence `HashMap` on every miss.
- **Class-first tie-breaking in `warm::plan` (#932)**:
  - Changes tie-break ordering from `(candidate, segment, class)` to
    `(candidate, class, segment)` so `warm_run` batches `Postings` across all
    segments at full `batch_len` concurrency and completes BM25 warming before
    downloading bulk `DocStore`/`Vectors` files.

## [0.7.3] - 2026-12-06

Hotfix on the `0.7.x` line carrying PR #929 (bloom short-circuit fix, parallel
span writers, fast two-stage background warmup, and opt-in hot-NVMe pinned pool):

- **Fix multi-word OR rare-term `500 CorruptSegment` on v9 blocked segments (#929)**:
  `SegmentReader` (`contains_term`, `postings`, `read_postings`,
  `postings_for_terms`, `scoring_postings_for_terms`, `posting_span_len`,
  `dict_block_spans`, `posting_term_spans`, and `field_lengths`) now
  short-circuits on `term_may_exist_in_footer` before probing
  `SplitToc::Blocked`, matching `ensure_query_dict_and_postings`'s per-term
  pruning so bloom/field-index-rejected terms never touch unfetched dictionary
  blocks or set `blob_read_failure`.
- **Parallel `SpanWriteQueue` workers + configurable queue cap (#929)**: spawns
  a bounded pool of background span-writer threads (`KOSHA_SPAN_WRITE_WORKERS`,
  default `4`, max `16`) and raises default `SPAN_WRITE_QUEUE_BYTES` to
  `512 MiB` (override via `KOSHA_SPAN_WRITE_QUEUE_BYTES`), preventing span
  drops under `KOSHA_RANGED_GET_CONCURRENCY=256` bursts so warm repeats stay on
  local disk (`~30 ms` vs re-fetching dropped spans from S3).
- **Fast active-segment warmup listing, blocked-dict budget accounting &
  two-stage background deep-warm (#929)**:
  - `WarmStorage::list_objects` lists only active manifest segment prefixes in
    parallel (`s3.list_many_with_sizes`) instead of paginating the entire
    namespace prefix (cutting one production namespace's boot listing from `18 min` to `~3 s`).
  - Whole `inverted.idx` on v9 blocked segments in ranged dict mode moves from
    `FileClass::Scoring` into `FileClass::Postings` so boot scoring stays lean
    (`footer.json` + `doc_store.offsets` + `inverted.prefix`) while deep-warm
    promotes whole `inverted.idx` + `postings-*.bin` onto local NVMe.
  - Two-stage boot warm-up (`KOSHA_WARMUP_BACKGROUND_DEEP`, default `on`) gates
    `/v1/readyz` only on `FileClass::Scoring` and runs `Postings`/`DocStore`/
    `Vectors` asynchronously in the background (`deep_boot` in
    `GET /v1/admin/warmup-status`). Newly pinned namespaces also trigger
    full-namespace re-warming on `KOSHA_QUERY_POOL=pinned` without a pod
    restart.
- **Hot-NVMe pinned-pool Kustomize component (#929)**: adds opt-in
  `k8s/components/pinned-pool-nvme` (composing on `k8s/components/pinned-pool`)
  with dedicated query-NVMe scheduling, strict per-host anti-affinity,
  `/var/lib/kosha-cache` hostPath, and a Karpenter v1 `NodePool`/`EC2NodeClass`
  example.

## [0.7.2] - 2026-12-06

Hotfix on the `0.7.x` line carrying PR #926 (unseen 1-word & 3-word composite
BM25 latency optimizations):

- **Eliminate unused `_all` double-fetching on field-restricted queries (#926)**:
  `union_terms_for_segments`, `namespace_stats_terms_for_segments`, and
  `posting_terms_for_segments` omit bare `_all` keys when `fields` /
  `match_phrase.field` restricts the query and every segment has a per-field
  index (`footer.field_index`), cutting unseen S3 GETs and bytes by `2×` and
  skipping redundant `_all` dictionary probes in `missing_required_term` and
  namespace `df`.
- **Composite `rank_by` & per-term bloom/field pruning (#926)**: extends
  `term_bloom_prune_mode` / `segment_may_match_query_terms` to pure-BM25
  composite `rank_by` queries (`TermBloomMode::Or`) while preserving 1-round
  cold-pod footer+scaffolding collapse when footers are not yet local, and
  prunes absent `(segment, term)` pairs against `footer.term_bloom` and
  `footer.field_index` before issuing ranged S3 GETs.
- **Pipelined dict→posting hydration + `KOSHA_RANGED_GET_CONCURRENCY` (#926)**:
  decouples sub-object ranged GET fan-out (`KOSHA_RANGED_GET_CONCURRENCY`,
  default `256`) from whole-file `KOSHA_SCORING_HYDRATE_CONCURRENCY` (`64`),
  pipelines `dict_block → decode → posting_span` per segment on one shared
  Tokio semaphore (`dict_spans::hydrate_pipelined`) without a global Round 1 →
  Round 2 barrier, and skips redundant `tokio::fs::metadata` hops on
  known-remote ranged reads (`S3RangeClient::fetch_remote`).
- **Prod ConfigMap**: persists `KOSHA_INVERTED_PREFIX_INDEX: "on"` in
  `k8s/prod/configmap-patch.yaml` now that all prod pods run `0.7.1+`.

## [0.7.1] - 2026-12-06

Hotfix on the `0.7.0` line carrying only PR #923 (v9 blocked inverted
dictionary + `inverted.prefix` sparse prefix index):

- **Blocked inverted dictionary + `inverted.prefix` sidecar (#923)**:
  adds v9 blocked `inverted.idx` (independently zstd-compressed ~32 KiB
  front-coded sorted dictionary blocks + trailing prefix index) and a tiny
  standalone `inverted.prefix` sidecar (~10–40 KiB per 30 MiB dictionary,
  including a 256-bit posting-shard inventory bitmap), plus ranged
  dictionary-block hydration (`DictSpanHydrator`, `inverted.idx.spans/`,
  `kosha-dict-promote`) across both cold and cached-verdict search paths.
  Cold point-lookup BM25 queries across large multi-segment namespaces
  fetch only `inverted.prefix` + covering dictionary blocks instead of
  whole ~30 MiB `inverted.idx` files, preventing `search_hydration_limit`
  429s while keeping wildcard/fuzzy/prefix queries falling back cleanly to
  whole `inverted.idx`.
- **Online in-place backfill (`POST /v1/admin/backfill-inverted-prefix`)**:
  converts existing compacted v6 segments in place across both unsharded
  and sharded namespaces without re-indexing (`concurrency` parallel
  workers, downloading only `footer.json` + `inverted.idx`, uploading
  `inverted.idx` → `inverted.prefix` → `footer.json` + `_COMMIT` in safe
  reader order, and publishing updated manifests with `ipx: true`).
- **Rolling-upgrade safe**: `KOSHA_INVERTED_PREFIX_INDEX` defaults to
  `auto` (fresh flushes keep monolithic v6 while compaction preserves v9);
  flip `KOSHA_INVERTED_PREFIX_INDEX=on` once every pod runs `0.7.1+`.
  Also adds `KOSHA_DICT_BLOCK_CACHE_MAX_BYTES`,
  `KOSHA_INVERTED_DICT_READ_MODE`, and
  `KOSHA_DICT_SPAN_{COALESCE_GAP_BYTES,PROMOTE_GETS,PROMOTE_BYTES}`.

## [0.7.0] - 2026-12-06

Everything merged to `main` since 0.6.1 apart from the two changes that
shipped as the 0.6.2 hotfix (#868, #870; `main` carries those too):
split-mode write fixes, faster boots, a bounded Postgres connection budget,
fewer objects per flushed segment (opt-in), the turbopuffer high-impact
gaps (language analyzers, `hint_cache_warm`, a recall API, sparse vectors,
namespace pinning, private-only organizations), Sharding v2 (multi-pod
rendezvous placement, cross-pod forwarding, online split/growth), query and
compaction throughput optimizations, and Phase S log analytics (packed
columnar filters v3, log shippers, Grafana OpenSearch datasource support,
multi-namespace search and aliases, time-partitioned TWCS compaction, and
whole-segment retention). The HTTP API contract moves from 1.9.0 to 1.10.1;
every change is additive (see `api/CHANGELOG.md`). Sparse-vector fields add
a new WAL/segment field code (8) that older servers reject, so read the
upgrade notes before writing them.

### Writes and split mode

- Split mode (`KOSHA_WAL_INDEXING=indexer`): when the ingest's manifest
  refresher adopts a version an indexer published, it now does so as a writer
  (through the rebase path), so writes in flight no longer fail with
  `500 ... missing required file doc_store.bin locally`, the next write no
  longer downloads the whole namespace and re-uploads the indexer's segments,
  and a delete applied but not yet published is kept. Putting shards on a
  second writer now loads their deletes and records their segments; a
  control-plane failure there answers 503 `control_store` (retryable) instead
  of being ignored. Adopted deletion-vector generations are recorded, so they
  are not uploaded again (#852).
- Split mode: the ingest forgets buffered writes that the indexer's committed
  checkpoint covers. The buffer, and with it the `unindexed_backlog`
  backpressure input, used to grow until the 2 GiB per-namespace cap and then
  answer 429 while the indexer was keeping up; a delete-by-query on the ingest
  could also flush already-indexed documents into a second copy (#853).
- Small writes keep Postgres off the request path: a namespace is registered
  once per process instead of with two `INSERT`s per write, and a write that
  leaves nothing unpublished skips the publication CAS. Ownership is still
  checked before the write is acknowledged. A writer that learns its namespace
  was deleted on another pod discards that incarnation's unpublished writes
  ("the delete wins", `docs/guarantees.md`) (#845).
- WAL readers (indexer discovery and tail reads, the public reader, writer
  open, the migrate-namespace check) skip an object the writer reclaimed
  between LIST and GET instead of failing the whole tick; an object that
  vanishes above the writer's reclamation mark still fails loudly (#841).

### Boot

- A writer's boot checks in S3 only the uploads its pending-upload journal
  (`{KOSHA_DATA_DIR}/_pending_uploads`) never saw commit, instead of every
  segment of every manifest. `KOSHA_BOOT_DURABILITY_SWEEP` = `journal`
  (default), `full` (the old sweep) or `background` (#863, #857).
- Deletes load lazily, one namespace at a time, on first search, write or
  indexer access: publication also writes one content-addressed deletion
  snapshot per namespace (`Manifest.deletion_snapshot`, optional), and boot
  reads no deletion object. Per-segment bitmaps are still written and remain
  the source of truth; manifests without a snapshot fall back to them. GC
  removes superseded snapshots (#863, #858).

### Postgres

- Every store in a process shares one bounded set of pools: a general pool of
  `KOSHA_PG_MAX_CONNECTIONS` (default 4) and two reserved pools of 2
  connections, one for writer leases and the write check (writer roles only)
  and one for hydration leases (query pods only). A process holds at most 6
  connections, where it could open up to 21-26 before. Idle general
  connections close after 60 s, and connections have no maximum lifetime. New
  metrics `kosha_postgres_connections{pool,state}` and
  `kosha_postgres_connections_max{pool}` (#844).
- Startup waits, not ready, while Postgres is reachable but has no free
  connection (backoff up to 5 s, at most `KOSHA_POSTGRES_BUSY_WAIT_SECS`,
  default 300), instead of exiting and crash-looping; it still fails fast when
  Postgres is down or the credentials are wrong (#844).

### Segments

- `KOSHA_POSTING_SHARD_LAYOUT=sized` (default `fixed`, unchanged output)
  sizes a segment's posting shard count to keep shards near 1.5 MiB, capped at
  256: a 1,000-document flush writes 7-10 objects instead of ~265, and mean
  publication time fell in every cell of the (noisy) local-stack bench, by up
  to ~35x for text-only segments. Every reader in this
  release reads both layouts; older readers fail sized segments with 503
  `hydration_failed`. Warm reads of a whole local raw shard now read the
  term's span instead of the whole file (#849).

### turbopuffer gaps (Phase Y, #809)

- Language analyzers for 18 Snowball languages, plus `stem_<language>` and
  `stop_<language>` filters (#804).
- `POST /v1/namespaces/{namespace}/hint_cache_warm` warms a namespace in the
  background on the receiving pod; repeat hints within
  `KOSHA_WARM_HINT_TTL_SECS` (default 60) answer `already_hinted` (#770).
- `knn.exact` and `POST /v1/namespaces/{namespace}/_debug/recall`;
  `KOSHA_RECALL_SAMPLE_RATE` (default 0) re-runs a sample of kNN searches
  exactly into `kosha_knn_recall_{samples,found,expected}_total` (#805).
- `SparseVector` fields and `sparse_knn` search: exact dot-product scoring
  with filters (#806).
- Namespace pinning: `GET`/`POST /v1/namespaces/{namespace}/metadata` with
  `{"pinning": {"replicas": N}}`, the opt-in `k8s/components/pinned-pool`
  (`KOSHA_QUERY_POOL=pinned`, `KOSHA_PINNED_POOL_URL` on shared query pods),
  and `pinning` in namespace stats (#808, #866).
- Private-only organizations: `KOSHA_PRIVATE_ONLY_TENANTS`,
  `KOSHA_PRIVATE_NETWORK_CIDRS`, `KOSHA_PRIVATE_CLIENT_IP_HEADER`, and the
  opt-in `k8s/components/private-link` (internal AWS NLB, GCP PSC). Creating
  the endpoint service is manual (`k8s/README.md`) (#807).

### Log analytics (Phase S, #710)

- **Wide dynamic schemas & packed columnar filters v3 (#704, #901):**
  `KOSHA_FILTERS_WRITE_VERSION=3` (opt-in; default stays `1`) packs all
  per-field filter columns into a single `filters.pack` object + `filters.toc`
  to avoid S3 object explosion on wide log schemas; readers transparently
  handle v1, v2, and v3. Adds log dynamic mapping (`dynamic_mapping`) and
  `total_fields_limit` (`KOSHA_DEFAULT_TOTAL_FIELDS_LIMIT`).
- **Log-shipper ingestion (#705, #903):** Root-level `/opensearch/_bulk`
  routing into per-action `_index`, `Authorization: ApiKey` authentication,
  and compatibility with Fluent Bit, Vector, Filebeat, and OpenTelemetry
  collectors.
- **Sustained high-rate log ingest & inline tail (#703, #910):** Append-only
  namespace mode (`append_only`), adaptive flush sizing
  (`KOSHA_ADAPTIVE_FLUSH`, `KOSHA_ADAPTIVE_FLUSH_MAX_DOCS`),
  `KOSHA_OPENSEARCH_BULK_FAST_INDEX`, and zero-disk in-memory unindexed tail
  scanning (`KOSHA_INLINE_TAIL_SCAN_MAX_DOCS`) for filter-only / sorted
  strong-consistency queries.
- **Time-range pruning (#702, #910):** Manifest-level `time_bounds` allow
  pre-footer segment pruning (and whole-namespace pruning across index
  patterns) for timestamp range filters, alongside `StatsOnly` and
  `delete_in` fixes.
- **Grafana OpenSearch datasource & analytics (#706, #910):** Support for
  `_search`, `_msearch`, `_mapping`, `_field_caps`, and `_cat/indices`,
  server-side Lucene `query_string` parsing, nested bucket aggregations
  (`terms`, `date_histogram`, `histogram`, `filters`) up to depth 4,
  `stats` / `extended_stats` metrics, and HLL++ `cardinality` merging.
- **Multi-namespace search & aliases (#707, #910):** Tenant-scoped
  index-pattern search across namespaces (`logs-*`, comma-separated
  patterns), whole-namespace `time_bounds` pruning, and namespace aliases
  (`_aliases`, Postgres migration `016_namespace_aliases.sql`).
- **Time-partitioned segments & TWCS (#709, #910):** Opt-in `time_partition`
  schema config groups log segments into time windows, splits late events by
  bucket, and compacts with a Time-Window Compaction Strategy (TWCS).
- **Whole-segment retention (#708, #910):** Opt-in `retention` policy (ILM
  equivalent) with automatic query cutoff and background segment expiration
  (`KOSHA_RETENTION_INTERVAL_MS`).
- **Benchmark harness (#701, #897):** Added the `http_logs` benchmark suite
  comparing Kosha against OpenSearch and Elasticsearch.

### Sharding v2 (#877)

- Multi-pod ingest membership heartbeat and rendezvous shard placement
  (`KOSHA_INGEST_PLACEMENT=rendezvous`, `KOSHA_INGEST_ADVERTISE_ADDR`,
  `KOSHA_INGEST_HEARTBEAT_MS`, Postgres migration `015_ingest_placement.sql`),
  cross-pod shard write forwarding (`KOSHA_WRITE_FORWARDING`), and per-origin
  WAL checkpoints.
- Online non-empty namespace splitting (`KOSHA_SHARD_SPLIT`) and online
  shard-count growth (`KOSHA_SHARD_GROW`), atomic multi-row manifest CAS
  batching, copy-on-write branching/deletion/migration of sharded roots, and
  `set_shards(ns, n)` across Python, Go, TypeScript, and Rust SDKs.
- Sharded namespace centroid planning (`KOSHA_SHARDED_KNN_CENTROIDS`) and
  manifest `min_reader_version` enforcement.

### Performance and reliability

- First-time BM25 query latency reduced via cached posting spans, batched
  hydration leases, and warming (#906).
- Compaction throughput improved via cached remote sizes, parallel S3 lists,
  leased API compaction, tuned caps (`KOSHA_COMPACT_MAX_SEGMENTS_PER_MERGE`,
  `KOSHA_COMPACT_MAX_MERGEABLE_DOCS`), and post-publication eviction on
  indexer pods (#907).
- Writers reach append readiness from segment ID files instead of full
  hydration (#876); fixed SPFresh rebalance thrashing on placeholder and
  undersized clusters (#893).

### Tests and CI

- The guarantees-page check covers the publication-lag rows (#840).
- A cache eviction test counts each file once when sampling the disk during an
  eviction (#867).

### Upgrading from 0.6.x

- **Migrations:** Two additive Postgres migrations (`015_ingest_placement.sql`
  for `kosha.ingest_members` / `writer_leases.holder_address`, and
  `016_namespace_aliases.sql` for `kosha.namespace_aliases`). Both run
  automatically on startup when migrations are enabled and are backward-safe
  for rolling upgrades.
- New environment variables, all optional:
  `KOSHA_BOOT_DURABILITY_SWEEP`, `KOSHA_PG_MAX_CONNECTIONS`,
  `KOSHA_POSTGRES_BUSY_WAIT_SECS`, `KOSHA_POSTING_SHARD_LAYOUT`,
  `KOSHA_WARM_HINT_TTL_SECS`, `KOSHA_RECALL_SAMPLE_RATE`, `KOSHA_QUERY_POOL`,
  `KOSHA_PINNED_POOL_URL`, `KOSHA_PRIVATE_ONLY_TENANTS`,
  `KOSHA_PRIVATE_NETWORK_CIDRS`, `KOSHA_PRIVATE_CLIENT_IP_HEADER`,
  `KOSHA_INGEST_PLACEMENT`, `KOSHA_INGEST_ADVERTISE_ADDR`,
  `KOSHA_INGEST_HEARTBEAT_MS`, `KOSHA_WRITE_FORWARDING`, `KOSHA_SHARD_SPLIT`,
  `KOSHA_SHARD_GROW`, `KOSHA_SHARDED_KNN_CENTROIDS`,
  `KOSHA_FILTERS_WRITE_VERSION`, `KOSHA_DEFAULT_TOTAL_FIELDS_LIMIT`,
  `KOSHA_ADAPTIVE_FLUSH`, `KOSHA_ADAPTIVE_FLUSH_MAX_DOCS`,
  `KOSHA_INLINE_TAIL_SCAN_MAX_DOCS`, `KOSHA_OPENSEARCH_BULK_FAST_INDEX`,
  `KOSHA_RETENTION_INTERVAL_MS`, `KOSHA_COMPACT_MAX_SEGMENTS_PER_MERGE`,
  `KOSHA_COMPACT_MAX_MERGEABLE_DOCS`.
- Enable `KOSHA_FILTERS_WRITE_VERSION=3` only after all query/indexer pods
  run 0.7.0 (0.7.0 readers handle v1, v2, and v3; older pods cannot read v3
  `filters.pack` segments).
- Size Postgres `max_connections` for at most 6 connections per Kosha pod at
  its HPA maximum, plus rollout surge. If you raise
  `KOSHA_POSTGRES_BUSY_WAIT_SECS` past about half the startup-probe budget,
  raise `startupProbe.failureThreshold` with it.
- Roll every reader (query, ingest, indexer) to 0.7.0 before writing sparse
  vectors (new WAL/segment field code 8) or using a non-English analyzer;
  older servers reject sparse fields and would stem other languages as
  English.
- `KOSHA_POSTING_SHARD_LAYOUT=sized` is a one-way door for the server
  version: enable it only once every pod runs 0.7.0, and before rolling back
  to an older release run `scripts/sized_posting_segments.py` and confirm it
  reports 0 sized segments.
- `Manifest.deletion_snapshot` is optional and ignored by older pods, which
  keep reading the per-segment bitmaps, so a mixed-version rollout and a
  rollback both work.
- Multi-writer deployments: writes acknowledged on one pod after the
  namespace was deleted on another, before that writer learns of the delete,
  are now discarded instead of re-creating the namespace (#845).

## [0.6.2] - 2026-12-04

Hotfix on the 0.6.1 line, tagged from branch `release/0.6.x`: only the two
changes below. `main` carries both as well, so 0.7.0 includes them.

### Fixed

- Disk cache: recording a hydrated or uploaded file no longer runs an eviction
  pass on the caller's thread; it wakes the background evictor instead. Over
  its bound, an ingest pod used to stall every write to a namespace for ~130 s
  whenever a rebase hydrated id files while holding the namespace's
  publication lock. Victims are now picked in batches with short lock holds,
  entries that count no bytes are settled instead of re-evicted, and
  `freed_bytes` reports only what a pass freed (#870).

### Operations

- Prod ingest `KOSHA_CACHE_MAX_BYTES` raised to 1.5 TB as a stopgap for the
  stall above (#868).

## [0.6.1] - 2026-12-04

Faster ingest startup, a retryable answer for transient object-store failures,
an S3 WAL with several group commits in flight, and cache and deploy fixes. The
HTTP API contract stays 1.9.0: the new `unavailable` reason `object_store` and
its `details.outcome` are additive.

### Startup and deploy

- An `ingest` pod restores its manifests in parallel before it listens: the S3
  durability check of every segment and every deletion-vector read run on
  `KOSHA_BOOT_RESTORE_CONCURRENCY` threads (default 16; `1` restores one
  request at a time, as before) sharing one S3 client. Progress is logged at
  most every 10 s, with a total at the end. In the local bench (2,000 segments,
  50 ms per request) the restore drops from ~254 s to ~16 s (#861, part of
  #847).
- The release deploy waits for each rollout up to its own
  `progressDeadlineSeconds` plus 5 minutes (at least 20 minutes) instead of a
  fixed 20 minutes, so a long ingest cold restore no longer fails the deploy
  job. A rollout that exceeds its deadline still fails (#860).
- The ingest and indexer pods carry `karpenter.sh/do-not-disrupt: "true"`, so
  Karpenter consolidation no longer evicts them mid-build; `k8s/README.md`
  documents what it does not prevent and how to replace a node under ingest
  (#842).

### Object store and WAL

- A transient object-store failure (throttling, a 5xx, a timeout, a dropped
  connection) that outlasts the SDK's retries answers 503 `unavailable` with
  `details.reason: "object_store"` and `retryable: true`, instead of a 500
  `internal` (or a 404 on some search paths). On writes, `details.outcome` is
  `not_applied` or `unknown`; see `docs/api/errors.md`. Permanent failures
  (403, `NoSuchKey`, a failed conditional put) are unchanged (#851).
- `KOSHA_WAL_MODE=s3`: each stripe puts up to `KOSHA_WAL_INFLIGHT_GROUPS`
  groups at once (default 4) within `KOSHA_WAL_INFLIGHT_BYTES` of frames
  (default 64 MiB), still acknowledged in log order, so an acknowledgement
  takes about one PUT round trip instead of one to two. Readers stop at a
  per-writer frontier so indexers never index past a group still in flight
  (#850).

### Cache

- The disk cache's LRU bookkeeping is O(log n) per key, and a namespace or
  tenant DELETE forgets and unlinks its files in bounded batches outside the
  cache locks. Large DELETEs previously blocked every hydrating search and
  write on the pod for minutes (#843).

### Upgrading from 0.6.0

- No migration. `KOSHA_BOOT_RESTORE_CONCURRENCY=1` restores one request at a
  time; `KOSHA_WAL_INFLIGHT_GROUPS=1` puts one WAL group at a time per stripe.
- Clients that retry on `retryable: true` now retry transient object-store
  failures; a write with `outcome: unknown` may have been applied (replaying a
  scripted update or a `not_exists`/`lt` conditional write is not harmless).
- The first deploy rolls the ingest and indexer pods (pod-template annotation
  change).

## [0.6.0] - 2026-12-04

OpenSearch and turbopuffer compatibility (Phases T, Z and AA), plus ingest and
compaction fixes from the production backfill. The HTTP API contract is 1.9.0
(additive).

### OpenSearch compatibility (Phase T)

- Boolean text queries, translator gaps; scripted updates rejected where
  unsupported (#766).
- `cardinality` under bucket aggregations and `top_hits` (#769).
- Keyword multi-fields, custom and `path_hierarchy` analyzers, open/close as
  no-ops (#771).
- Spans, nested, scripted updates, `/opensearch` routes (index, `_mapping`,
  `_settings`, `_flush`, open/close, `_delete_by_query`, `_update_by_query`,
  `_tasks`, scroll and point in time), and a replay harness (#848).

### turbopuffer compatibility

- Medium-impact gaps: asciifolding, columnar upserts and more (#818, Phase Z).
- Low-impact gaps: `disable_backpressure` and more (#828, Phase AA).

### Ingest, compaction and startup

- The boot-time schema migration waits at most
  `KOSHA_PG_MIGRATION_LOCK_TIMEOUT_SECS` (default 60 s) for its advisory lock,
  then logs what it waited for and retries. A Postgres transaction left open by
  another client previously hung startup indefinitely (#855, #854).
- The disk cache never evicts while it is being built. On `ingest`, only files
  of segments durable in S3 are evictable; uploaded segments now count against
  `KOSHA_CACHE_MAX_BYTES`; a background thread evicts in bounded passes (#855).
- The publication backlog is bounded, and no shared thread waits on one
  namespace's pass (#831).
- Compaction drops segments with no live document; an indexer follows past an
  unrebaseable compaction (#829).
- `msearch` queries wait for scoring slots off the rayon pool (#836).

### Deploy and benchmarks

- `k8s/4pc` sized for 2 x r7g.large (arm64), keeping HA (#837).
- Tachyon bench (#838).

### Upgrading from 0.5.3

- No migration. `KOSHA_PG_MIGRATION_LOCK_TIMEOUT_SECS=0` restores the old
  wait-forever behaviour.
- An ingest pod with a large local cache can take tens of minutes to restore at
  boot (#847); keep its startup probe generous (the `k8s/prod` overlay allows
  2 hours once its startup-budget change is merged).

## [0.5.3] - 2026-12-03

Fixes for writes to a namespace that indexer pods are compacting. The HTTP API
contract is unchanged (1.5.0).

### Ingest

- When a writer adopts a manifest that an indexer compacted, its id index no
  longer fails on segments it doesn't hold locally (`409`/`500 segment not
  found: …-compact-…`) (#830).
- The id index catches up from each new segment's id files only
  (`footer.json`, `doc_store.offsets`, `_COMMIT`), not the whole segment.
  The fetch happens outside the namespace's write lock, and the index is
  updated incrementally: merged-away segments are dropped and only new ones
  are read. Previously, writes to a busy namespace queued behind a
  full-segment download after every compaction, tens of seconds each (#832).
- New `id_index` stage in `kosha_write_stage_seconds`: the time a write spends
  catching the id index up (#832).

### Upgrading from 0.5.2

- No migration. A segment without `doc_store.offsets` falls back to a full
  download, as before.

## [0.5.2] - 2026-12-02

Fix for segments that could not be loaded once they held more than 1,000
files. The HTTP API contract is unchanged (1.5.0).

### Storage

- S3 file listings now follow ListObjectsV2 continuation tokens. A segment
  collects one deletion generation (`deletes-*.roaring`) per upsert batch that
  tombstones its rows. Past 1,000 files the rest of the listing was dropped,
  and every write and search on the namespace failed with `503
  hydration_failed` ("could not load N segment(s) from storage") (#802).

### Deploy

- `k8s/4pc`: cache and hydration limits (#826).

### Upgrading from 0.5.1

- No migration.

## [0.5.1] - 2026-12-02

Ingest memory and cold starts for large namespaces (#785). The HTTP API
contract is unchanged (1.5.0).

### Ingest

- The per-namespace document-id index is 3.5-3.8x smaller: each segment id is
  stored once and referred to by number, and the common single-location case
  is kept inline (~77-91 bytes per id, was ~300). A 62M-document namespace
  needs ~5 GB instead of ~18 GB (#800).
- Write paths that clone a namespace's write state no longer copy the whole id
  index while holding the namespace's locks; it is shared (#800).
- After a restart, building a namespace's id index no longer starts over
  whenever a new segment is published meanwhile. It adds the new segments and
  rebuilds only if a covered segment was removed, and reads segments on up to
  8 threads. Busy namespaces with hundreds of segments could stall for minutes
  before (#800).

### Deploy

- `k8s/prod`: ingest flushes at 50,000 documents / 30 s (#798), and is sized
  for a 64 GiB node: requests 2 CPU / 32Gi, limits 6 CPU / 48Gi (#799).

### Upgrading from 0.5.0

- No migration. `k8s/prod` now requests 32Gi for ingest, so the ingest node
  needs 64 GiB (e.g. `i4i.2xlarge`).

## [0.5.0] - 2026-12-02

Follow-ups to 0.4.0's bulk-load write path (#785), and a fix for writers
wedged by compaction. The HTTP API contract is unchanged (1.5.0).

### Bulk-load write path

- With flush workers running, a write no longer waits on a publication it did
  not cause. A write whose namespace's manifest moved during the write
  without the write flushing (a worker's flush landing meanwhile, or a segment
  rewrite on an id collision) used to publish and wait on the namespace's
  publication lock; in a local bulk-load bench such writes took 7.4 s. It now
  queues the namespace for a worker and returns once its records are durable
  in the WAL (#788).
- At most one worker flushes a namespace at a time. A namespace queued again
  during its flush waits for that flush, then gets one more pass, instead of
  a second worker flushing and publishing it concurrently (#788).
- The worker publishes such a manifest without flushing the buffer, and a
  namespace's first write publishes before it answers. Without this, #788
  flushed every new namespace's buffer before its flush trigger (#795).

### Writes and compaction

- A writer whose unpublished deletes (from upserts replacing existing ids) sat
  on a segment that compaction then retired no longer stays wedged on
  `409 write_conflict`. The manifest rebase now moves those deletes, by
  document id, onto the compacted segment instead of aborting on every retry
  (#796).

### Observability

- `kosha_flush_queue_depth`: namespaces waiting for a background flush worker
  (#788).
- `scripts/bench/bulkload/` counts retried 409 write conflicts separately from
  errors (#788).

### Upgrading from 0.4.0

- No migration and no new settings.

## [0.4.0] - 2026-12-02

Ingest throughput and memory for bulk loads on an S3 WAL (#785): six PRs since
0.3.0. The HTTP API contract is 1.5.0 (additive: an `ingest` block in
`GET /v1/namespaces/{ns}/stats`).

### Bulk-load write path

- Flush and manifest publication moved off the write request onto background
  workers (`KOSHA_FLUSH_WORKERS`, default 4). A write returns once its record
  is durable in the WAL, so concurrent writers to one namespace no longer queue
  behind each other's publications. A namespace holding twice its flush
  trigger is still flushed by the write, as backpressure (#790).
- Concurrent writes to one namespace share S3 WAL PUTs, and a flush now also
  triggers on buffered bytes (`KOSHA_FLUSH_BYTES`, default 64 MiB), so
  large-vector and small text documents both cut sensibly sized segments (#790).
- `docs/configuration.md` gains recommended settings for bulk loads on an S3
  WAL (#790).

### Ingest memory

- The server now uses jemalloc with background purging. Under sustained
  multi-threaded writes, glibc malloc kept freed request and flush buffers in
  per-thread arenas and never returned them, so ingest memory grew with write
  volume and stayed high when idle. A local reproduction went from 1,465 MiB
  to about 150–210 MiB idle. Tune with `_RJEM_MALLOC_CONF` (#789).

### Observability

- Write-path metrics: `kosha_write_stage_seconds{stage}` (hydrate, lock_wait,
  wal_append, flush, publish, total), WAL group size and PUT time, flush and
  publication timings, and `kosha_segments` / `kosha_namespace_segments_max`
  (per namespace with `KOSHA_METRICS_NAMESPACE_LABELS=on`) (#786).
- Memory: `kosha_process_resident_bytes`, `kosha_process_resident_anon_bytes`
  and `kosha_allocator_bytes{state}` (#789).
- `scripts/bench/bulkload/` reproduces a production-shaped backfill (#786).

### Deploy

- `k8s/prod` keeps the ingest flush settings (5,000 docs / 5 s) and the
  indexer HPA floor of 4 (#791).
- `k8s/4pc` overlay for a client cluster's backend cell and a gated, manual
  `deploy-4pc` job (#783, #784).

### Upgrading from 0.3.0

- No migration. Flushes now run on `KOSHA_FLUSH_WORKERS` background threads by
  default; set it to `0` for the old flush-on-write behaviour.
- Expect a lower resident set on writer pods: memory freed by the server now
  goes back to the OS.

## [0.3.0] - 2026-11-30

42 PRs since 0.2.0: the hosted SaaS cell (getkosha.dev) with self-service
billing, the scale-out indexer, and release-only, by-digest production deploys.
The HTTP API contract is unchanged (still 1.2.0).

### Hosted SaaS cell and billing

- The public multi-tenant cell runs in its own namespace, `kosha-saas`, with
  its own database, bucket, IRSA role, KMS key and keys; in-cluster URLs
  follow the pod's namespace (`POD_NAMESPACE`), so a SaaS pod can never reach
  the backend cell (#661, #665, #655, #656, #643).
- Billing: monthly minimums, curve-priced query and write meters and the
  launch catalog (#637); card-before-use for new tenants with checkout on by
  default, a cell runbook and gate script (#641); a zero-card sandbox tier on
  the default `unpaid` plan (#664).
- An admin credential may act for one tenant on `GET /v1/billing`,
  `POST /v1/billing/checkout`, `POST /v1/billing/portal` and `GET /v1/usage`
  by naming it in `X-Kosha-Tenant`; tenant keys cannot, and every checkout or
  portal call made this way is audited (`admin.acted_for_tenant`). This is how
  the getkosha.dev console adds a card (#670).
- Idempotent admin provisioning with `Idempotency-Key` (#642).
- Signed S3 file uploads, a sandboxed ingest worker and a cloud quickstart
  (#645).

### Scale-out

- WAL-to-segment indexing can move to the indexer tier
  (`KOSHA_WAL_INDEXING=indexer`, with `KOSHA_WAL_MODE=s3`): fenced per-namespace
  writer leases, multi-indexer compaction leases, and an indexer HPA with
  rolling updates (#667). The default is unchanged (`ingest`).
- Zero-downtime query restarts for the prod cell (#646).

### Search

- `KOSHA_SEARCH_DEADLINE_MS` (default 30 s) bounds how long an admitted search
  keeps its scoring slot; past it the search gets 429 at the next stage
  boundary (#648).
- A top-level filter with kNN and no lexical query now scopes the vector list
  (it returned NaN scores) (#649).
- RaBitQ: duplicate-aware rescore shortlist and per-encoding fallback cutoffs
  (#647); the `KOSHA_KNN_RABITQ_RESCORE_MIN` experiment knob is gone (#652).
- Span listings follow in-process writes and evictions with no quiet window
  (#651); kNN 503s and corrupt-index self-heals are counted (#650).

### Agents, SDKs and MCP

- Ordinary-document SDKs with async clients, quickstarts and a self-hosted
  bootstrap (#638); `ls()` and `kosha-cli agent` subcommands (#653).
- Hosted `kosha-mcp`: OAuth resource server, account, index and billing tools
  (#634, #636); an agent skill, a Claude Code plugin and an MCP Registry
  manifest (#662).

### Deploys and operations

- Production deploys need an explicit image tag (no implicit `:latest`), and
  every deploy pins the tag's digest, so nodes never run a stale cached image.
  A `v*` tag deploys both production cells (#672).
- Pending namespace deletions are retried and cached copies purged (#657); a
  workflow for the pre-#262 namespace migration (#644); staging deploys on
  every push to `main` again (#668, #669).

### Upgrading from 0.2.0

- Migration `012_admin_idempotency` is applied automatically at startup
  (additive, like the others).
- New default: searches past `KOSHA_SEARCH_DEADLINE_MS=30000` get 429. Set
  `0` to keep the old behavior.
- `KOSHA_KNN_RABITQ_RESCORE_MIN` is no longer read.
- The indexer Deployment now rolls (`RollingUpdate`) and has an HPA
  (1 to 4 replicas); WAL indexing stays on the ingest pod unless
  `KOSHA_WAL_INDEXING=indexer`.

## [0.2.0] - 2026-11-28

About 345 PRs since 0.1.0. The headline changes:

### Durability on S3

- S3 WAL mode (`KOSHA_WAL_MODE=s3`): acknowledged writes survive losing the
  ingest node (#236).
- Manifest publication by compare-and-swap, writer-scoped WAL checkpoints, and
  a writer lease with fencing tokens so two writers cannot both publish (#230,
  #254).
- Durable deletes and upserts: persisted deletion vectors and mark-and-append
  replaces instead of whole-segment rewrites.
- Segment commit marker and checksum verification (#231); segment GC retires
  superseded segments and deletion-vector generations.
- Automatic size-tiered background compaction with an async job API (#242).

### BM25 at scale

- Block-max WAND top-k for single- and multi-term queries, OR mode, and
  capped `total_hits` with exact counting off by default.
- Postings formats v5 (skip pointers, positions split from scoring) and v6
  (bit-packed scoring blocks, default since #580).
- Ranged S3 reads into a persisted span cache, lazy segment open, columnar
  filters, usage-driven warm-up, and a whole-response result cache.
- Warm BM25 on 10M MS MARCO passages: 29 ms p50, 1.7 ms with the result cache
  ([docs/benchmarks.md](docs/benchmarks.md)).

### Vector and hybrid search

- SPFresh/LIRE ANN index, maintained by compaction (#253).
- i8 scalar quantization with f32 rescoring (#210) and RaBitQ 1-bit posting
  codes (vector index v5).
- Filtered kNN with exact search for selective filters (#252), multiple vector
  columns (#204), late-interaction multi-vector retrieval (#205), and
  schema-declared embedding models (#209).
- Hybrid retrieval with RRF fusion over namespace-wide ranks, plus a rerank
  hook.

### Query features

- Configurable, versioned analyzers with a Unicode tokenizer (#220, #221),
  namespace-level BM25 statistics, per-field weighted BM25 (#249), and
  per-request `k1`/`b`.
- Fuzzy terms (#201), `prefix` and `glob` filters (#585), nested attributes,
  `rank_by` modifiers and `geo_distance` (#212), diversification with
  `limit_per` (#211), and multi-field highlighting (#195).
- Aggregations: metrics, `histogram`, `date_histogram` with calendar intervals
  and time zones, and `percentiles` (#219).
- Read-your-writes over the unindexed tail (#255).

### Multi-tenant service, API and clients

- Tenant isolation, fair search queues, per-tenant memory accounting and
  limits (#341, #342).
- Organizations, users, roles, projects and audit log (#345); scoped,
  expiring, hashed API keys with rotation (#346); durable deletion records
  (#347); usage metering (#348).
- SSE-KMS on every S3 write with optional per-tenant keys (#343), mTLS between
  pods, TLS to Postgres, and an HTTP server on hyper with TLS.
- Versioned `/v1` API (#350), TypeScript and Go clients (#351), Python client
  `get`/`mget`/`msearch` (#198), and a CLI with import/admin commands (#224).
- Agent retrieval: `read` for line, page and byte ranges (#586), the
  `kosha-mcp` MCP server (#584), and `kosha-ingest` for PDF/DOCX/HTML (#587).
- Separate ingest, query and indexer roles (`KOSHA_ROLE`), with query pods
  following published manifests.

### Upgrading from 0.1.0

- Namespaces created before tenant scoping (#262) must be moved with
  `migrate-namespace` (see docs/configuration.md, "Migrating pre-#262
  namespaces").
- The unversioned Phase 1 routes (`/index`, `/search`, ...) return 410 unless
  `KOSHA_LEGACY_ROUTES` is on or the tenant is in
  `KOSHA_LEGACY_ROUTES_TENANTS` (docs/api/versioning.md).
- 0.2.0 writes postings v6, which 0.1.0 cannot read. To keep rollback to 0.1.0
  possible, set `KOSHA_POSTINGS_WRITE_VERSION=5` until every pod runs 0.2.0.
- Authentication is on by default. The server will not start without
  `KOSHA_API_KEY` (or Postgres keys) unless `KOSHA_AUTH=disabled`.

## [0.1.0] - 2026-07-25

First tagged release: the `kosha-server` image with BM25 and kNN search over
S3-backed segments, and the Python client.

[0.2.0]: https://github.com/decover-tech/kosha/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/decover-tech/kosha/releases/tag/v0.1.0
