# Changelog

Server releases of Kosha (`kosha-server`, the `decoverai/kosha` image and the
workspace crates). The clients keep their own changelogs under `clients/*/`.

A `v*` tag publishes `decoverai/kosha:X.Y.Z`, `:X.Y` and `:latest`
(`.github/workflows/release.yml`).

## [0.6.6] - 2026-12-05

Hotfix on the 0.6.5 line (branch `release/0.6.x`): parallel streaming multipart S3 uploads only (#914).

### Performance

- S3 uploads: stream local files `> 5 MiB` directly from disk in adaptive `8 MiB` (`<= 128 MiB`) /
  `16 MiB` (`> 128 MiB`) multipart chunks across up to `min(KOSHA_UPLOAD_CONCURRENCY, 32)` parallel
  `upload_part` streams (`<= 512 MiB` peak buffer RAM across a batch), computing `_COMMIT` CRC32
  incrementally instead of buffering whole multi-GB files in memory; dispatch files largest-first
  (LPT) in `sync_segment_dirs`, parallelize in-memory `put_bytes` multipart uploads, and call
  best-effort `AbortMultipartUpload` on failure (#914).

## [0.6.5] - 2026-12-05

Hotfix on the 0.6.4 line (branch `release/0.6.x`): backport of PR #906 first-time BM25 query latency fixes only.

### Performance

- Query / posting spans: resolve `is_split_inverted` and `posting_term_spans` directly from
  `Searcher`'s open `SegmentCache` in memory before touching on-disk `inverted.idx`; resolve cold
  misses in parallel via `rayon` in `PostingSpanHydrator::hydrate_with` and confirm queued span
  ranges directly without re-running `SpanIndex::load` (#906).
- Segment open / norms: validate contiguous `SplitInvertedIndex` term pools with a single SIMD
  `from_utf8` pass, and stream `(doc_id, tf)` blocks in `SegmentReader::field_lengths` without
  allocating `Vec<Posting>` or polluting `PostingsCache` (#906).
- Hydration coordination: batch Postgres `hydration_leases` claims/releases in chunks of 500
  (`try_claim_many`, `release_many`, bounded `release_many_async`), fetch owned files from S3
  before peer waits, and stream peer-owned files concurrently (#906).
- Cold scaffolding: collapse `footer.json`, `inverted.idx`, and `doc_store.offsets` into one S3
  round trip for unfiltered non-kNN queries with no filter columns or term-bloom pruning (such as
  unfiltered composite `rank_by` BM25) (#906).
- Compaction & warming: raise `DEFAULT_MAX_MERGEABLE_DOCS` to `500_000` (with `0` disabling the
  doc-count ceiling), record `FileClass::Postings` for composite `rank_by` BM25 / fuzzy /
  multi-RRF lexical queries, and warm `SegmentCache` (`load_vectors = false`) for lexical-only
  namespaces (#906).

## [0.6.4] - 2026-12-05

Hotfix on the 0.6.3 line (branch `release/0.6.x`): SPFresh rebalance thrash fix and compaction throughput / disk-safety fixes only.

### Fixed

- SPFresh: prevent `ClusterIndex::rebalance()` thrashing when a segment mixes identical
  placeholder vectors with undersized real-vector clusters, and eliminate O(N^2) work in split
  and reassign (#893).
- Compaction: cache immutable S3 segment sizes across groups of a `full` pass and across passes
  (resolving <=64 new segments via parallel `ListObjectsV2`) instead of re-paginating the full
  namespace prefix on every pass; parallelize per-segment S3 listing in `ensure_segments_local`.
- Compaction: acquire and release the per-namespace compaction lease (`__compact__/{ns}`) in
  `POST /v1/admin/compact-namespace` (returning `409` when another pod holds it) via an RAII
  guard so manual `full` passes cannot race background indexers.
- Compaction: evict freshly published merged output segments from local scratch disk on
  `Role::Indexer` pods immediately after S3 publish succeeds, preventing multi-group `full`
  passes from filling the 100 GiB EBS cache volume (`ENOSPC`).
- Compaction: wake the background scheduler immediately via `Condvar` after a merged pass while
  backlog remains, and make tiered merge caps configurable via
  `KOSHA_COMPACT_MAX_SEGMENTS_PER_MERGE` (plus per-request `max_segments_per_merge`) and
  `KOSHA_COMPACT_MAX_MERGEABLE_DOCS`.

### Operations

- Prod indexer (`k8s/prod/deployment-indexer-patch.yaml`): set `KOSHA_COMPACTION_MAX_CONCURRENT=2`,
  `KOSHA_COMPACTION_INTERVAL_MS=10000`, `KOSHA_COMPACT_MAX_SEGMENTS_PER_MERGE=128`,
  `KOSHA_HYDRATE_CONCURRENCY=64`, `KOSHA_UPLOAD_CONCURRENCY=64`, and
  `KOSHA_CACHE_MAX_BYTES=20000000000`.

## [0.6.3] - 2026-12-04

Hotfix on the 0.6.2 line (branch `release/0.6.x`): only the change below.

### Fixed

- Writes after an ingest restart no longer download the whole namespace first. The first write
  to a namespace on a restarted pod made every segment local (vectors included) before it could
  build the id index and vector dimensions it checks against; on a large bulk-loaded namespace
  bigger than the pod's disk-cache bound the download thrashed against the evictor and no write
  completed, and concurrent writes each started their own. The writer now builds the id index
  from each segment's id files (`footer.json`, `doc_store.offsets`, `_COMMIT`), learns vector
  dimensions from the footers, and resolves a pending WAL recovery through the id index, once per
  namespace however many writes arrive together. An upsert of an existing id still deletes the
  old copy by position. Flushes (`POST /flush`, the idle-flush timer, flush workers) resolve a
  WAL recovery the same way instead of making every segment local. Full hydration remains the
  fallback when the id files cannot be fetched.

## [0.6.2] - 2026-12-04

Hotfix on the 0.6.1 line (branch `release/0.6.x`): only the two changes below.

### Fixed

- Disk cache: recording a hydrated or uploaded file no longer runs an eviction pass on the
  caller's thread; it wakes the background evictor instead. Over its bound, an ingest pod used
  to stall every write to a namespace for ~130 s whenever a rebase hydrated id files while
  holding the namespace's publication lock. Victims are now picked in batches with short lock
  holds, entries that count no bytes are settled instead of re-evicted, and `freed_bytes`
  reports only what a pass freed (#870).

### Operations

- Prod ingest `KOSHA_CACHE_MAX_BYTES` raised to 1.5 TB as a stopgap for the stall above (#868).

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
