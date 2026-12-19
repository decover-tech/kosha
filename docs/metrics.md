# Metrics

Every Kosha pod, whatever its `KOSHA_ROLE` (`query`, `ingest`, `indexer` or `standalone`), serves
`GET /metrics` on its HTTP port (`8080` by default) in the Prometheus text exposition format,
version 0.0.4 (`content-type: text/plain; version=0.0.4; charset=utf-8`). Each pod reports its
own process: a query pod answers `/metrics` itself and never forwards it to the ingest pod, and
an indexer serves it alongside its compaction admin API.

The pods in `k8s/base/deployment.yaml`, `k8s/base/deployment-query.yaml` and
`k8s/base/deployment-indexer.yaml` carry the
`prometheus.io/scrape`, `prometheus.io/port` and `prometheus.io/path` annotations, so a
Prometheus using the usual annotation-based pod discovery collects them with no extra
configuration.

With TLS between pods turned on (`k8s/components/internal-tls`), the port is HTTPS-only and
the component adds `prometheus.io/scheme: https`. The scrape job then has to honor that
annotation and trust the internal CA; see `k8s/README.md`, "Encryption in transit".

## Access

| Setting | Effect |
| --- | --- |
| default | Unauthenticated, like `/healthz` and `/readyz` |
| `KOSHA_METRICS_AUTH=admin` | Requires the `KOSHA_ADMIN_API_KEY` credential or an operator credential (`Authorization: Bearer <key>` or `X-Api-Key`); 403 without it. With no admin key configured and no operator credential, every scrape is refused |
| `KOSHA_METRICS=off` | `GET /metrics` returns 404 |

The default exposes no tenant data: no series carries a namespace or tenant label. Leave the
port reachable only from inside the cluster, as for the probes.

## Metric set

Latency histograms share one set of buckets, chosen for this service: a warm search answers
in under a millisecond, and a cold one that hydrates from S3 takes from hundreds of
milliseconds to minutes. Upper bounds, in seconds:
`0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300`,
plus `+Inf`.

### Search

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `kosha_search_requests_total` | counter | `outcome` | Search requests (`POST` and `GET`, every route form) by outcome. `ok`: HTTP 200. `rejected`: shed with HTTP 429, because the scoring queue was full (`KOSHA_SEARCH_QUEUE_DEPTH`, or the tenant's `KOSHA_SEARCH_QUEUE_DEPTH_PER_TENANT`) or the request hit a hydration or memory ceiling or ran past `KOSHA_SEARCH_DEADLINE_MS`. `timeout`: shed with HTTP 429 after waiting `KOSHA_SEARCH_QUEUE_TIMEOUT_MS` for a scoring slot. `error`: any other status, including 4xx client errors |
| `kosha_search_duration_seconds` | histogram | none | Server-side wall-clock time of searches with outcome `ok`, from the handler's start to the response being ready. Includes result-cache hits |
| `kosha_search_phase_seconds` | histogram | `phase` | Time a scored search spent in each phase. `queue`: waiting for a scoring slot. `hydrate`: making the segment files it needs local (near zero when warm). `score`: the scoring pass. The same numbers as `queue_ms`, `hydrate_ms` and `score_ms` in the `search timing:` log line. Result-cache hits are not observed |
| `kosha_strong_publication_wait_seconds` | histogram | none | Time each strong read (one observation per namespace, or per shard of a sharded namespace) waited for the writer's unindexed tail and this node's manifest to agree on a version, retrying up to `KOSHA_STRONG_PUBLICATION_WAIT_MS`. 0 when they agreed on the first attempt; eventual reads are not observed. A wait that reaches the limit ends in a fallback (`kosha_strong_read_fallbacks_total`), or, for a `read_after` search, in a 503 (`kosha_strong_read_unavailable_total`), which is observed too. The same number as `publication_wait_ms` in the `search timing:` log line (an msearch logs its one shared view's wait once, on a `msearch view:` line), or in the `strong read unavailable:` line of a `read_after` 503 |
| `kosha_strong_read_fallbacks_total` | counter | none | Strong namespace (or shard) views served from the published manifest without the writer's unindexed tail because the versions still disagreed after `KOSHA_STRONG_PUBLICATION_WAIT_MS` (`diagnostics.consistency_fallback` in the response). Counted per namespace view, in the same unit as `kosha_strong_publication_wait_seconds_count`: a sharded namespace counts once per shard that fell back, so one search can add up to its shard count |
| `kosha_strong_read_unavailable_total` | counter | none | `read_after` searches answered 503 `read_snapshot_unavailable` because this node could not cover the token within `KOSHA_STRONG_PUBLICATION_WAIT_MS`. Each is also one `kosha_strong_publication_wait_seconds` observation |
| `kosha_search_queue_depth` | gauge | none | Searches waiting for a scoring slot at scrape time |
| `kosha_search_queue_rejections_total` | counter | none | Searches the scoring queue shed, whether because it was full (including a waiting search shed to make room for a tenant holding less of the full queue) or because the wait timed out. Each is also counted in `kosha_search_requests_total` as `rejected` or `timeout` |
| `kosha_search_memory_wait_rejections_total` | counter | none | Searches shed with reason `memory_wait_timeout` because no live segment memory freed within `KOSHA_ADMISSION_TIMEOUT_MS` (`KOSHA_SEGMENT_LIVE_MAX_BYTES`). A search waits for memory before it queues for a scoring slot, so it is not also counted in `kosha_search_queue_rejections_total`; it is counted as `rejected` in `kosha_search_requests_total` |
| `kosha_search_segments_considered_by_topk_total` | counter | none | Segments visited under the namespace-wide top-k floor (#248): every manifest segment of a plain ranked lexical search over more than one segment, the only searches that use it. The denominator for the three below; the remainder was pruned before opening (bloom, range, empty filter). `wand_segments_considered` on the `search timing:` line |
| `kosha_search_segments_scored_by_topk_total` | counter | none | Of those, segments whose postings blocks were scored (`wand_segments_scored`) |
| `kosha_search_segments_without_terms_by_topk_total` | counter | none | Of those, segments opened but answered without scoring a block because the query's terms were not there: a term-bloom false positive, or an AND query's required term missing from the segment (`wand_segments_no_terms`). Leave these out of the skip rate's denominator if you want skips per segment that had something to score |
| `kosha_search_segments_skipped_by_topk_total` | counter | none | Of those, segments skipped whole because their score ceiling was already below the shared top-k floor (`wand_segments_skipped`). `rate(skipped) / rate(considered)` is the live skip rate. A skipped segment is still opened and its term's postings opened, so `total_hits` stays exact (the term's document count; blocks are read for that only when the segment has deletes); only its block scoring is saved. Only a segment in which exactly one of the query's terms is present can skip whole; one holding several prunes block by block against the floor instead |
| `kosha_search_topk_ceiling_opens_total` | counter | none | Segment opens the ceiling pass made to read block summaries for query terms not yet in the per-manifest-version ceiling cache (`wand_ceiling_opens`). Near 0 once a namespace's common terms are cached; a steady rate means new terms or frequent manifest changes. Also counted for a search whose floor was poisoned and re-run without it, which records 0 in the four series above |
| `kosha_knn_recall_samples_total` | counter | none | kNN searches re-run exactly in the background to measure recall (#805), at `KOSHA_RECALL_SAMPLE_RATE` (default 0, off) |
| `kosha_ivf_builds_total` | counter | `outcome` | Namespace vector index builds (G4 step 1, `KOSHA_NAMESPACE_IVF`), `ok` or `error` |
| `kosha_ivf_shadow_queries_total` | counter | `outcome` | kNN searches replayed on the namespace vector index in the background: `ok`, `error`, `dropped` (queue full, or a search was waiting for a scoring slot), `skipped` (over an I/O budget: nothing ran, see `kosha_ivf_shadow_skips_total`), `unsampled` (not picked by `KOSHA_IVF_SHADOW_SAMPLE_RATE`) |
| `kosha_ivf_shadow_skips_total` | counter | `reason` | Shadow samples skipped whole. `index_too_large`: index bytes > `KOSHA_IVF_SHADOW_DISK_BYTES`. `query_budget`: the probe's missing cell files exceed the sample's fetch budget (transient: it warms, and the budget holds any one cell). `share`: the `KOSHA_IVF_SHADOW_IO_SHARE` wait after earlier samples has not passed (by time, not by query: unbiased). `disk`: the files do not fit beside current indexes' and pinned files. `not_local`: exact scoring needs segment vectors that are not whole on local disk |
| `kosha_ivf_shadow_exact_queries_total` | counter | none | Shadow samples whose filter matched fewer documents than the probe would read in bytes (`matched x 4d <= entries x (12 + d) + rescored x 4d`), scored exactly from local vectors instead of probing |
| `kosha_ivf_shadow_warmed_bytes_total` | counter | none | Index bytes fetched after a skipped probe (within both budgets), so later probes of the same cells fit |
| `kosha_ivf_shadow_evicted_bytes_total` | counter | none | Local shadow index bytes deleted to make room. Only unpinned files of superseded index generations |
| `kosha_ivf_shadow_hits_total` | counter | none | Served kNN hits the shadow index probe also returned, **probe samples only**; `/ kosha_ivf_shadow_served_total` = the index's recall vs served |
| `kosha_ivf_shadow_exact_hits_total` | counter | none | Served kNN hits the exact-scored shadow samples also returned (selective filters; ~1 by construction, kept apart from the probe recall) |
| `kosha_ivf_shadow_exact_served_total` | counter | none | Served kNN hits compared by exact-scored shadow samples |
| `kosha_ivf_shadow_served_total` | counter | none | Served kNN hits compared by shadow index probes (probe samples only) |
| `kosha_ivf_shadow_entries_scanned_total` | counter | none | Index entries shadow probes scanned |
| `kosha_ivf_shadow_bytes_scanned_total` | counter | none | Index bytes shadow probes read (i8 entries + f32 rescore) |
| `kosha_ivf_shadow_clusters_probed_total` | counter | none | Fine clusters shadow probes scanned |
| `kosha_ivf_shadow_cells_probed_total` | counter | none | L1 cells shadow probes opened |
| `kosha_ivf_shadow_centroids_scored_total` | counter | none | Centroids shadow probes scored (L1 + fine) |
| `kosha_ivf_shadow_fetched_bytes_total` | counter | none | Index object bytes shadow probes made local |
| `kosha_ivf_shadow_microseconds_total` | counter | none | Wall time of shadow probes, summed |
| `kosha_ivf_served_microseconds_total` | counter | none | Wall time of the shadowed served kNN searches, summed |
| `kosha_ivf_served_vectors_scored_total` | counter | none | Posting entries the shadowed served searches scored |
| `kosha_ivf_uncovered_docs` | gauge | none | Live documents of the last shadowed namespace its index does not cover |
| `kosha_knn_recall_found_total` | counter | none | Exact top-k neighbours the sampled indexed searches also returned. `rate(found) / rate(expected)` is the live recall |
| `kosha_pinned_fallback_total` | counter | none | Searches of a pinned namespace (#808) that a shared-pool query pod served itself because the pinned pool (`KOSHA_PINNED_POOL_URL`) was unreachable |
| `kosha_knn_recall_expected_total` | counter | none | Exact top-k neighbours of the sampled searches |
| `kosha_knn_degraded_segments_total` | counter | none | Segments a kNN search could not search by vector and skipped (the response's `knn_degraded_segments`, summed). Any increase means vector search silently returned fewer candidates |
| `kosha_search_segments_skipped_unhydrated_total` | counter | none | Segments a search skipped below its top-k floor on their term-maxima sidecar without fetching their scoring files from S3 (`KOSHA_TERM_MAXIMA_PLAN`, G5c). 0 with the plan off |
| `kosha_search_scoring_files_not_fetched_total` | counter | none | Whole-file scoring-set GETs (dictionary file, `doc_store.offsets`, filter files) those skipped segments did not need. Ranged dictionary/posting GETs avoided are not counted |
| `kosha_knn_failed_searches_total` | counter | `cause` | kNN searches answered 503 with `reason: knn_segments_unavailable` because segments were lost to errors (#488); each is also counted as `error` in `kosha_search_requests_total`. `segment_error`: a segment's vector postings could not be read when scored (evicted, a dropped span write, a failed ranged fetch); a retry can succeed. `corrupt_index`: at least one failed segment's vector index loaded corrupt, so the request also ran the self-heal (`kosha_knn_self_heals_total`). The ERROR log line of each names the segments |
| `kosha_knn_self_heals_total` | counter | `outcome` | Self-heals of a segment whose vector index loaded corrupt (S3 builds), one per segment per `corrupt_index` 503. `evicted`: its fetched vector index files were evicted and the next search downloads them again. `reopened`: there was no fetched file to evict, so only the reader was reopened. `rate_limited`: it was healed less than 10 minutes ago and is still corrupt, so it is not fetched again yet; a steady rise means the object in S3 is itself corrupt. `in_use`: another search held the segment; a later 503 retries. `failed`: evicting the files failed |

### Writes

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `kosha_index_documents_total` | counter | none | Documents accepted by index and replace requests on this pod (the ingest pod; a query pod forwards writes) |
| `kosha_flush_total` | counter | none | Flush requests that succeeded. The idle-flush timer is not counted |
| `kosha_writer_fenced_total` | counter | none | Namespaces this writer fenced itself from because another writer took its writer lease (`KOSHA_WRITER_LEASE`). Any increase means two writers contended for a namespace; this one now refuses its writes |
| `kosha_write_stage_seconds` | histogram | `stage` | Time index requests (`/documents`, `/index`, bulk) spent in each stage of the write path (#785). `hydrate`: making every segment of the namespace's manifest local before the write; grows with the segment count, and skipped once the namespace's id index is in memory. `lock_wait`: waiting for the namespace's write lock, which other writes to it hold only while they validate their batch and queue its WAL record. `wal_append`: waiting for the WAL group commit that carries the write (an fsync, or an S3 PUT with `KOSHA_WAL_MODE=s3`), including a commit already in flight on its stripe. `id_index`: bringing the namespace's id index up to date before the write takes the lock, for writes that had to (the first write to a namespace, or the first after a compaction or another manifest change replaced segments); after a compaction it reads only the merged segment's ids, fetching just its `footer.json` and `doc_store.offsets` when they are not local. `flush`: a flush the write ran or joined because the buffer crossed `KOSHA_FLUSH_THRESHOLD` or `KOSHA_FLUSH_BYTES`; with background flush workers (`KOSHA_FLUSH_WORKERS`) only when no worker runs or the namespace is already twice past its trigger. `publish`: publishing the manifest afterwards; a write that flushed nothing skips it while another publication of the namespace is running. `total`: the whole write, for writes that succeeded. A slow write shows which stage grew |
| `kosha_wal_group_persist_seconds` | histogram | none | Time to persist one WAL group commit: one S3 PUT with `KOSHA_WAL_MODE=s3`, else a local fsync |
| `kosha_wal_groups_total` | counter | `outcome` | WAL group commits, `ok` or `failed` |
| `kosha_wal_group_records_total` | counter | none | Records in WAL group commits that succeeded. Divided by `kosha_wal_groups_total{outcome="ok"}`, the mean number of writes sharing one PUT |
| `kosha_wal_group_bytes_total` | counter | none | Encoded (compressed) bytes of WAL group commits that succeeded |
| `kosha_flush_pass_seconds` | histogram | none | Time of one namespace flush pass that wrote segments, before publication. Includes the idle-flush timer's and the WAL indexer's passes |
| `kosha_flushed_segments_total` | counter | none | Segments written by flush passes. Its rate against `kosha_flushed_documents_total` is the mean flushed segment size; a high segment rate with small segments is flush sprawl |
| `kosha_flushed_documents_total` | counter | none | Documents written by flush passes |
| `kosha_publish_phase_seconds` | histogram | `phase` | Manifest publications that committed, by phase. `upload_ahead`: uploading the segments the namespace already had before the publication took its lock (most of a publication's upload when it has a backlog). `upload`: uploading, under the lock, the segments written meanwhile and the deletion vectors. `cas`: the control-store compare-and-swap. `total`: all three, the whole publication. Grows with the segment count of the namespace |
| `kosha_manifest_cas_seconds` | histogram | `outcome` | Every manifest compare-and-swap attempt of a publication (ingest, WAL indexer, compaction), the control-store call alone (the transaction; not the wait for the process's control-store mutex, which `kosha_publish_phase_seconds{phase="cas"}` includes), by outcome: `committed`, `conflict` (another writer committed first; rebased and retried, or 409), `fenced` (another writer holds the lease), `error`. Unlike `kosha_publish_phase_seconds{phase="cas"}` it counts the attempts that failed. An attempt longer than the writer-lease renewal interval (`KOSHA_WRITER_LEASE_TTL_MS`/3, 10 s by default) also logs a `WARN: manifest CAS ...` line: with writer leases on, a lease renewal waited for it |
| `kosha_write_request_seconds` | histogram | `kind` | Write requests by kind: `upsert`, `conditional_upsert`, `patch` (`/replace`, a merge upsert, a scripted update; conditional or not), `delete` (by ids, versioned or not), `delete_by_filter`. The whole request as the write path saw it, publication included |
| `kosha_write_lock_wait_seconds` | histogram | `kind` | Time a write request waited for its namespace's write locks: `writes` (including waiting for in-flight writes to apply), `compact`, `mutation`, and the conditional-write lock of conditional writes and deletes by ids. Grows when another request holds them long; compare with `kosha_write_lock_hold_seconds` of the other kinds |
| `kosha_write_lock_hold_seconds` | histogram | `kind` | Time a write request held at least one of those locks. A write that fetches under them holds them for the fetch, and every other write to the namespace waits as long |
| `kosha_write_lock_hold_stage_seconds` | histogram | `kind`, `stage` | perf branch (instr): what that hold was spent on, exclusive per request, summing to `kosha_write_lock_hold_seconds`: `id_lookup` (id index, buffered copies, conditional version lookup), `segment_scan` (segments opened or scanned under the lock: delete candidates, stored byte spans), `wal_append` (WAL record, group commit included), `apply` (state, tombstones, manifest), `publish` (a publication run while a write lock, typically the conditional-write lock, is still held: publication-lock wait, uploads, CAS), `segment_write` (a patch or a colliding upsert writing its documents as a segment of their own), `other` (the rest) |
| `kosha_write_lock_hold_segments_total` | counter | `kind` | perf branch (instr): segments a write request opened or scanned while holding a namespace write lock |
| `kosha_write_fetch_seconds` | histogram | `kind`, `locked` | Time a write request spent fetching from storage (segment files, id files, document records), split by whether it held a namespace write lock at the time. `locked="true"` should stay empty: patches, conditional lookups and deletes by filter fetch before their locks and only check under them. Requests that fetched nothing are not observed |
| `kosha_write_fetch_bytes_total` | counter | `kind`, `locked` | Bytes write requests fetched from storage, by the same split |
| `kosha_write_fetches_under_lock_total` | counter | `kind` | Fetches that moved bytes while the request held a namespace write lock (should stay 0; the rare fallback is a conditional lookup whose stored copy moved three times between its fetch and its lock) |
| `kosha_write_segments_hydrated_total` | counter | `kind` | Segments some of whose bytes write requests fetched |
| `kosha_write_resolve_retries_total` | counter | `kind` | Times a write request let go of its locks because a flush, compaction or rebase moved what it had fetched, fetched the new copy, and resolved again. A patch gives up after 4 attempts with a retryable 409 `segment_retired`; a delete by filter after 3 |
| `kosha_segments` | gauge | none | Live segments over every namespace this pod holds a manifest for, at scrape time |
| `kosha_namespace_segments_max` | gauge | none | Live segments of this pod's namespace with the most. A steady climb during a load means compaction is not keeping up |
| `kosha_compaction_memory_admissions_total` | counter | `outcome` | Compaction merge groups admitted by the memory ledger (`KOSHA_COMPACTION_MEMORY_BUDGET_BYTES`). `immediate`: fitted at once. `waited`: queued (first come, first served) until running groups released memory. `trimmed`: larger than the whole budget, cut to its first inputs that fit. `alone`: not even two inputs fit, so its two first inputs ran with no other group (a `WARN: compaction: memory admission` line names the estimate and budget) |
| `kosha_compaction_memory_wait_seconds_total` | counter | none | Time merge groups spent queued for compaction memory |
| `kosha_compaction_memory_waiters` | gauge | none | Merge groups queued for compaction memory now |
| `kosha_compaction_memory_reserved_bytes` | gauge | none | Estimated peak bytes reserved by the merge groups running now |
| `kosha_compaction_memory_budget_bytes` | gauge | none | Bytes running merge groups could reserve together at the last admission: the explicit budget, or the cgroup limit minus 1/10 headroom minus the memory in use outside running groups (resident anonymous less jemalloc's unused resident pages). 0 when admission is off |
| `kosha_flush_queue_depth` | gauge | none | Namespaces whose write buffer filled and that wait for a background flush worker (`KOSHA_FLUSH_WORKERS`), including namespaces a worker put back because another thread was publishing them. Persistently above zero means the workers are behind; a namespace buffering twice its flush trigger is then flushed by the writing request itself |
| `kosha_publication_lag_seconds_max` | gauge | none | Age of the oldest change this writer acknowledged but has not published yet, over its namespaces, at scrape time; 0 when every namespace is caught up. Writes to a namespace past `KOSHA_MAX_PUBLICATION_LAG_MS` get a retryable 429. A steady climb means publication (S3 upload or the control-store commit) is slower than the write rate |

### Tenant limits

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `kosha_tenant_rejections_total` | counter | `reason` | Requests refused by a per-tenant limit or quota (#341): rates with 429, quotas with 403, the tenant body cap with 413 (#350). `reason`: `tenant_qps_exceeded`, `tenant_concurrency_exceeded`, `tenant_write_rate_exceeded`, `namespace_quota_exceeded`, `doc_quota_exceeded`, `storage_quota_exceeded`, `vector_dims_exceeded`, `body_too_large` or `tenant_queue_full`, the same code as the response body's `reason`. A search refused by a tenant limit never reaches the scoring queue, so it is not counted in `kosha_search_requests_total`. `tenant_queue_full` is a search the scoring queue shed because its tenant already had `KOSHA_SEARCH_QUEUE_DEPTH_PER_TENANT` searches waiting; it is also counted in `kosha_search_queue_rejections_total` and as `rejected` in `kosha_search_requests_total`. Every other reason stays at zero without a limits file or billing plan limits |
| `kosha_legacy_requests_total` | counter | `route` | Requests served on a deprecated unversioned route (`/index`, `/search`, ...; #350). Watch it reach zero before turning `KOSHA_LEGACY_ROUTES` off; see docs/api/versioning.md |

### Caches and hydration

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `kosha_object_cache_live_bytes` | gauge | none | Estimated charged bytes in the [shared object pool](object-cache.md), including leases held after reader retirement. Overlaps the postings gauges. Zero when disabled. |
| `kosha_object_cache_bypasses_total` | counter | none | Optional fills skipped at publication because of the configured limits, contention or lack of ledger headroom. Excludes ordinary first touches. |
| `kosha_cache_bytes` | gauge | `cache` (`tenant`) | `nvme`: bytes in the local read-through file cache (`KOSHA_DATA_DIR`). `segment`: approximate bytes of parsed segments held in memory (the `KOSHA_SEGMENT_CACHE_MAX_BYTES` ledger). `result`: bytes of cached `POST /search` responses (`KOSHA_RESULT_CACHE_MAX_BYTES`). `postings`: bytes of decoded text postings held in memory, summed over segments (`KOSHA_POSTINGS_CACHE_MAX_BYTES` per segment). `vector_postings`: bytes in the process-wide decoded vector postings cache (`KOSHA_VECTOR_POSTINGS_CACHE_MAX_BYTES`). Not reported for `corpus_stats` and `ceiling`, which are bounded by entry count, or for `posting_blob_presence` |
| `kosha_cache_evictions_total` | counter | `cache` (`tenant`) | `nvme`: evictions from the local file cache, one per file or directory (such as a segment) removed, whether by the `KOSHA_CACHE_MAX_BYTES` limit or by an explicit eviction. A span directory dropped because a promotion landed its whole file is not counted: nothing became less local. `segment`, `result`, `postings`, `vector_postings`: entries evicted to stay within the cache's budget. `corpus_stats`, `ceiling`: manifest versions evicted to stay within the cache's entry bound (a version replaced by a newer one of the same namespace is not counted). Not reported for `posting_blob_presence`, whose one entry per namespace is replaced, never evicted, when the manifest version or eviction generation moves |
| `kosha_cache_hits_total` | counter | `cache` (`tenant`) | Lookups that found their entry (#342). `nvme`: a search's segment whose scoring files were already local, counted per segment checked by a hydration pass and, for a warm search served from the cached hydration verdict, per manifest segment. `segment`: a parsed segment found in memory. `result`: a search answered from the result cache. `corpus_stats`: a search whose namespace corpus statistics (BM25 totals) were cached for its manifest version. `ceiling`: the same for per-segment score ceilings. `postings`, `vector_postings`: a decoded text or vector posting found in memory (#197). `posting_blob_presence`: a segment whose posting shards (or terms, for ranged reads) a search needs were all already confirmed local for this manifest version, so no stat or term-table read was needed; counted per segment per lookup, and stays at zero without S3 |
| `kosha_cache_misses_total` | counter | `cache` (`tenant`) | Lookups that did not (#342). `nvme`: a search's segment that had to be hydrated. `segment`: a segment opened and parsed. `result`: a cacheable search that ran. `corpus_stats`, `ceiling`: the manifest version's entry had to be built. `postings`, `vector_postings`: a posting that had to be read and decoded. `posting_blob_presence`: a segment whose posting shards had to be checked on disk or fetched. A falling hit ratio after warmup means evictions or failed span writes keep invalidating the cache |
| `kosha_hydrations_total` | counter | `source` | Segment files a hydration needed, by where they came from. `s3`: fetched from the object store. `peer`: streamed from the replica holding the hydration lease. `local`: already in the local cache when the fetch ran. Ranged span reads of doc stores and postings are not counted. Stays at zero without S3 |
| `kosha_deletion_vectors_loaded_total` | counter | `source` | Deletion bitmaps resolved while loading a namespace's deletes after boot (its first use, a refresh, a publish rebase, a branch), by where they came from (#858). `snapshot`: from the namespace's deletion snapshot. `object`: read from the bitmap's own object. A steadily rising `object` count on a large namespace means its manifests carry no snapshot or an unreadable one |
| `kosha_namespace_loads_total` | counter | | Namespaces whose deletes were loaded after boot: the first use of one boot restored unloaded, or a namespace this process did not hold yet (#858) |
| `kosha_hydration_lease_outcome_total` | counter | `outcome` | Cross-replica hydration lease claims (S3 and Postgres builds with `POD_IP` set). `won`: this replica fetches the file. `streamed_from_peer`: another replica held the lease and served the bytes. `timeout`: the holder did not serve the bytes within the peer-fetch budget (or the fetch failed), and the file was fetched from S3 instead |
| `kosha_segment_checksum_failures_total` | counter | none | Hydrated segment files that failed their `_COMMIT` size or CRC check, refetch failures included. The same number as `segment_checksum_failures` in `GET /v1/stats` |
| `kosha_span_writes_total` | counter | `outcome` | Fetched byte ranges (kNN postings, term postings, page documents, sidecar headers) by what became of their write into the span cache. `written`: written by the background span writer. `dropped`: the queue was full at admission. A live hold that overflows again may later count as written. `inline`: queue and held cap (1 GiB) both full; written on the fetching thread (a scoring thread for kNN), which brings back the disk stall this writer removes. Expected 0 at target load: **alert on any increase**, it means the cache disk is far behind the fetch rate. `failed`: a write that did not complete (it invalidates the posting presence cache). The same numbers as `span_writes` in `GET /v1/stats` |
| `kosha_span_writes_dropped_bytes_total` | counter | none | Bytes of the `dropped` span writes above |
| `kosha_span_write_queue_bytes` | gauge | none | Span bytes queued for the background writer (default 512 MiB, plus never-dropped header spans) |
| `kosha_span_held_bytes` | gauge | none | Bytes under request holds (default limit 1 GiB). A requeued hold also counts against the write queue until the write completes |

In the `span_writes` section of the stats response, `repeat_drop_bytes` counts
bytes held after another overflow of the same file range. The
`repeat_drop_bytes_by_file` breakdown separates vector postings, full-precision
vectors, document pages and other files. `repeat_requeued_bytes` counts bytes
that subsequently obtained queue space. A requeue can still fail or find the
file already present. Use actual object-store reads to measure savings.

### Process memory

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `kosha_process_resident_bytes` | gauge | none | Resident set size of the server process (`VmRSS`). Linux only; 0 elsewhere |
| `kosha_process_resident_anon_bytes` | gauge | none | Its anonymous part (`RssAnon`): heap and thread stacks, without file mappings or the page cache. Linux only; 0 elsewhere |
| `kosha_doc_ids_mapped_bytes` | gauge | none | Bytes of `doc_store.offsets` mapped by open readers with `KOSHA_DOC_IDS_MMAP=1`: page cache, not heap, so they show in `kosha_process_resident_bytes` (file-backed) but not in `_anon_bytes` or `kosha_allocator_bytes`. 0 with the flag off |
| `kosha_doc_ids_evicted_mapped_bytes` | gauge | none | Of those, bytes the disk cache removed while still mapped: the unlinked files keep their disk blocks until the readers drop, and the disk cache counts them against its budget until then |
| `kosha_allocator_bytes` | gauge | `state` | The heap allocator (jemalloc, #785). `allocated`: bytes in live allocations. `active`: bytes in the pages that hold them. `resident`: the allocator's memory in RAM, including freed pages not yet returned to the OS. `retained`: returned to the OS but still mapped (virtual only) |

`resident` well above `allocated` for minutes is memory the allocator has not returned yet;
freed pages go back on a decay timer (10 s by default, tunable with
`_RJEM_MALLOC_CONF=dirty_decay_ms:...,muzzy_decay_ms:...`). `allocated` growing with no
matching workload is a leak in the server. `kosha_process_resident_anon_bytes` far above the
allocator's `resident` is memory outside the heap allocator.

Values that already exist elsewhere in the server (cache bytes, NVMe evictions, checksum
failures, queue depth) are read when Prometheus scrapes, not counted twice.

The purge of deleted namespaces (`KOSHA_DELETION_PURGE_INTERVAL_MS`, #347) adds no family to
`/metrics`. A segment directory it removes counts in `kosha_cache_evictions_total{cache="nvme"}`
like any other explicit eviction. Its own counters are per pod, in the `deletion_purge` block of
`GET /v1/stats`:

| Field | Meaning |
| --- | --- |
| `enabled`, `interval_ms` | Whether the purge runs on this pod, and how often |
| `caught_up` | Whether a pass since boot has read the deletion records to the end |
| `last_pass_at_ms`, `watermark_ms` | When the last pass started (Unix ms, this pod's clock), and the newest `requested_at_ms` among the records handled |
| `pending_sweeps` | Subjects waiting for another sweep: the repeat sweep after a deletion, or one that left something behind or failed |
| `last_error` | The first error of the last pass, `null` when it had none |
| `kosha_deletion_purge_passes_total` | Passes run |
| `kosha_deletion_purge_records_total` | Deletion records handled for the first time |
| `kosha_deletion_purge_sweeps_total` | Sweeps of one namespace or tenant, first and repeat sweeps together |
| `kosha_deletion_purge_segment_dirs_removed_total`, `kosha_deletion_purge_bytes_removed_total` | Segment directories removed from the local disk, and their bytes |
| `kosha_deletion_purge_parsed_segments_dropped_total` | Parsed segments dropped from memory |
| `kosha_deletion_purge_deferred_total` | Directories or namespaces a sweep left for a later one (written to within the last 5 s, pinned, being fetched, or held by a writer's unpublished state) |
| `kosha_deletion_purge_errors_total` | Passes or sweeps that failed (control store unreadable, a file that could not be removed) |
| `kosha_deletion_resume_attempts_total`, `kosha_deletion_resume_completed_total` | Automatic retries of pending namespace, branch and tenant records on a writer pod (`KOSHA_DELETION_RESUME_INTERVAL_MS`), and how many finished the storage reclaim |
| `kosha_deletion_resume_fenced_total` | Automatic retries skipped because the namespace's writer lease could not be taken (another writer pod holds it, or the lease store could not be reached) |
| `pod_id`, `require_acks` | This pod's id in the pod registry, and whether deletions it records wait for acknowledgements (`KOSHA_DELETION_REQUIRE_ACKS`) |
| `kosha_deletion_acks_written_total` | Acknowledgements this pod wrote (one per record with `acks_required`, after a clean sweep of its subject) |
| `kosha_deletion_records_finalized_total` | Records this pod saw complete once their acknowledgements were in |
| `kosha_deletion_heartbeat_errors_total` | Pod-registry heartbeats that failed (control store unreachable); a pod that cannot heartbeat stops being waited for after `KOSHA_POD_LIVENESS_MS` |

Namespace exports (`KOSHA_EXPORTS`, #347) add no family to `/metrics` either. Their per-pod
counters are in the `exports` block of `GET /v1/stats`:

| Field | Meaning |
| --- | --- |
| `enabled`, `running` | Whether exports are served, and how many this pod is writing now (at most 2) |
| `kosha_exports_started_total` | Exports started on this pod (`POST .../exports`) |
| `kosha_exports_completed_total`, `kosha_exports_failed_total` | Exports this pod finished, and those that failed (their objects are deleted) |
| `kosha_exports_expired_total` | Completed exports the sweep expired (objects deleted) after `KOSHA_EXPORT_TTL_SECS` |
| `kosha_exports_deleted_total` | Exports deleted by their owner or with their namespace or tenant |

Each cache keeps these figures per tenant (#342): the tenant is the first component of the
`<tenant>/<name>` namespace id, and bare namespace ids from before tenants existed count as
one shared `_legacy` tenant. Without tenant labels each `kosha_cache_*` family has one series
per cache, summed over tenants; with `KOSHA_METRICS_TENANT_LABELS=on` it has one series per
cache and tenant instead (see [Tenant labels](#tenant-labels)). The labelled NVMe evictions add
up to the unlabelled count. The `postings` and `vector_postings` caches are shared across
tenants, so their series carry only the `cache` label in both modes.

### Usage metering

Present only on a pod with `KOSHA_USAGE_METERING=on` (#348). Each pod reports its own pipeline:
the events it produced, its spool, and its deliveries to the usage store. The same counters (since
process start) are in `pipeline` of `GET /v1/admin/usage`.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `kosha_usage_events_emitted_total` | counter | none | Usage events this pod produced: searches, writes, deletes and snapshots. Spooled plus dropped |
| `kosha_usage_events_spooled_total` | counter | none | Events appended to the local spool |
| `kosha_usage_events_delivered_total` | counter | none | Events the usage store accepted (flushed). A file resent after a crash counts again here, not in the store |
| `kosha_usage_events_dropped_total` | counter | none | Events dropped because the spool was at `KOSHA_USAGE_SPOOL_MAX_BYTES` or unwritable. **Alert on any increase**: those events are lost for billing |
| `kosha_usage_spool_malformed_lines_total` | counter | none | Spool lines that did not parse when delivered (a write cut short by a crash) |
| `kosha_usage_sink_errors_total` | counter | none | Flushes that failed (usage store unreachable, spool file error). Events stay spooled and are retried every `KOSHA_USAGE_FLUSH_MS` |
| `kosha_usage_spool_bytes` | gauge | none | Bytes of events waiting in the spool. Growing steadily means delivery is failing |
| `kosha_usage_last_delivery_timestamp_seconds` | gauge | none | Unix time of the last flush that delivered the whole spool; 0 before the first |
| `kosha_usage_snapshot_runs_total` | counter | none | Runs of the snapshot tick (`KOSHA_USAGE_SNAPSHOT_TICK_MS`, writer pods only) |
| `kosha_usage_snapshots_total` | counter | `meter` | Hourly namespace snapshots emitted, `stored_bytes` or `vector_dimensions` |
| `kosha_usage_snapshot_failures_total` | counter | none | Namespace snapshots a tick could not take (object listing or segment footer read failed); retried next tick |
| `kosha_usage_footer_reads_total` | counter | none | Segment footers read for the `vector_dimensions` meter. Each segment's footer is read once; a rate that keeps up with the snapshot rate means the cache is not working |

### Billing

Present only on a pod with `KOSHA_BILLING=on` (#349).

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `kosha_billing_webhook_events_total` | counter | `outcome` | Stripe webhook deliveries. `processed`: applied (including events billing ignores). `duplicate`: an event id processed before. `bad_signature`: refused with 400 (missing, stale or wrong `Stripe-Signature`; a steady rate means a wrong `KOSHA_STRIPE_WEBHOOK_SECRET`). `invalid`: signed but not an event. `failed`: a store or provider error, answered 503 so Stripe delivers it again |
| `kosha_billing_scheduler_runs_total` | counter | `result` | Scheduler ticks (`KOSHA_BILLING_SCHEDULER=on`). `ok`, `failed` (a step reported an error; see the log), `not_leader` (another pod holds the lease) |
| `kosha_billing_scheduler_last_run_timestamp_seconds` | gauge | none | Unix time of the last tick this pod ran as the leader; 0 if none. Across pods, alert when the maximum is older than a few intervals |
| `kosha_billing_notices_total` | counter | `outcome` | Dunning notices: `sent`, or `failed` (offered again on the next pass) |
| `kosha_billing_payment_retries_total` | counter | none | Payments retried by dunning |
| `kosha_billing_payments_collected_total` | counter | none | Invoices a dunning retry collected |
| `kosha_billing_catalog_reloads_total` | counter | `outcome` | Plan catalog reloads: `applied`, or `rejected` (invalid, or drops a plan an account is on; the old catalog stays) |
| `kosha_billing_refresh_failures_total` | counter | none | Standings refreshes that failed; the pod enforces its previous standings |

### S3 requests

Present on builds with the **s3** feature. One SDK interceptor on the S3 client counts every
request Kosha sends: segment uploads and reads, the object-store WAL, exports, segment GC and
namespace migration all share that client. Only series that have counted something are
emitted. Labels:

- `op`: the S3 API call. `put` (PutObject), `get` (GetObject), `head` (HeadObject), `list`
  (ListObjectsV2, ListObjectVersions), `delete` (DeleteObject), `delete_batch` (DeleteObjects,
  up to 1,000 keys each), `copy` (CopyObject), `multipart_create`, `multipart_upload_part`,
  `multipart_upload_part_copy`, `multipart_complete`, `multipart_abort`, `multipart_list`
  (ListMultipartUploads), `other`.
- `component`: what the object is, from its key. `segment` (files under
  `{tenant}/{namespace}/{segment}/`, and listings of a namespace), `wal` (`_wal/`), `manifest`
  (a segment's `_COMMIT` marker: the per-segment object manifest listing every file with its
  size and CRC; the namespace manifest itself lives in the control store, not S3), `export`
  (`_exports/`), `deletion` (deletion vectors, `deletes-*.roaring`), `other` (the warm set,
  startup probes, bucket-wide listings, and `delete_batch`, whose keys travel in the body).
- `outcome`: `ok` (2xx/3xx). `transient`: throttled (429 or a throttling code such as `503
  SlowDown`), a 5xx, a request timeout, or no answer at all (connection reset or timed out;
  the request may have reached S3) — the classes the SDK retries. `permanent`: any other 4xx,
  including the expected ones (a 404 from an existence check, a 412 from a conditional put that
  lost). `cancelled`: sent, then abandoned because the caller's deadline passed (the WAL's
  `KOSHA_WAL_S3_TIMEOUT_MS`, a search deadline); S3 may still have served and billed it.
- `role`: this process's `KOSHA_ROLE`. There is no namespace or tenant label.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `kosha_s3_requests_total` | counter | `op`, `component`, `outcome`, `role` | Requests sent, **one per SDK attempt**: a put the SDK retried after a `503 SlowDown` is two requests. S3 bills each attempt, so this is the series to cost. An attempt that never left the process (a credential or signing failure) is not counted |
| `kosha_s3_operations_total` | counter | `op`, `component`, `outcome`, `role` | Logical calls, one per SDK operation, with the outcome after the SDK's retries. `requests - operations` is the retry count |
| `kosha_s3_bytes_total` | counter | `op` (`put`, `get`), `component`, `role` | Payload bytes. `put`: the request body of every transmitted PutObject and UploadPart attempt (retries included). `get`: the `content-length` of every 2xx GetObject answer (a ranged read counts its range), whether or not the caller read the whole body |

S3 list prices (S3 Standard, us-east-1, at the time of writing — verify against the AWS
pricing page for your region and storage class): PUT, COPY, POST and LIST requests $0.005 per
1,000; GET and all other requests (HEAD included) $0.0004 per 1,000; DELETE and CANCEL requests
are free (`delete_batch` is DeleteObjects, sent as a POST: check how your bill classes it). In `op` terms: `put`, `copy`, `list`, `multipart_create`, `multipart_upload_part`,
`multipart_upload_part_copy`, `multipart_complete` and `multipart_list` are the
$0.005 class; `get`, `head` and `other` are the $0.0004 class; `delete`, `delete_batch` and
`multipart_abort` are free. Request cost per hour over every pod:

    3600 * (
        sum(rate(kosha_s3_requests_total{op=~"put|copy|list|multipart_create|multipart_upload_part|multipart_upload_part_copy|multipart_complete|multipart_list"}[5m])) * 0.005
      + sum(rate(kosha_s3_requests_total{op=~"get|head|other"}[5m])) * 0.0004
    ) / 1000

Add `by (role)` or `by (component)` to both sums to split it. PUTs per flushed segment, as a
benchmark reads them: `increase(kosha_s3_requests_total{op="put",component=~"segment|manifest"}[1h])`
divided by the segments flushed in the hour. Retry rate:
`sum(rate(kosha_s3_requests_total[5m])) - sum(rate(kosha_s3_operations_total[5m]))`.

Cost of counting: per attempt (never per cache hit), one typed lookup in the SDK's config bag,
a scan of the request path without allocating, one small state entry in the config bag, and a
few relaxed atomic adds. Against an S3 round trip of milliseconds it is noise.

### Postgres connections

Present once the process has opened a Postgres store (`DATABASE_URL`, **postgres** build). Read
from the pools at scrape time (`kosha_control::pg_pool`).

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `kosha_postgres_connections` | gauge | `pool`, `state` | Open connections of this process. `pool`: `general` (every store), `leases` (reserved for writer leases; opened only by writer roles) or `hydration` (reserved for hydration leases; opened only by query pods). `state`: `in_use` (lent to a query or transaction) or `idle`. Summed over pods, this is Kosha's share of the server's `max_connections` |
| `kosha_postgres_connections_max` | gauge | `pool` | Most connections each pool may open: `KOSHA_PG_MAX_CONNECTIONS` for `general`, 2 each for `leases` and `hydration`. `in_use` pinned at the maximum means queries are queueing for a connection |

## Namespace labels

`KOSHA_METRICS_NAMESPACE_LABELS=on` adds a `namespace` label to
`kosha_search_requests_total`, and exports `kosha_namespace_segments` (gauge, live segments
of each namespace this pod holds a manifest for, #785) and
`kosha_namespace_publication_lag_seconds` (gauge, age of the oldest change of each namespace
this writer acknowledged but has not published; 0 when caught up). No other metric gets the label. The
label value is the internal, tenant-qualified namespace name (`tenant/namespace`).

The trade-off:

- **Cardinality.** Each namespace adds one series per search outcome and one per labelled gauge. Fine for tens of namespaces; for
  thousands it inflates Prometheus memory and query cost.
- **Cross-tenant leakage.** Everyone who can read `/metrics` sees every tenant's namespace
  names and request rates. Pair it with `KOSHA_METRICS_AUTH=admin` if scrapers are not
  trusted with that.
- **Cost.** Without the label, recording a search is a few atomic adds. With it, each search
  also takes a shared read lock to find its series (and a write lock the first time a
  namespace is seen).

Per-namespace dashboards are tracked separately (#214).

## Tenant labels

`KOSHA_METRICS_TENANT_LABELS=on` adds a `tenant` label to `kosha_legacy_requests_total` and `kosha_tenant_rejections_total`
and to the `kosha_cache_bytes`, `kosha_cache_hits_total`, `kosha_cache_misses_total` and
`kosha_cache_evictions_total` families, and to no other metric. The same trade-off as
namespace labels applies: one series per tenant and reason (or cache), every scraper sees
tenant ids, and recording a rejection takes the family's lock to find its series. Rejections
are rare next to searches, so the cost is off the hot path; the cache figures are kept by the
caches regardless and only read per scrape.

## Whole-segment retention (#708)

| Metric | Type | Description |
| --- | --- | --- |
| `kosha_retention_segments_expired_total` | counter | Segments dropped from manifests by whole-segment retention policies |
| `kosha_retention_bytes_expired_total` | counter | Approximate segment bytes expired by whole-segment retention policies |
| `kosha_retention_oldest_retained_timestamp_seconds` | gauge | Oldest retained segment timestamp (epoch seconds) across namespaces with a retention policy |

## Filtered-search segments (G3 learned-key evidence)

| Metric | Type | Description |
| --- | --- | --- |
| `kosha_search_filtered_segments_opened_total` | counter | Segments opened by searches with a filter |
| `kosha_search_filtered_segments_wasted_total` | counter | Segments opened by searches with a filter where the filter matched no live document |
| `kosha_search_filtered_segments_pruned_total` | counter | Segments ruled out before opening by manifest bounds or footer stats, in searches with a filter |
| `kosha_layout_keys_applied_total` | counter | Learned clustering keys this pod applied (only with `KOSHA_LAYOUT_COMPACTION` on, as every `kosha_layout_*` family) |
| `kosha_layout_rewrite_bytes_total` | counter | Legacy segment bytes rewritten into the current layout epoch |
| `kosha_layout_evaluations_total{outcome}` | counter | Learned-key evaluations by outcome (`apply`, `keep`, `no_evidence`, `no_margin`, `pending`, `dwell`, `debt`, `no_cost`, `no_payback`, `override`) |
| `kosha_layout_compaction_jobs_total{kind}` | counter | Layout compaction groups by kind (`plain`, `move`, `merge`, `rewrite`; with `KOSHA_LAYOUT_COMPACTION=bulk`: `tier`, `bulk`, `runs-merge`, `move`, `purge`, `rewrite`) |
| `kosha_layout_compaction_written_bytes_total{kind}` | counter | Bytes those groups wrote; over flushed bytes, the measured write amplification |
| `kosha_layout_bulk_flushed_bytes_total` | counter | `KOSHA_LAYOUT_COMPACTION=bulk` only, on the pod running compaction: flush bytes seen arriving in bulk-mode namespaces, each flush counted once when first seen (the write-amplification denominator; flushes merged away before a scheduler tick saw them are missed) |
| `kosha_layout_bulk_write_amplification` | gauge | (`kosha_layout_bulk_flushed_bytes_total` + every `kosha_layout_compaction_written_bytes_total`) / flushed bytes, since the pod started |
| `kosha_layout_bulk_unsorted_bytes{namespace}` | gauge | Level-0 (unsorted) bytes of a bulk-mode namespace at the last scheduler tick |
| `kosha_layout_bulk_range_unsorted_bytes_max{namespace}` | gauge | Unsorted bytes of its largest key range (level-0 overlap component): what the size trigger compares with `KOSHA_LAYOUT_BULK_SIZE_BYTES` |
| `kosha_layout_bulk_ranges{namespace}` | gauge | Key ranges (level-0 overlap components) waiting to be sorted |
| `kosha_layout_bulk_generations{namespace}` | gauge | Sorted generations (levels >= 1): segments a key point filter opens at rest |
| `kosha_layout_bulk_segments{namespace,level}` | gauge | Segments per level (`0` = unsorted runs). Namespaces not seen for an hour are dropped |
| `kosha_layout_evidence_flushed_rows_total` | counter | Learner evidence rows this pod flushed to the control store (additive upserts) |
| `kosha_layout_evidence_flush_failures_total` | counter | Evidence flushes that failed (deltas kept for the next flush) |
| `kosha_layout_evidence_dropped_observations_total` | counter | Searches not recorded because the pod's pending map was full (more than 10,000 namespaces within one flush interval) |
| `kosha_layout_evidence_dropped_rows_total` | counter | Evidence rows the store can never take (name bounds, a value the database refuses), dropped instead of failing the flush |

Per-field, per-namespace counts of the same (plus queries and documents matched / total)
are kept in memory on each query pod (`kosha_query::filter_field_stats`, at most 10,000
namespaces × 64 fields) as the evidence a learned clustering key is chosen from; they carry
no Prometheus label.

## Test-branch instrumentation (`perf/latency-instrumentation` only)

Registered by `instr_metrics::InstrCollector`; not on main. No labels beyond the fixed sets shown.

| Metric | Type | Description |
| --- | --- | --- |
| `kosha_compaction_rebase_aborts_total{reason}` | counter | Publishes that gave up rebasing: `remote_delete_in_compacted_segment`, `compacted_both_sides`, `retarget_failed`, `remote_older`, `attempts_exhausted`, `remote_manifest_missing` |
| `kosha_compaction_rebase_carries_total` | counter | Rebases that carried remote deletes on locally compacted segments onto merge outputs (rc3) |
| `kosha_compaction_rebase_carried_deletes_total` | counter | Remote deletes carried that way |
| `kosha_search_hydration_sheds_total{reason}` | counter | Hydration-shed 429s: `search_hydration_limit` (retryable) / `query_exceeds_hydration_ceiling` (not) (RC7) |
| `kosha_shed_namespace_registrations_total{outcome}` | counter | Shed searches offered as warm demand: `registered` / `deduped` (RC7) |
| `kosha_doc_sidecar_refetches_total` | counter | Hydration passes that re-fetched a `doc_store.offsets` a cached reader lost to eviction (OS2) |
| `kosha_doc_sidecar_refetched_segments_total` / `_refetched_bytes_total` | counter | Segments / bytes those passes re-fetched |
| `kosha_doc_span_read_failures_total` | counter | Failed record-span reads of a sidecar (OS2) |
| `kosha_segment_opens_total` | counter | Cold parsed-segment opens charged to the memory ledger |
| `kosha_segment_open_charged_bytes_total{component}` | counter | Bytes `approx_segment_bytes` charged at open: `footer`, `inverted`, `tier_metadata`, `doc_store`, `filters`, `vectors` |
| `kosha_query_ledger_live_bytes` | gauge | Ledger live bytes at scrape |
| `kosha_query_ledger_reserved_bytes` | gauge | Ledger reserved bytes at scrape (compare with `kosha_process_resident_anon_bytes`) |
| `kosha_query_ledger_active_searches` | gauge | Searches holding an admission permit |
| `kosha_query_ledger_max_bytes` | gauge | Ledger watermark |
| `kosha_query_ledger_lone_admits_total` | counter | Anti-starvation admits (alone, after eviction) |
| `kosha_query_ledger_lone_admits_over_watermark_total` | counter | Lone admits that did not fit under the watermark |
| `kosha_query_ledger_lone_admit_bytes_total` | counter | Sum of lone-admit estimates |
| `kosha_query_segment_lazy_loads_total{file}` | counter | `inverted` / `doc_store` loaded on a cache hit after being skipped at open |
| `kosha_query_segment_lazy_load_charged_bytes_total` | counter | Bytes those cache-hit lazy loads added to the ledger (RC4 recharge) |
| `kosha_query_segment_vector_upgrades_total` | counter | kNN opens that enabled vectors on a cached lexical reader instead of reopening (OS1) |
| `kosha_query_segment_vector_upgrade_bytes_total` | counter | Vector bytes those upgrades charged |
| `kosha_query_ledger_lone_admits_unpinned_total` | counter | Over-watermark lone admits that pinned nothing (RC4) |
| `kosha_query_ledger_lone_admits_unpinned_readers_total` | counter | Cached readers those admits left evictable |
| `kosha_query_ledger_repins_total` | counter | Searches admitted after a wait that re-pinned their readers (RC4) |
| `kosha_query_ledger_repin_rereserved_bytes_total` | counter | Bytes of readers evicted during the wait that were re-reserved |
| `kosha_query_ledger_repin_timeouts_total` | counter | Re-reserves that hit the deadline (bytes then live, unreserved) |
| `kosha_strong_read_publication_outcomes_total{outcome}` | counter | `immediate`, `caught_up`, `gave_up_writer_ahead`, `gave_up_writer_behind`, `gave_up_other`, `error` |
| `kosha_strong_read_publication_wait_seconds` | histogram | Time a strong read spent resolving its view |

Log lines (all prefixed `instr: event=`): `rebase_abort`, `rebase_refused`, `ledger_lone_admit`
(over-watermark only), `segment_open_state` (every `KOSHA_INSTR_OPEN_STATE_LOG_SECS`, default 60,
0 = off; top 5 namespaces by resident segment-cache bytes), `gc_run`, `gc_http`,
`strong_read_gave_up` (inside the throttled consistency_fallback WARN).

## Staging observability (`instr_obs`, `perf/latency-instrumentation` only)

Registered by `instr_obs::ObsCollector`; not on main. Every label has a fixed value set, except
`namespace`, which appears only on the three `kosha_instr_namespace_*` gauges and only for
namespaces under `KOSHA_INSTR_NAMESPACE_PREFIX` (at most `KOSHA_INSTR_NAMESPACE_MAX`, default 20).
No metric has a per-segment label.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `kosha_instr_memory_peak_bytes` | gauge | `what` | Highest value sampled (every `KOSHA_INSTR_PEAK_SAMPLE_MS`, default 250 ms) since the previous scrape. `what`: `process_resident`, `process_resident_anon`, `allocator_allocated`, `allocator_resident`, `ledger_live`, `ledger_reserved`, `ledger_live_plus_reserved`, `segment_cache`, `ledger_pinned_uncached` (ledger live minus segment cache: readers held only by running searches), `compaction_reserved`. Each scrape starts a new window, so with two scrapers each sees part of the peaks |
| `kosha_instr_memory_high_water_bytes` | gauge | `what` | The same, since the process started |
| `kosha_instr_memory_peak_samples_total` | counter | none | Samples taken |
| `kosha_instr_segment_cache_entries` | gauge | none | Parsed segments in the segment cache |
| `kosha_instr_segment_cache_policy_info` | gauge | `policy` | `lru` or `wtinylfu` (value 1) |
| `kosha_instr_segment_cache_admissions_total` | counter | `outcome` | W-TinyLFU window candidates `admitted` / `rejected` (0 under LRU) |
| `kosha_instr_segment_cache_rejected_in_use` / `kosha_instr_segment_cache_rejected_in_use_bytes` | gauge | none | Rejected candidates still read by a search, kept outside the budget, and their bytes |
| `kosha_instr_filter_set_cache_lookups_total` | counter | `result` | Per-segment filter-set cache (`TrackedSegment::filter_sets`, ids/terms `DocSet` per clause): `hit` / `miss` |
| `kosha_instr_filter_set_cache_inserted_bytes_total` | counter | none | Bytes inserted (bit words + key; ~1.5 MB per entry at 12.4M docs) |
| `kosha_instr_filter_set_cache_clears_total` | counter | none | Whole-map clears at the 64-entry cap |
| `kosha_instr_filter_set_cache_evicted_entries_total` / `kosha_instr_filter_set_cache_evicted_bytes_total` | counter | none | Entries and bytes those clears dropped |
| `kosha_instr_filter_set_cache_bytes` / `kosha_instr_filter_set_cache_entries` | gauge | none | Held by open readers now (not charged to the memory ledger) |
| `kosha_instr_term_maxima_cache_lookups_total` | counter | `result` | Term-maxima sidecar cache: `hit`, `miss` (read from local disk), `absent` (no usable local sidecar) |
| `kosha_instr_term_maxima_cache_evictions_total` / `kosha_instr_term_maxima_cache_evicted_bytes_total` | counter | none | Evictions to stay within `KOSHA_TERM_MAXIMA_CACHE_BYTES` |
| `kosha_instr_term_maxima_cache_rejected_too_large_total` | counter | none | Sidecars larger than the budget, not cached |
| `kosha_instr_term_maxima_cache_bytes` / `kosha_instr_term_maxima_cache_entries` / `kosha_instr_term_maxima_cache_max_bytes` | gauge | none | Held now, and the budget |
| `kosha_instr_warm_segments_total` | counter | `outcome` | Segment-cache warm-up: `opened`, `already_cached`, `incomplete`, `failed`, `backed_off` |
| `kosha_instr_warm_segment_bytes_total` | counter | none | Bytes charged by warm-up opens |
| `kosha_instr_warm_passes_total` | counter | none | File warm-up passes (boot, re-warm) |
| `kosha_instr_warm_items_total` / `kosha_instr_warm_item_bytes_total` | counter | `outcome` | Planned items `warmed` (in budget) / `skipped` (over it), and bytes |
| `kosha_instr_warm_fetched_files_total` / `kosha_instr_warm_fetched_bytes_total` | counter | none | Files warm-up downloaded |
| `kosha_instr_layout_namespaces` | gauge | none | Namespaces with a manifest on this pod |
| `kosha_instr_layout_l0_segments` / `kosha_instr_layout_l0_segments_max` | gauge | none | Level-0 segments, summed / of the namespace with most (0 with layout compaction off: every segment is `legacy`) |
| `kosha_instr_layout_overlapping_pairs` | gauge | none | Pairs of segments in one sorted run (epoch, level >= 1) with overlapping key ranges (expected 0) |
| `kosha_instr_compaction_backlog_segments` | gauge | none | Mergeable segments of namespaces that need compaction now (`needs_compaction`) |
| `kosha_instr_namespace_segments` | gauge | `namespace`, `level` | Segments per level (`legacy`, `L0`, `L1`, ...) of prefix-matched namespaces |
| `kosha_instr_namespace_overlapping_pairs` | gauge | `namespace` | Per prefix-matched namespace |
| `kosha_instr_namespace_compaction_backlog_segments` | gauge | `namespace` | Per prefix-matched namespace |
| `kosha_instr_search_segments_total` | counter | `outcome` | Segments of scored searches: `opened_cold`, `opened_cached`, `pruned_by_time` (manifest `time_bounds`), `pruned_by_key` (G3 key bounds or footer column stats), `pruned_by_bloom` (filter or term bloom), `pruned_knn`, `skipped_topk`, `skipped_unopened` (G5b/G5c), `no_filter_match`, `id_order`, `id_lookup`, `page` |
| `kosha_instr_search_duration_seconds` | histogram | `kind`, `consistency` | Searches answered 200 by shape: `keyword`, `filter_only`, `knn`, `hybrid`, `id_page` (leading sort on `id`/`_id`), `get` (`ids` or `term(s)` on `id`/`_id`); `eventual` / `strong` |
| `kosha_instr_time_to_searchable_seconds` | histogram | `path` | From the oldest change acknowledged on this pod (`write_ack`) or applied from the WAL on an indexer (`wal_apply`, WAL read lag not included) to the commit of the manifest publishing its flushed segment. A change acknowledged during a flush is counted from the flush's start |
| `kosha_instr_compaction_group_duration_seconds` | histogram | `kind` | Merge wall time per compaction group: `plain`, `move`, `merge`, `rewrite` |
| `kosha_instr_compaction_groups_total` | counter | `kind` | Groups that published |
| `kosha_instr_compaction_groups_failed_total` | counter | none | Groups whose merge or publish failed, or merged nothing |
| `kosha_instr_compaction_input_segments_total` / `kosha_instr_compaction_input_bytes_total` | counter | `kind` | Inputs of published groups |
| `kosha_instr_compaction_output_segments_total` / `kosha_instr_compaction_output_bytes_total` | counter | `kind` | Outputs; `sum(output_bytes) / kosha_instr_flushed_segment_bytes_total` = write amplification |
| `kosha_instr_compaction_job_duration_seconds` | histogram | none | One whole compaction job (pass) |
| `kosha_instr_compaction_jobs_total` | counter | `outcome` | `ok` / `error` |
| `kosha_instr_flushed_segment_bytes_total` / `kosha_instr_flushed_segments_total` | counter | none | Segments finalized by flushes on this pod and their bytes (since perf 12-19 also those a synchronous flush, a patch or a colliding upsert writes itself) |
| `kosha_instr_flush_passes_by_trigger_total`, `kosha_instr_flushed_segments_by_trigger_total`, `kosha_instr_flushed_documents_by_trigger_total` | counter | `trigger` | perf branch: flush passes that wrote segments, their segments and documents, by why they ran: `threshold` (buffer at its document / byte trigger: background worker, or the writing request), `age` (idle-flush timer, buffer under its trigger), `wal_round` (an indexer applying one WAL round: every round ends in a flush pass), `delete_by_filter` (flushed into the delete's snapshot), `recovery` (a write resolving pending WAL recovery), `quiesce` (shard split, migration), `explicit` (`/flush`, shutdown), `other`; and segments written outside a flush pass: `patch` (a `/replace` writes its replacements as their own segment), `upsert_rewrite` (an upsert of already-flushed ids, buffered upserts off). A pass that piggybacks on a running one counts under the leader's trigger |
| `kosha_instr_layout_rewrite_groups_total` / `kosha_instr_layout_rewrite_legacy_bytes_total` | counter | none | Groups that rewrote legacy segments, and legacy bytes |
| `kosha_instr_layout_rewrite_duration_seconds` | histogram | none | Merge wall time of those groups |
| `kosha_instr_g4_build_duration_seconds` | histogram | none | Namespace IVF (G4) builds, ok or failed |
| `kosha_instr_g4_builds_total` | counter | none | Builds observed |
| `kosha_instr_g4_build_spill_bytes_total` / `kosha_instr_g4_build_written_bytes_total` / `kosha_instr_g4_build_fetched_bytes_total` | counter | none | Sum of per-build peak spill, index bytes written, vector bytes fetched |
| `kosha_instr_g4_build_rss_growth_bytes_total` | counter | none | Sum of (peak RSS during build - RSS at start) |
| `kosha_instr_g4_build_max_spill_bytes` / `kosha_instr_g4_build_max_rss_bytes` | gauge | none | Largest single-build spill; highest RSS during any build |
| `kosha_instr_in_progress` | gauge | `work` | Running now: `flush`, `merge`, `rewrite`, `g4_build`, `publish` |
| `kosha_instr_s3_objects_total` / `kosha_instr_s3_bytes_total` | counter | `op`, `purpose` | Logical transfers through the storage wrappers (`op`: `get`, `put`; `purpose`: `hydrate`, `sidecar`, `term_maxima`, `page`, `postings_span`, `compaction_input`, `compaction_output`, `flush_upload`, `wal`, `warm`, `g4_build`, `other`). Not SDK attempts; `kosha_s3_requests_total` stays the costing series |

Log lines (prefix `instr: event=`): `compaction_job` (one per group: ns, job, kind, level,
layout_mode, outcome, planned_inputs, inputs, input_bytes, outputs, output_bytes, legacy_bytes,
memory_reserved, memory_budget, admission_wait_ms, hydrate_ms, merge_ms, publish_ms,
write_amp_group), `layout_rewrite` (groups with legacy inputs: legacy_bytes, merge_ms, mb_per_s),
`g4_build` (outcome, wall/build/upload ms, docs, segments, peak_spill_bytes, bytes,
fetched_vector_bytes, rss_start/end/peak_bytes). The `search timing:` line gains `kind=`,
`consistency=`, `pruned_by_time/key/bloom=`, `wand_skipped_unopened=`, `wand_ceiling_summaries=`,
`id_order_segments=`, `id_lookup_segments=`, `page_segments=` and the work in progress at log time
(`wip_flushes`, `wip_merges`, `wip_rewrites`, `wip_g4_builds`, `wip_publishes`).

## Attribution instrumentation (`instr_attr`, `perf/latency-instrumentation` only)

Registered by `instr_attr::AttrCollector`; not on main. Goal: every latency, recall or write-amplification
difference between two builds is attributable to a mechanism from `/metrics` deltas and the trace log. Every
label has a fixed value set except `namespace` (only `kosha_instr_namespace_*`, only for namespaces under
`KOSHA_INSTR_NAMESPACE_PREFIX`, at most 64). Nothing here changes a result, a default or a code path.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `kosha_instr_query_stage_seconds` | histogram | `kind`, `stage` | Every scored search (both `POST` and `GET` search paths that log `search timing:`), whatever `KOSHA_SLOW_SEARCH_LOG_MS` says. `kind`: `keyword`, `filter_only`, `knn`, `hybrid`, `id_page`, `get`, `other`. Wall-clock, disjoint `stage`s: `wall` (handler start to built response), `view` (search view: freshness check / strong tail), `publication_wait` (part of `view`), `queue` (scoring slot), `query_pool_wait`, `admit` (memory ledger), `hydrate` (pre-scoring S3 fetch), `bm25_stats`, `knn_plan` (these two overlap on hybrid), `score`, `materialize` (page build, incl. page fetches), `knn_rescore` (global rescore). Summed over scoring threads (inside `score`, compare per search, not with `wall`): `segment_open_cold` (parse + charge, = `open_total_ms`), `segment_open_cached` (cache hits that lazily loaded `inverted` / `doc_store`, recharged or upgraded vectors), `segment_cache_lookup` (cache mutex + tenant ledger), `filter_eval` (filter-set cache lookup, evaluation on a miss, and the copy that removes the request's deletes), `lexical` (each segment's lexical step, filter-only scans included), `knn` (each segment's kNN step). Inside `hydrate`, on the request thread, disjoint (the rest of `hydrate` is local existence checks and bookkeeping): `hydrate_s3` (wall time in object-store calls: GETs, ranged GETs, listings; the request's in-flight byte-budget wait happens inside them), `hydrate_wait` (waiting for another request's in-flight fetch of the same segments, e.g. the warmer's or another search's, and for a `KOSHA_MAX_CONCURRENT_HYDRATIONS` slot), `hydrate_cache_lock` (contended disk-cache locks: pins, accounting, LRU, policy), `hydrate_evict` (disk-cache eviction passes run on the search's thread; the search path runs none by design, so non-zero is a regression) |
| `kosha_instr_query_segment_paths_total` | counter | `path` | How segments answered filter-only and count searches: `filter_count` (size 0: popcount of the filter set), `filter_scan` (every match visited and inserted into the score map: cost ~ matches), `filter_column_topk`, `filter_id_topk`, `lexical_count_bitset` (OR / wildcard count). How the filter set was resolved: `filter_set_cached`, `filter_set_evaluated` (miss), `filter_set_live_copy` (cached set copied to remove this request's deletes: one bitset of the segment's size per segment with deletes) |
| `kosha_instr_query_key_prunes_total` | counter | `source` | Segments pruned on clustering-key bounds (`kosha_instr_search_segments_total{outcome="pruned_by_key"}` split): `manifest_key_bounds` (G3 layout, before any footer read) / `footer_stats` (footer column min/max) |
| `kosha_instr_query_lazy_loads_total` | counter | none | Segment-cache hits that loaded a part the cold open skipped (by file: `kosha_query_segment_lazy_loads_total`) |
| `kosha_instr_query_fetch_bytes_total` / `kosha_instr_query_fetch_requests_total` | counter | `what`, `how` | Bytes / GETs searches pulled from object storage. `what`: `hydrate` (pre-scoring whole files), `postings`, `vectors`, `page`; `how`: `ranged` (spans) / `whole` (whole files, the doc-store promoter). Disk-cache reads are the complement: `kosha_segment_open_charged_bytes_total` (parsed at open) and the cache hit counters |
| `kosha_instr_query_searches_total` | counter | `kind`, `storage` | Searches by kind that fetched nothing (`warm`) or something (`fetched`) from object storage |
| `kosha_instr_query_traces_total` | counter | none | `query_trace` lines written |
| `kosha_instr_knn_global_rescore_total` | counter | `outcome` | kNN searches: `taken` (global rescore decided >= 1 segment), `off` (`KOSHA_KNN_GLOBAL_RESCORE` / `_FILTERED_` not applicable), `shape` (on, but late interaction / non-cosine / `limit_per` / fused shortlist), `empty` (ran; every segment exact or pruned) |
| `kosha_instr_knn_widen_total` | counter | `outcome` | Filtered-kNN selectivity decisions (`KOSHA_KNN_PRUNED_SELECTIVITY_MAX_WIDEN`, #252): `off` (max_widen <= 1, main's rule), `widened` (selectivity below the probed-only one: the budget grew), `not_widened` |
| `kosha_instr_vector_builds_total` | counter | `origin`, `path`, `reason` | Vector column index builds. `origin`: `flush` / `merge` (a compaction output). `path`/`reason`: `centroids`/`seeded`; `lire`/`membership_seeds`; `rebuild`/`tombstones`, `radius_inflation`, `npa_violations` (seeded build discarded); `scratch`/`centroids_undercovered` (start centroids offered, under half the column covered), `seeds_unusable`, `no_seeds`. `merge,scratch,no_seeds` with `KOSHA_VECTOR_COMPACTION=centroids` on is the 2ba932bc seed-gate defect shape |
| `kosha_instr_doc_index_parses_total`, `kosha_instr_doc_index_parse_bytes_total`, `kosha_instr_doc_index_parse_seconds_total` | counter | `mode` | `doc_store.offsets` parses by backing: `mapped` (G1, `KOSHA_DOC_IDS_MMAP=1`), `file` (ids on the heap, spans by pread), `heap` |
| `kosha_instr_process_page_faults_total` | counter | `kind` | `minor` / `major` page faults of the process (`/proc/self/stat`; Linux only, absent on macOS). Mapped doc ids fault here |
| `kosha_instr_compaction_mode_groups_total`, `kosha_instr_compaction_mode_input_segments_total`, `kosha_instr_compaction_mode_input_bytes_total`, `kosha_instr_compaction_mode_output_segments_total`, `kosha_instr_compaction_mode_output_bytes_total`, `kosha_instr_compaction_mode_admission_wait_microseconds_total`, `kosha_instr_compaction_mode_memory_reserved_bytes_total`, `kosha_instr_compaction_mode_hydrate_microseconds_total`, `kosha_instr_compaction_mode_merge_microseconds_total`, `kosha_instr_compaction_mode_publish_microseconds_total`, `kosha_instr_compaction_mode_failed_groups_total` | counter | `mode` | Published compaction groups by the job's real kind: `plain` (no layout plan: main's levelled / tiered compaction), `arrival`, `clustered` (layout merge), `move`; under `KOSHA_LAYOUT_COMPACTION=bulk` by bulk job: `tier` (level-0 fan-in), `tiered` (main's tiered rule: small namespace or no free level), `bulk-size` / `bulk-cold` / `bulk-other` (a key range sorted into a generation on θ, the cold timer, or another trigger), `runs-merge`, `bulk-move`, `purge`, `rewrite`. (Before 12-19 every bulk-mode job was `bulk`.) `memory_reserved` is the C3 reservation (estimated peak); peak process memory is `kosha_instr_memory_peak_bytes{what="compaction_reserved"}` |
| `kosha_instr_compaction_mode_duration_seconds` | histogram | `mode` | Merge wall time per published group |
| `kosha_instr_nvme_evictions_total` | counter | `path`, `caller`, `kind` | Disk-cache (`nvme`) evictions (files or directories; they sum to `kosha_cache_evictions_total{cache="nvme"}`), non-zero series only. `path`: `pass` (a budget eviction pass chose the victim) / `explicit` (removed by name: superseded segment, deleted namespace, replaced span directory). `caller` (the evicting thread's tag): `search`, `warmer`, `evictor` (the background eviction loop), `writer` (write paths: a write's segment holds released, flush workers, compaction), `other`. `kind`: `footer` (`footer.json`, `_COMMIT`), `inverted`, `postings`, `doc_store`, `doc_offsets`, `filters`, `vectors`, `doc_vectors`, `deletes`, `spans`, `term_maxima`, `dir` (a whole directory), `other`. Writes that push the cache over its bound only wake the evictor (except a write's hold release), so who *caused* a pass shows in `kosha_instr_nvme_admitted_bytes_total` |
| `kosha_instr_nvme_resident_bytes` | gauge | `kind` | Bytes the disk cache tracks now, by file kind (same kinds); sums to `kosha_cache_bytes{cache="nvme"}` |
| `kosha_instr_nvme_admitted_bytes_total` | counter | `purpose` | Bytes the disk cache counted in (new files and growth) by the S3 purpose of the reporting thread (`hydrate`, `sidecar`, `term_maxima`, `page`, `postings_span`, `compaction_input`, `compaction_output`, `flush_upload`, `wal`, `warm`, `g4_build`, `other`; `untagged` = no purpose set, e.g. a writer's own flushes) |
| `kosha_instr_nvme_eviction_passes_total` / `kosha_instr_nvme_eviction_pass_seconds_total` | counter | `caller` | Disk-cache eviction passes that removed or forgot something, and their time, by the thread that ran them |
| `kosha_instr_nvme_lock_waits_total` / `kosha_instr_nvme_lock_wait_seconds_total` | counter | `caller` | Contended disk-cache lock acquisitions (`recency`, `pinned`, `tracked`, policy state, eviction log) and the time waited, by caller. Uncontended acquisitions are not timed (`try_lock` first) |
| `kosha_instr_namespace_bytes_total` | counter | `namespace`, `what` | Prefix-matched namespaces: `flushed` (segment bytes flushed on this pod), `compaction_input`, `compaction_output` |
| `kosha_instr_namespace_write_amplification` | gauge | `namespace` | `(flushed + compaction_output) / flushed` where one pod did both (standalone). With split roles compute it from the ingest pod's `flushed` and the indexer's `compaction_output` (`metrics_diff.py` does) |

Also: the `instr: event=compaction_job` line gains a trailing `mode=` field (same values).

**Already exported, used by the attribution (not duplicated):** W-TinyLFU vs LRU — `kosha_cache_hits_total` /
`_misses_total` / `_evictions_total{cache="segment"}` count for both policies, `kosha_instr_segment_cache_policy_info`
says which ran, `kosha_instr_segment_cache_admissions_total{outcome}` the W-TinyLFU window verdicts; G5 skips —
`kosha_instr_search_segments_total{outcome="skipped_topk"|"skipped_unopened"}`; live segments —
`kosha_segments`, `kosha_namespace_segments_max` (gauges; the harness samples them every 10 s for the peak),
`kosha_instr_layout_l0_segments(_max)`; write locks — `kosha_write_lock_wait_seconds` / `_hold_seconds` /
`kosha_write_fetch_seconds` / `kosha_write_fetches_under_lock_total` (Writes); ack -> searchable —
`kosha_instr_time_to_searchable_seconds{path}`.

### Query trace (`KOSHA_QUERY_TRACE_MS`)

Unset (default): no line. A number: every search whose wall time or phase sum is at least that many ms prints one
line `instr: event=query_trace {json}` on stdout (`0` = every search). JSON keys: `ns`, `kind`, `request_id`,
`hits`, `total_ms`, `stages` (`<stage>_ms` for every stage above, `hydrate_s3_ms` / `hydrate_wait_ms` /
`hydrate_cache_lock_ms` / `hydrate_evict_ms` included), `searcher` (the same object as the explain
plan's `instr`, below), `fetch` (`hydrate_files`, `hydrate_bytes`, `postings` / `vectors` / `page` as
`[ranged_gets, ranged_bytes, whole_files, whole_bytes]`, `s3_rounds`, `s3_bytes`), `knn` (mode, segments and
postings probed, vectors scored, exact vectors, filtered candidates, rescore candidates / rescored), `wand` (docs
scored, segments considered / scored, ceiling opens), `memory` (`rss`, `allocated`). A sequential client maps lines
1:1 to requests, as with `search timing:`.

### Explain

`"explain": true` adds `plan.instr`: `admit_ms`, `query_pool_wait_ms`, `bm25_stats_ms`, `knn_plan_ms`,
`score_ms`, `materialize_ms`, `knn_rescore_ms`, `segment_open_cold_ms`, `segment_open_cached_ms`,
`segment_cache_lookup_ms`, `filter_eval_ms`, `lexical_ms`, `knn_ms`, `opens_cold`, `opens_cached`, `lazy_loads`,
`segment_paths` (non-zero paths only), `pruned_by_time`, `pruned_by_manifest_key`, `pruned_by_footer_stats`,
`pruned_by_bloom`, `pruned_knn`, `skipped_topk`, `skipped_unopened`, `no_filter_match`, `knn_global_rescore`.

### Overhead (measured 12-18, release, same host, criterion / medians)

Searcher side: a handful of `Instant::now()` reads per segment (filter, lexical, kNN step; lookup and cached-open
only for a search's collector) and relaxed atomic adds. `search_latency` (criterion `--baseline` against
b61f7409): all nine cases "no change" or "within noise" (-0.55 % .. +0.76 %). `filtered_broad_query` (32 segments
x 20K docs, 2 runs each): 2.885/2.913 ms vs 2.908/2.900 ms (filters v1), 3.240/3.228 vs 3.268/3.204 ms (v2).
Server side per search: 18 fixed-bucket histogram observes and < 20 atomic adds after the response is built; the
trace line only when `KOSHA_QUERY_TRACE_MS` is set and crossed.

## Overhead

Recording is atomic adds only, with no locks on the search path (unless namespace labels are
on). The histograms are fixed-bucket atomic counters rather than `prometheus-client`'s
mutex-guarded histogram. Rendering, done only per scrape, takes the queue's mutex once to
read its depth.

For example alert rules, an internal tenant dashboard recipe, and incident runbooks, see
[Managed-service operations](operations/managed-service.md).

## Checking the output

    curl -s localhost:8080/metrics | promtool check metrics

CI runs `promtool check metrics` against output captured from the
`metrics::tests::dump_exposition_for_promtool` test.
