# Configuration reference

Every `KOSHA_*` environment variable the Rust code reads, grouped by area. Defaults are taken
from the read site in the code, not from deployment manifests; the file and function are
listed so you can check them.

To list every variable the code reads:

    grep -rho 'KOSHA_[A-Z_0-9]*' --include='*.rs' crates/ | sort -u

`crates/kosha-server/tests/configuration_doc.rs` fails `cargo test` when a non-bench
`KOSHA_*` variable in `crates/` has no entry here. If you add a variable, add its row in the
same PR.

Conventions used below:

- **Bytes** values are plain integers (`268435456`, not `256MiB`). The table shows the
  default in both forms.
- **Flag (default on)**: only `0`, `false` or `off` turn it off; anything else, including a
  typo, leaves it on.
- **Flag (default off)**: only `1` or `true` (any case) turn it on, unless the row says
  otherwise.
- Unless a row says otherwise, a value that does not parse falls back to the default.
- Variables marked **s3** or **postgres** only take effect in a binary built with that Cargo
  feature (`cargo build -p kosha-server --features s3,postgres`; the Docker image is built
  with both).
- Many values are read once per process and cached. Restart the pod to change them.

## Storage and S3

S3 is enabled by setting `KOSHA_S3_BUCKET` in a binary built with the `s3` feature. Without
it, segments stay on local disk under `KOSHA_DATA_DIR`. Read in `S3Config::from_env`
(`crates/kosha-server/src/s3_storage.rs`).

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_S3_BUCKET` | Bucket holding segments. Setting it enables S3 (or serves as fallback bucket under GCS). `kosha-server migrate` requires it | unset (object store disabled, local-only) | bucket name |
| `KOSHA_OBJECT_STORE` | `s3` (AWS S3 / S3-compatible) or `gcs` (Google Cloud Storage native JSON API v1, #816): media & resumable uploads, ranged reads, `ifGenerationMatch` conditional writes, `/rewriteTo/` server-side copy, `versions=true` erasure, CMEK (`kmsKeyName`), and GCP ADC / GKE Workload Identity (`GOOGLE_APPLICATION_CREDENTIALS`, gcloud ADC, or GCE/GKE Metadata Server) | `s3` | `s3` / `gcs` |
| `KOSHA_GCS_BUCKET` | Bucket under `KOSHA_OBJECT_STORE=gcs`; falls back to `KOSHA_S3_BUCKET` | unset | bucket name |
| `KOSHA_GCS_ENDPOINT` | Custom GCS JSON API endpoint (e.g. `http://fake-gcs:4443` for `fake-gcs-server`). Falls back to `STORAGE_EMULATOR_HOST`, else `https://storage.googleapis.com`. Under `KOSHA_INTERNAL_TLS=required`, a custom endpoint must use `https://` | unset (`https://storage.googleapis.com`) | URL |
| `KOSHA_S3_PREFIX` | Key prefix inside the bucket, e.g. `kosha/` | empty | string |
| `KOSHA_S3_ENDPOINT` | Custom S3-compatible endpoint (MinIO: `http://localhost:9000`). Falls back to `AWS_ENDPOINT_URL` | unset (real AWS) | URL |
| `KOSHA_S3_FORCE_PATH_STYLE` | Path-style URLs (`endpoint/bucket/key`), needed by MinIO. `1`, `true` or `yes` turn it on; any other value turns it off | on when an endpoint is set, otherwise off | flag |
| `KOSHA_S3_ACCESS_KEY` | Static access key. Falls back to `AWS_ACCESS_KEY_ID`, then the AWS SDK default credential chain | unset | string |
| `KOSHA_S3_SECRET_KEY` | Static secret key. Falls back to `AWS_SECRET_ACCESS_KEY` | unset | string |
| `KOSHA_S3_GET_FIRST_BYTE_TIMEOUT_MS` | How long one S3 GET attempt waits for response headers. The SDK makes up to its configured attempts of this (3 by default), within an operation timeout of every attempt plus the backoff between them (about 18 s by default). A missed deadline is a transient store failure: retried, then a retryable 503 | `5000` | ms |
| `KOSHA_S3_GET_MIN_BYTES_PER_SEC` | Slowest transfer of a GET's body that still counts as progress: a body of N bytes must arrive within `KOSHA_S3_GET_FIRST_BYTE_TIMEOUT_MS` plus N at this rate, else it is a transient store failure, retried, and logged as `S3 read body of … stalled`. The default sits 8 to 16x below the 2 to 4 MB/s per stream a busy pod sees with 64 download parts of 16 MiB in flight; a 16 MiB part gets 69 s. Raise it to cut slow transfers off sooner, lower it if that WARN appears on healthy transfers. The SDK separately fails a body that stops altogether (under 1 B/s for 5 s) | `262144` | bytes/s |
| `KOSHA_UPLOAD_CONCURRENCY` | Segment files uploaded in parallel by one publication (`upload_concurrency`), and parallel multipart upload parts for files > 5 MiB (capped at 32 concurrent parts across a batch so peak part-buffer RAM stays <= 512 MiB) | `16` | files |
| `KOSHA_BOOT_DURABILITY_SWEEP` | Which segments a writer (ingest or standalone) checks in S3 at boot, re-uploading from local disk any that is not durable. `journal` skips the segments listed in `{KOSHA_DATA_DIR}/_upload_journal/confirmed-uploads`, the local record of segments already confirmed durable in S3 (`upload_journal.rs`), and checks the rest. A missing, unreadable or torn journal, or one written for another object store, costs extra checks, never a skipped one. `full` checks every segment of every manifest before serving (the old boot sweep, one S3 LIST and one `_COMMIT` GET per segment). `background` runs the journal check before serving and the full check afterwards, while serving. Any other value means `full`, with a warning | `journal` | `journal`, `full` or `background` |
| `KOSHA_DATA_DIR` | Local directory for segments, the WAL and the read-through cache. Also read by `migrate` | `/var/lib/kosha/data` | path |
| `KOSHA_CACHE_DIR` | Accepted for older deployment overlays but **ignored**: segments always live in `KOSHA_DATA_DIR`. A different value only logs a warning | unset | path |

The region comes from `AWS_DEFAULT_REGION`, then `AWS_REGION`, then `us-east-1` when a custom
endpoint is set.

### Encryption at rest (S3 server-side encryption)

Kosha can request server-side encryption (SSE) on every object it writes to S3 (#343):
segment files, `_COMMIT` markers, deletion vectors, `migrate` uploads and S3 WAL group
commits, including the conditional `If-None-Match` puts. The settings are read in
`SseConfig::from_lookup` (`crates/kosha-server/src/s3_storage.rs`) and validated at startup.
The node **fails closed**: an unknown mode, a malformed tenant map, or a KMS-only setting
without `KOSHA_S3_SSE=aws:kms` logs `FATAL: invalid S3 encryption config: ...` and exits,
so a typo never falls back to weaker encryption. The startup log prints the mode, for example
`S3 server-side encryption: mode=aws:kms default_key=configured bucket_key=on tenant_keys=2`.
Key ids are never logged.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_S3_SSE` | `none` sends no SSE header, so the bucket's default encryption applies. `AES256` requests SSE-S3. `aws:kms` requests SSE-KMS. Case-insensitive | `none` | enum |
| `KOSHA_S3_SSE_KMS_KEY_ID` | KMS key (key id, key ARN or `alias/...`) for objects with no per-tenant key. Requires `aws:kms`. Unset with `aws:kms` means the AWS-managed `aws/s3` key | unset | key id |
| `KOSHA_S3_SSE_BUCKET_KEY` | `true` or `false`: S3 Bucket Keys, which cut KMS request cost. Requires `aws:kms`. Unset sends no header, so the bucket's setting applies | unset | flag |
| `KOSHA_S3_TENANT_KMS_KEYS` | Per-tenant KMS keys (BYOK) as `tenant=key-id,tenant2=key-id2`. Requires `aws:kms`. A tenant not listed uses `KOSHA_S3_SSE_KMS_KEY_ID` | unset | map |
| `KOSHA_S3_TENANT_KMS_KEYS_FILE` | The same map as a JSON file, `{"tenant": "key-id"}` (for example a mounted Secret). Hot-reloads automatically when the file's mtime or size changes without a pod restart, keeping the last valid map on parse errors (#990). Set at most one of this and `KOSHA_S3_TENANT_KMS_KEYS` | unset | path |
| `KOSHA_LOCAL_ENCRYPTION_KEY` | 32-byte AES-256-GCM key (64 hex characters or standard base64) used to encrypt local WAL batches (`KWE1`) and WAL metadata (`KWM1`) at rest (#990). Malformed values fail startup closed | unset (plaintext local WAL) | key |

**Which key an object uses.** Every object under a namespace is
`{namespace}/{segment}/{file}`, and a tenant-scoped namespace is `{tenant}/{name}` (branches
and shards stay under the same tenant). The tenant is the namespace's first component, and its
key comes, in SSE-KMS mode, from `kosha.tenants.kms_key_id` in the Postgres control plane.
If the tenant has no record or its key is NULL, Kosha uses the configured tenant map, then
the default key. A lookup error stops the write instead of silently using another key.
Operators can set or clear `kms_key_id` on an existing tenant row; this is not a tenant-facing API.
These objects have no tenant and always use the default key:

- objects of a bare namespace, such as `migrate` without `--namespace`;
- **WAL objects** (`{prefix}/_wal/{writer_id}/...`). A WAL stream belongs to one ingest writer,
  and one group commit holds the records of every tenant that wrote in that window, so it cannot
  carry a per-tenant key. A tenant that requires its own key for all of its data at rest should
  keep this in mind when `KOSHA_WAL_MODE=s3`: WAL objects are short-lived (reclaimed once a
  checkpoint covers them), but they are encrypted with the default key.

**Reads need no change.** S3 decrypts SSE-S3 and SSE-KMS objects transparently on `GET`, but
with SSE-KMS the pod's role needs `kms:Decrypt` (reads) and `kms:GenerateDataKey` (writes,
including multipart uploads) on every key in use. See the IAM policy in `k8s/README.md`.

**Turning SSE on** affects new objects only. Existing objects keep the encryption they were
written with and stay readable (subject to the KMS permissions above).

#### Key rotation

- **KMS automatic rotation** (recommended): enable rotation on the key in KMS. KMS keeps the
  old key material for decryption, so nothing is re-encrypted and no Kosha config changes.
- **Switching to a different key** (a new `KOSHA_S3_SSE_KMS_KEY_ID` or a new tenant entry):
  give the pod role access to the new key, then update the tenant row's `kms_key_id` or roll out
  the new configuration value. New writes resolve the control-plane key without a pod restart.
  Old objects keep the old key
  and stay readable as long as the role can still `kms:Decrypt` with it, so keep the old key
  enabled and in the IAM policy. Compaction rewrites segments into new objects, so the old
  key's share of the data shrinks over time. The tenant map (including
  `KOSHA_S3_TENANT_KMS_KEYS_FILE`) is read once at startup, so editing a mounted file takes
  effect when the pods restart. The test
  `rotating_a_tenant_key_applies_to_new_writes_and_old_objects_stay_readable` in
  `s3_storage.rs` checks this: after a rotation, PUTs, multipart uploads and copies carry the
  new key, and reads send no key at all.
- **Hard cutover** (the old key must stop being used): after the rollout, re-encrypt the
  remaining objects in place, then disable the old key once nothing references it:

  ```sh
  aws s3 cp s3://$BUCKET/$PREFIX/acme/ s3://$BUCKET/$PREFIX/acme/ --recursive \
    --sse aws:kms --sse-kms-key-id "$NEW_KEY_ARN"
  ```

  The copy rewrites each object with the same bytes, so `_COMMIT` checksums stay valid. Run it
  per tenant prefix (or for the whole prefix with the default key), and check with
  `aws s3api head-object` that `SSEKMSKeyId` is the new key before disabling the old one.

#### Local cache volumes

SSE covers S3 only. Each pod also keeps segments, the read-through cache and (with
`KOSHA_WAL_MODE=local`) the WAL on local disk under `KOSHA_DATA_DIR`, so that disk must be
encrypted too. This is a deployment requirement, not something Kosha enforces:

- **EBS** (root volumes, `emptyDir` on the node's root disk, PVCs): turn on EBS encryption by
  default for the account and region, or set `encrypted: "true"` (and optionally `kmsKeyId`)
  on the StorageClass, and `blockDeviceMappings[].ebs.encrypted: true` in the Karpenter
  `EC2NodeClass`.
- **NVMe instance store** (the ingest pool): the data on NVMe instance-store volumes of current
  (Nitro) instance types is encrypted by the hardware with a per-instance key that is
  destroyed when the instance stops. Use only Nitro instance types in that `NodePool`.
  Software encryption (for example LUKS in the node user-data) is an option where policy
  requires a customer-managed key.

See `k8s/README.md` ("Encryption at rest") for an IAM policy and a StorageClass example.

## Cache

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_CACHE_MAX_BYTES` | Size bound for the on-disk (NVMe) segment-file cache; past it, files are evicted least recently used first from the tenant furthest over its share (`AppState::new`). Startup never evicts: a cache found over the bound is logged and brought under it by a background evictor once the server runs (#854). On a node that writes segments (`ingest`, `standalone`), a segment's files count and become evictable only once it is durable in S3; files of a segment not yet uploaded are never evicted | unset (unbounded) | bytes |
| `KOSHA_CACHE_TENANT_MIN_BYTES` | Guaranteed floor per active tenant in the byte-bounded process-wide caches: NVMe, parsed segments and results (#342, `kosha_core::tenancy`). The parsed-segment cache counts shares and this floor in entries (the floor over the average entry size its budget allows) when its entry bound, not its byte bound, is the one exceeded. The entry-bounded corpus-statistics and score-ceiling caches split their entries by the same weights with a floor of one entry. Decoded postings are cached per open segment, so they leave memory with their segment. Each cache splits its budget across the tenants holding bytes in it by weight (the tenant's plan `weight` from `KOSHA_TENANT_LIMITS_FILE`, default 1), evicts from the tenant furthest over its share, and never takes a tenant below this floor while another tenant can give. Capped at an equal split of the cache's budget, so the floors always fit. Bare pre-tenant namespace ids share one `_legacy` tenant | `67108864` (64 MiB) | bytes |
| `KOSHA_CACHE_HINT_EXACT_SIDECARS` | Report `doc_vectors.bin` for segments scored from exact sidecars to SIEVE, S3-FIFO and optional cache traces. File-level hints include every cached span of the file. No disk policy change under legacy LRU. | off | bool |
| `KOSHA_CACHE_POLICY` | Research (#389), experimental: eviction policy under `KOSHA_CACHE_MAX_BYTES`. `legacy` keeps #342's per-tenant least-recently-used order. `sieve` or `s3fifo` use per-search read hints so files read once do not displace re-read ones. The policy runs per tenant: #342 still picks which tenant gives up bytes (`KOSHA_CACHE_TENANT_MIN_BYTES`, fair shares), and that tenant's own SIEVE/S3-FIFO state picks the file, so one tenant's evictions never touch another tenant's policy state. No effect without `KOSHA_CACHE_MAX_BYTES` (`cache_reads.rs`) | unset (`legacy`) | `legacy` / `sieve` / `s3fifo` |
| `KOSHA_CACHE_ACCOUNTING` | Research (#389). Superseded by #342: the cache now counts each tracked file once on every path, so `exact` changes nothing. Accepted so existing configs and bench inputs keep working | unset (`legacy`) | `legacy` / `exact` |
| `KOSHA_CACHE_TRACE_PATH` | Research (#389): append one JSON line per successful search (segments, classes, posting shards, page segments read) for `scripts/bench/cache_sim/cache_sim.py`. Keep it outside `KOSHA_DATA_DIR` | unset (off) | file path |
| `KOSHA_SEGMENT_CACHE_CAPACITY` | Parsed segments kept in memory across queries | `4096` (`kosha_query::DEFAULT_SEGMENT_CACHE_CAPACITY`) | segments |
| `KOSHA_SEGMENT_CACHE_MAX_BYTES` | Approximate memory budget for those cached parsed segments | `4294967296` (4 GiB) | bytes |
| `KOSHA_SEGMENT_CACHE_POLICY` | Replacement policy of that cache. `lru`: least recently used first. `wtinylfu`: size-aware W-TinyLFU (`kosha_query::SegmentCachePolicy`): a 1% window admits new segments; one leaving it enters the main area only if its usage score (one per search that reads it, halved every 2 × cached-segments accesses) beats the summed scores of every idle segment it would displace, else it is the one evicted. Keeps a stable subset resident when the namespaces searched in turn (or concurrently) do not fit, where LRU evicts each segment just before it is read again. Memory budget, live-bytes watermark and admission are the same under both. Any other value warns and uses `lru` | `lru` | `lru` / `wtinylfu` |
| `KOSHA_RESULT_CACHE_MAX_BYTES` | Whole-response cache for `POST /search`; `0` disables (`result_cache_budget`) | `67108864` (64 MiB) | bytes |
| `KOSHA_OBJECT_CACHE_MAX_BYTES` | Experimental [shared object cache](object-cache.md) for dictionary blocks, scoring views and vector postings per Searcher. Explicit class limits still apply. Zero bypasses enrolled caches | unset (original caches) | bytes |
| `KOSHA_POSTINGS_CACHE_MAX_BYTES` | Decoded text-postings LRU, **per open segment**; `0` disables (`kosha-segment`) | `4194304` (4 MiB) | bytes |
| `KOSHA_DICT_BLOCK_CACHE_MAX_BYTES` | Decoded v9 blocked-dictionary block LRU, **per open segment**; `0` disables (`kosha-segment`) | `4194304` (4 MiB) | bytes |
| `KOSHA_VECTOR_POSTINGS_CACHE_MAX_BYTES` | Decoded vector-postings LRU, **one budget for the whole process** (every open segment's postings in one LRU); also counted in `KOSHA_SEGMENT_LIVE_MAX_BYTES`. A second miss admits a posting if its key is still in the history. That history records up to one budget of estimated decoded sizes and at most 262,144 keys. It stores no vector payloads. `0` disables the cache | `536870912` (512 MiB) | bytes |
| `KOSHA_SPAN_LISTING_CACHE` | Cache each `*.spans` directory's listing in memory, valid while the directory's modification time is unchanged (a span is added by a rename and removed by an unlink, and both change it). Saves a `read_dir` and a stat per span on every ranged local read of a segment warmed by ranged fetches. `0`, `off` or `false` lists the directory every time | `1` | bool |
| `KOSHA_DOC_IDS_MMAP` | Read each open segment's document ids (and record spans) from a read-only memory map of `doc_store.offsets` instead of holding the ids in the heap. The ids then live in the OS page cache, which the kernel can reclaim under memory pressure; the segment cache charges 8 B per document instead of 8 B plus the id bytes, and `doc_ids_mapped_bytes` reports the mapped total. Costs ~6 ns more per id read (UTF-8 is re-checked on each read). A mapped sidecar the disk cache evicts keeps its disk blocks until the reader drops. Unix only (`kosha-segment`) | `0` | bool |

## Hydration (fetching segments from S3)

All **s3**. Read in `AppState::new` (`crates/kosha-server/src/main.rs`).

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_HYDRATE_CONCURRENCY` | Parallel S3 GETs within one full-segment hydration | `16` | requests |
| `KOSHA_SCORING_HYDRATE_CONCURRENCY` | Parallel GETs for small files: the scoring set, footer prefetch and page doc stores | `64` | requests |
| `KOSHA_RANGED_GET_CONCURRENCY` | Parallel ranged S3 GETs for sub-object span reads: blocked dictionary blocks, posting spans, doc-store pages and vector spans (`dict_spans`, `posting_spans`, `doc_spans`) | `256` | requests |
| `KOSHA_MAX_CONCURRENT_HYDRATIONS` | Independent hydration operations in flight per process | `4` | operations |
| `KOSHA_HYDRATE_BYTE_BUDGET` | Process-wide cap on in-flight hydration bytes; also the pre-GET chunk size | `1073741824` (1 GiB) | bytes |
| `KOSHA_HYDRATE_TENANT_MAX_INFLIGHT_BYTES` | Cap on one tenant's in-flight hydration bytes, so one tenant's cold start cannot hold all of the pod's S3 bandwidth (#342, `hydration_budget.rs`). Work-conserving: the cap binds only while another tenant holds or waits for hydration budget, so a lone tenant (or a pod serving only pre-#262 bare namespaces) may use the whole budget. A single object larger than the cap is admitted when it fits the global budget and no other tenant is waiting | half of `KOSHA_HYDRATE_BYTE_BUDGET` | bytes |
| `KOSHA_HYDRATE_REQUEST_MAX_BYTES` | Bytes one search may hydrate before it is shed | `2147483648` (2 GiB) | bytes |
| `KOSHA_DOC_STORE_READ_MODE` | How a page's documents are fetched: `ranged` (GETs for just those documents' byte spans in `doc_store.bin` / `doc_vectors.bin`, #245) or `whole` (the whole files, the pre-#245 path) (`doc_spans.rs`) | `ranged` | enum |
| `KOSHA_DOC_SPAN_COALESCE_GAP_BYTES` | Ranged doc-store reads: spans of one file at most this far apart share a GET. The `KOSHA_DOC_SPAN` prefix names this group | `65536` (64 KiB) | bytes |
| `KOSHA_DOC_SPAN_PROMOTE_GETS` | Ranged doc-store reads: promote a segment to whole-file hydration after this many ranged GETs; `0` disables this trigger | `64` | GETs |
| `KOSHA_DOC_SPAN_PROMOTE_BYTES` | ... or after this many ranged bytes; `0` disables this trigger | `16777216` (16 MiB) | bytes |
| `KOSHA_POSTINGS_READ_MODE` | How posting blobs are fetched: `ranged` (each query term's span) or `whole` (whole shards) (`posting_spans.rs`) | `ranged` | enum |
| `KOSHA_POSTING_SPAN_{COALESCE_GAP_BYTES,PROMOTE_GETS,PROMOTE_BYTES}` | The same three settings for ranged posting reads (the `KOSHA_POSTING_SPAN` prefix) | `65536`, `32`, `8388608` (8 MiB) | bytes, GETs, bytes |
| `KOSHA_INVERTED_DICT_READ_MODE` | How v9 blocked `inverted.idx` dictionaries are fetched: `ranged` (`inverted.prefix` sidecar + ranged dictionary blocks into `inverted.idx.spans/`) or `whole` (whole `inverted.idx`) (`dict_spans.rs`) | `ranged` | enum |
| `KOSHA_DICT_SPAN_{COALESCE_GAP_BYTES,PROMOTE_GETS,PROMOTE_BYTES}` | The same three settings for ranged dictionary-block reads (the `KOSHA_DICT_SPAN` prefix) | `65536`, `64`, `8388608` (8 MiB) | bytes, GETs, bytes |
| `KOSHA_VECTOR_WRITE_WAIT_MS` | Experimental cumulative wait for space in the span write queue per vector fetch dispatch (max 5 ms). On expiry use the usual request hold or inline write. Multiple dispatches can each incur the wait. Monitor `vector_wait_us`, `vector_admitted_after_wait_bytes` and `dropped_bytes` in span write stats. | `0` | ms |
| `KOSHA_SPAN_WRITE_WORKERS` | Background worker threads persisting fetched ranged spans into `*.spans/` (`span_writes.rs`, clamped `1..=16`) | `4` | threads |
| `KOSHA_SPAN_WRITE_QUEUE_BYTES` | In-memory byte cap for queued background span writes before newly fetched spans fall back to request-scoped holds. Repeatedly dropped ranges get priority when space opens while a hold is live. Accepts a `K`/`M`/`G`/`T` suffix (`span_writes.rs`) | `536870912` (512 MiB) | bytes |

Peers share cold segments through hydration leases when the binary has **s3** and
**postgres**, `DATABASE_URL` is set and `POD_IP` is set (the pod's own address, with
`KOSHA_HTTP_PORT`). Peers authenticate with `KOSHA_INTERNAL_API_KEY`.

## Backpressure and memory admission

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_MAX_CONCURRENT_SEARCHES` | Searches that run at once; raise the override for I/O-heavy workloads after measuring queue latency | min(available CPU parallelism, 32) | searches |
| `KOSHA_SEARCH_QUEUE_DEPTH` | Searches that may wait for a slot; beyond it requests are shed. A full queue is shared fairly: an arrival from a tenant holding less of it takes the place of the newest waiter of the tenant holding the most, which is shed instead. A search holds its queue place from before it waits for live memory (`KOSHA_SEGMENT_LIVE_MAX_BYTES`) until it gets a slot, so searches waiting for memory count toward it, and a place held by one can be the one taken | 4 × `KOSHA_MAX_CONCURRENT_SEARCHES` | searches |
| `KOSHA_SEARCH_QUEUE_TIMEOUT_MS` | How long a queued search waits for a slot; `0` waits without a deadline | `10000` | milliseconds |
| `KOSHA_SEARCH_QUEUE_DEPTH_PER_TENANT` | Searches one tenant may have waiting for a slot; beyond it that tenant's searches are shed while other tenants still queue. Waiters are served round robin across tenants (#341, `fair_admission.rs`). Searches waiting for live memory before their slot count toward it too. `0`: only `KOSHA_SEARCH_QUEUE_DEPTH` applies | `0` | searches |
| `KOSHA_SEARCH_THREADS_PER_QUERY` | Cap each search's Rayon work to a shared lane of this many workers. All handlers reuse the lanes; their total workers are bounded by available CPU parallelism, and the requested width is capped to that budget. Requests share lanes by observed load; this is not tenant-fair admission. `0`: retain the global Rayon pool baseline. Pool creation failure logs a warning and falls back to the global pool | `2` | threads |
| `KOSHA_SEARCH_SEGMENT_BATCH_SIZE` | Minimum segments per Rayon task. `0` automatically coarsens tasks with active searches and runs tiny namespaces or single-task map/scoring passes inline. Explicit 1–64 overrides adaptive grain (larger values clamp to 64). The ordered WAND queue keeps highest-bound-first ordering with fewer workers. Independent of BM25 posting-block scoring | `0` | segments |
| `KOSHA_SEGMENT_LIVE_MAX_BYTES` | Limit on live segment memory (cached plus pinned by running searches). Searches wait for memory above it | 2 × `KOSHA_SEGMENT_CACHE_MAX_BYTES` (8 GiB) | bytes |
| `KOSHA_ADMISSION_TIMEOUT_MS` | How long a search waits for live memory before HTTP 429 | `15000` (`kosha_query::DEFAULT_ADMISSION_TIMEOUT`) | milliseconds |
| `KOSHA_SEARCH_DEADLINE_MS` | How long a search may run once it has asked for live memory (admission wait included) before HTTP 429. Checked after the kNN plan and before each segment is scored, so a search overruns it by at most the stage in progress. The queue and admission timeouts bound only the waits; this bounds how long a search on a starved pod keeps its scoring slot (`Searcher::with_search_deadline`). `0` disables it | `30000` | milliseconds |
| `KOSHA_ADMISSION_TENANT_SHARES` | `on` (or `true`, `1`) splits `KOSHA_SEGMENT_LIVE_MAX_BYTES` between tenants while they compete for it (#342, `kosha_query::MemoryLedger`). Live and reserved bytes are counted per tenant either way. When on, a tenant that has a search running and already holds more than its weighted share (the weights of `KOSHA_TENANT_LIMITS_FILE`, split over the tenants holding or waiting for live memory) is not admitted again while another tenant's search waits for memory within that tenant's own share, so the memory its searches free goes to that waiter first. A waiter asking for more than its share (for one, a search larger than the whole limit) holds nobody back. A tenant held back first evicts its own idle cached segments, and goes ahead if that brings it back under its share; otherwise its search waits and is shed with HTTP 429 after `KOSHA_ADMISSION_TIMEOUT_MS`. Work-conserving: it binds only while another tenant waits, so a lone tenant (or a pod serving only pre-#262 bare namespaces) keeps the whole limit, and a tenant with no search running is never held back. Any other value stops startup | `off` | `on` / `off` |
| `KOSHA_MAX_BODY_BYTES` | Largest accepted request body; HTTP 413 above it (`auth::max_body_bytes`) | `67108864` (64 MiB) | bytes |
| `_RJEM_MALLOC_CONF` | Options for the server's heap allocator, jemalloc (#785), e.g. `dirty_decay_ms:5000,muzzy_decay_ms:5000` to return freed memory to the OS sooner. Its background purge threads are always on. See `kosha_allocator_bytes` in docs/metrics.md | jemalloc defaults (10 s decay) | jemalloc option string |

A search the pod sheds gets HTTP 429 with `Retry-After: 1` and a JSON body
`{"error", "reason", "retry_after_ms"}`. `reason` is `search_queue_full` (the whole queue is
at `KOSHA_SEARCH_QUEUE_DEPTH`), `search_queue_timeout` (no slot within
`KOSHA_SEARCH_QUEUE_TIMEOUT_MS`), `tenant_queue_full` (the tenant is at
`KOSHA_SEARCH_QUEUE_DEPTH_PER_TENANT`), `search_hydration_limit` (the query needs more
segment data than one request may hydrate, `KOSHA_HYDRATE_REQUEST_MAX_BYTES`),
`memory_wait_timeout` (no live segment memory within `KOSHA_ADMISSION_TIMEOUT_MS`; a search waits
for memory before it queues for a scoring slot, so a search blocked on memory never holds a slot,
counted in `kosha_search_memory_wait_rejections_total`) or
`search_overloaded` (the search ran past
`KOSHA_SEARCH_DEADLINE_MS`, whose `error` then starts with `search overloaded: overloaded: search
deadline exceeded`, or another memory or hydration budget refused the search). `tenant_queue_full` is a tenant rejection: its body
also has `limit`, and it is counted in `kosha_tenant_rejections_total` (see Tenant limits
below). A search one of whose files is larger than `KOSHA_HYDRATE_REQUEST_MAX_BYTES` by
itself is also a 429, but with `reason` `query_exceeds_hydration_ceiling`, `retryable: false`
and no `Retry-After`: no retry can fetch that file (see docs/api/errors.md).

One tenant cannot use the queue bound to get another tenant's searches shed. When the queue
is at `KOSHA_SEARCH_QUEUE_DEPTH` and a search arrives from a tenant with at least two fewer
searches waiting than the tenant with the most, that tenant's newest waiting search is shed
(`search_queue_full`) and the arrival queues in its place. An arrival is itself shed with
`search_queue_full` only when its tenant already holds as large a share of the queue as any
other. This needs no configuration; `KOSHA_SEARCH_QUEUE_DEPTH_PER_TENANT` additionally caps
each tenant before the queue is full.

## Tenant limits

Per-tenant quotas and rate limits (#341, `tenant_limits.rs`). Without a limits file or billing
plan limits, nothing is limited. Limits are enforced per pod: query limits on the
pod that serves the search, write limits on the pod that executes the write (the ingest pod; a
query pod forwards writes first). Operator traffic (the admin and internal service credentials)
is never limited. Rate and concurrent-query limits return HTTP 429 with `Retry-After` and a
machine-readable reason. Under the v1 API contract (#350), quotas return 403 and body limits
return 413; neither is retryable. See [guarantees.md](guarantees.md#per-tenant-limits-opt-in)
for the response details.
Each refusal is counted in `kosha_tenant_rejections_total` (see `metrics.md`). A query pod
relays a write refused by the ingest pod unchanged: the same status, `Retry-After` and body.
A search shed by `KOSHA_SEARCH_QUEUE_DEPTH_PER_TENANT` is answered and counted the same way,
with `reason` `tenant_queue_full`, whether or not a limits file is set.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_TENANT_LIMITS_FILE` | JSON file of plans and per-tenant overrides (format below). A file that cannot be read or parsed at startup stops the pod | unset (no limits) | path |
| `KOSHA_TENANT_DEFAULT_PLAN` | Plan for tenants without one of their own; overrides the file's `default_plan`. Requires `KOSHA_TENANT_LIMITS_FILE` | file's `default_plan` | plan name |
| `KOSHA_TENANT_LIMITS_RELOAD_SECS` | How often the file is re-read. A reload that fails keeps the previous limits. `0` never reloads | `30` | seconds |
| `KOSHA_DEFAULT_TENANT_CONCURRENT_QUERIES` | Built-in per-tenant concurrent search cap layered underneath billing plans and `KOSHA_TENANT_LIMITS_FILE` (#989). `0` disables | `32` | searches |
| `KOSHA_DEFAULT_TENANT_QPS` | Built-in per-tenant query-rate cap layered underneath billing plans and `KOSHA_TENANT_LIMITS_FILE` (#989). `0` disables | `2000` | queries/sec |

The file:

```json
{
  "default_plan": "standard",
  "plans": {
    "standard": {"qps": 50, "concurrent_queries": 8, "write_docs_per_sec": 2000,
                 "write_bytes_per_sec": 16777216, "namespaces": 100,
                 "docs_per_namespace": 10000000, "bytes_per_namespace": 10737418240,
                 "vector_dims": 4096,
                 "max_body_bytes": 33554432, "weight": 1}
  },
  "tenants": {"acme": {"plan": "standard", "qps": 200, "weight": 4}}
}
```

A tenant's limits are its plan's (its own `plan`, else the default plan) with its `tenants`
fields laid over them. A tenant with no plan and no entry is unlimited, and so is any field
left out. An unknown key anywhere in the file, including in a `tenants` entry, is an error: at
startup it stops the pod, and a reload keeps the previous limits.

| Field | Limits | Checked |
| --- | --- | --- |
| `qps` | Searches per second; the bucket holds one second's worth | each search, after authentication |
| `concurrent_queries` | Searches in flight at once | each search |
| `write_docs_per_sec` | Documents per second in index and replace requests. A batch bigger than one second's worth is admitted from a full bucket and paid for afterwards | each index or replace |
| `write_bytes_per_sec` | Request body bytes per second on write routes | each write request |
| `max_body_bytes` | Largest request body, under the pod-wide `KOSHA_MAX_BODY_BYTES` | each authenticated tenant request |
| `namespaces` | Namespaces the tenant holds (shards not counted; a branch is a namespace and counts) | namespace creation, branch creation, and a write that would auto-create one |
| `docs_per_namespace` | Documents in a namespace: committed and not deleted plus not yet flushed. An unflushed upsert of an existing id counts twice until flushed | each index or replace |
| `bytes_per_namespace` | Estimated bytes of owned segments plus the unflushed tail and incoming documents (after embedding), summed across shards | each index or replace |
| `vector_dims` | Widest vector a document may carry, supplied or produced by native embedding | each index or replace |
| `weight` | Permits per round-robin turn in the search queue (default 1) | search admission |

Billing accounts in the control store select a tenant's billing plan defaults. Operator
overrides remain in this file. Rate buckets are per pod, not shared across replicas.

The storage quota is an admission estimate, not a hard cap on object-store usage. It counts
live manifest segments owned by the namespace once (not segments inherited by a branch).
It does not subtract deleted or replaced data until compaction reclaims it, and the actual
segment storage after indexing can exceed the estimate. Enabling it requires looking up segment
sizes at ingest, including listing the namespace's objects on S3; a size lookup failure returns
503 rather than treating the namespace as empty.

## Query and relevance

Read once in `crates/kosha-query/src/lib.rs`.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_BM25_STATS` | Server-wide BM25 statistics scope: `namespace` or `segment` (debugging). A request's `bm25_params.stats` overrides it | `namespace` | enum |
| `KOSHA_RANGE_PRUNE_SKIPS_BM25_STATS` | Skip hydrating and opening range-pruned segments solely for namespace-wide BM25 `df` statistics (#702); set to `0`/`off` to force cross-history `df` | `on` | flag |
| `KOSHA_EXACT_TOTAL_HITS` | Default for `exact_total_hits` when a request omits it | off | flag |
| `KOSHA_TOTAL_HITS_CAP` | Default `total_hits` cap (`relation: gte` above it). `0` is treated as `1` | `10000` | hits |
| `KOSHA_MAX_RESULTS` | Hard cap on `max_results` and `from + max_results` (HTTP 400 above it, #989). `0` disables | `10000` | hits |
| `KOSHA_MAX_KNN_K` | Hard cap on `knn.k` (HTTP 400 above it, #989). `0` disables | `10000` | hits |
| `KOSHA_MAX_KNN_NUM_CANDIDATES` | Hard cap on `knn.num_candidates` (HTTP 400 above it, #989). `0` disables | `10000` | postings |
| `KOSHA_MAX_AGG_BUCKETS` | Hard cap on `terms.size` and `composite.size` (HTTP 400 above it, #989). `0` disables | `10000` | buckets |
| `KOSHA_REGEX_MAX_LEN` | Maximum byte length accepted for a `regex` filter pattern (#813); patterns longer than this return HTTP 400 | `1024` | bytes |
| `KOSHA_TWO_TIER_QUERY` | Set to `exact` to try head-only certification on eligible v8 BM25 queries (#387); when off or uncertified, read full postings | off | enum |

## kNN / vector search

Send sibling embeddings together in a [native vector msearch](research/vector-msearch.md)
to share eligible reads, decoded records and document norms. Norm reuse requires
[batched exact windows](research/exact-vector-windows.md). Separate HTTP searches
use independent batch state.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_KNN_GLOBAL_BUDGET` | Treat `knn.num_candidates` as one probe budget for the whole query. `0`, `false` or `off` gives each segment its own budget (old behavior) | on | flag |
| `KOSHA_KNN_SEGMENT_NPROBE` | Experimental coarse routing for unfiltered single-vector kNN. Probe the nearest N summarized segments plus all segments without usable summaries. `0` disables pruning. A smaller N can lower recall | `0` | segments |
| `KOSHA_KNN_BUDGET_FRACTION` | Lower bound on the probe budget, as a fraction of the namespace's centroids. Must be > 0 | `0.05` | fraction |
| `KOSHA_KNN_BUDGET_MAX_CAP` | Ceiling on that lower bound. A larger explicit `num_candidates` is still honored | `20000` | centroids |
| `KOSHA_KNN_RABITQ_BUDGET_FRACTION` | Experimental (codes-scan kNN). Share of a RaBitQ column's postings a kNN probes, in `(0, 1]`, capped by the request's hydration byte ceiling; candidates are scored from the 1-bit codes and the shortlist rescored exactly. Unset, empty or out of range: off, and RaBitQ columns are budgeted with every other column by `KOSHA_KNN_BUDGET_FRACTION`. Read once in `crates/kosha-query/src/lib.rs` | unset (off) | fraction |
| `KOSHA_TERM_MAXIMA_PLAN` | Experimental (G5b). `1`/`true`: plan the namespace-wide top-k floor from segments' `term_maxima.bin` sidecars (see `KOSHA_SEGMENT_TERM_MAXIMA`): a segment that has one gets its BM25 `df` (head terms) and score ceiling without being opened, and a segment whose ceiling is below the floor is skipped unopened when its hit count needs no open (one present term with an exact count, no deletes, no filter; or the capped count budget already spent). On an S3-backed query node (G5c) the sidecars are fetched (once; a missing one is remembered) after the footers, and the scoring files of a segment with a sidecar are fetched only when the search opens it, so a skipped segment is never hydrated. Results are identical either way. Read in `crates/kosha-query/src/lib.rs` and `crates/kosha-server/src/main.rs` | unset (off) | flag |
| `KOSHA_TERM_MAXIMA_CACHE_BYTES` | Byte cap of the query node's cache of parsed `term_maxima.bin` sidecars (`KOSHA_TERM_MAXIMA_PLAN`); oldest entries are evicted first | `67108864` (64 MiB) | bytes |
| `KOSHA_KNN_NAMESPACE_CENTROIDS` | Query consumption defaults on; `0`, `false` or `off` rolls back to per-segment planning. Production remains opt-in: explicitly set `1`, `true` or `on` on indexers/standalone servers to maintain directories. Production reads offsets only for new segments but parses, serializes and uploads the full directory synchronously on publication; staged rollout is recommended. Eligible unfiltered cosine queries retain the ordinary candidate fraction floor, boundary ties and tombstone widening. Missing, stale, invalid, legacy or incompatible metadata uses the ordinary planner. Existing valid format-1 metadata remains supported. Missing/invalid directories are negative-cached for 30 seconds across manifest changes (bounded by cache eviction); newly available metadata may take that long to be discovered. | queries on; production off | flag |
| `KOSHA_SHARDED_KNN_CENTROIDS` | Load each shard's validated `namespace-centroids.v1.json`, matched against its manifest version, and merge routing across shards. Missing or incompatible shard metadata falls back to per-segment planning. `0`, `false` or `off` disables this path. Requires namespace centroid query routing. | on | flag |
| `KOSHA_INGEST_PLACEMENT` | Multi-pod shard lease placement (sharding v2 P2-2): `off` keeps lazy single-pod lease acquisition; `rendezvous` heartbeats this ingest pod into `kosha.ingest_members` and assigns shard namespaces (`.../_shard-XXXX`) by rendezvous (HRW) hashing over live members. Unsharded namespaces keep lazy acquisition. | `off` | `off` \| `rendezvous` |
| `KOSHA_INGEST_ADVERTISE_ADDR` | Reachable HTTP(S) base URL advertised by this ingest pod in `kosha.ingest_members` and `kosha.writer_leases.holder_address` (for example `http://kosha-ingest-0.kosha-ingest-headless:8080`). Falls back to `{scheme}://{POD_IP}:{KOSHA_HTTP_PORT}` when unset (sharding v2 P2-2). | unset | URL |
| `KOSHA_INGEST_HEARTBEAT_MS` | Interval at which an ingest pod refreshes its row in `kosha.ingest_members` and reconciles rendezvous shard leases when `KOSHA_INGEST_PLACEMENT=rendezvous` (minimum `250`, TTL is `3x` this interval; sharding v2 P2-2). | `5000` | ms |
| `KOSHA_WRITE_FORWARDING` | Cross-pod shard forwarding (`on` / `off`, sharding v2 P2-3): when `on`, an ingest pod receiving writes, conditional writes, `/exists`, deletes, or flushes for a shard owned by another ingest pod forwards that shard slice to the leaseholder's `POST /internal/v1/shard-write` (retrying `409 not_leaseholder` internally). | `off` | `off` \| `on` |
| `KOSHA_WRITE_TRACE_MS` | A write request logs one `write-trace` line (`kind`, `total_ms`, `lock_wait_ms`, `lock_hold_ms`, `fetch_ms`, `fetch_bytes`, `fetch_locked_ms`, `fetch_locked_bytes`, `fetches_locked`, `segments_hydrated`, `resolve_retries`; perf branch: `hold_id_lookup_ms`, `hold_segment_scan_ms`, `hold_wal_append_ms`, `hold_apply_ms`, `hold_publish_ms`, `hold_segment_write_ms`, `hold_other_ms`, `hold_segments`; `rid`) when its total, its namespace write-lock wait or hold, or its fetch time reaches this, and always when it fetched under a lock. The same figures feed the `kosha_write_lock_*` / `kosha_write_fetch_*` metrics (`docs/metrics.md`). `0` logs every write request. Read once at startup (`ingest_stats.rs`); unparseable falls back to the default | `1000` | ms |
| `KOSHA_SHARD_SPLIT` | Enable online splitting of a non-empty unsharded namespace into `N` shards via `POST /v1/namespaces/{ns}/shards` (sharding v2 P3-4). Off by default, keeping non-empty resharding refused. | `off` | `off` \| `on` |
| `KOSHA_SHARD_GROW` | Enable online shard-count growth (`N -> N'` where `N' > N`, shrinking stays refused) via `POST /v1/namespaces/{ns}/shards` (sharding v2 P4-1). Off by default. | `off` | `off` \| `on` |
| `KOSHA_KNN_EXACT_THRESHOLD` | A filtered kNN with at most this many filter-passing documents namespace-wide scores every passing document's vector exactly instead of probing (#252). `0` disables exact filtered kNN | `50000` | documents |
| `KOSHA_KNN_EXACT_FRACTION` | A segment where at most this fraction of documents pass the filter is searched exactly too (#252) | `0.01` | fraction |
| `KOSHA_KNN_EXACT_MAX_BYTES` | Maximum exact-vector bytes (`passing * dim * 4`) a filtered kNN query brute-force scans before switching to SPFresh ANN probing (#986). `0` disables the byte cap | `16777216` (16 MiB) | bytes |
| `KOSHA_KNN_ADAPTIVE_EXACT_MAX_BYTES` | Experimental. Permit a sparse filtered query over the ordinary exact cap when both raw vectors and missing coalesced sidecar reads fit this query-wide limit and the hydration ceiling. Uses the exact threshold and fraction, and compares missing bytes and GETs with an average cold ANN probe. Requires global budgeting and the legacy cost model off. A missing planned range fails the segment. Set to `100663296` for a 96 MiB trial. | `0` (off) | bytes |
| `KOSHA_KNN_FILTERED_GLOBAL_RESCORE` | Experimental. Enable global rescoring for filtered single-vector cosine searches. Applies deterministic bounds to f32 and strict i8 segments, bypassing the optional rescore cap. With more than twice k quantized survivors, resolve the leading estimates first and tighten the cutoff. Missing final scores fail the segment. Other encodings and unsupported metrics keep per-segment scoring. Probe depth still controls ANN recall. | off | bool |
| `KOSHA_KNN_BATCH_EXACT_READS` | Experimental. Batch sparse sidecar reads for plain filtered kNN on S3. Up to 256 coalesced ranges and 32 MiB per window, subject to existing hydration limits. Leaves exact/ANN selection unchanged. Compare `knn_exact_fetch_ms`, `knn_exact_local_ms` and `vector_dispatches` with physical GETs in logs. | off | bool |
| `KOSHA_COMPACT_VECTOR_INDEX_BYTES` | Maximum packed vector bytes per searcher for filtered global probes of sparse f32 and f16 fields. Capped at one eighth of the live memory watermark. Set to 0 to disable. See [sparse vector indexes](research/sparse-vector-indexes.md) | `536870912` | bytes |
| `KOSHA_KNN_BATCH_READS` | Experimental. During global kNN rescoring on S3, group cold initial posting reads across up to 64 segments at a time. Each segment contributes at most 8 postings within 1 MiB. Larger reads and later refills use the per-segment path. Respects `KOSHA_RANGED_GET_CONCURRENCY` and existing hydration budgets. Independent of deferred metadata. Compare `vector_dispatches` (range batches) and `knn_rescore_ms` in timings with `vector_gets` in search logs. Separate objects still require separate GETs. | off | bool |
| `KOSHA_KNN_DEFER_METADATA` | Experimental. On S3-backed pure vector searches, resolve document IDs and offsets only through `min(k, from + max_results)` and include all ties at that score. Empty pages skip resolution. The total still counts up to `k` hits. Token, phrase and span filters still load their inverted index and postings before planning. Other eligible queries skip the text index. ID filters in either filter tree, hybrid searches, custom sorting, cursors, grouping, and aggregations keep the regular path. The late fetch shares the request budget. Search timing logs add `knn_offset_segments`, `knn_offset_bytes`, and `knn_offset_ms` when readers need offsets. The time is part of materialization. | off | bool |
| `KOSHA_KNN_SHARED_READS` | Experimental. Share concurrent S3 vector GETs for identical immutable paths, offsets and lengths on one replica. Each request retains its hydration limit and scoring. Search timing logs report `vector_shared_gets` and `vector_shared_kb` when a request reuses reads. | off | bool |
| `KOSHA_KNN_EXACT_COST_MODEL` | Experimental (#465): pick exact or probed per segment by estimated bytes read instead of `KOSHA_KNN_EXACT_THRESHOLD` / `KOSHA_KNN_EXACT_FRACTION` (a threshold of `0` still disables exact) | off | `1` / `true` / `on` |
| `KOSHA_KNN_COST_POSTING_OVERHEAD_BYTES` | Cost model's fixed cost of one posting fetch, in bytes of sequential read | `4096` | bytes |
| `KOSHA_KNN_GLOBAL_RESCORE` | Experimental (#381). `1`, `true` or `on`: a kNN query (filtered or not) collects every segment's candidates with their error bounds, computes the `k`-th lower bound across the namespace, and rescores only the quantized candidates whose upper bound reaches it, reading f32 vectors from `doc_vectors.bin` locally or by ranged read. Candidates with no readable exact vector keep their estimate and their segment is counted in `knn_degraded_segments` (the default path fails such a segment instead). A filtered kNN collects only documents its filters (top-level and `knn.filter`) accept, with the default path's refill rule; segments the exact plan (#252) chose are still scored exactly. `limit_per`, late-interaction and `knn.scoring` override kNN keep the default path. A failed ranged read of `doc_vectors.bin` is never retried as the whole file. (Every kNN hydrates the `doc_vectors.bin` header of each segment whose queried column is quantized, with the scoring files, by range.) | off | flag |
| `KOSHA_KNN_GLOBAL_RESCORE_MAX` | Experimental. With `KOSHA_KNN_GLOBAL_RESCORE`, the most quantized candidates one query reads exact vectors for. Without it every candidate the error bounds cannot rule out is rescored, which can be a large share of all candidates when estimates are close together. With it only the best by estimate are rescored and the rest dropped, so the result is no longer guaranteed by the bounds. `0` or unset: no cap | unset | count |
| `KOSHA_KNN_RESCORE_STATS` | Experimental (#381), observability only. `1`, `true` or `on`: log `knn_seg_quantized=` / `knn_seg_unrescored=` for the default per-segment path (`knn_seg_unrescored` counts segments that returned estimates as final, which only `KOSHA_VECTOR_RESCORE_FACTOR=0` does) and, when the global pass did not run, `knn_rescored=` for candidates rescored exactly from `doc_vectors.bin` (whole or by range). The `search timing:` line is printed only for slow searches unless `KOSHA_SLOW_SEARCH_LOG_MS=0`. Results are unchanged. Implied by `KOSHA_KNN_GLOBAL_RESCORE`, whose global pass already logs its own `knn_rescored=` | off | flag |
| `KOSHA_KNN_I8_BOUND` | Error bound of an i8 vector entry under `KOSHA_KNN_GLOBAL_RESCORE` (#381; read in `kosha-segment`): `strict` (`scale / 2 * ‖q‖₁`, guaranteed) or `probabilistic` (`1.9 * scale * ‖q‖₂ / √12`, not guaranteed, much tighter at high dimension) | `strict` | mode |
| `KOSHA_KNN_FILTER_BUDGET_MAX_SCALE` | Most a filtered kNN widens the global probe budget by (`1 / selectivity`, #252) | `8` | multiplier |
| `KOSHA_KNN_PRUNED_SELECTIVITY_MAX_WIDEN` | Most a filtered kNN's selectivity may be widened for the segments it does not probe (footer-pruned, nothing passes, or exact by the 1% rule; #252). `1` measures the selectivity over the probed segments only, so a filter concentrated in a few segments probes them as the same documents would in their own namespace. `R > 1` uses `min(s_probed, max(s_unpruned, s_probed / R))`: up to `R` times the postings for such filters (still under `KOSHA_KNN_FILTER_BUDGET_MAX_SCALE`); `8` makes them examine as many passing candidates as an unpruned plan. Measured on 32K clustered vectors, matches in 2 of 8 segments: recall@10 0.765 / 0.915 / 0.993 at 5 / 10 / 20 postings for `1` / `2` / `8`. Below 1 or unparseable: `1` | `1` | multiplier |
| `KOSHA_KNN_RELATIVE_CUTOFF_EPS` | Experimental (#384). Unfiltered kNN probes a posting only if its rank score is at most `(1 + eps)` times the best posting's score (SPANN's relative cutoff), never fewer than `KOSHA_KNN_RELATIVE_MIN_PROBES` postings and never more than the fixed budget. While on, each such search reports which rule set its cutoff (`timings.knn_cutoff_rule` and `knn_cutoff_rule=` on the `search timing:` line, which prints only for slow searches unless `KOSHA_SLOW_SEARCH_LOG_MS=0`: `budget`, `eps`, `floor` or `zero_best`). Unset, empty, negative or unparseable: off | unset (off) | ratio |
| `KOSHA_KNN_RELATIVE_MIN_PROBES` | Experimental (#384). Fewest postings the relative cutoff may leave a query with | the query's `num_candidates` | postings |
| `KOSHA_KNN_PROBE_RADIUS_ALPHA` | Weight of a posting's selected radius in its rank score `max(0, d(q, c) - alpha * radius)`, used by the global cutoff and each segment's probe order. `0` (default since #458) ranks by raw centroid distance; `1` restores the full radius weight. On 10M MS MARCO at the 5% budget, `0` gave tie-tolerant recall@10 0.971 vs 0.833 for `1` at the same postings probed. Pick by corpus and budget (DEC-3203): on a 988k-vector legal corpus with many near-duplicates, `0` gave tie-tolerant recall@10 0.99 vs 0.82 while probing a quarter of the postings (outlier members inflate max radii, so most `alpha=1` scores clamp to 0); at very thin budgets (`num_candidates` 1 on the synthetic relevance fixture) `1` finds neighbours in diffuse postings that `0` misses. Decover's stage and prod also set `0` explicitly (`k8s/*/configmap-patch.yaml`) | `0.0` | weight |
| `KOSHA_KNN_BOUND_STOP_ALPHA` | Experimental (#384). Per-query early termination inside each segment's budgeted kNN probe: skip a posting when the segment's k-th guaranteed similarity so far (exact on f32 columns, `estimate - error` on RaBitQ ones) is at least `alpha x` the best cosine similarity any member of the posting can have, from the angle triangle inequality on its centroid distance and stored radius. `1` skips only postings that cannot change the segment's top k on f32 columns (on RaBitQ columns the `estimate - error` floor holds with ~94% confidence per estimate, so rare misses are possible); `< 1` trades recall for fewer postings. Off for pre-radius sidecars, i8 columns and quantized columns without local exact rescoring. The fixed budget stays the cap. The `knn_bound_skips=` counter also includes [certified warm posting skips](research/adaptive-vector-probes.md) even when this experiment is off. Unset, `0` or invalid = off. Read once in `crates/kosha-segment/src/lib.rs` | unset (off) | ratio |
| `KOSHA_KNN_PROBE_RADIUS` | Experimental (#458). Selects `max`, `p90`, or `p50` member distance for probe ordering only, not for safe pruning. With `max` or missing quantiles, ordering is unchanged: max radius (zero on pre-radius versions) with global budgeting, raw centroid distance with per-segment budgeting | `max` | enum |
| `KOSHA_KNN_PLAN_I8` | Two-stage kNN planning. A unit-norm vector column keeps i8 codes of its centroids in memory (built at load, about a quarter of the f32 centroids' bytes, no on-disk change); a query first bounds every centroid's rank score from the codes, then scores in f32 only the centroids that could be inside the probe budget. The bounds are guaranteed, so the plan (cutoff, postings probed, their order) and the results are identical to scoring every centroid. `0`, `false` or `off` loads no codes and scores every f32 centroid. `knn_plan_exact_centroids=` on the `search timing:` line counts the f32-scored centroids. Read once in `crates/kosha-segment/src/lib.rs` | `1` | flag |
| `KOSHA_KNN_SEGMENT_PRUNE` | kNN segment pruning (#253). A unit-norm vector column keeps, in memory, a spherical cap holding all its centroids (built at load, no on-disk change); from it a query gets a guaranteed floor under every posting's rank score in that segment. The plan scores the segments with the lowest floors until they hold the probe budget, then leaves out unscored every segment whose floor is above the budget-th score found, since none of its postings can be probed. The plan (cutoff, postings probed, their order) and the results are identical to scoring every segment; it saves centroid scoring when segments hold spatially coherent vectors. `0`, `false` or `off` plans every segment. `knn_plan_exact_centroids=` on the `search timing:` line drops when segments are left out. Read once per searcher in `crates/kosha-query/src/lib.rs` | `1` | flag |
| `KOSHA_LATE_INTERACTION_NPROBE` | Token-index postings probed per query token by a late-interaction (`knn.vectors`) search, before candidates are re-scored exactly (#205) | `16` | postings |
| `KOSHA_LATE_INTERACTION_POSTINGS_CACHE_MAX_BYTES` | Decoded late-interaction token-index (`multivec.{i}.ivf`) postings LRU, per open segment, separate from the single-vector one; resident bytes count toward the query pod's live-bytes watermark like other postings caches; `0` disables (#205) | `33554432` (32 MiB) | bytes |
| `KOSHA_DEFAULT_CONSISTENCY` | Consistency of a search that does not ask for one: `strong` (also search acknowledged but unindexed writes) or `eventual` (indexed segments only), #255. Unset: `strong`, except on a query pod without `KOSHA_INTERNAL_API_KEY`, which defaults to `eventual` | unset | enum |
| `KOSHA_STRONG_PUBLICATION_WAIT_MS` | How long a strong search waits for the writer's unindexed tail and the node's manifest to agree on a version (a publication in flight) before it serves the published manifest and sets `diagnostics.consistency_fallback`, #690 | `2000` | u64 |
| `KOSHA_TAIL_FETCH_TIMEOUT_MS` | Query pods: timeout of the fetch of the ingest pod's unindexed tail for a strong search (#255) | `10000` | ms |
| `KOSHA_INLINE_TAIL_SCAN_MAX_DOCS` | Maximum unindexed tail size eligible for zero-disk inline in-memory scanning on filter-only / `match_all` / `ids` / sorted strong queries (`0` disables inline scanning and always materializes a transient segment, #703) | `50000` | documents |
| `KOSHA_MAX_UNINDEXED_BYTES` | Per-namespace cap on acknowledged but unindexed writes; past it `/index` and `/replace` return 429 with `retry-after` (#255), unless the write sets `"disable_backpressure": true` (#819). `0` disables | `2147483648` (2 GiB) | bytes |
| `KOSHA_MAX_UNINDEXED_DOCS` | Per-namespace cap on unindexed documents, as above (#255) | unset | documents |
| `KOSHA_MAX_PUBLICATION_LAG_MS` | Writer pods: bound on how far a namespace's published manifest may trail the writes this pod acknowledged. Past it, `/index` and `/replace` to that namespace return the same retryable 429 (`details.reason: "publication_backlog"`, `retry-after: 1`) and the namespace is queued for publication. A namespace is past the bound when its oldest unpublished change is older than this, or when its segments not yet in S3 would take longer than this to upload at the rate its last upload achieved. The default is the SDKs' per-attempt request timeout (30 s, `clients/conformance/RETRY.md`): `flush()` waits for the whole backlog to publish, so it stays inside one attempt. A publication pass that takes longer than this logs a WARN whether or not the bound is on. `0` disables the refusal | `30000` | milliseconds |

## Warmup

Query pods warm the listed namespaces before `/readyz` passes. Needs **s3**. Read in
`AppState::new`.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_WARMUP_NAMESPACES` | Comma-separated namespaces to prefetch at boot. The manifest refresher also prefetches a new version's scoring set for them before swapping it in | empty (no warmup, ready at once) | list |
| `KOSHA_WARMUP_POSTING_BLOBS` | Also prefetch posting blobs (plus whole `inverted.idx` for blocked segments), doc stores and vector indexes, not only the scoring set | on | flag (default on) |
| `KOSHA_WARMUP_BACKGROUND_DEEP` | Two-stage boot warm-up: gate `/v1/readyz` only on `FileClass::Scoring` (`footer.json`, `doc_store.offsets`, `inverted.prefix` / legacy `inverted.idx`), then warm `Postings`, `DocStore`, and `Vectors` asynchronously after the pod is Ready (`warm.rs`). Set `0`/`off` to run every class synchronously before `/readyz` | on | flag (default on) |
| `KOSHA_WARMUP_HYDRATE_SEGMENT_CACHE` | Also open the segments into the in-memory segment cache | on | flag (default on) |
| `KOSHA_WARMUP_USAGE` | Usage-driven warming (#213): track reads, persist the warm set and warm it at boot. Off leaves only `KOSHA_WARMUP_NAMESPACES` (`warm.rs`) | on | flag (default on) |
| `KOSHA_WARMUP_BUDGET_BYTES` | Ceiling on the bytes warming keeps local (the boot pass, then boot plus every re-warm). Accepts a `K`/`M`/`G`/`T` suffix | unset (unlimited) | bytes |
| `KOSHA_WARMSET_TOP_NAMESPACES` | Hottest namespaces kept in the warm set | `8` | namespaces |
| `KOSHA_WARMSET_TOP_SEGMENTS` | Hottest segments kept per warm namespace | `512` | segments |
| `KOSHA_WARMSET_MIN_HITS` | A namespace below this decayed read count is not warmed | `1.0` | reads |
| `KOSHA_WARMSET_PERSIST_SECS` | How often the warm set is persisted; `0` disables | `60` | seconds |
| `KOSHA_RECALL_SAMPLE_RATE` | Share of pure-kNN searches re-run exactly in the background, one at a time, to feed the `kosha_knn_recall_*` metrics (#805). `0` turns sampling off | `0` | 0..=1 |
| `KOSHA_NAMESPACE_IVF` | G4 step 1, experimental: stable row ids (assigned at publish, kept by compaction), the on-demand namespace vector index build (`POST /v1/admin/namespace-ivf`) and shadow kNN reads (served results unchanged), for namespaces whose schema sets `vector_index.mode = "shadow"`. Off: the setting is stored but nothing is assigned, built or shadowed | off | `1`/`true`/`on` |
| `KOSHA_IVF_SHADOW_SAMPLE_RATE` | Fraction of qualifying kNN searches the namespace index shadow replays (`KOSHA_NAMESPACE_IVF`), picked evenly and deterministically (`floor(n x rate)` of the first `n`). Not picked: `kosha_ivf_shadow_queries_total{outcome="unsampled"}` | 1 (every one) | 0 to 1 |
| `KOSHA_IVF_SHADOW_QUERY_FETCH_BYTES` | Most index bytes one shadow sample may fetch to local disk, priced before it runs from the index's resident top level (whole cell files). Never below the index's largest cell pair (`.bin` + `.f32`), the atomic fetch unit, so every cell can be fetched. A probe needing more is skipped whole (`kosha_ivf_shadow_skips_total{reason="query_budget"}`) and fetches up to this much of its best cells for later probes (`kosha_ivf_shadow_warmed_bytes_total`) | 0 (= the largest cell pair) | bytes |
| `KOSHA_IVF_SHADOW_IO_SHARE` | Most of wall time the shadow may spend working (fetching, reading local index files or served segment vectors, scoring): after each sample it waits `elapsed x (1 - share) / share` before the next (`reason="share"`). This limits the fraction of served queries that overlap shadow work (~share), not how much an overlapped query slows: at 0.05 p50 and p90 are protected, p95 is at the edge, p99 is not. 0: never run; 1: no wait | 0.05 | fraction 0 to 1 |
| `KOSHA_IVF_SHADOW_DISK_BYTES` | Local disk for shadow index files over all loaded indexes. An index whose bytes exceed it is never shadowed (`reason="index_too_large"`; a 1M x 384-d index is ~1.95 GB). Only unpinned files of superseded generations (a newer generation of the same field was loaded) are ever deleted, oldest first and only when that makes room; otherwise the sample is skipped (`reason="disk"`), so shadowed indexes over the cap never evict each other in a loop. Without an object store nothing is deleted | 1073741824 (1 GiB) | bytes |
| `KOSHA_IVF_SHADOW_THREADS` | Shadow worker threads (bounded queue of 8 jobs; a full queue or a search waiting for a scoring slot drops the job) | 1 | 1 to 8 |
| `KOSHA_WARM_HINT_TTL_SECS` | A `hint_cache_warm` for a namespace within this long of the last one starts no second warm pass | `60` | seconds |
| `KOSHA_QUERY_POOL` | `pinned` marks a query pod as part of the pinned pool (#808): it registers in `kosha.pinned_members`, holds its rendezvous-assigned pinned namespaces 100% local (exempt from LRU eviction and warm budgets), pre-warms new segments before manifest switch, releases cache on unpin, and never forwards searches | unset (shared pool) | `pinned` |
| `KOSHA_PINNED_POOL_URL` | On shared query pods, fallback URL where searches of pinned namespaces are forwarded when no live pods are registered in `kosha.pinned_members`. Without a scheme it takes the pod's internal scheme (`https` under internal TLS). The search is served locally if the pinned pool is unreachable | unset (uses live `kosha.pinned_members` only) | URL or `host:port` |
| `KOSHA_PINNED_HEARTBEAT_MS` | How often a pinned-pool pod heartbeats into `kosha.pinned_members` and reconciles its assigned pinned namespaces (#808); member TTL is 3× this interval (minimum 250 ms) | `5000` | milliseconds |
| `KOSHA_PINNED_ADVERTISE_ADDR` | Reachable HTTP(S) base URL advertised by a pinned-pool pod in `kosha.pinned_members` for rendezvous routing (#808). Defaults to `{scheme}://{POD_IP}:{KOSHA_HTTP_PORT}` when `POD_IP` is set | unset (derived from `POD_IP`) | URL |
| `KOSHA_PINNED_POD_CAPACITY_BYTES` | Usable disk cache capacity advertised by a pinned-pool pod for `409 conflict` over-commit checks (#808). Accepts a `K`/`M`/`G`/`T` suffix; `0` falls back to `KOSHA_CACHE_MAX_BYTES` | `0` (`KOSHA_CACHE_MAX_BYTES`) | bytes |
| `KOSHA_PROXY_PROTOCOL` | PROXY protocol v2 requirement on the main HTTP listener (#807): `off` (default) or `v2` / `required` (drops connections without a valid PROXY protocol v2 header; extracts AWS VPCE ID TLV `0xEA`/subtype `0x01`) | `off` | `off` \| `v2` \| `required` |
| `KOSHA_PRIVATE_LISTEN_ADDR` | Optional dedicated PrivateLink listen address (e.g. `0.0.0.0:8443`, #807) that always enforces PROXY protocol v2 on every accepted connection while keeping the main listener free for probes, metrics, and public ingress | unset | `host:port` |
| `KOSHA_NETWORK_POLICY_CACHE_SECS` | Per-pod TTL for cached organization private network policies (`kosha.org_network_policies`, #807); policy updates apply across pods within this bound without restart (`0` disables caching) | `10` | seconds |
| `KOSHA_PRIVATE_NETWORK_CIDRS` | Client addresses that count as private: the AWS PrivateLink NLB subnets or the GCP PSC NAT subnet (#807). An unparsable entry fails startup | unset | comma-separated CIDRs |
| `KOSHA_PRIVATE_ONLY_TENANTS` | Static list of tenants whose tenant keys get 403 `private_network_required` unless the request arrives over PROXY protocol v2 or from `KOSHA_PRIVATE_NETWORK_CIDRS`. Setting it without CIDRs fails startup | unset | comma-separated tenants |
| `KOSHA_PRIVATE_CLIENT_IP_HEADER` | Header whose first entry is the client address for the private-network check, instead of the TCP peer. Set it only behind an in-VPC proxy that overwrites the header | unset (TCP peer) | header name |
| `KOSHA_REWARM_INTERVAL_MS` | How often a query pod polls its hot namespaces' manifest versions to re-warm a new version; `0` disables | `5000` | milliseconds |
| `KOSHA_ACCESS_HALF_LIFE_SECS` | Half-life of a read in the access counters that rank the warm set | `600` | seconds |
| `KOSHA_ACCESS_MAX_SEGMENTS` | Most segments the access tracker follows; past it the coldest tenth is dropped | `50000` | segments |

## Control plane

The control plane is in memory unless `DATABASE_URL` is set in a binary built with
**postgres**.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_POSTGRES_FALLBACK_ON_ERROR` | When `DATABASE_URL` is set but Postgres is unreachable at boot, fall back to the in-memory store instead of exiting. Emergency use only | off (exit) | flag |
| `KOSHA_PG_MAX_CONNECTIONS` | Postgres connections this process may hold for everything but leases: manifests, namespaces, API keys, organizations, usage and billing share this one pool (`kosha_control::pg_pool`). Two small pools are reserved apart and opened only where used: 2 connections for writer leases (ingest, indexer, standalone; both opened at startup and never closed, so an idle writer's next write does not have to win a slot from a full server), so a renewal never queues behind control-plane work, and 2 for hydration leases (query pods with `POD_IP`; one kept open, as a claim's 100 ms cannot afford a handshake), whose deadline abandons claims mid-statement and must not leave a busy connection to a manifest read. A process therefore holds at most this many + 2, whatever it is doing. Other connections open on demand and close after 60 s unused; never for their age, so a running pod does not hand a connection it uses back to a full server (where a pod waiting at startup would take it). An idle process holds what its periodic work and its last burst opened, within this budget (measured: two, plus the two lease connections on a writer). Size the server's `max_connections` to the sum over pods at their HPA maximum, plus migrations and admin sessions. The default covers one process's concurrent Postgres work: the control store is used under one mutex, and the key refresh, usage flush, billing scheduler and manifest refresher are serial loops | `4` | connections |
| `KOSHA_POSTGRES_BUSY_WAIT_SECS` | How long startup waits when Postgres answers but has no connection for this process (every slot taken, a role or database `CONNECTION LIMIT` reached, SQLSTATE class 53 or 57P03, or a read-only endpoint during failover). The pod logs each retry and stays not ready (it binds its port only after connecting), then exits as before once the wait is over. Any other failure (unreachable, wrong credentials, missing database, TLS) still fails after five attempts (about 8 s plus connect timeouts). The default is half the base manifests' 600 s startup-probe budget, leaving the other half for the manifest restore, and as long as the kubelet's longest restart back-off; raise the startup probe with it. `0`: do not wait | `300` | seconds |
| `KOSHA_PG_MIGRATION_LOCK_TIMEOUT_SECS` | How long the schema migration a process runs at boot (once per database) waits for its advisory lock, or a table lock, held by another session before failing with an error that names the wait (#854). On a schema `kosha.schema_migrations` records as current, which is every boot but the first of a build with new migrations, the migration reads that table and takes neither lock. A file is applied again only when its text changes, so a table dropped by hand is not recreated at boot: to recreate it, delete its migration file's row (`DELETE FROM kosha.schema_migrations WHERE name = '<file>.sql'`) and restart one pod. Without a bound, one session that holds the lock and never ends (a connection left open by a pod on a lost node) stalls every booting pod silently. `0` waits forever | `60` | seconds |
| `KOSHA_PG_STATEMENT_TIMEOUT_MS` | Per-statement execution bound (`SET statement_timeout`) applied to every session across Kosha's Postgres pools (`general`, `leases`, `hydration`). Prevents a stalled query or an abandoned hydration claim from pinning a pool connection indefinitely. Startup migrations lift this locally (`SET LOCAL statement_timeout = 0`) so lock waits are governed by `KOSHA_PG_MIGRATION_LOCK_TIMEOUT_SECS`. `0` disables | `30000` | milliseconds |
| `KOSHA_PG_LOCK_TIMEOUT_MS` | Per-statement lock-wait bound (`SET lock_timeout`) applied to every session across Kosha's Postgres pools (`general`, `leases`, `hydration`). Shorter than `KOSHA_PG_STATEMENT_TIMEOUT_MS` and the default 30 s writer-lease TTL so row lock contention between manifest CAS and lease renewals fails fast (`55P03`) instead of pinning `leases` connections or blocking writes. Startup migrations override this locally with `KOSHA_PG_MIGRATION_LOCK_TIMEOUT_SECS`. `0` disables | `10000` | milliseconds |
| `KOSHA_PG_IDLE_IN_TRANSACTION_TIMEOUT_MS` | How long a pooled Postgres session may sit `idle in transaction` (`SET idle_in_transaction_session_timeout`) before Postgres terminates it and releases any row or table locks it holds (e.g. `RowExclusiveLock` on `kosha.manifests` left open by a pod on a lost node). `0` disables | `30000` | milliseconds |
| `KOSHA_BOOT_RESTORE_CONCURRENCY` | Threads that restore manifests at boot, before the server listens (#847, `boot_restore.rs`): the S3 durability check on a writing role of the segments `KOSHA_BOOT_DURABILITY_SWEEP` selects (a LIST and a `_COMMIT` GET each, plus a re-upload of any segment that is not durable). Deletion vectors are not read at boot; each namespace loads them on first use (#858). All threads share the one S3 client and its connection pool. Progress is logged every 10 s and the total at the end. `1` makes one request at a time, the pre-#847 behaviour | `16` | threads |
| `KOSHA_MANIFEST_REFRESH_MS` | How often query pods poll for new manifest versions; `0` disables the refresher and pods check before every search (`manifest_follow.rs`) | `500` | milliseconds |
| `KOSHA_API_KEY_REFRESH_SECS` | How often API keys are reloaded from Postgres (`auth.rs`). Revocations made on another pod arrive with the next successful reload. A pod whose reloads keep failing refuses operator admin credentials once its snapshot is ten intervals old, until a reload succeeds; tenant keys keep working from the last snapshot | `30` | seconds |

Namespaces written before tenant scoping (#262) have bare ids that no tenant can reach; the
server lists them in a `WARN` at boot. `kosha-server migrate-namespace --from <bare> --to
<tenant>/<name>` moves one. It reads `DATABASE_URL`, the S3 variables, `KOSHA_DATA_DIR` and
`KOSHA_WAL_MODE` like the server does. See "Migrating pre-#262 namespaces" in
`k8s/README.md` for what it does and the staging/prod procedure.

## Usage metering

Off by default (#348). With `KOSHA_USAGE_METERING=on` a pod records usage events per tenant and
namespace and delivers them to the usage store: `kosha.usage_events` in Postgres (migration 005)
when `DATABASE_URL` is set in a binary built with **postgres**, otherwise an in-memory store that
is per pod and lost on restart (local development only).

What is recorded:

- A search that answers 200: `queries` (1), `bytes_returned` (the response body) and
  `bytes_fetched` (bytes it pulled from object storage, whole files and ranged reads alike; 0 for
  a warm or result-cached search). `bytes_fetched` measures cache misses and is for cost
  attribution, not billing.
- An accepted document write (`/documents`, legacy `/index` and `/replace`): `bytes_written`
  (each document's id plus every field's name and value, as submitted) and `documents_written`.
  Recorded on the pod that executes the write. A write with vectors also records
  `vector_dimensions_written`: each flat vector's dimension, plus dimension x tokens of each
  late-interaction bag, counted after server-side embedding (so a field the server embeds counts
  the vector it produced). A doc id repeated in one batch counts its last copy only.
- An applied delete by query (`POST /v1/namespaces/{ns}/delete`, legacy `/delete`):
  `documents_deleted` and `bytes_deleted`, the deleted documents' records in the doc store as
  stored (compressed when the doc store is; 0 for documents in segments written before
  `doc_store.offsets`). Nothing for a delete that matched nothing. The space itself comes back in
  `stored_bytes` once compaction rewrites the segments. Deleting a whole namespace or tenant is not
  a usage event: its deletion record (#347) and the end of its snapshots account for it.
- Once an hour, on a pod that accepts writes: `stored_bytes`, the object bytes of every segment
  the namespace's manifest references. Shards are added up under their root namespace; a segment
  a branch inherits is counted on the namespace that owns it. The WAL and superseded segments not
  yet garbage-collected are not included.
- With it, `vector_dimensions`: dimensions times vectors stored, `dim x count` over every vector
  column plus `dim x tokens` over every late-interaction field of the same segments. The numbers
  come from each segment's footer, read once per segment (from memory, the local disk or object
  storage) and kept for as long as a manifest lists the segment, so a snapshot reads nothing more.
  No format changed. A segment written before vector columns existed (#204) counts 0 until
  compaction rewrites it. The summary reports `vector_dimension_hours` and
  `vector_dimensions_latest`, like the stored-bytes fields.

`GET /v1/usage` (the caller's tenant) and `GET /v1/admin/usage[?tenant=]` (admin key) summarize the
raw events over `?from=&to=` (Unix seconds, `to` exclusive; default the last 30 days). The summary
adds `bytes_queried`, the billing meter for query volume: each search priced at its namespace's
`stored_bytes` snapshot current at that hour. `billable_bytes_queried` is the same with each search
counted on the curve of "Billing" (a 1.28 GB floor, discounts above 32 GB and 128 GB), and
`billable_bytes_written` sums each write request's billed bytes (a 10 KB floor and a batch discount),
which a write records next to `bytes_written`. It does not depend on what the search read, so it is
the same for whole-file, ranged and fully cached searches. `stored_byte_hours` is the sum of the
hourly snapshots in the window; an hour with no writer running has no snapshot and contributes
nothing (`stored_snapshots` counts the hours that did). `vector_dimensions_written` is summed.
With `KOSHA_DASHBOARD=on` the dashboard's **Usage** page shows the same summary for the pasted
key's tenant.

The summary also reports `documents_deleted` and `bytes_deleted`. The pipeline's own counters are
on `/metrics` (`kosha_usage_*`, see [metrics.md](metrics.md)).

Delivery: a request appends its event to a spool file and returns; a background thread sends
sealed spool files to the store and deletes each one after the store accepted it. The store ignores
an event it already has, so a resend after a crash counts once. Events survive a store outage (up
to the spool cap; beyond it they are dropped and counted in `pipeline.dropped_events` of the admin
route) and a process restart on the same disk. A host crash or a pod replaced with an empty disk
loses the events appended since the last flush.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_USAGE_METERING` | `on`, `true` or `1` turns usage metering on for this pod | off | flag |
| `KOSHA_USAGE_SPOOL_DIR` | Directory of the local event spool. Put it on a persistent volume to keep undelivered events across pod replacement. One directory per running pod: a starting pod takes over every spool file it finds, so two live pods sharing a directory lose events | `<KOSHA_DATA_DIR>/_usage` | path |
| `KOSHA_USAGE_SPOOL_MAX_BYTES` | Cap on undelivered events on disk; further events are dropped and counted | `268435456` | bytes |
| `KOSHA_USAGE_FLUSH_MS` | How often the spool is delivered to the store. Minimum 100 | `5000` | milliseconds |
| `KOSHA_USAGE_SNAPSHOT_TICK_MS` | How often a writer checks for namespaces without a `stored_bytes` snapshot this hour (one object listing per namespace per hour). Minimum 1000 | `300000` | milliseconds |

### Reconciling stored bytes with object storage

`GET /v1/admin/usage/reconcile` (admin key, on a pod with metering on) and the one-shot
`kosha-server reconcile-usage` compare each namespace's latest `stored_bytes` snapshot with what
object storage holds under the namespace's prefix: the S3 bucket, or `KOSHA_DATA_DIR` on a node
without one. They read listings only (one LIST page at a time, never an object body) and change
nothing.

A snapshot counts every object under `<namespace>/<segment>/` for the segments the manifest lists
and the namespace owns, shards added up under their root. The report puts each object under a
namespace's prefix in one class, so that the comparison is between like numbers:

- `referenced_bytes`: under a segment the manifest lists and owns. This is what is compared with
  `snapshot_bytes`. It includes superseded deletion bitmaps inside such a segment
  (`superseded_deletion_bytes`), which the snapshot also counts until segment GC removes them.
- `referenced_unmetered_bytes`: referenced by a branch's manifest and counted by no snapshot: a
  segment a branch still lists after the namespace that wrote it compacted it away, and a deletion
  bitmap a branch wrote for a segment it inherits.
- `orphaned_bytes`: referenced by no manifest. `retired_bytes` (a publish recorded dropping the
  segment; GC deletes it after `KOSHA_GC_GRACE`), `untracked_bytes` (no manifest ever listed it: a
  crashed flush, an upload not published yet) and `stray_bytes` (a file directly under the prefix).

`status` per namespace: `match` or `mismatch` (the difference against the tolerance),
`storage_without_snapshot` (objects, and no snapshot inside the window: storage nobody is metered
for), `snapshot_without_storage`, `deleted` (a deleted namespace, #347, whose prefix is empty; its
last snapshots are still in the window), `deleted_with_storage` (objects remain under a deleted
namespace's prefix; `deletion` carries the record), `snapshot_after_deletion` (a deleted namespace
snapshotted again in an hour that began after its deletion: a writer is still metering it) and
`empty`, plus `removed` and `held_by_branch` (below). Everything but `match`, `deleted`, `empty`,
`removed` and `held_by_branch` is out of tolerance. `control_plane` says whether the namespace is
`live`, `deleted` (a deletion record covers it) or `unknown`.

Deleting a branch and `migrate-namespace` write no deletion record, so such a namespace reads as
`unknown`. It is not a fault: its last snapshots stay inside the window for a while, and deleting a
branch keeps, under the deleted branch's prefix, the segments a descendant branch inherited from
it. An `unknown` namespace is therefore `removed` when its prefix is empty and `held_by_branch`
when every object under it is still listed by a branch's manifest (`referenced_unmetered_bytes`;
do not delete such a prefix by hand), provided its latest snapshot, if any, is stamped with an
earlier hour than the current one. A snapshot from the current hour says a writer may still be
metering it, and the row is judged like any other (`snapshot_without_storage`, `mismatch`); so is
one with orphaned objects (`storage_without_snapshot`). A namespace removed this way between the
top of the hour and the run is reported once for that reason. Prefixes the control
plane does not list are found by listing the storage root and each tenant's directory; at most
1,000 of them get a row. Top-level names starting with `_` or `.` that are not namespaces (`_wal`,
`_usage`, `_warmset`) are named in `skipped_prefixes` and not listed.

A difference is within tolerance when it is at most the larger of `tolerance` x the larger of the
two numbers and `tolerance_bytes`. The byte floor never passes a non-zero snapshot against no
referenced bytes at all: an `unknown` prefix whose objects no manifest covers reads `mismatch`, and
a live namespace with an empty prefix reads `snapshot_without_storage`, however small the
snapshot. The snapshot window starts at the top of the hour `max_snapshot_age` before now, so a
one-hour window still sees the previous hour's snapshot before the current one is taken. The snapshot of an hour is taken in the first minutes of that
hour and the listing is taken now, so a namespace that was written to or compacted in between
differs by that much: run the job a few minutes past the hour, or allow for an hour of growth. On
a node with S3, a segment flushed but not uploaded yet is in the snapshot (from local disk) and
not in the bucket.

The command prints the report as one JSON document on stdout and exits `0` when every namespace is
within tolerance, `1` when one is not, `2` when the run could not finish (nothing was compared).
Flags: `--tenant <id>`, `--tolerance <fraction>`, `--tolerance-bytes <n>`,
`--max-snapshot-age <duration>`, `--pretty`; the route takes the same names as query parameters
(`?tenant=&tolerance=&tolerance_bytes=&max_snapshot_age=`) and answers `200` with
`"within_tolerance": false` rather than an error status. The command needs a binary built with
**postgres** and `DATABASE_URL` (it reads namespaces, deletion records and usage events there),
and the same S3 variables as the server. `k8s/base/cronjob-usage-reconcile.yaml` runs it daily,
shipped suspended.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_USAGE_RECONCILE_TOLERANCE` | Allowed difference between a snapshot and the referenced bytes, as a fraction of the larger of the two. A value that is not a number between 0 and 1 fails the run | `0.05` | fraction |
| `KOSHA_USAGE_RECONCILE_TOLERANCE_BYTES` | Allowed difference in bytes whatever the fraction allows, so small namespaces do not fail on one flush | `1048576` | bytes |
| `KOSHA_USAGE_RECONCILE_MAX_SNAPSHOT_AGE` | A snapshot older than this does not count: the namespace is reported as `storage_without_snapshot`. At least one hour | `3h` | duration |

## Billing

Off by default (#349). With `KOSHA_BILLING=on` a pod loads a plan catalog, refuses requests of
tenants that are over their free tier or behind on payment, applies each plan's quota defaults, and
serves the billing API. It needs usage metering (`KOSHA_USAGE_METERING=on`) on every pod: charges
and free-tier limits are computed from the usage events. Accounts and invoices are kept in
`kosha.billing_accounts` and `kosha.billing_invoices` in Postgres (migration 007) when
`DATABASE_URL` is set in a binary built with **postgres**, otherwise in memory (per pod, lost on
restart; local development only).

**Plans.** `KOSHA_BILLING_PLANS_FILE` is a JSON price list. No prices are built in; the numbers
below are an example. It is read at startup and reloaded by `POST /v1/admin/billing/catalog/reload`
(on the pod that serves it) or, with `KOSHA_BILLING_PLANS_WATCH=on`, by every pod when the file's
modification time or size changes (checked at each standings refresh). A reload is applied only
when the file parses, validates and still has every plan in use (one an account is on, one an open
invoice was rated on, or one a plan change in a month not invoiced yet names); otherwise the pod keeps
the catalog it has, logs why, and shows it as `catalog_error` in `GET /v1/admin/billing/accounts`.
A catalog that uses the fields added in #349's second part (`upgrade_plan`,
`dunning.retry_after_days`, the `vector_dimensions` meter) is refused by older binaries: roll the
binary out before the file.

```json
{
  "default_plan": "free",
  "upgrade_plan": "payg",
  "dunning": {"payment_terms_days": 14, "read_only_after_days": 7, "suspend_after_days": 21,
              "retry_after_days": [3, 5, 7]},
  "plans": {
    "free": {
      "kind": "free",
      "meters": {"queries": {"included": 100000}, "stored_bytes": {"included": 1073741824}},
      "limits": {"qps": 5, "namespaces": 3}
    },
    "payg": {
      "kind": "usage",
      "base_fee_cents": 2500,
      "meters": {
        "queries": {"included": 1000000, "unit": 1000000, "unit_price_cents": 400},
        "bytes_queried": {"unit": 1099511627776, "unit_price_cents": 500},
        "bytes_written": {"unit": 1073741824, "unit_price_cents": 200},
        "stored_bytes": {"included": 1073741824, "unit": 1073741824, "unit_price_cents": 33}
      }
    },
    "enterprise": {"kind": "enterprise", "base_fee_cents": 500000}
  }
}
```

- `kind` is `free` (included amounts are hard limits, nothing is charged), `usage` (use above the
  included amount is charged) or `enterprise` (rated like `usage`, never restricted automatically
  for non-payment).
- `meters` prices the billable meters: `queries`, `bytes_queried`, `bytes_written`,
  `bytes_returned` (see "Usage metering"), `stored_bytes`, the average bytes stored over the month
  (byte-hours divided by the hours in the month), `vector_dimensions`, the average vector dimensions
  stored, likewise, and the two curve-priced meters below. On a free plan `stored_bytes` and
  `vector_dimensions` are compared with what is stored now. The first `included` are free; the rest
  cost `unit_price_cents` per `unit`. A meter a plan does not list is neither charged nor limited.
- `billable_bytes_queried` counts each search at its namespace's size like `bytes_queried`, but at
  least 1.28 GB, and only 20% of the part between 32 GB and 128 GB and 4% of the part above
  128 GB. `billable_bytes_written` counts each write request's logical bytes with a 10 KB floor,
  less a batch discount of `min(0.5, max(0, 0.2 * (log10(KB) - 1)))` (50% from about 3.2 MB).
  Sizes are decimal (1 GB = 10^9 bytes). Writes metered by a binary older than #617 carry no
  `billable_bytes_written`.
- `minimum_cents` is the least a month costs on the plan. When its lines (base fee included) add
  up to less, a `minimum` line makes up the difference; usage above it is charged as usual, unlike
  `base_fee_cents`, which is charged on top. Both are prorated over the part of a month spent on
  the plan. A free plan can have neither.
- `limits` are the plan's tenant quota defaults, with the fields of a plan in
  `KOSHA_TENANT_LIMITS_FILE` ("Tenant limits"). Where that file also gives the tenant a limit, the
  file wins, field by field.
- `upgrade_plan` is the plan a tenant moves to by completing a self-service checkout (below). It
  must not be a free plan. Without it checkout is off.
- `default_plan` is the plan of a tenant nobody put on one. Without it such a tenant is not
  billed, limited or restricted, which is what happens to every existing tenant when billing is
  first turned on.

**Rating.** A period is a calendar month, UTC. Amounts are integer US cents; each invoice line is
rounded half up and the invoice total is the sum of its lines. `POST /v1/admin/billing/close-period`
(`{"period": "YYYY-MM"}`, default last month) is the monthly job: one invoice per tenant, id
`<tenant>/<YYYY-MM>`. It is safe to run again: an existing invoice is never re-rated, and one that
could not be handed to the payment provider is handed over by the next run. Nothing schedules it;
the scheduler below runs it, or call it from a CronJob once every pod has delivered its usage
for the month (usage that arrives after a period is closed is not on the invoice). An invoice that
totals zero is recorded as paid.

**Proration.** A plan change made through `POST /v1/admin/billing/accounts` or a completed checkout
is recorded (`kosha.billing_plan_changes`, migration 011). A month with recorded changes is cut at
each change, and each stretch is rated on the plan in force during it: the usage recorded inside
the stretch, with the plan's base fee and every meter's included amount multiplied by the
stretch's share of the month (milliseconds) and rounded half up. Storage and vector dimensions are
the stretch's byte-hours (dimension-hours) divided by the hours of the whole month, so a constant
size costs the same however the month is cut. A free stretch charges nothing. Each line of such an
invoice names its plan (`lines[].plan`). The invoice is issued on the plan in force at the end of
the month, even when it is closed after a later change. A month without a recorded change is rated
on one plan, exactly as before; so is every month of a tenant whose plan was changed before
migration 011, or by an older binary. An account created inside the month was on the default plan
(if any) before it. The free-tier limits and the `accrued` charge of `GET /v1/billing` use the
current plan for the whole month to date.

**Payment provider.** With `KOSHA_BILLING_PROVIDER=stripe` an invoice is sent to Stripe (a
customer per tenant, an invoice with one item per charged line). A customer with a default payment
method is charged automatically (`collection_method=charge_automatically`); anyone else is sent the
invoice to pay on Stripe's hosted page (`send_invoice`, due when Kosha's invoice is). Without a
provider invoices are only recorded, and a payment collected elsewhere is recorded with
`POST /v1/admin/billing/invoices/mark-paid` (`{"invoice_id": ...}`). Amounts are US dollars;
other currencies and tax are not supported (Stripe Tax is not used, and no tax line is added).

**Webhooks.** With `KOSHA_STRIPE_WEBHOOK_SECRET` set, `POST /v1/billing/webhooks/stripe` takes
Stripe's event deliveries. Point a Stripe webhook endpoint at it (at least `invoice.paid`,
`invoice.payment_failed`, `invoice.finalized`, `invoice.voided`, `checkout.session.completed`,
`customer.updated` and `payment_method.detached`). It needs no API key; each delivery must carry a
`Stripe-Signature` whose `v1` HMAC-SHA256 of `"<t>.<body>"` matches one of the configured secrets
(compared in constant time), with `t` within `KOSHA_STRIPE_WEBHOOK_TOLERANCE_SECS` of the pod's
clock. To roll the endpoint secret, set both secrets (comma-separated) on the pods, roll it in
Stripe, then remove the old one. Every event id is recorded once applied
(`kosha.billing_webhook_events`), so a redelivery is acknowledged and changes nothing. A refused
signature answers 400; an event that could not be applied (store down) answers 503 and Stripe
delivers it again. Events: `invoice.paid` marks the invoice paid, `invoice.voided` void,
`invoice.payment_failed` records a failure for dunning, `invoice.finalized` records Stripe's
invoice id if the submission did not get to; `checkout.session.completed` completes a self-service
upgrade; `customer.updated` and `payment_method.detached` keep the payment method on file
current. Subscription events and anything else are acknowledged and ignored: Kosha rates and
invoices usage itself and does not use Stripe subscriptions. `POST /v1/admin/billing/sync`
(polling) stays as the fallback for a missed delivery. The route is answered by whichever pod
receives it, never forwarded.

**Self-service upgrade.** With a provider, `KOSHA_BILLING_RETURN_URL` and `upgrade_plan` in the
catalog, `POST /v1/billing/checkout` (`{"success_url"?, "cancel_url"?}`, a tenant key with the
`admin` scope) answers `{"id", "url"}`: a Stripe Checkout page in setup mode where the user enters
a card. When it completes, the `checkout.session.completed` webhook makes the card the customer's
default and moves the tenant to `upgrade_plan` (an enterprise tenant keeps its plan). From then on
its invoices are charged automatically. `POST /v1/billing/portal` (`{"return_url"?}`, `admin`
scope) opens Stripe's customer portal for changing the card and seeing invoices; it answers 409
before the tenant has a Stripe customer. Redirect URLs default to `KOSHA_BILLING_RETURN_URL` (with
`?checkout=success` / `?checkout=cancel`) and must be on its origin. Both routes stay open to a
read-only or suspended tenant. `GET /v1/billing` adds `payment_method_on_file` and
`upgrade_plan`.

**Dunning.** A failed payment (the webhook, or a failed retry) is recorded per invoice. When the
tenant has a payment method on file, the invoice is retried on the `retry_after_days` schedule
(days after the first failure, each entry after the previous retry; `[3, 5, 7]` retries on days 3,
8 and 15) and at once after a new payment method is put on file. Set `"retry_after_days": []` when
Stripe's own automatic retries (Smart Retries) are on, or both will retry. Each open invoice gets a
notice at each stage it reaches: `payment_failed`, `overdue` (past due), `read_only` and
`suspended` (enterprise plans are never restricted and get neither), and `recovered` once a dunned
invoice is paid. A notice goes out once per invoice (claimed in `kosha.billing_notices` before it
is sent, released if sending fails); a pass that finds several new stages sends only the most
severe one. Notices go to the log, or as a JSON `POST` to `KOSHA_BILLING_NOTIFY_URL` with
`x-kosha-notice-id` and, with `KOSHA_BILLING_NOTIFY_SECRET`, an `x-kosha-signature` in Stripe's
scheme; any 2xx answer is delivery. With the console on (`KOSHA_CONSOLE`), each delivered notice
is also emailed through the console's mailer to the owners and admins of the organization the
tenant belongs to; a failed email is logged and does not hold the notice back. `POST /v1/admin/billing/dunning` runs a pass now. The account
state itself still follows the oldest unpaid invoice's due date (below); dunning collects and
tells, it does not change the clock.

**Scheduler.** `KOSHA_BILLING_SCHEDULER=on` runs the jobs in the server. Every
`KOSHA_BILLING_SCHEDULER_INTERVAL_SECS` each pod with it on tries to take the `billing-scheduler`
lease (`kosha.billing_leases`, three intervals long); the holder flushes its usage spool, closes
last month once `KOSHA_BILLING_CLOSE_DELAY_SECS` have passed since it ended (unless
`kosha.billing_jobs` records it closed without errors), syncs payments from the provider every
`KOSHA_BILLING_SYNC_INTERVAL_SECS`, runs a dunning pass and refreshes its standings. Every step is
idempotent, so two pods running a tick at once (clocks that disagree about the lease) do no harm.
Without Postgres the lease is per pod. A month whose close had errors, or that passed while the
scheduler was down, is closed at the next tick: the scheduler closes every month of the last twelve
after the earliest one it recorded closed, oldest first. On its first run (nothing recorded) it
closes only last month, so turning it on does not invoice history; close older months with
`close-period`.

**Enforcement.** A refused request gets `402 Payment Required` with a JSON body
`{error, reason, plan, state}`:

- `free_tier_exceeded` (also `meter`, `used`, `included`): on a free plan, a meter's month-to-date
  use has reached its included amount. `queries`, `bytes_queried`, `billable_bytes_queried` and
  `bytes_returned` block searches; `bytes_written`, `billable_bytes_written`, `stored_bytes` (what
  is stored now) and `vector_dimensions` block writes. A meter included at 0 blocks from the first
  request, which is how the SaaS overlay's `unpaid` plan requires a card before any use. Moving the tenant to a paid
  plan (`POST /v1/admin/billing/accounts`, `{"tenant", "plan"}`) lifts it, as does the next month.
- `billing_read_only`: an invoice is `read_only_after_days` past due. Writes are refused; searches
  and deletes are not.
- `billing_suspended`: an invoice is `suspend_after_days` past due. Everything is refused except
  `GET /v1/billing`, `GET /v1/usage`, and the routes below.

Never refused, in any state: `GET /v1/billing`, `GET /v1/usage`, `POST /v1/billing/checkout` and
`/portal` (paying), the namespace export routes (`/v1/namespaces/{ns}/exports...`: a customer can
always take out what it stored), and the tenant's own key routes (`/v1/api-keys...`: a leaked key
can always be revoked).

An invoice is due `payment_terms_days` after it is issued. The state follows the oldest unpaid
invoice and is computed, not stored: once the invoice is paid or voided the account is `active`
again. Admin and pod-to-pod credentials are never restricted.

A tenant the snapshot does not list yet (no account, no unpaid invoice, no usage this month) is
held to the default plan with nothing used: when that is a free plan with a meter included at 0,
its first search or write is already refused. That is how a catalog requires a card before any
use (`k8s/saas/billing-plans.json`'s `unpaid` plan).

Each pod enforces from a snapshot it rebuilds every `KOSHA_BILLING_REFRESH_SECS`, so a tenant can
run past a free allowance, and a change made through another pod takes effect, up to one interval
late (plus `KOSHA_USAGE_FLUSH_MS` for usage). The refresh reads every tenant's usage for the month
so far when a free plan with limits is in use. A pod that cannot reach the stores keeps its last
snapshot; a pod that has never read them restricts nobody and applies no plan quotas (only the
limits file) until its first refresh succeeds.

`GET /v1/billing` shows a tenant its plan, state, month-to-date usage with the charge accrued so
far, and its invoices. `GET /v1/admin/billing/accounts` and
`GET /v1/admin/billing/invoices[?tenant=]` are the operator's views.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_BILLING` | `on`, `true` or `1` turns billing on for this pod. Startup fails without usage metering or a valid plans file | off | flag |
| `KOSHA_BILLING_PLANS_FILE` | The plan catalog (JSON, above). Required with `KOSHA_BILLING=on` | unset | path |
| `KOSHA_BILLING_REFRESH_SECS` | How often a pod rebuilds its snapshot of tenant standings | `60` | seconds |
| `KOSHA_BILLING_PROVIDER` | `stripe`, or `none` to only record invoices | `none` | name |
| `KOSHA_STRIPE_API_KEY` | Stripe secret key. Required with `KOSHA_BILLING_PROVIDER=stripe`; keep it in a secret, never in a tracked file | unset | secret |
| `KOSHA_BILLING_PLANS_WATCH` | `on` makes every pod reload the plans file when its modification time or size changes (checked every `KOSHA_BILLING_REFRESH_SECS`) | off | flag |
| `KOSHA_STRIPE_WEBHOOK_SECRET` | Stripe webhook signing secret(s) (`whsec_...`), comma-separated while rolling one. Turns `POST /v1/billing/webhooks/stripe` on; keep it in a secret | unset (route off) | secret |
| `KOSHA_STRIPE_WEBHOOK_TOLERANCE_SECS` | How far a delivery's signed timestamp may be from the pod's clock | `300` | seconds |
| `KOSHA_BILLING_RETURN_URL` | Where Stripe sends users back after checkout or the portal (`https://`, or `http://` for localhost). Turns `POST /v1/billing/checkout` and `POST /v1/billing/portal` on; redirect URLs a tenant passes must share its origin | unset (routes off) | URL |
| `KOSHA_BILLING_NOTIFY_URL` | HTTP endpoint that receives dunning notices as JSON (`https://`, or `http://` for localhost). Unset: notices are logged | unset (log) | URL |
| `KOSHA_BILLING_NOTIFY_SECRET` | Signs each notice (`x-kosha-signature`, HMAC-SHA256 in Stripe's scheme) | unset (unsigned) | secret |
| `KOSHA_BILLING_SCHEDULER` | `on` runs close-period, sync and dunning in the server, one pod at a time | off | flag |
| `KOSHA_BILLING_SCHEDULER_INTERVAL_SECS` | How often each pod tries to run a scheduler tick. Minimum 10 | `900` | seconds |
| `KOSHA_BILLING_CLOSE_DELAY_SECS` | How long after a month ends the scheduler closes it, for every pod to deliver its usage | `7200` | seconds |
| `KOSHA_BILLING_SYNC_INTERVAL_SECS` | How often the scheduler polls the provider for payments (the webhook fallback) | `3600` | seconds |
| `KOSHA_STRIPE_API_BASE` | Base URL of the Stripe API. Must be `https://`; plain `http://` is accepted for `localhost`, `127.0.0.1` and `[::1]` only (the secret key is sent to it), and startup fails otherwise | `https://api.stripe.com` | URL |

## HTTP server and auth

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_HTTP_PORT` | HTTP listen port (binds `0.0.0.0`) | `8080` | port |
| `KOSHA_HTTP_IO_TIMEOUT_SECS` | How long a request body may take to arrive (HTTP 408 after), and how long one response write may stall on a client that stopped reading. Also caps the default `KOSHA_HTTP_IDLE_TIMEOUT_SECS`. Bounds stalled clients, not how long a request may take (`http.rs`) | `300` | seconds |
| `KOSHA_HTTP_IDLE_TIMEOUT_SECS` | How long the server waits for a complete request head, counted from when it starts waiting: on a new connection that is the header-read timeout, and between requests on a kept-alive connection it is the idle timeout. The connection is closed after it | `30` (or `KOSHA_HTTP_IO_TIMEOUT_SECS` if lower) | seconds |
| `KOSHA_HTTP_MAX_CONNECTIONS` | Open connections served at once. A connection over the cap gets HTTP 503 with `Retry-After: 1` and is closed | `1024` | connections |
| `KOSHA_HTTP_MAX_INFLIGHT` | Requests running a handler at once (on a bounded blocking pool; the async side has at most 4 threads). A request over the cap gets HTTP 503 with `Retry-After: 1`. `GET /healthz` is answered without a slot, and `GET /metrics` uses its own 8 slots instead | `256` | requests |
| `KOSHA_HTTP_MAX_INFLIGHT_PER_NAMESPACE` | Requests to one namespace running a handler at once, so a slow namespace cannot take every `KOSHA_HTTP_MAX_INFLIGHT` slot. Applies to `/v1/namespaces/{name}/...` routes and to OpenSearch-compatible routes on one concrete index (`/{index}/...`, `/opensearch/{index}/...`), keyed by the tenant and the namespace the request reaches: `{name}` percent-decoded (`d%6fcs` and `docs` share one cap). The limiter reads no control-store state, so aliases are not followed: a namespace created before API 1.0 and reached through both its old and its UTF-8 spelling has a cap per spelling. Two tenants' namespaces of the same name each have their own cap. Cluster-level OpenSearch forms (`/_bulk`, `/_search`, `/_mget`) and index patterns (`logs-*`, `a,b`, `_all`) take no namespace slot; an OpenSearch alias is keyed by the alias name, not its target namespaces. The tenant comes from an API key or the admin/service credential; a request whose credential is unknown, missing or a JWT takes no namespace slot (no signature check happens before the global slot, and the handler still authenticates it); other routes take only the global slot. The namespace slot is taken first, then a global one, and both are held until the response. A request over it gets HTTP 503 with `Retry-After: 1` and `details.reason: namespace_inflight_limit` (the global cap's is `inflight_limit`). Only useful below `KOSHA_HTTP_MAX_INFLIGHT`. `0` is the same as unset | unset (no per-namespace cap) | requests |
| `KOSHA_HTTP_SHUTDOWN_GRACE_SECS` | The shutdown budget, measured from SIGTERM or SIGINT. The listener closes, idle connections close, and in-flight requests get until then to finish; meanwhile no new background build (WAL-indexer or compaction pass) starts and running ones finish or stop at their next published merge group. After the drain a writer flushes and publishes its buffered writes, then waits for those builds, all within the same budget. It starts no namespace's flush that, timed by this pod's own last flush and last publication of that namespace (else of any namespace), would end past the budget, nor one of a namespace a WAL replay at boot left needing recovery hydration (that flush would first read every segment's id file or download every segment): whatever is still buffered or building then stays in the WAL (or the committed manifest) for the next owner. The pod then releases its writer leases and exits. Keep `terminationGracePeriodSeconds` above this value plus any `preStop` sleep, with a few seconds for the lease release (k8s/base: ingest StatefulSet 75 s vs 60 s; the Deployments set neither, so 30 s vs 25 s) | `25` | seconds |
| `KOSHA_TLS_CERT_PATH` | PEM certificate chain. With `KOSHA_TLS_KEY_PATH`, the listener serves HTTPS only. Setting just one of the two is a startup error | unset (HTTP) | path |
| `KOSHA_TLS_KEY_PATH` | PEM private key (PKCS#8, PKCS#1 or SEC1) for `KOSHA_TLS_CERT_PATH` | unset | path |
| `KOSHA_TLS_CLIENT_CA_PATH` | PEM CA bundle for client certificates (mTLS, #343). A presented certificate must chain to it or the handshake fails, and `/internal/*` answers 403 on a connection that presented none. Other routes still accept clients without a certificate. Needs `KOSHA_TLS_CERT_PATH`/`KOSHA_TLS_KEY_PATH`, or the server refuses to start | unset (no client certificates) | path |
| `KOSHA_ENV` | Deployment environment profile (#991). Setting `production` (or `prod`) enforces fail-closed startup checks: `KOSHA_AUTH=disabled` and `KOSHA_LEGACY_ROUTES=on` are refused, `KOSHA_INTERNAL_TLS=required` is mandatory, `KOSHA_ADMIN_API_KEY` requires `KOSHA_ADMIN_BOOTSTRAP_KEY=disabled`, `KOSHA_DELETION_PURGE_INTERVAL_MS` cannot be disabled, and `KOSHA_S3_BUCKET` requires `KOSHA_S3_SSE=AES256` or `aws:kms` | unset | string |
| `KOSHA_AUTH` | `disabled` (or `off`, `false`, `0`, `none`) turns authentication off; every request becomes tenant `dev`. Local development only | enabled | flag |
| `KOSHA_API_KEY` | One tenant API key, mapped to tenant `default` | unset | string |
| `KOSHA_API_KEYS` | Comma-separated `key=tenant` pairs. An entry may add `;`-separated attributes (#346, #991): `scopes=read+write` (`+`-separated subset of `read`, `write`, `admin`), `namespaces=docs+wiki` (the only namespaces the key may touch), `expires_at=<unix seconds>`, `filter_b64=<base64url JSON FilterClause>` (mandatory document-level security filter), and `excluded_fields=f1+f2` (field-level security exclusions), e.g. `sk-ci=acme;scopes=read;namespaces=docs;excluded_fields=ssn`. An entry without attributes has every scope, every namespace and no expiry, as before. A malformed attribute is a startup error that names the entry by position and tenant, never by key | unset | list |
| `KOSHA_JWT_HS256_SECRET` | Shared HMAC-SHA256 secret for verifying data-plane bearer JWTs (#991). Tokens must include `tenant` and `exp`, and may carry `scopes`, `namespaces`, `mandatory_filter`/`dls_filter`, and `excluded_fields`/`fls_exclude` claims. `alg=none` and `_operator/` tenants are rejected | unset | secret |
| `KOSHA_JWT_PUBLIC_KEY` | Public JWK JSON object (`RS256` or `ES256`) for verifying asymmetric data-plane bearer JWTs (#991) | unset | JSON JWK |
| `KOSHA_JWT_ISSUER` | Required `iss` claim when verifying data-plane JWTs (#991) | unset | string |
| `KOSHA_JWT_AUDIENCE` | Required `aud` claim (string or array containing it) when verifying data-plane JWTs (#991) | unset | string |
| `KOSHA_API_KEY_AUTO_SCRUB` | `off` (or `disabled`, `false`, `0`) stops the server removing, by itself, the plaintext that API keys created before hashed keys still hold in `kosha.api_keys` (#346). On, every server with Postgres runs a scrub round on each key refresh; it rewrites those rows `KOSHA_API_KEY_SCRUB_GRACE_SECS` after the last sign of a server build from before hashed keys (one that could still read the plaintext). Off, run `kosha admin scrub-plaintext-api-keys` by hand once every pod is upgraded. Any other value is a startup error | `on` | `on` \| `off` |
| `KOSHA_API_KEY_SCRUB_GRACE_SECS` | How long the automatic scrub waits after the database last showed a sign of a pre-hashed-keys server: the first start of a server with the automatic scrub, or a key row such a server inserted. Longer than your slowest rolling deploy; `0` scrubs on the next round | `86400` | seconds |
| `KOSHA_ADMIN_API_KEY` | Key for `/v1/admin/*` and global `/stats`. Unset disables those routes | unset | string |
| `KOSHA_ADMIN_BOOTSTRAP_KEY` | `disabled` (or `off`, `false`, `0`) makes the server refuse `KOSHA_ADMIN_API_KEY` everywhere, so only per-operator credentials (`POST /v1/admin/operators`, Postgres) reach `/v1/admin/*`, global `/stats` and an admin-gated `/metrics`. Set it once every person and every automated caller of the shared key (the segment-GC CronJob, CI, scrapers) has its own operator credential: anything still sending the shared key gets `401`. Set it back to `enabled` to break glass. Any other value is a startup error (the value is not printed, in case it is a key). While the shared key is off (disabled here, or `KOSHA_ADMIN_API_KEY` unset), revoking or rotating operator credentials so that none stays usable, or the last one lapses within a day, is refused with `409` unless the request says `"force": true`. With it disabled the server warns at startup, and about hourly, when no operator credential is usable or the last one expires within a week; a disabled key also no longer counts as a configured credential for the fail-closed startup check | `enabled` | `enabled` \| `disabled` |
| `KOSHA_TRUSTED_PROXIES` | Comma-separated CIDRs of load balancers / proxies whose `X-Forwarded-For` is believed for IP allowlists (#812): from such a peer the client is the right-most hop that is not itself trusted. From any other peer the header is ignored. With separate query and ingest pods, include the query pods' CIDR on the ingest pods: a forwarded write carries the client the query pod resolved as its only `X-Forwarded-For` hop. Trust only the query pods' own range, not a shared pod CIDR, and keep ingest reachable only from query pods (a NetworkPolicy): any trusted peer can name any client address | unset | CIDR list |
| `KOSHA_IP_ALLOWLIST_CACHE_SECS` | How long a pod caches a tenant's or API key's IP allowlist (`/v1/admin/tenants/{tenant}/ip-allowlist`, `/v1/admin/api-keys/{key_id}/ip-allowlist`); a change reaches every pod within this bound | `10` | seconds |
| `KOSHA_INTERNAL_API_KEY` | Key peers use for `GET /internal/segment/...` hydration. Unset disables peer-file access | unset | string |
| `KOSHA_LEGACY_ROUTES` | Set to `on` (or `enabled`, `true`, `1`) to serve the deprecated unversioned Phase 1 routes (`/index`, `/search`, ...) for all tenants. Otherwise, non-allowlisted callers get 410 `legacy_route_disabled`. Served legacy requests are counted in `kosha_legacy_requests_total` (#350; see docs/api/versioning.md) | off | flag |
| `KOSHA_LEGACY_ROUTES_TENANTS` | Comma-separated tenant ids that keep the legacy routes while `KOSHA_LEGACY_ROUTES=off` (a managed deployment turns the default off and lists only tenants still migrating). Read at startup | empty | list |
| `KOSHA_DASHBOARD` | `on` (or `true`, `1`, `yes`, `enabled`) serves the read-only web UI at `/dashboard`, adds `recent_queries` to `GET /v1/namespaces/{ns}/stats`, and honors `"timings": true` on searches. See [dashboard.md](dashboard.md). `dashboard.rs`, `Dashboard::from_env` | off | flag |

The server refuses to start when no credential is configured (no env key, no admin or internal
key, no Postgres keys) unless `KOSHA_AUTH=disabled`.

The server speaks HTTP/1.1 with keep-alive (#259): responses carry a `content-length` and the
connection stays open for the next request. `KOSHA_TLS_CERT_PATH` turns HTTPS on for every
route on the port, client-facing and `/internal/*` alike. The clients that call other pods are
configured separately, in the next section.

### Self-service console

Sign-up, sessions, OAuth/OIDC sign-in and the web console at `/console` (#345); see
[organizations.md](organizations.md#self-service-console). All of it is off unless
`KOSHA_CONSOLE` is on. Flags here accept `enabled`/`on`/`true`/`1`/`yes` and
`disabled`/`off`/`false`/`0`/`no`; any other value, and any other configuration error while
the console is on, stops the server at startup (`console.rs`, `Console::from_env`). Use
Postgres in production: without it accounts live in one process's memory.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_CONSOLE` | Serve the console API (`/v1/console/*`) and web UI (`/console`). Off: both are 404 | off | flag |
| `KOSHA_CONSOLE_PUBLIC_URL` | The origin users reach the console at, e.g. `https://kosha.example.com` (no path). Required with `KOSHA_CONSOLE`. Email links and OAuth redirect URIs are built from it, and a state-changing request whose `Origin` differs is refused. `http://` only for `localhost`/`127.0.0.1` | unset | URL |
| `KOSHA_SIGNUP` | Open self-serve sign-up (email + password, and account creation through Google/GitHub). Off: accounts come from invites, SSO or the operator | off | flag |
| `KOSHA_SIGNUP_EMAIL_DOMAINS` | Comma-separated domains open sign-up is limited to (`example.com,example.org`). Empty: any domain | unset | list |
| `KOSHA_SESSION_TTL_HOURS` | Absolute lifetime of a console session | `24` | hours |
| `KOSHA_SESSION_IDLE_MINUTES` | A session unused for this long ends | `120` | minutes |
| `KOSHA_CONSOLE_SECRET_KEY` | 32 bytes (64 hex characters or base64) that seal organizations' OIDC client secrets in Postgres (AES-256-GCM). Unset: organization SSO is off. Keep it in a secret; changing it makes stored client secrets unreadable (owners re-enter them) | unset | key |
| `KOSHA_DNS_SERVERS` | Comma-separated nameservers (`ip` or `ip:port`) the console asks for an organization's domain-verification TXT records. Unset or unparsable: the `nameserver` lines of `/etc/resolv.conf`, else `1.1.1.1` and `8.8.8.8` | unset | list |
| `KOSHA_CONSOLE_CLIENT_IP_HEADER` | Header a trusted proxy puts the client address in (e.g. `x-forwarded-for`; the right-most entry is used), for the per-IP attempt limits. Unset: the TCP peer address. Set it only behind a proxy that overwrites the header | unset (peer address) | header name |
| `KOSHA_MAILER` | `log` prints mails (with their links) to the server log, for development; `smtp` sends through `KOSHA_SMTP_*` (`mailer.rs`) | `log` | `log` \| `smtp` |
| `KOSHA_SMTP_HOST` | SMTP relay host. Required with `KOSHA_MAILER=smtp` | unset | host |
| `KOSHA_SMTP_PORT` | SMTP relay port | `587` (`465` with `KOSHA_SMTP_TLS=tls`) | port |
| `KOSHA_SMTP_TLS` | `starttls` (required, never falls back to plain text), `tls` (implicit TLS) or `none` (plain text, no credentials allowed: a relay on the same host). Certificates are verified against the OS trust store | `starttls` | mode |
| `KOSHA_SMTP_USERNAME` | SMTP `AUTH PLAIN` user; set with `KOSHA_SMTP_PASSWORD` or not at all | unset | string |
| `KOSHA_SMTP_PASSWORD` | SMTP password | unset | string |
| `KOSHA_MAIL_FROM` | Sender address of console mails. Required with `KOSHA_MAILER=smtp` | unset | address |
| `KOSHA_OAUTH_GOOGLE_CLIENT_ID` | Google OAuth client (web application). With the secret, turns on "Continue with Google". Redirect URI to register: `<public URL>/v1/console/oauth/google/callback` | unset (off) | string |
| `KOSHA_OAUTH_GOOGLE_CLIENT_SECRET` | Its client secret | unset | string |
| `KOSHA_OAUTH_GITHUB_CLIENT_ID` | GitHub OAuth app. With the secret, turns on "Continue with GitHub". Callback URL: `<public URL>/v1/console/oauth/github/callback` | unset (off) | string |
| `KOSHA_OAUTH_GITHUB_CLIENT_SECRET` | Its client secret | unset | string |

Organization SSO (OIDC) is configured per organization in the console, not here; its
redirect URI is `<public URL>/v1/console/sso/callback`. SAML is not supported yet.

### TLS between pods

Pod-to-pod traffic is peer hydration (`GET /internal/segment/...`, query pod to query pod) and
ingest traffic (forwarded writes and the strong-consistency tail read, query pod to
`KOSHA_INGEST_HOST`). The clients for both are built in `internal_tls.rs`
(`InternalTls::from_lookup`), read once at startup. The settings **fail closed**: an unknown
mode, a missing or unparsable file, half a client identity, or a TLS setting while the mode is
`off` logs `FATAL: internal TLS: ...` and exits. The startup log prints
`internal TLS: on (internal CA, client_cert=yes, server_name=kosha-internal)` or similar.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_INTERNAL_TLS` | `off`: plain `http://` to peers, as before. `on`: peers are fetched over `https://` and verified against `KOSHA_INTERNAL_TLS_CA_PATH`, and an `https://` `KOSHA_INGEST_HOST` is verified the same way (an `http://` one logs a warning). `required`: as `on`, and the pod refuses to start with an `http://` `KOSHA_INGEST_HOST`, without `KOSHA_TLS_CERT_PATH`, with a `DATABASE_URL` that does not force TLS (see "TLS to Postgres" below), or with a plain-HTTP custom S3 endpoint (see "TLS to S3" below) | `off` | enum |
| `KOSHA_INTERNAL_TLS_CA_PATH` | PEM CA bundle peer certificates must chain to. Required unless `off`. Only this bundle is trusted for internal traffic, not the platform roots | unset | path |
| `KOSHA_INTERNAL_TLS_CLIENT_CERT_PATH` | PEM client certificate chain, presented to peers that ask for one (their `KOSHA_TLS_CLIENT_CA_PATH`). Set it together with `KOSHA_INTERNAL_TLS_CLIENT_KEY_PATH` or not at all | unset (no client certificate) | path |
| `KOSHA_INTERNAL_TLS_CLIENT_KEY_PATH` | PEM private key for `KOSHA_INTERNAL_TLS_CLIENT_CERT_PATH` | unset | path |
| `KOSHA_INTERNAL_TLS_SERVER_NAME` | DNS name peer certificates are checked against instead of the host in the URL. Peers are dialed by pod IP (`POD_IP`), which a certificate issued ahead of time cannot list; with this set, one certificate with this DNS name serves every pod. Unset, a certificate must match the URL host (an IP SAN for peer fetches) | unset (URL host) | DNS name |

To turn it on across a cluster:

1. Issue a certificate signed by an internal CA whose SANs include the ingest Service name and
   a fixed name such as `kosha-internal` (`k8s/base/certificate-internal-tls.example.yaml` is a
   cert-manager example). The same certificate can serve as the client identity.
2. Mount it on every pod and set `KOSHA_TLS_CERT_PATH`/`KOSHA_TLS_KEY_PATH` (server side) and
   `KOSHA_INTERNAL_TLS=on`, `KOSHA_INTERNAL_TLS_CA_PATH`, `KOSHA_INTERNAL_TLS_SERVER_NAME`
   (client side), and switch `KOSHA_INGEST_HOST` to `https://`. HTTPS is per port, so the
   kubelet probes need `scheme: HTTPS` too.
3. Optionally require mTLS on `/internal/*` with `KOSHA_TLS_CLIENT_CA_PATH` and give every pod
   `KOSHA_INTERNAL_TLS_CLIENT_CERT_PATH`/`KEY_PATH`. Roll the clients out first, then the
   server setting.
4. Set `KOSHA_INTERNAL_TLS=required` once every pod is on TLS.

During a rollout, a pod on `on` that reaches a peer still serving plain HTTP fails that peer
fetch and falls back to S3, so mixed pods cost extra S3 reads, not errors. Forwarded writes have
no such fallback: switch `KOSHA_INGEST_HOST` to `https://` only after the ingest pod serves
HTTPS. Certificates are
read at startup; a renewed certificate takes effect when the pod restarts.

#### TLS to Postgres

Every pod also talks to the control-plane database: manifests, namespace and tenant names,
leases and the API-key registry. That connection is configured in `DATABASE_URL` itself, with
the usual Postgres parameters, and applies to every connection the server opens (control plane,
writer lease, hydration leases, API keys; see `KOSHA_PG_MAX_CONNECTIONS`) and to `migrate` and
`migrate-namespace`:

| `sslmode=` | Encrypted | Server verified |
| --- | --- | --- |
| `disable`, `allow` | no | no |
| `prefer` (the default when unset) | only if the server offers TLS; falls back to plaintext | no |
| `require` | yes, or the connection fails | no |
| `verify-ca` | yes | certificate chain |
| `verify-full` | yes | certificate chain and host name |

`verify-ca` and `verify-full` check the server certificate against `sslrootcert=<path>`, a PEM
CA bundle mounted into the pod (for a managed database, the provider's CA bundle). Without
`sslrootcert` they use the public web roots, which a private or provider CA is not part of.
For example:

```
postgres://kosha:<password>@<host>:5432/kosha?sslmode=verify-full&sslrootcert=/etc/kosha/pg/ca.crt
```

Query parameters are read the way the client reads them: keys and values are percent-decoded
(`%XX`, and `+` as a space), values are not trimmed, and the last `sslmode` or `ssl-mode` wins.
So `?sslmode=require&ssl%2Dmode=disable` counts as `disable`, and `sslmode=require+` is not
`require`.

`PGSSLMODE` and `PGSSLROOTCERT` are read when the URL does not name the parameter. The client
ignores a `PGSSLMODE` it cannot parse, surrounding whitespace or a trailing newline included
(a Secret made with `echo` has one), and uses `prefer`; the check below does not accept such a value
as forcing TLS.

`KOSHA_INTERNAL_TLS` holds this hop to the same rule as the others. With `required`, the
server, `migrate` and `migrate-namespace` exit before opening a connection unless the
`sslmode` in effect is `require`, `verify-ca` or `verify-full`. With `on`, any other value (or
none) logs one `WARN:` line at startup. With `off` nothing is checked. Neither message prints
the URL. The check reads only the mode, so `migrate` and `migrate-namespace` do not need the
`KOSHA_INTERNAL_TLS_*` files mounted.

#### TLS to S3

Segment files, deletion vectors and S3 WAL group commits hold tenant data. With no custom
endpoint, the AWS SDK talks to S3 over HTTPS. A custom endpoint (MinIO, an S3-compatible store,
a VPC endpoint URL) is used as written, so `http://` sends that data in plaintext. Kosha passes
`KOSHA_S3_ENDPOINT` to the SDK, or `AWS_ENDPOINT_URL` when `KOSHA_S3_ENDPOINT` is unset; when the
value passed is empty, the SDK picks `AWS_ENDPOINT_URL_S3`, then `AWS_ENDPOINT_URL`. The check
below applies to whichever of these is in effect. An `endpoint_url` set only in an AWS
config-file profile is not checked.

`KOSHA_INTERNAL_TLS` holds this hop to the same rule. With `required`, the server, `migrate`,
`migrate-namespace` and `reconcile-usage` exit at startup (`FATAL: invalid S3 encryption config:
KOSHA_S3_ENDPOINT must use https:// ...`) unless that endpoint is `https://`. With `on`, any
other endpoint logs one `WARN:` line. With `off` nothing is checked. Neither message prints the
endpoint. Like the Postgres check, it reads only the mode. A local MinIO over plain HTTP (the
`docker compose` stack) keeps working with the default `off`. For an `https://` endpoint with a
private CA, the SDK verifies against the platform roots (`SSL_CERT_FILE`), not
`KOSHA_INTERNAL_TLS_CA_PATH`.

`GET /internal/segment/...` streams the cached file as raw `application/octet-stream`. Peers on
builds from before #259 send base64 with `x-kosha-encoding: base64`; the client still decodes
that, so a rolling upgrade with mixed peers works.

## Metrics

`GET /metrics` serves Prometheus text format. The metric set is listed in
[`metrics.md`](metrics.md). Read once at startup in `metrics::MetricsConfig::from_env`.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_METRICS` | `off` (or `false`, `0`) makes `GET /metrics` return 404 | on | flag |
| `KOSHA_METRICS_AUTH` | `admin` requires the `KOSHA_ADMIN_API_KEY` credential on `GET /metrics` (403 without it). `none` (or unset) leaves it open, like `/healthz`. Any other value is treated as `admin` | `none` | `none` \| `admin` |
| `KOSHA_METRICS_NAMESPACE_LABELS` | `on` (or `true`, `1`) adds a `namespace` label to `kosha_search_requests_total`, and exports `kosha_namespace_segments` per namespace (#785). One series per namespace and outcome, and it publishes tenant namespace names to whoever can scrape. See `metrics.md` | off | flag |
| `KOSHA_METRICS_TENANT_LABELS` | `on` (or `true`, `1`) adds a `tenant` label to `kosha_tenant_rejections_total` and the `kosha_cache_*` families (#342). One series per tenant and reason (or cache), and it publishes tenant ids to whoever can scrape. See `metrics.md` | off | flag |
| `KOSHA_SLOW_SEARCH_LOG_MS` | A search prints its `search timing:` log line (per-phase ms, S3 fetches, kNN counters) only when the larger of its `total_ms` (sum of the phases: `view_ms`, the search's own view resolution including a strong read's `publication_wait_ms`, then the scored phases) and `wall_ms` (the handler's wall time up to the built response) is at least this. Result-cache hits never print it. An msearch's queries share one view, so their lines log `view_ms=0.0 publication_wait_ms=0.0 view=shared` and the batch prints one `msearch view:` line (`view_ms`, `publication_wait_ms`) under the same threshold. `0` prints it for every search, as before; set it when a bench or eval reads those lines. Read once in `main.rs` (`slow_search_log_ms`); an unparseable value logs one `WARN:` at startup and falls back to the default | `1000` | ms |

### Test-branch instrumentation (`perf/latency-instrumentation` only)

Observability only: none of these changes what the server does. See the test-branch sections of
[`metrics.md`](metrics.md).

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_INSTR_OPEN_STATE_LOG_SECS` | Interval of the `instr: event=segment_open_state` log line (ledger, RSS, top 5 namespaces by resident segment-cache bytes); `0` turns it off | `60` | s |
| `KOSHA_INSTR_PEAK_SAMPLE_MS` | Interval of the memory peak sampler behind `kosha_instr_memory_peak_bytes` / `kosha_instr_memory_high_water_bytes`; `0` turns the sampler off (the gauges then hold only the value read at each scrape) | `250` | ms |
| `KOSHA_INSTR_NAMESPACE_PREFIX` | Namespaces whose internal `tenant/namespace` id starts with this get namespace-labelled layout gauges (`kosha_instr_namespace_*`) and per-namespace flushed / compaction byte counters (`kosha_instr_namespace_bytes_total`, at most 64 namespaces). Unset or empty: no namespace-labelled series | unset | string |
| `KOSHA_INSTR_NAMESPACE_MAX` | At most this many namespaces (largest by segment count) under the prefix get those series | `20` | count |
| `KOSHA_QUERY_TRACE_MS` | A search whose wall time or phase sum reaches this logs one `instr: event=query_trace {json}` line (stage timings, segment paths, prune sources, fetches; `metrics.md`, "Attribution instrumentation"). `0` logs every search. Unset or unparseable: no line. Read once | unset | ms |

## Roles

`KOSHA_ROLE` decides what a pod does (#254, `crates/kosha-server/src/role.rs`). An explicit role
is checked against the rest of the environment, and a pod whose configuration contradicts it exits
with status 1 at startup.

| Role | Writes | Compaction scheduler | Routes | Requires |
| --- | --- | --- | --- | --- |
| `query` | forwarded to `KOSHA_INGEST_HOST` | never | all (mutating routes forwarded) | `KOSHA_INGEST_HOST` |
| `ingest` | executed, under the writer lease | when `KOSHA_COMPACTION_ON_INGEST` is true | all | no `KOSHA_INGEST_HOST` |
| `indexer` | none | always | `/healthz`, `/readyz`, `POST /v1/admin/compact*`, `GET /v1/admin/compaction-*`; everything else 404 | `DATABASE_URL`, no `KOSHA_INGEST_HOST` |
| `standalone` | executed, under the writer lease | when `KOSHA_COMPACTION_ON_INGEST` is true | all | no `KOSHA_INGEST_HOST` |

An unset `KOSHA_ROLE` keeps the pre-#254 rule and logs a warning: `KOSHA_INGEST_HOST` set means
`query`, unset means `standalone`. The legacy value `compaction` is refused (it used to start a
second, uncoordinated writer); use `indexer`. An indexer publishes compaction results with manifest
CAS and rebase while holding a per-namespace compaction lease in `kosha.writer_leases` so multiple
indexer replicas shard namespaces without duplicating merges. When `KOSHA_WAL_INDEXING=indexer`
(with `KOSHA_WAL_MODE=s3`), indexer pods also consume durable WAL ranges into segments under
per-namespace writer leases and fenced manifest CAS, while ingest pods only append to the S3 WAL
and reclaim WAL files once committed manifests advance.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_ROLE` | `query`, `ingest`, `indexer` or `standalone` (see above). `query` and `ingest` also name the persisted warm set | inferred from `KOSHA_INGEST_HOST` | enum |
| `KOSHA_INGEST_HOST` | Query pods: the base URL every mutating route is forwarded to. Must be set exactly when the role is `query` | unset | URL |
| `KOSHA_INGEST_PROXY_TIMEOUT_SECS` | Timeout for a forwarded write | `300` | seconds |
| `KOSHA_WAL_INDEXING` | Which role turns WAL records into segments (#254): `ingest` (default, ingest flushes segments) or `indexer` (ingest appends to the S3 WAL; autoscaled `indexer` pods build segments under writer leases). `indexer` requires `KOSHA_WAL_MODE=s3` on `ingest` and `indexer` pods | `ingest` | enum |
| `KOSHA_INDEXER_WAL_POLL_MS` | How often an `indexer` pod polls the durable S3 WAL stream when `KOSHA_WAL_INDEXING=indexer` (minimum 50) | `1000` | milliseconds |
| `KOSHA_WAL_INDEXER_CONCURRENCY` | Maximum namespaces an `indexer` pod builds from the WAL concurrently per poll tick (Phase V.2, clamped to 1..=32) | `4` | workers |
| `KOSHA_WAL_ROUND_BYTES` | WAL records (counted as `KOSHA_MAX_UNINDEXED_BYTES` counts them) one round of an `indexer` pass reads, builds into segments and publishes, so a long tail is indexed in rounds that pipeline (one read, one built, one published at a time) instead of held whole. With a container memory limit (cgroup `memory.max`) the value is clamped to `limit / (6 x KOSHA_WAL_INDEXER_CONCURRENCY)`: each concurrent pass holds up to two rounds' records, and building one holds its documents again; with `limits.memory: 16Gi` and concurrency `4` the clamp is ~682 MiB, so the default stands, while `4Gi` clamps it to ~170 MiB. `0` turns rounds off: the whole tail is one round, as before rounds existed. Smaller rounds bound memory but cost more: every round publishes its own segment(s) and manifest, so a tail cut into more rounds writes more, smaller segments and more S3 PUTs, and leaves more for compaction to merge; the segments it merges away stay in S3 until segment GC deletes them, and the shipped `kosha-segment-gc` CronJob is suspended (and in dry-run), so until it is enabled they accumulate. No shipped manifest sets this | `268435456` (256 MiB) | bytes |

## Writer lease and fencing

A writer pod (`ingest`, `standalone`) takes a per-namespace lease in the control store
(`kosha.writer_leases`, migration 003) before it accepts writes for a namespace, renews it every
TTL/3 in the background, and presents the lease's fencing token on every manifest CAS. A takeover
after the TTL raises the token, and the CAS of a writer holding an older token is rejected
(`Fenced`, HTTP 503 with `Retry-After`). A fenced writer stops accepting writes for the namespace
and drops its unpublished local state; it takes the lease again only once the other writer's lease
has lapsed. Writes it acknowledged but never published stay in its WAL.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_WRITER_LEASE` | `off` disables leases and fencing: plain CAS, the pre-#254 behaviour | on | flag |
| `KOSHA_WRITER_LEASE_TTL_MS` | Lease lifetime; renewed every TTL/3. Minimum 300. Also the `Retry-After` of a refused write | `30000` | milliseconds |

## Write path and flush

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_FLUSH_THRESHOLD` | Buffered documents per namespace that trigger an auto-flush. Must be > 0. Default raised from `1000` (G2/G3 phase F, user decision D7): fewer, larger flush segments, so fewer segments for a search to open and fewer runs for compaction to merge (1M-row sim: 1,000 flushes -> 100), with visibility unchanged while the `KOSHA_FLUSH_MAX_AGE_MS` timer (1 s) fires first and buffer memory still capped by `KOSHA_FLUSH_BYTES` | `10000` | documents |
| `KOSHA_ADAPTIVE_FLUSH` | Scale each namespace's effective document flush threshold dynamically under sustained high ingest rates up to `KOSHA_ADAPTIVE_FLUSH_MAX_DOCS` (bounded by `KOSHA_FLUSH_BYTES`) to prevent micro-segment sprawl while preserving low-rate flush latency (#703) | off | flag |
| `KOSHA_ADAPTIVE_FLUSH_MAX_DOCS` | Ceiling for `KOSHA_ADAPTIVE_FLUSH`'s effective document flush threshold (#703) | `50000` | documents |
| `KOSHA_OPENSEARCH_BULK_FAST_INDEX` | Skip pre-write existence lookups for explicit client-supplied `_id`s in OpenSearch `_bulk` `index` batches (auto-generated `_id`s always skip lookups; when enabled, reports `created` without running an extra search per batch, #703) | off | flag |
| `KOSHA_FLUSH_BYTES` | Approximate buffered bytes per namespace (ids, field names and values, counted as `KOSHA_MAX_UNINDEXED_BYTES` counts them) that also trigger an auto-flush, whatever the document count (#785). Lets large-vector documents and small text documents both cut sensibly sized segments. `0` disables it. Ignored with `KOSHA_WAL_INDEXING=indexer`, like `KOSHA_FLUSH_THRESHOLD` | `67108864` (64 MiB) | bytes |
| `KOSHA_FLUSH_MAX_AGE_MS` | Longest pending documents wait before an idle flush; `0` disables the timer | `1000` | milliseconds |
| `KOSHA_FLUSH_WORKERS` | Background threads that flush and publish a namespace once a write takes it past `KOSHA_FLUSH_THRESHOLD` or `KOSHA_FLUSH_BYTES` (#785). Flush (`Pass::Flush`) and S3 publication (`Pass::Publish`) pipeline concurrently per namespace so segment `N+1` can build while segment `N` uploads. The write returns once durable in the WAL instead of building the segment and publishing the manifest itself; a namespace holding `KOSHA_FLUSH_BACKLOG_FACTOR` times its trigger is flushed locally by the write as backpressure (still handing publication to the background workers). `0` flushes and publishes on the writing request, the earlier behaviour. Writer pods only, and not with `KOSHA_WAL_INDEXING=indexer` | `4` | threads |
| `KOSHA_FLUSH_BACKLOG_FACTOR` | Multiple of `KOSHA_FLUSH_THRESHOLD` / `KOSHA_FLUSH_BYTES` at which a writing request flushes the memtable locally as backpressure when `KOSHA_FLUSH_WORKERS > 0` (clamped to `1..=64`). Higher values absorb bursty ingest batches without stalling HTTP writers while background flush workers drain the queue | `4` | multiplier |
| `KOSHA_MAX_CONCURRENT_FLUSH_WRITERS` | Segment writers one flush round may run for one namespace; `1` means a single writer. On an `indexer` pod with `KOSHA_WAL_INDEXING=indexer` (split mode; without it an indexer pod runs no flush rounds and none of this applies) the default is one per CPU the pod may use: `available_parallelism`, which honours the cgroup CPU quota (`limits.cpu`) and rounds a fractional limit down (`1500m` gives 1). The pod then also runs at most that many flush builds at once across all namespaces its WAL indexer works on (`KOSHA_WAL_INDEXER_CONCURRENCY`); compaction builds do not count against it and run beside them. That pod-wide bound overrides a higher explicit value here: with `limits.cpu: 2` and this set to `4`, each round still splits into 4 segments, but only 2 build at a time. An indexer with no CPU limit gets the node's CPU count as both its writers and its flush-build bound (on a 32-CPU node, 32); every shipped manifest sets `limits.cpu` | `4` (`indexer` in split mode: CPUs from `limits.cpu`) | writers |
| `KOSHA_MIN_DOCS_PER_FLUSH_WRITER` | Backlog per writer before a flush splits across several writers | value of `KOSHA_FLUSH_THRESHOLD` | documents |
| `KOSHA_SEGMENT_BUILD_MEMORY_BYTES` | In-memory postings per segment build before spilling sorted runs to disk (`kosha-segment`) | `268435456` (256 MiB) | bytes |
| `KOSHA_BUFFERED_UPSERTS` | Keep ID-colliding upserts in the write buffer and tombstone superseded flushed copies atomically on flush instead of building a synchronous `-upsert-` segment (Phase V.1). Auto-enabled on `ingest` when `KOSHA_WAL_INDEXING=indexer` | `off` (`on` under `KOSHA_WAL_INDEXING=indexer`) | bool |

### Bulk loads on an S3 WAL

The defaults suit a steady trickle of writes: a 1,000-document or 1 s flush keeps writes visible
quickly. A backfill of millions of documents with many concurrent writers needs fewer, larger
segments, and enough concurrent writes to hide the S3 PUT latency (#785).

How a write is acknowledged with `KOSHA_WAL_MODE=s3`: each write queues its WAL record and waits
for the group commit (one conditional PUT) that carries it. It does not build segments or publish
the manifest: a write that takes the namespace past a flush trigger hands it to a background flush
worker (`KOSHA_FLUSH_WORKERS`), so concurrent writes no longer queue behind a publication. Concurrent writes share that PUT,
whether they go to one namespace or to many. Each WAL stripe puts up to `KOSHA_WAL_INFLIGHT_GROUPS`
groups at once (`KOSHA_WAL_INFLIGHT_BYTES` of frames), so a write that arrives while a PUT is in
flight gathers with the writes around it (for `KOSHA_WAL_GROUP_COMMIT_MS`) and starts the next
group's PUT instead of waiting for the one in flight. Groups are still acknowledged in log order: a
group is acknowledged only once it and every group put before it have landed, and when one fails,
every group put while it was in flight fails too. An acknowledgement therefore takes about one PUT
round trip, plus one small GET when another group was in flight (see "Several groups in flight"
below), and throughput grows with the number of concurrent writers, up to the 16 MiB group cut per PUT.
A write whose group the object store did not take transiently (S3 throttling, a 5xx, a timeout),
or that was put behind such a group, gets HTTP 503 `unavailable` with `reason: object_store`; its
`details.outcome` follows the write's own put (see [errors.md](api/errors.md)): `not_applied` when it
was never sent or refused before acting, `unknown` when it landed or its outcome is unknown. A
permanent store answer (403, KMS access denied) stays a 500, and so do the groups put behind it.

**Several groups in flight.** One namespace always uses one stripe, and that stays so: a namespace's
`wal_checkpoint` is one position in one stream, so its records cannot be split over two streams
without a merge order and a per-stream checkpoint. Instead, one stripe puts several groups at once,
which gives a hot namespace the same concurrency. Three rules keep a later group's object, which can
land before an earlier one's, from being read or acknowledged too soon (`WalWriter` in
`crates/kosha-write/src/wal.rs`):

- `_wal/{writer}/meta/frontier-{epoch}` is a key below which every group is resolved, one entry per
  writer epoch (below). Indexer pods take the newest epoch's and read nothing at or past it, so they
  never index (and checkpoint) past a group still being put, and a replaced pod's late write cannot
  move it backwards. The ingest pod advances it from a background thread, one small PUT at a time, at
  most every 100 ms (10 PUTs/s per stripe); readers poll once a second, so that delays nothing.
- Every ingest process claims `_wal/{writer}/meta/epoch-{n}` (create-if-absent) when it opens the
  stream, before listing it, and starts its LSNs 2^32 above what it listed. A group put while another
  was in flight is acknowledged only after a GET of `meta/epoch-{n+1}`, started after the group
  landed, finds nothing, so a replacement pod either lists that group or the old pod stops.
- A group put alone is fenced by its key, as before: an opener also puts an empty object at the key
  right after the newest object it listed, which is where the previous pod puts its next lone group.

Readers trust a frontier only while the stream's gate (below) is listed, and read a stream without
it whole, as before this change.

Reader cost: each indexer poll reads the epoch hint and probes one epoch and one frontier entry (3
small GETs per stripe) on top of the listing and the GET of every group object below the frontier
that it already did.

**Upgrades and rollbacks.** An indexer pod from before this change does not know the frontier and
could index a later group past an earlier one still being put. So an ingest pod of this version also
puts a 4-byte object at key `2^62` (`GATE_KEY`) when it opens the stream; older readers decode it as
a torn group and fail every scan (`WARN: WAL indexer: failed to scan WAL stream`) until they are
upgraded, so during a rollout indexing pauses instead of losing records. Rolling ingest back is safe:
the older writer removes the object as a torn tail (keeping a copy under `_wal/{writer}/torn/`) and
continues its LSNs above `2^62`; with the gate gone, upgraded indexers read its stream whole.

`meta/epoch-{n}` entries (a few bytes, one per ingest process start) are kept: an old process is
fenced by its successor's entry, so deleting one could let a stale process acknowledge again. An
opener deletes the earlier epochs' `frontier-*` entries once it has written its own.

Recommended settings for the ingest pod during a bulk load:

| Variable | Bulk value | Why |
| --- | --- | --- |
| `KOSHA_FLUSH_THRESHOLD` | `20000` to `50000` | Fewer, larger segments: each flush adds a segment and a manifest publication that lists every segment |
| `KOSHA_FLUSH_BYTES` | `67108864` (the default) to `268435456` | Caps a flushed segment, and the memory one namespace's buffer holds, when documents are large. 20,000 documents with 1536-d vectors are several hundred MB, so with vectors the byte limit, not the document count, decides |
| `KOSHA_FLUSH_MAX_AGE_MS` | `5000` to `30000` | The idle-flush timer otherwise cuts a segment about every second under constant load. Writes are durable in the WAL either way; this only delays visibility |
| `KOSHA_WAL_STRIPES` | `4` to `8` | Namespaces on different stripes commit in parallel PUTs. One namespace always uses one stripe |
| `KOSHA_WAL_GROUP_COMMIT_MS` | `2` (the default) to `20` | Gathers more writers into each PUT once concurrency is seen. A lone writer never waits |
| `KOSHA_FLUSH_WORKERS` | `4` (the default) to `8` | Namespaces flushed and published in parallel, off the write path |
| `KOSHA_MAX_UNINDEXED_DOCS`, `KOSHA_MAX_UNINDEXED_BYTES` | leave set | The backpressure (429 with `Retry-After`) that stops a loader from outrunning flushes |

On the loader side: run 8 to 32 concurrent writers, more than one per namespace when a namespace is
large (they share PUTs), send batches of a few hundred to a few thousand documents, and back off on
429. Restore the trickle defaults when the load ends, so small writes become visible quickly again.

Watch `kosha_namespace_segments_max` and the per-namespace `segments` in `GET /v1/stats` (see
[`metrics.md`](metrics.md#writes)). A namespace whose segment count keeps climbing during the load
is flushing faster than compaction merges: raise the flush thresholds, or give the indexer more
compaction capacity (`KOSHA_COMPACTION_MAX_CONCURRENT`, a shorter `KOSHA_COMPACTION_INTERVAL_MS`,
more indexer replicas for the duration of the load). The indexer HPA in `k8s/` scales on CPU, which
does not see merge debt; scaling it on segment count is not done yet.
`kosha_write_stage_seconds{stage="wal_append"}` is the time a write waits for the WAL, and
`kosha_wal_group_records_total / kosha_wal_groups_total{outcome="ok"}` how many writes share a PUT.

## WAL

Read in `GroupCommitConfig::from_env` (`crates/kosha-write/src/wal.rs`).

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_WAL_GROUP_COMMIT_MS` | How long a commit waits for more records once concurrent writers are seen; `0` commits when the previous fsync (or PUT) ends. A single writer never waits. Writers to one namespace share commits too (#785) | `2` | milliseconds |
| `KOSHA_WAL_GROUP_COMMIT_BYTES` | Size at which a commit group is cut | `16777216` (16 MiB) | bytes |
| `KOSHA_WAL_INFLIGHT_GROUPS` | `KOSHA_WAL_MODE=s3`: groups each stripe puts at once (clamped to 1..=1024); `1` puts one group at a time (up to two PUT round trips per acknowledgement). With `D` slots a write that finds them busy waits on average `PUT / (2D)` for one, gathering the writes behind it into its group meanwhile: `4` bounds that to an eighth of a PUT (~6 ms on S3) while keeping groups large, and covers the four to six multi-MB PUTs that 10–20K chunks/s need in flight. More slots buy a few ms for many more, smaller PUTs. The local WAL always commits one group at a time. WAL readers (indexer discovery and tail reads, shard handoff replay) fetch the same number of objects at once per read, so they keep up with the writer; per indexer pod that is up to this times `KOSHA_WAL_INDEXER_CONCURRENCY` GETs, each holding at most one group | `4` | groups |
| `KOSHA_WAL_INFLIGHT_BYTES` | `KOSHA_WAL_MODE=s3`: frame bytes each stripe has in flight (one more group may start below it, so the bound is this plus one group). Four 16 MiB groups: 20K chunks/s of 1536-d vectors is ~170 MB/s and a multi-MB group PUT took ~230 ms on staging, ~39 MB in flight. Each in-flight byte is held twice while its PUT runs (the frames and the SDK's request body). Capped (with `KOSHA_WAL_GROUP_COMMIT_BYTES`) at 4 GiB, so a replaced writer's groups in flight fit inside the 2^32 LSNs its successor skips | `67108864` (64 MiB) | bytes |
| `KOSHA_WAL_COMPRESSION` | WAL v4 frame compression (`zstd`, `zstd:<1-19>`, or `none`/`off`). Compresses on caller threads outside the commit lock and falls back to v3 when compression does not shrink a record (Phase V.2) | `zstd` (level 1) | enum |
| `KOSHA_WAL_MODE` | `local` keeps the WAL on the ingest pod's disk; `s3` writes every group-commit file to S3 (create-if-absent) before acknowledging it (#236). `s3` needs **s3** and `KOSHA_S3_BUCKET` (`main.rs`) | `local` | enum |
| `KOSHA_WAL_WRITER_ID` | `KOSHA_WAL_MODE=s3`: the writer stream, stored under `_wal/{id}/`. Give each ingest writer its own | `default` | string |
| `KOSHA_WAL_STRIPES` | Number of independent WAL stripes (clamped to 1..=64) so distinct namespaces/shards commit in parallel. Under `KOSHA_WAL_MODE=s3`, stripes live under `_wal/{writer}-s{0..N-1}/` (`1` keeps `_wal/{writer}/`). Under `KOSHA_WAL_MODE=local`, stripe `0` uses `_wal/` and stripes `1..N-1` use `_wal/s{1..N-1}/` | `1` | stripes |
| `KOSHA_LOCAL_WAL_ROLL_BYTES` | `KOSHA_WAL_MODE=local`: target roll size for each stripe's active append-only `.wal` file before rotating to a new file and syncing the parent directory (`sync_data()` per commit in between, eliminating per-batch create/rename/dir-fsync overhead). Set `0` for legacy one-file-per-commit writes | `67108864` (64 MiB) | bytes |
| `KOSHA_WAL_S3_TIMEOUT_MS` | `KOSHA_WAL_MODE=s3`: deadline for each S3 WAL call (`s3_wal.rs`) | `10000` | milliseconds |

## Compaction

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_COMPACTION_INTERVAL_MS` | Background compaction scheduler period on pods that run it (`indexer`, `standalone`, and `ingest` unless `KOSHA_COMPACTION_ON_INGEST=false`); `0` disables it (`compaction_sched.rs`). Benchmarks and the conformance suite set `0` | `30000` | milliseconds |
| `KOSHA_COMPACTION_ON_INGEST` | Whether a writer pod (`ingest`, `standalone`) runs the compaction scheduler. Set `false` once an `indexer` pod compacts (k8s base does). The admin compaction API still works either way | `true` | flag |
| `KOSHA_COMPACTION_MAX_CONCURRENT` | Compaction passes at once, including API jobs. Must be > 0 | `1` | passes |
| `KOSHA_COMPACTION_MEMORY_BUDGET_BYTES` | Bytes of memory all running compaction merge groups may hold together (`compaction_memory.rs`). Before a group hydrates, its peak is estimated from the input footers: one f32 copy of each vector plus 96 B of entries, every filter value as the writer holds it (from the columnar filter stats; legacy `filters.bin` segments: one 64-byte value per field per document), 3 KiB per document, plus `KOSHA_SEGMENT_BUILD_MEMORY_BYTES` and 512 MiB of upload buffers; an input without a footer counts its on-disk bytes. Groups are admitted first come, first served: one that does not fit beside running groups waits, one larger than the budget is cut to its first inputs that fit, and one that cannot fit with two inputs runs two inputs with no other group (metrics `kosha_compaction_memory_*`). Unset: the container's cgroup memory limit minus 1/10 of it (writeback headroom, the kernel's default `vm.dirty_background_ratio`) minus the memory the process uses outside running groups (resident anonymous memory less jemalloc's resident but unused pages, which a finished merge leaves for 10 s and the next merge reuses), re-sampled at every admission. While running groups are below their reserved peak, their unused share can hide the same amount of growth elsewhere. A group whose two smallest inputs alone exceed the whole budget still runs (alone, with a `WARN: compaction: memory admission` line and `outcome="alone"`): admission makes it the only merge on the pod but cannot make it smaller, so it can still be OOM-killed; lower `KOSHA_COMPACT_MAX_SEGMENT_BYTES` or raise the pod limit if that line appears. No cgroup limit means no admission. `0` turns admission off | cgroup limit minus 1/10 minus memory in use | bytes |
| `KOSHA_COMPACT_TOMBSTONE_RATIO` | Experimental (#464). A segment whose tombstoned share of documents is at or above this fraction is a tiered compaction input whatever its size, goes first, and is rewritten on its own when nothing else fits with it, which expunges its deleted documents and their vectors. It also makes `needs_compaction` true. Unset, it is never considered: large segments keep their deletes until a `full` pass. A fraction in (0, 1], e.g. `0.2`; unset or `off` disables it | off | ratio |
| `KOSHA_COMPACT_MAX_SEGMENT_BYTES` | Largest merged segment; `0` removes the cap. A request's own value overrides it (`compact_options`) | `5368709120` (5 GiB) | bytes |
| `KOSHA_COMPACT_MAX_SEGMENTS_PER_MERGE` | Cap on how many segments one tiered compaction pass may merge (must be >= 2). A request's `max_segments_per_merge` overrides it | `32` | segments |
| `KOSHA_COMPACT_MAX_MERGEABLE_DOCS` | Per-segment document ceiling for tiered compaction inputs; segments at or above this count are skipped unless tombstone-heavy. `0` disables the doc-count cap so tiered merges are bounded solely by `KOSHA_COMPACT_MAX_SEGMENT_BYTES` (`compaction.rs`) | `500000` | docs |
| `KOSHA_LAYOUT_COMPACTION` | G2/G3 phase B global switch (`layout_compaction.rs`): arrival-neighbour merges for namespaces without a clustering key, clustered levels (sorted flushes, levelled partial merges, trivial moves, multi-output merges) for namespaces with one, learned keys applied automatically, and the background rewrite. `bulk` (G2/G3 phase F) turns on the same, except that a clustered namespace is compacted by bulk sort-once instead of levels: flushes stay sorted level-0 runs, merged once 32 at a time to bound the segment count, and each key range (overlap component of level-0 runs) is k-way merged once into a sorted generation when it reaches `KOSHA_LAYOUT_BULK_SIZE_BYTES` or gets no flush for `KOSHA_LAYOUT_BULK_COLD_MS`; where more than 4 generations cover a key, the 4 smallest there (fewer when they do not fit) merge into the lowest of them, in key-range units of whole segments, each within the job bound and published on its own (level 0 is tiered and sorted between units); generations with disjoint key ranges never merge; namespaces under twice the segment cap stay on main's tiered rule. Each such job logs one `layout-compaction: ns=… mode=bulk kind=… trigger=…` line. Off writes no `av`/`lv` manifest fields and selects exactly as before. A namespace whose schema says `layout.disabled`, or that is outside `KOSHA_LAYOUT_COMPACTION_NAMESPACES`, is treated exactly as with the switch off: main's merge selection, no `av`/`lv` written, unsorted flushes, no learner evidence, evaluation or applied key, no rewrite reservation (its `ck` key bounds are those of a declared key, as with the switch off). **Set it on every role that should take part, query pods included**: a query pod with it off records no learner evidence, so its searches never count | off | flag |
| `KOSHA_LAYOUT_COMPACTION_NAMESPACES` | Rollout scope of `KOSHA_LAYOUT_COMPACTION` (phase D): comma-separated entries, each a namespace-name prefix, or, when it contains `*` (any run of characters, `/` included) or `?` (one character), a glob over the whole name. Names are the stored ones (`<tenant>/<namespace>`); a shard (`<root>/_shard-NNNN`) is matched by its root. When set, arrival-neighbour merges, clustered levels, sorted flushes, the learner (evidence, evaluation, apply, shard push) and the rewrite apply only to matching namespaces; every other namespace behaves exactly as with the switch off. A learned key is refused outside the scope even with the switch off. Unset, empty or only blanks = every namespace. Set the same value on every role. Example: `acme/pilot-,*/canary-*` | unset (every namespace) | list |
| `KOSHA_LAYOUT_BULK_SIZE_BYTES` | `KOSHA_LAYOUT_COMPACTION=bulk` only: unsorted (level-0) bytes in one key range that start its bulk sort, θ. A range past the per-job bound (`KOSHA_CACHE_MAX_BYTES` / (2 × `KOSHA_COMPACTION_MAX_CONCURRENT`), unbounded when the cache is unbounded) is sorted in several jobs, one generation each. On an S3-backed `indexer` (phase G) a bulk job streams its sorted inputs by 1 MiB ranged reads instead of hydrating them and uploads each output before its publish, so the per-job bound is this size trigger instead (a sort or runs-merge reads at most θ: ~19 min at 43 MB/s for 50 GB; a runs-merge of larger generations runs as several key-range units of whole segments, each at most θ and published on its own, with level 0 served between them), within a time bound of half of min(`KOSHA_GC_ORPHAN_GRACE`, 24 h) at 43 MB/s (a laptop-measured merge rate; 1.86 TB at 24 h). After a streamed job fails, its namespace runs hydrated jobs only for 3 h, doubling per consecutive failure up to 24 h, applied when one output (the segment cap) plus 0.5 GiB of read windows fit a job's share of `KOSHA_CACHE_MAX_BYTES`. A local test can scale it down with its data (e.g. 1 GB for a 5 GB load) | `50000000000` (50 GB) | bytes |
| `KOSHA_LAYOUT_BULK_COLD_MS` | `KOSHA_LAYOUT_COMPACTION=bulk` only: a key range that has received no flush for this long is sorted. Measured from when the compaction scheduler first saw each manifest version (in memory; a restart dates every pending flush to the restart), so it fires up to one `KOSHA_COMPACTION_INTERVAL_MS` late | `600000` (10 min) | milliseconds |
| `KOSHA_LAYOUT_QUANTILES` | Quantile-normalise Z-order key images (sampled once at a key's first rewrite, stored in the layout). Measured to move pruning between the key columns rather than cut it in total, hence off | off | flag |
| `KOSHA_LAYOUT_REWRITE_BYTES_PER_SEC` | Cluster-wide rate of the background rewrite of legacy segments into a new layout epoch: one token bucket in the control store (`kosha.layout_rewrite_budget`) that every indexer reserves from before a pass and refunds after it (10 minutes of burst, at least one segment cap). Per process without a Postgres control plane. Proposal, not tuned | `33554432` (32 MiB/s) | bytes/s |
| `KOSHA_LAYOUT_REWRITE_INTERVAL_SECS` | At most one rewrite job per namespace per this interval, cluster-wide (`kosha.layout_namespace_state.last_rewrite_at`). Proposal | `600` | seconds |
| `KOSHA_LAYOUT_LEARN_TICK_SECS` | How often the learned-key evaluation round runs on a pod that runs the compaction scheduler (each namespace is evaluated at most once per learner day) | `3600` | seconds |
| `KOSHA_LAYOUT_LEARN_DAY_SECS` | Length of a learner "day" (evidence buckets, dwell, payback); compressible for tests | `86400` | seconds |
| `KOSHA_LAYOUT_LEARN_WINDOW_DAYS` | Days of wasted-open evidence a field is scored on | `14` | days |
| `KOSHA_LAYOUT_LEARN_MIN_DAYS` | Days since the first observation before any key is applied | `7` | days |
| `KOSHA_LAYOUT_LEARN_MIN_QUERIES` | Filtered searches in the window before any key is applied | `1000` | searches |
| `KOSHA_LAYOUT_LEARN_MARGIN` | A challenger must score this multiple of the current key | `2.0` | ratio |
| `KOSHA_LAYOUT_LEARN_CONSECUTIVE` | Evaluations in a row the same challenger must win | `2` | evaluations |
| `KOSHA_LAYOUT_LEARN_PAYBACK_DAYS` | Days of predicted saving that must pay for the measured rewrite cost | `30` | days |
| `KOSHA_LAYOUT_LEARN_DWELL_DAYS` | No key change within this many days of the last | `30` | days |
| `KOSHA_LAYOUT_LEARN_COOCCUR` | Share of searches the top two fields must share for a Z-order key of both | `0.30` | ratio |
| `KOSHA_LAYOUT_LEARN_RETENTION_DAYS` | Learner days of evidence kept in `kosha.namespace_filter_stats` (and idle learner states); at least the window + 1 | `30` | days |
| `KOSHA_LAYOUT_EVIDENCE_FLUSH_SECS` | How often a pod flushes its learner evidence deltas (searches on query pods, flushed bytes entering compaction on indexers) to the control store in one additive-upsert transaction; also once when the pod drains. A pod killed between flushes loses at most this much evidence | `300` | seconds |

## Segment garbage collection

Read in `GcSettings::from_env` (`crates/kosha-server/src/segment_gc.rs`). Durations take plain
seconds or a unit (`90s`, `5m`, `1h`).

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_GC_GRACE` | How long a retired segment or deletion generation stays in the object store after the publish that dropped it, before `POST /v1/admin/gc` may delete it | `1h` | duration |
| `KOSHA_GC_ORPHAN_GRACE` | How old an object no manifest ever referenced must be before GC deletes it. A streamed bulk job (`KOSHA_LAYOUT_COMPACTION=bulk` on an S3 indexer) uploads its outputs before publishing them: it publishes only within half of min(this grace, 24 h) of its first upload. A GC run never uses less than 24 h, whatever this setting or a request's `orphan_grace_seconds` says (a value below is raised, with a WARN), so a lower value has no effect | `24h` (minimum `24h`) | duration |
| `KOSHA_LOCAL_GC_GRACE` | How long a retired segment's local files stay after the publish that dropped it (and after every search that could read them ends) | `5m` | duration |
| `KOSHA_LOCAL_GC_INTERVAL_MS` | How often each pod reclaims retired local segments; `0` disables | `60000` | milliseconds |
| `KOSHA_RETENTION_INTERVAL_MS` | How often whole-segment retention sweeps expire segments older than `retention.max_age` (#708); `0` disables | `60000` | milliseconds |
| `KOSHA_VERSIONED_TOMBSTONE_GRACE` | How long versioned delete tombstones stay in the manifest to block stale conditional writes before compaction prunes them (#948). Accepts plain seconds or `ms`/`s`/`m`/`h`/`d`; `0` prunes on the next compaction | `7d` | duration |

The Kubernetes `kosha-segment-gc` CronJob uses `KOSHA_GC_INGEST_SCHEME` as the URL scheme for
`POST /v1/admin/gc`. The base manifest sets it to `http` for plaintext ingest; the
`internal-tls` component sets it to `https` and mounts the CA for verification.

## Deleted namespaces (cache purge, acknowledgements and retry)

Read in `PurgeSettings::from_env` (`crates/kosha-server/src/deletion_purge.rs`). All are off
unless set. A value that is not a whole number of milliseconds (or `on`/`off` for the switches)
stops the server at startup, and so does `KOSHA_DELETION_REQUIRE_ACKS=on` without a purge
interval, or with a liveness window shorter than three intervals.
See "Deleting a namespace" in the README for what a pass removes and when.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_DELETION_PURGE_INTERVAL_MS` | How often this pod (any role) reads the deletion records it has not handled and removes the deleted namespaces' and tenants' cached copies from its memory and local disk. The first pass runs at boot and reads every record. Default on at 60 s (#990); `0` or `off` disables | `60000` | milliseconds |
| `KOSHA_DELETION_RESUME_INTERVAL_MS` | How often a writer pod (`ingest` or `standalone`) retries the storage reclaim of pending deletion records (namespaces, branches and tenants; namespaces first), starting at boot. A record that stays pending waits twice as long before each further try, up to one hour. A namespace or branch retry takes the namespace's writer lease first and is skipped while another writer holds it; with `KOSHA_WRITER_LEASE=off` there is no such guard, so do not set this where two writer pods can overlap. A tenant retry deletes whatever keys and namespaces the tenant id has when it runs. Records of `migrate-namespace` sources are finished by that tool, not retried. Ignored on `query` and `indexer` pods. Unset or `0`: off | unset (off) | milliseconds |
| `KOSHA_DELETION_REQUIRE_ACKS` | `on`: a deletion recorded on this pod completes only once every live pod that runs the purge has acknowledged that it removed its cached copies (`acks_required` on the record). Needs `KOSHA_DELETION_PURGE_INTERVAL_MS` on this pod. Set it on the writer pods; every pod with the purge on registers and acknowledges regardless | `off` | switch |
| `KOSHA_POD_LIVENESS_MS` | A pod whose last heartbeat (one per purge pass) is older than this is not waited for: the bound on how long a pod that died can hold a record pending. Must be at least three purge intervals | `300000` (5 min) | milliseconds |
| `KOSHA_POD_ID` | This pod's id in the pod registry and on its acknowledgements and export claims. Keep it stable across restarts of the same pod | `HOSTNAME`, else a random id per process | string |
| `KOSHA_NAMESPACE_DELETE_CONFIRM` | `on`: `DELETE /v1/namespaces/{ns}` must carry `?confirm=<ns>` (the unqualified name), else 400. Off keeps every existing caller working | `off` | switch |

## Namespace exports

Read in `ExportSettings::from_env` (`crates/kosha-server/src/exports.rs`). Exports are off
unless `KOSHA_EXPORTS=on`; a malformed value stops the server at startup. Set the same values on
every pod: writer pods run and expire exports, any pod serves the status and download routes.
See "Exports" in the README.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_EXPORTS` | `on` lets tenants start exports (`POST /v1/namespaces/{ns}/exports`) and runs the export sweep on writer pods. Off: starting one answers 404, existing exports can still be read, downloaded and deleted, and a writer pod fails any export still pending or running at boot (releasing its pins) | `off` | switch |
| `KOSHA_EXPORT_TTL_SECS` | How long a completed export stays downloadable before the sweep deletes its objects (state `expired`). At least 60 | `604800` (7 days) | seconds |
| `KOSHA_EXPORT_PART_BYTES` | JSON bytes per part before a new part starts (each part is read whole into memory for its upload). At least 1 MiB | `268435456` (256 MiB) | bytes |
| `KOSHA_EXPORT_PRESIGN_SECS` | Lifetime of the presigned S3 `GET` URLs the status route returns (capped at 7 days) | `900` | seconds |
| `KOSHA_EXPORT_MAX_ACTIVE` | Pending or running exports one tenant may have at once; more is a 429 | `2` | count |

## Segment format (rollout and rollback gates)

Writers emit the newest stable format by default. Pin an older version during a rolling deploy, or
before rolling back, until every reader understands the newer one. Read once in
`crates/kosha-segment/src/lib.rs`.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_POSTINGS_WRITE_VERSION` | Inverted-postings version written by indexing and compaction: `4`, `5`, `6` (bit-packed full scoring blocks; default since #386: 10.3% smaller postings and 7-10% lower warm OR p50/p99 than `5` on 10M MS MARCO), or `7` (experimental: also packs positions and uses the skip entry for singleton scoring blocks). Readers before d7a6ec7 cannot read `6`: set `5` until every reader is newer, and before rolling back past it. Changing the setting affects new segments only; older binaries still cannot read segments already written in a newer format | `6` | version |
| `KOSHA_VECTOR_WRITE_VERSION` | Vector-index write tier: `1` (flat), `2`–`4` (posting-based), or `5` (experimental #458, adds p50 and p90 alongside max in `vector.offsets`; on-disk headers 6–8 for f32/i8/RaBitQ). Enable tier 5 only after all readers support it. To roll back to older readers, restore tier 4 and rewrite tier 5 segments before downgrading | `4` | version |
| `KOSHA_KNN_SEGMENT_SUMMARIES` | Set to `1` to write coarse vector centroids in segment footers during offline builds, flushes and compaction, for use by `KOSHA_KNN_SEGMENT_NPROBE`. Has no effect on flat vector indexes | off | flag |
| `KOSHA_SEGMENT_TERM_MAXIMA` | Experimental (G5b). Write a `term_maxima.bin` sidecar in every segment built (flush and compaction): per-term `df` and block `(max_tf, min_field_length)` frontiers for the highest-`df` combined terms, one shared bound for the rest, so query nodes can bound a segment's BM25 score without opening it (`KOSHA_TERM_MAXIMA_PLAN`). `1`/`true` = 1024 head terms (~10 bytes each on disk), `<n>` = `n` head terms (1..65536). Skip-table postings formats only (v5+), not two-tier segments | off | flag / count |
| `KOSHA_VECTOR_STORE` | Where vector field values are stored: `sidecar` (`doc_vectors.bin`) or `inline` (in `doc_store.bin`). Set `inline` before rolling back past #243. With `inline`, the server refuses to start if `KOSHA_VECTOR_QUANTIZATION` or `KOSHA_VECTOR_QUANTIZATION_FIELDS` asks for i8 or rabitq (a quantized column must be rescored from `doc_vectors.bin`); a library writer configured that way writes the column f32 and logs once | `sidecar` | enum |
| `KOSHA_DOC_STORE_COMPRESSION` | Experimental (research #388). `zstd`: new segments store each `doc_store.bin` record as its own zstd frame with a per-segment trained dictionary (kept in the `doc_store.offsets` trailer), and vectors always go to `doc_vectors.bin`. `auto`: fresh segments raw, merges keep their inputs' format. `none`: always raw (compact with this before rolling back past #388; older readers cannot read compressed segments) | `auto` | enum |
| `KOSHA_DOC_STORE_ZSTD_LEVEL` | zstd level for a compressed doc store (1-22) | `3` | int |
| `KOSHA_DOC_STORE_ZSTD_DICT_BYTES` | Dictionary size trained per segment; `0` compresses records without a dictionary | `65536` | bytes |
| `KOSHA_DOC_STORE_ZSTD_SAMPLE_BYTES` | Record bytes sampled (even stride) to train the dictionary | 100x dictionary, max 16 MiB | bytes |
| `KOSHA_VECTOR_QUANTIZATION` | How new segments store vector posting entries: `f32`, `i8` (scalar-quantized, vector index version 4, #210), `rabitq` (RaBitQ 1-bit codes against the posting centroid, vector index version 5; ~30x smaller than `f32` at 1024 dims) or `f16` (the unit vector in IEEE binary16, vector index version 9, or 10 at `KOSHA_VECTOR_WRITE_VERSION=5`). `i8` and `rabitq` rescore their shortlist from `doc_vectors.bin`. `f16` is never rescored: each cosine moves by at most 2^-11 (~1e-5 measured), `doc_vectors.bin` stays the only full-precision copy, and a 1536-d segment is ~24% smaller (one f32 copy plus one f16 copy of every vector, instead of two f32 copies), with half the posting bytes a cold kNN reads. Turn a quantized mode on only once every query pod reads its version; turn it off and compact before rolling back past `i8`/`rabitq`. `f16` is one-way for the server version, like `KOSHA_POSTING_SHARD_LAYOUT=sized`: a release before it cannot parse an f16 segment's footer and fails every search that reads the segment, and compaction does not rewrite every existing segment (a namespace's lone segment, or segments past the merge limits, are never merged). Set `f16` only once every pod (query, ingest, indexer, `kosha-build-segments`) runs a release that reads it; to stop, set `f32` again (roll back the setting, never the reader). Before deploying an older release anyway, `scripts/sized_posting_segments.py --f16 --bucket … --prefix …` must report 0 f16 segments | `f32` | enum |
| `KOSHA_VECTOR_QUANTIZATION_FIELDS` | Per-field overrides of `KOSHA_VECTOR_QUANTIZATION`, e.g. `body_emb:rabitq,title_emb:f32` or `body_emb:f16` | empty | list |
| `KOSHA_VECTOR_RESCORE_FACTOR` | A quantized column rescores its best `k * factor` probe candidates with the f32 vectors in `doc_vectors.bin` (#210). A `rabitq` column also rescores every candidate its error bounds cannot rule out of the top `k`, up to `8 * k * factor`. Exact vectors come from the whole `doc_vectors.bin` when it is local, otherwise from ranged reads of just the shortlisted vectors (a query node; the scoring set hydrates the sidecar's header). Duplicates (identical estimate and bound) take one slot: every representative is read, then the other copies of groups in the top `k`, at most `slots + k * (k - 1)` per segment. A vector that cannot be read fails the segment (503, or 429 when shed); a quantized column with no `doc_vectors.bin` (inline vectors) or a sidecar without the field fails the search as a non-retryable internal error. `0` disables rescoring: estimates are returned as final, logged at startup | `4` | multiplier |
| `KOSHA_VECTOR_DOT_LANES` | Experimental (#382): accumulator lanes of the f32 dot that the SPFresh posting scans (exact restricted scan, `knn_search_within_lazy`, `knn_search_lazy`) score f32 posting entries with: `8`, `16`, `32` or `64`. Not covered: centroid ranking, quantized-column rescoring against `doc_vectors.bin`, sidecar/HNSW exact search. `8` is the existing kernel, bit for bit; wider ones differ in the last float bits. Meant to be measured together with an image built with `KOSHA_RUSTFLAGS` (Dockerfile build arg) | `8` | lanes |
| `KOSHA_VECTOR_RABITQ_ESTIMATOR` | Experimental (#382): how a `rabitq` column's codes are scored at query time. `lut` reads a 256-entry f32 table per code byte (128 KiB per query at 1024 dims); `popcount` quantizes the rotated query to 4 bits and scores with AND + popcount (RaBitQ §3.3.2), with an error bound widened by the query rounding. Query-time only, same on-disk codes; unknown values fall back to `lut`. On the default baseline-x86-64 image there is no `popcnt` instruction, so the count is a software popcount; measure it with an image built with `KOSHA_RUSTFLAGS="-C target-cpu=x86-64-v3"` (or `+popcnt`). When either #382 variable is set, or the image is built above baseline x86-64, the server logs one `vector kernels (#382, experimental): ...` line at startup | `lut` | enum |
| `KOSHA_VECTOR_BUILD_REFINE` | Whether a from-scratch vector index build (every flush, `KOSHA_VECTOR_COMPACTION=rebuild`, and compaction's fallback) refines balanced bisection's postings by nearest-centroid reassignment and a LIRE rebalance, tightening posting radii (#253). `off` builds exactly as before. Same on-disk format either way | `on` | enum |
| `KOSHA_VECTOR_REASSIGN_RADIUS` | Experimental (#459): how many nearest postings LIRE reassignment considers after a split, in every vector build and compaction. SPFresh uses 64; on the #459 synthetic sweep 64 scanned far fewer vectors at recall@10 = 0.95 for ~27% more build time. Same on-disk format | `8` | integer 1–1024 |
| `KOSHA_DOC_REORDER` | Experimental (#385). `bp` writes compaction outputs, and `kosha-build-segments` segments (unless `--doc-reorder` is given), with documents renumbered by recursive graph bisection so documents sharing terms get nearby `doc_seq`s. Same on-disk format; results are unchanged (ties break on `_id`). Compaction only reorders when `KOSHA_DOC_REORDER_COMPACTION_MAX_DOCS` also allows it. `posting` (#456, research) applies to `kosha-build-segments` only: each segment's documents are numbered posting by posting of the `--vector-field` index, so every vector posting covers one contiguous `doc_seq` range; flush and compaction treat it as `off`. `off` writes in ingest order exactly as before | `off` | enum |
| `KOSHA_DOC_REORDER_COMPACTION_MAX_DOCS` | Experimental (#385). With `KOSHA_DOC_REORDER=bp`, compaction reorders a merge only when its live documents (inputs minus pre-merge deletes) number at most this; BP compaction buffers the whole merged output (stored fields and sidecar vectors) in memory, so a larger merge streams in input order and logs a warning. `0` never reorders in compaction | `0` | documents |
| `KOSHA_VECTOR_COMPACTION` | How compaction builds merged vector indexes: `lire` seeds each column from its largest input's postings and repairs them with SPFresh's LIRE split / merge / reassign; `rebuild` re-clusters every vector (#253); `centroids` (opt-in, changes kNN results) starts from the inputs' posting centroids (inputs of at least 8,192 vectors, weighted by their members in the output, the `ceil(docs / 64)` heaviest), assigns every vector to its exact nearest one, refines 2 rounds and rebalances; it falls back to `lire` when those inputs hold under half the column. Every compaction logs `build_path` and `cohesion` per vector column | `lire` | enum |
| `KOSHA_VECTOR_COMPACTION_PROFILE` | `1` logs per-column posting membership and byte counts after LIRE-mode compaction for the [posting-indirection experiment](research/463-posting-indirection.md). Adds comparison work but does not change writes or queries | off | flag |
| `KOSHA_VECTOR_REBUILD_TOMBSTONE_RATIO` | Experimental (#464). With `KOSHA_VECTOR_COMPACTION=lire`, a compaction discards a column's LIRE-repaired index and clusters it from scratch when at least this share of the seeded postings' members was deleted, tombstoned or upserted away. Each compaction logs one `INFO: compaction ... vector field ...` line per seeded column with every signal these thresholds read. Unset or `off` disables it | off | ratio |
| `KOSHA_VECTOR_REBUILD_RADIUS_INFLATION` | Experimental (#464). Same, when the LIRE index's p90 posting radius is at least this multiple of the reference p90: the last from-scratch build's, carried in the column's footer metadata (`radius_reference`), else the adopted input's own | off | multiplier |
| `KOSHA_VECTOR_REBUILD_NPA_VIOLATIONS` | Experimental (#464). Same, when at least this share of up to 256 sampled vectors has a nearer centroid than its own posting's | off | ratio |
| `KOSHA_VECTOR_REBUILD_MIN_CHANGED` | Experimental (#464). The thresholds above fire only when at least this share of the column changed in the compaction (not in an untouched posting of the adopted input; O'Neil's batch-merge M) | `0` | ratio |
| `KOSHA_TEXT_FILTER_IGNORE_ABOVE` | Longest `Text` value copied into filter columns, like Elasticsearch's `ignore_above`; `off` copies every value | `256` | characters |
| `KOSHA_FIELD_INDEX` | Per-field inverted indexes (#249); `off` writes segments exactly as before. Set it and compact before rolling back past #249 | on | flag (default on) |
| `KOSHA_FILTERS_WRITE_VERSION` | Filter index written: `1` (`filters.bin`), `2` (columnar `filters.toc` + `filters-NNN.col`, #244), or `3` (packed columnar `filters.toc` + `filters.pack` for wide dynamic schemas, #704) (`filter_columns.rs`) | `1` | version |
| `KOSHA_DEFAULT_TOTAL_FIELDS_LIMIT` | Server-wide fallback cap on distinct field names per namespace when `NamespaceSchema::total_fields_limit` is unset (`0` = unlimited, #704) | `0` | fields |
| `KOSHA_POSTINGS_RAW_BLOBS` | Leave `postings-*.bin` shards uncompressed so a cold query can fetch term spans by range (#245); `0` keeps compressing them | on | flag |
| `KOSHA_POSTING_SHARD_LAYOUT` | How many `postings-*.bin` shards a new segment's postings are split into. `fixed`: 256, whatever the segment's size. `sized`: the smallest power of two that keeps shards at or under 1.5 MiB of postings on average, at most 256. The 1.5 MiB is where an object-store GET's fixed cost (~30 ms) equals its transfer time (~20 ms/MiB). A 1,000-document flush is then 1 shard instead of 256 (265 → ~10 objects per segment), and segments over 384 MiB of postings are written exactly as `fixed`. The count is in the `inverted.idx` header (copied to `footer.json` as `posting_blob_shards`), and every reader since this setting reads both layouts. Ranged posting reads (the default) fetch the same term spans either way, and wildcard, fuzzy and prefix terms already fetch every shard. Reads that fetch a query term's shard whole (`KOSHA_POSTINGS_READ_MODE=whole`, compressed shards with `KOSHA_POSTINGS_RAW_BLOBS=0`, a failed range) get up to ~1.5 MiB per shard instead of a 256th of the postings: on 20 one-shard segments of 1,000 documents, a whole-mode query read ~60x the postings bytes (8.5 MB instead of 141 KB). Readers before this setting reject a sized segment: every search that reads it fails (`503 hydration_failed`, logged as `unsupported shard count`), so set `sized` on every writer (ingest and indexer pods, `kosha-build-segments`) only once every pod runs a release that has this setting. Turning it on is one-way for the server version: setting `fixed` again stops new sized segments, but compaction does not rewrite every existing one (a namespace's lone or small segments may never be merged), so roll back the setting, never the reader. Before deploying an older release anyway, `scripts/sized_posting_segments.py --bucket … --prefix …` must report 0 sized segments. Shipped manifests set `sized` on the writers (`kosha`, `kosha-indexer`) in `k8s/stage` only; `k8s/prod`, `k8s/saas` and `k8s/4pc` stay `fixed` until every pod of the cell runs a release with this setting (`k8s/README.md`, "Sized posting shards") | `fixed` | enum |
| `KOSHA_TWO_TIER_HEAD_FRACTION` | A fraction in `(0, 1)` opts new segment writers into v8 head/tail postings (#387), overriding the ordinary postings format. Enable only once every reader supports v8; disable and compact before rolling back | unset | fraction |
| `KOSHA_INVERTED_PREFIX_INDEX` | Write v9 blocked `inverted.idx` + `inverted.prefix` sparse prefix index sidecar so cold point-lookup queries fetch ~10–40 KiB per segment instead of whole ~30 MiB dictionaries. `auto` (default): fresh flushes keep monolithic v6 for rolling-upgrade safety while compaction preserves v9 when any input uses it; `on`: emit v9 on all new flushes and compactions (enable only once all query/indexer pods read v9); `off`: always emit monolithic v6 | `auto` | enum |

## Reranking

Read in `RerankRegistry::from_env` (`crates/kosha-server/src/rerank.rs`). For each provider name
`N` (upper-cased, non-alphanumerics as `_`), `KOSHA_RERANK_N_URL`, `KOSHA_RERANK_N_API_KEY` and
`KOSHA_RERANK_N_MODEL` configure it: for example `KOSHA_RERANK_COHERE_API_KEY`,
`KOSHA_RERANK_VOYAGE_URL` / `KOSHA_RERANK_VOYAGE_API_KEY`, or `KOSHA_RERANK_MY_MODEL_URL` for a
provider named `my-model`. Keys are never logged or returned.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_RERANK_PROVIDERS` | Provider names a request's `rerank.provider` may use | `cohere` | list |
| `KOSHA_RERANK_N_URL` | Provider endpoint (Cohere `POST /v2/rerank` shape). Required for any provider other than `cohere` | `cohere`: `https://api.cohere.com/v2/rerank` | URL |
| `KOSHA_RERANK_N_API_KEY` | Sent as `Authorization: Bearer ...`. `cohere` also reads `COHERE_API_KEY`, and is registered only when it has a key | unset | string |
| `KOSHA_RERANK_N_MODEL` | Model used when a request names none | `cohere`: `rerank-v3.5` | string |

## Native embedding

Read in `EmbedderRegistry::from_env` (`crates/kosha-server/src/embedding.rs`, #209). A vector
field opts in through the namespace schema
(`{"fields": {"emb": {"embedding": {"model": "...", "dims": 384, "provider": "http"}}}}`); the server
then embeds text sent for that field at ingest and `knn.query_text` at query time. Ingest and
query pods need the same settings; an `indexer` pod needs none (compaction copies vectors and
never embeds). A schema naming a model this pod has no provider for answers
`501` to text writes and `query_text` searches; namespaces without a declared model never call a
provider. The API key is never logged or returned.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_EMBEDDING_PROVIDERS` | Enabled providers: `onnx` (local CPU inference), `http` (OpenAI-compatible server) and/or `mock` (deterministic hashed bag of words, for tests and local development only) | unset (no native embedding) | list |
| `KOSHA_EMBEDDING_ONNX_MODELS` | Map of model IDs to local artifact paths and sequence lengths. Required for `onnx` | unset | JSON object |
| `KOSHA_EMBEDDING_MODELS` | The models `GET /v1/embedding-models` lists and schemas may name (#692): `[{"model", "provider", "dims", "distance_metric"}]`. A schema naming any other model is a 400. Unset: every configured ONNX model, and any model (`"*"`) for an enabled `http` or `mock` provider | unset | JSON array |
| `KOSHA_EMBEDDING_URL` | Base URL of the OpenAI-compatible server; `/embeddings` is appended. Required for `http` | unset | URL |
| `KOSHA_EMBEDDING_API_KEY` | Sent as `Authorization: Bearer ...` | unset | string |
| `KOSHA_EMBEDDING_TIMEOUT_MS` | Timeout of one provider request | `10000` | ms |
| `KOSHA_EMBEDDING_BATCH_SIZE` | Texts per provider request | `64` | count |

### Local ONNX models

Build with `cargo build --release -p kosha-server --features onnx`. Enable
`KOSHA_EMBEDDING_PROVIDERS=onnx` and supply a JSON model map, for example:

```json
{"my-model@1": {"model_path": "/models/my-model/model.onnx", "tokenizer_path": "/models/my-model/tokenizer.json", "sequence_length": 256, "pooling": "mean", "normalize": true}}
```

Set the field's `embedding` to `{"model":"my-model@1","dims":384,"distance_metric":"cosine","provider":"onnx"}`.
Kosha loads local files lazily on first use; it does not download artifacts at runtime.

**Model map options (`KOSHA_EMBEDDING_ONNX_MODELS`):**

| Key | Required | Purpose |
| --- | --- | --- |
| `model_path` | yes | Path to a local `.onnx` file (FP32 standard ONNX opset; Optimum dynamic-INT8 exports using fused/dynamic `Unsqueeze` patterns are not supported by `tract-onnx`). |
| `tokenizer_path` | yes | Path to a Hugging Face `tokenizer.json`. |
| `sequence_length` | yes | Maximum token budget (`1`–`512`). Inputs are truncated to this length. When the ONNX graph declares a symbolic sequence axis, Kosha compiles a dynamic `[1, S]` plan so short queries skip padding overhead; fixed-shape graphs pad to `sequence_length`. |
| `pooling` | no | `"mean"` averages `[1, S, dims]` per-token vectors over the attention mask. Omit when the graph already outputs a pooled `[1, dims]` tensor. |
| `normalize` | no | `true` scales each vector to unit L2 length (standard for cosine models; default `false`). |
| `pad_token` | no | Explicit padding token override (for example `"<pad>"` or `"[PAD]"`), taking precedence over `tokenizer.json`. When unset, Kosha uses the tokenizer's declared padding block, falling back to `"<pad>"`, then `"[PAD]"`. |
| `query_prefix` | no | Prefix prepended automatically to search queries (`knn.query_text`) before tokenization (for example `"query: "` for E5 models). |
| `document_prefix` | no | Prefix prepended automatically to document text at ingest before tokenization (for example `"passage: "` for E5 models). |

#### Bundled and Kosha Cloud models

The release image is built with `onnx` and carries two models under `/models`; Kosha Cloud serves
both (`k8s/saas/configmap-patch.yaml`, listed by `GET /v1/embedding-models`):

| Model ID | Upstream checkpoint (license) | Dims / metric | Languages | Server-side prefixes | Artifacts |
| --- | --- | --- | --- | --- | --- |
| `all-minilm-l6-v2@1` | `sentence-transformers/all-MiniLM-L6-v2` (Apache-2.0) | 384 / `cosine` | English | none | `/models/all-minilm-l6-v2` (~86 MiB) |
| `multilingual-e5-small@1` | `intfloat/multilingual-e5-small` (MIT) | 384 / `cosine` | 100+ languages (incl. English, Sinhala, Tamil, Arabic, French, Spanish, Japanese) | `query: ` / `passage: ` | `/models/multilingual-e5-small` (~464 MiB) |

The model map that enables both:

```json
{
  "all-minilm-l6-v2@1": {
    "model_path": "/models/all-minilm-l6-v2/model.onnx",
    "tokenizer_path": "/models/all-minilm-l6-v2/tokenizer.json",
    "sequence_length": 256,
    "pooling": "mean",
    "normalize": true
  },
  "multilingual-e5-small@1": {
    "model_path": "/models/multilingual-e5-small/model.onnx",
    "tokenizer_path": "/models/multilingual-e5-small/tokenizer.json",
    "sequence_length": 256,
    "pooling": "mean",
    "normalize": true,
    "query_prefix": "query: ",
    "document_prefix": "passage: "
  }
}
```

**Measured multilingual recall and CPU latency** (`tract-onnx` 0.23.10, Apple M3 Pro, single-threaded
inference, `sequence_length: 256` with dynamic `[1, S]`, 20-document / 28-query multilingual set
covering English, Sinhala, Tamil, cross-lingual English↔Sinhala/Tamil, French, Spanish, Japanese,
and Arabic):

| Model | Query p50 | Batch (20 docs) | Overall R@1 / R@3 / MRR | EN / SI / TA R@1 | Cross-lingual EN→SI / EN→TA / SI,TA→EN R@1 |
| --- | ---: | ---: | --- | --- | --- |
| `all-minilm-l6-v2@1` | 3.6 ms | 86 ms (4.3 ms/doc) | 57% / 79% / 0.700 | 100% / 75% / 75% | 25% / 25% / 0% |
| `multilingual-e5-small@1` (no prefixes) | 7.2 ms | 158 ms (7.9 ms/doc) | 86% / 100% / 0.929 | 100% / 75% / 100% | 75% / 50% / 100% |
| `multilingual-e5-small@1` (`query: ` / `passage: `) | 6.5 ms | 151 ms (7.5 ms/doc) | **93% / 100% / 0.964** | **100% / 100% / 100%** | **100% / 75% / 75%** (100% R@3) |

Dynamic `[1, S]` inference matches fixed-padded `[1, 256]` vectors to `>= 0.999999` cosine similarity
while cutting short-query CPU latency ~6–7x (from 46.0 ms to 6.5 ms on `multilingual-e5-small@1` and
from 22.7 ms to 3.6 ms on `all-minilm-l6-v2@1`). Steady-state `kosha-server` RSS with jemalloc is
~178 MiB after loading `all-minilm-l6-v2@1` and ~962 MiB with both models loaded.

#### Bringing your own ONNX model

1. Export a standard FP32 ONNX graph whose inputs are `int64` `input_ids` and `attention_mask` (plus
   optional `token_type_ids`), shaped `[batch, seq]`, and whose first output is `float32` shaped
   `[1, seq, dims]` (use `"pooling": "mean"`) or already pooled `[1, dims]` (omit `pooling`).
2. Place `model.onnx` and `tokenizer.json` at the same mounted path on every ingest and query pod.
   XLM-RoBERTa (`<pad>`) and BERT (`[PAD]`) tokenizers work out of the box; set `"pad_token"` only
   for non-standard pad tokens.
3. Add `"query_prefix"` / `"document_prefix"` if the model expects asymmetric prefixes (such as E5 or
   BGE) so callers can send plain text.
4. Register the entry in `KOSHA_EMBEDDING_ONNX_MODELS` (and `KOSHA_EMBEDDING_MODELS` if you publish
   an explicit allowlist).

Mount identical artifacts and use the same sequence length and prefixes on every ingest and query
pod. Treat a model ID as immutable: use a new ID (`@2`) for a different graph, tokenizer, sequence
length, or prefix pair, and reindex before serving queries against that new model.

## CLI and Python client

Read by `kosha` (`crates/kosha-cli`). The Python client (`clients/python`) reads
`KOSHA_HOST` and `KOSHA_API_KEY` too.

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_HOST` | Server base URL (same as `--host`) | profile host, then `http://localhost:8080` | URL |
| `KOSHA_API_KEY` | API key (same as `--api-key`) | profile key | string |
| `KOSHA_PROFILE` | Profile from the config file (same as `--profile`) | the file's `default_profile` | name |
| `KOSHA_CONFIG` | Config file path (same as `--config`) | `~/.kosha/config.toml` | path |
| `KOSHA_MIGRATE_SOURCE_API_KEY` | API key for remote database migration sources (`kosha migrate --source-api-key`) | unset | string |
| `KOSHA_VERIFY_SOURCE_AUTH` | `Authorization` header value for migration verification sources (`kosha verify --source-auth`) | unset | string |
| `KOSHA_STAGING_API_KEY` | Not read directly. A profile can name any variable to read its key from (`api_key_env`); this is the name used in the CLI README example and tests | n/a | string |

## Tests only

| Variable | Purpose | Default | Units |
| --- | --- | --- | --- |
| `KOSHA_TEST_DATABASE_URL` | Disposable Postgres for the ignored `postgres_cas` test in `kosha-control` | unset (test ignored) | URL |
| `KOSHA_TEST_GCS_ENDPOINT` / `KOSHA_TEST_GCS_BUCKET` | Live `fake-gcs-server` endpoint and bucket for the ignored GCS conformance, fencing, and cold-read parity test in `kosha-server` (#816) | unset (`kosha-test`) | URL / bucket |
| `KOSHA_TEST_MINIO_ENDPOINT` / `KOSHA_TEST_MINIO_BUCKET` / `KOSHA_TEST_MINIO_ACCESS_KEY` / `KOSHA_TEST_MINIO_SECRET_KEY` | Live MinIO endpoint, bucket, and credentials for the ignored S3 conformance test in `kosha-server` (#816) | unset (`dsearch-dev`) | URL / string |
| `KOSHA_STATS_BENCH_SEGMENTS` | Segment count for an `#[ignore]`d stats timing test in `kosha-query` | test default | segments |
| `KOSHA_RRF_BENCH_BACKGROUND` | Background document count for an `#[ignore]`d RRF timing test in `kosha-query` | test default | documents |
| `KOSHA_CURVE_N` | Comma-separated corpus sizes for the `#[ignore]`d in-process scale curve in `kosha-query`'s `layout_compaction` test (G2 phase B) | `100000,300000` | documents |
| `KOSHA_INTERLEAVING_SCHEDULES` | Randomized schedules per scenario in `kosha-write`'s `interleavings` test (needs `--features failpoints`; see `docs/testing.md`). The nightly fuzz workflow runs 2500 | `250` | schedules |
| `KOSHA_PRINT_GOLDEN` | Print computed vector build golden hashes in `kosha-segment`'s `vector_build_golden_tests` | unset | flag |
| `KOSHA_DOC_STORE_REBUILD_MEMORY_CHILD` | Set internally by `kosha-segment`'s `doc_store_rebuild_memory` test on the child process it re-runs to measure one operation's peak heap (`<op>:<dir>`); never set by hand | unset | `<op>:<dir>` |
| `KOSHA_OS5_FIXTURE_DIR` | Set internally by `kosha-segment`'s `compat_row_store_memory` test on the child process it runs to build the segment fixture outside the measured process; never set by hand | unset | path |
| `KOSHA_BLOOM_REWRITE_FIXTURE_DIR` | Set internally by `kosha-segment`'s `bloom_rewrite_memory` test on the child process it runs to build the segment fixture outside the measured process; never set by hand | unset | path |

## Benchmark harness (`KOSHA_BENCH_*`)

These are read only by the benches under `crates/*/benches/` and never by the server. Each
bench's header comment documents its own knobs. The common ones:

| Variable | Used for |
| --- | --- |
| `KOSHA_BENCH_JSON` | Write machine-readable results (used by the `bench-compare` CI job) |
| `KOSHA_BENCH_DOCS`, `KOSHA_BENCH_SEGS`, `KOSHA_BENCH_VOCAB`, `KOSHA_BENCH_BODY_WORDS`, `KOSHA_BENCH_CORPUS`, `KOSHA_BENCH_CORPUS_MB`, `KOSHA_BENCH_SEGMENT_MIB` | Corpus shape |
| `KOSHA_BENCH_DIM`, `KOSHA_BENCH_K`, `KOSHA_BENCH_TOPK` | Vector and top-k query shape |
| `KOSHA_BENCH_COLD_ITERS`, `KOSHA_BENCH_WARM_ITERS`, `KOSHA_BENCH_DURATION_SECS`, `KOSHA_BENCH_THREADS`, `KOSHA_BENCH_TIMEOUT_MS` | Run length and concurrency |
| `KOSHA_BENCH_S3_MS` | Simulated S3 latency |
| `KOSHA_FACET_BENCH_CHUNKS` | Number of synthetic chunks in the `matter_facets` benchmark. Defaults to 100,000 chunks or 240,000 with `--cardinality`. Use a positive multiple of 40. |
| `KOSHA_RELEVANCE_JSON` | Write the `relevance` bench's report (used by the `relevance-compare` CI job and for `scripts/relevance/baseline.json`) |
| `KOSHA_RELEVANCE_FIXTURE` | Fixture directory for the `relevance` bench when no argument is given (default `scripts/relevance/fixtures/synthetic`) |
| `KOSHA_RELEVANCE_NUM_CANDIDATES` | kNN `num_candidates` in the `relevance` bench (default 1: the engine's `KOSHA_KNN_BUDGET_FRACTION` floor sets the probe budget) |
| `KOSHA_PLAN_BENCH_SEGS`, `KOSHA_PLAN_BENCH_CENTROIDS`, `KOSHA_PLAN_BENCH_DIM`, `KOSHA_PLAN_BENCH_QUERIES`, `KOSHA_PLAN_BENCH_ITERS`, `KOSHA_PLAN_BENCH_NUM_CANDIDATES` | Size of the kNN planning microbenches (`knn_plan_microbench`, `knn_plan_rabitq_microbench`, ignored tests run in release mode): segments, centroids per segment, dimensions, distinct queries, timed passes over them, and the query's `num_candidates`. Defaults 196, 582, 1024, 16, 20, 100: the 10M vector bench's centroid count |

To compare 1-bit RaBitQ shortlists of 1k, 5k and 20k against the full f32 scan
and the default i8 planner, run:

```sh
KOSHA_KNN_PLAN_I8=1 cargo test --release -p kosha-query --lib knn_plan_rabitq_microbench -- --ignored --nocapture
```

This measures scoring and ranking over synthetic centroids, not end-to-end search.
Posting overlap is the fraction of the exact plan's selected postings retained
after the 1-bit shortlist and f32 rerank. A shortlist smaller than the exact plan
cannot reach full overlap. The RaBitQ confidence margin is not a guaranteed bound.
| `KOSHA_BENCH_BATCH_SIZE`, `KOSHA_BENCH_BACKLOG_DOCS`, `KOSHA_BENCH_FLUSH_THRESHOLD`, `KOSHA_BENCH_FLUSH_BYTES`, `KOSHA_BENCH_MAX_CONCURRENT_FLUSH_WRITERS`, `KOSHA_BENCH_MIN_DOCS_PER_FLUSH_WRITER`, `KOSHA_BENCH_WAL_APPENDS`, `KOSHA_BENCH_WAL_ENABLED`, `KOSHA_BENCH_WRITERS`, `KOSHA_BENCH_WRITES`, `KOSHA_BENCH_STRIPES` | Write-path benches (`kosha-write`) |

## Other environment variables

These do not start with `KOSHA_` (or are read only by `kosha migrate` / `kosha verify` CLI commands) and change behavior:

| Variable | Purpose |
| --- | --- |
| `KOSHA_MIGRATE_SOURCE_API_KEY` | API key for remote database sources in `kosha migrate` (Qdrant, Pinecone, Weaviate, Meilisearch, Typesense); overrides `--source-api-key` |
| `KOSHA_VERIFY_SOURCE_AUTH` | Optional `Authorization` header value for source HTTP requests in `kosha verify` (e.g. `ApiKey ...` or `Basic ...`); overrides `--source-auth` |
| `DATABASE_URL` | Postgres control plane and API-key registry (**postgres**). Required by `kosha-server migrate`. Add `sslmode=verify-full&sslrootcert=<path>` to encrypt the connection (see "TLS to Postgres") |
| `PGSSLMODE`, `PGSSLROOTCERT` | Fallbacks for `sslmode` and `sslrootcert` when `DATABASE_URL` does not name them |
| `POD_IP` | This pod's IP, used as its peer-hydration address (**s3** + **postgres**) |
| `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION`, `AWS_REGION` | Fallbacks for the `KOSHA_S3_*` settings above |
| `GOOGLE_APPLICATION_CREDENTIALS`, `GCE_METADATA_HOST`, `STORAGE_EMULATOR_HOST` | GCP ADC credentials file (`service_account`, `authorized_user`, `external_account`), GCE/GKE Workload Identity metadata host, and GCS emulator endpoint fallback under `KOSHA_OBJECT_STORE=gcs` (#816) |
