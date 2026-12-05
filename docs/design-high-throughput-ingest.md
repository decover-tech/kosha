# Design Document: Next-Generation High-Throughput Ingest Architecture

**Status:** Proposal (v2 Ingest)
**Date:** 2026-12-01
**Target:** Scale Kosha ingest throughput from ~1,300 rows/s (current staging baseline) to **25,000–100,000+ rows/s** while preserving strong read-your-writes consistency, conditional write atomicity, and S3 durability.

---

## 1. Executive Summary

During the staging backfill of 13.56M rows across 241 namespaces (~10 MB JSON batches with text + dense vectors), Kosha's ingest tier plateaued at **~1,300 rows/s** with per-batch p50 latencies of **1.42–2.55 s** (p90 **2.36–2.38 s**), despite massive unused compute headroom on the ingest pod (**4.7 / 56 GiB RAM** and **~1 / 7 CPU**).

Code-level inspection reveals that the ingest pod is not CPU- or memory-bound—it is **lock- and synchronous-I/O-bound**:

1. A single process-wide `Mutex<()>` (`conditional_write_lock`) serializes all conditional writes across every namespace in the cluster.
2. Every write triggers synchronous full-segment hydration (including multi-GB vector files), synchronous segment building (every 1,000 docs or on *any* single ID collision), synchronous S3 segment uploads, and a synchronous Postgres manifest CAS on the HTTP request thread.
3. A single-leader global `WalWriter` serializes every S3 WAL PUT across all namespaces, while the 4 MiB default group-commit cap is smaller than a single 10 MB batch.
4. `latest_fields()` opens a fresh `SegmentReader` and decompresses full documents (including vectors) *once per document ID* while holding the namespace state lock.
5. Even when `KOSHA_WAL_INDEXING=indexer` is enabled, the WAL indexer runs a single sequential thread that scans every WAL object in S3 on every tick.

This document specifies a **3-phase redesign** that decouples durability from indexing, removes global locks and unnecessary hydration from the hot path, partitions and compresses the S3 WAL, parallelizes WAL indexing, and enables horizontal ingest scale-out.

| Milestone | Key Changes | Expected Ingest Rate | Batch p50 Latency |
| :--- | :--- | :--- | :--- |
| **Baseline (Today)** | Global conditional lock, inline flush/publish, full hydration | ~1,300 rows/s | 1,450–2,550 ms |
| **Phase 1 (Quick Wins)** | Per-ns conditional lock, buffered upserts, columnar condition lookup, Bloom/ID-only check, parallel shard writes, delta DV upload, HTTP zstd | **10,000–15,000 rows/s** | 150–350 ms |
| **Phase 2 (Async WAL-First)** | Partitioned/compressed S3 WAL, pipelined PUTs, multi-worker `WalIndexer` pool, `wal_heads` discovery, `LISTEN/NOTIFY` rebase (`#756`) | **30,000–50,000 rows/s** | 25–75 ms |
| **Phase 3 (Horizontal Scale)** | Consistent-hash multi-pod ingest, binary vector bulk protocol, byte-bounded segment flushes | **100,000+ rows/s** (linear in pods) | 15–50 ms |

---

## 2. Empirical Baseline & Root-Cause Analysis

### 2.1 Staging Observations (2026-12-01)

From the staging backfill (`13.56M` rows across `241` namespaces, `6` client workers):
- **Throughput:** ~1,300 rows/s (~2.3 hours remaining for 10.8M rows).
- **Per-batch write latency (`POST /v1/namespaces/{ns}/documents`):**
  - `chunks`: `n=612`, **p50 = 1,468 ms**, **p90 = 2,361 ms**, `5,915 MB` (~9.7 MB/batch)
  - `findings`: `n=268`, **p50 = 1,420 ms**, **p90 = 2,375 ms**, `2,962 MB` (~11.0 MB/batch)
  - `docs`: **p50 = 2,547 ms**
- **Resource utilization:**
  - Ingest pod (`deploy/kosha`): **4.7 / 56 GiB RAM** (8.4%), **~1 / 7 CPU** (14%).
  - Indexer pods: peaking at **6.2 / 16 GiB RAM** (39%).
- **Side effect (`kosha#756`):** Strong searches stall for ~2 s and fall back to eventual consistency whenever an indexer publishes a compaction ahead of the ingest pod's local manifest version.

### 2.2 Detailed Bottleneck Inventory

Tracing `POST /v1/namespaces/{ns}/documents` through `crates/kosha-server/src/main.rs` and `crates/kosha-write/src/`:

| # | Bottleneck | Exact Code Location | Why It Hurts |
| :--- | :--- | :--- | :--- |
| **B1** | **Global conditional write lock** | `crates/kosha-server/src/main.rs:9189, 9585` (`conditional_write_lock`) | A single `static CONDITIONAL_WRITES: Mutex<()>` wraps `apply_condition`, `embed_documents`, AND `write_routed` (hydration + WAL + flush + S3 upload + Postgres CAS) across **all namespaces**. Parallel workers on different namespaces queue single-file. |
| **B2** | **Per-doc `SegmentReader::open` & full decompression in `latest_fields()`** | `crates/kosha-write/src/lib.rs:956-993` | For every ID in a conditional batch, `latest_fields()` opens a brand-new `SegmentReader` inside the loop and calls `doc_record_full(*seq)` (decompressing text + dense vectors) while holding `handle.state.lock()`. |
| **B3** | **Full-segment hydration (with vectors) on every write** | `crates/kosha-server/src/main.rs:9452-9473, 9680-9697` | Every `index_into` and `lookup_existing_ids` calls `ensure_segments_local(&paths, true)` for *every* segment in the manifest—stat'ing files and parsing `footer.json` per segment, and downloading multi-GB compacted segments (including vectors!) from S3 onto the ingest pod whenever the indexer compacts. |
| **B4** | **Synchronous flush + S3 upload + Postgres CAS on HTTP path, and buffer-bypassing upserts** | `crates/kosha-write/src/lib.rs:1244-1287, 1389-1455`; `crates/kosha-server/src/main.rs:9507` | With `KOSHA_FLUSH_THRESHOLD=1000` (default) and inline indexing, nearly every batch synchronously builds a segment, uploads it to S3, and runs a Postgres CAS before returning `200`. Worse, if *even one* `doc_id` collides with a flushed segment, `index_documents` bails to `upsert_documents`, bypassing the buffer and synchronously building/uploading a tiny `-upsert-` segment while holding `writes`, `compact`, and `mutation` locks. |
| **B5** | **Single-leader global `WalWriter` & 4 MiB group-commit cap** | `crates/kosha-write/src/wal.rs:190, 319, 859-910` | One `WalWriter` serves the entire process with a single `leader_active` slot: at most **one** S3 WAL PUT can be in flight at a time across all 241 namespaces. Because `max_bytes` defaults to `4 MiB` and staging batches are ~10 MB, every batch cuts its own serialized S3 PUT. |
| **B6** | **O(total WAL) scanning & single-threaded `WalIndexer`** | `crates/kosha-write/src/wal.rs:357-420`; `crates/kosha-server/src/wal_indexer.rs:57-159` | `WalReader::discover_pending` lists and downloads *every* WAL object in the global stream on every tick, and `spawn_wal_indexer` runs a single thread processing namespaces one by one. |
| **B7** | **Sequential shard writes *(fixed)* & full deletion-vector re-uploads** | `crates/kosha-server/src/main.rs` (`write_to_shards`), `sync_manifest_to_s3` | Sharded namespaces originally wrote shards sequentially in a `for` loop (`write_to_shards` now fans out across shards in parallel via `std::thread::scope`). On every publish, `sync_manifest_to_s3` re-reads from disk and re-uploads *every* deletion vector in the manifest, not just newly created ones. |
| **B8** | **Uncompressed JSON wire format for vector batches** | `crates/kosha-server/src/http.rs`, `main.rs:9164` | 10 MB JSON payloads containing text-formatted float32 arrays waste network bandwidth and `serde_json` CPU/allocations. HTTP `Content-Encoding: zstd` is not yet supported. |

---

## 3. Next-Gen Architecture: Decoupled, Partitioned, WAL-First Ingest

### 3.1 Architectural Shift

**Current (Synchronous / Globally Serialized):**
```
Client ─(10MB JSON)─► Global Cond Lock ─► Hydrate ALL Segs (w/ vectors) ─► Per-doc Segment Open
  ─► Global 1-in-flight WAL PUT ─► Sync SegmentWriter::finalize ─► Sync S3 Upload ─► Postgres CAS ─► 200 (1.5-2.5s)
```

**Next-Gen (Asynchronous / Partitioned / WAL-First):**
```
                                         ┌──► S3 WAL (per-ns prefix, zstd, pipelined PUTs)
Client ─(zstd/bin)─► Per-NS Lock ─► Bloom/Col Cond Check ─┤
                                         └──► In-Memory UnindexedTail (masked old locs) ─► 200 (25-60ms)
                                                                      │
                                      (async, off request path)       ▼
                     Postgres wal_heads ◄──── Indexer Pool (N pods × M workers, per-ns lease)
                                                    │
                                       Build 128-256MB Segments ─► S3 Upload ─► Fenced Manifest CAS
                                                                                      │
                                                    Postgres LISTEN/NOTIFY ───────────┴─► Ingest Rebase (fixes #756)
```

---

### 3.2 Pillar 1: Eliminate Coarse Locks & Sequential Fan-Out

#### 1.1 Per-Namespace / Per-Shard Conditional Write Lock
Replace the global `static CONDITIONAL_WRITES: Mutex<()>` (`main.rs:9585`) with a per-namespace lock table (or integrate condition evaluation directly under `NamespaceHandle::writes` inside `kosha-write`):
- Conditional writes to namespace A and namespace B execute **100% in parallel**.
- For sharded namespaces, partition the batch by shard *before* acquiring locks and acquire per-shard locks in parallel (or sorted shard order if cross-shard atomicity is ever needed; Kosha's API already defines per-document condition outcomes).
- Move `embed_documents` *outside* the conditional write lock when the condition does not depend on the embedded vector field (the common case: version/timestamp conditions).

#### 1.2 Parallel Shard Fan-Out in `write_to_shards`
In `crates/kosha-server/src/main.rs:9414`, replace the sequential `for (shard, docs) in route_to_shards(...)` loop with a scoped parallel fan-out (`std::thread::scope` or a bounded rayon/worker pool), so a batch spanning `S` shards achieves `S×` write concurrency for large sharded namespaces.

---

### 3.3 Pillar 2: Zero-Hydration Fast Path for Upserts & Conditional Writes

#### 2.1 Never Hydrate Full Segments (or Vectors) on the Write Path
Remove `state.ensure_segments_local(&paths, true)` from `index_into` (`main.rs:9452`) and `lookup_existing_ids` (`main.rs:9680`).

Instead, separate **ID/version metadata** from full segment data:
- **Per-segment `doc_id` Bloom filter** (e.g., 10 bits/key ≈ 1.25 MB per 1M docs, ~1% FPR) stored in a tiny `doc_ids.bloom` file alongside `footer.json` (or embedded in a lightweight segment metadata bundle) and kept resident in memory on the ingest pod.
- **Compact `doc_ids.bin` sidecar** (sorted `(doc_id_hash, doc_id, doc_seq)` or prefix-compressed ID table) that can be hydrated independently of postings, doc_store, and vector files.
- **Fast negative lookup**: On a backfill or append-heavy workload, 99%+ of incoming IDs miss every segment's Bloom filter in nanoseconds—zero disk I/O, zero S3 hydration, zero `ensure_id_index()` full-segment scans.
- **Incremental `id_index` maintenance**: When the ingest pod rebases onto a compacted manifest, do **not** drop `state.id_index` to `None` and re-scan every untouched segment; only replace entries for retired/new segment IDs.

#### 2.2 Batched, Columnar `latest_fields()` for Conditional Writes
Fix `Indexer::latest_fields()` (`kosha-write/src/lib.rs:956-993`):
1. **Group lookups by `SegmentId`**: Instead of calling `SegmentReader::open_with_options` per document ID (1,000 opens per batch), group candidate `(doc_id, doc_seq)` pairs by `SegmentId` and open each segment **at most once per batch** (backed by a shared `SegmentCache` handle).
2. **Release `handle.state` during disk reads**: Snapshot the manifest + `(SegmentId, doc_seq)` locations under `handle.state`, release `handle.state`, perform the segment reads, and only hold the per-namespace `writes` lock.
3. **Columnar condition evaluation (skip `doc_record_full`)**: Conditional writes almost exclusively compare a scalar version/timestamp/etag field (e.g. `updated_at`, `_version`). Pass the set of referenced field names from `WriteCondition` into `latest_fields(ns, ids, needed_fields)`:
   - If all `needed_fields` exist in the segment's columnar `filter_columns`, read them directly in O(1) without touching or decompressing `doc_store.bin` (which holds large text and float vectors).
   - Fall back to `doc_record_full` only when a condition references an unindexed/text field.

#### 2.3 Buffered Upserts (Eliminate Synchronous `-upsert-` Segment Sprawl)
Today (`kosha-write/src/lib.rs:1244`), if even one ID in a 1,000-doc batch exists in a flushed segment, `index_documents` aborts the buffered path and runs `upsert_documents()`, synchronously building and uploading a segment while holding `writes`, `compact`, and `mutation`.

**New design:**
- Allow ID-colliding documents to stay on the **buffered append path**:
  1. Append the batch to the WAL (replay is already last-write-wins).
  2. Push the documents into `state.buffer`.
  3. Record the superseded `(SegmentId, doc_seq)` locations in `state.buffer_masked` (already used by `UnindexedTail` for strong reads!).
- When the buffer flushes (or when `WalIndexer` builds the segment), apply all accumulated tombstones + write the new segment in **one** batched operation and **one** manifest CAS.
- Result: retries, re-runs, and live updates no longer cause write amplification, lock convoys, or tiny `-upsert-` segments.

---

### 3.4 Pillar 3: Partitioned, Compressed, Pipelined S3 WAL

The single global `WalWriter` (`crates/kosha-write/src/wal.rs`) is the primary ceiling once locks and inline flushes are removed. S3 scales to **3,500 PUT/s per prefix**—a single sequential leader uses <0.5% of S3's capacity.

#### 3.1 Partitioned Per-Namespace WAL Streams
Move from a single process-wide stream (`_wal/{writer_id}/{lsn}`) to **per-namespace WAL prefixes** (`_wal/{ns_hash_prefix}/{namespace}/{epoch}-{seq}.wal.zst`):
- **Independent concurrency**: Every namespace has its own `NamespaceWal` state and commits to S3 **concurrently** with every other namespace. With 12–64 active namespaces, 12–64 S3 PUTs fly in parallel instead of 1.
- **Zero cross-namespace read amplification**: `WalReader::read_namespace(ns, after, through)` only lists and reads objects under `_wal/{ns_hash_prefix}/{ns}/` instead of downloading WAL objects belonging to 240 other namespaces.
- **Simple reclamation**: Once a namespace's manifest commits `wal_checkpoint = L`, delete objects `<= L` under that namespace's prefix without waiting on slow/stalled namespaces.

#### 3.2 Intra-Namespace Pipelined WAL Commits (For Single Hot Namespaces)
During backfill of a single massive namespace (e.g., a 2M-row legal matter), multiple workers writing to the *same* namespace should also overlap S3 PUT latency:
- Assign monotonically increasing `(epoch, seq)` numbers in memory under a microsecond mutex.
- Allow up to `KOSHA_WAL_MAX_INFLIGHT_PER_NS` (default `4`) concurrent S3 PUTs in flight for the same namespace.
- Track a **contiguous durable watermark** (`durable_through`): a request with sequence `S` awaits S3 completion of `S` (or `<= S` if strict per-namespace linearizability is required; for idempotent unconditional upserts, `S` can ack as soon as `S`'s PUT completes, while `UnindexedTail` exposes up to `durable_through` or tracks out-of-order acks cleanly).
- For S3 conditional-PUT fencing (`If-None-Match: *`), each `(epoch, seq)` key is unique, preserving single-writer fencing guarantees.

#### 3.3 WAL Compression & Group-Commit Sizing
- **Zstd (level 1–3) or LZ4 frame compression** before S3 PUT: text + JSON/bincode metadata + float vectors compress **2–4×**, turning a 10 MB batch into ~3–4 MB on the wire and cutting S3 PUT latency accordingly.
- Raise `KOSHA_WAL_GROUP_COMMIT_BYTES` default from `4 MiB` to `16–32 MiB` (configurable) so concurrent small writes coalesce into fewer S3 PUTs while large 10 MB batches still commit immediately without waiting on `max_delay`.

#### 3.4 O(1) Pending-Namespace Discovery (`wal_heads`)
Replace `WalReader::discover_pending()`'s full-stream S3 scan (`wal.rs:404`) with a lightweight Postgres coordination table:

```sql
CREATE TABLE kosha.wal_heads (
    namespace    TEXT PRIMARY KEY,
    wal_origin   TEXT NOT NULL,
    head_lsn     BIGINT NOT NULL,
    pending_docs BIGINT NOT NULL DEFAULT 0,
    pending_bytes BIGINT NOT NULL DEFAULT 0,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

- After a namespace's WAL PUT succeeds, the ingest pod coalesces and asynchronously upserts `wal_heads` (e.g., at most once per 100 ms per namespace, or immediately when crossing a flush threshold).
- `WalIndexer` queries `SELECT namespace, head_lsn FROM kosha.wal_heads WHERE head_lsn > committed_checkpoint ORDER BY pending_bytes DESC`—**zero S3 GETs** for discovery, and natural **largest-backlog-first scheduling**!
- A slow periodic reconciliation sweep (e.g., every 5 minutes) lists `_wal/` prefixes as a crash-safety backstop in case an ingest pod died between S3 PUT and `wal_heads` update.

---

### 3.5 Pillar 4: True Async WAL-to-Segment Indexing & Eliminating `kosha#756`

#### 4.1 Make `KOSHA_WAL_INDEXING=indexer` the Production Default
In `k8s/stage/` and `k8s/prod/`, enable `KOSHA_WAL_INDEXING=indexer` with `KOSHA_WAL_MODE=s3`:
- **Ingest pod hot path** does **zero** segment building, **zero** S3 segment uploads, and **zero** manifest CAS on the write request thread.
- Ingest pod memory (56 GiB available, only 4.7 GiB used today) acts as a high-speed `UnindexedTail` ring buffer bounded by `KOSHA_MAX_UNINDEXED_BYTES` (2 GiB per namespace, configurable global cap e.g. 32 GiB).
- When `WalIndexer` publishes a new manifest with `wal_checkpoint = C`, the ingest pod evicts buffered docs `<= C` from its `UnindexedTail`.

#### 4.2 Parallel `WalIndexer` Worker Pool
Upgrade `crates/kosha-server/src/wal_indexer.rs` from a single loop thread to a **bounded worker pool** (`KOSHA_WAL_INDEXER_CONCURRENCY`, default `4–8` per indexer pod):
- Workers pull pending namespaces from `wal_heads`, acquire the per-namespace writer lease, read only that namespace's `_wal/{ns}/` tail, build a single right-sized segment (target **64–256 MB** or **20,000–50,000 docs** instead of 1,000-doc mini-segments), upload to S3, and commit via fenced manifest CAS.
- Scale indexer pods horizontally (e.g., 2–8 replicas via HPA on `wal_pending_bytes`)—per-namespace writer leases ensure zero duplicate work across pods.
- **Fix `sync_manifest_to_s3` deletion-vector re-uploads (`main.rs:4084`)**: Track `(namespace, segment_id, generation)` in `synced_deletion_vectors` so only newly created deletion vectors are uploaded to S3.

#### 4.3 Structural Fix for `kosha#756` (2 s Strong-Read Stalls)
`kosha#756` occurs because when `Role::Indexer` publishes a compaction (bumping manifest version `V → V+1`), the ingest pod's `UnindexedTail` is still anchored at `V` until its next poll/write rebase, causing query pods running strong searches at `V+1` to retry for 2,000 ms (`DEFAULT_PUBLICATION_WAIT`) and fall back to eventual consistency.

**Fix:**
1. **Push invalidation via Postgres `LISTEN/NOTIFY`**: Whenever any pod commits a manifest CAS (`compare_and_swap_manifest`), emit `NOTIFY kosha_manifest_updates, '<namespace>:<version>'` inside the same Postgres transaction.
2. Ingest pods and query pods maintain a lightweight `LISTEN` connection and immediately trigger `rebase_write_manifest(ns)` (which is a cheap metadata-only rebase—no segment download!) within **<5 ms** of a compaction commit.
3. **Fallback on-demand rebase**: In `GET /internal/namespaces/{ns}/unindexed?manifest_version=V`, if the requested `V` is *newer* than the ingest pod's local manifest version, the ingest pod immediately calls `refresh_write_manifest(ns)` once before returning, instead of replying with a stale-version mismatch and making the query pod sleep-retry for 2 seconds.

---

### 3.6 Pillar 5: Horizontal Ingest Scale-Out & Wire Protocol Optimization

#### 5.1 Multi-Pod Partitioned Ingest (Linear Horizontal Scaling)
A single ingest pod will eventually saturate its NIC or CPU at ~40–60k rows/s (~500 MB/s raw JSON). To scale beyond one pod:
- Run `N` ingest pods behind an L7 router (or internal forwarding via `forward_to_ingest`) using **consistent hashing on `namespace`** (or `(namespace, shard)` for sharded namespaces).
- Each ingest pod acquires per-namespace writer leases (`kosha.writer_leases`) only for namespaces routed to it, owning their `UnindexedTail` and WAL writers.
- Query pods look up the current lease holder in `kosha.writer_leases` (cached locally, invalidated on 307/409 redirect) to fetch `GET /internal/namespaces/{ns}/unindexed` for strong reads.
- On pod scale-up/scale-down or crash, lease handoff + S3 WAL replay cleanly transfers ownership with zero data loss.

#### 5.2 Compressed & Binary Bulk Wire Protocol
1. **HTTP `Content-Encoding: zstd` (and `gzip`)** on `POST /v1/namespaces/{ns}/documents` (and `/bulk`):
   - `zstd` is already in the Rust workspace (`kosha-segment`).
   - Compresses 10 MB JSON batches to ~2.5–3.5 MB over the wire, cutting client-to-ingest network transfer time by ~3× immediately.
2. **Binary Bulk Ingest Format (`Content-Type: application/vnd.kosha.bulk+bin` or Arrow IPC / Protobuf)**:
   - Encode dense vectors as raw little-endian `f32`/`f16` byte slices instead of JSON float arrays (`[0.0123456, -0.0987654, ...]`).
   - Eliminates `serde_json` float parsing and intermediate `Vec<serde_json::Value>` allocations, cutting ingest CPU per document by **5–10×** and shrinking payload size by **~4×** even before compression.
3. **Bulk/Backfill Hints**:
   - Support `?mode=bulk` or `append_only: true` for initial loads into empty/known-disjoint namespaces: skips ID existence checks and Bloom probes completely on the ingest pod, and signals `WalIndexer` to target larger segments (`256 MB` / `50k docs`) to minimize downstream compaction work.

---

## 4. Correctness, Durability & Consistency Guarantees

| Guarantee | How It Is Preserved |
| :--- | :--- |
| **Durability (Zero Data Loss)** | A `200 OK` is never returned until the batch's WAL frame is durably committed to S3 (`PutObject` 200). If an ingest pod dies before `WalIndexer` builds segments, the S3 WAL prefix retains every acknowledged write and any `WalIndexer` pod replays it under a fenced writer lease. |
| **Conditional Write Atomicity (`#729`)** | Per-namespace `writes` lock serializes check-then-append within a namespace (and per-shard for sharded namespaces). Buffered upserts update the in-memory `UnindexedTail` before releasing the lock, so the next conditional write immediately observes the latest fields—even before the segment is flushed. |
| **Strong Reads (Read-Your-Writes, `#255`)** | Ingest pods retain acknowledged-but-unindexed docs (and masked `(seg, seq)` pointers for buffered upserts) in `UnindexedTail` until `WalIndexer` publishes a manifest with `wal_checkpoint >= lsn`. `LISTEN/NOTIFY` + on-demand rebase eliminates the 2 s mismatch stall (`#756`). |
| **Fencing & Split-Brain Safety** | Per-namespace WAL keys use S3 conditional PUT (`If-None-Match: *`) keyed by `(writer_epoch, seq)`. Manifest commits remain protected by `compare_and_swap_manifest_fenced`. |
| **Memory Bounds & Backpressure** | Ingest pod tracks per-namespace and global `UnindexedTail` bytes. If `WalIndexer` falls behind and `KOSHA_MAX_UNINDEXED_BYTES` is reached, ingest returns `429 Too Many Requests` with `Retry-After` (existing `#255` backpressure mechanism). |

---

## 5. Phased Implementation Roadmap

### Phase 0: Immediate Operational Knobs (Today, No Code Changes)
- Keep `--unconditional` during initial backfills (with post-load `verify`) to bypass `conditional_write_lock`.
- Raise `KOSHA_FLUSH_THRESHOLD` from `1000` to `20000` (and `KOSHA_FLUSH_MAX_AGE_MS=5000`) on the staging ingest pod during bulk loads to reduce synchronous flush/upload frequency by ~20× and prevent segment sprawl.
- Raise `KOSHA_WAL_GROUP_COMMIT_BYTES` to `33554432` (32 MiB).

### Phase 1 (`Phase V.1`): Hot-Path De-Contention & Zero-Hydration Writes (3–5 Days → ~10–15k rows/s)
Milestone: [Phase V.1](https://github.com/decover-tech/kosha/milestone/31)
1. **Per-namespace conditional write lock** (replace global `CONDITIONAL_WRITES` in `main.rs:9585`).
2. **Batched, columnar `latest_fields()`** (group by `SegmentId`, read scalar condition fields from `filter_columns`, drop `handle.state` during I/O).
3. **Remove full-segment hydration from `index_into` and `lookup_existing_ids`**; add per-segment `doc_id` Bloom filter + lightweight `doc_ids.bin` hydration + incremental `id_index` updates on rebase.
4. **Buffered upserts** in `kosha-write/src/lib.rs` (stop bailing out to synchronous `upsert_documents` on ID collision).
5. **Parallel `write_to_shards`** + **delta deletion-vector uploads** in `sync_manifest_to_s3`.
6. **HTTP `Content-Encoding: zstd`** decompression in `kosha-server/src/http.rs`.
7. **On-demand rebase in `/internal/namespaces/{ns}/unindexed`** (immediate fix for `kosha#756`).

### Phase 2 (`Phase V.2`): Partitioned Compressed WAL & Parallel Async Indexing (1–2 Weeks → ~30–50k rows/s)
Milestone: [Phase V.2](https://github.com/decover-tech/kosha/milestone/32)
1. **Per-namespace S3 WAL prefixes** (`_wal/{hash}/{ns}/{epoch}-{seq}.wal.zst`) with Zstd compression and concurrent in-flight PUTs (`KOSHA_WAL_MAX_INFLIGHT_PER_NS`).
2. **Postgres `kosha.wal_heads` table** for O(1) pending-namespace discovery (replacing full-stream S3 scan).
3. **Multi-worker `WalIndexer` pool** (`KOSHA_WAL_INDEXER_CONCURRENCY`) with byte-bounded segment sizing (e.g., 128–256 MB) and HPA scaling on `wal_pending_bytes`.
4. **Postgres `LISTEN/NOTIFY`** for sub-5 ms manifest rebase on ingest and query pods.
5. Roll out `KOSHA_WAL_INDEXING=indexer` to staging and production.

### Phase 3 (`Phase V.3`): Horizontal Ingest Scale-Out & Binary Bulk Protocol (2–4 Weeks → 100k+ rows/s)
Milestone: [Phase V.3](https://github.com/decover-tech/kosha/milestone/33)
1. **Consistent-hash multi-pod ingest routing** with lease-aware strong-read tail routing from query pods.
2. **Binary bulk ingest endpoint** (`Content-Type: application/vnd.kosha.bulk+bin` / Arrow IPC with raw `f32`/`f16` vector buffers) + Python/Rust client support.
3. **`append_only` / `mode=bulk` hint** for initial loads and migrations.

---

## 6. Observability & Verification Plan

### 6.1 New Stage-Level Ingest Metrics
Add Prometheus histograms (`kosha_ingest_stage_duration_seconds{stage=...}`) to expose where every millisecond goes:
- `decompress_and_parse`
- `cond_lock_wait`
- `cond_lookup`
- `hydration`
- `wal_enqueue_wait`
- `wal_s3_put`
- `buffer_apply`
- `inline_flush_build`
- `s3_segment_upload`
- `manifest_cas`

Also expose `kosha_wal_pending_bytes` (per-namespace and total), `kosha_wal_indexer_lag_seconds`, and `kosha_bloom_false_positive_total`.

### 6.2 Verification & Chaos Testing
- **Correctness**: Extend `conditional_writes_converge_to_the_highest_version` (`main.rs:26788`) to run high-concurrency conditional writes across multiple namespaces and same-namespace colliding IDs under buffered upserts.
- **Crash-point / Failpoint tests**: Add failpoints in `crash_points_tests.rs` for:
  - Ingest crash after per-namespace S3 WAL PUT but before `wal_heads` update (verifying reconciliation sweep recovery).
  - `WalIndexer` crash mid-segment-build (verifying lease expiry + takeover + fenced CAS).
  - Concurrent compaction during active buffered upserts (verifying strong reads return exact results with zero `consistency_fallback` stalls).
- **Load Benchmark**: Replay the staging 13.56M-row / 241-namespace corpus (both conditional and unconditional) and verify:
  - Phase 1: ≥ 10,000 rows/s, p50 < 350 ms.
  - Phase 2: ≥ 30,000 rows/s, p50 < 75 ms, strong-read p99 < 50 ms under active compaction.
