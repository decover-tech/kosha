# Reuse within a vector msearch

A namespace `POST /v1/namespaces/{ns}/msearch` already resolves one manifest
view, runs each search under its own admission rules and returns per-item results
in order. A batch containing at least two `knn` objects can now reuse completed
work while that view is pinned. Separate HTTP searches do not join a batch.
Clients must send the sibling queries together to benefit.

## What gets shared

* Exact sidecar windows share the document norm calculation across cosine
  embeddings with the same reader and ordered vector entry list. Each window
  uses its own hydrated bytes and checks dimensions. A miss computes the dot
  and norm together. A hit computes only the dot in the same eight-lane
  order. Window boundaries can differ between searches. The `norm_hits`
  counter measures avoided norm computations.
* After each query ranks its own hits, `Searcher::materialize_page` checks
  for previously decoded fields before planning page fetches and again
  before reading the record. A cache hit avoids the local record read and
  decoding. An early hit also skips the record's hydration. The cache
  distinguishes the reader allocation, document sequence and whether
  sidecar vectors were read. Weak reader references prevent address reuse
  without keeping a reader open. Each query applies its own projection and
  highlighting to a private copy. Rankings, filters, tombstones and errors
  are never reused.
* On S3-backed exact searches, ordinary queued and persisted vector ranges
  already have local coverage. Concurrent identical GETs can already use
  `SharedVectorReads`. The extra case is a completed range held by its
  requester because the disk write queue overflowed. The batch can keep
  that immutable range alive and reuse it in a later exact window. This
  path matches the full segment directory and byte coverage in
  `doc_vectors.bin`. Each sibling is charged once per physical span used
  in that window, including any coalesced gaps. A charge failure sheds
  that sibling. Headers, mixed files and ANN posting fetches retain their
  usual paths.

No optimization waits for another query to finish or reserves a
scoring slot for a sibling. A simultaneous miss may do duplicate work.
The existing worker pool and admission order remain unchanged.

## Limits

Norms are limited to 65,536 entries over 1,024 readers per batch, with
one selection per reader. A different selection uses independent scoring.

The page cache retains up to 1,024 records and 4 MiB of estimated fields and
metadata per batch. A process-wide 32 MiB estimate limits concurrent batches.
The cache uses a separate bounded allowance so its entries cannot block the
last sibling on query memory admission. Additional records bypass insertion.
Vector holds add no duplicate payload allocation. One batch can extend up
to 256 holds totalling 4 MiB, still charged to the shared held-byte limit.
All caches expire when the fan-out completes. The effect of extended hold
lifetimes on inline writes should be checked during replay.

## Verification

```sh
cargo test --locked -p kosha-query --lib -- msearch_records
cargo test --locked -p kosha-server --features s3,postgres --bin kosha-server -- msearch
```

Compare independent searches and msearch on the same pinned data with
result caching disabled. Include overlapping and disjoint rankings,
different projections and filters, malformed siblings, a saturated write
queue and a deliberately low hydration ceiling. Assert ordered IDs, scores,
fields, per-item errors and admission counts. Observe the slow-search
`msearch records` line for hits and retained bytes. Existing
`vector_shared_gets` and `vector_shared_kb` include both in-flight and
completed range sharing. Use physical GETs, page materialization time,
request p95 and inline writes to evaluate benefit. Equal probe counts on
two searches do not establish overlap.

The original grouped benchmark used separate HTTP requests. Its timings
cannot establish a speedup from this change. The backend's routing,
per-phrasing reranking and result fusion remain unchanged.
