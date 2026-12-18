# Compact indexes for sparse vector fields

A matter with few embeddings spread across many immutable segments can spend
more time looking up the posting bytes than scoring the selected vectors.
For filtered global candidate searches Kosha builds a flat in-memory index
partition for each eligible field and segment. The next search can bypass
posting prefetch, file access and decoding for that partition. The planner
still chooses the segments and ranks centroids.

Each partition stores just the vector-bearing document ordinals, contiguous
f32 coordinates (including widened f16) and posting boundaries. The scan
uses the planned order and applies the current filters and live mask.
Document IDs, bodies, ACL decisions and tombstones never enter the partition.
A new manifest can reuse unchanged readers, build partitions for new segments
and stop using removed segments. Reader eviction or restart drops the index.
No writer changes, persisted sidecars or backfill are required.

## Eligibility and limits

* At most 1% vector-bearing rows, eight postings and 1 MiB per partition.
* Only complete probes, including a single list required by filtered refill.
  Quantized rescoring, partial probes, fixed nprobe and experimental bound
  stopping continue on the existing path.
* Construction uses available local bytes. Missing ranges, incompatible
  metadata and exhausted capacity take the normal path. Concurrent builders
  may decode twice but publish and charge just one partition.
* `KOSHA_COMPACT_VECTOR_INDEX_BYTES` defaults to 512 MiB per searcher, capped
  at one eighth of its live memory watermark. The reader is charged for the
  packed data. Set the variable to zero to compare with ordinary probing.

## Validation

Run `cargo test --locked -p kosha-query --lib compact_index` for score, tie,
filter, tombstone, incremental manifest and fallback checks. For workload
replay, compare ordered IDs and scores on the same view with result caching
disabled. Track `knn_compact_builds` and `knn_compact_scans`, vector reads,
process memory and cold and warm p95. This path does not eliminate the
separate cost of fetching final document fields.
