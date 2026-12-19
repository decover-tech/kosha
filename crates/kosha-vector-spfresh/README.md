# kosha-vector-spfresh

An in-memory implementation of the algorithmic core of
[SPFresh](https://arxiv.org/abs/2410.14452) (SOSP '23): a cluster/posting-based
ANN index kept balanced by **LIRE** (**L**ightweight **I**ncremental
**RE**-balancing: Split, Merge and a bounded Reassign, on top of Insert/Delete).

kosha uses it to build every segment's vector index. The crate itself has no
I/O and no dependency on the rest of the workspace; `kosha-segment` turns its
postings into files and `kosha-query` probes them.

## Churn stability experiment (#466)

Run the ignored synthetic gate from the repository root:

```sh
cargo test --release --locked -p kosha-vector-spfresh --test churn_stability \
  churn_cycle_recall_stability -- --ignored --exact --nocapture
```

Defaults: 8,000 live vectors, 50 cycles per workload, and 100 fixed queries.
Override with `KOSHA_BENCH_CHURN_SIZE`, `KOSHA_BENCH_CHURN_CYCLES`, and
`KOSHA_BENCH_CHURN_QUERIES`.
Each workload starts with the same seed build and uses the smallest radius-aware
posting budget reaching 95% initial recall@10 (rounded up to a whole posting).
That absolute budget is held fixed for both methods, capped only by the number
of available postings. Each of the 5%, 10%, and 50% workloads deletes a random
subset and inserts the same number from an equally sized inactive reservoir.
Stationary inserts are uniform; drifting inserts come from a window that moves
from low to high along a fixed embedding projection. Queries stay fixed, and
exact top-10 neighbours are determined for the current live set each cycle.

The gate prints paired CSV rows for LIRE compaction and a fresh rebuild of the
same live vectors: recall@10, mean vectors scanned per query, median and p90
posting radius, and posting count. It reports every cycle before failing if any
pair differs by more than 0.5 percentage points of recall or more than 10% of
the rebuild scan count. This exercises the in-memory compaction algorithm
(adopt/absorb/rebalance), not segment I/O, fallback to clustering, or end-to-end
query latency.

Reduced synthetic run (2,400 live vectors, 3 cycles per workload, 100 queries):
the calibration chose two postings and reached 99.8% recall@10, scanning
151.39 vectors/query; one posting did not reach 95%. The gate reported 16 of
18 cycles outside the bar.

| Inserts | Churn | Max absolute recall gap (pp) | Max relative scan gap | Outside bar |
| --- | ---: | ---: | ---: | ---: |
| Stationary | 5% | 1.60 | 27.80% | 3/3 |
| Stationary | 10% | 3.20 | 7.66% | 2/3 |
| Stationary | 50% | 1.00 | 14.60% | 2/3 |
| Drifting | 5% | 3.40 | 13.67% | 3/3 |
| Drifting | 10% | 2.80 | 13.20% | 3/3 |
| Drifting | 50% | 21.50 | 21.56% | 3/3 |

In the last 50%-drifting cycle, LIRE versus rebuild was 66.6% vs 88.1%
recall@10, 190.51 vs 156.72 vectors/query, 0.756 vs 0.514 median radius,
0.827 vs 0.743 p90 radius, and 26 vs 30 postings. These are smoke-run
observations, not 50-cycle or MSMarco results.

For the offline MSMarco experiment, prepare two million passage embeddings
(one million live, one million replacement candidates) and the corresponding
query embedding file with the existing fetcher, then pass the local directory
to the runner:

```sh
python3 scripts/bench/bm25_scale/fetch_msmarco_embeddings.py \
  --docs 2000000 --out-dir /data/msmarco-emb
python3 scripts/bench/bm25_scale/run_msmarco_churn.py \
  /data/msmarco-emb msmarco-churn.csv
```

The runner does not download data or contact a Kosha server. The default run
needs substantial RAM and CPU; use `--size`, `--cycles`, and `--queries` for
smaller runs. The CSV is retained even if the gate fails.

## What is wired into kosha

### Segment files (`kosha-segment`)

Each `Vector` field of a segment gets one index (#204): `vector.idx` +
`vector.offsets` for the first column, `vector.<n>.idx` + `vector.<n>.offsets`
for column `n`.

- `vector.idx`: a header (`KVE2` magic, version, dim, count), then every
  posting's entries back to back: `[doc_seq:u32][f32 x dim]`, or
  `[doc_seq:u32][scale:f32][i8 x dim]` for an i8 column (version 4, #210).
- `vector.offsets`: per posting, its centroid (f32), the byte range of its
  entries in `vector.idx` and, from version 3, its radius: the largest cosine
  distance from the centroid to any member.

Vectors and centroids are unit-normalized at write time (version 2 and up), so
scoring is a dot product. A reader keeps `vector.offsets` resident and reads a
posting's entries from `vector.idx` only when a query probes it (with an LRU
cache of decoded postings). Legacy flat `vector.idx` files (no magic) and
indexes whose sidecar is missing are served by exact scan. Nothing builds an
ANN structure when a segment is opened.

### Building an index

- **Flush** clusters the segment's vectors from scratch with
  [`ClusterIndex::build`]: recursive balanced 2-means until every posting holds
  at most `max_posting_size` (128) vectors. Bisection's balance pass leaves far
  members in postings (loose radii), so the build then refines (#253):
  `build_refine_rounds` (2) rounds in which every vector moves to the nearest
  centroid among its posting's `build_refine_candidates` (16) nearest postings
  and centroids are recomputed, followed by [`ClusterIndex::rebalance`] (LIRE
  Split / Merge / Reassign) to restore the 16..128 size bounds. A stray that
  bisection pushed into an unrelated region can be farther from all of its
  posting's neighbours than from some other posting; in the first round a
  vector that is far from every candidate (beyond 1.25x its posting's median)
  and that the candidates cannot be shown to cover (an angular
  triangle-inequality test against the farthest candidate) looks up its own
  nearest posting. On 10k unit-norm 128-d vectors from a 200-centre mixture
  this lifts radius-aware recall@10 at a 5% probe budget from 0.44 to 0.997
  (median radius 0.87 to 0.47) for about 12% more build time; at 200k the p90
  radius drops from 0.83 to 0.20 for about 8%.
  `build_refine_rounds = 0` (kosha: `KOSHA_VECTOR_BUILD_REFINE=off`) is the
  plain bisection build, with undersized postings merged away, exactly as
  before. The same build serves `KOSHA_VECTOR_COMPACTION=rebuild` and the
  compaction fallback. Late-interaction `.ivf` files do not use this index:
  they assign tokens to a frozen ColBERTv2-style codebook of about
  `16 * sqrt(n)` centroids (`kosha-segment/src/multivec/codebook.rs`).
- **Compaction** (#253) does not re-cluster. Per vector column:
  1. The largest input whose column has at least 1,024 vectors and a clustered
     index has its postings adopted with [`ClusterIndex::from_postings`]:
     centroid and members as stored, members remapped to the merged segment's
     doc_seqs, tombstoned or deleted members dropped, and the centroid
     recomputed for a posting that lost members.
  2. Every other input's postings are folded in with
     [`ClusterIndex::absorb_postings`]: an absorbed posting's centroid picks its
     8 nearest adopted postings, and each member moves to the nearest of them.
     The lookup goes through a coarse index over the adopted centroids
     (`centroid_index.rs`: about `sqrt(P)` cells, the nearest quarter of them
     probed, an exact scan under 256 postings), so absorbing `c` loose vectors
     costs about `c * P / 4` centroid comparisons instead of `c * P`.
     The inputs each partitioned the same space on their own, so keeping their
     postings side by side would split a query's neighbours across overlapping
     postings. Vectors of inputs too small to adopt are absorbed one by one.
  3. [`ClusterIndex::rebalance`] runs LIRE: Split every posting over
     `max_posting_size` (repeatedly, until none is), Merge every posting under
     `min_posting_size` (16) into its nearest neighbour, and after each event a
     Reassign over the touched postings and their `reassign_radius` (8)
     neighbours.

  Postings that nothing touched keep their centroid and members, so the work
  follows the number of changed postings rather than the column size. Entries
  are re-encoded from the exact f32 vectors in `doc_vectors.bin` (or the doc
  store), so an i8 column is requantized from full precision, and radii are
  computed from exact vectors as on flush. The output is the same on-disk
  format. A column is clustered from scratch instead when no input qualifies,
  when fewer than half of its vectors come from seeded postings, or on a
  dimension mismatch. `KOSHA_VECTOR_COMPACTION=rebuild` switches the whole path
  off (default `lire`).

  Measured (`cargo test --release -p kosha-vector-spfresh --test
  compaction_merge -- --ignored --nocapture`, 8-vCPU Linux VM, 128 dims,
  unit-norm 200-centre mixture, one big input plus `pct`% of its vectors
  updated in flush-sized inputs, refinement on):

  | input vectors | changed | rebuild | lire | speedup |
  |--:|--:|--:|--:|--:|
  | 10,000 | 1% | 105 ms | 2 ms | 64x |
  | 10,000 | 5% | 117 ms | 5 ms | 22x |
  | 50,000 | 1% | 917 ms | 11 ms | 86x |
  | 50,000 | 5% | 742 ms | 25 ms | 30x |
  | 100,000 | 1% | 1,683 ms | 25 ms | 68x |
  | 100,000 | 5% | 1,741 ms | 65 ms | 27x |
  | 200,000 | 1% | 5,932 ms | 70 ms | 85x |
  | 200,000 | 5% | 4,252 ms | 221 ms | 19x |

  At a fixed changed share, `lire` time grows with the changed vectors
  (1% of 200k = 2,000 changed: 70 ms; 5% = 10,000: 221 ms), while
  `rebuild` grows with the column. A tiered merge of four equal inputs is
  the worst case (most postings change): 50k in 192 ms against 821 ms,
  200k in 1,417 ms against 3,995 ms. Recall@10 at a 5% probe budget stays
  within 0.5 pt of a from-scratch build (asserted by the same test file):
  one compaction 1.0000 / 1.0000, four equal inputs 0.9994 / 1.0000, six
  churn cycles 1.0000 / 0.9999 (lire / rebuild).

### Querying (`kosha-query`)

- **Global probe budget.** A kNN does not probe a fixed `nprobe` per segment.
  It ranks the centroids of every segment it searches together and hydrates
  the best `num_candidates` postings across all of them, with the budget
  floored at `KOSHA_KNN_BUDGET_FRACTION` (5%) of the namespace's centroids and
  capped by `KOSHA_KNN_BUDGET_MAX_CAP`. Filtered kNN widens it by the filter's
  selectivity, or scores passing documents exactly when few pass (#252).
- **Namespace centroid routing** (#253). Query consumption defaults on,
  including across shards. Existing valid format-1 directories remain usable.
  `KOSHA_KNN_NAMESPACE_CENTROIDS=0` restores per-segment planning;
  `KOSHA_SHARDED_KNN_CENTROIDS=0` disables cross-shard routing separately.
  Directory production remains opt-in with `KOSHA_KNN_NAMESPACE_CENTROIDS=1`
  on the indexer or standalone server. Production reads offsets only for new
  segments, but parses, serializes and uploads the full directory on each
  publication. Enable producers gradually while measuring ingest cost; safe
  background production needs distributed publication/deletion fencing.
  Eligible unfiltered cosine queries skip centroid cells using conservative
  bounds while preserving the ordinary percentage floor and boundary ties.
  Snapshots are validated once on load; malformed membership, posting IDs,
  dimensions, radii or cell bounds fall back to per-segment planning. Missing
  or stale snapshots, legacy columns, filters and transient tails also retain
  the existing fallback. Missing/invalid directories are negative-cached for
  30 seconds across manifest changes (subject to cache eviction), avoiding
  repeated optional metadata reads; newly available directories can take that
  long to become active. The segment layout and segment opens are unchanged.
  Routing tests compare recall and probe counts at equal effective budgets.
  No elapsed-time improvement is claimed: `knn_sweep=routing` in benchmark.yml
  compares the paths; measure centroid scores, CPU, latency and recall together.
- **Radius-aware ranking.** Postings are ranked by the triangle-inequality
  lower bound `max(0, distance(query, centroid) - radius)` instead of raw
  centroid distance, so a posting with an unremarkable centroid but a close
  member still gets probed.
- **Segment pruning.** Each unit-norm column keeps a spherical cap around all
  its centroids (in memory, built at load). It gives a guaranteed floor under
  every rank score in the segment, so the plan leaves out, unscored, every
  segment whose floor is above the budget's cutoff (`KOSHA_KNN_SEGMENT_PRUNE`,
  default on, #253). The plan is unchanged; the saving is in centroid scoring
  and grows the more each segment's vectors are clustered in one region.
- **i8 rescoring.** An i8 column scores with an i8 dot product, then rescores
  its best `k * KOSHA_VECTOR_RESCORE_FACTOR` candidates with the f32 vectors in
  `doc_vectors.bin`.
- **Posting scan** (#435, `kosha-segment`). One open idx file and one
  4-byte-aligned buffer per segment visit, f32 postings scored in place
  from the read bytes (`bytemuck`, no `unsafe`, no mmap), and a running
  top-k. The `search timing:` line splits scoring into `knn_read_ms`,
  `knn_decode_ms` and `knn_dot_ms` (summed across scoring threads). On the
  x86 bench host, warm kNN on `msmarco-10m-vec` (8 QPS, 5,700 postings over
  ~196 segments per query) went from `score_ms` p50/p90/p99 80.2 / 103.0 /
  219.7 ms (run 45068373889) to 24.7 / 25.3 / 25.9 ms (run 45506667653,
  3.2x at p50), with identical top-10 ids for all 1,677 queries. What is
  left is mostly the read (411 ms summed across threads against 282 ms of
  dot per query); an mmap'd idx file would remove it but needs an
  `unsafe_code` exception in `kosha-segment`.

### Not wired yet

- Shared posting objects or a cluster-aligned segment layout. Namespace
  routing points to immutable postings already stored in each segment.
- LIRE on flush: a flush has no seed (every vector is new), so it still
  clusters from scratch; the post-build refinement above is what gives its
  postings LIRE-like radii.
- `insert` / `delete` on a live index. Segments are immutable; deletes are
  document tombstones filtered at query time, and LIRE runs only inside
  compaction.

## Concept to code

| Paper concept | This crate |
|---|---|
| A posting (partition): centroid + assigned vectors | `posting::Posting` |
| NPA (nearest partition assignment), the invariant LIRE maintains | doc comment on `posting::Posting` |
| SPTAG (centroid index for probing) | `centroid_probe.rs`, a flat linear scan (see below); `centroid_index.rs`, a coarse two-level index for batch lookups (absorb, build refinement) |
| Multi-constraint balanced clustering (build + Split's clusterer) | `kmeans::balanced_bisect` |
| LIRE: Insert | `ops::insert::insert` |
| LIRE: Delete (tombstone) | `ops::delete::delete` |
| LIRE: Split | `ops::split::split_posting` |
| LIRE: Merge | `ops::merge::merge_posting` |
| LIRE: Reassign, Eq. 1 / Eq. 2 necessary conditions | `ops::reassign::run_reassign` |
| Bulk Insert of another partition's postings (not in the paper) | `ops::absorb::absorb` |
| Version byte (tombstone + version) | `posting::PostingEntry::{deleted, version}` |
| Split/Reassign convergence (posting count bounded by vector count) | the `postings: Vec<Option<Posting>>` slab's monotonic growth (`ClusterIndex::alloc_slot`), the `MAX_CASCADE_DEPTH` guard in `ops/split.rs`, and `tests/invariants.rs` |
| Local Rebuilder (background job queue) | not implemented (see below) |
| Block Controller (SPDK, append-only disk blocks) | not implemented: postings are persisted by `kosha-segment` |

## Simplifications versus the paper

The paper targets a billion-vector, disk-backed, concurrently updated index.
kosha's postings live in immutable segments of up to a few hundred thousand
vectors, rewritten by compaction, which shapes these choices:

- **In memory, persisted by the caller.** The index exists only while a
  segment is being written; `kosha-segment` serializes `snapshot()` and reads
  postings back with `vector_posting_layout()`. No SPDK, raw block I/O or
  crash recovery here.
- **Synchronous rebalancing, no background job queue.** A Split or Merge
  touches one posting plus at most `reassign_radius` neighbours and runs
  inline. The paper's Local Rebuilder thread pool amortizes cost across an
  index that never stops taking writes; compaction is already a batch job.
- **Flat centroid probing, not SPTAG.** A segment has tens to a few thousand
  postings, so a linear scan plus a partial sort is cheap per lookup. Batches
  of lookups against centroids that do not move (absorbing thousands of loose
  vectors, a build refinement round) use `centroid_index.rs`, a static
  two-level index built per batch; LIRE's per-event lookups still scan,
  because every event moves centroids.
- **`balanced_bisect` stands in for multi-constraint balanced clustering.**
  Farthest-pair seeding, Lloyd iterations, then a pass that moves the larger
  side's farthest members to the smaller side until the size ratio is within
  `max_cluster_size_ratio`. That last pass can leave a far member in a
  posting, which inflates its radius. `build` therefore refines the leaves by
  bounded nearest-centroid reassignment and rebalances them (see "Building an
  index"); with `build_refine_rounds = 0` absorb plus Reassign produces tighter
  postings than a from-scratch build.
- **`deleted: bool` plus an informational `version: u8`, no CAS.** There is
  one writer thread, so nothing races. The version is bumped on every
  tombstone so a concurrent design has somewhere to put real conflict
  detection.
- **i8 scalar quantization, not PQ.** Quantization (#210) happens in
  `kosha-segment` at encode time with `quantize_i8`; the index itself holds
  f32 vectors.

## Configuration defaults

`ClusterIndexConfig::new(dim)`: `target_posting_size: 64`,
`max_posting_size: 128`, `min_posting_size: 16`, `reassign_radius: 8`,
`nprobe: 16`, `build_refine_rounds: 2`, `build_refine_candidates: 16`. These are scaled to kosha segments, not to the paper's
billion-scale defaults (it uses `reassign_radius = 64`). `nprobe` applies only
to this crate's own `search`; kosha-query uses the global budget above.

`build_refine_anisotropic_eta` defaults to `None` (cosine assignment).
Set it to `Some(4.0)` to try ScaNN's weighted residual loss against the
unnormalized means in the cosine-generated refinement shortlist. The
stray lookup still proposes a cosine neighbour; Split/Merge/Reassign and
queries still use cosine. `enable_elkan_pruning` defaults to `false`.
It skips comparisons in cosine refinement and LIRE reassignment using
half the angular separation, not half the non-metric cosine distance.
Faiss's posting-size imbalance factor is available in index stats and the
offline segment build log, per vector field; it is not stored on disk.

## Tests and benchmarks

- [Packed resident index experiment](../../docs/packed-index.md) compares
  bit-sliced term filters, transposed RaBitQ codes and progressive
  refinement against decoded postings, row-wise scoring and exact search.

- `tests/compaction_merge.rs`: compaction-shaped merges (one big input plus
  flush-sized updates, four equal inputs, six churn cycles) compared against a
  from-scratch build at the same relative probe budget. Recall@10 must not be
  more than 0.5 points below the build's. Build refinement must tighten the
  median radius and lift radius-aware recall@10 at 5% to 0.95 or more, and
  absorption through the centroid index must place 97%+ of loose vectors in
  their exact nearest posting. The ignored `compaction_cost_report` prints
  build time, median radius and recall with refinement off and on, and
  wall-clock rebuild vs lire times
  (`cargo test --release -p kosha-vector-spfresh --test compaction_merge -- --ignored --nocapture`).
- Run the #459 sweep with
  `cargo test --release -p kosha-vector-spfresh --test compaction_merge build_quality_sweep -- --ignored --nocapture`.
  It compares the unchanged default with the radius/η grid using Elkan
  pruning on 50k synthetic vectors and 1,000 held-out queries. Scan cost at
  0.95 recall is mean vectors visited at the first shared posting budget
  that reaches 0.95 mean recall. This is an in-memory probe simulation,
  not the #384 MS MARCO baseline; it doesn't measure serving latency or I/O.
- `tests/churn_ablation.rs`: the paper's Figure 10 ablation on one
  insert/delete/drift sequence.
- `tests/invariants.rs`, `tests/recall.rs`: structural invariants and recall
  floors.
- `benches/build_query_cost.rs`: build, incremental update and query cost,
  (`build_refine`) build time with refinement off and on, and
  (`compaction_vector_index`) compaction's index step, `rebuild` against
  `lire`. Run with
  `cargo bench -p kosha-vector-spfresh --bench build_query_cost -- compaction_vector_index`.
