# Filtered vector budgets and placeholder cleanup

Legacy split-chunks mirrors can contain many copies of the first basis vector for documents without embeddings. These copies inflate the minimum number of lists to visit and reduce the apparent fraction of documents that pass the filter. The two effects compound.

## Probe planning

`KOSHA_KNN_ELIGIBLE_BUDGET=1` enables an estimate for cosine ANN on the `vector` column with a mandatory positive `__hasVector=true` term. For legacy i8 lists the reader caches counts of likely placeholder clusters and entries, using the centroid and maximum radius. The planner subtracts them from both denominators. Additional scope filters and tombstones still widen the budget. The estimate changes only the initial budget. The normal posting ranking, eligibility checks and refill rules still apply.

A pure list can contain genuine one-hot embeddings. A tie with the placeholder score, inconsistent counts or a weak match keeps a conservative budget. The confidence test looks for a selected centroid with unadjusted cosine similarity of at least 0.55 and also rejects queries whose cosine similarity to the placeholder direction is at least 0.55. This threshold is a heuristic. It gives no per-query recall guarantee.

After physical cleanup the ordinary budget is already smaller. Readers use the confidence check on affected filtered searches even when inference is off. For weak matches they widen to the configured cap or the available lists, honoring larger explicit requests. This can increase work on difficult queries. Turning off the flag cannot restore a previous index.

## Validation

Run the short test in CI and the larger benchmark locally.

```sh
cargo test --locked -p kosha-query --test eligible_budget_recall
RAYON_NUM_THREADS=4 cargo test --locked --release -p kosha-query \
  --test eligible_budget_recall -- --ignored --nocapture
cargo test --locked --release -p kosha-query --lib vector_page_profile -- --ignored --nocapture
```

The larger profile builds a deterministic 393,216-row fixture with 12 segments and 64-dimensional embeddings. It runs the same 96 query cases with two candidate budgets before and after a real local rewrite. The reference ranks all live, eligible full-precision vectors by cosine similarity. Each arm has its own searcher. The order alternates and two warmup rounds precede each measured pair. Compare recall@10, worst-case hits, posting visits and latency per cohort. The page benchmark separately measures 195 hits on 39 local segments with one, two and four workers.

Before changing production, test on an isolated snapshot at the actual embedding dimension, retrieval depths and filters. Check per-query recall against exhaustive filtered scoring, downstream reranker pool coverage, access scope, cold and warm request latency and concurrent group latency. Include weak matches, legitimate unit vectors and mixed lists. A comparison to another ANN engine alone cannot establish recall.

### Synthetic results

The local run used 24 queries per cohort with `k=10` and `num_candidates=100`. Each cell shows mean posting visits and recall@10. The final column includes the rewrite and the guarded planner.

| Query cohort | Original | Estimated budget | After cleanup |
|---|---:|---:|---:|
| Broad | 1,160 / 99.17% | 323 / 99.17% | 103 / 100% |
| Additional scope filter | 1,312 / 99.17% | 975 / 99.17% | 412 / 100% |
| Weak centroid matches | 1,160 / 90% | 1,160 / 90% | 616 / 100% |
| Close to the placeholder direction | 2,629 / 20% | 2,629 / 20% | 616 / 100% |

In the last two cohorts, cleanup left just 616 searchable lists and the fallback visited all of them. A larger index can hit the configured cap. At the deliberately smaller `num_candidates=10` setting, broad-query recall fell from 99.17% to 98.75%. The benchmark reports that tradeoff separately. These measurements cannot predict production latency or establish that every relevant document survives a lower budget.

### Local timing

In one release run with four Rayon workers, the median in-process search times below include retrieval and document projection. These figures come from a small, warm, synthetic index. The planner used the same 100-candidate request in all three cases.

| Cohort | Original | Estimated budget | After cleanup |
|---|---:|---:|---:|
| Broad | 1.255 ms | 1.052 ms | 1.146 ms |
| Additional scope filter | 1.205 ms | 1.343 ms | 1.201 ms |
| Weak centroid matches | 1.233 ms | 1.290 ms | 1.333 ms |
| Close to the placeholder direction | 1.404 ms | 1.519 ms | 1.367 ms |

Lower posting counts did not consistently reduce elapsed time. In particular the weak-match fallback traded speed for recall. The separate warm-page benchmark ran five times after compilation finished. The median of the five p50s was 2.905 ms on one worker and 1.891 ms on two. The corresponding p95s were 3.028 and 2.005 ms. Four workers were faster on an idle machine but had higher tail latency in the concurrent build and test run. The implementation keeps the existing search worker limits.

## Physical cleanup

Upgrade readers, writers and compactors before using the [i8 backfill](reference/features.md). Only run it on a mirror where an explicit false marker identifies missing embeddings. Retain a pre-rewrite snapshot for rollback. Validate a copy first. The operation reads every affected index, writes new slots, updates footers and publishes manifests. Old slot files may remain until separate reclamation. Stored document vectors remain unchanged. An optional footer bitmap excludes pruned rows from exact search and follows row remapping during compaction. Older readers and compactors ignore that bitmap.
