# Adaptive elimination of warm vector postings

The global candidate pass can skip a decoded posting after it finds enough strong candidates. The planner keeps its existing budget, filters, tie order and refill rules. This optimization targets scoring on the warm ranged path. Initial I/O and centroid ranking still take place.

## Why a fixed cut is risky

A local sensitivity experiment used 120,000 synthetic 64-dimensional vectors in 12 segments, two f32 and ten i8. For each 50% and 10% filter, 60 queries came from the same clusters and 60 were independent. Each result was compared with exhaustive filtered cosine search at depth 40. The index had 1,392 centroids. The caps represent approximately the same fractions as 20K, 10K, 5K and 2K out of 168,558 centroids. The experiment changed the planner cap in separate processes and disabled exact switching.

| Cap | Total postings scored across 240 queries | Mean recall@40 |
|---:|---:|---:|
| 165 | 36,600 | 92.48% |
| 83 | 20,116 | 87.27% |
| 41 | 12,405 | 81.49% |
| 17 | 9,830 | 77.68% |

At 50% selectivity the matched queries retained perfect recall across all four caps. Independent queries went from 84.67% to 45.46%. The sensitivity experiment measures the risk of cutting the search budget. It does not measure production latency or the new optimization.

## Eligibility

The global candidate API checks planned and distance-budgeted unit cosine probes of 32–4,096 dimensions with at least 32 postings pinned in the decoded cache. The suffix needs at least eight postings with a maximum radius below 0.5 to justify the prefix scan. The search uses the existing scan for RaBitQ, pre-radius indexes, local shortlist rescoring and fixed nprobe. The explicit experimental bound stop, when applicable, retains its own behavior.

The probe scores the first 16 postings with the existing permission, filter and deletion checks. If fewer than k entries pass, all remaining postings are scored normally. Otherwise the kth largest lower score in the prefix gives a threshold that can only increase as the probe continues. Workers share that threshold while processing the remaining postings in parallel. A strict inequality preserves ties. A skipped posting cannot trigger additional refill work because the prefix already has k passing entries.

## Why the skip preserves the existing candidates

For float vectors, including widened f16, the threshold is the kth exact score. For i8 the threshold is the kth value of `estimate - error`. The existing candidate pass retains entries whose `estimate + error` reaches this threshold. The comparison is against these same computed bounds. It adds no new assumption about the relationship between a quantized vector and its full-precision source.

The maximum stored radius only screens out unpromising cases. A radius quantile or rounded radius cannot authorize a skip. When a posting might be skipped, a one-time pass over its actual decoded vectors measures the largest Euclidean residual to its immutable centroid. For i8 this uses the product of each code and its own scale, and records the largest scale. These two scalars live with the decoded cache entry, whose memory budget includes the inline storage. No query vector, filter or result enters this metadata.

For query q, centroid c and decoded member x, Cauchy–Schwarz bounds the difference between clamped dot scores by `||q|| × ||x-c||`. The implementation checks query norm below 1.5, centroid norm at most 2 and residual at most 1. Hence member norm is at most 3. With at most 4,096 terms, the standard f32 dot rounding factor is below 0.00025 even for serial accumulation. The combined error of centroid and member dots is below 0.002, including i8 scaling. The comparison uses 0.003 slack and adds the largest possible i8 error from the posting's measured scales. Unsupported or nonfinite measurements fall back to scoring.

## Validation

Run `cargo test --locked -p kosha-segment --lib -- adaptive_probes --nocapture`. The integration fixture checks complete candidate equality with the uncut probe, including IDs, order, estimates and errors. It covers tied vectors, a selective filter, an underfilled page, and f32, f16 and i8 postings. On the synthetic fixture of 6,400 vectors in tight clusters, all three encodings skipped 48 of 65 postings with identical output. Other tests check malformed radii, near ties, outliers and dimensions up to 4,096 across the dot accumulation modes.

Measure `knn_bound_skips` with the experimental alpha stop unset, plus actual scanned postings and scoring wall time. Compare the first eligible query separately because building cached residuals can cost more than scoring a posting once. Diffuse postings and restrictive filters may see no skips. Recheck ordered results, grouped latency and cache residency on an isolated workload before attributing any production improvement.
