//! Distance metrics (`cosine`, `euclidean_squared`, `dot_product`) and the
//! SIMD-friendly primitives behind them. Accumulation is chunked into
//! independent lanes (see [`dot`] and [`l2_squared`]) rather than one serial
//! `.sum()` chain, so results differ from a naive serial loop in the last
//! float bits — nothing persisted or compared across versions depends on
//! bit-exact scores, and the HNSW path this was once kept bit-compatible with
//! is gone (#126).

use serde::{Deserialize, Serialize};

/// Vector distance metric used to cluster, probe, and rank a column (#815).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DistanceMetric {
    #[default]
    Cosine,
    EuclideanSquared,
    DotProduct,
}

impl DistanceMetric {
    pub fn is_cosine(self) -> bool {
        self == Self::Cosine
    }
}

/// Keep the pairwise reduction separate from the x86-64 accumulation
/// loops. Inlining it makes LLVM shuffle each input into lane pairs in
/// the hot loop, even with AVX2. Outlining lets the compiler accumulate
/// contiguous groups of eight and shuffle only once per vector. Preserve
/// the exact reduction tree for ranking, pruning and stored centroids.
#[cfg_attr(target_arch = "x86_64", inline(never))]
#[cfg_attr(not(target_arch = "x86_64"), inline(always))]
pub(crate) fn reduce8(acc: [f32; 8]) -> f32 {
    ((acc[0] + acc[1]) + (acc[2] + acc[3])) + ((acc[4] + acc[5]) + (acc[6] + acc[7]))
}

/// Dot product with 8 independent accumulator lanes. A plain
/// `.zip().map().sum()` compiles to a serial dependency chain (rustc won't
/// reassociate f32 addition), leaving SIMD units idle in the hottest loop
/// of both kNN scoring and k-means; independent lanes let LLVM vectorize.
pub fn dot(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len(), "dot: dimension mismatch");
    let mut acc = [0.0f32; 8];
    let (ca, ra) = a.as_chunks::<8>();
    let (cb, rb) = b.as_chunks::<8>();
    for (xa, xb) in ca.iter().zip(cb.iter()) {
        for l in 0..8 {
            acc[l] += xa[l] * xb[l];
        }
    }
    let mut s = reduce8(acc);
    for (x, y) in ra.iter().zip(rb.iter()) {
        s += x * y;
    }
    s
}

/// Score four rows together, sharing query loads and keeping four independent
/// dependency chains. Each row uses exactly the lane and tail order of [`dot`].
#[inline]
pub fn dot_four(query: &[f32], rows: [&[f32]; 4]) -> [f32; 4] {
    let (chunks, tail) = query.as_chunks::<8>();
    let blocks = rows.map(|row| {
        assert_eq!(row.len(), query.len());
        row.as_chunks::<8>()
    });
    let mut sums = [[0.0; 8]; 4];
    for (i, q) in chunks.iter().enumerate() {
        for (sum, (row, _)) in sums.iter_mut().zip(&blocks) {
            let values = &row[i];
            for lane in 0..8 {
                sum[lane] += q[lane] * values[lane];
            }
        }
    }
    let mut scores = sums.map(reduce8);
    for (score, (_, rest)) in scores.iter_mut().zip(blocks) {
        for (x, y) in tail.iter().zip(rest) {
            *score += x * y;
        }
    }
    scores
}

/// [`dot`] with `L` independent accumulator lanes (`L` a power of two),
/// reduced pairwise. Experimental (#382): used only when
/// `KOSHA_VECTOR_DOT_LANES` is set to 16/32/64 (kosha-segment's posting
/// scans), and by `benches/distance_kernels.rs`, to measure whether a
/// wider accumulator helps. With AVX2 one 8-lane accumulator fits in one
/// register, so its additions form a single dependency chain. Wider
/// accumulators allow independent chains. Summation order differs from
/// [`dot`], so results differ in the last float bits.
pub fn dot_lanes<const L: usize>(a: &[f32], b: &[f32]) -> f32 {
    const { assert!(L.is_power_of_two(), "dot_lanes: L must be a power of two") };
    debug_assert_eq!(a.len(), b.len(), "dot_lanes: dimension mismatch");
    let mut acc = [0.0f32; L];
    let (ca, ra) = a.as_chunks::<L>();
    let (cb, rb) = b.as_chunks::<L>();
    for (xa, xb) in ca.iter().zip(cb.iter()) {
        for l in 0..L {
            acc[l] += xa[l] * xb[l];
        }
    }
    let mut width = L;
    while width > 1 {
        width /= 2;
        for l in 0..width {
            acc[l] += acc[l + width];
        }
    }
    let mut s = acc[0];
    for (x, y) in ra.iter().zip(rb.iter()) {
        s += x * y;
    }
    s
}

/// Scale `v` to unit L2 norm in place. A zero vector is left untouched —
/// downstream dot scoring then yields similarity `0`, matching
/// `cosine_distance`'s "zero-norm is maximally distant" convention.
pub fn normalize_in_place(v: &mut [f32]) {
    let n = dot(v, v).sqrt();
    if n > 0.0 {
        let inv = 1.0 / n;
        for x in v.iter_mut() {
            *x *= inv;
        }
    }
}

/// `1.0 - clamp(dot(a,b) / (||a|| * ||b||), -1, 1)`; a zero-norm vector is
/// defined to be maximally distant (`1.0`) from everything.
pub fn cosine_distance(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len(), "cosine_distance: dimension mismatch");
    let d = dot(a, b);
    let na = dot(a, a).sqrt();
    let nb = dot(b, b).sqrt();
    if na == 0.0 || nb == 0.0 {
        return 1.0;
    }
    1.0 - (d / (na * nb)).clamp(-1.0, 1.0)
}

/// `1.0 - cosine_distance(a, b)`.
pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    1.0 - cosine_distance(a, b)
}

/// Squared Euclidean (L2²) distance `Σ (a_i - b_i)²` with 8 independent
/// accumulator lanes, matching [`dot`]'s vectorization structure.
pub fn l2_squared(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len(), "l2_squared: dimension mismatch");
    let mut acc = [0.0f32; 8];
    let (ca, ra) = a.as_chunks::<8>();
    let (cb, rb) = b.as_chunks::<8>();
    for (xa, xb) in ca.iter().zip(cb.iter()) {
        for l in 0..8 {
            let d = xa[l] - xb[l];
            acc[l] += d * d;
        }
    }
    let mut s = reduce8(acc);
    for (x, y) in ra.iter().zip(rb.iter()) {
        let d = x - y;
        s += d * d;
    }
    s.max(0.0)
}

/// [`l2_squared`] with `L` independent accumulator lanes (`L` a power of two),
/// reduced pairwise. Mirrors [`dot_lanes`].
pub fn l2_squared_lanes<const L: usize>(a: &[f32], b: &[f32]) -> f32 {
    const {
        assert!(
            L.is_power_of_two(),
            "l2_squared_lanes: L must be a power of two"
        )
    };
    debug_assert_eq!(a.len(), b.len(), "l2_squared_lanes: dimension mismatch");
    let mut acc = [0.0f32; L];
    let (ca, ra) = a.as_chunks::<L>();
    let (cb, rb) = b.as_chunks::<L>();
    for (xa, xb) in ca.iter().zip(cb.iter()) {
        for l in 0..L {
            let d = xa[l] - xb[l];
            acc[l] += d * d;
        }
    }
    let mut width = L;
    while width > 1 {
        width /= 2;
        for l in 0..width {
            acc[l] += acc[l + width];
        }
    }
    let mut s = acc[0];
    for (x, y) in ra.iter().zip(rb.iter()) {
        let d = x - y;
        s += d * d;
    }
    s.max(0.0)
}

/// Euclidean (L2) distance `√Σ (a_i - b_i)²`.
pub fn l2_distance(a: &[f32], b: &[f32]) -> f32 {
    l2_squared(a, b).sqrt()
}

/// Distance between `a` and `b` under `metric` (smaller is nearer).
pub fn metric_distance(metric: DistanceMetric, a: &[f32], b: &[f32]) -> f32 {
    match metric {
        DistanceMetric::Cosine => cosine_distance(a, b),
        DistanceMetric::EuclideanSquared => l2_squared(a, b),
        DistanceMetric::DotProduct => -dot(a, b),
    }
}

/// Higher-is-better rank score between `a` and `b` under `metric`:
/// cosine similarity for `Cosine`, `-||a - b||²` for `EuclideanSquared`,
/// and `dot(a, b)` for `DotProduct`.
pub fn metric_similarity(metric: DistanceMetric, a: &[f32], b: &[f32]) -> f32 {
    match metric {
        DistanceMetric::Cosine => cosine_similarity(a, b),
        DistanceMetric::EuclideanSquared => -l2_squared(a, b),
        DistanceMetric::DotProduct => dot(a, b),
    }
}

/// Distance from `centroid` to a posting `member` in the units that satisfy
/// the posting-radius triangle inequality: cosine distance for `Cosine`,
/// L2 distance `||member - centroid||` for `EuclideanSquared` and `DotProduct`.
pub fn metric_radius_distance(metric: DistanceMetric, centroid: &[f32], member: &[f32]) -> f32 {
    match metric {
        DistanceMetric::Cosine => cosine_distance(centroid, member),
        DistanceMetric::EuclideanSquared | DistanceMetric::DotProduct => {
            l2_distance(centroid, member)
        }
    }
}

/// Convert half the angular separation into cosine-distance units. Stay
/// away from the boundary by a margin for f32 dot products and normalization.
pub(crate) fn elkan_cutoff(nearest_distance: f32, dim: usize) -> f32 {
    1.0 - (1.0 - 0.5 * nearest_distance).max(0.0).sqrt() - (dim as f32 + 8.0) * (4.0 * f32::EPSILON)
}

/// Metric-aware Elkan pruning cutoff for a posting whose nearest neighboring
/// centroid is at `nearest_distance` (in [`metric_distance`] units).
///
/// * `Cosine`: angular half-distance in cosine-distance units.
/// * `EuclideanSquared`: `||x - c|| < 0.5 ||c - c'||` ⇔ `||x - c||² < 0.25 ||c - c'||²`.
/// * `DotProduct`: disabled (`0.0`) — dot product does not satisfy a triangle inequality.
pub(crate) fn elkan_cutoff_for(metric: DistanceMetric, nearest_distance: f32, dim: usize) -> f32 {
    match metric {
        DistanceMetric::Cosine => elkan_cutoff(nearest_distance, dim),
        DistanceMetric::EuclideanSquared => {
            if !nearest_distance.is_finite() || nearest_distance <= 0.0 {
                return 0.0;
            }
            let margin = (dim as f32 + 8.0) * (8.0 * f32::EPSILON) * (1.0 + nearest_distance);
            (0.25 * nearest_distance - margin).max(0.0)
        }
        DistanceMetric::DotProduct => 0.0,
    }
}

/// Component-wise arithmetic mean of a set of vectors. Used for centroid
/// (re)computation everywhere in this crate. `cosine_distance` normalizes
/// both operands at compare time, so the centroid's raw magnitude doesn't
/// bias results — a plain mean is an adequate stand-in for a true "cosine
/// centroid" here (see README.md).
pub fn mean_vector<'a>(vectors: impl Iterator<Item = &'a [f32]>, dim: usize) -> Vec<f32> {
    let mut sum = vec![0.0f32; dim];
    let mut count = 0usize;
    for v in vectors {
        for (s, x) in sum.iter_mut().zip(v.iter()) {
            *s += x;
        }
        count += 1;
    }
    if count > 0 {
        let inv = 1.0 / count as f32;
        for s in sum.iter_mut() {
            *s *= inv;
        }
    }
    sum
}

/// Brute-force late-interaction score (ColBERT MaxSim): for each query
/// token, the best [`cosine_similarity`] against any document token,
/// summed. The reference the segment index is tested against (#205).
pub fn maxsim<Q: AsRef<[f32]>, D: AsRef<[f32]>>(query: &[Q], doc: &[D]) -> f32 {
    query
        .iter()
        .map(|q| {
            doc.iter()
                .map(|d| cosine_similarity(q.as_ref(), d.as_ref()))
                .fold(f32::NEG_INFINITY, f32::max)
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Original evaluation order, expressed one term at a time. The
    /// remainder is added *after* the eight-lane reduction, and the i8
    /// scale is applied last, both of which can affect the low bits.
    fn reference_sum(terms: &[f32]) -> f32 {
        let end = terms.len() / 8 * 8;
        let mut sums = [0.0; 8];
        for (i, term) in terms[..end].iter().enumerate() {
            sums[i % 8] += term;
        }
        let [a, b, c, d, e, f, g, h] = sums;
        let mut total = ((a + b) + (c + d)) + ((e + f) + (g + h));
        for term in &terms[end..] {
            total += term;
        }
        total
    }

    #[test]
    fn posting_kernels_preserve_score_bits_for_unaligned_rows_and_tails() {
        let mut rng = crate::DeterministicRng::new(923);
        let mut vector = || {
            (0..4104)
                .map(|_| rng.next_f32_range(-1.0, 1.0))
                .collect::<Vec<_>>()
        };
        let a = vector();
        let b = vector();
        let codes: Vec<_> = b.iter().map(|x| (x * 127.0).round() as i8).collect();
        for dim in (0..=33).chain([63, 64, 127, 128, 384, 768, 1024, 1536, 3072, 4096]) {
            let q = &a[1..1 + dim];
            let row = &b[3..3 + dim];
            let codes = &codes[5..5 + dim];
            let product: Vec<_> = q.iter().zip(row).map(|(x, y)| x * y).collect();
            let squared: Vec<_> = q.iter().zip(row).map(|(x, y)| (x - y) * (x - y)).collect();
            let coded: Vec<_> = q
                .iter()
                .zip(codes)
                .map(|(x, y)| x * f32::from(*y))
                .collect();
            assert_eq!(
                dot(q, row).to_bits(),
                reference_sum(&product).to_bits(),
                "dot {dim}"
            );
            assert_eq!(
                l2_squared(q, row).to_bits(),
                reference_sum(&squared).to_bits(),
                "L2 {dim}"
            );
            for scale in [0.0, 0.00035, 1.0] {
                assert_eq!(
                    crate::dot_i8(q, codes, scale).to_bits(),
                    (reference_sum(&coded) * scale).to_bits(),
                    "i8 {dim}, scale {scale}"
                );
            }
        }
    }

    #[test]
    fn dot_four_preserves_bits() {
        for dim in [0, 1, 7, 8, 9, 31, 128, 256, 385, 768, 1536] {
            let data: Vec<f32> = (0..5 * dim)
                .map(|i| ((i * 37 % 101) as f32 - 50.0) / 13.0)
                .collect();
            let q = &data[..dim];
            let rows = std::array::from_fn(|i| &data[(i + 1) * dim..(i + 2) * dim]);
            assert_eq!(
                super::dot_four(q, rows).map(f32::to_bits),
                rows.map(|row| super::dot(q, row).to_bits())
            );
        }
    }

    #[test]
    fn dot_lanes_matches_dot_up_to_rounding() {
        let mut rng = crate::DeterministicRng::new(11);
        for dim in [0, 1, 7, 8, 15, 33, 100, 384, 1024, 1027] {
            let a: Vec<f32> = (0..dim).map(|_| rng.next_f32_range(-1.0, 1.0)).collect();
            let b: Vec<f32> = (0..dim).map(|_| rng.next_f32_range(-1.0, 1.0)).collect();
            let exact: f64 = a.iter().zip(&b).map(|(x, y)| *x as f64 * *y as f64).sum();
            let tol = 1e-5 * (1.0 + dim as f64).sqrt();
            for got in [
                dot(&a, &b),
                dot_lanes::<1>(&a, &b),
                dot_lanes::<8>(&a, &b),
                dot_lanes::<16>(&a, &b),
                dot_lanes::<32>(&a, &b),
                dot_lanes::<64>(&a, &b),
            ] {
                assert!(
                    (got as f64 - exact).abs() <= tol,
                    "dim {dim}: {got} vs {exact}"
                );
            }
        }
    }

    #[test]
    fn identical_vectors_have_zero_distance() {
        let a = [1.0, 2.0, 3.0];
        assert!(cosine_distance(&a, &a) < 1e-6);
    }

    #[test]
    fn orthogonal_vectors_have_unit_distance() {
        let a = [1.0, 0.0];
        let b = [0.0, 1.0];
        assert!((cosine_distance(&a, &b) - 1.0).abs() < 1e-6);
    }

    #[test]
    fn zero_norm_vector_is_maximally_distant() {
        let a = [0.0, 0.0];
        let b = [1.0, 1.0];
        assert_eq!(cosine_distance(&a, &b), 1.0);
    }

    #[test]
    fn mean_vector_computes_componentwise_average() {
        let vs: Vec<Vec<f32>> = vec![vec![1.0, 2.0], vec![3.0, 4.0]];
        let refs: Vec<&[f32]> = vs.iter().map(|v| v.as_slice()).collect();
        let m = mean_vector(refs.into_iter(), 2);
        assert_eq!(m, vec![2.0, 3.0]);
    }

    #[test]
    fn l2_squared_matches_naive_across_dims_and_lanes() {
        let mut rng = crate::DeterministicRng::new(19);
        for dim in [0, 1, 3, 7, 8, 9, 15, 16, 33, 100, 384, 768, 1024, 1027] {
            let a: Vec<f32> = (0..dim).map(|_| rng.next_f32_range(-10.0, 10.0)).collect();
            let b: Vec<f32> = (0..dim).map(|_| rng.next_f32_range(-10.0, 10.0)).collect();
            let naive: f64 = a
                .iter()
                .zip(&b)
                .map(|(&x, &y)| {
                    let d = f64::from(x) - f64::from(y);
                    d * d
                })
                .sum();
            let tol = 1e-4 * (1.0 + naive);
            for got in [
                l2_squared(&a, &b),
                l2_squared_lanes::<1>(&a, &b),
                l2_squared_lanes::<8>(&a, &b),
                l2_squared_lanes::<16>(&a, &b),
                l2_squared_lanes::<32>(&a, &b),
                l2_squared_lanes::<64>(&a, &b),
            ] {
                assert!(
                    (f64::from(got) - naive).abs() <= tol,
                    "dim {dim}: got {got} vs naive {naive}"
                );
            }
            assert!(
                (f64::from(l2_distance(&a, &b)) - naive.sqrt()).abs()
                    <= 1e-4 * (1.0 + naive.sqrt()),
                "dim {dim}: l2_distance mismatch"
            );
            assert_eq!(l2_squared(&a, &a), 0.0);
        }
    }
}
