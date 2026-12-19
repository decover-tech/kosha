//! Second level of warm cosine pruning. The first row in each complete
//! block is its center. No duplicate center vectors or on-disk changes.
//! The center need not match the filter: it is only a geometric witness.
use super::{i8_screen, DistanceMetric, KnnScanStats, LazyVectorIndex, ProbeQuery, VectorPosting};
use std::ops::Range;
use std::sync::OnceLock;

const WIDTH: usize = 16;
const DIMS: std::ops::RangeInclusive<usize> = 32..=4096;

pub(super) fn enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| matches!(std::env::var("KOSHA_KNN_BLOCK_PRUNING").as_deref(), Ok("1")))
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Block {
    radius: f32,
    scale: f32,
}

// Reserve the maximum lazy payload when the posting enters the cache.
// The OnceLock itself is already included in size_of::<VectorPosting>().
pub(super) fn reserve(rows: usize, dim: usize) -> usize {
    if rows >= 2 * WIDTH && DIMS.contains(&dim) && enabled() {
        rows / WIDTH * size_of::<Block>()
    } else {
        0
    }
}

#[derive(Clone, Copy)]
pub(super) struct Cutoff {
    floor: f64,
    norm: f64,
}

pub(super) fn eligible(vi: &LazyVectorIndex) -> bool {
    enabled()
        && !vi.rabitq
        && vi.unit_norm
        && vi.metric == DistanceMetric::Cosine
        && DIMS.contains(&vi.dim)
}

impl Cutoff {
    pub(super) fn new(vi: &LazyVectorIndex, unit: Option<&[f32]>, floor: f64) -> Option<Self> {
        if !eligible(vi) || !floor.is_finite() {
            return None;
        }
        let q = unit.filter(|q| q.len() == vi.dim)?;
        let sq = kosha_vector_spfresh::dot(q, q);
        // Bound the norm of the actual rounded unit query. Even a serial
        // 4096-term f32 dot has relative error < 0.00025.
        (0.0..=2.0).contains(&sq).then(|| Self {
            floor,
            norm: f64::from(sq).sqrt() * 1.001 + 1e-12,
        })
    }
}

impl Block {
    const UNUSABLE: Self = Self {
        radius: f32::INFINITY,
        scale: 0.0,
    };

    // Invalid rows and loose blocks disable just this block. Compute
    // from the decoded payload, never from a quantile or sample.
    fn measure_f32(rows: &[f32], dim: usize) -> Self {
        let first = &rows[..dim];
        let norm_sq = first.iter().map(|&x| f64::from(x).powi(2)).sum::<f64>();
        if !(0.0..=4.0).contains(&norm_sq) {
            return Self::UNUSABLE;
        }
        let mut max_sq = 0.0f64;
        for row in rows.chunks_exact(dim).skip(1) {
            let sq = row
                .iter()
                .zip(first)
                .map(|(&x, &c)| (f64::from(x) - f64::from(c)).powi(2))
                .sum::<f64>();
            if !(0.0..=1.0).contains(&sq) {
                return Self::UNUSABLE;
            }
            max_sq = max_sq.max(sq);
        }
        Self {
            radius: max_sq.sqrt() as f32,
            scale: 0.0,
        }
    }

    fn measure_i8(rows: &[i8], dim: usize, scales: &[f32]) -> Self {
        // Exact integer reductions vectorize, and even 4096 * 128² fits
        // i32. Apply each row's own scale only after both reductions.
        let first = &rows[..dim];
        let s0 = f64::from(scales[0]);
        let norm_sq = f64::from(first.iter().map(|&c| i32::from(c).pow(2)).sum::<i32>()) * s0 * s0;
        if !(0.0..=1.0).contains(&s0) || !(0.0..=4.0).contains(&norm_sq) {
            return Self::UNUSABLE;
        }
        let mut max_sq = 0.0f64;
        let mut max_scale = scales[0];
        for (row, &scale) in rows.chunks_exact(dim).zip(scales).skip(1) {
            if !(0.0..=1.0).contains(&scale) {
                return Self::UNUSABLE;
            }
            let mut norm = 0i32;
            let mut cross = 0i32;
            for (&x, &c) in row.iter().zip(first) {
                norm += i32::from(x) * i32::from(x);
                cross += i32::from(x) * i32::from(c);
            }
            let s = f64::from(scale);
            let sq = norm_sq + f64::from(norm) * s * s - 2.0 * s0 * s * f64::from(cross);
            if sq > 1.0 {
                return Self::UNUSABLE;
            }
            // Squared distance can round just below zero near coincidence.
            // Even bounding every term by 2^28, f64 roundoff is < 1e-6.
            max_sq = max_sq.max(sq);
            max_scale = max_scale.max(scale);
        }
        Self {
            radius: (max_sq + 1e-6).sqrt() as f32,
            scale: max_scale,
        }
    }

    fn below(&self, cutoff: Cutoff, center: f64, error_per_scale: f32) -> bool {
        // clamp is 1-Lipschitz. For every decoded x in this block,
        // q·x <= q·center + ||q|| * radius. Each computed dot (including
        // i8 scale) has absolute error <= 0.00025 * 1.5 * 3, since
        // ||center|| <= 2 and radius <= 1. Allow 0.003 for BOTH dots
        // plus rounding the radius. Use the same f32 error product as
        // row scoring, compare in f64, and keep equality.
        let error = self.scale * error_per_scale;
        error.is_finite()
            && error >= 0.0
            && center + cutoff.norm * f64::from(self.radius) + 0.003 + f64::from(error)
                < cutoff.floor
    }
}

/// Visit contiguous surviving runs in original order. There is one
/// unmodified full-width call on the ordinary path, no per-row branch.
pub(super) fn visit(
    posting: &VectorPosting,
    cutoff: Option<Cutoff>,
    probe: &ProbeQuery<'_>,
    similarity: &impl Fn(&[f32]) -> f32,
    screen: Option<&i8_screen::Screen>,
    stats: &mut KnnScanStats,
    mut visit: impl FnMut(Range<usize>),
) {
    let (rows, cache) = match posting {
        VectorPosting::F32 { ids, envelope, .. } | VectorPosting::I8 { ids, envelope, .. } => {
            (ids.len(), &envelope.blocks)
        }
        VectorPosting::RaBitQ { .. } => unreachable!(),
    };
    let Some(cutoff) = cutoff.filter(|_| rows >= 2 * WIDTH) else {
        return visit(0..rows);
    };
    let blocks = cache.get_or_init(|| {
        (0..rows / WIDTH)
            .map(|i| {
                let start = i * WIDTH;
                match posting {
                    VectorPosting::F32 { dim, vectors, .. } => {
                        Block::measure_f32(&vectors[start * dim..(start + WIDTH) * dim], *dim)
                    }
                    VectorPosting::I8 {
                        dim, codes, scales, ..
                    } => Block::measure_i8(
                        &codes[start * dim..(start + WIDTH) * dim],
                        *dim,
                        &scales[start..start + WIDTH],
                    ),
                    _ => unreachable!(),
                }
            })
            .collect()
    });
    let mut from = 0;
    for (i, block) in blocks.iter().enumerate() {
        if !block.radius.is_finite() {
            continue;
        }
        let start = i * WIDTH;
        let center = match posting {
            VectorPosting::F32 { dim, vectors, .. } => {
                f64::from(similarity(&vectors[start * dim..(start + 1) * dim]))
            }
            VectorPosting::I8 {
                dim, codes, scales, ..
            } => {
                let anchor = &codes[start * dim..(start + 1) * dim];
                let scale = scales[start];
                match screen {
                    Some(s) => s.upper(anchor, scale),
                    None => f64::from(
                        kosha_vector_spfresh::dot_i8(&probe.unit, anchor, scale).clamp(-1.0, 1.0),
                    ),
                }
            }
            _ => unreachable!(),
        };
        stats.block_checks += 1;
        if block.below(cutoff, center, probe.i8_error_per_scale) {
            stats.block_skips += 1;
            if from < start {
                visit(from..start);
            }
            from = start + WIDTH;
        }
    }
    if from < rows {
        visit(from..rows);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{i8_error_per_scale, CandidateSink, RowPruning};
    use kosha_vector_spfresh::{normalize_in_place, quantize_i8, DeterministicRng};

    fn query(dim: usize) -> ProbeQuery<'static> {
        let mut q = vec![0.0; dim];
        q[0] = 1.0;
        ProbeQuery {
            metric: DistanceMetric::Cosine,
            i8_error_per_scale: i8_error_per_scale(&q),
            unit: q.into(),
            query_norm_sq: 1.0,
            rabitq: None,
        }
    }

    fn posting(dim: usize, vectors: Vec<f32>, i8: bool) -> VectorPosting {
        let ids = (0..(vectors.len() / dim) as u32).collect();
        let envelope = Default::default();
        if !i8 {
            return VectorPosting::F32 {
                dim,
                ids,
                vectors,
                envelope,
            };
        }
        let mut codes = Vec::new();
        let mut scratch = Vec::new();
        let scales = vectors
            .chunks_exact(dim)
            .map(|row| {
                let scale = quantize_i8(row, &mut scratch);
                codes.extend_from_slice(&scratch);
                scale
            })
            .collect();
        VectorPosting::I8 {
            dim,
            ids,
            scales,
            codes,
            norm_sqs: None,
            envelope,
        }
    }

    fn scan(
        p: &VectorPosting,
        q: &ProbeQuery<'_>,
        floor: Option<f64>,
        screen: Option<&i8_screen::Screen>,
    ) -> (Vec<(u32, f32, f32)>, KnnScanStats) {
        let mut stats = KnnScanStats::default();
        let mut rows = Vec::new();
        p.for_each_similarity(
            Some(&|id| !id.is_multiple_of(WIDTH as u32)), // Every witness is filtered out.
            |v| kosha_vector_spfresh::dot(&q.unit, v).clamp(-1.0, 1.0),
            q,
            &[],
            RowPruning {
                screen,
                blocks: floor.map(|floor| Cutoff { floor, norm: 1.001 }),
                stats: &mut stats,
            },
            |id, score, err| rows.push((id, score, err)),
        );
        (rows, stats)
    }

    #[test]
    fn mixed_posting_keeps_ties_outliers_and_partial_tail_in_order() {
        for dim in [32, 257, 1536, 4096] {
            let q = query(dim);
            let mut vectors = vec![0.0; dim * (4 * WIDTH + 3)];
            for (i, v) in vectors.chunks_exact_mut(dim).enumerate() {
                // Two losing blocks, one mixed block with a single winner,
                // one tied winning block and an incomplete final block.
                let win = i == WIDTH + 3 || i >= 3 * WIDTH;
                v[usize::from(!win)] = 1.0;
            }
            for i8 in [false, true] {
                let p = posting(dim, vectors.clone(), i8);
                let (all, uncut) = scan(&p, &q, None, None);
                assert_eq!(uncut.block_checks, 0);
                let winners: Vec<_> = all
                    .iter()
                    .copied()
                    .filter(|(_, score, _)| *score > 0.8)
                    .collect();
                for _ in 0..2 {
                    let (rows, stats) = scan(&p, &q, Some(0.8), None);
                    assert_eq!(stats.block_skips, 2);
                    assert_eq!(stats.block_checks, 3); // Mixed block radius > 1.
                    assert_eq!(rows.len(), all.len() - 2 * (WIDTH - 1));
                    assert_eq!(
                        rows.into_iter()
                            .filter(|(_, s, _)| *s > 0.8)
                            .collect::<Vec<_>>(),
                        winners
                    );
                }
                // Reuse cached bounds with a lower floor tied with a loser.
                let floor = f64::from(all[0].1) + f64::from(all[0].2);
                assert_eq!(scan(&p, &q, Some(floor), None).0, all);
            }
        }
    }

    #[test]
    fn certificates_cover_every_computed_upper_including_variable_scales() {
        let mut rng = DeterministicRng::new(941);
        for dim in [32, 127, 256, 1536, 4096] {
            for spread in [0.001, 0.15, 1.0] {
                let mut vectors = vec![0.0; dim * WIDTH * 4];
                for (i, v) in vectors.chunks_exact_mut(dim).enumerate() {
                    for x in v.iter_mut() {
                        *x = rng.next_f32_range(-spread, spread) / (dim as f32).sqrt();
                    }
                    v[0] += (i / WIDTH) as f32 * 0.4 - 0.6;
                    v[1] += 0.8;
                    normalize_in_place(v);
                }
                for i8 in [false, true] {
                    let p = posting(dim, vectors.clone(), i8);
                    let mut q = query(dim);
                    for sign in [-1.0, 1.0] {
                        q.unit.to_mut()[0] = sign;
                        let all = scan(&p, &q, None, None).0;
                        let upper = |row: &(u32, f32, f32)| f64::from(row.1) + f64::from(row.2);
                        for chunk in all.chunks_exact(WIDTH - 1) {
                            let floor = chunk.iter().map(upper).fold(f64::NEG_INFINITY, f64::max);
                            let got = scan(&p, &q, Some(floor), None).0;
                            let keep = |rows: &[(u32, f32, f32)]| {
                                rows.iter()
                                    .copied()
                                    .filter(|r| upper(r) >= floor)
                                    .collect::<Vec<_>>()
                            };
                            assert_eq!(keep(&got), keep(&all));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn invalid_data_and_uncertain_scores_fail_open() {
        let mut scales = [0.01f32; WIDTH];
        let codes = [1i8; WIDTH * 32];
        let block = Block::measure_i8(&codes, 32, &scales);
        let cutoff = Cutoff {
            floor: 0.1,
            norm: 1.001,
        };
        assert!(block.below(cutoff, 0.0, 0.0));
        assert!(!block.below(cutoff, 0.0, 10.0));
        assert!(!block.below(cutoff, 0.0, f32::NAN));
        for invalid in [f32::NAN, f32::INFINITY, -0.1, 1.01] {
            scales[WIDTH - 1] = invalid;
            assert!(!Block::measure_i8(&codes, 32, &scales).radius.is_finite());
        }
        let mut floats = [0.0; WIDTH * 32];
        floats[WIDTH * 32 - 1] = f32::NAN;
        assert!(!Block::measure_f32(&floats, 32).radius.is_finite());
        assert_eq!(
            scan(
                &posting(32, vec![0.0; 32 * (WIDTH + 3)], false),
                &query(32),
                Some(0.8),
                None
            )
            .1
            .block_checks,
            0
        );
    }

    // Alternating, in-process A/B of the warmed row scan, including the
    // existing integer screen. Exclude one-time block construction.
    #[test]
    #[ignore = "release-only synthetic scan benchmark"]
    fn benchmark_warm_blocks() {
        use std::{hint::black_box, time::Instant};
        let dim = 1536;
        let mut q = query(dim);
        let mut rng = DeterministicRng::new(42);
        q.unit
            .to_mut()
            .iter_mut()
            .for_each(|v| *v = rng.next_f32_range(-1.0, 1.0));
        normalize_in_place(q.unit.to_mut());
        q.i8_error_per_scale = i8_error_per_scale(&q.unit);
        let mut unrelated: Vec<_> = (0..dim).map(|_| rng.next_f32_range(-1.0, 1.0)).collect();
        normalize_in_place(&mut unrelated);
        let mut prefix = CandidateSink::with_running_top_k(60, false);
        for id in 0..1024 {
            prefix.push(id, if id < 60 { 0.81 } else { 0.0 }, 0.01);
        }
        let screen = i8_screen::Screen::from_prefix(&q.unit, 0.8, &prefix).unwrap();
        for kind in ["clustered", "mixed", "overlap"] {
            let mut vectors = vec![0.0; dim * 16384];
            let mut rng = DeterministicRng::new(43);
            for (i, v) in vectors.chunks_exact_mut(dim).enumerate() {
                v.iter_mut()
                    .for_each(|x| *x = rng.next_f32_range(-0.002, 0.002));
                let win = match kind {
                    "clustered" => (i / WIDTH).is_multiple_of(16),
                    "mixed" => i % WIDTH == 3,
                    _ => true,
                };
                let center = if win { &*q.unit } else { &unrelated };
                v.iter_mut().zip(center).for_each(|(x, &c)| *x += c);
                normalize_in_place(v);
            }
            let lists: Vec<_> = vectors
                .chunks_exact(128 * dim)
                .map(|list| posting(dim, list.to_vec(), true))
                .collect();
            drop(vectors);
            let run = |floor| {
                let mut rows = Vec::new();
                let mut stats = KnnScanStats::default();
                for p in &lists {
                    let (got, local) = scan(p, &q, floor, Some(&screen));
                    rows.push(got);
                    stats.add(&local);
                }
                (rows, stats)
            };
            let baseline = run(None);
            let build = Instant::now();
            let pruned = run(Some(0.8));
            let build_us = build.elapsed().as_micros();
            assert_eq!(baseline.0, pruned.0);
            let mut samples = [Vec::new(), Vec::new()];
            for i in 0..23 {
                for arm in [i % 2, 1 - i % 2] {
                    let start = Instant::now();
                    let _result = black_box(run((arm == 1).then_some(0.8)));
                    if i >= 2 {
                        samples[arm].push(start.elapsed().as_micros());
                    }
                }
            }
            let [off, on] = samples.map(|mut t| {
                t.sort_unstable();
                t[t.len() / 2]
            });
            eprintln!("{kind} baseline_us={off} pruned_us={on} build_scan_us={build_us} checks={} skipped={} before_i8_rejects={} after_i8_rejects={}", pruned.1.block_checks, pruned.1.block_skips, baseline.1.i8_dot_skips, pruned.1.i8_dot_skips);
        }
    }
}
