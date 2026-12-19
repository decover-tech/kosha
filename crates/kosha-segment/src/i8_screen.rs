//! Discard i8 cosine candidates that cannot survive the existing global
//! upper-bound filter. Never use the integer estimate to order candidates.
use super::{CandidateSink, DistanceMetric, LazyVectorIndex, KNN_PARALLEL_MIN_POSTINGS};
use kosha_vector_spfresh::{dot_i16_i8, quantize_i16};

const DIMS: std::ops::RangeInclusive<usize> = 256..=4096;

pub(super) fn eligible(vi: &LazyVectorIndex, postings: usize, k: usize) -> bool {
    vi.quantized
        && !vi.rabitq
        && vi.unit_norm
        && vi.metric == DistanceMetric::Cosine
        && DIMS.contains(&vi.dim)
        && k > 0
        // Keep a parallel tail after the shared prefix.
        && postings >= 3 * KNN_PARALLEL_MIN_POSTINGS
}

pub(super) struct Screen {
    codes: Vec<i16>,
    step: f64,
    radius: f64,
    floor: f64,
}

impl Screen {
    pub(super) fn from_prefix(q: &[f32], floor: f64, sink: &CandidateSink) -> Option<Self> {
        // Avoid paying for two dots on most rows when bounds overlap.
        // This sample affects cost only. The actual test below is per row.
        let n = sink.scored.len();
        if n < 64 || sink.errors.len() != n {
            return None;
        }
        let losers = sink
            .scored
            .iter()
            .zip(&sink.errors)
            .filter(|((_, score), err)| score + f64::from(**err) < floor)
            .count();
        if losers < n - n / 4 {
            return None;
        }
        Self::new(q, floor)
    }

    fn new(q: &[f32], floor: f64) -> Option<Self> {
        if !DIMS.contains(&q.len()) || !floor.is_finite() {
            return None;
        }
        // Bound every partial sum even for an unexpected -128 code.
        let max_code = (i32::MAX as usize / (128 * q.len())).min(i16::MAX as usize);
        let (codes, step) = quantize_i16(q, max_code as i16);
        if !step.is_normal() {
            return None;
        }
        let step = f64::from(step);
        let mut l1 = 0.0;
        let mut residual = 0.0;
        for (&x, &code) in q.iter().zip(&codes) {
            let x = f64::from(x);
            l1 += x.abs();
            residual += (x - step * f64::from(code)).abs();
        }
        if !l1.is_finite() || l1 > 128.0 {
            return None;
        }
        // Before scale, query quantization contributes <= 128 * ||q-q'||_1.
        // Bound dot_i8's f32 rounding too, including the scale multiply.
        // Even a serial reduction has gamma_(4096+2) < 0.00025.
        // Leave slack for f64 rounding, and an absolute pad for underflow.
        let radius = 128.0 * (residual + 0.0003 * l1);
        Some(Self {
            codes,
            step,
            radius,
            floor,
        })
    }

    #[inline]
    pub(super) fn reject(&self, entry: &[i8], scale: f32, error: f32) -> bool {
        error.is_finite()
            && error >= 0.0
            && self.upper(entry, scale) + f64::from(error) < self.floor
    }

    /// Upper bound on the computed, clamped estimate. Block centers and
    /// individual rows can then add their own separate error terms.
    #[inline]
    pub(super) fn upper(&self, entry: &[i8], scale: f32) -> f64 {
        if entry.len() != self.codes.len() || !(0.0..=1.0).contains(&scale) {
            return f64::INFINITY;
        }
        let dot = f64::from(dot_i16_i8(&self.codes, entry)) * self.step;
        let upper = (dot + self.radius) * f64::from(scale) + 1e-8;
        upper.clamp(-1.0, 1.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{adaptive_probes, i8_error_per_scale, ProbeQuery, RowPruning, VectorPosting};
    use kosha_vector_spfresh::{dot_i8, normalize_in_place, DeterministicRng};

    #[test]
    fn never_rejects_the_original_upper_bound_including_ties() {
        let mut rng = DeterministicRng::new(948);
        for dim in [256, 257, 511, 1536, 4095, 4096] {
            let mut q = vec![1.0; dim];
            let mut entry = vec![i8::MIN; dim];
            for iteration in 0..64 {
                if iteration > 0 {
                    q.iter_mut()
                        .for_each(|x| *x = rng.next_f32_range(-1.0, 1.0));
                    entry
                        .iter_mut()
                        .for_each(|x| *x = rng.next_f32_range(-128.0, 128.0) as i8);
                }
                normalize_in_place(&mut q);
                let mut screen = Screen::new(&q, 0.0).unwrap();
                for scale in [0.0, f32::MIN_POSITIVE, 0.0003, 0.003, 1.0] {
                    let error = scale * i8_error_per_scale(&q);
                    let sim = dot_i8(&q, &entry, scale).clamp(-1.0, 1.0);
                    screen.floor = f64::from(sim) + f64::from(error);
                    assert!(!screen.reject(&entry, scale, error), "{dim} {scale}");
                }
            }
        }
    }

    #[test]
    fn exceptional_inputs_and_overlapping_bounds_use_original_scorer() {
        assert!(Screen::new(&[f32::NAN; 256], 0.0).is_none());
        assert!(Screen::new(&[0.0; 256], 0.0).is_none());
        assert!(Screen::new(&[0.01; 4097], 0.0).is_none());
        let q = [0.0625; 256];
        let s = Screen::new(&q, 0.5).unwrap();
        assert!(s.reject(&[-127; 256], 0.001, 0.01));
        assert!(!s.reject(&[-127; 256], 0.001, 1.5));
        assert!(!s.reject(&[-127; 256], -1.0, 0.01));
        assert!(!s.reject(&[-127; 256], 0.001, f32::NAN));
        let mut sink = CandidateSink::with_running_top_k(10, false);
        for i in 0..100 {
            sink.push(i, 0.5, 0.1);
        }
        assert!(Screen::from_prefix(&q, 0.4, &sink).is_none());
    }

    // Interleave exact duplicates with unrelated codes. The suffix includes
    // winners tied with the prefix, rows excluded by the filter, and losers.
    fn fixture(dim: usize, rows: u32) -> (ProbeQuery<'static>, VectorPosting) {
        let mut rng = DeterministicRng::new(41);
        let mut q: Vec<_> = (0..dim).map(|_| rng.next_f32_range(-1.0, 1.0)).collect();
        normalize_in_place(&mut q);
        let mut codes = Vec::with_capacity(rows as usize * dim);
        let mut entry = Vec::new();
        let mut scales = Vec::new();
        let mut v = vec![0.0; dim];
        for i in 0..rows {
            if i % 12 == 0 {
                v.copy_from_slice(&q);
            } else {
                v.iter_mut()
                    .for_each(|x| *x = rng.next_f32_range(-1.0, 1.0));
                normalize_in_place(&mut v);
            }
            scales.push(kosha_vector_spfresh::quantize_i8(&v, &mut entry));
            codes.extend_from_slice(&entry);
        }
        let probe = ProbeQuery {
            metric: DistanceMetric::Cosine,
            query_norm_sq: 1.0,
            i8_error_per_scale: i8_error_per_scale(&q),
            unit: q.into(),
            rabitq: None,
        };
        let posting = VectorPosting::I8 {
            dim,
            ids: (0..rows).collect(),
            codes,
            scales,
            norm_sqs: None,
            envelope: Default::default(),
        };
        (probe, posting)
    }

    fn scan(
        probe: &ProbeQuery<'_>,
        posting: &VectorPosting,
        screen: Option<&Screen>,
    ) -> CandidateSink {
        let mut sink = CandidateSink::with_running_top_k(60, false);
        posting.for_each_similarity(
            Some(&|id| id % 7 != 1),
            |_| unreachable!(),
            probe,
            &[],
            RowPruning {
                screen,
                blocks: None,
                stats: &mut Default::default(),
            },
            |id, score, error| sink.push(id, score, error),
        );
        sink
    }

    #[test]
    fn surviving_ids_scores_errors_and_tie_order_are_identical() {
        let (probe, prefix) = fixture(257, 1024);
        let sink = scan(&probe, &prefix, None);
        let floor = adaptive_probes::floor(&sink).unwrap();
        let screen = Screen::from_prefix(&probe.unit, floor, &sink).unwrap();
        let (_, tail) = fixture(257, 3072);
        let reference = scan(&probe, &tail, None);
        let screened = scan(&probe, &tail, Some(&screen));
        assert!(screened.count < reference.count / 4);
        let keep = |sink: CandidateSink| {
            sink.scored
                .into_iter()
                .zip(sink.errors)
                .filter(|((_, s), e)| s + f64::from(*e) >= floor)
                .map(|((id, s), e)| (id, s.to_bits(), e.to_bits()))
                .collect::<Vec<_>>()
        };
        let expected = keep(reference);
        assert!(expected.len() > 60);
        assert_eq!(keep(screened), expected);
    }

    #[test]
    #[ignore = "release-mode i8 scoring microbenchmark"]
    fn profile_i8_screen() {
        use std::{hint::black_box, time::Instant};
        let (probe, prefix) = fixture(1536, 1024);
        let sink = scan(&probe, &prefix, None);
        let floor = adaptive_probes::floor(&sink).unwrap();
        let screen = Screen::from_prefix(&probe.unit, floor, &sink).unwrap();
        let (_, tail) = fixture(1536, 16_384);
        let mut times = [Vec::new(), Vec::new()];
        for i in 0..17 {
            for j in 0..2 {
                let arm = (i + j) % 2;
                let start = Instant::now();
                let _result = black_box(scan(&probe, &tail, (arm == 1).then_some(&screen)));
                if i >= 2 {
                    times[arm].push(start.elapsed().as_micros());
                }
            }
        }
        for (arm, mut sample) in times.into_iter().enumerate() {
            sample.sort_unstable();
            eprintln!("screen={} median_us={}", arm == 1, sample[sample.len() / 2]);
        }
    }
}
