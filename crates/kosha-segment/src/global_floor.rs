//! One global candidate pass, one floor. Never reuse this state between
//! queries, even when they have the same vector.
use super::{adaptive_probes, probabilistic_i8_bounds, KnnCandidates, LowerBound, VectorPosting};
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Mutex;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum KnnFloorMode {
    #[default]
    Off,
    /// Keep scanning and replay each eligible certificate against the
    /// final pre-rescore bound. For offline work accounting only.
    Oracle,
    /// Skip certified suffix postings using already completed segments.
    Progressive,
}

impl KnnFloorMode {
    pub fn from_env() -> Self {
        match std::env::var("KOSHA_KNN_GLOBAL_FLOOR")
            .as_deref()
            .map(str::trim)
        {
            Ok("oracle") => Self::Oracle,
            Ok("progressive") => Self::Progressive,
            _ => Self::Off,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct KnnFloorStats {
    pub mode: KnnFloorMode,
    /// Number of contributing segment probes when the first floor was ready.
    pub ready_after: usize,
    /// Additional skips beyond the existing segment-local certificate.
    /// Hypothetical in oracle mode, realized in progressive mode.
    pub postings: usize,
    /// Oracle only. Count each passing row once, including rows rejected
    /// by the integer screen. Bytes are logical vector inputs, not DRAM I/O.
    pub oracle_rows: usize,
    pub oracle_bytes: u64,
}

#[derive(Default)]
struct Published {
    best: BinaryHeap<LowerBound>,
    segments: usize,
    ready_after: usize,
}

pub struct KnnGlobalFloor {
    k: usize,
    published: Mutex<Published>,
    // A stale snapshot can only miss a skip. No other data is read through it.
    score: AtomicU64,
    skipped: AtomicUsize,
    oracle: Option<Mutex<Vec<Sample>>>,
}

// Retain no payloads or IDs. Only locally unpruned, certified warm
// postings enter the oracle. Replay exactly the production comparison.
pub(super) struct Sample {
    center: f32,
    radius: f32,
    margin: f64,
    row_bytes: usize,
    pub(super) rows: usize,
}

impl KnnGlobalFloor {
    pub fn new(mode: KnnFloorMode, k: usize) -> Option<Self> {
        if mode == KnnFloorMode::Off || k == 0 || probabilistic_i8_bounds() {
            return None;
        }
        Some(Self {
            k,
            published: Mutex::default(),
            score: AtomicU64::new(f64::NEG_INFINITY.to_bits()),
            skipped: AtomicUsize::new(0),
            oracle: (mode == KnnFloorMode::Oracle).then(Mutex::default),
        })
    }

    pub(super) fn depth(&self) -> usize {
        self.k
    }

    // Publish each successful segment exactly once, after filtering and
    // refill. Publishing speculative prefix hits could poison other probes
    // if a subsequent read in this segment failed.
    pub(super) fn publish(&self, found: &KnnCandidates) {
        let mut state = self.published.lock().unwrap_or_else(|e| e.into_inner());
        state.segments += 1;
        for candidate in &found.candidates {
            let lower = candidate.lower();
            if !lower.is_finite() || candidate.error < 0.0 {
                continue;
            }
            if state.best.len() < self.k {
                state.best.push(LowerBound(lower));
            } else if let Some(mut worst) = state.best.peek_mut() {
                if lower > worst.0 {
                    *worst = LowerBound(lower);
                }
            }
        }
        if state.best.len() == self.k {
            if state.ready_after == 0 {
                state.ready_after = state.segments;
            }
            self.score
                .store(state.best.peek().unwrap().0.to_bits(), Relaxed);
        }
    }

    pub(super) fn skip(
        &self,
        posting: &VectorPosting,
        centroid: &[f32],
        radius: f32,
        center: f32,
        error: f32,
    ) -> bool {
        if self.oracle.is_some() {
            return false;
        }
        let floor = f64::from_bits(self.score.load(Relaxed));
        if adaptive_probes::below_floor(posting, centroid, radius, center, error, floor) {
            self.skipped.fetch_add(1, Relaxed);
            return true;
        }
        false
    }

    pub(super) fn sample(
        &self,
        posting: &VectorPosting,
        centroid: &[f32],
        radius: f32,
        center: f32,
        error: f32,
    ) -> Option<Sample> {
        self.oracle.as_ref()?;
        let width = match posting {
            VectorPosting::F32 { .. } => 4,
            VectorPosting::I8 { .. } => 1,
            _ => return None,
        };
        Some(Sample {
            center,
            radius,
            margin: adaptive_probes::margin(posting, centroid, error)?,
            row_bytes: width * centroid.len(),
            rows: 0,
        })
    }

    pub(super) fn record(&self, sample: Sample) {
        if let Some(samples) = &self.oracle {
            samples
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(sample);
        }
    }

    /// Called after joining the workers, before any exact seed wave.
    pub fn stats(&self, final_floor: Option<f64>) -> KnnFloorStats {
        let mut stats = KnnFloorStats {
            mode: KnnFloorMode::Progressive,
            ready_after: self
                .published
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .ready_after,
            postings: self.skipped.load(Relaxed),
            ..Default::default()
        };
        if let Some(samples) = &self.oracle {
            stats.mode = KnnFloorMode::Oracle;
            if let Some(floor) = final_floor {
                for s in samples.lock().unwrap_or_else(|e| e.into_inner()).iter() {
                    let gap = floor - f64::from(s.center);
                    if adaptive_probes::can_check(gap, s.radius) && gap > s.margin {
                        stats.postings += 1;
                        stats.oracle_rows += s.rows;
                        stats.oracle_bytes += s.rows as u64 * s.row_bytes as u64;
                    }
                }
            }
        }
        stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{global_lower_bound, KnnCandidate};

    #[test]
    fn floor_matches_batch_selection_after_every_complete_segment() {
        assert!(KnnGlobalFloor::new(KnnFloorMode::Off, 5).is_none());
        assert!(KnnGlobalFloor::new(KnnFloorMode::Progressive, 0).is_none());
        let shared = KnnGlobalFloor::new(KnnFloorMode::Progressive, 5).unwrap();
        let mut segments = Vec::new();
        for n in 0..30 {
            let candidates = (0..3)
                .map(|doc_seq| KnnCandidate {
                    doc_seq,
                    estimate: f64::from((n * 7 + doc_seq) % 13) / 13.0,
                    error: f64::from(n % 5) / 32.0,
                })
                .collect();
            let segment = KnnCandidates {
                candidates,
                ..Default::default()
            };
            shared.publish(&segment);
            segments.push(segment);
            let expected = global_lower_bound(segments.iter(), 5)
                .1
                .unwrap_or(f64::NEG_INFINITY);
            assert_eq!(f64::from_bits(shared.score.load(Relaxed)), expected);
        }
        assert_eq!(shared.stats(None).ready_after, 2);
    }

    #[test]
    fn oracle_respects_radius_gate_ties_and_missing_threshold() {
        let oracle = KnnGlobalFloor::new(KnnFloorMode::Oracle, 1).unwrap();
        for (center, radius) in [(0., 0.), (0.25, 0.), (0., 0.25)] {
            oracle.record(Sample {
                center,
                radius,
                margin: 0.25,
                rows: 2,
                row_bytes: 128,
            });
        }
        assert_eq!(oracle.stats(None).postings, 0);
        assert_eq!(oracle.stats(Some(f64::NAN)).postings, 0);
        let stats = oracle.stats(Some(0.5));
        assert_eq!(
            (stats.postings, stats.oracle_rows, stats.oracle_bytes),
            (1, 2, 256)
        );
    }
}
