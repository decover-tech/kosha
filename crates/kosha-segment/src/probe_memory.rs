//! Transient storage for one vector probe. The owning cache and its
//! admission policy are unchanged, including the pin on each cached hit.
use super::{select_lower, HashMap, KnnCandidate, ProbedCandidates, SharedVectorPosting};

/// Broad probes look up each pin at least twice (admission and scoring).
/// A dense table avoids hashing those ordinals. Allocate only on the first
/// hit, and keep sparse plans proportional to the number of pins.
pub(super) enum Pins {
    Sparse(HashMap<usize, SharedVectorPosting>),
    Dense {
        width: usize,
        slots: Vec<Option<SharedVectorPosting>>,
        hits: usize,
    },
}

impl Default for Pins {
    fn default() -> Self {
        Self::Sparse(HashMap::new())
    }
}

impl Pins {
    pub(super) fn new(width: usize, requested: usize) -> Self {
        // At most 512 KiB per active scan on 64-bit platforms. Avoid
        // paying for the full column on small refills into a large index.
        if width <= 65_536 && requested >= 16 && requested >= width.div_ceil(8) {
            Self::Dense {
                width,
                slots: Vec::new(),
                hits: 0,
            }
        } else {
            Self::default()
        }
    }

    pub(super) fn insert(&mut self, i: usize, hit: SharedVectorPosting) {
        match self {
            Self::Sparse(entries) => {
                entries.insert(i, hit);
            }
            Self::Dense { width, slots, hits } => {
                if slots.is_empty() {
                    slots.resize(*width, None);
                }
                // missing_vector_postings already checked this range.
                if slots[i].replace(hit).is_none() {
                    *hits += 1;
                }
            }
        }
    }

    pub(super) fn get(&self, i: usize) -> Option<&SharedVectorPosting> {
        match self {
            Self::Sparse(entries) => entries.get(&i),
            Self::Dense { slots, .. } => slots.get(i)?.as_ref(),
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Sparse(entries) => entries.len(),
            Self::Dense { hits, .. } => *hits,
        }
    }
}

impl ProbedCandidates {
    /// Keep only the lower bounds as selection scratch. Materializing all
    /// estimates first would retain a full-probe allocation in the global
    /// merge even when the vast majority of candidates were discarded.
    pub(super) fn shortlist(&self, k: usize) -> Vec<KnnCandidate> {
        let rows = self
            .scored
            .iter()
            .zip(self.errors.iter().copied().chain(std::iter::repeat(0.0)))
            .map(|(&(doc_seq, estimate), error)| KnnCandidate {
                doc_seq,
                estimate,
                error: f64::from(error),
            });
        let floor = if k > 0 && self.scored.len() >= k {
            select_lower(rows.clone().map(|c| c.lower()).collect(), k)
        } else {
            None
        };
        let mut kept: Vec<_> = rows
            .filter(|c| floor.is_none_or(|t| c.upper() >= t))
            .collect();
        kept.sort_by(|a, b| {
            b.estimate
                .partial_cmp(&a.estimate)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        kept
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{kth_lower_bound, CachedVector, VectorPosting};
    use std::sync::Arc;

    #[test]
    fn dense_and_sparse_pins_retain_only_distinct_hits() {
        let entry = Arc::new(CachedVector(
            VectorPosting::F32 {
                ids: vec![1],
                vectors: vec![1.],
                dim: 1,
                envelope: Default::default(),
            },
            None,
        ));
        for requested in [1, 16, 128] {
            let mut pins = Pins::new(128, requested);
            assert_eq!(matches!(pins, Pins::Dense { .. }), requested >= 16);
            assert!(pins.get(127).is_none());
            for i in [127, 0, 42, 42] {
                pins.insert(i, entry.clone());
            }
            assert_eq!(pins.len(), 3);
            assert_eq!(Arc::strong_count(&entry), 4);
            assert!(Arc::ptr_eq(pins.get(127).unwrap(), &entry));
            assert!(pins.get(74).is_none());
        }
        assert!(matches!(Pins::new(1_000_000, 500_000), Pins::Sparse(_)));
        assert_eq!(Arc::strong_count(&entry), 1);
    }

    #[test]
    fn shortlist_matches_materialized_cut_including_ties_and_refills() {
        for n in [0usize, 1, 7, 1000, 20_000] {
            let probe = ProbedCandidates {
                scored: (0..n)
                    .map(|i| (i as u32, ((i * 37) % 101) as f64 / 64. - 1.))
                    .collect(),
                errors: (0..n).map(|i| (i % 5) as f32 / 128.).collect(),
                postings: 1,
            };
            for k in [0, 1, 7, 60, n, n + 1] {
                let mut expected: Vec<_> = probe
                    .scored
                    .iter()
                    .zip(&probe.errors)
                    .map(|(&(doc_seq, estimate), &error)| KnnCandidate {
                        doc_seq,
                        estimate,
                        error: error as f64,
                    })
                    .collect();
                if let Some(floor) = kth_lower_bound(&expected, k) {
                    expected.retain(|c| c.upper() >= floor);
                }
                expected.sort_by(|a, b| b.estimate.partial_cmp(&a.estimate).unwrap());
                assert_eq!(probe.shortlist(k), expected);
            }
        }
    }
}
