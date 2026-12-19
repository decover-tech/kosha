//! Per-search query state shared across the columns in a centroid plan.
use super::{KnnCentroidScoreBounds, SegmentReader};
use std::sync::OnceLock;

/// The same query can rank hundreds of immutable columns in parallel.
/// Only unit-norm columns use the normalized copy. Lazily derive the i16
/// codes and rounding allowance once, leaving raw metrics untouched.
pub struct CentroidQuery<'q> {
    raw: &'q [f32],
    unit: OnceLock<Vec<f32>>,
    codes: OnceLock<Option<QueryCodes>>,
}

pub(super) struct QueryCodes {
    pub(super) codes: Vec<i16>,
    pub(super) scale: f32,
    pub(super) l1: f32,
    pub(super) l2: f32,
    pub(super) error: f32,
}

impl QueryCodes {
    fn new(unit: &[f32]) -> Option<Self> {
        if unit.iter().any(|x| !x.is_finite()) {
            return None;
        }
        // The query's norms, rounded up. A unit query's L2 norm is 1 to
        // within rounding; it is measured rather than assumed (a zero
        // query stays zero).
        let (l1, l2sq) = unit.iter().fold((0f64, 0f64), |(l1, l2sq), &x| {
            let x = f64::from(x);
            (l1 + x.abs(), l2sq + x * x)
        });
        let up = |x: f64| (x * (1.0 + 1e-5)) as f32;
        let (l1, l2) = (up(l1), up(l2sq.sqrt()));
        // The query's codes, and what quantizing it can cost against any
        // row: `||r_q||_2 * max ||c^||_2`, plus three f32 roundings of an
        // estimate no larger than `||q^||_2 * max ||c^||_2`.
        let (query_codes, query_scale) = kosha_vector_spfresh::quantize_i16(
            unit,
            kosha_vector_spfresh::max_i16_query_code(unit.len()),
        );
        let query_residual = unit
            .iter()
            .zip(&query_codes)
            .map(|(&x, &k)| {
                let r = f64::from(x) - f64::from(query_scale) * f64::from(k);
                r * r
            })
            .sum::<f64>()
            .sqrt();

        let error =
            up(query_residual + 4.0 * f64::from(f32::EPSILON) * (l2sq.sqrt() + query_residual));
        Some(Self {
            codes: query_codes,
            scale: query_scale,
            l1,
            l2,
            error,
        })
    }
}

impl<'q> CentroidQuery<'q> {
    pub fn new(raw: &'q [f32]) -> Self {
        Self {
            raw,
            unit: OnceLock::new(),
            codes: OnceLock::new(),
        }
    }

    pub fn raw(&self) -> &'q [f32] {
        self.raw
    }

    pub(super) fn unit(&self) -> &[f32] {
        self.unit.get_or_init(|| {
            let mut q = self.raw.to_vec();
            kosha_vector_spfresh::normalize_in_place(&mut q);
            q
        })
    }

    pub(super) fn codes(&self) -> Option<&QueryCodes> {
        self.codes
            .get_or_init(|| QueryCodes::new(self.unit()))
            .as_ref()
    }

    /// Bound every posting in this column using its own rounding metadata.
    pub fn bounds(
        &self,
        reader: &SegmentReader,
        field: &str,
        alpha: f32,
    ) -> Option<KnnCentroidScoreBounds> {
        reader.with_knn_plan_index(field, self.raw.len(), |vi| {
            SegmentReader::prepared_centroid_bounds(vi, self, alpha)
        })
    }

    /// Score every posting when the first stage cannot exclude any.
    pub fn scores(&self, reader: &SegmentReader, field: &str, alpha: f32) -> Option<Vec<f32>> {
        reader.with_knn_plan_index(field, self.raw.len(), |vi| {
            Some(SegmentReader::prepared_centroid_scores(vi, self, alpha))
        })
    }

    /// The segment cap uses the same normalized query as individual scores.
    pub fn score_floor(&self, reader: &SegmentReader, field: &str, alpha: f32) -> Option<f32> {
        reader.with_knn_plan_index(field, self.raw.len(), |vi| {
            let cap = vi.centroid_cap.as_ref()?;
            cap.score_floor(vi.unit_norm.then(|| self.unit())?, alpha)
        })
    }

    /// Exact scores for the unresolved postings, in the original order.
    pub fn scores_for(
        &self,
        reader: &SegmentReader,
        field: &str,
        postings: &[u32],
        alpha: f32,
    ) -> Option<Vec<f32>> {
        reader.with_knn_plan_index(field, self.raw.len(), |vi| {
            if postings.iter().any(|&i| i as usize >= vi.ranges.len()) {
                return None;
            }
            Some(SegmentReader::prepared_centroid_scores_at(
                vi, self, postings, alpha,
            ))
        })
    }
}
