//! A flat index of just the vector-bearing rows in a sparse, immutable
//! segment. Document ordinals remain segment-local. Never store a live
//! mask here: filters and deletes belong to the calling search.
use super::*;

/// Packed vector rows in original posting order. Small columns have no
/// reason to chase a cache key and a file range for each individual list.
pub struct CompactVectors {
    ids: Box<[u32]>,
    values: Box<[f32]>,
    ends: Box<[usize]>,
    dim: usize,
    unit_norm: bool,
    metric: DistanceMetric,
}

impl CompactVectors {
    /// Restrict this fast path to complete probes. A single list in a
    /// filtered segment is also complete when it is reached via refill.
    pub fn covers(&self, budget: KnnProbeBudget<'_>, filtered: bool) -> bool {
        if knn_bound_stop_alpha().is_some() {
            return false;
        }
        match budget {
            KnnProbeBudget::Planned { ranking, refill } => {
                ranking.postings() == self.ends.len()
                    && (ranking.budgeted().len() == self.ends.len()
                        || (self.ends.len() == 1 && filtered && refill == KnnRefill::Always))
            }
            KnnProbeBudget::Within { refill, .. } => {
                self.ends.len() == 1 && filtered && refill == KnnRefill::Always
            }
            // Nprobe normalizes the query using its own probe path.
            KnnProbeBudget::Nprobe(_) => false,
        }
    }

    /// Keep the usual posting order, score precision and first-seen tie break.
    pub fn candidates(
        &self,
        query: &[f32],
        k: usize,
        budget: KnnProbeBudget<'_>,
        accept: Option<KnnAccept<'_>>,
    ) -> Option<KnnCandidates> {
        if query.len() != self.dim || k == 0 || !self.covers(budget, accept.is_some()) {
            return None;
        }
        let unit = self.unit_norm.then(|| {
            let mut v = query.to_vec();
            kosha_vector_spfresh::normalize_in_place(&mut v);
            v
        });
        let lanes = DotLanes::from_env();
        let mut sink = CandidateSink::with_running_top_k(k, true);
        let order = match budget {
            KnnProbeBudget::Planned { ranking, .. } if !ranking.budgeted().is_empty() => {
                ranking.budgeted()
            }
            _ => &[0][..],
        };
        for &index in order {
            let index = index as usize;
            let start = if index == 0 {
                0
            } else {
                *self.ends.get(index - 1)?
            };
            let end = *self.ends.get(index)?;
            for_each_f32_similarity(
                &self.ids[start..end],
                &self.values[start * self.dim..end * self.dim],
                self.dim,
                accept,
                |v| SegmentReader::f32_similarity(self.metric, lanes, unit.as_deref(), query, v),
                |id, sim, err| sink.push(id, sim, err),
            );
        }
        let (scored, _) = sink.finish();
        Some(KnnCandidates {
            postings: order.len(),
            exact: true,
            candidates: top_k_by_score(scored, k)
                .into_iter()
                .map(|(doc_seq, estimate)| KnnCandidate {
                    doc_seq,
                    estimate,
                    error: 0.0,
                })
                .collect(),
        })
    }

    /// Resident size including inline metadata.
    pub fn bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + std::mem::size_of_val(&*self.ids)
            + std::mem::size_of_val(&*self.values)
            + std::mem::size_of_val(&*self.ends)
    }
}

impl SegmentReader {
    /// Build only from already local posting bytes, including in-flight request
    /// holds. A miss simply falls through to normal bounded hydration.
    pub fn compact_vectors(&self, field: &str, max_bytes: usize) -> Option<CompactVectors> {
        let index = self.vector_field(field).ok()??;
        let vi = index.lazy.as_ref()?;
        let count = self.vector_field_count(field)? as usize;
        if index.degraded
            || vi.quantized
            || vi.dim == 0
            || count == 0
            || vi.ranges.is_empty()
            || vi.ranges.len() > VECTOR_PREFETCH_CHUNK
            || count.saturating_mul(100) > self.doc_count() as usize
        {
            return None;
        }
        let width = vector_entry_size(vi.dim as u32, vi.version);
        let bytes = count
            .checked_mul(vi.dim.checked_add(1)?)?
            .checked_mul(4)?
            .checked_add(
                std::mem::size_of::<CompactVectors>()
                    + vi.ranges.len() * std::mem::size_of::<usize>(),
            )?;
        if bytes > max_bytes {
            return None;
        }
        let mut ids = Vec::with_capacity(count);
        let mut values = Vec::with_capacity(count * vi.dim);
        let mut ends = Vec::with_capacity(vi.ranges.len());
        let mut spans = None;
        for &(offset, length) in &vi.ranges {
            let len = length as usize;
            if !len.is_multiple_of(width) || len / width > count - ids.len() {
                return None;
            }
            let raw = span_cache::read_local_range_reusing(
                &self.segment_dir,
                &vi.idx_file,
                offset.checked_add(length as u64)?,
                offset,
                length as u64,
                &mut spans,
            )?;
            if raw.len() != len {
                return None;
            }
            let VectorPosting::F32 {
                ids: rows, vectors, ..
            } = decode_posting_entries(&raw, vi.dim as u32, vi.version)
            else {
                return None;
            };
            if rows.iter().any(|&seq| seq >= self.doc_count()) {
                return None;
            }
            ids.extend(rows);
            values.extend(vectors);
            ends.push(ids.len());
        }
        if ids.len() != count || values.len() != count * vi.dim {
            return None;
        }
        Some(CompactVectors {
            ids: ids.into_boxed_slice(),
            values: values.into_boxed_slice(),
            ends: ends.into_boxed_slice(),
            dim: vi.dim,
            unit_norm: vi.unit_norm,
            metric: vi.metric,
        })
    }
}
