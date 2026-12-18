//! Share document-side cosine work across exact searches in one msearch.
//! Only raw norms are shared. Every sibling visits its own admitted runs,
//! computes its own dots and performs its own top-k reduction.
use super::*;
use std::sync::Weak;

const MAX_ROWS: usize = 65_536;
const MAX_SELECTIONS: usize = 1024;

type Norms = Arc<[OnceLock<f32>]>;

struct Selection {
    // Keep the address unique without pinning sidecar data.
    _reader: Weak<DocVectors>,
    entries: Box<[usize]>,
    norms: Norms,
}

#[derive(Default)]
struct State {
    by_reader: HashMap<usize, Selection>,
    rows: usize,
}

/// Bounded scratch scoped to one multi-search. A single selection per reader
/// keeps disjoint filters cheap and prevents unbounded copies of entry lists.
#[derive(Default)]
pub struct BatchNorms {
    state: Mutex<State>,
    hits: AtomicU64,
}

impl BatchNorms {
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    fn selection(&self, dv: &Arc<DocVectors>, entries: &[usize]) -> Option<Norms> {
        if entries.is_empty() || entries.len() > MAX_ROWS {
            return None;
        }
        let key = Arc::as_ptr(dv) as usize;
        let mut state = self.state.lock().unwrap();
        if let Some(existing) = state.by_reader.get(&key) {
            return (existing.entries.as_ref() == entries).then(|| Arc::clone(&existing.norms));
        }
        if state.rows + entries.len() > MAX_ROWS || state.by_reader.len() >= MAX_SELECTIONS {
            return None;
        }
        let norms: Norms = (0..entries.len()).map(|_| OnceLock::new()).collect();
        state.rows += entries.len();
        state.by_reader.insert(
            key,
            Selection {
                _reader: Arc::downgrade(dv),
                entries: entries.into(),
                norms: Arc::clone(&norms),
            },
        );
        Some(norms)
    }
}

impl ExactVectorPlan {
    /// Windows may split differently in each sibling. Position norms by
    /// selected sidecar entry, independently of missing ranges or run gaps.
    pub fn score_in_batch(
        &self,
        indices: std::ops::Range<usize>,
        query: &[f32],
        k: usize,
        batch: Option<&BatchNorms>,
    ) -> Result<ExactKnnResult, KoshaError> {
        let Some(batch) = batch.filter(|_| self.metric == DistanceMetric::Cosine) else {
            return self.score(indices, query, k);
        };
        let Some(norms) = batch.selection(&self.dv, &self.runs.wanted) else {
            return self.score(indices, query, k);
        };
        let runs = self.window(indices);
        let mut pos = self.runs.runs.get(runs.start).map_or(norms.len(), |r| r.0);
        let unit = unit_query_vector(query);
        let mut hits = 0;
        let mut scored = Vec::new();
        let spans = span_cache::SpanIndex::load(&self.dv.segment_dir, DOC_VECTORS_FILE);
        self.dv
            .visit_cached_runs(&spans, &self.runs, runs, |seq, v| {
                let cell = &norms[pos];
                pos += 1;
                if v.len() != query.len() {
                    return;
                }
                let score = match unit.as_deref() {
                    None => 0.0,
                    Some(q) => match cell.get() {
                        Some(&norm) => {
                            hits += 1;
                            cosine_from_dot(kosha_vector_spfresh::dot(q, v), norm)
                        }
                        None => {
                            let (dot, norm) = dot_and_norm(q, v);
                            // A concurrent miss does its own work without waiting.
                            let _ = cell.set(norm);
                            cosine_from_dot(dot, norm)
                        }
                    },
                };
                scored.push((seq, score));
            })?;
        batch.hits.fetch_add(hits, Ordering::Relaxed);
        Ok(ExactKnnResult {
            vectors_scored: scored.len(),
            hits: top_k_by_score_then_id(scored, k),
            postings_hydrated: 0,
            source: ExactKnnSource::Sidecar,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_norms_preserve_independent_windows_dimensions_and_top_k() {
        let root = tempfile::tempdir().unwrap();
        let mut data = vec![];
        let mut entries = vec![];
        let mut offsets = vec![];
        let mut ranges = vec![];
        for (i, dim) in [17, 9, 17, 17, 17, 17].into_iter().enumerate() {
            offsets.push(data.len() as u64);
            entries.push((i as u32, 0, dim));
            for j in 0..dim {
                let v = if i == 2 {
                    0.0
                } else {
                    ((i % 4) as f32 + j as f32 * 0.71).cos()
                };
                data.extend_from_slice(&v.to_le_bytes());
            }
            ranges.push((offsets[i], data.len() as u64));
        }
        fs::write(root.path().join(DOC_VECTORS_FILE), &data).unwrap();
        let dv = Arc::new(DocVectors {
            segment_dir: root.path().into(),
            fields: vec!["v".into()],
            entries,
            offsets,
            file_len: data.len() as u64,
        });
        let mut plan = ExactVectorPlan {
            dv: dv.clone(),
            runs: VectorRuns {
                wanted: (0..6).collect(),
                runs: (0..6).map(|i| (i, i + 1)).collect(),
                ranges: ranges.clone(),
            },
            metric: DistanceMetric::Cosine,
            reads: ranges,
        };
        let batch = BatchNorms::default();
        let check = |p: &ExactVectorPlan, window: std::ops::Range<usize>, q: &[f32], k| {
            let ordinary = p.score(window.clone(), q, k).unwrap();
            let shared = p.score_in_batch(window, q, k, Some(&batch)).unwrap();
            assert_eq!(ordinary.vectors_scored, shared.vectors_scored);
            assert_eq!(ordinary.hits, shared.hits);
        };
        check(&plan, 0..3, &[1.0; 17], 2);
        check(&plan, 3..6, &[1.0; 17], 2);
        assert_eq!(batch.hits(), 0);
        plan.reads.clear();
        check(&plan, 0..0, &[0.0; 17], 4);
        check(&plan, 0..0, &[1.0; 9], 1);
        assert_eq!(batch.hits(), 0);
        let q = (0..17).map(|j| (j as f32).sin()).collect::<Vec<_>>();
        check(&plan, 0..0, &q, 6);
        assert_eq!(batch.hits(), 5);
        plan.runs = dv.field_vector_runs("v", &[1, 2, 4]);
        check(&plan, 0..0, &q, 2);
        plan.metric = DistanceMetric::DotProduct;
        check(&plan, 0..0, &q, 2);
        assert_eq!(batch.hits(), 5);
    }
}
