//! Reader-local partitions of the compact index for sparse vector fields.
//! A partition lives exactly as long as its immutable reader. Only the
//! manifest's current readers are consulted, even during compaction.
use super::*;
use kosha_segment::{CompactVectors, KnnProbeBudget};

const PARTITION_LIMIT: usize = 1 << 20;
pub(super) fn limit(max_live: u64) -> u64 {
    std::env::var("KOSHA_COMPACT_VECTOR_INDEX_BYTES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(512 << 20)
        .min(max_live / 8)
}

#[derive(Default)]
pub(super) struct Index {
    // The immutable partition is never removed independently of the reader.
    // This lets the batched prefetch path safely skip indexed ranges.
    partitions: Mutex<HashMap<String, Arc<CompactVectors>>>,
}

impl Index {
    pub(super) fn release(&self, ledger: &MemoryLedger) {
        let bytes: u64 = self
            .partitions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(|v| v.bytes() as u64)
            .sum();
        ledger.compact_bytes.fetch_sub(bytes, Ordering::Relaxed);
    }

    pub(super) fn get(&self, field: &str) -> Option<Arc<CompactVectors>> {
        self.partitions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(field)
            .cloned()
    }

    pub(super) fn for_probe(
        &self,
        reader: &TrackedSegment,
        field: &str,
        budget: KnnProbeBudget<'_>,
        filtered: bool,
        stats: &OpenStatsCollector,
    ) -> Option<Arc<CompactVectors>> {
        let ledger = &reader.ledger;
        if ledger.compact_limit == 0
            || kosha_segment::knn_bound_stop_alpha().is_some()
            || !filtered
            || reader.vector_field_count(field)?.saturating_mul(100) > reader.doc_count()
        {
            return None;
        }
        let eligible = match budget {
            KnnProbeBudget::Planned { ranking, refill } => {
                ranking.budgeted().len() == ranking.postings()
                    || (ranking.postings() == 1 && refill == kosha_segment::KnnRefill::Always)
            }
            KnnProbeBudget::Within { refill, .. } => {
                refill == kosha_segment::KnnRefill::Always
                    && reader.knn_centroid_count(field, reader.vector_field(field).ok()??.dim()?)
                        == Some(1)
            }
            KnnProbeBudget::Nprobe(_) => false,
        };
        if !eligible {
            return None;
        }
        if let Some(index) = self.get(field) {
            return Some(index);
        }
        let available = ledger
            .compact_limit
            .saturating_sub(ledger.compact_bytes.load(Ordering::Relaxed));
        if available == 0 {
            return None;
        }
        // No index lock during file access or decoding. A racing build
        // publishes at most once and charges exactly one partition.
        let index = reader.compact_vectors(field, PARTITION_LIMIT.min(available as usize))?;
        if !index.covers(budget, filtered) {
            return None;
        }
        let mut slots = self.partitions.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(winner) = slots.get(field) {
            return Some(Arc::clone(winner));
        }
        let size = index.bytes() as u64;
        // Optional growth must leave room for every admitted search,
        // including bytes reserved but not yet brought into memory.
        let mut state = ledger.state.lock().unwrap();
        if state.live.checked_add(state.reserved)?.checked_add(size)? > ledger.max_live_bytes {
            return None;
        }
        ledger
            .compact_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_add(size).filter(|&b| b <= ledger.compact_limit)
            })
            .ok()?;
        state.live += size;
        state.tenant(&reader.tenant, |t| t.live += size);
        reader.bytes.fetch_add(size, Ordering::AcqRel);
        drop(state);
        stats.compact_builds.fetch_add(1, Ordering::Relaxed);
        let index = Arc::new(index);
        slots.insert(field.to_owned(), Arc::clone(&index));
        Some(index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_core::{Bm25Params, DocumentId, Field, SegmentId, VectorQuantization};
    use kosha_segment::{SegmentWriter, VectorQuantizationConfig};

    fn fixture(
        count: usize,
        format: VectorQuantization,
    ) -> (tempfile::TempDir, NamespaceId, Manifest, SearchQuery) {
        let root = tempfile::tempdir().unwrap();
        let ns = NamespaceId("sparse".into());
        let mut manifest = Manifest {
            version: 1,
            ..Default::default()
        };
        for i in 0..2 {
            let id = SegmentId(format!("s{i}"));
            let mut w = SegmentWriter::new(id.clone(), root.path().join(&ns.0).join(&id.0))
                .with_vector_quantization(VectorQuantizationConfig::all(format));
            for j in 0..1000 {
                let mut fields = vec![Field::keyword("scope", if j % 2 == 0 { "a" } else { "b" })];
                if j < count {
                    fields.push(Field::vector("emb", vec![1.0, (j + i) as f32, 1.0, 0.0]));
                }
                w.add_document(DocumentId(format!("s{i}-{j}")), fields);
            }
            w.finalize(Bm25Params::default()).unwrap();
            manifest.segments.push(ManifestEntry {
                segment_id: id,
                doc_count: 1000,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
                key_bounds: None,
                arrival: None,
                level: None,
                row_ids: None,
            });
        }
        let q = serde_json::from_value(serde_json::json!({
            "query_text":"", "max_results":4, "knn":{"field":"emb","k":4,"num_candidates":20,
            "vector":[1.0,0.0,1.0,0.0],"filter":{"term":{"scope":"a"}}}
        }))
        .unwrap();
        (root, ns, manifest, q)
    }

    fn engine(root: &tempfile::TempDir, limit: u64) -> Searcher {
        let mut s = Searcher::new(root.path().into())
            .with_knn_filtered_global_rescore(true)
            .with_knn_exact_policy(0, 0.0)
            .with_knn_adaptive_exact_max_bytes(0);
        Arc::get_mut(&mut s.ledger).unwrap().compact_limit = limit;
        s
    }

    #[test]
    fn compact_index_is_incremental_and_respects_scope_tombstones_and_ties() {
        for format in [VectorQuantization::F32, VectorQuantization::F16] {
            let (root, ns, mut m, mut q) = fixture(6, format);
            let fast = engine(&root, 1 << 20);
            let slow = engine(&root, 0);
            let second = m.segments.pop().unwrap();
            let (_, stats) = fast.search_with_stats(&ns, &m, &q, None).unwrap();
            assert_eq!(stats.knn_compact_builds, 1);
            m.segments.push(second);
            m.version += 1;
            let deleted = HashMap::from([(SegmentId("s0".into()), HashSet::from([0]))]);
            for (i, scope) in ["a", "b", "a"].into_iter().enumerate() {
                q.knn.as_mut().unwrap().filter = Some(
                    serde_json::from_value(serde_json::json!({"term":{"scope":scope}})).unwrap(),
                );
                let (actual, stats) = fast.search_with_stats(&ns, &m, &q, Some(&deleted)).unwrap();
                let (expected, base) = slow.search_with_stats(&ns, &m, &q, Some(&deleted)).unwrap();
                assert_eq!(base.knn_compact_scans, 0);
                assert_eq!(stats.knn_compact_scans, 2);
                assert_eq!(stats.knn_compact_builds, usize::from(i == 0));
                assert_eq!(actual.results.len(), 4);
                assert_eq!(
                    serde_json::to_value(actual).unwrap(),
                    serde_json::to_value(expected).unwrap()
                );
            }
            let charged = fast.ledger.compact_bytes.load(Ordering::Relaxed);
            assert!(charged > 0);
            for entry in &m.segments {
                fast.release_segment(&ns.0, &entry.segment_id.0);
            }
            assert_eq!(fast.ledger.compact_bytes.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn compact_index_charges_once_across_concurrent_searches_and_respects_reservations() {
        let (root, ns, manifest, q) = fixture(6, VectorQuantization::F32);
        let engine = engine(&root, 1 << 20);
        let mut unfiltered = q.clone();
        unfiltered.knn.as_mut().unwrap().filter = None;
        engine.search(&ns, &manifest, &unfiltered, None).unwrap();
        let reader = engine.cached_segment_reader(&ns.0, "s0").unwrap();
        let stats = OpenStatsCollector::default();
        let probe = || {
            reader.compact.for_probe(
                &reader,
                "emb",
                KnnProbeBudget::Within {
                    max_distance: f32::MAX,
                    max_probes: 1,
                    refill: kosha_segment::KnnRefill::Always,
                },
                true,
                &stats,
            )
        };
        let room = engine.ledger.max_live_bytes - engine.ledger.state.lock().unwrap().live;
        let reservation = engine
            .ledger
            .admit(&ns.0, room, |_, _| unreachable!())
            .unwrap();
        assert!(probe().is_none());
        drop(reservation);
        std::thread::scope(|threads| {
            for _ in 0..8 {
                threads.spawn(|| assert!(probe().is_some()));
            }
        });
        let index = probe().unwrap();
        assert_eq!(stats.compact_builds.load(Ordering::Relaxed), 1);
        assert_eq!(
            engine.ledger.compact_bytes.load(Ordering::Relaxed),
            index.bytes() as u64
        );
    }

    #[test]
    fn compact_index_bypasses_dense_quantized_and_over_budget_columns() {
        for (count, format, limit) in [
            (32, VectorQuantization::F32, 1 << 20),
            (6, VectorQuantization::I8, 1 << 20),
            (6, VectorQuantization::F32, 1),
        ] {
            let (root, ns, m, q) = fixture(count, format);
            let fast = engine(&root, limit);
            let (actual, stats) = fast.search_with_stats(&ns, &m, &q, None).unwrap();
            assert_eq!(actual.results.len(), 4);
            assert_eq!(stats.knn_compact_scans, 0);
            assert_eq!(fast.ledger.compact_bytes.load(Ordering::Relaxed), 0);
        }
    }
}
