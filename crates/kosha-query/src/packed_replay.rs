//! Paired, offline BM25 experiment on a single frozen manifest. The server
//! cannot turn this on via a request, config setting or environment variable.
use super::*;
use kosha_segment::{packed_term::Term, ScoringPostingsRef};
use std::sync::RwLock;

/// Both arms share one reader cache and one immutable view. No result cache.
pub struct Replay<'a> {
    searcher: Searcher,
    ns: &'a NamespaceId,
    snapshot: &'a Manifest,
}

#[derive(Default, serde::Serialize)]
pub struct Measurements {
    pub elapsed_us: f64,
    pub score_us: f64,
    pub cold_opens: usize,
    pub packed_segments: usize,
    pub blocks: usize,
    pub pruned: usize,
    pub scored: usize,
    pub built: usize,
    pub column_bytes: usize,
}

impl<'a> Replay<'a> {
    pub fn new(
        mut searcher: Searcher,
        ns: &'a NamespaceId,
        snapshot: &'a Manifest,
        limit: usize,
    ) -> Self {
        searcher.packed = Some(Box::new(Index {
            limit,
            ..Default::default()
        }));
        Self {
            searcher,
            ns,
            snapshot,
        }
    }

    pub fn run(
        &mut self,
        q: &SearchQuery,
        packed: bool,
    ) -> Result<(SearchResult, Measurements), KoshaError> {
        let index = self.searcher.packed.as_mut().unwrap();
        index.enabled = packed;
        let before = index.built.load(Ordering::Relaxed);
        let start = Instant::now();
        let (page, phases) = self.searcher.search_with_stats(
            self.ns,
            self.snapshot,
            q,
            Some(&self.snapshot.tombstones),
        )?;
        let elapsed_us = start.elapsed().as_secs_f64() * 1e6;
        if !matches!(phases.bm25_stats, Bm25StatsUsed::Namespace) {
            return Err(KoshaError::CorruptSegment(
                "replay needs namespace statistics".into(),
            ));
        }
        let index = self.searcher.packed.as_ref().unwrap();
        let stats = Measurements {
            elapsed_us,
            score_us: phases.score_wall_ms * 1000.,
            cold_opens: phases.open_cold,
            packed_segments: index.scans.swap(0, Ordering::Relaxed),
            blocks: index.blocks.swap(0, Ordering::Relaxed),
            pruned: index.pruned.swap(0, Ordering::Relaxed),
            scored: index.scored.swap(0, Ordering::Relaxed),
            built: index.built.load(Ordering::Relaxed) - before,
            column_bytes: index.bytes.load(Ordering::Relaxed),
        };
        Ok((page, stats))
    }
}

#[derive(Default)]
pub(super) struct Index {
    pub(super) enabled: bool,
    limit: usize,
    columns: RwLock<HashMap<PathBuf, HashMap<String, Arc<Column>>>>,
    bytes: AtomicUsize,
    built: AtomicUsize,
    scans: AtomicUsize,
    blocks: AtomicUsize,
    pruned: AtomicUsize,
    scored: AtomicUsize,
}

struct Column {
    term: Term,
    // Aligned to document ranges, unlike skip headers over posting ordinals.
    bounds: Vec<(u32, u32)>,
}

pub(super) struct Scan<'a> {
    pub reader: &'a Arc<TrackedSegment>,
    pub terms: &'a [String],
    pub scorer: &'a Bm25Scorer,
    pub and: bool,
    pub k: usize,
    pub global: Option<&'a GlobalWandFloor>,
    pub rejected: &'a dyn Fn(u32) -> bool,
    pub restricted: bool,
    pub stats: &'a OpenStatsCollector,
}

impl Index {
    fn column(
        &self,
        reader: &SegmentReader,
        name: &str,
        source: &ScoringPostingsRef<'_>,
    ) -> Result<Arc<Column>, KoshaError> {
        let dir = reader.segment_dir();
        if let Some(col) = self
            .columns
            .read()
            .unwrap()
            .get(dir)
            .and_then(|m| m.get(name))
        {
            return Ok(Arc::clone(col));
        }
        let docs = reader.doc_count() as usize;
        let mut list = Vec::with_capacity(source.doc_count());
        for_each_scoring_posting(
            source,
            &mut Vec::new(),
            "replay",
            |doc_id, term_frequency| {
                list.push(ScoringPosting {
                    doc_id,
                    term_frequency,
                });
            },
        )?;
        if list.len() != source.doc_count()
            || list.windows(2).any(|p| p[0].doc_id >= p[1].doc_id)
            || list
                .iter()
                .any(|p| p.term_frequency == 0 || p.doc_id as usize >= docs)
        {
            return Err(KoshaError::CorruptSegment(
                "invalid packed replay input".into(),
            ));
        }
        let mut bounds = vec![(0, u32::MAX); docs.div_ceil(128)];
        for posting in &list {
            let meta = reader
                .doc_meta(posting.doc_id)
                .ok_or_else(|| KoshaError::CorruptSegment("missing replay metadata".into()))?;
            let (tf, len) = &mut bounds[posting.doc_id as usize / 128];
            *tf = (*tf).max(posting.term_frequency);
            *len = (*len).min(meta.field_length);
        }
        let term = Term::build(docs, &list);
        let bytes = term.allocated_bytes() + bounds.capacity() * size_of::<(u32, u32)>();
        let mut cache = self.columns.write().unwrap();
        let table = cache.entry(dir.to_owned()).or_default();
        if let Some(col) = table.get(name) {
            return Ok(Arc::clone(col));
        }
        let used = self.bytes.load(Ordering::Relaxed);
        if bytes > self.limit.saturating_sub(used) {
            return Err(KoshaError::Overloaded(
                "packed column budget exhausted".into(),
            ));
        }
        let col = Arc::new(Column { term, bounds });
        table.insert(name.to_owned(), Arc::clone(&col));
        self.bytes.store(used + bytes, Ordering::Relaxed);
        self.built.fetch_add(1, Ordering::Relaxed);
        Ok(col)
    }

    pub(super) fn score(&self, scan: Scan<'_>) -> Result<SegmentOutput, KoshaError> {
        let Scan {
            reader,
            terms,
            scorer,
            and,
            k,
            global,
            rejected,
            restricted,
            stats,
        } = scan;
        let sources = reader.read_scoring_postings_for_terms(terms)?;
        if !reader.is_tiered() && reader.take_blob_read_failure() {
            return Err(KoshaError::CorruptSegment(
                "unreadable replay posting".into(),
            ));
        }
        let mut columns = Vec::with_capacity(sources.len());
        for (name, source) in &sources {
            let col = self.column(reader, name, source)?;
            let df = scorer.doc_frequency(name, source.doc_count() as u32);
            columns.push((col, scorer.prepare(df)));
        }
        let mut top = BoundedTopK::new(k);
        let mut total_hits = 0;
        let mut blocks = 0;
        let mut pruned = 0;
        let mut scored = 0;
        // The caller has checked all required terms. A missing optional OR
        // term contributes neither members nor score.
        let ranges = columns.first().map_or(0, |(col, _)| col.bounds.len());
        for block in 0..ranges {
            let mut mask = if and { u128::MAX } else { 0 };
            for (col, _) in &columns {
                let present = col.term.present(block);
                if and {
                    mask &= present;
                } else {
                    mask |= present;
                }
            }
            let base = (block * 128) as u32;
            if restricted {
                let mut pending = mask;
                while pending != 0 {
                    let lane = pending.trailing_zeros();
                    pending &= pending - 1;
                    if rejected(base + lane) {
                        mask &= !(1u128 << lane);
                    }
                }
            }
            if mask == 0 {
                continue;
            }
            blocks += 1;
            // Count even when pruning the entire range. For a tie a better
            // document ID can still win, so only prune strictly below.
            total_hits += mask.count_ones() as usize;
            let floor = top.threshold(global);
            if floor.is_finite() {
                let mut ceiling = 0.;
                for (col, w) in &columns {
                    let (tf, len) = col.bounds[block];
                    ceiling += w.score(tf, len);
                }
                if ceiling < floor {
                    pruned += 1;
                    continue;
                }
            }
            while mask != 0 {
                let doc = base + mask.trailing_zeros();
                mask &= mask - 1;
                let meta = reader.doc_meta(doc).expect("checked at column build");
                let mut score = 0.;
                for (col, w) in &columns {
                    score += w.score(col.term.frequency(doc), meta.field_length);
                }
                top.insert(score, doc, meta.doc_id);
                scored += 1;
            }
            top.publish(global);
        }
        if ranges != 0 {
            self.scans.fetch_add(1, Ordering::Relaxed);
        }
        self.blocks.fetch_add(blocks, Ordering::Relaxed);
        self.pruned.fetch_add(pruned, Ordering::Relaxed);
        self.scored.fetch_add(scored, Ordering::Relaxed);
        stats.wand_docs_scored.fetch_add(scored, Ordering::Relaxed);
        Ok(SegmentOutput {
            candidates: top.into_candidates(reader),
            total_hits,
            hits_capped: false,
            vector_candidates: Vec::new(),
            aggs: HashMap::new(),
            prefix_expansions_truncated: false,
            knn_segment_degraded: None,
            knn_failed_segment: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_core::{Field, SegmentId};
    use kosha_segment::SegmentWriter;
    use serde_json::json;

    #[test]
    fn matches_wand_on_ties_spills_deletes_and_partial_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let ns = NamespaceId("offline".into());
        let mut manifest = Manifest {
            version: 1,
            ..Default::default()
        };
        for s in 0..3 {
            let id = SegmentId(format!("s{s}"));
            let mut writer = SegmentWriter::new(id.clone(), dir.path().join(&ns.0).join(&id.0));
            for i in 0..515 {
                let body = format!(
                    "{} {} {}",
                    "alpha ".repeat(if i < 128 { 17 } else { 1 }),
                    if i % 3 == 0 { "beta beta" } else { "" },
                    if i % 101 == 0 { "rare" } else { "" }
                );
                writer.add_document(
                    DocumentId(format!("{s}-{:04}", 515 - i)),
                    vec![
                        Field::text("body", body),
                        Field::keyword("team", if i % 2 == 0 { "blue" } else { "gold" }),
                    ],
                );
            }
            writer.finalize(Bm25Params::default()).unwrap();
            manifest
                .tombstones
                .insert(id.clone(), [0, 1, 127, 128, 514].into_iter().collect());
            manifest.segments.push(ManifestEntry {
                segment_id: id,
                doc_count: 515,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
            });
        }
        manifest.rebuild_tombstone_bitmaps();
        let new = |limit| {
            Replay::new(
                Searcher::new(dir.path().to_path_buf()),
                &ns,
                &manifest,
                limit,
            )
        };
        let mut replay = new(1024 * 1024);
        let mut pruned = 0;
        for (text, op) in [
            ("alpha", "and"),
            ("alpha beta", "and"),
            ("rare alpha", "and"),
            ("beta rare absent", "or"),
            ("alpha beta", "or"),
            ("alpha alpha", "or"),
        ] {
            for exact in [true, false] {
                for filter in [json!(null), json!({"term":{"team":"blue"}})] {
                    let mut q: SearchQuery = serde_json::from_value(json!({
                        "query_text":text, "operator":op, "filter":filter,
                        "max_results":11, "exact_total_hits":exact, "total_hits_cap":27, "source_includes":[]
                    })).unwrap();
                    q.bm25_params.stats = Some(Bm25StatsScope::Namespace);
                    let (base, normal) = replay.run(&q, false).unwrap();
                    let (page, packed) = replay.run(&q, true).unwrap();
                    assert_eq!(normal.packed_segments, 0);
                    assert!(packed.packed_segments > 0);
                    pruned += packed.pruned;
                    assert_eq!(base.total_hits, page.total_hits);
                    assert_eq!(base.total_hits_relation, page.total_hits_relation);
                    assert_eq!(base.results.len(), page.results.len());
                    for (a, b) in base.results.iter().zip(&page.results) {
                        assert_eq!(a.doc_id, b.doc_id);
                        assert_eq!(a.score.to_bits(), b.score.to_bits());
                    }
                    let (_, second) = replay.run(&q, true).unwrap();
                    assert_eq!(second.built, 0);
                    assert_eq!(second.column_bytes, packed.column_bytes);
                }
            }
        }
        assert!(pruned > 0);
        let q = serde_json::from_value(json!({"query_text":"alpha"})).unwrap();
        assert!(matches!(
            new(1).run(&q, true),
            Err(KoshaError::Overloaded(_))
        ));
    }
}
