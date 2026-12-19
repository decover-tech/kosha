//! Count-only lexical ORs and wildcard expansions. Membership belongs to
//! one immutable reader. Queries can share a term even when their other
//! terms, filters, manifest versions or deletion vectors differ.
use super::*;
use std::sync::RwLock;

const MAX_TERMS: usize = 64;
const MAX_TERM_BYTES: usize = 256;
const MAX_READER_BYTES: u64 = 2 << 20;
const MAX_TOTAL_BYTES: u64 = 256 << 20;

// All sets on a reader have the same size. Allow for the bounded key,
// map buckets (including spare capacity), and allocation overhead.
fn slot_bytes(docs: u32) -> u64 {
    u64::from(docs).div_ceil(64) * 8 + MAX_TERM_BYTES as u64 + 256
}

struct Entry {
    docs: DocSet,
    used: AtomicU64,
}

#[derive(Default)]
pub(super) struct Cache {
    // Merge under a shared lock. No bitmap escapes it, so eviction can
    // reuse its charge immediately, even with concurrent searches.
    terms: RwLock<HashMap<Box<str>, Entry>>,
    clock: AtomicU64,
}

impl Cache {
    fn merge(&self, terms: &mut Vec<String>, union: &mut DocSet) {
        let entries = self.terms.read().unwrap();
        if entries.is_empty() {
            return;
        }
        let now = self.clock.fetch_add(1, Ordering::Relaxed);
        terms.retain(|term| {
            let Some(hit) = entries.get(term.as_str()) else {
                return true;
            };
            hit.used.store(now, Ordering::Relaxed);
            union.union_with(&hit.docs);
            false
        });
    }

    fn publish(&self, reader: &TrackedSegment, term: &str, docs: DocSet) -> u64 {
        let mut entries = self.terms.write().unwrap();
        if entries.contains_key(term) {
            return 0; // A concurrent decode won.
        }
        let size = slot_bytes(reader.doc_count());
        let growth = if entries.len() >= MAX_TERMS
            || (entries.len() as u64 + 1) * size > MAX_READER_BYTES
            || !reserve(reader, size)
        {
            // Replace the least recently used slot without growing.
            let Some(old) = entries
                .iter()
                .min_by_key(|(_, e)| e.used.load(Ordering::Relaxed))
                .map(|(key, _)| key.clone())
            else {
                return 0;
            };
            entries.remove(&old);
            0
        } else {
            size
        };
        entries.insert(
            term.into(),
            Entry {
                docs,
                used: AtomicU64::new(self.clock.fetch_add(1, Ordering::Relaxed)),
            },
        );
        growth
    }

    pub(super) fn release(&mut self, ledger: &MemoryLedger, docs: u32) {
        let entries = self.terms.get_mut().unwrap_or_else(|e| e.into_inner());
        ledger
            .term_set_bytes
            .fetch_sub(entries.len() as u64 * slot_bytes(docs), Ordering::Relaxed);
    }
}

// Optional growth must fit alongside reservations for in-flight opens.
// TrackedSegment::drop releases the live and tenant charges.
fn reserve(reader: &TrackedSegment, size: u64) -> bool {
    let ledger = &reader.ledger;
    let mut state = ledger.state.lock().unwrap();
    let limit = MAX_TOTAL_BYTES.min(ledger.max_live_bytes / 32);
    if size
        > ledger
            .max_live_bytes
            .saturating_sub(state.live.saturating_add(state.reserved))
        || size > limit.saturating_sub(ledger.term_set_bytes.load(Ordering::Relaxed))
    {
        return false;
    }
    ledger.term_set_bytes.fetch_add(size, Ordering::Relaxed);
    state.live += size;
    state.tenant(&reader.tenant, |t| t.live += size);
    reader.bytes.fetch_add(size, Ordering::AcqRel);
    true
}

// A rare term can have far fewer postings than the segment has deletes
// or bitmap words. Count while walking, with no second, segment-wide pass.
fn walk(
    reader: &TrackedSegment,
    segment_id: &str,
    sources: &[(&str, kosha_segment::ScoringPostingsRef<'_>)],
    mut union: DocSet,
    accept: impl Fn(u32) -> bool,
) -> Result<usize, KoshaError> {
    let mut total = 0;
    let mut block = Vec::with_capacity(SCORING_BLOCK_LEN);
    for (_, postings) in sources {
        for_each_scoring_posting(postings, &mut block, segment_id, |doc, _| {
            if doc < union.universe()
                && accept(doc)
                && !union.contains(doc)
                && reader.doc_meta(doc).is_some()
            {
                union.insert(doc);
                total += 1;
            }
        })?;
    }
    Ok(total)
}

pub(super) fn count(
    reader: &TrackedSegment,
    segment_id: &str,
    mut terms: Vec<String>,
    live_filter: Option<&DocSet>,
    deleted: Option<&HashSet<u32>>,
    charge_cache: impl Fn(u64),
) -> Result<usize, KoshaError> {
    if terms.is_empty() {
        return Ok(0);
    }
    let docs = reader.doc_count();
    let mut union = DocSet::empty(docs);
    // Retain misses in place for the usual batched, shard-local reads.
    let requested = terms.len();
    reader.term_sets.merge(&mut terms, &mut union);
    if !terms.is_empty() {
        let sources = reader.read_scoring_postings_for_terms(&terms)?;
        if !reader.is_tiered() && reader.take_blob_read_failure() {
            return Err(KoshaError::CorruptSegment(format!(
                "segment {segment_id}: posting blob unreadable for a present term \
                 (evicted or corrupt) — retry after rehydration"
            )));
        }
        // A bitmap uses no more space than an array of u32 ids at
        // 1/32 density. Keep tiny and sparse lists on the direct walk.
        let min_df = (docs as usize).div_ceil(32).max(SCORING_BLOCK_LEN);
        let eligible = |term: &str, df: usize| {
            df >= min_df
                && term.len() <= MAX_TERM_BYTES
                && slot_bytes(docs) <= MAX_READER_BYTES
                && reader.is_doc_store_loaded()
        };
        if terms.len() == requested
            && !sources
                .iter()
                .any(|(term, p)| eligible(term, p.doc_count()))
        {
            return walk(
                reader,
                segment_id,
                &sources,
                union,
                |doc| match live_filter {
                    Some(set) => set.contains(doc),
                    None => !deleted.is_some_and(|dead| dead.contains(&doc)),
                },
            );
        }

        let mut block = Vec::with_capacity(SCORING_BLOCK_LEN);
        for (term, postings) in sources {
            let mut membership = eligible(term, postings.doc_count()).then(|| DocSet::empty(docs));
            let target = membership.as_mut().unwrap_or(&mut union);
            for_each_scoring_posting(&postings, &mut block, segment_id, |doc, _| {
                if doc < docs && !target.contains(doc) && reader.doc_meta(doc).is_some() {
                    target.insert(doc);
                }
            })?;
            // Only a complete, successful walk can publish membership.
            if let Some(set) = membership {
                union.union_with(&set);
                // Report growth after dropping the bitmap write lock.
                // An error in a later term must not undo this charge.
                let growth = reader.term_sets.publish(reader, term, set);
                if growth != 0 {
                    charge_cache(growth);
                }
            }
        }
    }

    if let Some(filter) = live_filter {
        // score_segment already removed this request's deletes from it.
        return Ok(union.intersection_count(filter));
    }
    if let Some(dead) = deleted {
        union.remove_all(dead);
    }
    Ok(union.count())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_core::{Bm25Params, Field, SegmentId};
    use kosha_segment::SegmentWriter;

    const N: u32 = 515; // partial last bitmap word
    fn fixture(version: u32) -> (tempfile::TempDir, NamespaceId, Manifest) {
        let root = tempfile::tempdir().unwrap();
        let ns = NamespaceId("customer/docs".into());
        let id = SegmentId("s".into());
        let mut writer = SegmentWriter::new(id.clone(), root.path().join(&ns.0).join(&id.0))
            .with_postings_write_version(version)
            .with_sized_posting_shards(false)
            .with_doc_store_zstd(None);
        for i in 0..N {
            let mut text = String::from("other");
            if i % 2 == 0 {
                text.push_str(" alpha");
            }
            if i % 3 == 0 {
                text.push_str(" alpine");
            }
            if i == 1 {
                text.push_str(" rare");
            }
            writer.add_document(
                DocumentId(i.to_string()),
                vec![
                    Field::text("body", text),
                    Field::keyword("scope", (i % 5).to_string()),
                ],
            );
        }
        writer.finalize(Bm25Params::default()).unwrap();
        let manifest = Manifest {
            version: 1,
            segments: vec![ManifestEntry {
                segment_id: id,
                doc_count: N,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
            }],
            ..Default::default()
        };
        (root, ns, manifest)
    }

    fn query(text: &str) -> SearchQuery {
        serde_json::from_value(serde_json::json!({
            "query_text": text, "operator": "or", "max_results": 0, "exact_total_hits": true,
        }))
        .unwrap()
    }

    #[test]
    fn reuse_across_queries_does_not_reuse_filters_or_deletes() {
        for version in [4, 6, 7] {
            let (root, ns, mut manifest) = fixture(version);
            let searcher = Searcher::new(root.path().into());
            let mut q = query("alpha");
            q.filter =
                Some(serde_json::from_value(serde_json::json!({"term":{"scope":"0"}})).unwrap());
            let deleted = HashMap::from([(SegmentId("s".into()), HashSet::from([0, 3, N]))]);
            let first = searcher.search(&ns, &manifest, &q, Some(&deleted)).unwrap();
            assert_eq!(first.total_hits, (1..N).filter(|i| i % 10 == 0).count());
            assert!(first.results.is_empty());
            let reader = searcher.cached_segment_reader(&ns.0, "s").unwrap();
            let one_term_bytes = searcher.segment_cache_bytes();
            let mut terms = vec!["alpha".into(), "alpine".into()];
            let mut union = DocSet::empty(N);
            reader.term_sets.merge(&mut terms, &mut union);
            assert_eq!(terms, ["alpine"]);
            assert_eq!(
                union.iter().collect::<Vec<_>>(),
                (0..N).step_by(2).collect::<Vec<_>>()
            );

            manifest.version += 1;
            q.filter =
                Some(serde_json::from_value(serde_json::json!({"term":{"scope":"1"}})).unwrap());
            let changed = HashMap::from([(SegmentId("s".into()), HashSet::from([6, 16, N]))]);
            let r = searcher.search(&ns, &manifest, &q, Some(&changed)).unwrap();
            assert_eq!(r.total_hits, (17..N).filter(|i| i % 10 == 6).count());
            let mut sparse = query("rare absent");
            sparse.filter = q.filter.take();
            assert_eq!(
                searcher
                    .search(&ns, &manifest, &sparse, Some(&changed))
                    .unwrap()
                    .total_hits,
                1
            );
            let q = query("alpha alpine rare absent");
            let r = searcher.search(&ns, &manifest, &q, Some(&deleted)).unwrap();
            let either = (0..N).filter(|i| i % 2 == 0 || i % 3 == 0).count();
            assert_eq!(r.total_hits, either + 1 - 2);
            assert_eq!(reader.term_sets.terms.read().unwrap().len(), 2);

            let mut wc = query("");
            wc.wildcard = Some(kosha_core::WildcardQuery {
                field: "body".into(),
                pattern: "alp*".into(),
                case_insensitive: false,
            });
            let wildcard = searcher.search(&ns, &manifest, &wc, None).unwrap();
            assert_eq!(wildcard.total_hits, either);
            let charged = searcher.ledger.term_set_bytes.load(Ordering::Relaxed);
            assert_eq!(charged, slot_bytes(N) * 2);
            assert_eq!(
                searcher.segment_cache_bytes(),
                one_term_bytes + slot_bytes(N)
            );
            searcher.release_segment(&ns.0, "s");
            assert_eq!(
                searcher.ledger.term_set_bytes.load(Ordering::Relaxed),
                charged
            );
            drop(reader);
            assert_eq!(searcher.ledger.term_set_bytes.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn missing_metadata_is_excluded_and_failed_reads_do_not_publish() {
        let (root, ns, manifest) = fixture(7);
        let dir = root.path().join(&ns.0).join("s");
        // Simulate an old eager doc store missing its final document.
        std::fs::remove_file(dir.join("doc_store.offsets")).unwrap();
        let file = dir.join("doc_store.bin");
        let mut data = std::fs::read(&file).unwrap();
        data[..4].copy_from_slice(&(N - 1).to_le_bytes());
        std::fs::write(file, data).unwrap();
        let searcher = Searcher::new(root.path().into());
        for _ in 0..2 {
            let r = searcher
                .search(&ns, &manifest, &query("alpha"), None)
                .unwrap();
            assert_eq!(r.total_hits, (N / 2) as usize);
        }
        let blob = dir.join(kosha_segment::posting_blob_file_for_term("alpine"));
        let good = std::fs::read(&blob).unwrap();
        std::fs::write(&blob, []).unwrap();
        let reader = searcher.cached_segment_reader(&ns.0, "s").unwrap();
        let mixed = || {
            count(
                &reader,
                "s",
                vec!["alpha".into(), "alpine".into()],
                None,
                None,
                |_| {},
            )
        };
        assert!(matches!(mixed(), Err(KoshaError::CorruptSegment(_))));
        assert_eq!(reader.term_sets.terms.read().unwrap().len(), 1);
        std::fs::write(blob, good).unwrap();
        assert_eq!(
            mixed().unwrap(),
            (0..N - 1).filter(|i| i % 2 == 0 || i % 3 == 0).count()
        );
    }

    #[test]
    fn concurrent_fills_charge_once_and_replacements_respect_budget() {
        let (root, ns, _) = fixture(7);
        let ledger = Arc::new(MemoryLedger::new(
            slot_bytes(N) * 64,
            Duration::from_secs(1),
        ));
        let reader = TrackedSegment::new(
            SegmentReader::open(root.path().join(ns.0).join("s")).unwrap(),
            0,
            Arc::clone(&ledger),
            "customer",
        );
        let add = |term: &str| reader.term_sets.publish(&reader, term, DocSet::empty(N));
        let hold = ledger
            .admit("customer", ledger.max_live_bytes, |_, _| unreachable!())
            .unwrap();
        add("alpha");
        assert_eq!(ledger.term_set_bytes.load(Ordering::Relaxed), 0);
        drop(hold);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| add("alpha"));
            }
        });
        assert_eq!(ledger.term_set_bytes.load(Ordering::Relaxed), slot_bytes(N));
        add("beta");
        add("gamma");
        assert_eq!(reader.term_sets.terms.read().unwrap().len(), 2);
        assert!(!reader.term_sets.terms.read().unwrap().contains_key("alpha"));
        assert_eq!(
            ledger.state.lock().unwrap().tenants["customer"].live,
            slot_bytes(N) * 2
        );
        drop(reader);
        assert_eq!(ledger.state.lock().unwrap().live, 0);
        assert_eq!(ledger.term_set_bytes.load(Ordering::Relaxed), 0);
    }

    /// cargo test -p kosha-query --release --lib novel_four_term_counts -- --ignored --nocapture
    #[test]
    #[ignore = "manual release benchmark"]
    fn novel_four_term_counts() {
        // 20 terms, 5% df each. Warm the individual terms, then measure
        // unique combinations against the pre-cache count-only walk on
        // the very same reader (including its warm posting cache).
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("s");
        let mut writer = SegmentWriter::new(SegmentId("s".into()), dir.clone())
            .with_postings_write_version(7)
            .with_single_posting_shard();
        let terms: Vec<_> = (0..20).map(|t| format!("group{t}")).collect();
        for i in 0..131_072 {
            writer.add_document(
                DocumentId(i.to_string()),
                vec![Field::text("body", &terms[i % 20])],
            );
        }
        writer.finalize(Bm25Params::default()).unwrap();
        let ledger = Arc::new(MemoryLedger::new(1 << 30, Duration::from_secs(1)));
        let reader = TrackedSegment::new(SegmentReader::open(dir).unwrap(), 0, ledger, "bench");
        let baseline = |terms: &[String]| {
            let sources = reader.read_scoring_postings_for_terms(terms).unwrap();
            assert!(!reader.take_blob_read_failure());
            walk(
                &reader,
                "s",
                &sources,
                DocSet::empty(reader.doc_count()),
                |_| true,
            )
            .unwrap()
        };
        let cached =
            |terms: &[String]| count(&reader, "s", terms.to_vec(), None, None, |_| {}).unwrap();
        assert_eq!(baseline(&terms), 131_072);
        assert_eq!(cached(&terms), 131_072);
        let mut scans = Vec::new();
        let mut sets = Vec::new();
        for a in 0..20 {
            for b in a + 1..20 {
                for c in b + 1..20 {
                    for d in c + 1..20 {
                        let q = [a, b, c, d].map(|t| terms[t].clone());
                        let start = Instant::now();
                        let expected = baseline(&q);
                        scans.push(start.elapsed());
                        let start = Instant::now();
                        let actual = cached(&q);
                        sets.push(start.elapsed());
                        assert_eq!(actual, expected);
                    }
                }
            }
        }
        scans.sort_unstable();
        sets.sort_unstable();
        let mid = scans.len() / 2;
        eprintln!(
            "{} distinct ORs, median segment count: walk {:?}, bitmaps {:?}, charged {} bytes",
            scans.len(),
            scans[mid],
            sets[mid],
            reader.ledger.term_set_bytes.load(Ordering::Relaxed)
        );
    }
}
