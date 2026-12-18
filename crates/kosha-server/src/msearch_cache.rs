//! One pinned namespace view. Never cache a query's filter result, ranking,
//! highlights, errors or projected response here.
#[derive(Default)]
pub(super) struct Batch {
    pub(super) records: kosha_query::MsearchRecords,
    #[cfg(feature = "s3")]
    pub(super) exact: exact::Holds,
}

#[cfg(feature = "s3")]
mod exact {
    use crate::hydration_budget::RequestHydration;
    use crate::posting_spans::PostingFetchStats;
    use kosha_segment::span_cache::{spans_dir, PendingSpan, SpanHolds};
    use kosha_segment::{KnnPostingRead, DOC_VECTORS_FILE};
    use std::collections::{HashMap, HashSet};
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    // Payloads remain charged to the process-wide held cap until the last
    // clone drops. Limit how much of it one batch can keep after scoring.
    const MAX_BYTES: usize = 4 << 20;
    const MAX_SPANS: usize = 256;

    #[derive(Default)]
    struct Retained {
        files: HashMap<PathBuf, Vec<Arc<PendingSpan>>>,
        count: usize,
        bytes: usize,
    }

    #[derive(Default)]
    pub(crate) struct Holds(Mutex<Retained>);

    impl Holds {
        fn remember(&self, held: &SpanHolds) {
            if held.is_empty() {
                return;
            }
            let mut own = self.0.lock().unwrap();
            for span in held.spans() {
                if own.count >= MAX_SPANS {
                    break;
                }
                if span.start() == 0 || span.bytes().len() > MAX_BYTES - own.bytes {
                    continue;
                }
                let spans = own.files.entry(span.dir().to_path_buf()).or_default();
                if spans
                    .iter()
                    .any(|p| p.start() == span.start() && p.end() == span.end())
                {
                    continue;
                }
                spans.push(Arc::clone(span));
                own.bytes += span.bytes().len();
                own.count += 1;
            }
        }

        // Only completed, overflow-held physical spans are missing from
        // SpanIndex::covers. In-flight reads continue to use SharedVectorReads.
        fn split(&self, reads: &[KnnPostingRead]) -> Option<(Vec<KnnPostingRead>, SpanHolds)> {
            let own = self.0.lock().unwrap();
            if own.count == 0 {
                return None;
            }
            let mut missing = Vec::new();
            let mut used = HashSet::new();
            let mut hits = SpanHolds::new();
            for read in reads {
                let dir = spans_dir(&read.segment_dir, DOC_VECTORS_FILE);
                let spans = own.files.get(&dir);
                let mut ranges = Vec::new();
                for &(lo, hi) in &read.ranges {
                    if let Some(span) = spans
                        .and_then(|spans| spans.iter().find(|p| p.start() <= lo && p.end() >= hi))
                    {
                        if used.insert(Arc::as_ptr(span)) {
                            hits.extend([Arc::clone(span)]);
                        }
                    } else {
                        ranges.push((lo, hi));
                    }
                }
                if !ranges.is_empty() {
                    missing.push(KnnPostingRead {
                        segment_dir: read.segment_dir.clone(),
                        file: read.file.clone(),
                        ranges,
                    });
                }
            }
            (!hits.is_empty()).then_some((missing, hits))
        }

        pub(crate) fn fetch(
            &self,
            reads: &[KnnPostingRead],
            request: &RequestHydration,
            fetch: impl FnOnce(&[KnnPostingRead]) -> (PostingFetchStats, SpanHolds),
        ) -> (PostingFetchStats, SpanHolds) {
            // Keep sidecar headers on their validated path and leave ANN
            // postings, tail reads and any mixed window untouched.
            if reads.is_empty()
                || reads
                    .iter()
                    .any(|r| r.file != DOC_VECTORS_FILE || r.ranges.iter().any(|&(s, _)| s == 0))
            {
                return fetch(reads);
            }
            let Some((missing, mut hits)) = self.split(reads) else {
                let (stats, held) = fetch(reads);
                if !request.is_shed() && !stats.shared_shed {
                    self.remember(&held);
                }
                return (stats, held);
            };
            let mut stats = PostingFetchStats {
                shared_bytes: hits.bytes(),
                shared_gets: hits.len() as u64,
                ..Default::default()
            };
            // Each sibling pays for the coalesced bytes it uses exactly once
            // in this window, just like a waiter on an in-flight fetch.
            if !request.charge(stats.shared_bytes) {
                stats.shared_shed = true;
                return (stats, SpanHolds::new());
            }
            if !missing.is_empty() {
                let (extra, mut held) = fetch(&missing);
                stats.add(&extra);
                if !request.is_shed() && !stats.shared_shed {
                    self.remember(&held);
                }
                hits.append(&mut held);
            }
            (stats, hits)
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::path::Path;
        use std::sync::atomic::{AtomicU64, Ordering};

        fn read(dir: &Path, ranges: &[(u64, u64)]) -> KnnPostingRead {
            KnnPostingRead {
                segment_dir: dir.to_path_buf(),
                file: DOC_VECTORS_FILE.to_owned(),
                ranges: ranges.to_vec(),
            }
        }

        #[test]
        fn completed_msearch_spans_cost_each_sibling_and_expire_with_the_batch() {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().join("ns/seg");
            let held_bytes = Arc::new(AtomicU64::new(0));
            let cache = Holds::default();
            let reads = [read(&dir, &[(8, 12), (16, 24)])];
            let (_stats, original) = cache.fetch(&reads, &RequestHydration::new(32), |_| {
                let span = PendingSpan::register_held(
                    &dir,
                    DOC_VECTORS_FILE,
                    8,
                    vec![3; 16],
                    held_bytes.clone(),
                );
                (PostingFetchStats::default(), [span].into_iter().collect())
            });
            drop(original);
            assert_eq!(held_bytes.load(Ordering::Relaxed), 16);
            std::thread::scope(|scope| {
                for _ in 0..8 {
                    scope.spawn(|| {
                        let budget = RequestHydration::new(16);
                        let (stats, held) = cache.fetch(&reads, &budget, |_| unreachable!());
                        assert_eq!((stats.shared_gets, stats.shared_bytes), (1, 16));
                        assert_eq!(budget.fetched_bytes(), 16);
                        assert!(held.covers(&dir, DOC_VECTORS_FILE, 8, 24));
                    });
                }
            });
            let small = RequestHydration::new(15);
            let (stats, held) = cache.fetch(&reads, &small, |_| unreachable!());
            assert!(stats.shared_shed && small.is_shed());
            assert!(held.is_empty());
            let other = tmp.path().join("other/seg");
            let extra = [read(&dir, &[(8, 12), (40, 44)]), read(&other, &[(8, 12)])];
            let (_, held) = cache.fetch(&extra, &RequestHydration::new(32), |missing| {
                assert_eq!(missing.len(), 2);
                assert_eq!(missing[0].ranges, [(40, 44)]);
                assert_eq!(missing[1].segment_dir, other);
                assert_eq!(missing[1].ranges, [(8, 12)]);
                (PostingFetchStats::default(), SpanHolds::new())
            });
            assert_eq!(held.bytes(), 16);
            drop(held);
            drop(cache);
            assert_eq!(held_bytes.load(Ordering::Relaxed), 0);
        }

        #[test]
        fn msearch_never_retains_shed_header_or_oversize_spans() {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path();
            let bytes = Arc::new(AtomicU64::new(0));
            let cache = Holds::default();
            for (start, size, shed) in [(0, 8, false), (8, 8, true), (16, MAX_BYTES + 1, false)] {
                // Unlimited admin hydration deliberately ignores mark_shed.
                let request = RequestHydration::new(8 << 20);
                let reads = [read(dir, &[(start, start + size as u64)])];
                let (_, held) = cache.fetch(&reads, &request, |_| {
                    if shed {
                        request.mark_shed();
                        assert!(request.is_shed());
                    }
                    let span = PendingSpan::register_held(
                        dir,
                        DOC_VECTORS_FILE,
                        start,
                        vec![1; size],
                        bytes.clone(),
                    );
                    (PostingFetchStats::default(), [span].into_iter().collect())
                });
                drop(held);
                assert_eq!(bytes.load(Ordering::Relaxed), 0);
            }
        }
    }
}
