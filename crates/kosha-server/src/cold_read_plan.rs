//! Physical reads for one dependency-ready cold-query stage.
//!
//! Cache admission, parsing, exact-length validation and fallback remain with
//! callers. In particular, header probes may legitimately end at EOF. Plans
//! never fetch a later stage speculatively and never split an atomic span:
//! sparse readers require one cached span to contain each logical read.
#![cfg_attr(not(feature = "s3"), allow(dead_code))]

use std::collections::{BTreeMap, HashMap};

use kosha_core::KoshaError;

/// One GET per range: `(logical path under the data dir, offset, length)`.
/// Results are index-aligned with the input. A result may be shorter than
/// asked only when the range runs past the end of the object.
pub trait RangeFetcher {
    fn fetch(&self, ranges: &[(String, u64, u64)]) -> Vec<Result<Vec<u8>, KoshaError>>;
}

#[derive(Debug, Clone)]
pub struct PlannedRange {
    pub path: String,
    pub start: u64,
    pub len: u64,
    /// Indices in the original logical request list, not physical GET indices.
    pub consumers: Vec<usize>,
}

pub struct PlannedRangeResult {
    pub read: PlannedRange,
    pub result: Result<Vec<u8>, KoshaError>,
    pub attempted: bool,
}

pub struct RangeReadPlan {
    reads: Vec<PlannedRange>,
    invalid: Vec<PlannedRange>,
}

impl RangeReadPlan {
    pub fn new(ranges: &[(String, u64, u64)], gap: u64, cap: u64) -> Self {
        let mut by_path = BTreeMap::<&str, Vec<(u64, u64, usize)>>::new();
        let mut invalid = Vec::new();
        for (consumer, (path, start, len)) in ranges.iter().enumerate() {
            match start.checked_add(*len).filter(|_| *len > 0) {
                Some(end) => by_path
                    .entry(path)
                    .or_default()
                    .push((*start, end, consumer)),
                None => invalid.push(PlannedRange {
                    path: path.clone(),
                    start: *start,
                    len: *len,
                    consumers: vec![consumer],
                }),
            }
        }
        let mut reads: Vec<PlannedRange> = Vec::new();
        for (path, mut spans) in by_path {
            // Longest first at a shared start lets contained atomic spans dedupe
            // even when their containing span exceeds the merge cap.
            spans.sort_by_key(|&(start, end, consumer)| (start, std::cmp::Reverse(end), consumer));
            for (start, end, consumer) in spans {
                if let Some(last) = reads.last_mut().filter(|last| last.path == path) {
                    let last_end = last.start + last.len;
                    let merged_end = last_end.max(end);
                    if start <= last_end.saturating_add(gap)
                        && (merged_end == last_end || merged_end - last.start <= cap)
                    {
                        last.len = merged_end - last.start;
                        last.consumers.push(consumer);
                        continue;
                    }
                }
                reads.push(PlannedRange {
                    path: path.to_string(),
                    start,
                    len: end - start,
                    consumers: vec![consumer],
                });
            }
        }
        for read in &mut reads {
            read.consumers.sort_unstable();
        }
        Self { reads, invalid }
    }

    pub fn reads(&self) -> &[PlannedRange] {
        &self.reads
    }

    /// Keep only physical reads that this caller owns. Invalid logical
    /// requests still produce the same errors in execute.
    pub fn retain_reads(&mut self, keep: impl FnMut(&PlannedRange) -> bool) {
        self.reads.retain(keep);
    }

    /// Uses the caller's existing bounded transport and query byte budget.
    /// Errors retain their original type; one physical failure fans out via
    /// `consumers` without cloning or downgrading overload/storage errors.
    pub fn execute(self, fetcher: &dyn RangeFetcher) -> Vec<PlannedRangeResult> {
        let reqs: Vec<_> = self
            .reads
            .iter()
            .map(|r| (r.path.clone(), r.start, r.len))
            .collect();
        let results = if reqs.is_empty() {
            Vec::new()
        } else {
            fetcher.fetch(&reqs)
        };
        let cardinality_ok = results.len() == reqs.len();
        let mut results = results.into_iter();
        let mut out: Vec<_> = self
            .reads
            .into_iter()
            .map(|read| PlannedRangeResult {
                read,
                result: if cardinality_ok {
                    results.next().unwrap()
                } else {
                    Err(KoshaError::CorruptSegment(
                        "ranged fetch result count does not match read plan".into(),
                    ))
                },
                attempted: true,
            })
            .collect();
        out.extend(self.invalid.into_iter().map(|read| PlannedRangeResult {
            read,
            result: Err(KoshaError::CorruptSegment(
                "empty or overflowing cold-read range".into(),
            )),
            attempted: false,
        }));
        out
    }
}

/// Whole objects remain distinct from ranges: callers retain size-based batch
/// admission, leases and whole-file cache semantics. Unknown size is zero;
/// retain the largest estimate when several consumers request the same object.
pub struct WholeFileReadPlan {
    files: Vec<(String, u64)>,
}

impl WholeFileReadPlan {
    pub fn new(files: &[(String, u64)]) -> Self {
        let mut indices = HashMap::<&str, usize>::new();
        let mut unique: Vec<(String, u64)> = Vec::new();
        for (path, size) in files {
            if let Some(&index) = indices.get(path.as_str()) {
                unique[index].1 = unique[index].1.max(*size);
            } else {
                indices.insert(path, unique.len());
                unique.push((path.clone(), *size));
            }
        }
        Self { files: unique }
    }
    pub fn files(&self) -> &[(String, u64)] {
        &self.files
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[derive(Default)]
    struct Fetcher {
        gets: Cell<usize>,
        bytes: Cell<u64>,
        short: bool,
        fail: bool,
        omit: bool,
    }
    impl RangeFetcher for Fetcher {
        fn fetch(&self, ranges: &[(String, u64, u64)]) -> Vec<Result<Vec<u8>, KoshaError>> {
            self.gets.set(self.gets.get() + ranges.len());
            if self.omit {
                return Vec::new();
            }
            ranges
                .iter()
                .map(|(_, _, len)| {
                    if self.fail {
                        return Err(KoshaError::Overloaded("test".into()));
                    }
                    let len = if self.short { len / 2 } else { *len };
                    self.bytes.set(self.bytes.get() + len);
                    Ok(vec![7; len as usize])
                })
                .collect()
        }
    }
    fn r(path: &str, start: u64, len: u64) -> (String, u64, u64) {
        (path.into(), start, len)
    }

    #[test]
    fn mixed_files_dedupe_overlap_and_keep_stable_consumers() {
        let fetcher = Fetcher::default();
        let out = RangeReadPlan::new(
            &[
                r("postings", 4, 8),
                r("docs", 0, 10),
                r("postings", 0, 8),
                r("docs", 0, 10),
                r("vectors", 0, 6),
            ],
            0,
            16,
        )
        .execute(&fetcher);
        assert_eq!(fetcher.gets.get(), 3); // Five logical GETs before planning.
        assert_eq!(fetcher.bytes.get(), 28); // 42 logical bytes before planning.
        assert_eq!(out[0].read.consumers, [1, 3]);
        assert_eq!(out[1].read.consumers, [0, 2]);
        assert_eq!(out[1].read.len, 12);
    }
    #[test]
    fn cap_never_splits_atomic_spans_and_gap_is_bounded() {
        let plan = RangeReadPlan::new(
            &[
                r("a", 0, 20),
                r("a", 0, 20),
                r("a", 2, 4),
                r("a", 20, 4),
                r("a", 26, 4),
                r("a", 40, 2),
            ],
            2,
            10,
        );
        assert_eq!(
            plan.reads()
                .iter()
                .map(|r| (r.start, r.len))
                .collect::<Vec<_>>(),
            [(0, 20), (20, 10), (40, 2)]
        );
        assert_eq!(plan.reads()[0].consumers, [0, 1, 2]);
    }
    #[test]
    fn invalid_ranges_do_not_fetch_or_hide_valid_neighbors() {
        let fetcher = Fetcher::default();
        let out = RangeReadPlan::new(&[r("a", u64::MAX, 2), r("a", 0, 0), r("b", 0, 4)], 0, 16)
            .execute(&fetcher);
        assert_eq!(fetcher.gets.get(), 1);
        assert_eq!(
            out.iter()
                .filter(|r| !r.attempted && r.result.is_err())
                .count(),
            2
        );
        assert!(RangeReadPlan::new(&[], 0, 16).execute(&fetcher).is_empty());
        assert_eq!(fetcher.gets.get(), 1);
    }
    #[test]
    fn eof_probes_and_typed_failures_reach_all_consumers() {
        let ranges = [r("a", 0, 8), r("a", 0, 8)];
        let short = Fetcher {
            short: true,
            ..Default::default()
        };
        let out = RangeReadPlan::new(&ranges, 0, 16).execute(&short);
        assert_eq!(out[0].result.as_ref().unwrap().len(), 4);
        assert_eq!(out[0].read.consumers, [0, 1]);
        let fail = Fetcher {
            fail: true,
            ..Default::default()
        };
        let out = RangeReadPlan::new(&ranges, 0, 16).execute(&fail);
        assert!(matches!(out[0].result, Err(KoshaError::Overloaded(_))));
        assert_eq!(fail.gets.get(), 1);
        let omit = Fetcher {
            omit: true,
            ..Default::default()
        };
        assert!(RangeReadPlan::new(&ranges, 0, 16).execute(&omit)[0]
            .result
            .is_err());
    }
    #[test]
    fn generated_plans_cover_each_consumer_once_without_crossing_objects() {
        // Deterministic coverage oracle independent of the merge algorithm.
        for seed in 0..128u64 {
            let ranges: Vec<_> = (0..32u64)
                .map(|i| {
                    r(
                        if i % 3 == 0 { "vectors" } else { "postings" },
                        (seed * 17 + i * 13) % 97,
                        1 + (seed * 7 + i * 11) % 40,
                    )
                })
                .collect();
            let plan = RangeReadPlan::new(&ranges, seed % 9, 32);
            let mut seen = vec![0; ranges.len()];
            for physical in plan.reads() {
                let mut min_start = u64::MAX;
                let mut max_end = 0;
                for &consumer in &physical.consumers {
                    let (path, start, len) = &ranges[consumer];
                    assert_eq!(path, &physical.path);
                    assert!(physical.start <= *start);
                    assert!(start + len <= physical.start + physical.len);
                    min_start = min_start.min(*start);
                    max_end = max_end.max(start + len);
                    seen[consumer] += 1;
                }
                assert_eq!(physical.start, min_start);
                assert_eq!(physical.start + physical.len, max_end);
                if physical.len > 32 {
                    assert!(
                        physical.consumers.iter().any(|&i| {
                            ranges[i].1 == physical.start && ranges[i].2 == physical.len
                        }),
                        "only an indivisible logical span may exceed the cap"
                    );
                }
            }
            assert!(seen.into_iter().all(|count| count == 1));
        }
    }

    #[test]
    fn whole_files_preserve_order_and_conservative_size() {
        let plan = WholeFileReadPlan::new(&[
            ("filter".into(), 0),
            ("docs".into(), 10),
            ("filter".into(), 20),
            ("docs".into(), 2),
        ]);
        assert_eq!(plan.files(), [("filter".into(), 20), ("docs".into(), 10)]);
    }
}
