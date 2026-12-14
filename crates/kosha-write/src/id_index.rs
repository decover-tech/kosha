//! Compact map of document id → flushed `(segment, doc_seq)` locations.
//!
//! A writer pod keeps one per namespace it writes, to tell an upsert of an
//! id it already flushed from a plain append (DESIGN.md §7.1). It holds
//! every flushed id of the namespace, so its size follows the corpus, not
//! the write rate: a bulk load of a ~62M-document namespace has to fit it
//! next to everything else on the ingest pod (#785).
//!
//! The previous `HashMap<DocumentId, Vec<(SegmentId, u32)>>` cost about
//! 200–280 bytes per document: an owned `String` key, a one-element `Vec`
//! per id, and a fresh copy of the segment id `String` in every location.
//! This keeps the same semantics in roughly a third of that:
//!
//! - segment ids are interned once per segment and locations refer to them
//!   by a `u32` ordinal;
//! - keys are `Box<str>` (no spare capacity);
//! - the common single location is stored inline, and only ids flushed more
//!   than once (upserts) spill to a heap slice.
//!
//! [`IdIndex`] is cheap to share: the namespace state holds it in an `Arc`,
//! so cloning a state for a snapshot no longer copies the whole index.

use std::collections::HashMap;

use kosha_core::{DocumentId, SegmentId};

/// A `(segment ordinal, doc_seq)` location.
type Loc = (u32, u32);

/// One id's flushed locations, oldest first.
#[derive(Clone, Debug)]
// `Box<Vec>` keeps the enum at 16 bytes (a bare `Vec` or `Box<[_]>` makes it
// 24 or 32): it is stored once per document, and only upserted ids spill.
#[allow(clippy::box_collection)]
enum Locs {
    One(u32, u32),
    Many(Box<Vec<Loc>>),
}

impl Locs {
    fn push(&mut self, seg: u32, seq: u32) {
        match self {
            Locs::One(s0, q0) => {
                *self = Locs::Many(Box::new(vec![(*s0, *q0), (seg, seq)]));
            }
            Locs::Many(v) => v.push((seg, seq)),
        }
    }
}

/// Document id → flushed `(segment, doc_seq)` locations of one namespace.
#[derive(Clone, Debug, Default)]
pub(crate) struct IdIndex {
    segments: Vec<SegmentId>,
    ordinals: HashMap<SegmentId, u32>,
    map: HashMap<Box<str>, Locs>,
}

impl IdIndex {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Number of distinct ids.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }

    fn ordinal(&mut self, segment: &SegmentId) -> u32 {
        if let Some(&ord) = self.ordinals.get(segment) {
            return ord;
        }
        let ord = u32::try_from(self.segments.len()).expect("fewer than 2^32 segments");
        self.segments.push(segment.clone());
        self.ordinals.insert(segment.clone(), ord);
        ord
    }

    /// Reserve room for about `additional` more ids.
    pub(crate) fn reserve(&mut self, additional: usize) {
        self.map.reserve(additional);
    }

    /// Record that `id` was flushed to `segment` at `seq` (newest last).
    pub(crate) fn push(&mut self, id: &str, segment: &SegmentId, seq: u32) {
        let seg = self.ordinal(segment);
        match self.map.get_mut(id) {
            Some(locs) => locs.push(seg, seq),
            None => {
                self.map.insert(id.into(), Locs::One(seg, seq));
            }
        }
    }

    /// Record a whole segment's ids, in doc_seq order.
    pub(crate) fn push_segment<'a>(
        &mut self,
        segment: &SegmentId,
        ids: impl IntoIterator<Item = (&'a str, u32)>,
    ) {
        let seg = self.ordinal(segment);
        for (id, seq) in ids {
            match self.map.get_mut(id) {
                Some(locs) => locs.push(seg, seq),
                None => {
                    self.map.insert(id.into(), Locs::One(seg, seq));
                }
            }
        }
    }

    /// `id`'s flushed locations, oldest first. Empty when it was never
    /// flushed (or the index predates the flush).
    pub(crate) fn get<'a>(
        &'a self,
        id: &DocumentId,
    ) -> impl DoubleEndedIterator<Item = (&'a SegmentId, u32)> + 'a {
        let (one, many): (Option<Loc>, &'a [Loc]) = match self.map.get(id.0.as_str()) {
            None => (None, &[]),
            Some(Locs::One(seg, seq)) => (Some((*seg, *seq)), &[]),
            Some(Locs::Many(v)) => (None, v.as_slice()),
        };
        one.into_iter()
            .chain(many.iter().copied())
            .map(move |(seg, seq)| (&self.segments[seg as usize], seq))
    }

    /// Whether `id` has any flushed location.
    #[cfg(test)]
    pub(crate) fn contains(&self, id: &DocumentId) -> bool {
        self.map.contains_key(id.0.as_str())
    }

    /// Whether the index holds `segment`'s ids (a segment absorbed with no
    /// documents counts too).
    pub(crate) fn covers(&self, segment: &SegmentId) -> bool {
        self.ordinals.contains_key(segment)
    }

    /// The segments the index holds the ids of.
    pub(crate) fn covered(&self) -> impl Iterator<Item = &SegmentId> + '_ {
        self.ordinals.keys()
    }

    /// Forget every location in a segment `keep` rejects, as if the index
    /// had been built without those segments: what a compaction or a
    /// manifest adoption that removed them needs, without re-reading the
    /// segments that stayed (a namespace with hundreds of segments
    /// used to rebuild from all of them after every adopted compaction).
    /// Ids left with no location are dropped; the surviving locations keep
    /// their order. Returns how many segments were dropped.
    pub(crate) fn retain_segments(&mut self, keep: impl Fn(&SegmentId) -> bool) -> usize {
        let mut remap: Vec<Option<u32>> = Vec::with_capacity(self.segments.len());
        let mut segments = Vec::with_capacity(self.segments.len());
        for segment in &self.segments {
            if self.ordinals.contains_key(segment) && keep(segment) {
                remap.push(Some(segments.len() as u32));
                segments.push(segment.clone());
            } else {
                remap.push(None);
            }
        }
        let dropped = self.ordinals.len() - segments.len();
        if dropped == 0 {
            return 0;
        }
        self.map.retain(|_, locs| match locs {
            Locs::One(seg, _) => match remap[*seg as usize] {
                Some(new) => {
                    *seg = new;
                    true
                }
                None => false,
            },
            Locs::Many(v) => {
                v.retain_mut(|(seg, _)| match remap[*seg as usize] {
                    Some(new) => {
                        *seg = new;
                        true
                    }
                    None => false,
                });
                match v.len() {
                    0 => false,
                    1 => {
                        let (seg, seq) = v[0];
                        *locs = Locs::One(seg, seq);
                        true
                    }
                    _ => true,
                }
            }
        });
        self.ordinals = segments
            .iter()
            .enumerate()
            .map(|(ord, segment)| (segment.clone(), ord as u32))
            .collect();
        self.segments = segments;
        dropped
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seg(s: &str) -> SegmentId {
        SegmentId(s.into())
    }

    fn doc(s: &str) -> DocumentId {
        DocumentId(s.into())
    }

    /// Measures what `Arc::make_mut` pays when a state snapshot still holds
    /// the namespace's index (`remember_flushed_ids_in` during an upsert):
    /// one deep clone, later one drop. Run with
    /// `KOSHA_BENCH_IDS=<n> cargo test --release -p kosha-write -- --ignored
    /// id_index_deep_clone_cost --nocapture`. Two thirds of the ids carry a
    /// second location, the shape of a re-ingested namespace.
    #[test]
    #[ignore = "benchmark: prints timings"]
    fn id_index_deep_clone_cost() {
        let n: usize = std::env::var("KOSHA_BENCH_IDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2_000_000);
        let mut index = IdIndex::default();
        let (s1, s2) = (seg("seg-1"), seg("seg-2"));
        for i in 0..n {
            index.push(&format!("chunk-{i:032x}"), &s1, i as u32);
        }
        for i in (0..n).filter(|i| i % 3 != 0) {
            index.push(&format!("chunk-{i:032x}"), &s2, i as u32);
        }
        let shared = std::sync::Arc::new(index);
        let mut held = std::sync::Arc::clone(&shared);
        let started = std::time::Instant::now();
        std::sync::Arc::make_mut(&mut held).push("new", &s2, 0);
        let cloned = started.elapsed();
        let started = std::time::Instant::now();
        drop(held);
        let dropped = started.elapsed();
        let mut sole = shared;
        let started = std::time::Instant::now();
        std::sync::Arc::make_mut(&mut sole).push("new", &s2, 0);
        let in_place = started.elapsed();
        eprintln!(
            "id index of {n} ids: make_mut with a second holder {cloned:?} (deep clone), \
             dropping that clone {dropped:?}, make_mut as sole holder {in_place:?}"
        );
    }

    #[test]
    fn single_and_repeated_locations_keep_flush_order() {
        let mut index = IdIndex::new();
        index.push("a", &seg("s1"), 0);
        index.push("b", &seg("s1"), 1);
        index.push("a", &seg("s2"), 7);
        index.push("a", &seg("s3"), 2);

        let a: Vec<_> = index
            .get(&doc("a"))
            .map(|(s, q)| (s.0.clone(), q))
            .collect();
        assert_eq!(
            a,
            vec![("s1".into(), 0), ("s2".into(), 7), ("s3".into(), 2)]
        );
        let b: Vec<_> = index
            .get(&doc("b"))
            .map(|(s, q)| (s.0.clone(), q))
            .collect();
        assert_eq!(b, vec![("s1".into(), 1)]);
        assert_eq!(index.get(&doc("missing")).count(), 0);
        assert_eq!(index.len(), 2);
        assert!(index.contains(&doc("a")) && !index.contains(&doc("missing")));
    }

    #[test]
    fn newest_location_is_last_from_both_ends() {
        let mut index = IdIndex::new();
        index.push_segment(&seg("s1"), [("x", 3), ("y", 4)]);
        index.push_segment(&seg("s2"), [("x", 0)]);
        let newest = index.get(&doc("x")).next_back().unwrap();
        assert_eq!((newest.0 .0.as_str(), newest.1), ("s2", 0));
        let newest_y = index.get(&doc("y")).next_back().unwrap();
        assert_eq!((newest_y.0 .0.as_str(), newest_y.1), ("s1", 4));
    }

    #[test]
    fn retain_segments_drops_removed_locations_and_keeps_order() {
        let mut index = IdIndex::new();
        index.push_segment(&seg("s1"), [("a", 0), ("b", 1), ("c", 2)]);
        index.push_segment(&seg("s2"), [("a", 0), ("d", 1)]);
        index.push_segment(&seg("s3"), [("a", 4), ("b", 5)]);
        index.push_segment(&seg("empty"), []);
        assert!(index.covers(&seg("empty")));

        assert_eq!(index.retain_segments(|s| s.0 != "s1"), 1);
        assert!(!index.covers(&seg("s1")) && index.covers(&seg("s3")));
        let locs = |index: &IdIndex, id: &str| -> Vec<(String, u32)> {
            index.get(&doc(id)).map(|(s, q)| (s.0.clone(), q)).collect()
        };
        assert_eq!(locs(&index, "a"), vec![("s2".into(), 0), ("s3".into(), 4)]);
        assert_eq!(locs(&index, "b"), vec![("s3".into(), 5)]);
        assert!(!index.contains(&doc("c")));
        assert_eq!(locs(&index, "d"), vec![("s2".into(), 1)]);
        assert_eq!(index.segments.len(), 3);

        // A segment absorbed after the prune lands newest-last.
        index.push_segment(&seg("merged"), [("c", 0), ("b", 1)]);
        assert_eq!(
            locs(&index, "b"),
            vec![("s3".into(), 5), ("merged".into(), 1)]
        );
        assert_eq!(index.retain_segments(|_| true), 0);
        let mut covered: Vec<_> = index.covered().map(|s| s.0.clone()).collect();
        covered.sort();
        assert_eq!(covered, vec!["empty", "merged", "s2", "s3"]);
    }

    #[test]
    fn segment_ids_are_interned_once() {
        let mut index = IdIndex::new();
        for i in 0..1000u32 {
            index.push(&format!("id-{i}"), &seg("only"), i);
        }
        assert_eq!(index.segments.len(), 1);
        assert_eq!(std::mem::size_of::<Locs>(), 16);
    }
}
