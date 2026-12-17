//! Bounded-memory HyperLogLog++ cardinality sketch (#706).
//!
//! Uses an exact set up to `precision_threshold` (clamped to `40_000`, matching
//! Elasticsearch's `cardinality` aggregation) and promotes seamlessly to a
//! 14-bit HyperLogLog sketch (16,384 1-byte registers = 16 KiB, ~0.81% standard
//! error) when distinct values exceed the threshold. Supports lossless
//! cross-segment and cross-namespace merging.

use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// One hash per distinct value per candidate column, shared by sibling
/// buckets and across merges. Compare the actual bytes on hash collisions
/// so the exact regime remains exact.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Key {
    hash: u64,
    text: Arc<str>,
}

impl Key {
    pub fn new(text: &str) -> Self {
        Self {
            hash: hash64(text.as_bytes()),
            text: Arc::from(text),
        }
    }

    pub fn len(&self) -> usize {
        self.text.len()
    }
}

impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

const HLL_P: u32 = 14;
const HLL_M: usize = 1 << HLL_P; // 16,384 registers = 16 KiB
const MAX_EXACT_THRESHOLD: usize = 40_000;

/// Deterministic 64-bit hash (FNV-1a + SplitMix64 avalanche finalizer).
#[inline]
fn hash64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

#[derive(Debug, Clone)]
pub struct Hll {
    registers: [u8; HLL_M],
}

impl Default for Hll {
    fn default() -> Self {
        Self {
            registers: [0u8; HLL_M],
        }
    }
}

impl Hll {
    #[inline]
    fn insert_hash(&mut self, h: u64) {
        let idx = (h >> (64 - HLL_P)) as usize;
        // Leading zeros in the remaining (64 - HLL_P) bits, plus 1.
        let rest = (h << HLL_P) | (1u64 << (HLL_P - 1));
        let rank = (rest.leading_zeros() as u8).saturating_add(1);
        if rank > self.registers[idx] {
            self.registers[idx] = rank;
        }
    }

    pub fn merge(&mut self, other: &Self) {
        for (a, &b) in self.registers.iter_mut().zip(other.registers.iter()) {
            if b > *a {
                *a = b;
            }
        }
    }

    pub fn estimate(&self) -> usize {
        let m = HLL_M as f64;
        // Standard HLL alpha_m for m >= 128.
        let alpha = 0.7213 / (1.0 + 1.079 / m);
        let mut sum = 0.0f64;
        let mut zeros = 0usize;
        for &r in &self.registers {
            if r == 0 {
                zeros += 1;
            }
            sum += 2.0f64.powi(-(i32::from(r)));
        }
        let raw = alpha * m * m / sum;
        // Small-range linear counting correction when empty registers remain.
        let est = if raw <= 2.5 * m && zeros > 0 {
            m * (m / zeros as f64).ln()
        } else {
            raw
        };
        est.round().max(0.0) as usize
    }
}

/// A scalar string column owns the original bytes. Keep just a precomputed
/// hash and a dictionary ordinal per selected value. Sibling buckets share
/// the dictionary and never need a reader, row ids or a document store.
#[derive(Debug)]
pub(super) struct Dictionary {
    column: Arc<kosha_segment::filter_columns::FilterColumn>,
    ords: Box<[u32]>,
    hashes: Box<[u64]>,
}

impl Dictionary {
    pub(super) fn new(
        column: Arc<kosha_segment::filter_columns::FilterColumn>,
        ords: Vec<u32>,
    ) -> Self {
        let kosha_segment::filter_columns::FilterColumn::String(c) = column.as_ref() else {
            unreachable!()
        };
        let hashes = ords.iter().map(|&o| hash64(c.term(o).as_bytes())).collect();
        Self {
            column,
            ords: ords.into_boxed_slice(),
            hashes,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.ords.len()
    }

    fn text(&self, id: u32) -> &str {
        let kosha_segment::filter_columns::FilterColumn::String(c) = self.column.as_ref() else {
            unreachable!()
        };
        c.term(self.ords[id as usize])
    }

    pub(super) fn key(&self, id: u32) -> Key {
        Key {
            hash: self.hashes[id as usize],
            text: self.text(id).into(),
        }
    }
}

#[derive(Debug)]
pub struct Part {
    dict: Arc<Dictionary>,
    ids: Box<[u32]>,
}

impl Part {
    fn add_to(&self, h: &mut Hll) {
        for &id in &self.ids {
            h.insert_hash(self.dict.hashes[id as usize]);
        }
    }
}

/// Exact-below-threshold, HLL-above-threshold distinct counter (#706).
#[derive(Debug, Clone)]
pub enum CardinalityState {
    Exact {
        set: HashSet<Key>,
        threshold: usize,
    },
    Hll(Box<Hll>),
    Packed {
        parts: Vec<Arc<Part>>,
        threshold: usize,
    },
}

impl CardinalityState {
    pub fn with_threshold(threshold: usize) -> Self {
        let cap = threshold.min(MAX_EXACT_THRESHOLD);
        if cap == 0 {
            Self::Hll(Box::default())
        } else {
            Self::Exact {
                set: HashSet::new(),
                threshold: cap,
            }
        }
    }

    /// The caller has already deduplicated these ordinals. Skip building
    /// (and immediately discarding) an exact set when it would overflow.
    pub fn from_unique<'a>(threshold: usize, keys: impl ExactSizeIterator<Item = &'a Key>) -> Self {
        let threshold = threshold.min(MAX_EXACT_THRESHOLD);
        if threshold == 0 || keys.len() > threshold {
            let mut h = Box::<Hll>::default();
            for key in keys {
                h.insert_hash(key.hash);
            }
            Self::Hll(h)
        } else {
            Self::Exact {
                set: keys.cloned().collect(),
                threshold,
            }
        }
    }

    pub(super) fn from_ids(
        dict: &Arc<Dictionary>,
        threshold: usize,
        ids: impl ExactSizeIterator<Item = u32>,
    ) -> Self {
        let threshold = threshold.min(MAX_EXACT_THRESHOLD);
        if threshold == 0 || ids.len() > threshold {
            let mut h = Box::<Hll>::default();
            for id in ids {
                h.insert_hash(dict.hashes[id as usize]);
            }
            return Self::Hll(h);
        }
        Self::Packed {
            parts: vec![Arc::new(Part {
                dict: dict.clone(),
                ids: ids.collect(),
            })],
            threshold,
        }
    }

    pub(super) fn summary_bytes(&self, seen: &mut HashSet<usize>) -> usize {
        match self {
            Self::Hll(h) => std::mem::size_of_val(&**h),
            Self::Exact { set, .. } => {
                set.capacity() * 64 + set.iter().map(|k| k.len() + 32).sum::<usize>()
            }
            Self::Packed { parts, .. } => parts
                .iter()
                .map(|p| {
                    // The original filter column is already charged to the reader.
                    let shared = if seen.insert(Arc::as_ptr(&p.dict) as usize) {
                        128 + 12 * p.dict.len()
                    } else {
                        0
                    };
                    shared + 128 + 4 * p.ids.len()
                })
                .sum(),
        }
    }

    // Mixed representations (e.g. an older, row-based segment).
    fn unpack(&mut self) {
        if let Self::Packed { parts, threshold } = self {
            let mut out = Self::with_threshold(*threshold);
            for part in parts {
                for &id in &part.ids {
                    out.insert(&part.dict.key(id));
                }
            }
            *self = out;
        }
    }

    pub fn insert(&mut self, value: &Key) {
        self.unpack();
        match self {
            Self::Exact { set, threshold } => {
                set.insert(value.clone());
                if set.len() > *threshold {
                    self.promote();
                }
            }
            Self::Hll(hll) => hll.insert_hash(value.hash),
            Self::Packed { .. } => unreachable!(),
        }
    }

    fn promote(&mut self) {
        if let Self::Exact { set, .. } = self {
            let mut hll = Box::<Hll>::default();
            for item in set.iter() {
                hll.insert_hash(item.hash);
            }
            *self = Self::Hll(hll);
        }
    }

    /// Consume partials during segment reduction. Overlap between segments
    /// must count once, even if the *sum* of their sizes exceeds the cap.
    pub fn merge_owned(&mut self, mut other: Self) {
        if let (Self::Exact { set: a, .. }, Self::Exact { set: b, .. }) = (&*self, &other) {
            if a.len() < b.len() {
                std::mem::swap(self, &mut other);
            }
        }
        match (&mut *self, other) {
            (
                Self::Exact { set, threshold },
                Self::Exact {
                    set: rhs,
                    threshold: cap,
                },
            ) => {
                *threshold = (*threshold).min(cap);
                let mut keys = rhs.into_iter();
                while set.len() <= *threshold {
                    let Some(k) = keys.next() else { return };
                    set.insert(k);
                }
                self.promote();
                if let Self::Hll(h) = self {
                    for k in keys {
                        h.insert_hash(k.hash);
                    }
                }
            }
            (
                Self::Packed { parts, threshold },
                Self::Packed {
                    parts: mut rhs,
                    threshold: cap,
                },
            ) => {
                *threshold = (*threshold).min(cap);
                parts.append(&mut rhs);
            }
            (Self::Packed { parts, .. }, Self::Hll(mut h)) => {
                for part in parts {
                    part.add_to(&mut h);
                }
                *self = Self::Hll(h);
            }
            (Self::Hll(h), Self::Packed { parts, .. }) => {
                for part in parts {
                    part.add_to(h);
                }
            }
            (_, mut rhs @ Self::Packed { .. }) | (Self::Packed { .. }, mut rhs) => {
                self.unpack();
                rhs.unpack();
                self.merge_owned(rhs);
            }
            (Self::Hll(a), Self::Hll(b)) => a.merge(&b),
            (Self::Hll(a), Self::Exact { set, .. }) => {
                for k in set {
                    a.insert_hash(k.hash);
                }
            }
            (Self::Exact { set, .. }, Self::Hll(mut b)) => {
                for k in set.iter() {
                    b.insert_hash(k.hash);
                }
                *self = Self::Hll(b);
            }
        }
    }

    pub fn merge(&mut self, other: &Self) {
        self.merge_owned(other.clone());
    }

    pub fn count(&self) -> usize {
        match self {
            Self::Exact { set, .. } => set.len(),
            Self::Hll(hll) => hll.estimate(),
            Self::Packed { parts, threshold } => {
                if parts.len() == 1 && parts[0].ids.len() <= *threshold {
                    return parts[0].ids.len();
                }
                // Only compare text on a matching hash. Distinct values can
                // overlap across segments, so never promote based on the sum.
                let mut seen = rustc_hash::FxHashMap::default();
                seen.reserve(
                    parts
                        .iter()
                        .map(|p| p.ids.len())
                        .sum::<usize>()
                        .min(*threshold + 1),
                );
                for p in parts {
                    for &id in &p.ids {
                        if let Some((other, prev)) =
                            seen.insert(p.dict.hashes[id as usize], (&p.dict, id))
                        {
                            if other.text(prev) != p.dict.text(id) {
                                let mut exact = self.clone();
                                exact.unpack();
                                return exact.count();
                            }
                        }
                        if seen.len() > *threshold {
                            let mut h = Box::<Hll>::default();
                            for part in parts {
                                part.add_to(&mut h);
                            }
                            return h.estimate();
                        }
                    }
                }
                seen.len()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_union_matches_unpacked_with_overlap_collisions_and_promotion() {
        use kosha_segment::filter_columns::{FilterColumn, StringColumn};
        let dictionary = |values: &[&str]| {
            let rows: Vec<_> = values
                .iter()
                .enumerate()
                .map(|(i, s)| (i as u32, s.to_string()))
                .collect();
            let col = StringColumn::from_entries(&rows).unwrap();
            Arc::new(Dictionary::new(
                Arc::new(FilterColumn::String(col)),
                (0..rows.len() as u32).collect(),
            ))
        };
        let left = dictionary(&["a", "b", "c"]);
        let right = dictionary(&["b", "c", "d"]);
        for limit in [0, 2, 3, 4, 5] {
            let mut union = CardinalityState::from_ids(&left, limit, 0..3);
            union.merge_owned(CardinalityState::from_ids(&right, limit, 0..3));
            let mut expected = CardinalityState::with_threshold(limit);
            for v in ["a", "b", "c", "d"] {
                expected.insert(&Key::new(v));
            }
            assert_eq!(union.count(), expected.count());
            union.merge_owned(CardinalityState::from_unique(limit, [Key::new("e")].iter()));
            expected.insert(&Key::new("e"));
            assert_eq!(union.count(), expected.count());
        }
        let mut collision = dictionary(&["different"]);
        Arc::get_mut(&mut collision).unwrap().hashes[0] = left.hashes[0];
        let mut union = CardinalityState::from_ids(&left, 10, 0..3);
        union.merge_owned(CardinalityState::from_ids(&collision, 10, 0..1));
        assert_eq!(union.count(), 4);
    }

    #[test]
    fn exact_below_threshold_and_accurate_hll_above() {
        let mut s = CardinalityState::with_threshold(100);
        for i in 0..80 {
            s.insert(&Key::new(&format!("v-{i}")));
        }
        assert!(matches!(s, CardinalityState::Exact { .. }));
        assert_eq!(s.count(), 80);

        // Exceed threshold -> promotes to HLL and stays within ~3% at 50k items.
        for i in 80..50_000 {
            s.insert(&Key::new(&format!("v-{i}")));
        }
        assert!(matches!(s, CardinalityState::Hll(_)));
        let est = s.count() as f64;
        let rel_err = (est - 50_000.0).abs() / 50_000.0;
        assert!(
            rel_err < 0.03,
            "HLL estimate {est} too far from 50000 (err={rel_err:.4})"
        );
    }

    #[test]
    fn merges_exact_and_hll_across_segments() {
        let mut a = CardinalityState::with_threshold(50);
        let mut b = CardinalityState::with_threshold(50);
        for i in 0..40 {
            a.insert(&Key::new(&format!("k-{i}")));
        }
        for i in 20..80 {
            b.insert(&Key::new(&format!("k-{i}")));
        }
        a.merge(&b);
        // 80 distinct items > threshold 50 -> promoted to HLL cleanly.
        assert!(matches!(a, CardinalityState::Hll(_)));
        let est = a.count();
        assert!(
            (70..=90).contains(&est),
            "merged estimate {est} out of range"
        );
    }

    #[test]
    fn exact_merge_checks_values_and_overlapping_sets_before_promoting() {
        let keys: Vec<_> = (0..7).map(|i| Key::new(&format!("doc-{i}"))).collect();
        let mut a = CardinalityState::from_unique(6, keys[..3].iter());
        a.merge_owned(CardinalityState::from_unique(6, keys[1..6].iter()));
        assert!(matches!(a, CardinalityState::Exact { .. }));
        assert_eq!(a.count(), 6);
        let mut collision = keys[0].clone();
        collision.text = Arc::from("different text");
        let mut c = CardinalityState::with_threshold(2);
        c.insert(&keys[0]);
        c.insert(&collision);
        assert_eq!(c.count(), 2);
        let reference = CardinalityState::from_unique(6, keys.iter());
        a.merge_owned(CardinalityState::from_unique(6, keys[3..].iter()));
        let (CardinalityState::Hll(a), CardinalityState::Hll(b)) = (a, reference) else {
            panic!("expected promotion")
        };
        assert_eq!(a.registers, b.registers);
    }
}
