//! Bounded-memory HyperLogLog++ cardinality sketch (#706).
//!
//! Uses an exact set up to `precision_threshold` (clamped to `40_000`, matching
//! Elasticsearch's `cardinality` aggregation) and promotes seamlessly to a
//! 14-bit HyperLogLog sketch (16,384 1-byte registers = 16 KiB, ~0.81% standard
//! error) when distinct values exceed the threshold. Supports lossless
//! cross-segment and cross-namespace merging.

use std::collections::BTreeSet;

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
    pub fn insert(&mut self, value: &str) {
        let h = hash64(value.as_bytes());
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

/// Exact-below-threshold, HLL-above-threshold distinct counter (#706).
#[derive(Debug, Clone)]
pub enum CardinalityState {
    Exact {
        set: BTreeSet<String>,
        threshold: usize,
    },
    Hll(Box<Hll>),
}

impl CardinalityState {
    pub fn with_threshold(threshold: usize) -> Self {
        let cap = threshold.min(MAX_EXACT_THRESHOLD);
        if cap == 0 {
            Self::Hll(Box::default())
        } else {
            Self::Exact {
                set: BTreeSet::new(),
                threshold: cap,
            }
        }
    }

    pub fn insert(&mut self, value: String) {
        match self {
            Self::Exact { set, threshold } => {
                set.insert(value);
                if set.len() > *threshold {
                    let mut hll = Box::<Hll>::default();
                    for item in set.iter() {
                        hll.insert(item);
                    }
                    *self = Self::Hll(hll);
                }
            }
            Self::Hll(hll) => hll.insert(&value),
        }
    }

    pub fn merge(&mut self, other: &Self) {
        let promote_exact = match (&mut *self, other) {
            (
                Self::Exact { set, threshold },
                Self::Exact {
                    set: other_set,
                    threshold: other_threshold,
                },
            ) => {
                let cap = (*threshold).min(*other_threshold);
                *threshold = cap;
                for item in other_set {
                    set.insert(item.clone());
                }
                if set.len() > cap {
                    let mut hll = Box::<Hll>::default();
                    for item in set.iter() {
                        hll.insert(item);
                    }
                    Some(hll)
                } else {
                    None
                }
            }
            (Self::Hll(a), Self::Hll(b)) => {
                a.merge(b);
                None
            }
            (Self::Hll(a), Self::Exact { set, .. }) => {
                for item in set {
                    a.insert(item);
                }
                None
            }
            (slot @ Self::Exact { .. }, Self::Hll(b)) => {
                let mut hll = b.clone();
                if let Self::Exact { set, .. } = slot {
                    for item in set.iter() {
                        hll.insert(item);
                    }
                }
                *slot = Self::Hll(hll);
                None
            }
        };
        if let Some(hll) = promote_exact {
            *self = Self::Hll(hll);
        }
    }

    pub fn count(&self) -> usize {
        match self {
            Self::Exact { set, .. } => set.len(),
            Self::Hll(hll) => hll.estimate(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_below_threshold_and_accurate_hll_above() {
        let mut s = CardinalityState::with_threshold(100);
        for i in 0..80 {
            s.insert(format!("v-{i}"));
        }
        assert!(matches!(s, CardinalityState::Exact { .. }));
        assert_eq!(s.count(), 80);

        // Exceed threshold -> promotes to HLL and stays within ~3% at 50k items.
        for i in 80..50_000 {
            s.insert(format!("v-{i}"));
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
            a.insert(format!("k-{i}"));
        }
        for i in 20..80 {
            b.insert(format!("k-{i}"));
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
}
