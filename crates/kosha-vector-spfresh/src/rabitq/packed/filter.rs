pub(super) use kosha_segment::packed_term::Term;
#[cfg(test)]
use kosha_segment::ScoringPosting;

// The safe wrapper is available only in a binary built for BMI2.
// Other builds visit the set bits of the presence mask in increasing order.
fn extract(bits: u64, mask: u64) -> u64 {
    #[cfg(all(target_arch = "x86_64", target_feature = "bmi2"))]
    {
        safe_arch::population_extract_u64(bits, mask)
    }
    #[cfg(not(all(target_arch = "x86_64", target_feature = "bmi2")))]
    {
        if mask == u64::MAX {
            return bits;
        }
        let mut left = mask;
        let mut out = 0;
        let mut dst = 1;
        while left != 0 {
            let bit = left & left.wrapping_neg();
            if bits & bit != 0 {
                out |= dst;
            }
            left &= left - 1;
            dst <<= 1;
        }
        out
    }
}

pub(super) struct Mapping {
    // Prefix rank for each 64-document word. Reverse lookup is one load
    // per winner, never a hash lookup per candidate.
    words: Vec<(u64, usize)>,
    pub docs: Vec<u32>,
}

impl Mapping {
    pub fn new(has_vector: &[bool]) -> Self {
        assert!(has_vector.len() <= u32::MAX as usize);
        let mut docs = Vec::new();
        let mut words = Vec::new();
        for (word, chunk) in has_vector.chunks(64).enumerate() {
            let base = docs.len();
            let mut mask = 0;
            for (bit, &present) in chunk.iter().enumerate() {
                if present {
                    docs.push((word * 64 + bit) as u32);
                    mask |= 1u64 << bit;
                }
            }
            words.push((mask, base));
        }
        Self { words, docs }
    }

    /// Evaluate (a AND b AND NOT c), with mandatory permissions and deletes.
    /// The prefix can be unaligned. A 64-bit result touches up to three
    /// 32-lane tiles, including the partial tile at the end of the segment.
    pub fn filter(&self, terms: &[Term; 3], allowed: &[u128], deleted: &[u128], dst: &mut [u32]) {
        let [a, b, c] = terms;
        dst.fill(0);
        for (block, pair) in self.words.chunks(2).enumerate() {
            let visible = allowed[block] & !deleted[block];
            if visible == 0 {
                continue;
            }
            let matches = a.present(block) & b.present(block) & !c.present(block) & visible;
            for (half, &(has, base)) in pair.iter().enumerate() {
                let bits = (matches >> (64 * half)) as u64;
                if bits & has == 0 {
                    continue;
                }
                let mut lanes = u128::from(extract(bits, has)) << (base % 32);
                let mut tile = base / 32;
                while lanes != 0 {
                    dst[tile] |= lanes as u32;
                    lanes >>= 32;
                    tile += 1;
                }
            }
        }
    }
}

#[test]
fn arbitrary_word_boundaries_and_padding() {
    let mut rng = crate::DeterministicRng::new(8912);
    for n in [
        0, 1, 31, 32, 33, 63, 64, 65, 127, 128, 129, 193, 4099, 2_097_152,
    ] {
        let present: Vec<_> = (0..n)
            .map(|i| (32..96).contains(&i) || rng.next_u64().is_multiple_of(7))
            .collect();
        let mapping = Mapping::new(&present);
        let list: Vec<_> = (0..n)
            .map(|i| ScoringPosting {
                doc_id: i as u32,
                term_frequency: 1,
            })
            .collect();
        let term = [
            Term::build(n, &list),
            Term::build(n, &list),
            Term::build(n, &[]),
        ];
        let mut mask = || {
            (0..n.div_ceil(128))
                .map(|_| (u128::from(rng.next_u64()) << 64) | u128::from(rng.next_u64()))
                .collect::<Vec<_>>()
        };
        let (allow, deleted) = (mask(), mask());
        let mut dst = vec![u32::MAX; mapping.docs.len().div_ceil(32)];
        mapping.filter(&term, &allow, &deleted, &mut dst);
        let mut expected = vec![0; dst.len()];
        let mut row = 0;
        for (d, &has) in present.iter().enumerate() {
            if has {
                assert_eq!(mapping.docs[row] as usize, d);
                if (allow[d / 128] & !deleted[d / 128]) >> (d % 128) & 1 != 0 {
                    expected[row / 32] |= 1 << (row % 32);
                }
                row += 1;
            }
        }
        assert_eq!(row, mapping.docs.len());
        assert_eq!(dst, expected);
    }
}
