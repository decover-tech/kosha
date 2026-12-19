//! 128-document blocks. Sparse offsets and dense overflow values are in
//! document order, so a set bit's rank also locates its full frequency.
use kosha_segment::ScoringPosting;

#[repr(C, align(64))]
#[derive(Default)]
struct Planes([u128; 4]);

enum Block {
    Empty,
    Sparse { start: u32, count: u8, values: u32 },
    Dense { slot: u32, values: u32 },
}

#[derive(Default)]
pub(super) struct Term {
    blocks: Vec<Block>,
    dense: Vec<Planes>,
    offsets: Vec<u8>,
    values: Vec<u32>,
}

impl Term {
    pub fn build(documents: usize, postings: &[ScoringPosting]) -> Self {
        assert!(documents <= u32::MAX as usize);
        assert!(postings.windows(2).all(|p| p[0].doc_id < p[1].doc_id));
        assert!(postings
            .iter()
            .all(|p| (p.doc_id as usize) < documents && p.term_frequency > 0));
        let mut term = Self::default();
        let mut rest = postings;
        for block in 0..documents.div_ceil(128) {
            let n = rest.partition_point(|p| p.doc_id as usize / 128 == block);
            let (rows, tail) = rest.split_at(n);
            rest = tail;
            let values = term.values.len() as u32;
            let spills = rows.iter().filter(|p| p.term_frequency >= 15).count();
            // One local offset and one u32 per sparse hit. Both encodings
            // have the same directory cost. Never saturate a frequency.
            term.blocks.push(if n == 0 {
                Block::Empty
            } else if 5 * n < size_of::<Planes>() + spills * 4 {
                let start = term.offsets.len() as u32;
                for p in rows {
                    term.offsets.push((p.doc_id % 128) as u8);
                    term.values.push(p.term_frequency);
                }
                Block::Sparse {
                    start,
                    count: n as u8,
                    values,
                }
            } else {
                let slot = term.dense.len() as u32;
                let mut planes = Planes::default();
                for p in rows {
                    let tf = p.term_frequency.min(15);
                    for (i, plane) in planes.0.iter_mut().enumerate() {
                        *plane |= u128::from((tf >> i) & 1) << (p.doc_id % 128);
                    }
                    if tf == 15 {
                        term.values.push(p.term_frequency);
                    }
                }
                term.dense.push(planes);
                Block::Dense { slot, values }
            });
        }
        term
    }

    fn present(&self, block: usize) -> u128 {
        match self.blocks[block] {
            Block::Empty => 0,
            Block::Sparse { start, count, .. } => self.offsets[start as usize..][..count as usize]
                .iter()
                .fold(0, |m, i| m | (1u128 << i)),
            Block::Dense { slot, .. } => {
                let [a, b, c, d] = self.dense[slot as usize].0;
                a | b | c | d
            }
        }
    }

    pub fn frequency(&self, doc: u32) -> u32 {
        let lane = doc % 128;
        match self.blocks[doc as usize / 128] {
            Block::Empty => 0,
            Block::Sparse {
                start,
                count,
                values,
            } => self.offsets[start as usize..][..count as usize]
                .binary_search(&(lane as u8))
                .map_or(0, |i| self.values[values as usize + i]),
            Block::Dense { slot, values } => {
                let planes = &self.dense[slot as usize].0;
                let tf = planes
                    .iter()
                    .enumerate()
                    .fold(0, |f, (i, p)| f | (((p >> lane) as u32 & 1) << i));
                if tf < 15 {
                    return tf;
                }
                let [a, b, c, d] = *planes;
                let rank = (a & b & c & d & ((1u128 << lane) - 1)).count_ones();
                self.values[(values + rank) as usize]
            }
        }
    }

    pub fn payload(&self) -> usize {
        self.blocks.len() * size_of::<Block>()
            + self.dense.len() * size_of::<Planes>()
            + self.offsets.len()
            + self.values.len() * 4
    }
}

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
fn frequency_and_membership_round_trip() {
    assert_eq!(size_of::<Planes>(), 64);
    assert_eq!(align_of::<Planes>(), 64);
    let tf = |doc: u32| match doc / 128 % 4 {
        0 => 0,
        1 if !doc.is_multiple_of(17) => 0,
        2 => doc % 19,
        _ => [14, 15, 16, 257, u32::MAX][doc as usize % 5],
    };
    let n = 131_077;
    let list: Vec<_> = (0..n)
        .filter(|&d| tf(d) > 0)
        .map(|d| ScoringPosting {
            doc_id: d,
            term_frequency: tf(d),
        })
        .collect();
    let term = Term::build(n as usize, &list);
    for d in 0..n {
        assert_eq!(term.frequency(d), tf(d));
        assert_eq!(
            term.present(d as usize / 128) & (1 << (d % 128)) != 0,
            tf(d) > 0
        );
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
