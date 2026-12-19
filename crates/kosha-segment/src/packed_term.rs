//! 128-document blocks. Sparse offsets and dense overflow values are in
//! document order, so a set bit's rank also locates its full frequency.
use crate::ScoringPosting;

#[repr(C, align(64))]
#[derive(Default)]
struct Planes([u128; 4]);

enum Block {
    Empty,
    Sparse { start: u32, count: u8, values: u32 },
    Dense { slot: u32, values: u32 },
}

#[derive(Default)]
pub struct Term {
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

    pub fn present(&self, block: usize) -> u128 {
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

    /// Backing allocations, including unused capacity, for the replay limit.
    pub fn allocated_bytes(&self) -> usize {
        self.blocks.capacity() * size_of::<Block>()
            + self.dense.capacity() * size_of::<Planes>()
            + self.offsets.capacity()
            + self.values.capacity() * 4
    }

    pub fn payload(&self) -> usize {
        self.blocks.len() * size_of::<Block>()
            + self.dense.len() * size_of::<Planes>()
            + self.offsets.len()
            + self.values.len() * 4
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
