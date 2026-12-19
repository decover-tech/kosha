//! Test-only resident index experiment. See docs/packed-index.md.
//! One immutable segment, one centroid, cosine on normalized 1536-D inputs.
mod experiment;
mod fastscan;
mod filter;

use super::{encode_rabitq, RaBitQCode, RaBitQQuery, RaBitQRotation};
use crate::{dot, dot_i8, mean_vector, quantize_i8};
use fastscan::{Tables, Tile, BYTES};
use filter::{Mapping, Term};

const DIM: usize = 1536;
const K: usize = 60;
const SCREEN: usize = 512;

#[derive(Default)]
struct Precision {
    // Two signed i8 coordinates per pair of bytes. A cheap first pass
    // reads only the high column, using each interval's midpoint.
    high: Vec<[u8; DIM / 2]>,
    low: Vec<[u8; DIM / 2]>,
    scales: Vec<f32>,
}

impl Precision {
    fn push(&mut self, v: &[f32], buffer: &mut Vec<i8>) {
        self.scales.push(quantize_i8(v, buffer));
        let mut high = [0; DIM / 2];
        let mut low = [0; DIM / 2];
        for (i, &[a, b]) in buffer.as_chunks::<2>().0.iter().enumerate() {
            high[i] = (a as u8 & 0xf0) | (b as u8 >> 4);
            low[i] = ((a as u8) << 4) | (b as u8 & 0x0f);
        }
        self.high.push(high);
        self.low.push(low);
    }

    fn restore<const FULL: bool>(&self, row: usize, out: &mut [i8; DIM]) {
        for (i, &h) in self.high[row].iter().enumerate() {
            let l = if FULL { self.low[row][i] } else { 0x88 };
            out[2 * i] = ((h & 0xf0) | (l >> 4)) as i8;
            out[2 * i + 1] = ((h << 4) | (l & 15)) as i8;
        }
    }

    fn refine<const FULL: bool>(&self, q: &[f32], candidates: &mut [Candidate]) {
        let mut scratch = [0i8; DIM];
        for c in candidates {
            self.restore::<FULL>(c.row, &mut scratch);
            c.score = dot_i8(q, &scratch, self.scales[c.row]);
        }
    }
}

struct Index {
    mapping: Mapping,
    terms: [Term; 3],
    deleted: Vec<u128>,
    // The actual data, in vector order. An absent vector consumes no row.
    original: Vec<[f32; DIM]>,
    precision: Precision,
    metadata: Vec<RaBitQCode>,
    tiles: Vec<Tile>,
    centroid: Vec<f32>,
    // Independent document-order result columns. Read only for winners.
    ids: Vec<u64>,
    years: Vec<u16>,
}

#[derive(Clone, Copy)]
struct Candidate {
    row: usize,
    score: f32,
}

impl Candidate {
    fn best_first(&self, other: &Self) -> std::cmp::Ordering {
        other
            .score
            .total_cmp(&self.score)
            .then(self.row.cmp(&other.row))
    }
}

#[derive(Debug, PartialEq)]
struct Hit {
    id: u64,
    year: u16,
    frequency: u32,
    score: f32,
}

struct Scratch {
    lanes: Vec<u32>,
    candidates: Vec<Candidate>,
    hits: Vec<Hit>,
}

impl Scratch {
    fn new(rows: usize) -> Self {
        Self {
            lanes: vec![0; rows.div_ceil(32)],
            candidates: Vec::with_capacity(rows),
            hits: Vec::with_capacity(K),
        }
    }

    fn retain(&mut self, n: usize) {
        if self.candidates.len() > n {
            self.candidates
                .select_nth_unstable_by(n, Candidate::best_first);
            self.candidates.truncate(n);
        }
    }
}

type RowCodes = Vec<[u8; BYTES]>;
#[derive(Clone, Copy)]
enum Screen<'a> {
    // Row codes exist purely for the side-by-side comparison.
    Rows(&'a RaBitQQuery, &'a [[u8; BYTES]]),
    Packed(&'a Tables),
    Exhaustive,
}

impl Index {
    /// Build both layouts from the same Kosha encoder output. No inference
    /// from vector values, including genuine unit-axis vectors.
    fn build(
        mapping: Mapping,
        terms: [Term; 3],
        deleted: Vec<u128>,
        ids: Vec<u64>,
        years: Vec<u16>,
        vector: impl Fn(u32) -> [f32; DIM],
    ) -> (Self, RowCodes) {
        let original: Vec<_> = mapping.docs.iter().map(|&doc| vector(doc)).collect();
        let centroid = mean_vector(original.iter().map(|x| x.as_slice()), DIM);
        let mut tiles = Vec::new();
        let mut precision = Precision::default();
        let mut metadata = Vec::new();
        let mut reference = RowCodes::new();
        let rotation = RaBitQRotation::new(DIM);
        let mut bits = Vec::new();
        let mut quantized = Vec::new();
        for (i, v) in original.iter().enumerate() {
            if i % 32 == 0 {
                tiles.push(Tile::new());
            }
            metadata.push(encode_rabitq(&rotation, v, &centroid, &mut bits));
            let code = bits.as_slice().try_into().unwrap();
            tiles[i / 32].insert(i % 32, &code);
            reference.push(code);
            precision.push(v, &mut quantized);
        }
        (
            Self {
                mapping,
                terms,
                deleted,
                original,
                precision,
                metadata,
                tiles,
                centroid,
                ids,
                years,
            },
            reference,
        )
    }

    fn screen(&self, q: &[f32], allowed: &[u128], screen: Screen<'_>, work: &mut Scratch) {
        self.mapping
            .filter(&self.terms, allowed, &self.deleted, &mut work.lanes);
        work.candidates.clear();
        let center = dot(q, &self.centroid);
        for (tile, &mask) in work.lanes.iter().enumerate() {
            if mask == 0 {
                continue;
            }
            let scores = match screen {
                Screen::Packed(tables) => tables.projections(&self.tiles[tile]),
                _ => [0.; 32],
            };
            let mut live = mask;
            while live != 0 {
                let lane = live.trailing_zeros() as usize;
                live &= live - 1;
                let row = tile * 32 + lane;
                let score = match screen {
                    Screen::Rows(query, rows) => {
                        query.estimate(&self.metadata[row], &rows[row], center).0
                    }
                    Screen::Packed(_) => {
                        let code = &self.metadata[row];
                        if code.residual_norm == 0. {
                            center
                        } else {
                            center + code.residual_norm * scores[lane] / code.ip.max(super::MIN_IP)
                        }
                    }
                    Screen::Exhaustive => dot(q, &self.original[row]),
                };
                work.candidates.push(Candidate { row, score });
            }
        }
    }

    fn finish(&self, q: &[f32], screen: Screen<'_>, progressive: bool, work: &mut Scratch) {
        if !matches!(screen, Screen::Exhaustive) {
            work.retain(SCREEN);
            if progressive {
                self.precision.refine::<false>(q, &mut work.candidates);
                work.retain(256);
                self.precision.refine::<true>(q, &mut work.candidates);
                work.retain(96);
            }
            for c in &mut work.candidates {
                c.score = dot(q, &self.original[c.row]);
            }
        }
        work.retain(K);
        work.candidates.sort_unstable_by(Candidate::best_first);
        work.hits.clear();
        for hit in &work.candidates {
            let doc = self.mapping.docs[hit.row];
            work.hits.push(Hit {
                id: self.ids[doc as usize],
                year: self.years[doc as usize],
                frequency: self.terms[0].frequency(doc),
                score: hit.score,
            });
        }
    }
}
