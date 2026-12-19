//! Nibble lookup tables derived from the real Popcount4 kernel. The
//! floating-point LUT estimator is a separate quality baseline.
use super::super::{Kernel, RaBitQQuery};
use bytemuck::cast;
use wide::{u16x16, u16x8, u8x16};

pub(super) const BYTES: usize = 256;

#[repr(C, align(64))]
pub(super) struct Tile {
    codes: [[u8; 32]; BYTES],
    population: [u16; 32],
}

impl Tile {
    pub fn new() -> Self {
        Self {
            codes: [[0; 32]; BYTES],
            population: [0; 32],
        }
    }

    pub fn insert(&mut self, lane: usize, code: &[u8; BYTES]) {
        for (column, &byte) in self.codes.iter_mut().zip(code) {
            column[lane] = byte;
        }
        self.population[lane] = code.iter().map(|b| b.count_ones() as u16).sum();
    }
}

pub(super) struct Tables {
    lut: [[u8x16; 2]; BYTES],
    scale_q: f32,
    scale_x: f32,
    offset: f32,
}

impl Tables {
    pub fn new(query: &RaBitQQuery) -> Self {
        let Kernel::Popcount {
            planes,
            scale_q,
            scale_x,
            offset,
            ..
        } = &query.kernel
        else {
            panic!("packed scan requires Popcount4");
        };
        assert_eq!(planes.len() * 8, BYTES);
        let mut lut = [[u8x16::ZERO; 2]; BYTES];
        for (j, pair) in lut.iter_mut().enumerate() {
            for (h, table) in pair.iter_mut().enumerate() {
                let mut entries = [0u8; 16];
                for bit in 0..4 {
                    let shift = (j % 8) * 8 + h * 4 + bit;
                    let mut value = 0;
                    for (b, plane) in planes[j / 8].iter().enumerate() {
                        value |= (((plane >> shift) & 1) as u8) << b;
                    }
                    let base = 1 << bit;
                    for i in 0..base {
                        entries[base + i] = entries[i] + value;
                    }
                }
                *table = u8x16::new(entries);
            }
        }
        Self {
            lut,
            scale_q: *scale_q,
            scale_x: *scale_x,
            offset: *offset,
        }
    }

    /// Two shuffles per 16 lanes. Shifting a word can mix adjacent
    /// bytes, so mask *both* indices before the relaxed lookup.
    #[inline(always)]
    fn lookup(pair: [u8x16; 2], bytes: [u8; 16]) -> u8x16 {
        let mask = u8x16::splat(15);
        let high: u16x8 = cast(bytes);
        pair[0].swizzle_relaxed(u8x16::new(bytes) & mask)
            + pair[1].swizzle_relaxed(cast::<_, u8x16>(high >> 4) & mask)
    }

    fn sums(&self, tile: &Tile) -> [u16; 32] {
        // Two code bytes contribute at most 16 * 15 = 240 per byte
        // lane. Widen before accumulating 2048 * 15 = 30720.
        let mut accum = [u16x16::ZERO; 2];
        for i in (0..BYTES).step_by(2) {
            let a: [[u8; 16]; 2] = cast(tile.codes[i]);
            let b: [[u8; 16]; 2] = cast(tile.codes[i + 1]);
            for half in 0..2 {
                let partial =
                    Self::lookup(self.lut[i], a[half]) + Self::lookup(self.lut[i + 1], b[half]);
                accum[half] += u16x16::from(partial);
            }
        }
        cast(accum)
    }

    pub fn projections(&self, tile: &Tile) -> [f32; 32] {
        let sums = self.sums(tile);
        std::array::from_fn(|i| {
            self.scale_q * f32::from(sums[i]) + self.scale_x * f32::from(tile.population[i])
                - self.offset
        })
    }
}

#[test]
fn transposed_scores_match_popcount4() {
    use super::super::RaBitQEstimator;
    let mut rng = crate::DeterministicRng::new(598);
    assert_eq!(align_of::<Tile>(), 64);
    assert_eq!(size_of::<Tile>(), BYTES * 32 + 64);
    for round in 0..256 {
        let y: [f32; BYTES * 8] = std::array::from_fn(|i| match round {
            0 => 1.0,
            1 if i > 0 => 1.0,
            1 => 0.0,
            _ => rng.next_f32_range(-1.0, 1.0),
        });
        let q = RaBitQQuery::from_rotated(&y, RaBitQEstimator::Popcount4, 1.0);
        let tables = Tables::new(&q);
        assert_eq!(size_of_val(&tables.lut), 8192);
        let mut tile = Tile::new();
        let expected: [f32; 32] = std::array::from_fn(|i| {
            let code = match i {
                0 => [0; BYTES],
                1 => [255; BYTES],
                _ => std::array::from_fn(|_| rng.next_u64() as u8),
            };
            tile.insert(i, &code);
            q.quantized_ip(&code)
        });
        let scores = tables.projections(&tile);
        assert_eq!(scores.map(f32::to_bits), expected.map(f32::to_bits));
        if round == 1 {
            assert_eq!(tables.sums(&tile)[1], 2047 * 15);
        }
    }
}
