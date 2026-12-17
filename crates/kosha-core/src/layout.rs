//! G2 phase B: clustering sort keys and per-segment placement tags.
//!
//! A namespace with a clustering key ([`crate::LayoutConfig`]) orders rows by
//! a **sort key** computed here from a document's fields. The sort key is a
//! byte string compared lexicographically:
//!
//! - **Single** (one key column): the column's *column image* (below).
//! - **Z-order** (2..=4 columns): the bits of one 8-byte order-preserving
//!   image per column, interleaved most significant first.
//!
//! The key of a row depends only on the row and the namespace's layout epoch
//! (its key columns, curve and stored quantiles), never on other rows, so it
//! is stable across merges.
//!
//! Sorting changes only which rows share a segment. Pruning stays exact
//! because it reads the per-column bounds (`ManifestEntry::key_bounds`),
//! never the sort key; the key range in [`LevelTag`] is used only by the
//! compaction planner to keep a level's segments non-overlapping.

use serde::{Deserialize, Serialize};

use crate::{base_field_name, Field, FieldType};

/// Longest string prefix a column image keeps. Rows equal in their first
/// 64 bytes sort as ties (ties never break correctness: a key boundary cut
/// just keeps them together). 64 B is the bound `KeyColumnBounds` strings
/// use, so the persisted key range stays the same order of size.
pub const COLUMN_IMAGE_MAX_STRING: usize = 64;

/// Quantile buckets per Z-order column = 2^this. 6 bits per column give 64
/// buckets; with 2..=4 columns that is 4K..16M cells, far above the
/// segment counts a namespace reaches (Haven: 776), so bucket resolution
/// never limits how finely a level can be cut, while the stored bounds stay
/// small (63 bounds x <= 33 B x <= 4 columns ~ 8 KB worst case per layout).
pub const QUANTILE_BUCKET_BITS: u32 = 6;
/// Bounds stored per quantile-normalised column (buckets - 1).
pub const QUANTILE_BOUNDS: usize = (1 << QUANTILE_BUCKET_BITS) - 1;
/// Column-image bytes a stored quantile bound keeps (tag + 32 B). Longer
/// values are compared on this prefix, which keeps the bucket function
/// monotone (see [`ZImage::image`]).
pub const QUANTILE_BOUND_BYTES: usize = 33;
/// Reservoir size per column when sampling quantiles at a rewrite: 16
/// samples per bound, enough for the 1/64 buckets to be within a few
/// percent of equal (binomial sd ~ 1/sqrt(16) of a bucket's share).
pub const QUANTILE_SAMPLES: usize = 16 * (QUANTILE_BOUNDS + 1);

const TAG_INT: u8 = 0x10;
const TAG_FLOAT: u8 = 0x20;
const TAG_STRING: u8 = 0x30;
const TAG_MISSING: u8 = 0xFF;

/// Space-filling curve of a layout key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyCurve {
    /// The first key column's value (extra columns only get bounds).
    Single,
    /// Bit-interleaved images of every key column (2..=4).
    ZOrder,
}

impl KeyCurve {
    /// The curve a layout gets when none is stated: one column sorts by its
    /// value, several by Z-order.
    pub fn derived(columns: usize) -> Self {
        if columns <= 1 {
            KeyCurve::Single
        } else {
            KeyCurve::ZOrder
        }
    }
}

/// Quantile bounds of one key column, sampled from the data when a layout
/// epoch's first rewrite ran. Hex-encoded column images, ascending.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyQuantiles {
    pub column: String,
    pub bounds: Vec<String>,
}

/// Where a segment sits in its namespace's clustered layout: the layout
/// epoch its rows were sorted under, its level (0 = a flush, overlapping;
/// 1.. = one sorted run each, segments non-overlapping) and its sort-key
/// range (inclusive). Persisted as `lv` in the manifest entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LevelTag {
    #[serde(rename = "e")]
    pub epoch: u32,
    #[serde(rename = "l")]
    pub level: u8,
    #[serde(rename = "lo", with = "hex_bytes")]
    pub lo: Vec<u8>,
    #[serde(rename = "hi", with = "hex_bytes")]
    pub hi: Vec<u8>,
}

impl LevelTag {
    /// Whether the inclusive key ranges of `self` and `other` intersect.
    pub fn overlaps(&self, other: &LevelTag) -> bool {
        self.lo <= other.hi && other.lo <= self.hi
    }

    /// Whether `[lo, hi]` intersects this tag's range.
    pub fn overlaps_range(&self, lo: &[u8], hi: &[u8]) -> bool {
        self.lo.as_slice() <= hi && lo <= self.hi.as_slice()
    }
}

pub(crate) mod hex_bytes {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&super::to_hex(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let raw = String::deserialize(d)?;
        super::from_hex(&raw).ok_or_else(|| serde::de::Error::custom("invalid hex key"))
    }
}

pub fn to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

pub fn from_hex(raw: &str) -> Option<Vec<u8>> {
    if !raw.len().is_multiple_of(2) {
        return None;
    }
    (0..raw.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(raw.get(i..i + 2)?, 16).ok())
        .collect()
}

/// The order-preserving image of one key column's value in `fields`:
/// a type tag, then
/// - integers and dates (epoch ms): big-endian `i ^ i64::MIN` (8 B);
/// - floats: IEEE total-order bits (8 B);
/// - everything else (keyword, text, uuid, boolean): the first
///   [`COLUMN_IMAGE_MAX_STRING`] bytes;
/// - missing: `[0xFF]`, which sorts after every value ("nulls last").
///
/// The first field whose base name is `column` decides (a list value's
/// first element, as stored).
pub fn column_image(fields: &[Field], column: &str, out: &mut Vec<u8>) {
    let field = fields
        .iter()
        .find(|f| base_field_name(&f.name) == column && f.name == column)
        .or_else(|| fields.iter().find(|f| base_field_name(&f.name) == column));
    let Some(field) = field else {
        out.push(TAG_MISSING);
        return;
    };
    let value = field.value.trim();
    match field.field_type {
        FieldType::Integer => {
            if let Ok(i) = value.parse::<i64>() {
                push_int(out, i);
                return;
            }
        }
        FieldType::Float => {
            if let Ok(f) = value.parse::<f64>() {
                if !f.is_nan() {
                    out.push(TAG_FLOAT);
                    let bits = f.to_bits();
                    let ordered = if bits >> 63 == 1 {
                        !bits
                    } else {
                        bits | (1 << 63)
                    };
                    out.extend_from_slice(&ordered.to_be_bytes());
                    return;
                }
            }
        }
        FieldType::Date => {
            if let Some(ms) =
                crate::datetime::parse_epoch_millis(value).or_else(|| value.parse::<i64>().ok())
            {
                push_int(out, ms);
                return;
            }
        }
        _ => {}
    }
    if value.is_empty() {
        out.push(TAG_MISSING);
        return;
    }
    out.push(TAG_STRING);
    let bytes = value.as_bytes();
    out.extend_from_slice(&bytes[..bytes.len().min(COLUMN_IMAGE_MAX_STRING)]);
}

fn push_int(out: &mut Vec<u8>, i: i64) {
    out.push(TAG_INT);
    out.extend_from_slice(&((i as u64) ^ (1u64 << 63)).to_be_bytes());
}

/// Reduce one column image to 8 order-preserving bytes for Z-order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ZImage {
    /// The 8 bytes after the tag, zero padded (missing = all ones).
    Raw,
    /// Quantile normalised: the top [`QUANTILE_BUCKET_BITS`] bits are the
    /// bucket among `bounds`; the rest are the value's bytes after the
    /// prefix shared by the bucket's two bounds. Every value in a bucket
    /// has that prefix (lexicographic order), so the image is monotone, and
    /// a long shared prefix (one email domain, `doc-0000…` ids) no longer
    /// eats the 8 bytes.
    Quantiles(Vec<Vec<u8>>),
}

impl ZImage {
    pub fn image(&self, col: &[u8]) -> u64 {
        if col.first() == Some(&TAG_MISSING) {
            return u64::MAX;
        }
        match self {
            ZImage::Raw => first_u64(col.get(1..).unwrap_or(&[])),
            ZImage::Quantiles(bounds) => {
                let probe = &col[..col.len().min(QUANTILE_BOUND_BYTES)];
                let bucket = bounds.partition_point(|b| b.as_slice() <= probe);
                let lo: &[u8] = if bucket == 0 {
                    &[]
                } else {
                    &bounds[bucket - 1]
                };
                let hi: &[u8] = bounds.get(bucket).map_or(&[], Vec::as_slice);
                let shared = if bucket == 0 || bucket == bounds.len() {
                    // Open-ended edge bucket: only the tag is known shared
                    // when both sides exist; keep the value's own bytes.
                    0
                } else {
                    lo.iter().zip(hi).take_while(|(a, b)| a == b).count()
                };
                let rest = first_u64(col.get(shared..).unwrap_or(&[]));
                ((bucket as u64) << (64 - QUANTILE_BUCKET_BITS)) | (rest >> QUANTILE_BUCKET_BITS)
            }
        }
    }
}

fn first_u64(bytes: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let n = bytes.len().min(8);
    buf[..n].copy_from_slice(&bytes[..n]);
    u64::from_be_bytes(buf)
}

/// A namespace's resolved sort key for one layout epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortKeySpec {
    pub epoch: u32,
    pub columns: Vec<String>,
    pub curve: KeyCurve,
    /// One per column for Z-order.
    pub images: Vec<ZImage>,
}

impl SortKeySpec {
    /// The spec of `layout`, `None` when it has no usable key.
    pub fn from_layout(layout: &crate::LayoutConfig) -> Option<Self> {
        let columns = layout.key_columns();
        if columns.is_empty() {
            return None;
        }
        let curve = layout
            .curve
            .unwrap_or_else(|| KeyCurve::derived(columns.len()));
        let images = columns
            .iter()
            .map(|c| {
                layout
                    .quantiles
                    .as_ref()
                    .and_then(|qs| qs.iter().find(|q| &q.column == c))
                    .and_then(|q| {
                        q.bounds
                            .iter()
                            .map(|b| from_hex(b))
                            .collect::<Option<Vec<_>>>()
                    })
                    // Sampled (even with no bounds: too few distinct
                    // values) means "do not sample again for this epoch".
                    .map_or(ZImage::Raw, ZImage::Quantiles)
            })
            .collect();
        Some(Self {
            epoch: layout.epoch,
            columns,
            curve,
            images,
        })
    }

    /// Whether this spec needs quantiles it does not have yet (Z-order with
    /// a raw column).
    pub fn wants_quantiles(&self) -> bool {
        self.curve == KeyCurve::ZOrder && self.images.contains(&ZImage::Raw)
    }

    /// The sort key of a document, written into `out` (cleared first).
    pub fn sort_key_into(&self, fields: &[Field], out: &mut Vec<u8>) {
        let mut blob = Vec::with_capacity(self.columns.len() * 16);
        self.column_images_into(fields, &mut blob);
        self.key_from_images(&blob, out);
    }

    /// Every key column's image of `fields`, each as `[len u8][bytes]`
    /// (images are at most 65 bytes): what a key is computed from, kept so
    /// a rewrite can read each document once, sample quantiles from the
    /// images and only then compute keys.
    pub fn column_images_into(&self, fields: &[Field], blob: &mut Vec<u8>) {
        blob.clear();
        let k = match self.curve {
            KeyCurve::Single => 1,
            KeyCurve::ZOrder => self.columns.len().min(crate::MAX_LAYOUT_KEY_COLUMNS),
        };
        let mut col = Vec::with_capacity(COLUMN_IMAGE_MAX_STRING + 1);
        for column in self.columns.iter().take(k) {
            col.clear();
            column_image(fields, column, &mut col);
            blob.push(col.len() as u8);
            blob.extend_from_slice(&col);
        }
    }

    /// The sort key of a document from its [`Self::column_images_into`]
    /// blob: the same key as [`Self::sort_key_into`] on its fields.
    pub fn key_from_images(&self, blob: &[u8], out: &mut Vec<u8>) {
        out.clear();
        let mut imgs = [0u64; crate::MAX_LAYOUT_KEY_COLUMNS];
        let mut k = 0;
        for (i, col) in images_of(blob).enumerate() {
            match self.curve {
                KeyCurve::Single => {
                    out.extend_from_slice(col);
                    return;
                }
                KeyCurve::ZOrder => {
                    imgs[i] = self.images[i].image(col);
                    k = i + 1;
                }
            }
        }
        interleave(&imgs[..k], out);
    }

    pub fn sort_key(&self, fields: &[Field]) -> Vec<u8> {
        let mut out = Vec::new();
        self.sort_key_into(fields, &mut out);
        out
    }
}

/// Interleave the bits of `imgs`, most significant first: bit `b` of
/// column `c` lands at position `b * k + c` of the 64k-bit output.
pub fn interleave(imgs: &[u64], out: &mut Vec<u8>) {
    let k = imgs.len();
    let total = 64 * k;
    let start = out.len();
    out.resize(start + total / 8, 0);
    for bit in 0..64 {
        for (c, img) in imgs.iter().enumerate() {
            if (img >> (63 - bit)) & 1 == 1 {
                let pos = bit * k + c;
                out[start + pos / 8] |= 0x80 >> (pos % 8);
            }
        }
    }
}

/// The column images of a [`SortKeySpec::column_images_into`] blob.
pub fn images_of(blob: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut at = 0usize;
    std::iter::from_fn(move || {
        let len = *blob.get(at)? as usize;
        let image = blob.get(at + 1..at + 1 + len)?;
        at += 1 + len;
        Some(image)
    })
}

/// Reservoir sampler of column images for quantile bounds (Algorithm R
/// with a deterministic xorshift so a rewrite is reproducible).
#[derive(Debug, Clone)]
pub struct QuantileSampler {
    seen: u64,
    rng: u64,
    samples: Vec<Vec<Vec<u8>>>,
}

impl QuantileSampler {
    pub fn new(columns: usize) -> Self {
        Self {
            seen: 0,
            rng: 0x9E37_79B9_7F4A_7C15,
            samples: vec![Vec::new(); columns],
        }
    }

    fn next(&mut self) -> u64 {
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng = x;
        x
    }

    /// Offer one document's columns.
    pub fn offer(&mut self, spec: &SortKeySpec, fields: &[Field]) {
        let mut blob = Vec::new();
        spec.column_images_into(fields, &mut blob);
        self.offer_images(&blob);
    }

    /// [`Self::offer`] from a [`SortKeySpec::column_images_into`] blob.
    pub fn offer_images(&mut self, blob: &[u8]) {
        self.seen += 1;
        let slot = if self.seen as usize <= QUANTILE_SAMPLES {
            Some(self.seen as usize - 1)
        } else {
            let r = self.next() % self.seen;
            (r < QUANTILE_SAMPLES as u64).then_some(r as usize)
        };
        let Some(slot) = slot else {
            return;
        };
        for (i, image) in images_of(blob).enumerate().take(self.samples.len()) {
            let mut col = image.to_vec();
            if col.first() == Some(&TAG_MISSING) {
                // Missing values sort last on their own; they never need a
                // bucket.
                col.clear();
            }
            col.truncate(QUANTILE_BOUND_BYTES);
            let s = &mut self.samples[i];
            if slot < s.len() {
                s[slot] = col;
            } else {
                s.push(col);
            }
        }
    }

    /// The quantile bounds per column (hex), `QUANTILE_BOUNDS` at most,
    /// distinct and ascending. Columns with fewer than two distinct sampled
    /// values get none (raw images serve them as well).
    pub fn quantiles(&self, spec: &SortKeySpec) -> Vec<KeyQuantiles> {
        spec.columns
            .iter()
            .zip(&self.samples)
            .map(|(column, samples)| {
                let mut s: Vec<&Vec<u8>> = samples.iter().filter(|c| !c.is_empty()).collect();
                s.sort();
                s.dedup();
                let bounds: Vec<String> = if s.len() < 2 {
                    Vec::new()
                } else {
                    // The sampled minimum and maximum are bounds too, so
                    // the two inner edge buckets also get a shared prefix;
                    // only values outside the sample fall in the open
                    // buckets.
                    let m = QUANTILE_BOUNDS.min(s.len());
                    let mut out: Vec<String> = (0..m)
                        .map(|j| to_hex(s[j * (s.len() - 1) / (m - 1)]))
                        .collect();
                    out.dedup();
                    out
                };
                KeyQuantiles {
                    column: column.clone(),
                    bounds,
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kw(name: &str, v: &str) -> Field {
        Field::keyword(name, v)
    }

    fn int(name: &str, v: i64) -> Field {
        Field {
            name: name.into(),
            field_type: FieldType::Integer,
            value: v.to_string(),
        }
    }

    fn img(f: Field) -> Vec<u8> {
        let mut out = Vec::new();
        column_image(&[f], "k", &mut out);
        out
    }

    #[test]
    fn column_images_preserve_order() {
        let ints = [-5i64, -1, 0, 3, 1 << 40];
        for w in ints.windows(2) {
            assert!(img(int("k", w[0])) < img(int("k", w[1])));
        }
        let floats = ["-2.5", "-0.1", "0", "0.5", "1e9"];
        let f = |v: &str| {
            img(Field {
                name: "k".into(),
                field_type: FieldType::Float,
                value: v.into(),
            })
        };
        for w in floats.windows(2) {
            assert!(f(w[0]) < f(w[1]), "{} {}", w[0], w[1]);
        }
        assert!(img(kw("k", "abc")) < img(kw("k", "abd")));
        assert!(
            img(kw("k", "zzz")) < img(kw("other", "a")),
            "missing sorts last"
        );
        assert_eq!(img(kw("k.keyword", "x")), img(kw("k", "x")));
    }

    #[test]
    fn z_order_is_monotone_in_each_column() {
        let spec = SortKeySpec {
            epoch: 0,
            columns: vec!["a".into(), "b".into()],
            curve: KeyCurve::ZOrder,
            images: vec![ZImage::Raw, ZImage::Raw],
        };
        let key = |a: i64, b: i64| spec.sort_key(&[int("a", a), int("b", b)]);
        for a in [-3, 0, 7] {
            for b in [-1, 4] {
                assert!(key(a, b) <= key(a + 1, b));
                assert!(key(a, b) <= key(a, b + 1));
            }
        }
        assert_eq!(key(1, 2).len(), 16);
    }

    /// Quantile normalisation is monotone (the property Z-order's
    /// correctness of ordering relies on) and spreads values that share a
    /// long prefix, which raw 8-byte images cannot tell apart.
    #[test]
    fn quantile_images_are_monotone_and_separate_shared_prefixes() {
        let spec = SortKeySpec {
            epoch: 0,
            columns: vec!["k".into()],
            curve: KeyCurve::ZOrder,
            images: vec![ZImage::Raw],
        };
        let values: Vec<String> = (0..5000).map(|i| format!("custodian-{i:06}")).collect();
        let mut sampler = QuantileSampler::new(1);
        for v in &values {
            sampler.offer(&spec, &[kw("k", v)]);
        }
        let q = sampler.quantiles(&spec);
        assert_eq!(q[0].bounds.len(), QUANTILE_BOUNDS);
        let bounds: Vec<Vec<u8>> = q[0].bounds.iter().map(|b| from_hex(b).unwrap()).collect();
        let norm = ZImage::Quantiles(bounds);
        let mut prev = 0u64;
        let mut distinct_raw = std::collections::HashSet::new();
        let mut distinct_top = std::collections::HashSet::new();
        for v in &values {
            let col = img(kw("k", v));
            let n = norm.image(&col);
            assert!(n >= prev, "monotone at {v}");
            prev = n;
            distinct_raw.insert(ZImage::Raw.image(&col));
            distinct_top.insert(n);
        }
        // Raw: all 8 bytes are "custodia" for every value; normalised, the
        // 5,000 values get (almost) 5,000 images.
        assert_eq!(distinct_raw.len(), 1);
        assert!(distinct_top.len() > 4990, "{}", distinct_top.len());
        // Unsorted probe values are monotone too.
        for (a, b) in [("custodian-000001x", "custodian-000002"), ("a", "zz")] {
            assert!(norm.image(&img(kw("k", a))) <= norm.image(&img(kw("k", b))));
        }
    }

    #[test]
    fn level_tag_round_trips_and_overlaps() {
        let t = LevelTag {
            epoch: 3,
            level: 1,
            lo: vec![0x10, 0xab],
            hi: vec![0x30, 0xff],
        };
        let json = serde_json::to_string(&t).unwrap();
        assert_eq!(json, r#"{"e":3,"l":1,"lo":"10ab","hi":"30ff"}"#);
        assert_eq!(serde_json::from_str::<LevelTag>(&json).unwrap(), t);
        let u = LevelTag {
            lo: vec![0x30, 0xff],
            hi: vec![0x40],
            ..t.clone()
        };
        assert!(t.overlaps(&u), "touching ranges overlap");
        let w = LevelTag {
            lo: vec![0x31],
            hi: vec![0x40],
            ..t.clone()
        };
        assert!(!t.overlaps(&w));
    }
}
