//! Columnar filter index (#244): `filters.toc` plus one `filters-NNN.col`
//! file per filter column, replacing the row-oriented `filters.bin`.
//!
//! `filters.bin` holds every field's `(doc_seq, value)` pairs in one blob,
//! so a filter, sort or aggregation on one field had to fetch and parse
//! every field of the segment. Here each `(field, kind)` column is its own
//! file, so a query node hydrates `filters.toc` plus only the columns the
//! query names (`SearchQuery::filter_column_fields`).
//!
//! The format is chosen per segment by `Footer::filter_columns` (`Some` =
//! columnar, `None` = `filters.bin`), never by which files happen to be
//! on disk. Writers emit it only with `KOSHA_FILTERS_WRITE_VERSION=2`; see
//! [`filters_write_version`] for the rollout and rollback rules.
//!
//! ## `filters.toc`
//!
//! ```text
//! [magic u32 = TOC_MAGIC][version u32 = 1][crc32 u32 of the JSON]
//! [JSON: FiltersToc { doc_count, columns: [FilterColumnMeta] }]
//! ```
//!
//! The JSON lists the same entries as `Footer::filter_columns`. The footer
//! copy lets the hydration planner pick column files without a round trip;
//! the TOC keeps a segment directory self-describing.
//!
//! ## `filters-NNN.col`
//!
//! ```text
//! header (28 bytes):
//!   [magic u32 = COLUMN_MAGIC][version u16 = 1][kind u8][reserved u8]
//!   [doc_count u32][entry_count u32][body_len u64]
//!   [crc32 u32 of the 24 header bytes before it, then the body]
//! body:
//!   [presence_len u32][presence: roaring bitmap of docs with a value]
//!   [docs: entry_count x u32]            doc_seq per entry, non-decreasing
//!   string kind:
//!     [term_count u32]
//!     [term_offsets: (term_count + 1) x u64] into the pool
//!     [pool: sorted, distinct UTF-8 terms]
//!     [ords: entry_count x u32]          dictionary ordinal per entry
//!     [bitmap_offsets: (term_count + 1) x u64] into the bitmap area
//!     [bitmaps: one roaring bitmap of docs per term]
//!   integer / float kind:
//!     [values: entry_count x 8 bytes]    i64 / f64 LE, parallel to docs
//!     [zone_block u32][zone_count u32]
//!     [zones: zone_count x (min 8 bytes, max 8 bytes)]
//! ```
//!
//! Entries keep the writer's order (doc order, then field order within a
//! document), so a document with two values for a field keeps both and
//! the compatibility adapter rebuilds exactly the `FilterStore` that
//! `filters.bin` would have produced. Zone maps cover blocks of
//! [`ZONE_BLOCK`] entries; float zones ignore NaN.
//!
//! Every decode checks the magic, version, kind, CRC and every length and
//! ordinal, and fails with `KoshaError::CorruptSegment`: a damaged column
//! must fail the query, never quietly match nothing.

use std::collections::{BTreeSet, HashMap};
use std::path::Path;

use kosha_core::{
    FilterColumnKind, FilterColumnMeta, FilterColumnStats, FilterStatValue, FilterStore,
    KoshaError, FILTER_STAT_MAX_STRING_BYTES,
};
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};

/// `"KFCL"` little-endian.
pub const COLUMN_MAGIC: u32 = 0x4C43_464B;
/// `"KFTC"` little-endian.
pub const TOC_MAGIC: u32 = 0x4354_464B;
pub const COLUMN_VERSION: u16 = 1;
pub const TOC_VERSION: u32 = 1;
const COLUMN_HEADER_LEN: usize = 28;
const TOC_HEADER_LEN: usize = 12;
/// Entries per numeric zone-map block.
pub const ZONE_BLOCK: usize = 4096;

/// Filter index format this process writes: `1` (`filters.bin`, the
/// default), `2` (columnar `filters-NNN.col`), or `3` (packed columnar
/// `filters.pack`, #704). Read from `KOSHA_FILTERS_WRITE_VERSION`.
///
/// Rollout: every reader in this release reads all three formats. Keep the gate
/// at `1` until every query and write node runs a release that reads `2`/`3`,
/// then flip writers. Rollback: set it back to `1`; compaction rewrites
/// columnar segments as `filters.bin` as it merges them. Columnar segments
/// already in S3 stay unreadable by a pre-#244 binary (it finds no
/// `filters.bin` and its filters match nothing), so do not roll back past
/// this release while any remain.
pub fn filters_write_version() -> u32 {
    static VERSION: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *VERSION.get_or_init(|| match std::env::var("KOSHA_FILTERS_WRITE_VERSION") {
        Ok(v) => match v.trim() {
            "1" | "" => 1,
            "2" => 2,
            "3" => 3,
            other => {
                eprintln!(
                    "WARN: KOSHA_FILTERS_WRITE_VERSION={other} not supported (expected 1, 2 or 3); \
                     writing filters.bin"
                );
                1
            }
        },
        Err(_) => 1,
    })
}

fn corrupt(what: &str, msg: impl std::fmt::Display) -> KoshaError {
    KoshaError::CorruptSegment(format!("{what}: {msg}"))
}

fn kind_byte(kind: FilterColumnKind) -> u8 {
    match kind {
        FilterColumnKind::String => 0,
        FilterColumnKind::Integer => 1,
        FilterColumnKind::Float => 2,
    }
}

// ─── Entry doc_seqs and ordinals, kept in their encoded size ──────────────
//
// A query node charges a loaded column at its file size
// (`approx_segment_bytes`), so the decoded column keeps the file's
// encoding rather than widening it (OS3): a single-valued column's
// per-entry doc_seqs are its presence bitmap (the file stores no list),
// and ordinals keep the file's 1-4 byte width. Widening both to `u32`
// cost 8 bytes per document against the file's 1, about 7x on a
// low-cardinality column.

/// How a column holds its per-entry doc_seqs.
#[derive(Debug, Clone, PartialEq)]
enum EntryDocs {
    /// Single-valued and present in documents `0..n`: entry `i` is doc `i`.
    Dense,
    /// Single-valued: the entries are the presence bitmap, in order.
    Present,
    /// Multi-valued: one doc_seq per entry, non-decreasing (as on disk).
    Listed(Vec<u32>),
}

impl EntryDocs {
    /// The form for per-entry `docs` over `present`.
    fn new(docs: Vec<u32>, present: &RoaringBitmap) -> Self {
        if docs.len() as u64 == present.len() {
            Self::single(present)
        } else {
            Self::Listed(docs)
        }
    }

    /// A single-valued column's form.
    fn single(present: &RoaringBitmap) -> Self {
        // `len` distinct doc_seqs whose largest is `len - 1` are `0..len`.
        if present
            .max()
            .is_none_or(|max| u64::from(max) + 1 == present.len())
        {
            Self::Dense
        } else {
            Self::Present
        }
    }

    fn view<'a>(&'a self, present: &'a RoaringBitmap) -> ColumnDocs<'a> {
        match self {
            Self::Dense => ColumnDocs::Dense(present.len() as u32),
            Self::Present => ColumnDocs::Present(present),
            Self::Listed(docs) => ColumnDocs::Listed(docs),
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Dense | Self::Present => 0,
            Self::Listed(docs) => docs.capacity() * 4,
        }
    }
}

/// A column's per-entry doc_seqs (non-decreasing), read without
/// materialising a `u32` per entry. Entry `i` pairs with ordinal or value
/// `i`.
#[derive(Debug, Clone, Copy)]
pub enum ColumnDocs<'a> {
    /// `n` entries, entry `i` in document `i`.
    Dense(u32),
    /// One entry per document of the bitmap, in order.
    Present(&'a RoaringBitmap),
    /// One doc_seq per entry.
    Listed(&'a [u32]),
}

impl<'a> ColumnDocs<'a> {
    pub fn len(&self) -> usize {
        match *self {
            Self::Dense(n) => n as usize,
            Self::Present(p) => p.len() as usize,
            Self::Listed(d) => d.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Entry indexes holding `doc` (empty when it has none).
    pub fn entries_of(&self, doc: u32) -> std::ops::Range<usize> {
        match *self {
            Self::Dense(n) => {
                let i = doc as usize;
                if doc < n {
                    i..i + 1
                } else {
                    i..i
                }
            }
            Self::Present(p) => {
                let rank = p.rank(doc) as usize;
                if p.contains(doc) {
                    rank - 1..rank
                } else {
                    rank..rank
                }
            }
            Self::Listed(d) => {
                let start = d.partition_point(|&x| x < doc);
                let end = start + d[start..].partition_point(|&x| x <= doc);
                start..end
            }
        }
    }

    /// `f(entry, doc_seq)` for every entry, in order.
    #[inline]
    pub fn for_each(&self, f: impl FnMut(usize, u32)) {
        self.for_each_in(0..self.len(), f);
    }

    /// `f(entry, doc_seq)` for the entries in `range`, in order. The
    /// representation is matched once, outside the loop.
    #[inline]
    pub fn for_each_in(&self, range: std::ops::Range<usize>, mut f: impl FnMut(usize, u32)) {
        if range.start >= range.end {
            return;
        }
        match *self {
            Self::Dense(_) => {
                for i in range {
                    f(i, i as u32);
                }
            }
            Self::Listed(d) => {
                for (i, &doc) in d[range.clone()].iter().enumerate() {
                    f(range.start + i, doc);
                }
            }
            Self::Present(p) => {
                let Some(first) = p.select(range.start as u32) else {
                    return;
                };
                for (i, doc) in p.range(first..).take(range.len()).enumerate() {
                    f(range.start + i, doc);
                }
            }
        }
    }

    /// The doc_seqs in entry order.
    pub fn iter(&self) -> ColumnDocsIter<'a> {
        match *self {
            Self::Dense(n) => ColumnDocsIter::Dense(0..n),
            Self::Present(p) => ColumnDocsIter::Present(p.iter()),
            Self::Listed(d) => ColumnDocsIter::Listed(d.iter()),
        }
    }

    /// `f(wanted_index, entry)` for every entry whose doc_seq is in
    /// `wanted` (sorted, distinct). The cost follows the candidate count
    /// when candidates are few, and is one pass over the entries between
    /// the first and last candidate when they are many.
    pub fn for_each_wanted(&self, wanted: &[u32], f: impl FnMut(usize, usize)) {
        self.for_each_wanted_with_ratio(wanted, RANK_PER_MERGE_STEP, f);
    }

    /// [`Self::for_each_wanted`] with the rank/merge switch of a
    /// [`ColumnDocs::Present`] column as a parameter: rank per candidate
    /// when `candidates * ratio < entries spanned`, else merge (`0` always
    /// ranks, `usize::MAX` always merges). For the switch bench only.
    #[doc(hidden)]
    pub fn for_each_wanted_with_ratio(
        &self,
        wanted: &[u32],
        ratio: usize,
        mut f: impl FnMut(usize, usize),
    ) {
        let (Some(&first), Some(&last)) = (wanted.first(), wanted.last()) else {
            return;
        };
        match *self {
            Self::Dense(n) => {
                for (wi, &doc) in wanted.iter().enumerate() {
                    if doc >= n {
                        return;
                    }
                    f(wi, doc as usize);
                }
            }
            Self::Present(p) => {
                // Entries before `first`, and up to and including `last`.
                let lo = p.rank(first) as usize - usize::from(p.contains(first));
                let span = p.rank(last) as usize - lo;
                if wanted.len().saturating_mul(ratio) < span {
                    for (wi, &doc) in wanted.iter().enumerate() {
                        if p.contains(doc) {
                            f(wi, p.rank(doc) as usize - 1);
                        }
                    }
                } else {
                    let mut wi = 0usize;
                    for (k, doc) in p.range(first..=last).enumerate() {
                        while wanted[wi] < doc {
                            wi += 1;
                        }
                        if wanted[wi] == doc {
                            f(wi, lo + k);
                        }
                    }
                }
            }
            Self::Listed(docs) => {
                let mut p = 0usize;
                for (wi, &doc) in wanted.iter().enumerate() {
                    if p >= docs.len() {
                        return;
                    }
                    if docs[p] < doc {
                        // Exponential probe, then binary search inside the bracket.
                        let mut step = 1usize;
                        let mut hi = p + 1;
                        while hi < docs.len() && docs[hi] < doc {
                            p = hi;
                            step *= 2;
                            hi = p + step;
                        }
                        let hi = hi.min(docs.len());
                        p += docs[p..hi].partition_point(|&d| d < doc);
                    }
                    while p < docs.len() && docs[p] == doc {
                        f(wi, p);
                        p += 1;
                    }
                }
            }
        }
    }
}

/// Iterator over [`ColumnDocs`].
pub enum ColumnDocsIter<'a> {
    Dense(std::ops::Range<u32>),
    Present(roaring::bitmap::Iter<'a>),
    Listed(std::slice::Iter<'a, u32>),
}

impl Iterator for ColumnDocsIter<'_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        match self {
            Self::Dense(r) => r.next(),
            Self::Present(it) => it.next(),
            Self::Listed(it) => it.next().copied(),
        }
    }
}

/// Per-entry dictionary ordinals at the file's width (1-4 bytes each,
/// little-endian), so a column of a few terms holds one byte per entry.
#[derive(Debug, Clone, PartialEq)]
struct PackedOrds {
    width: u8,
    bytes: Vec<u8>,
}

impl PackedOrds {
    fn pack(ords: &[u32], width: usize) -> Self {
        let mut bytes = Vec::with_capacity(ords.len() * width);
        for o in ords {
            bytes.extend_from_slice(&o.to_le_bytes()[..width]);
        }
        Self {
            width: width as u8,
            bytes,
        }
    }

    fn view(&self) -> ColumnOrds<'_> {
        ColumnOrds {
            width: self.width,
            bytes: &self.bytes,
        }
    }
}

/// A string column's per-entry dictionary ordinals, parallel to its
/// [`ColumnDocs`].
#[derive(Debug, Clone, Copy)]
pub struct ColumnOrds<'a> {
    width: u8,
    bytes: &'a [u8],
}

impl ColumnOrds<'_> {
    pub fn len(&self) -> usize {
        self.bytes.len() / self.width as usize
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Ordinal of entry `i`.
    #[inline]
    pub fn get(&self, i: usize) -> u32 {
        let b = self.bytes;
        match self.width {
            1 => u32::from(b[i]),
            2 => u32::from(u16::from_le_bytes([b[2 * i], b[2 * i + 1]])),
            3 => {
                let j = 3 * i;
                u32::from_le_bytes([b[j], b[j + 1], b[j + 2], 0])
            }
            _ => {
                let j = 4 * i;
                u32::from_le_bytes([b[j], b[j + 1], b[j + 2], b[j + 3]])
            }
        }
    }

    /// The ordinals in entry order.
    pub fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        (0..self.len()).map(move |i| self.get(i))
    }
}

/// Rank/merge switch of [`ColumnDocs::for_each_wanted`] on a sparse
/// single-valued column: rank per candidate while `candidates * this` is
/// below the entries between the first and last candidate, else merge with
/// the presence bitmap over that span. From the relative per-op costs
/// measured by `benches/filter_columns_284k.rs` ("for_each_wanted sweep",
/// 284K docs, 2/3 present, bitmap containers = the expensive rank case,
/// candidates spread over the column): a `contains` + `rank` costs
/// ~43 ns per candidate at every density; the merge costs ~2.1 ns per
/// spanned entry plus ~10 ns per hit. Equal at span/candidates
/// ~(43 - 10) / 2.1 = 16 by that model; the sweep measured them equal at
/// 11.9 (rank 730 us vs merge 726 us), rank 1.7x faster at 23.4 and merge
/// 2.4x faster at 3.2. Array containers (sparser columns) rank faster, which
/// only moves the true crossover lower, toward ranking.
const RANK_PER_MERGE_STEP: usize = 12;

// ─── In-memory columns ─────────────────────────────────────────────────────

/// One decoded filter column.
#[derive(Debug, Clone, PartialEq)]
pub enum FilterColumn {
    String(StringColumn),
    Integer(NumericColumn<i64>),
    Float(NumericColumn<f64>),
}

impl FilterColumn {
    pub fn kind(&self) -> FilterColumnKind {
        match self {
            Self::String(_) => FilterColumnKind::String,
            Self::Integer(_) => FilterColumnKind::Integer,
            Self::Float(_) => FilterColumnKind::Float,
        }
    }

    /// Documents holding at least one value.
    pub fn present(&self) -> &RoaringBitmap {
        match self {
            Self::String(c) => &c.present,
            Self::Integer(c) => &c.present,
            Self::Float(c) => &c.present,
        }
    }

    fn docs(&self) -> ColumnDocs<'_> {
        match self {
            Self::String(c) => c.docs(),
            Self::Integer(c) => c.docs(),
            Self::Float(c) => c.docs(),
        }
    }

    /// Heap bytes the decoded column keeps (excluding the lazily built
    /// list and geo indexes): what `approx_segment_bytes` charges a column
    /// as its file size should cover. Tests and diagnostics only; the
    /// ledger still charges file size.
    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::String(c) => c.heap_bytes(),
            Self::Integer(c) => c.heap_bytes(),
            Self::Float(c) => c.heap_bytes(),
        }
    }

    /// Number of `(doc, value)` entries.
    pub fn len(&self) -> usize {
        self.docs().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Add this column's entries to `store` under `name`, as `filters.bin`
    /// would have — the compatibility adapter for `FilterApplier`, sorts
    /// and aggregations.
    pub fn append_to(&self, name: &str, store: &mut FilterStore) {
        match self {
            Self::String(c) => {
                store.string_fields.insert(
                    name.to_string(),
                    c.entries().map(|(d, v)| (d, v.to_string())).collect(),
                );
            }
            Self::Integer(c) => {
                store
                    .integer_fields
                    .insert(name.to_string(), c.entries().collect());
            }
            Self::Float(c) => {
                store
                    .float_fields
                    .insert(name.to_string(), c.entries().collect());
            }
        }
    }
}

/// A keyword/bool/date/text column: a sorted dictionary, one roaring
/// bitmap of documents per term, and each entry's dictionary ordinal (for
/// sorts and aggregations).
///
/// Bitmaps stay in their serialized form and are decoded per lookup: a
/// near-unique field (ids, paths) has as many terms as documents, and a
/// decoded `RoaringBitmap` per term would cost far more memory than the
/// column itself.
#[derive(Debug, Clone, PartialEq)]
pub struct StringColumn {
    pool: String,
    /// `term_count + 1` offsets into `pool`.
    term_offsets: Vec<u32>,
    /// Per-entry doc_seqs, kept in the file's form (see [`EntryDocs`]).
    docs: EntryDocs,
    /// Per-entry dictionary ordinals at the file's width.
    ords: PackedOrds,
    /// `term_count + 1` offsets into `bitmap_area`.
    bitmap_offsets: Vec<u32>,
    /// Per term: a 4-byte doc_seq when the term is in exactly one document,
    /// otherwise a serialized roaring bitmap (never 4 bytes long).
    bitmap_area: Vec<u8>,
    present: RoaringBitmap,
    /// Element index over list-valued terms, built on first use (#244
    /// filter evaluation). Not part of the on-disk format.
    lists: LazyListIndex,
    /// Parsed latitude-sorted coordinate index over `GeoPoint` terms, built
    /// lazily on first geo filter or `_geo_distance` sort (#944). Not part of
    /// the on-disk format.
    geo: LazyGeoIndex,
}

/// Which dictionary terms are JSON lists, and what they hold.
///
/// A list value is stored as its JSON text (one dictionary term), but a
/// `term` filter or a terms aggregation treats it as one value per element
/// (`kosha_core::list_elements`). This index answers "which list terms
/// contain element `e`" and "which terms count as no value" without
/// re-parsing JSON per query.
#[derive(Debug, Default)]
pub struct ListIndex {
    /// Element -> ordinals of list terms (text starting with `[`) holding
    /// it, ascending.
    pub elements: HashMap<String, Vec<u32>>,
    /// Ordinals of terms that parse as a list with no usable element
    /// (`[]`, `[null]`, ` []`): `exists` treats them as no value.
    pub empty: Vec<u32>,
    /// Ordinals of every term starting with `[` that parses as a list,
    /// including nested containers (lists of objects) with no plain
    /// element, ascending. A range never compares their own JSON text.
    pub lists: Vec<u32>,
}

/// A `OnceLock<ListIndex>` that is invisible to `Clone`/`PartialEq`: it is
/// a cache of what the dictionary already says.
#[derive(Debug, Default)]
struct LazyListIndex(std::sync::OnceLock<ListIndex>);

impl Clone for LazyListIndex {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl PartialEq for LazyListIndex {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

/// Parsed coordinate index over a `GeoPoint` string column (#944).
///
/// Entries are sorted ascending by latitude into parallel SoA arrays with
/// per-block longitude zone maps so `geo_bounding_box` and `geo_polygon`
/// binary-search the latitude band and skip disjoint longitude blocks.
#[derive(Debug, Default)]
pub struct GeoIndex {
    /// Latitudes sorted ascending, parallel to `lons` and `docs`.
    pub lats: Vec<f64>,
    /// Longitudes parallel to `lats` and `docs`.
    pub lons: Vec<f64>,
    /// `doc_seq`s parallel to `lats` and `lons`.
    pub docs: Vec<u32>,
    /// `(min_lon, max_lon)` per [`ZONE_BLOCK`] entries in `lats`/`lons`/`docs`.
    pub lon_zones: Vec<(f64, f64)>,
    /// Parsed `(lat, lon)` per dictionary ordinal, or `(NaN, NaN)` when that
    /// term is not a valid geo point.
    pub ord_coords: Vec<(f64, f64)>,
}

impl GeoIndex {
    /// Parsed `(lat, lon)` for dictionary ordinal `ord`, if it is a valid point.
    #[inline]
    pub fn coord_for_ord(&self, ord: u32) -> Option<(f64, f64)> {
        let &(lat, lon) = self.ord_coords.get(ord as usize)?;
        (!lat.is_nan()).then_some((lat, lon))
    }
}

#[derive(Debug, Default)]
struct LazyGeoIndex(std::sync::OnceLock<Box<GeoIndex>>);

impl Clone for LazyGeoIndex {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl PartialEq for LazyGeoIndex {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

fn offset_u32(n: usize, what: &str) -> Result<u32, KoshaError> {
    u32::try_from(n).map_err(|_| {
        KoshaError::Io(std::io::Error::other(format!(
            "filter column {what} is {n} bytes, over the 4 GiB column format limit"
        )))
    })
}

impl StringColumn {
    pub fn term_count(&self) -> usize {
        self.term_offsets.len().saturating_sub(1)
    }

    /// Dictionary term `ord`.
    pub fn term(&self, ord: u32) -> &str {
        let i = ord as usize;
        &self.pool[self.term_offsets[i] as usize..self.term_offsets[i + 1] as usize]
    }

    /// Ordinal of `value` in the sorted dictionary.
    pub fn ordinal(&self, value: &str) -> Option<u32> {
        let (mut lo, mut hi) = (0usize, self.term_count());
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.term(mid as u32).cmp(value) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(mid as u32),
            }
        }
        None
    }

    /// Documents whose value equals `value`.
    pub fn term_bitmap(&self, value: &str) -> Option<RoaringBitmap> {
        self.ordinal(value).map(|ord| self.bitmap(ord))
    }

    /// Last stored string value for `doc_seq`, matching `WriteCondition::holds`
    /// (`fields.iter().rev().find(...)`). `docs` is sorted ascending.
    pub fn value_for_doc(&self, doc_seq: u32) -> Option<&str> {
        let entries = self.docs().entries_of(doc_seq);
        (!entries.is_empty()).then(|| self.term(self.ords().get(entries.end - 1)))
    }

    /// Documents holding dictionary term `ord`. Validated at decode time,
    /// so this cannot fail.
    pub fn bitmap(&self, ord: u32) -> RoaringBitmap {
        decode_term_bitmap(self.term_bytes(ord)).expect("term bitmaps are validated at decode")
    }

    fn term_bytes(&self, ord: u32) -> &[u8] {
        let i = ord as usize;
        &self.bitmap_area[self.bitmap_offsets[i] as usize..self.bitmap_offsets[i + 1] as usize]
    }

    /// Per-entry doc_seqs (non-decreasing).
    pub fn docs(&self) -> ColumnDocs<'_> {
        self.docs.view(&self.present)
    }

    /// Per-entry dictionary ordinals, parallel to [`Self::docs`].
    pub fn ords(&self) -> ColumnOrds<'_> {
        self.ords.view()
    }

    /// `f(doc_seq, ordinal)` for every entry, in order. The doc_seq form
    /// and the ordinal width are matched once, outside the loop, so a
    /// full-column scan costs about what it did over two `u32` arrays.
    #[inline]
    pub fn for_each_entry(&self, mut f: impl FnMut(u32, u32)) {
        let docs = self.docs();
        let b = self.ords.bytes.as_slice();
        match self.ords.width {
            1 => docs.for_each(|i, d| f(d, u32::from(b[i]))),
            2 => {
                docs.for_each(|i, d| f(d, u32::from(u16::from_le_bytes([b[2 * i], b[2 * i + 1]]))))
            }
            3 => docs.for_each(|i, d| {
                let j = 3 * i;
                f(d, u32::from_le_bytes([b[j], b[j + 1], b[j + 2], 0]))
            }),
            _ => docs.for_each(|i, d| {
                let j = 4 * i;
                f(d, u32::from_le_bytes([b[j], b[j + 1], b[j + 2], b[j + 3]]))
            }),
        }
    }

    /// `(doc_seq, value)` in entry order.
    pub fn entries(&self) -> impl Iterator<Item = (u32, &str)> + '_ {
        let ords = self.ords();
        self.docs()
            .iter()
            .enumerate()
            .map(move |(i, d)| (d, self.term(ords.get(i))))
    }

    fn heap_bytes(&self) -> usize {
        self.pool.capacity()
            + (self.term_offsets.capacity() + self.bitmap_offsets.capacity()) * 4
            + self.bitmap_area.capacity()
            + self.ords.bytes.capacity()
            + self.docs.heap_bytes()
            + self.present.serialized_size()
    }

    /// Build from `(doc_seq, value)` entries in doc order.
    pub fn from_entries(entries: &[(u32, String)]) -> Result<Self, KoshaError> {
        let mut terms: Vec<&str> = entries.iter().map(|(_, v)| v.as_str()).collect();
        terms.sort_unstable();
        terms.dedup();
        let mut pool = String::with_capacity(terms.iter().map(|t| t.len()).sum());
        let mut term_offsets = Vec::with_capacity(terms.len() + 1);
        term_offsets.push(0u32);
        for t in &terms {
            pool.push_str(t);
            term_offsets.push(offset_u32(pool.len(), "dictionary")?);
        }
        let ord_of: HashMap<&str, u32> = terms
            .iter()
            .enumerate()
            .map(|(i, t)| (*t, i as u32))
            .collect();
        let mut term_docs: Vec<Vec<u32>> = vec![Vec::new(); terms.len()];
        let mut present = RoaringBitmap::new();
        let mut docs = Vec::with_capacity(entries.len());
        let mut ords = Vec::with_capacity(entries.len());
        for (doc, value) in entries {
            let ord = ord_of[value.as_str()];
            docs.push(*doc);
            ords.push(ord);
            let list = &mut term_docs[ord as usize];
            if list.last() != Some(doc) {
                list.push(*doc);
            }
            present.insert(*doc);
        }
        let mut bitmap_area = Vec::new();
        let mut bitmap_offsets = Vec::with_capacity(terms.len() + 1);
        bitmap_offsets.push(0u32);
        for list in term_docs {
            if let [single] = list[..] {
                bitmap_area.extend_from_slice(&single.to_le_bytes());
            } else {
                let bitmap: RoaringBitmap = list.into_iter().collect();
                bitmap
                    .serialize_into(&mut bitmap_area)
                    .expect("writing to a Vec cannot fail");
            }
            bitmap_offsets.push(offset_u32(bitmap_area.len(), "bitmap area")?);
        }
        let ords = PackedOrds::pack(&ords, ord_width(terms.len()));
        let docs = EntryDocs::new(docs, &present);
        Ok(Self {
            pool,
            term_offsets,
            docs,
            ords,
            bitmap_offsets,
            bitmap_area,
            present,
            lists: LazyListIndex::default(),
            geo: LazyGeoIndex::default(),
        })
    }

    /// Contiguous ordinal range of every dictionary term starting with `'['`
    /// (JSON-encoded multi-valued lists). `O(log N)` binary search without
    /// scanning the whole dictionary to build [`Self::list_index`].
    pub fn json_list_ordinal_range(&self) -> std::ops::Range<u32> {
        self.ordinal_range(Some(("[", true)), Some(("\\", false)))
    }

    /// The list-element index (see [`ListIndex`]), built on first call by
    /// one pass over the dictionary.
    pub fn list_index(&self) -> &ListIndex {
        self.lists.0.get_or_init(|| {
            let mut index = ListIndex::default();
            for ord in 0..self.term_count() as u32 {
                let term = self.term(ord);
                if !term.trim_start().starts_with('[') {
                    continue;
                }
                let Some(elements) = kosha_core::list_elements(term) else {
                    continue;
                };
                // A list of objects (a nested container, #206) has no
                // plain elements but is a value, as in
                // `kosha_core::evaluate_filter`.
                if elements.is_empty() && kosha_core::nested::parse_container(term).is_none() {
                    index.empty.push(ord);
                }
                // Element matching only applies to text that starts with
                // `[` itself, as in `kosha_core::evaluate_filter`.
                if term.starts_with('[') {
                    index.lists.push(ord);
                    for element in elements {
                        let ords = index.elements.entry(element).or_default();
                        if ords.last() != Some(&ord) {
                            ords.push(ord);
                        }
                    }
                }
            }
            index
        })
    }

    /// The parsed geo-coordinate index (see [`GeoIndex`]), built lazily on
    /// first geo filter or `_geo_distance` sort (#944).
    pub fn geo_index(&self) -> &GeoIndex {
        self.geo
            .0
            .get_or_init(|| {
                let term_count = self.term_count();
                if term_count == 0 {
                    return Box::default();
                }
                let mut ord_coords = Vec::with_capacity(term_count);
                let mut any_geo = false;
                for ord in 0..term_count as u32 {
                    match kosha_core::rank::parse_geo_str(self.term(ord)) {
                        Some((lat, lon)) => {
                            any_geo = true;
                            ord_coords.push((lat, lon));
                        }
                        None => ord_coords.push((f64::NAN, f64::NAN)),
                    }
                }
                if !any_geo {
                    return Box::default();
                }
                let mut entries: Vec<(f64, f64, u32)> = Vec::with_capacity(self.docs().len());
                self.for_each_entry(|doc, ord| {
                    let (lat, lon) = ord_coords[ord as usize];
                    if !lat.is_nan() {
                        entries.push((lat, lon, doc));
                    }
                });
                entries.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
                let mut lats = Vec::with_capacity(entries.len());
                let mut lons = Vec::with_capacity(entries.len());
                let mut docs = Vec::with_capacity(entries.len());
                for (lat, lon, doc) in entries {
                    lats.push(lat);
                    lons.push(lon);
                    docs.push(doc);
                }
                let lon_zones = lons
                    .chunks(ZONE_BLOCK)
                    .map(|chunk| {
                        let mut lo = f64::INFINITY;
                        let mut hi = f64::NEG_INFINITY;
                        for &v in chunk {
                            if v < lo {
                                lo = v;
                            }
                            if v > hi {
                                hi = v;
                            }
                        }
                        (lo, hi)
                    })
                    .collect();
                Box::new(GeoIndex {
                    lats,
                    lons,
                    docs,
                    lon_zones,
                    ord_coords,
                })
            })
            .as_ref()
    }

    /// Dictionary ordinals of terms in `lo..hi` byte order (`None` bounds
    /// are open): `lower_inclusive`/`upper_inclusive` pick `>=`/`>` and
    /// `<=`/`<`.
    pub fn ordinal_range(
        &self,
        lo: Option<(&str, bool)>,
        hi: Option<(&str, bool)>,
    ) -> std::ops::Range<u32> {
        let n = self.term_count();
        let point = |pred: &dyn Fn(&str) -> bool| -> usize {
            let (mut a, mut b) = (0usize, n);
            while a < b {
                let mid = (a + b) / 2;
                if pred(self.term(mid as u32)) {
                    a = mid + 1;
                } else {
                    b = mid;
                }
            }
            a
        };
        let start = match lo {
            None => 0,
            Some((bound, true)) => point(&|t| t < bound),
            Some((bound, false)) => point(&|t| t <= bound),
        };
        let end = match hi {
            None => n,
            Some((bound, true)) => point(&|t| t <= bound),
            Some((bound, false)) => point(&|t| t < bound),
        };
        start as u32..end.max(start) as u32
    }

    /// Visit the documents holding dictionary term `ord`, without building
    /// a bitmap for single-document terms.
    pub fn for_each_doc(&self, ord: u32, mut f: impl FnMut(u32)) {
        let bytes = self.term_bytes(ord);
        if let Ok(single) = <[u8; 4]>::try_from(bytes) {
            f(u32::from_le_bytes(single));
        } else {
            for doc in self.bitmap(ord) {
                f(doc);
            }
        }
    }

    /// The one document holding term `ord`, when exactly one does (such a
    /// term is stored as its 4-byte doc_seq, never as a bitmap).
    pub fn single_doc(&self, ord: u32) -> Option<u32> {
        <[u8; 4]>::try_from(self.term_bytes(ord))
            .ok()
            .map(u32::from_le_bytes)
    }

    /// Documents holding at least one value.
    pub fn present(&self) -> &RoaringBitmap {
        &self.present
    }

    fn stats(&self) -> FilterColumnStats {
        let bound = |ord: u32| {
            let t = self.term(ord);
            (t.len() <= FILTER_STAT_MAX_STRING_BYTES).then(|| FilterStatValue::String(t.into()))
        };
        let n = self.term_count() as u32;
        // Record chronological epoch-ms bounds when every distinct term in the
        // column parses as an ISO-8601 / RFC 3339 date (#702). Non-date columns
        // bail on term 0 in nanoseconds.
        let (mut min_epoch_ms, mut max_epoch_ms) = (None::<i64>, None::<i64>);
        if n > 0 {
            let mut all_dates = true;
            for ord in 0..n {
                let Some(ms) = kosha_core::datetime::parse_epoch_millis(self.term(ord)) else {
                    all_dates = false;
                    break;
                };
                min_epoch_ms = Some(min_epoch_ms.map_or(ms, |cur| cur.min(ms)));
                max_epoch_ms = Some(max_epoch_ms.map_or(ms, |cur| cur.max(ms)));
            }
            if !all_dates {
                min_epoch_ms = None;
                max_epoch_ms = None;
            }
        }
        // Record numeric geo bounding box when every distinct term parses as a
        // GeoPoint (#944). Non-geo columns bail on term 0 in nanoseconds.
        let mut geo_bounds: Option<[f64; 4]> = None;
        if n > 0 && min_epoch_ms.is_none() {
            let mut min_lat = f64::INFINITY;
            let mut max_lat = f64::NEG_INFINITY;
            let mut min_lon = f64::INFINITY;
            let mut max_lon = f64::NEG_INFINITY;
            let mut all_geo = true;
            for ord in 0..n {
                let Some((lat, lon)) = kosha_core::rank::parse_geo_str(self.term(ord)) else {
                    all_geo = false;
                    break;
                };
                if lat < min_lat {
                    min_lat = lat;
                }
                if lat > max_lat {
                    max_lat = lat;
                }
                if lon < min_lon {
                    min_lon = lon;
                }
                if lon > max_lon {
                    max_lon = lon;
                }
            }
            if all_geo {
                geo_bounds = Some([min_lat, max_lat, min_lon, max_lon]);
            }
        }
        let (min, max) = if n > 0 {
            (bound(0), bound(n - 1))
        } else {
            (None, None)
        };
        // Only where min/max cannot already prove it (G3 term pruning on
        // clustering keys), so other columns' stats stay byte-identical.
        let no_lists = match (&min, &max) {
            (Some(FilterStatValue::String(lo)), Some(FilterStatValue::String(hi)))
                if !kosha_core::string_list_free(lo, hi) =>
            {
                (0..n).all(|ord| !self.term(ord).trim_start().starts_with('['))
            }
            _ => false,
        };
        FilterColumnStats {
            values: self.ords().len() as u64,
            docs: self.present.len(),
            distinct: n as u64,
            min,
            max,
            non_finite: false,
            min_epoch_ms,
            max_epoch_ms,
            geo_bounds,
            no_lists,
        }
    }
}

/// A term's documents from its bitmap-area bytes: 4 bytes is one raw
/// doc_seq (a serialized roaring bitmap is never 4 bytes long).
fn decode_term_bitmap(bytes: &[u8]) -> std::io::Result<RoaringBitmap> {
    if let Ok(single) = <[u8; 4]>::try_from(bytes) {
        let mut b = RoaringBitmap::new();
        b.insert(u32::from_le_bytes(single));
        return Ok(b);
    }
    RoaringBitmap::deserialize_from(bytes)
}

/// A numeric value type a [`NumericColumn`] can hold.
pub trait ColumnValue: Copy + PartialOrd + std::fmt::Debug {
    const KIND: FilterColumnKind;
    fn to_le(self) -> [u8; 8];
    fn from_le(b: [u8; 8]) -> Self;
    /// Whether the value takes part in min/max (false for NaN).
    fn comparable(self) -> bool;
    fn stat(self) -> Option<FilterStatValue>;
    fn bits(self) -> u64;
}

impl ColumnValue for i64 {
    const KIND: FilterColumnKind = FilterColumnKind::Integer;
    fn to_le(self) -> [u8; 8] {
        self.to_le_bytes()
    }
    fn from_le(b: [u8; 8]) -> Self {
        i64::from_le_bytes(b)
    }
    fn comparable(self) -> bool {
        true
    }
    fn stat(self) -> Option<FilterStatValue> {
        Some(FilterStatValue::Integer(self))
    }
    fn bits(self) -> u64 {
        self as u64
    }
}

impl ColumnValue for f64 {
    const KIND: FilterColumnKind = FilterColumnKind::Float;
    fn to_le(self) -> [u8; 8] {
        self.to_le_bytes()
    }
    fn from_le(b: [u8; 8]) -> Self {
        f64::from_le_bytes(b)
    }
    fn comparable(self) -> bool {
        !self.is_nan()
    }
    fn stat(self) -> Option<FilterStatValue> {
        self.is_finite().then_some(FilterStatValue::Float(self))
    }
    fn bits(self) -> u64 {
        self.to_bits()
    }
}

/// An integer or float column: values in entry (doc) order, per-block
/// min/max zone maps and a presence bitmap.
#[derive(Debug, Clone, PartialEq)]
pub struct NumericColumn<T> {
    /// Per-entry doc_seqs, kept in the file's form (see [`EntryDocs`]).
    docs: EntryDocs,
    values: Vec<T>,
    /// `(min, max)` per [`ZONE_BLOCK`] entries, NaN ignored. A block of
    /// only NaNs has NaN bounds, which compare false with everything.
    zones: Vec<(T, T)>,
    present: RoaringBitmap,
}

impl<T: ColumnValue> NumericColumn<T> {
    pub fn docs(&self) -> ColumnDocs<'_> {
        self.docs.view(&self.present)
    }

    pub fn values(&self) -> &[T] {
        &self.values
    }

    /// `(min, max)` per block of [`ZONE_BLOCK`] entries.
    pub fn zones(&self) -> &[(T, T)] {
        &self.zones
    }

    pub fn entries(&self) -> impl Iterator<Item = (u32, T)> + '_ {
        // A dense column's doc_seq is the entry index: enumerate the
        // values instead of stepping a second iterator per entry.
        match self.docs() {
            ColumnDocs::Dense(_) => NumericEntries::Dense(self.values.iter().enumerate()),
            docs => NumericEntries::Other(docs.iter().zip(self.values.iter())),
        }
    }

    /// Last stored numeric value for `doc_seq`. `docs` is sorted ascending.
    pub fn value_for_doc(&self, doc_seq: u32) -> Option<T> {
        let entries = self.docs().entries_of(doc_seq);
        (!entries.is_empty()).then(|| self.values[entries.end - 1])
    }

    fn heap_bytes(&self) -> usize {
        self.values.capacity() * std::mem::size_of::<T>()
            + self.zones.capacity() * std::mem::size_of::<(T, T)>()
            + self.docs.heap_bytes()
            + self.present.serialized_size()
    }

    /// Build from `(doc_seq, value)` entries in doc order.
    pub fn from_entries(entries: &[(u32, T)]) -> Self {
        let docs: Vec<u32> = entries.iter().map(|(d, _)| *d).collect();
        let values: Vec<T> = entries.iter().map(|(_, v)| *v).collect();
        let zones = values.chunks(ZONE_BLOCK).map(zone_of).collect();
        let mut present = RoaringBitmap::new();
        present.extend(docs.iter().copied());
        let docs = EntryDocs::new(docs, &present);
        Self {
            docs,
            values,
            zones,
            present,
        }
    }

    fn stats(&self) -> FilterColumnStats {
        let mut min: Option<T> = None;
        let mut max: Option<T> = None;
        let mut non_finite = false;
        for &v in &self.values {
            if v.stat().is_none() {
                non_finite = true;
                continue;
            }
            if min.is_none_or(|m| v < m) {
                min = Some(v);
            }
            if max.is_none_or(|m| v > m) {
                max = Some(v);
            }
        }
        let distinct: std::collections::HashSet<u64> =
            self.values.iter().map(|v| v.bits()).collect();
        FilterColumnStats {
            values: self.values.len() as u64,
            docs: self.present.len(),
            distinct: distinct.len() as u64,
            min: min.and_then(ColumnValue::stat),
            max: max.and_then(ColumnValue::stat),
            non_finite,
            min_epoch_ms: None,
            max_epoch_ms: None,
            geo_bounds: None,
            no_lists: false,
        }
    }
}

/// [`NumericColumn::entries`].
enum NumericEntries<'a, T> {
    Dense(std::iter::Enumerate<std::slice::Iter<'a, T>>),
    Other(std::iter::Zip<ColumnDocsIter<'a>, std::slice::Iter<'a, T>>),
}

impl<T: Copy> Iterator for NumericEntries<'_, T> {
    type Item = (u32, T);

    #[inline]
    fn next(&mut self) -> Option<(u32, T)> {
        match self {
            Self::Dense(it) => it.next().map(|(i, v)| (i as u32, *v)),
            Self::Other(it) => it.next().map(|(d, v)| (d, *v)),
        }
    }
}

/// `(min, max)` of a block, ignoring NaN. An all-NaN block yields the
/// block's first value twice (NaN), which compares false with everything.
fn zone_of<T: ColumnValue>(block: &[T]) -> (T, T) {
    let mut it = block.iter().copied().filter(|v| v.comparable());
    match it.next() {
        None => (block[0], block[0]),
        Some(first) => it.fold((first, first), |(lo, hi), v| {
            (if v < lo { v } else { lo }, if v > hi { v } else { hi })
        }),
    }
}

// ─── Encoding ──────────────────────────────────────────────────────────────

/// Body flag: every present document has exactly one entry, so the
/// per-entry doc_seqs are the presence bitmap in order and are not stored.
const FLAG_SINGLE_VALUED: u8 = 1;

/// Bytes per dictionary ordinal for `term_count` terms.
fn ord_width(term_count: usize) -> usize {
    match term_count {
        0..=0x100 => 1,
        0x101..=0x1_0000 => 2,
        0x1_0001..=0x100_0000 => 3,
        _ => 4,
    }
}

/// Serialize `column` as a `filters-NNN.col` file for a segment of
/// `doc_count` documents.
pub fn encode_column(column: &FilterColumn, doc_count: u32) -> Vec<u8> {
    let mut body = Vec::new();
    let present = column.present();
    body.extend_from_slice(&(present.serialized_size() as u32).to_le_bytes());
    present
        .serialize_into(&mut body)
        .expect("writing to a Vec cannot fail");
    let docs = column.docs();
    let single_valued = docs.len() as u64 == present.len();
    body.push(if single_valued { FLAG_SINGLE_VALUED } else { 0 });
    if !single_valued {
        for d in docs.iter() {
            body.extend_from_slice(&d.to_le_bytes());
        }
    }
    match column {
        FilterColumn::String(c) => {
            body.extend_from_slice(&(c.term_count() as u32).to_le_bytes());
            for off in &c.term_offsets {
                body.extend_from_slice(&off.to_le_bytes());
            }
            body.extend_from_slice(c.pool.as_bytes());
            let width = ord_width(c.term_count());
            if usize::from(c.ords.width) == width {
                body.extend_from_slice(&c.ords.bytes);
            } else {
                for o in c.ords().iter() {
                    body.extend_from_slice(&o.to_le_bytes()[..width]);
                }
            }
            for off in &c.bitmap_offsets {
                body.extend_from_slice(&off.to_le_bytes());
            }
            body.extend_from_slice(&c.bitmap_area);
        }
        FilterColumn::Integer(c) => encode_numeric(&mut body, c),
        FilterColumn::Float(c) => encode_numeric(&mut body, c),
    }
    let mut out = Vec::with_capacity(COLUMN_HEADER_LEN + body.len());
    out.extend_from_slice(&COLUMN_MAGIC.to_le_bytes());
    out.extend_from_slice(&COLUMN_VERSION.to_le_bytes());
    out.push(kind_byte(column.kind()));
    out.push(0);
    out.extend_from_slice(&doc_count.to_le_bytes());
    out.extend_from_slice(&(docs.len() as u32).to_le_bytes());
    out.extend_from_slice(&(body.len() as u64).to_le_bytes());
    let crc = column_crc(&out, &body);
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&body);
    out
}

/// CRC32 over the header fields before the checksum, then the body.
fn column_crc(header: &[u8], body: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(&header[..COLUMN_HEADER_LEN - 4]);
    h.update(body);
    h.finalize()
}

fn encode_numeric<T: ColumnValue>(body: &mut Vec<u8>, c: &NumericColumn<T>) {
    for v in &c.values {
        body.extend_from_slice(&v.to_le());
    }
    body.extend_from_slice(&(ZONE_BLOCK as u32).to_le_bytes());
    body.extend_from_slice(&(c.zones.len() as u32).to_le_bytes());
    for (lo, hi) in &c.zones {
        body.extend_from_slice(&lo.to_le());
        body.extend_from_slice(&hi.to_le());
    }
}

/// Per-segment stats of `column`, for the TOC and the footer.
pub fn column_stats(column: &FilterColumn) -> FilterColumnStats {
    match column {
        FilterColumn::String(c) => c.stats(),
        FilterColumn::Integer(c) => c.stats(),
        FilterColumn::Float(c) => c.stats(),
    }
}

// ─── Decoding ──────────────────────────────────────────────────────────────

struct Cursor<'a> {
    data: &'a [u8],
    what: &'a str,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], KoshaError> {
        if self.data.len() < n {
            return Err(corrupt(
                self.what,
                format!("truncated: need {n} more bytes, have {}", self.data.len()),
            ));
        }
        let (head, rest) = self.data.split_at(n);
        self.data = rest;
        Ok(head)
    }
    fn u8(&mut self) -> Result<u8, KoshaError> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, KoshaError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, KoshaError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn b8(&mut self) -> Result<[u8; 8], KoshaError> {
        Ok(self.take(8)?.try_into().unwrap())
    }
    /// `n` items of `size` bytes, checked against what is left before any
    /// allocation, so a corrupt count cannot ask for gigabytes.
    fn array(&mut self, n: usize, size: usize) -> Result<&'a [u8], KoshaError> {
        let bytes = n
            .checked_mul(size)
            .ok_or_else(|| corrupt(self.what, "length overflow"))?;
        self.take(bytes)
    }
    /// `n` little-endian unsigned ints of `width` (1..=4) bytes each.
    fn uints(&mut self, n: usize, width: usize) -> Result<Vec<u32>, KoshaError> {
        Ok(self
            .array(n, width)?
            .chunks_exact(width)
            .map(|c| {
                let mut b = [0u8; 4];
                b[..width].copy_from_slice(c);
                u32::from_le_bytes(b)
            })
            .collect())
    }
    fn bitmap(&mut self, len: usize) -> Result<RoaringBitmap, KoshaError> {
        let bytes = self.take(len)?;
        RoaringBitmap::deserialize_from(bytes)
            .map_err(|e| corrupt(self.what, format!("bitmap: {e}")))
    }
}

/// Offsets that must start at 0 and never decrease.
fn check_offsets(offsets: &[u32], what: &str, name: &str) -> Result<(), KoshaError> {
    if offsets.first() != Some(&0) || offsets.windows(2).any(|w| w[0] > w[1]) {
        return Err(corrupt(what, format!("{name} offsets out of order")));
    }
    Ok(())
}

/// Decode a `filters-NNN.col` file. `expected` is the kind the TOC lists
/// for it and `doc_count` the segment's document count; a mismatch with
/// either is corruption.
pub fn decode_column(
    data: &[u8],
    expected: FilterColumnKind,
    doc_count: u32,
    what: &str,
) -> Result<FilterColumn, KoshaError> {
    let mut header = Cursor { data, what };
    let head = header.take(COLUMN_HEADER_LEN)?;
    let mut h = Cursor { data: head, what };
    if h.u32()? != COLUMN_MAGIC {
        return Err(corrupt(what, "bad magic"));
    }
    let version = u16::from_le_bytes(h.take(2)?.try_into().unwrap());
    if version != COLUMN_VERSION {
        return Err(corrupt(
            what,
            format!("unsupported column version {version}"),
        ));
    }
    let kind = h.u8()?;
    if h.u8()? != 0 {
        return Err(corrupt(what, "reserved header byte set"));
    }
    if kind != kind_byte(expected) {
        return Err(corrupt(
            what,
            format!("kind byte {kind}, TOC says {expected:?}"),
        ));
    }
    let file_docs = h.u32()?;
    if file_docs != doc_count {
        return Err(corrupt(
            what,
            format!("written for {file_docs} documents, segment has {doc_count}"),
        ));
    }
    let entry_count = h.u32()? as usize;
    let body_len = h.u64()?;
    let crc = h.u32()?;
    let body = header.data;
    if body.len() as u64 != body_len {
        return Err(corrupt(
            what,
            format!("body is {} bytes, header says {body_len}", body.len()),
        ));
    }
    if column_crc(head, body) != crc {
        return Err(corrupt(what, "checksum mismatch"));
    }

    let mut c = Cursor { data: body, what };
    let presence_len = c.u32()? as usize;
    let present = c.bitmap(presence_len)?;
    if present.max().is_some_and(|d| d >= doc_count) {
        return Err(corrupt(what, "doc_seq past the segment's doc count"));
    }
    let flags = c.u8()?;
    if flags & !FLAG_SINGLE_VALUED != 0 {
        return Err(corrupt(what, format!("unknown flags {flags:#x}")));
    }
    let docs = if flags & FLAG_SINGLE_VALUED != 0 {
        if present.len() != entry_count as u64 {
            return Err(corrupt(
                what,
                "single-valued column's presence disagrees with entries",
            ));
        }
        // The entries are the presence bitmap: no per-entry list (OS3).
        EntryDocs::single(&present)
    } else {
        let docs = c.uints(entry_count, 4)?;
        if docs.windows(2).any(|w| w[0] > w[1]) {
            return Err(corrupt(what, "doc_seqs out of order"));
        }
        let mut distinct = docs.clone();
        distinct.dedup();
        if present.len() != distinct.len() as u64 || !distinct.iter().all(|d| present.contains(*d))
        {
            return Err(corrupt(what, "presence bitmap disagrees with entries"));
        }
        drop(distinct);
        // A list of distinct doc_seqs is held as single-valued too (only
        // when a writer left the flag off; ours never does). Results are the
        // same; re-encoding such a column sets the flag, so its bytes would
        // differ from the original file. Nothing re-encodes a decoded column
        // in place: compaction rebuilds columns from entries.
        EntryDocs::new(docs, &present)
    };

    let column = match expected {
        FilterColumnKind::String => FilterColumn::String(decode_string(&mut c, docs, present)?),
        FilterColumnKind::Integer => FilterColumn::Integer(decode_numeric(&mut c, docs, present)?),
        FilterColumnKind::Float => FilterColumn::Float(decode_numeric(&mut c, docs, present)?),
    };
    if !c.data.is_empty() {
        return Err(corrupt(what, format!("{} trailing bytes", c.data.len())));
    }
    Ok(column)
}

fn decode_string(
    c: &mut Cursor<'_>,
    docs: EntryDocs,
    present: RoaringBitmap,
) -> Result<StringColumn, KoshaError> {
    let what = c.what;
    let term_count = c.u32()? as usize;
    let term_offsets = c.uints(
        term_count
            .checked_add(1)
            .ok_or_else(|| corrupt(what, "term count overflow"))?,
        4,
    )?;
    check_offsets(&term_offsets, what, "term")?;
    let pool_len = *term_offsets.last().unwrap() as usize;
    let pool = std::str::from_utf8(c.take(pool_len)?)
        .map_err(|e| corrupt(what, format!("dictionary is not UTF-8: {e}")))?
        .to_string();
    if term_offsets
        .iter()
        .any(|&o| !pool.is_char_boundary(o as usize))
    {
        return Err(corrupt(what, "term offset splits a character"));
    }
    let entry_count = docs.view(&present).len();
    let width = ord_width(term_count);
    let ords = PackedOrds {
        width: width as u8,
        bytes: c.array(entry_count, width)?.to_vec(),
    };
    if ords.view().iter().any(|o| o as usize >= term_count) {
        return Err(corrupt(what, "ordinal past the dictionary"));
    }
    let bitmap_offsets = c.uints(term_count + 1, 4)?;
    check_offsets(&bitmap_offsets, what, "bitmap")?;
    let area_len = *bitmap_offsets.last().unwrap() as usize;
    let bitmap_area = c.take(area_len)?.to_vec();
    let column = StringColumn {
        pool,
        term_offsets,
        docs,
        ords,
        bitmap_offsets,
        bitmap_area,
        present,
        lists: LazyListIndex::default(),
        geo: LazyGeoIndex::default(),
    };
    for i in 1..column.term_count() {
        if column.term(i as u32 - 1) >= column.term(i as u32) {
            return Err(corrupt(what, "dictionary not sorted and distinct"));
        }
    }
    // Every term bitmap must decode and hold exactly the documents whose
    // entries carry that ordinal, so later lookups cannot fail or lie.
    let mut expected: Vec<Vec<u32>> = vec![Vec::new(); column.term_count()];
    column.for_each_entry(|d, o| {
        let list = &mut expected[o as usize];
        if list.last() != Some(&d) {
            list.push(d);
        }
    });
    for (ord, mut want) in expected.into_iter().enumerate() {
        want.sort_unstable();
        want.dedup();
        let got = decode_term_bitmap(column.term_bytes(ord as u32))
            .map_err(|e| corrupt(what, format!("bitmap of term {ord}: {e}")))?;
        if got.len() != want.len() as u64 || !want.iter().all(|d| got.contains(*d)) {
            return Err(corrupt(
                what,
                format!("bitmap of term {ord} disagrees with entries"),
            ));
        }
    }
    Ok(column)
}

fn decode_numeric<T: ColumnValue>(
    c: &mut Cursor<'_>,
    docs: EntryDocs,
    present: RoaringBitmap,
) -> Result<NumericColumn<T>, KoshaError> {
    let what = c.what;
    let values: Vec<T> = c
        .array(docs.view(&present).len(), 8)?
        .as_chunks::<8>()
        .0
        .iter()
        .map(|b| T::from_le(*b))
        .collect();
    let block = c.u32()? as usize;
    if block != ZONE_BLOCK {
        return Err(corrupt(
            what,
            format!("zone block {block}, expected {ZONE_BLOCK}"),
        ));
    }
    let zone_count = c.u32()? as usize;
    if zone_count != values.len().div_ceil(ZONE_BLOCK) {
        return Err(corrupt(what, "zone count disagrees with entries"));
    }
    let mut zones = Vec::with_capacity(zone_count);
    for _ in 0..zone_count {
        zones.push((T::from_le(c.b8()?), T::from_le(c.b8()?)));
    }
    // Filter evaluation trusts the zones to skip blocks and to take whole
    // blocks without comparing values, so they must be exactly what the
    // values say.
    for ((lo, hi), block) in zones.iter().zip(values.chunks(ZONE_BLOCK)) {
        let (want_lo, want_hi) = zone_of(block);
        if lo.bits() != want_lo.bits() || hi.bits() != want_hi.bits() {
            return Err(corrupt(what, "zone map disagrees with values"));
        }
    }
    Ok(NumericColumn {
        docs,
        values,
        zones,
        present,
    })
}

// ─── TOC ───────────────────────────────────────────────────────────────────

/// Parsed `filters.toc`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FiltersToc {
    pub doc_count: u32,
    pub columns: Vec<FilterColumnMeta>,
}

impl FiltersToc {
    pub fn encode(&self) -> Vec<u8> {
        let json = serde_json::to_vec(self).expect("FiltersToc serializes");
        let mut out = Vec::with_capacity(TOC_HEADER_LEN + json.len());
        out.extend_from_slice(&TOC_MAGIC.to_le_bytes());
        out.extend_from_slice(&TOC_VERSION.to_le_bytes());
        out.extend_from_slice(&crc32fast::hash(&json).to_le_bytes());
        out.extend_from_slice(&json);
        out
    }

    pub fn decode(data: &[u8]) -> Result<Self, KoshaError> {
        let what = kosha_core::FILTERS_TOC_FILE;
        let mut c = Cursor { data, what };
        if c.u32()? != TOC_MAGIC {
            return Err(corrupt(what, "bad magic"));
        }
        let version = c.u32()?;
        if version != TOC_VERSION {
            return Err(corrupt(what, format!("unsupported version {version}")));
        }
        let crc = c.u32()?;
        if crc32fast::hash(c.data) != crc {
            return Err(corrupt(what, "checksum mismatch"));
        }
        let toc: Self = serde_json::from_slice(c.data).map_err(|e| corrupt(what, e))?;
        let mut ids = BTreeSet::new();
        let mut keys = BTreeSet::new();
        for col in &toc.columns {
            if !ids.insert(col.id) || !keys.insert((col.name.as_str(), col.kind)) {
                return Err(corrupt(what, format!("duplicate column {:?}", col.name)));
            }
        }
        Ok(toc)
    }

    pub fn find(&self, name: &str, kind: FilterColumnKind) -> Option<&FilterColumnMeta> {
        // `build_columns` and `build_packed_columns` always emit columns sorted
        // by `(kind, name)`, making lookup O(log N) for wide schemas (#704).
        if let Ok(idx) = self
            .columns
            .binary_search_by(|c| (c.kind, c.name.as_str()).cmp(&(kind, name)))
        {
            return Some(&self.columns[idx]);
        }
        None
    }
}

/// Build and encode every column of a segment's filter values, one at a
/// time (only one encoded column is in memory at once), handing each to
/// `sink` as `(meta, file bytes)`. Ids are assigned over `(kind, name)`
/// sorted. Returns the directory, in id order.
pub fn build_columns(
    doc_count: u32,
    strings: &HashMap<String, Vec<(u32, String)>>,
    integers: &HashMap<String, Vec<(u32, i64)>>,
    floats: &HashMap<String, Vec<(u32, f64)>>,
    mut sink: impl FnMut(&FilterColumnMeta, &[u8]) -> Result<(), KoshaError>,
) -> Result<Vec<FilterColumnMeta>, KoshaError> {
    let mut keys: Vec<(FilterColumnKind, &str)> = strings
        .keys()
        .map(|n| (FilterColumnKind::String, n.as_str()))
        .chain(
            integers
                .keys()
                .map(|n| (FilterColumnKind::Integer, n.as_str())),
        )
        .chain(floats.keys().map(|n| (FilterColumnKind::Float, n.as_str())))
        .collect();
    keys.sort_unstable();
    let mut metas = Vec::with_capacity(keys.len());
    for (id, (kind, name)) in keys.into_iter().enumerate() {
        let column = match kind {
            FilterColumnKind::String => {
                FilterColumn::String(StringColumn::from_entries(&strings[name])?)
            }
            FilterColumnKind::Integer => {
                FilterColumn::Integer(NumericColumn::from_entries(&integers[name]))
            }
            FilterColumnKind::Float => {
                FilterColumn::Float(NumericColumn::from_entries(&floats[name]))
            }
        };
        let bytes = encode_column(&column, doc_count);
        let meta = FilterColumnMeta {
            name: name.to_string(),
            kind,
            id: id as u32,
            bytes: bytes.len() as u64,
            pack_offset: None,
            stats: column_stats(&column),
        };
        drop(column);
        sink(&meta, &bytes)?;
        metas.push(meta);
    }
    Ok(metas)
}

/// Build and encode every column into a single packed `filters.pack` buffer
/// (`KOSHA_FILTERS_WRITE_VERSION=3`, #704). Eliminates per-field file sprawl
/// for wide schemas (5,000+ fields -> 1 file instead of 5,000+ files) while
/// keeping O(1) range-read access to each column via `pack_offset` + `bytes`.
pub fn build_packed_columns(
    doc_count: u32,
    strings: &HashMap<String, Vec<(u32, String)>>,
    integers: &HashMap<String, Vec<(u32, i64)>>,
    floats: &HashMap<String, Vec<(u32, f64)>>,
) -> Result<(Vec<FilterColumnMeta>, Vec<u8>), KoshaError> {
    let mut keys: Vec<(FilterColumnKind, &str)> = strings
        .keys()
        .map(|n| (FilterColumnKind::String, n.as_str()))
        .chain(
            integers
                .keys()
                .map(|n| (FilterColumnKind::Integer, n.as_str())),
        )
        .chain(floats.keys().map(|n| (FilterColumnKind::Float, n.as_str())))
        .collect();
    keys.sort_unstable();
    let mut metas = Vec::with_capacity(keys.len());
    let mut pack = Vec::new();
    for (id, (kind, name)) in keys.into_iter().enumerate() {
        let column = match kind {
            FilterColumnKind::String => {
                FilterColumn::String(StringColumn::from_entries(&strings[name])?)
            }
            FilterColumnKind::Integer => {
                FilterColumn::Integer(NumericColumn::from_entries(&integers[name]))
            }
            FilterColumnKind::Float => {
                FilterColumn::Float(NumericColumn::from_entries(&floats[name]))
            }
        };
        let bytes = encode_column(&column, doc_count);
        let offset = pack.len() as u64;
        let len = bytes.len() as u64;
        let meta = FilterColumnMeta {
            name: name.to_string(),
            kind,
            id: id as u32,
            bytes: len,
            pack_offset: Some(offset),
            stats: column_stats(&column),
        };
        drop(column);
        pack.extend_from_slice(&bytes);
        metas.push(meta);
    }
    Ok((metas, pack))
}

/// Read a whole file; `Ok(None)` when it is absent or empty (not hydrated
/// yet — never cached by callers).
pub(crate) fn read_present(path: &Path) -> Result<Option<Vec<u8>>, KoshaError> {
    match std::fs::read(path) {
        Ok(bytes) if bytes.is_empty() => Ok(None),
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Read `[offset .. offset + len]` from an open packed column file.
pub(crate) fn read_range_from_file(
    file: &mut std::fs::File,
    file_len: u64,
    offset: u64,
    len: u64,
    what: &str,
) -> Result<Vec<u8>, KoshaError> {
    use std::io::{Read, Seek, SeekFrom};
    let end = offset
        .checked_add(len)
        .ok_or_else(|| corrupt(what, "column offset/length overflow"))?;
    if end > file_len {
        return Err(corrupt(
            what,
            format!("column range {offset}..{end} past packed file length {file_len}"),
        ));
    }
    let len_usize = usize::try_from(len).map_err(|_| corrupt(what, "column length overflow"))?;
    file.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; len_usize];
    file.read_exact(&mut buf)?;
    Ok(buf)
}

/// Read `[offset .. offset + len]` from a packed `filters.pack` file;
/// `Ok(None)` when the file is absent or empty (not hydrated yet).
pub(crate) fn read_present_range(
    path: &Path,
    offset: u64,
    len: u64,
    what: &str,
) -> Result<Option<Vec<u8>>, KoshaError> {
    let mut file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let file_len = file.metadata()?.len();
    if file_len == 0 {
        return Ok(None);
    }
    read_range_from_file(&mut file, file_len, offset, len, what).map(Some)
}

/// Whether every filter file `footer` names is present (non-empty) in
/// `segment_dir`: `filters.bin` for a legacy segment, `filters.toc` and
/// every column for a columnar one.
pub fn filter_files_present(segment_dir: &Path, footer: &kosha_core::Footer) -> bool {
    footer
        .filter_files_for(None)
        .iter()
        .all(|f| std::fs::metadata(segment_dir.join(f)).is_ok_and(|m| m.is_file() && m.len() > 0))
}

#[cfg(test)]
mod tests {
    #[test]
    fn zone_maps_must_agree_with_values() {
        let entries: Vec<(u32, i64)> = (0..5000).map(|i| (i, i as i64)).collect();
        let encoded = encode_column(
            &FilterColumn::Integer(NumericColumn::from_entries(&entries)),
            5000,
        );
        assert!(decode_column(&encoded, FilterColumnKind::Integer, 5000, "ok").is_ok());
        // The last zone's max is the body's last 8 bytes. Lower it and
        // re-sign the CRC: the file is self-consistent but lies, which
        // would make evaluation skip or wholesale-take the wrong blocks.
        let mut bad = encoded.clone();
        let n = bad.len();
        bad[n - 8..].copy_from_slice(&100i64.to_le_bytes());
        let crc = column_crc(&bad[..COLUMN_HEADER_LEN], &bad[COLUMN_HEADER_LEN..]);
        bad[COLUMN_HEADER_LEN - 4..COLUMN_HEADER_LEN].copy_from_slice(&crc.to_le_bytes());
        let err = decode_column(&bad, FilterColumnKind::Integer, 5000, "bad").unwrap_err();
        assert!(err.to_string().contains("zone map"), "{err}");
    }

    use super::*;

    fn strings() -> Vec<(u32, String)> {
        vec![
            (0, "b".into()),
            (0, "a".into()),
            (2, "b".into()),
            (5, "".into()),
            (7, "zeta".into()),
        ]
    }

    #[test]
    fn string_column_round_trips_with_bitmaps_and_ordinals() {
        let col = FilterColumn::String(StringColumn::from_entries(&strings()).unwrap());
        let bytes = encode_column(&col, 8);
        let back = decode_column(&bytes, FilterColumnKind::String, 8, "t").unwrap();
        assert_eq!(back, col);
        let FilterColumn::String(s) = &back else {
            panic!()
        };
        assert_eq!(s.term_count(), 4);
        assert_eq!(s.term(0), "");
        assert_eq!(
            s.term_bitmap("b").unwrap().iter().collect::<Vec<_>>(),
            vec![0, 2]
        );
        assert!(s.term_bitmap("nope").is_none());
        assert_eq!(
            s.entries()
                .map(|(d, v)| (d, v.to_string()))
                .collect::<Vec<_>>(),
            strings()
        );
        assert_eq!(back.present().iter().collect::<Vec<_>>(), vec![0, 2, 5, 7]);
        let stats = column_stats(&back);
        assert_eq!(stats.values, 5);
        assert_eq!(stats.docs, 4);
        assert_eq!(stats.distinct, 4);
        assert_eq!(stats.min, Some(FilterStatValue::String("".into())));
        assert_eq!(stats.max, Some(FilterStatValue::String("zeta".into())));
    }

    #[test]
    fn numeric_columns_round_trip_with_zone_maps() {
        let ints: Vec<(u32, i64)> = (0..10_000u32).map(|d| (d, (d as i64) * 3 - 7)).collect();
        let col = FilterColumn::Integer(NumericColumn::from_entries(&ints));
        let back = decode_column(
            &encode_column(&col, 10_000),
            FilterColumnKind::Integer,
            10_000,
            "t",
        )
        .unwrap();
        assert_eq!(back, col);
        let FilterColumn::Integer(n) = &back else {
            panic!()
        };
        assert_eq!(n.zones().len(), 3);
        assert_eq!(n.zones()[0], (-7, 4095 * 3 - 7));
        assert_eq!(n.zones()[2], (8192 * 3 - 7, 9999 * 3 - 7));
        let stats = column_stats(&back);
        assert_eq!(stats.min, Some(FilterStatValue::Integer(-7)));
        assert_eq!(stats.max, Some(FilterStatValue::Integer(9999 * 3 - 7)));
        assert_eq!(stats.distinct, 10_000);

        let floats = vec![(1, 2.5), (1, f64::NAN), (3, -1.0), (4, f64::INFINITY)];
        let col = FilterColumn::Float(NumericColumn::from_entries(&floats));
        let back = decode_column(&encode_column(&col, 5), FilterColumnKind::Float, 5, "t").unwrap();
        let FilterColumn::Float(f) = &back else {
            panic!()
        };
        assert_eq!(f.values().len(), 4);
        assert!(f.values()[1].is_nan());
        assert_eq!(f.zones()[0], (-1.0, f64::INFINITY));
        let stats = column_stats(&back);
        assert!(stats.non_finite);
        assert_eq!(stats.min, Some(FilterStatValue::Float(-1.0)));
        assert_eq!(stats.max, Some(FilterStatValue::Float(2.5)));
    }

    #[test]
    fn empty_column_round_trips() {
        for col in [
            FilterColumn::String(StringColumn::from_entries(&[]).unwrap()),
            FilterColumn::Integer(NumericColumn::from_entries(&[])),
            FilterColumn::Float(NumericColumn::from_entries(&[])),
        ] {
            let back = decode_column(&encode_column(&col, 0), col.kind(), 0, "t").unwrap();
            assert_eq!(back, col);
            assert!(back.is_empty());
            let stats = column_stats(&back);
            assert_eq!((stats.values, stats.min), (0, None));
        }
    }

    #[test]
    fn corrupt_or_truncated_columns_fail_closed() {
        let col = FilterColumn::String(StringColumn::from_entries(&strings()).unwrap());
        let bytes = encode_column(&col, 8);
        // Every truncation is an error, never a shorter column.
        for len in 0..bytes.len() {
            assert!(
                decode_column(&bytes[..len], FilterColumnKind::String, 8, "t").is_err(),
                "truncated to {len} bytes must fail"
            );
        }
        // Every single flipped bit is caught (header fields or CRC).
        for i in 0..bytes.len() {
            let mut bad = bytes.clone();
            bad[i] ^= 0x10;
            assert!(
                decode_column(&bad, FilterColumnKind::String, 8, "t").is_err(),
                "flipped byte {i} must fail"
            );
        }
        // Wrong kind or doc count is corruption too.
        assert!(decode_column(&bytes, FilterColumnKind::Integer, 8, "t").is_err());
        assert!(decode_column(&bytes, FilterColumnKind::String, 9, "t").is_err());
        let mut extra = bytes.clone();
        extra.push(0);
        assert!(decode_column(&extra, FilterColumnKind::String, 8, "t").is_err());
    }

    #[test]
    fn toc_round_trips_and_rejects_damage() {
        let mut strings_map = HashMap::new();
        strings_map.insert("a/b ../x".to_string(), strings());
        let mut ints = HashMap::new();
        ints.insert("a/b ../x".to_string(), vec![(1, 5i64)]);
        let built = build_columns(8, &strings_map, &ints, &HashMap::new(), |_, _| Ok(())).unwrap();
        assert_eq!(built.len(), 2, "same name, two kinds: two columns");
        let toc = FiltersToc {
            doc_count: 8,
            columns: built,
        };
        let bytes = toc.encode();
        assert_eq!(FiltersToc::decode(&bytes).unwrap(), toc);
        assert_eq!(toc.columns[0].file_name(), "filters-000.col");
        assert!(toc.find("a/b ../x", FilterColumnKind::Integer).is_some());
        for len in 0..bytes.len() {
            assert!(FiltersToc::decode(&bytes[..len]).is_err());
        }
        let mut bad = bytes.clone();
        let last = bad.len() - 2;
        bad[last] ^= 1;
        assert!(FiltersToc::decode(&bad).is_err());
    }

    #[test]
    fn packed_columns_round_trip_range_read_and_fail_closed() {
        let mut strings_map = HashMap::new();
        strings_map.insert("service".to_string(), strings());
        strings_map.insert(
            "host".to_string(),
            vec![(0, "h1".into()), (1, "h2".into()), (2, "h1".into())],
        );
        let mut ints = HashMap::new();
        ints.insert("status".to_string(), vec![(0, 200i64), (1, 500i64)]);
        let mut floats = HashMap::new();
        floats.insert("latency".to_string(), vec![(0, 1.5f64), (1, 12.25f64)]);

        let (metas, pack) = build_packed_columns(8, &strings_map, &ints, &floats).unwrap();
        assert_eq!(metas.len(), 4);
        assert!(metas.iter().all(|m| m.pack_offset.is_some()));
        assert!(metas
            .iter()
            .all(|m| m.file_name() == kosha_core::FILTERS_PACK_FILE));

        let toc = FiltersToc {
            doc_count: 8,
            columns: metas.clone(),
        };
        assert!(toc.find("service", FilterColumnKind::String).is_some());
        assert!(toc.find("status", FilterColumnKind::Integer).is_some());
        assert!(toc.find("latency", FilterColumnKind::Float).is_some());
        assert!(toc.find("missing", FilterColumnKind::String).is_none());

        let dir =
            std::env::temp_dir().join(format!("kosha-packed-cols-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let pack_path = dir.join(kosha_core::FILTERS_PACK_FILE);
        std::fs::write(&pack_path, &pack).unwrap();

        for meta in &metas {
            let bytes = read_present_range(
                &pack_path,
                meta.pack_offset.unwrap(),
                meta.bytes,
                "filters.pack",
            )
            .unwrap()
            .expect("present");
            let decoded = decode_column(&bytes, meta.kind, 8, &meta.name).unwrap();
            assert!(!decoded.is_empty());
        }

        // Truncated pack file fails closed on out-of-range offset/len.
        let last = metas.last().unwrap();
        std::fs::write(&pack_path, &pack[..pack.len() - 1]).unwrap();
        assert!(read_present_range(
            &pack_path,
            last.pack_offset.unwrap(),
            last.bytes,
            "filters.pack",
        )
        .is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Reference answers from the plain `(doc, ord)` entry list.
    fn check_docs_view(docs: ColumnDocs<'_>, want: &[u32], seed: u64, what: &str) {
        let mut x = seed | 1;
        let mut rnd = |n: usize| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((x >> 33) as usize) % n.max(1)
        };
        assert_eq!(docs.len(), want.len(), "{what}: len");
        assert_eq!(docs.iter().collect::<Vec<_>>(), want, "{what}: iter");
        let mut seen = Vec::new();
        docs.for_each(|i, d| seen.push((i, d)));
        assert!(
            seen.iter()
                .enumerate()
                .all(|(k, &(i, d))| k == i && want[i] == d),
            "{what}: for_each"
        );
        // Zone blocks, plus arbitrary ranges.
        let mut ranges: Vec<std::ops::Range<usize>> = (0..want.len().div_ceil(ZONE_BLOCK))
            .map(|b| b * ZONE_BLOCK..((b + 1) * ZONE_BLOCK).min(want.len()))
            .collect();
        for _ in 0..50 {
            let a = rnd(want.len() + 1);
            let b = a + rnd(want.len() + 1 - a);
            ranges.push(a..b);
        }
        for r in ranges {
            let mut got = Vec::new();
            docs.for_each_in(r.clone(), |i, d| got.push((i, d)));
            let expect: Vec<(usize, u32)> = r.clone().map(|i| (i, want[i])).collect();
            assert_eq!(got, expect, "{what}: for_each_in {r:?}");
        }
        let max = want.last().copied().unwrap_or(0) + 3;
        for doc in (0..200).map(|_| rnd(max as usize) as u32).chain([0, max]) {
            let expect_start = want.partition_point(|&d| d < doc);
            let expect_end = want.partition_point(|&d| d <= doc);
            let got = docs.entries_of(doc);
            if expect_start == expect_end {
                assert!(got.is_empty(), "{what}: entries_of({doc}) = {got:?}");
            } else {
                assert_eq!(got, expect_start..expect_end, "{what}: entries_of({doc})");
            }
        }
        // Few candidates (rank / gallop) and many (merge).
        for density in [1usize, 50, 1000, 100_000] {
            let mut wanted: Vec<u32> = (0..density).map(|_| rnd(max as usize) as u32).collect();
            wanted.sort_unstable();
            wanted.dedup();
            let mut got = Vec::new();
            docs.for_each_wanted(&wanted, |wi, i| got.push((wanted[wi], i)));
            let wanted_set: std::collections::HashSet<u32> = wanted.iter().copied().collect();
            let expect: Vec<(u32, usize)> = want
                .iter()
                .enumerate()
                .filter(|(_, d)| wanted_set.contains(d))
                .map(|(i, &d)| (d, i))
                .collect();
            assert_eq!(got, expect, "{what}: for_each_wanted ({density})");
        }
    }

    #[test]
    fn compact_entry_docs_and_packed_ords_read_like_the_entry_list() {
        // > 65,536 documents so sparse presence spans several roaring
        // containers; term counts that need 1, 2 and 3-byte ordinals.
        const N: u32 = 150_000;
        let shapes: Vec<(&str, Vec<(u32, String)>)> = vec![
            (
                "dense, 1-byte",
                (0..N).map(|d| (d, format!("m{}", d % 5))).collect(),
            ),
            (
                "sparse, 2-byte",
                (0..N)
                    .filter(|d| d % 7 != 3 && !(70_000..90_000).contains(d))
                    .map(|d| (d, format!("t{}", d % 1000)))
                    .collect(),
            ),
            (
                "dense from 1, 3-byte",
                (1..N).map(|d| (d, format!("{d:06}"))).collect(),
            ),
            (
                "multi-valued",
                (0..N)
                    .filter(|d| d % 3 != 0)
                    .flat_map(|d| {
                        let extra = (d % 4 == 0).then(|| (d, format!("x{}", d % 9)));
                        std::iter::once((d, format!("a{}", d % 300))).chain(extra)
                    })
                    .collect(),
            ),
            ("empty", Vec::new()),
        ];
        for (seed, (what, entries)) in shapes.into_iter().enumerate() {
            let column = StringColumn::from_entries(&entries).unwrap();
            let want_docs: Vec<u32> = entries.iter().map(|(d, _)| *d).collect();
            check_docs_view(column.docs(), &want_docs, seed as u64 + 7, what);
            let ords = column.ords();
            assert_eq!(ords.len(), entries.len(), "{what}");
            for (i, (_, v)) in entries.iter().enumerate() {
                assert_eq!(column.term(ords.get(i)), v, "{what}: ord {i}");
            }
            let got: Vec<(u32, String)> =
                column.entries().map(|(d, v)| (d, v.to_string())).collect();
            assert_eq!(got, entries, "{what}: entries");
            for doc in [0, 1, 3, 69_999, 70_000, 89_999, 90_000, N - 1, N] {
                let want = entries
                    .iter()
                    .rev()
                    .find(|(d, _)| *d == doc)
                    .map(|(_, v)| v.as_str());
                assert_eq!(
                    column.value_for_doc(doc),
                    want,
                    "{what}: value_for_doc({doc})"
                );
            }
            let column = FilterColumn::String(column);
            let bytes = encode_column(&column, N + 1);
            let decoded = decode_column(&bytes, FilterColumnKind::String, N + 1, what).unwrap();
            assert_eq!(decoded, column, "{what}: round trip");
            assert_eq!(encode_column(&decoded, N + 1), bytes, "{what}: re-encode");
            assert!(
                decoded.heap_bytes() <= bytes.len() + 4096,
                "{what}: heap_bytes"
            );

            let numeric: Vec<(u32, i64)> = want_docs
                .iter()
                .enumerate()
                .map(|(i, &d)| (d, (i as i64 * 7919) % 1001 - 500))
                .collect();
            let nc = NumericColumn::from_entries(&numeric);
            check_docs_view(nc.docs(), &want_docs, seed as u64 + 99, what);
            assert_eq!(
                nc.entries().collect::<Vec<_>>(),
                numeric,
                "{what}: numeric entries"
            );
            for doc in [0, 3, 70_000, N - 1, N] {
                let want = numeric
                    .iter()
                    .rev()
                    .find(|(d, _)| *d == doc)
                    .map(|(_, v)| *v);
                assert_eq!(
                    nc.value_for_doc(doc),
                    want,
                    "{what}: numeric value_for_doc({doc})"
                );
            }
            let column = FilterColumn::Integer(nc);
            let bytes = encode_column(&column, N + 1);
            let decoded = decode_column(&bytes, FilterColumnKind::Integer, N + 1, what).unwrap();
            assert_eq!(decoded, column, "{what}: numeric round trip");
        }
    }
}
