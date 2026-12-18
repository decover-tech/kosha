//! Blocked inverted-index dictionary + sparse prefix index (`inverted.prefix`).
//!
//! Legacy split segments (v3–v8) store the entire `inverted.idx` term table and
//! UTF-8 string pool in one monolithic zstd frame. On a 209M-chunk / 776-segment
//! namespace, each segment's `inverted.idx` is ~30 MiB compressed (~90 MiB
//! uncompressed in RAM), forcing a cold search to hydrate ~23 GiB from S3 and
//! hold >60 GiB in RAM just to look up a handful of query terms.
//!
//! This module introduces `BLOCKED_SPLIT_INVERTED_VERSION` (v9):
//!
//! - `inverted.idx` is written uncompressed at the outer level as a 32-byte
//!   `KINV` v9 header, followed by independently compressed ~32 KiB front-coded
//!   sorted dictionary blocks, followed by a trailing copy of the sparse prefix
//!   index (so `inverted.idx` alone remains self-contained).
//! - `inverted.prefix` is a tiny standalone sidecar (~10–40 KiB per 30 MiB
//!   dictionary) holding the exact same sparse prefix index: one
//!   `(first_term, first_term_idx, block_term_count, block_off, block_len)`
//!   checkpoint per dictionary block.
//!
//! Cold point-lookup queries fetch only `inverted.prefix` in the scoring round,
//! binary-search it in RAM (~100 ns) to find the single dictionary block per
//! query term, and range-GET only those ~10 KiB blocks from S3 into
//! `inverted.idx.spans/` via [`crate::span_cache`]. Resident memory per segment
//! drops from ~90 MiB to ~35 KiB plus a bounded LRU cache of decoded blocks.

use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use kosha_core::KoshaError;

use crate::span_cache;
use crate::{
    is_split_inverted_version, maybe_compress_inverted, posting_blob_file_for_id, put_var_u32,
    read_inverted_payload, take_var_u32, valid_posting_blob_shards, PostingsMemoryAccount,
    SplitPostingsEncoding, TermSpan, TierTerm, BITPACKED_SKIP_SPLIT_INVERTED_VERSION,
    FIXED_SPLIT_INVERTED_VERSION, INVERTED_COMPRESSION_LEVEL, INVERTED_MAGIC,
    PACKED_POSITIONS_INVERTED_VERSION, SKIP_SPLIT_INVERTED_VERSION, SPLIT_INVERTED_VERSION,
    TIERED_SPLIT_INVERTED_VERSION,
};

/// Standalone sparse prefix index sidecar written alongside a v9 blocked
/// `inverted.idx`.
pub const INVERTED_PREFIX_FILE: &str = "inverted.prefix";

/// Split TOC version for the blocked dictionary layout.
pub const BLOCKED_SPLIT_INVERTED_VERSION: u32 = 9;

/// Byte length of the v9 `inverted.idx` header.
pub const BLOCKED_INVERTED_HEADER_LEN: usize = 32;

const INVERTED_PREFIX_MAGIC: u32 = u32::from_le_bytes(*b"KIPX");
const INVERTED_PREFIX_VERSION: u32 = 1;
// 32-byte fixed metadata + 32-byte (256-bit) posting shard presence bitmap.
const INVERTED_PREFIX_HEADER_LEN: usize = 64;
const INVERTED_PREFIX_ENTRY_LEN: usize = 28;

const BLOCK_HEADER_LEN: usize = 5; // flags: u8 + raw_len: u32
const BLOCK_FLAG_RAW: u8 = 0;
const BLOCK_FLAG_ZSTD: u8 = 1;

/// Default target uncompressed size for each front-coded dictionary block.
/// At ~32 KiB raw (~8–12 KiB zstd), a 600k-term segment has ~750 blocks,
/// giving an ~12–30 KiB `inverted.prefix` and ~10 KiB ranged block GETs.
pub const DEFAULT_DICT_BLOCK_TARGET_BYTES: usize = 32 * 1024;

/// Sanity cap on one decompressed block (protects against corrupt `raw_len`).
const MAX_DICT_BLOCK_RAW_BYTES: usize = 16 * 1024 * 1024;

/// `KOSHA_INVERTED_PREFIX_INDEX`: whether new segments write the v9 blocked
/// `inverted.idx` + `inverted.prefix` sidecar.
///
/// Mirrors `KOSHA_DOC_STORE_COMPRESSION`:
/// - `auto` (default): fresh flushes keep monolithic v6 for rolling-upgrade
///   safety, while compaction preserves blocked format when any input uses it.
/// - `on` / `1` / `true`: emit blocked v9 + `inverted.prefix` on all new
///   flushes and compactions.
/// - `off` / `0` / `false`: always emit monolithic v6 (clean rollback path).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum InvertedPrefixMode {
    #[default]
    Auto,
    Off,
    On,
}

impl InvertedPrefixMode {
    pub fn from_env() -> Self {
        Self::parse(std::env::var("KOSHA_INVERTED_PREFIX_INDEX").ok().as_deref())
    }

    pub fn parse(raw: Option<&str>) -> Self {
        match raw.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
            None | Some("") | Some("auto") => Self::Auto,
            Some("off") | Some("0") | Some("false") => Self::Off,
            Some("on") | Some("1") | Some("true") => Self::On,
            Some(other) => {
                eprintln!("WARN: KOSHA_INVERTED_PREFIX_INDEX={other} not auto|off|on — using auto");
                Self::Auto
            }
        }
    }

    pub fn should_write(self, inherit_from_inputs: bool) -> bool {
        match self {
            Self::On => true,
            Self::Off => false,
            Self::Auto => inherit_from_inputs,
        }
    }
}

/// Process-wide per-segment budget for decoded dictionary blocks
/// (`KOSHA_DICT_BLOCK_CACHE_MAX_BYTES`, default 4 MiB, `0` disables).
fn dict_block_cache_max_bytes() -> usize {
    static BUDGET: OnceLock<usize> = OnceLock::new();
    *BUDGET.get_or_init(|| {
        std::env::var("KOSHA_DICT_BLOCK_CACHE_MAX_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(4 * 1024 * 1024)
    })
}

/// One byte range inside `inverted.idx` representing a single compressed
/// dictionary block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DictBlockSpan {
    pub block_idx: usize,
    pub offset: u64,
    pub len: u64,
}

/// One term entry resolved from a dictionary block.
#[derive(Debug, Clone)]
pub(crate) struct ResolvedTermEntry {
    pub term_idx: usize,
    pub blob_id: usize,
    pub postings_off: usize,
    pub postings_len: usize,
    pub tier: Option<TierTerm>,
}

/// Result of looking up a term in [`BlockedToc`].
pub(crate) enum BlockLookup {
    Found(ResolvedTermEntry),
    Absent,
    /// The dictionary block covering this term is not local (neither whole
    /// `inverted.idx` nor a covering span in `inverted.idx.spans/`), or failed
    /// to decode. Callers must flag a read failure rather than treating the
    /// term as absent.
    Unavailable,
}

/// One sorted term entry passed to [`encode_blocked_inverted`].
pub(crate) struct BlockedTermInput<'a> {
    pub term: &'a str,
    pub blob_id: u32,
    pub postings_off: u64,
    pub postings_len: u32,
    pub tier: Option<TierTermInput<'a>>,
}

/// Optional v8 tier metadata for one term.
pub(crate) struct TierTermInput<'a> {
    pub df: u32,
    pub tail_start: u64,
    pub tail_len: u32,
    pub frontier: &'a [(u32, u32)],
}

#[derive(Debug, Clone, Copy)]
struct PrefixBlockMeta {
    first_term_off: u32,
    first_term_len: u32,
    first_term_idx: u32,
    block_term_count: u32,
    block_off: u64,
    block_len: u32,
}

/// Resident sparse prefix index parsed from `inverted.prefix` (or the tail of
/// a v9 `inverted.idx`).
#[derive(Debug, Clone)]
pub struct InvertedPrefixIndex {
    postings_encoding_version: u32,
    term_count: usize,
    shard_count: usize,
    inverted_file_len: u64,
    shard_bitmap: [u8; 32],
    blocks: Vec<PrefixBlockMeta>,
    first_terms_pool: String,
}

impl InvertedPrefixIndex {
    pub fn parse(raw: &[u8]) -> Result<Self, KoshaError> {
        let payload = read_inverted_payload(raw.to_vec())?;
        Self::parse_uncompressed(&payload)
    }

    pub fn parse_uncompressed(data: &[u8]) -> Result<Self, KoshaError> {
        let corrupt = |msg: &str| KoshaError::CorruptSegment(format!("inverted.prefix: {msg}"));
        if data.len() < INVERTED_PREFIX_HEADER_LEN {
            return Err(corrupt("truncated header"));
        }
        if data[0..4] != INVERTED_PREFIX_MAGIC.to_le_bytes() {
            return Err(corrupt("invalid magic"));
        }
        let version = u32::from_le_bytes(data[4..8].try_into().unwrap());
        if version != INVERTED_PREFIX_VERSION {
            return Err(corrupt(&format!("unsupported version {version}")));
        }
        let postings_encoding_version = u32::from_le_bytes(data[8..12].try_into().unwrap());
        if !is_inner_split_version(postings_encoding_version) {
            return Err(corrupt(&format!(
                "unsupported postings encoding version {postings_encoding_version}"
            )));
        }
        let term_count = u32::from_le_bytes(data[12..16].try_into().unwrap()) as usize;
        let shard_count = u32::from_le_bytes(data[16..20].try_into().unwrap()) as usize;
        if !valid_posting_blob_shards(shard_count) {
            return Err(corrupt(&format!("unsupported shard count {shard_count}")));
        }
        let block_count = u32::from_le_bytes(data[20..24].try_into().unwrap()) as usize;
        let inverted_file_len = u64::from_le_bytes(data[24..32].try_into().unwrap());
        let mut shard_bitmap = [0u8; 32];
        shard_bitmap.copy_from_slice(&data[32..64]);
        if (term_count == 0) != (block_count == 0) {
            return Err(corrupt("term_count/block_count zero mismatch"));
        }
        let table_bytes = block_count
            .checked_mul(INVERTED_PREFIX_ENTRY_LEN)
            .ok_or_else(|| corrupt("block table overflows"))?;
        let pool_start = INVERTED_PREFIX_HEADER_LEN
            .checked_add(table_bytes)
            .ok_or_else(|| corrupt("block table overflows"))?;
        if pool_start > data.len() {
            return Err(corrupt("block table truncated"));
        }
        let pool_slice = &data[pool_start..];
        let first_terms_pool = std::str::from_utf8(pool_slice)
            .map_err(|_| corrupt("first_terms pool is not valid UTF-8"))?
            .to_owned();

        let mut blocks: Vec<PrefixBlockMeta> = Vec::with_capacity(block_count);
        let mut expected_term_idx: u32 = 0;
        let mut prev_block_end: u64 = BLOCKED_INVERTED_HEADER_LEN as u64;
        for i in 0..block_count {
            let base = INVERTED_PREFIX_HEADER_LEN + i * INVERTED_PREFIX_ENTRY_LEN;
            let e = &data[base..base + INVERTED_PREFIX_ENTRY_LEN];
            let first_term_off = u32::from_le_bytes(e[0..4].try_into().unwrap());
            let first_term_len = u32::from_le_bytes(e[4..8].try_into().unwrap());
            let first_term_idx = u32::from_le_bytes(e[8..12].try_into().unwrap());
            let block_term_count = u32::from_le_bytes(e[12..16].try_into().unwrap());
            let block_off = u64::from_le_bytes(e[16..24].try_into().unwrap());
            let block_len = u32::from_le_bytes(e[24..28].try_into().unwrap());

            if block_term_count == 0 {
                return Err(corrupt("empty dictionary block"));
            }
            if first_term_idx != expected_term_idx {
                return Err(corrupt("non-contiguous first_term_idx"));
            }
            expected_term_idx = expected_term_idx
                .checked_add(block_term_count)
                .ok_or_else(|| corrupt("term_count overflow"))?;

            let term_end = (first_term_off as usize)
                .checked_add(first_term_len as usize)
                .filter(|&end| end <= first_terms_pool.len())
                .ok_or_else(|| corrupt("first_term out of pool bounds"))?;
            let term = first_terms_pool
                .get(first_term_off as usize..term_end)
                .ok_or_else(|| corrupt("first_term not on UTF-8 boundary"))?;
            if let Some(prev) = blocks.last() {
                let prev_term = &first_terms_pool[prev.first_term_off as usize
                    ..(prev.first_term_off + prev.first_term_len) as usize];
                if prev_term >= term {
                    return Err(corrupt("first_terms are not strictly sorted"));
                }
            }

            if block_off < prev_block_end || block_len == 0 {
                return Err(corrupt("overlapping or empty block span"));
            }
            let block_end = block_off
                .checked_add(u64::from(block_len))
                .filter(|&end| end <= inverted_file_len)
                .ok_or_else(|| corrupt("block span exceeds inverted_file_len"))?;
            prev_block_end = block_end;

            blocks.push(PrefixBlockMeta {
                first_term_off,
                first_term_len,
                first_term_idx,
                block_term_count,
                block_off,
                block_len,
            });
        }
        if expected_term_idx as usize != term_count {
            return Err(corrupt("block term counts do not sum to term_count"));
        }

        Ok(Self {
            postings_encoding_version,
            term_count,
            shard_count,
            inverted_file_len,
            shard_bitmap,
            blocks,
            first_terms_pool,
        })
    }

    /// Posting shard filenames referenced by at least one term in this segment,
    /// resolved directly from the 256-bit header bitmap with zero `inverted.idx` I/O.
    pub fn shard_inventory(&self) -> std::collections::HashSet<String> {
        let mut shards = std::collections::HashSet::new();
        for id in 0..self.shard_count.min(256) {
            if (self.shard_bitmap[id / 8] & (1u8 << (id % 8))) != 0 {
                shards.insert(posting_blob_file_for_id(id));
            }
        }
        shards
    }

    pub fn postings_encoding_version(&self) -> u32 {
        self.postings_encoding_version
    }

    pub fn term_count(&self) -> usize {
        self.term_count
    }

    pub fn shard_count(&self) -> usize {
        self.shard_count
    }

    pub fn block_count(&self) -> usize {
        self.blocks.len()
    }

    pub fn inverted_file_len(&self) -> u64 {
        self.inverted_file_len
    }

    pub fn is_tiered(&self) -> bool {
        self.postings_encoding_version == TIERED_SPLIT_INVERTED_VERSION
    }

    pub(crate) fn encoding(&self) -> Option<SplitPostingsEncoding> {
        let v = if self.postings_encoding_version == TIERED_SPLIT_INVERTED_VERSION {
            SKIP_SPLIT_INVERTED_VERSION
        } else {
            self.postings_encoding_version
        };
        match v {
            FIXED_SPLIT_INVERTED_VERSION => Some(SplitPostingsEncoding::Fixed32),
            SPLIT_INVERTED_VERSION => Some(SplitPostingsEncoding::VarintDelta),
            SKIP_SPLIT_INVERTED_VERSION
            | BITPACKED_SKIP_SPLIT_INVERTED_VERSION
            | PACKED_POSITIONS_INVERTED_VERSION => Some(SplitPostingsEncoding::SkipSplit(v)),
            _ => None,
        }
    }

    fn first_term(&self, block_idx: usize) -> &str {
        let b = &self.blocks[block_idx];
        &self.first_terms_pool
            [b.first_term_off as usize..(b.first_term_off + b.first_term_len) as usize]
    }

    /// Block index that could contain `term`, or `None` when `term` sorts
    /// before the segment's very first term (guaranteed absent).
    pub fn block_for_term(&self, term: &str) -> Option<usize> {
        if self.blocks.is_empty() {
            return None;
        }
        let pos = self.blocks.partition_point(|b| {
            let first = &self.first_terms_pool
                [b.first_term_off as usize..(b.first_term_off + b.first_term_len) as usize];
            first <= term
        });
        pos.checked_sub(1)
    }

    /// Contiguous range of blocks that could hold any term starting with
    /// `prefix`.
    pub fn blocks_for_prefix(&self, prefix: &str) -> Range<usize> {
        if self.blocks.is_empty() {
            return 0..0;
        }
        if prefix.is_empty() {
            return 0..self.blocks.len();
        }
        // First block whose `first_term > prefix` minus 1 is the earliest block
        // that can contain keys >= prefix (or 0 if prefix <= block[0].first_term).
        let start = self
            .blocks
            .partition_point(|b| {
                let first = &self.first_terms_pool
                    [b.first_term_off as usize..(b.first_term_off + b.first_term_len) as usize];
                first <= prefix
            })
            .saturating_sub(1);
        // Any block whose `first_term` is strictly greater than `prefix` and
        // does not start with `prefix` cannot contain any term with `prefix`.
        let mut end = start;
        while end < self.blocks.len() {
            let first = self.first_term(end);
            if first > prefix && !first.starts_with(prefix) {
                break;
            }
            end += 1;
        }
        start..end
    }

    pub fn block_span(&self, block_idx: usize) -> Option<DictBlockSpan> {
        let b = self.blocks.get(block_idx)?;
        Some(DictBlockSpan {
            block_idx,
            offset: b.block_off,
            len: u64::from(b.block_len),
        })
    }

    /// Deduplicated, offset-sorted dictionary block spans needed to resolve all
    /// of `terms`.
    pub fn block_spans_for_terms(&self, terms: &[String]) -> Vec<DictBlockSpan> {
        let mut indices: Vec<usize> = terms
            .iter()
            .filter_map(|t| self.block_for_term(t))
            .collect();
        indices.sort_unstable();
        indices.dedup();
        indices
            .into_iter()
            .filter_map(|i| self.block_span(i))
            .collect()
    }
}

fn is_inner_split_version(version: u32) -> bool {
    version != BLOCKED_SPLIT_INVERTED_VERSION && is_split_inverted_version(version)
}

#[derive(Debug, Clone, Copy)]
struct DictBlockEntry {
    term_off: u32,
    term_len: u32,
    blob_id: u32,
    postings_off: u64,
    postings_len: u32,
}

/// One decompressed dictionary block, backed by a single contiguous UTF-8
/// arena for all reconstructed terms.
pub(crate) struct DecodedDictBlock {
    first_term_idx: usize,
    terms_pool: String,
    entries: Vec<DictBlockEntry>,
    tier_terms: Option<Vec<TierTerm>>,
    charge: Option<crate::object_cache::Charge>,
}

impl DecodedDictBlock {
    fn decode(
        raw_frame: &[u8],
        first_term_idx: usize,
        expected_entries: usize,
        shard_count: usize,
        tiered: bool,
    ) -> Result<Self, KoshaError> {
        let corrupt = |msg: &str| KoshaError::CorruptSegment(format!("inverted dict block: {msg}"));
        if raw_frame.len() < BLOCK_HEADER_LEN {
            return Err(corrupt("truncated block header"));
        }
        let flags = raw_frame[0];
        let raw_len = u32::from_le_bytes(raw_frame[1..5].try_into().unwrap()) as usize;
        if raw_len > MAX_DICT_BLOCK_RAW_BYTES {
            return Err(corrupt("block raw_len exceeds limit"));
        }
        let owned;
        let payload: &[u8] = match flags {
            BLOCK_FLAG_RAW => {
                let slice = &raw_frame[BLOCK_HEADER_LEN..];
                if slice.len() != raw_len {
                    return Err(corrupt("raw block length mismatch"));
                }
                slice
            }
            BLOCK_FLAG_ZSTD => {
                owned = zstd::bulk::decompress(&raw_frame[BLOCK_HEADER_LEN..], raw_len)
                    .map_err(|e| corrupt(&format!("zstd decompress failed: {e}")))?;
                if owned.len() != raw_len {
                    return Err(corrupt("decompressed block length mismatch"));
                }
                &owned
            }
            _ => return Err(corrupt("unknown block compression flag")),
        };

        if payload.len() < 4 {
            return Err(corrupt("truncated entry count"));
        }
        let entry_count = u32::from_le_bytes(payload[0..4].try_into().unwrap()) as usize;
        if entry_count != expected_entries {
            return Err(corrupt("entry count does not match prefix index"));
        }

        let mut cursor = &payload[4..];
        let mut terms_pool = String::with_capacity(payload.len().min(64 * 1024));
        let mut entries = Vec::with_capacity(entry_count);
        let mut tier_terms = tiered.then(|| Vec::with_capacity(entry_count));
        let mut prev_term_off = 0usize;
        let mut prev_term_len = 0usize;
        let mut scratch: Vec<u8> = Vec::with_capacity(128);

        for i in 0..entry_count {
            let shared_prefix = take_var_u32(&mut cursor)
                .ok_or_else(|| corrupt("truncated shared_prefix"))?
                as usize;
            let suffix_len =
                take_var_u32(&mut cursor).ok_or_else(|| corrupt("truncated suffix_len"))? as usize;
            if suffix_len > cursor.len() {
                return Err(corrupt("truncated suffix bytes"));
            }
            let suffix = &cursor[..suffix_len];
            cursor = &cursor[suffix_len..];

            if i == 0 && shared_prefix != 0 {
                return Err(corrupt("first entry in block has non-zero shared prefix"));
            }
            if shared_prefix > prev_term_len {
                return Err(corrupt("shared_prefix exceeds previous term length"));
            }
            let term_off = terms_pool.len();
            if shared_prefix > 0 {
                scratch.clear();
                scratch.extend_from_slice(
                    &terms_pool.as_bytes()[prev_term_off..prev_term_off + shared_prefix],
                );
                scratch.extend_from_slice(suffix);
                let term_str =
                    std::str::from_utf8(&scratch).map_err(|_| corrupt("term is not UTF-8"))?;
                terms_pool.push_str(term_str);
            } else {
                let term_str =
                    std::str::from_utf8(suffix).map_err(|_| corrupt("term is not UTF-8"))?;
                terms_pool.push_str(term_str);
            }
            let term_len = terms_pool.len() - term_off;
            if i > 0 {
                let prev = &terms_pool[prev_term_off..prev_term_off + prev_term_len];
                let curr = &terms_pool[term_off..term_off + term_len];
                if prev >= curr {
                    return Err(corrupt("block terms are not strictly sorted"));
                }
            }
            prev_term_off = term_off;
            prev_term_len = term_len;

            let blob_id = take_var_u32(&mut cursor).ok_or_else(|| corrupt("truncated blob_id"))?;
            if blob_id as usize >= shard_count {
                return Err(corrupt("blob_id exceeds shard_count"));
            }
            let postings_off =
                take_var_u64(&mut cursor).ok_or_else(|| corrupt("truncated postings_off"))?;
            let postings_len =
                take_var_u32(&mut cursor).ok_or_else(|| corrupt("truncated postings_len"))?;

            if let Some(tiers) = &mut tier_terms {
                let df = take_var_u32(&mut cursor).ok_or_else(|| corrupt("truncated tier df"))?;
                let tail_start = take_var_u64(&mut cursor)
                    .ok_or_else(|| corrupt("truncated tier tail_start"))?;
                let tail_len =
                    take_var_u32(&mut cursor).ok_or_else(|| corrupt("truncated tier tail_len"))?;
                let tail_end = tail_start
                    .checked_add(u64::from(tail_len))
                    .ok_or_else(|| corrupt("tier tail_end overflow"))?;
                let count = take_var_u32(&mut cursor)
                    .ok_or_else(|| corrupt("truncated frontier count"))?
                    as usize;
                let mut frontier = Vec::with_capacity(count);
                for _ in 0..count {
                    let dl = take_var_u32(&mut cursor)
                        .ok_or_else(|| corrupt("truncated frontier dl"))?;
                    let tf = take_var_u32(&mut cursor)
                        .ok_or_else(|| corrupt("truncated frontier tf"))?;
                    frontier.push((dl, tf));
                }
                tiers.push(TierTerm {
                    df,
                    tail_start,
                    tail_end,
                    frontier,
                });
            }

            entries.push(DictBlockEntry {
                term_off: term_off as u32,
                term_len: term_len as u32,
                blob_id,
                postings_off,
                postings_len,
            });
        }
        if !cursor.is_empty() {
            return Err(corrupt("trailing bytes in dictionary block"));
        }

        Ok(Self {
            first_term_idx,
            terms_pool,
            entries,
            tier_terms,
            charge: None,
        })
    }

    fn approx_bytes(&self) -> usize {
        self.terms_pool.capacity()
            + self.entries.capacity() * std::mem::size_of::<DictBlockEntry>()
            + self.tier_terms.as_ref().map_or(0, |v| {
                v.capacity() * std::mem::size_of::<TierTerm>()
                    + v.iter().map(|t| t.frontier.capacity() * 8).sum::<usize>()
            })
    }

    fn term_at(&self, local_idx: usize) -> &str {
        let e = &self.entries[local_idx];
        &self.terms_pool[e.term_off as usize..(e.term_off + e.term_len) as usize]
    }

    fn lookup(&self, term: &str) -> Option<ResolvedTermEntry> {
        let mut lo = 0usize;
        let mut hi = self.entries.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.term_at(mid).cmp(term) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => {
                    let e = &self.entries[mid];
                    return Some(ResolvedTermEntry {
                        term_idx: self.first_term_idx + mid,
                        blob_id: e.blob_id as usize,
                        postings_off: e.postings_off as usize,
                        postings_len: e.postings_len as usize,
                        tier: self.tier_terms.as_ref().map(|t| t[mid].clone()),
                    });
                }
            }
        }
        None
    }
}

/// Full flat term arena lazily materialized from a blocked `inverted.idx` ONLY
/// when a caller invokes `all_terms()` or `term_dictionary()` (wildcard / fuzzy
/// queries). Normal BM25 point lookups never populate this.
pub(crate) struct FullTermArena {
    pool: String,
    spans: Vec<(u32, u32)>,
    postings_lens: Vec<u32>,
}

impl FullTermArena {
    pub(crate) fn len(&self) -> usize {
        self.spans.len()
    }

    pub(crate) fn term(&self, i: usize) -> &str {
        let (off, len) = self.spans[i];
        &self.pool[off as usize..(off + len) as usize]
    }

    pub(crate) fn postings_len(&self, i: usize) -> u32 {
        self.postings_lens[i]
    }

    pub(crate) fn all_terms(&self) -> Vec<&str> {
        (0..self.spans.len()).map(|i| self.term(i)).collect()
    }
}

/// Blocked dictionary backing for [`crate::SplitInvertedIndex`].
pub(crate) struct BlockedToc {
    prefix: InvertedPrefixIndex,
    segment_dir: PathBuf,
    block_cache: crate::object_cache::TextCache<DecodedDictBlock>,
    /// Lazily materialized only if `all_terms()` / `term_dictionary()` is
    /// called (wildcard / fuzzy). Populated via `OnceLock::set` ONLY once all
    /// blocks are successfully read, so a transient miss never caches an empty
    /// dictionary and self-heals once whole `inverted.idx` lands.
    full_terms: OnceLock<Arc<FullTermArena>>,
}

impl BlockedToc {
    pub(crate) fn new(
        prefix: InvertedPrefixIndex,
        segment_dir: PathBuf,
        account: Option<Arc<dyn PostingsMemoryAccount + Send + Sync>>,
    ) -> Self {
        Self {
            prefix,
            segment_dir,
            block_cache: crate::object_cache::TextCache::new(
                dict_block_cache_max_bytes(),
                account,
                crate::object_cache::Kind::Dictionary,
            ),
            full_terms: OnceLock::new(),
        }
    }

    pub(crate) fn shard_count(&self) -> usize {
        self.prefix.shard_count()
    }

    pub(crate) fn is_tiered(&self) -> bool {
        self.prefix.is_tiered()
    }

    pub(crate) fn dict_block_spans(&self, terms: &[String]) -> Vec<DictBlockSpan> {
        self.prefix.block_spans_for_terms(terms)
    }

    /// Look up one term, loading at most one ~10 KiB compressed dictionary
    /// block from `block_cache`, local `inverted.idx`, or `inverted.idx.spans/`.
    pub(crate) fn lookup(&self, term: &str) -> BlockLookup {
        let Some(block_idx) = self.prefix.block_for_term(term) else {
            return BlockLookup::Absent;
        };
        let Some(block) = self.load_block(block_idx) else {
            return BlockLookup::Unavailable;
        };
        match block.lookup(term) {
            Some(entry) => BlockLookup::Found(entry),
            None => BlockLookup::Absent,
        }
    }

    /// Resolve posting spans for `terms`. Returns `Err` if any covering
    /// dictionary block is unavailable or corrupt so hydration can fall back
    /// cleanly instead of misclassifying present terms as absent.
    pub(crate) fn term_spans(&self, terms: &[String]) -> Result<Vec<TermSpan>, KoshaError> {
        let mut seen = std::collections::HashSet::new();
        let mut out = Vec::new();
        for term in terms {
            if !seen.insert(term.as_str()) {
                continue;
            }
            match self.lookup(term) {
                BlockLookup::Found(entry) => out.push(TermSpan {
                    term: term.clone(),
                    file: posting_blob_file_for_id(entry.blob_id),
                    start: entry.postings_off as u64,
                    len: entry.postings_len as u64,
                }),
                BlockLookup::Absent => {}
                BlockLookup::Unavailable => {
                    return Err(KoshaError::NotFound(format!(
                        "{}/inverted.idx: dictionary block for term {term:?} is not local",
                        self.segment_dir.display()
                    )));
                }
            }
        }
        Ok(out)
    }

    /// Read and decode all terms matching `key_prefix` by touching only the
    /// blocks overlapping `key_prefix`.
    pub(crate) fn keys_with_prefix_bounded(
        &self,
        key_prefix: &str,
        limit: usize,
        mut keep: impl FnMut(&str) -> bool,
    ) -> Result<Option<Vec<String>>, KoshaError> {
        let mut keys = Vec::new();
        for block_idx in self.prefix.blocks_for_prefix(key_prefix) {
            let Some(block) = self.load_block(block_idx) else {
                return Err(KoshaError::NotFound(format!(
                    "{}/inverted.idx: dictionary block {block_idx} is not local",
                    self.segment_dir.display()
                )));
            };
            let start = block.entries.partition_point(|e| {
                &block.terms_pool[e.term_off as usize..(e.term_off + e.term_len) as usize]
                    < key_prefix
            });
            for local_i in start..block.entries.len() {
                let term = block.term_at(local_i);
                if !term.starts_with(key_prefix) {
                    return Ok(Some(keys));
                }
                if keep(term) {
                    if keys.len() == limit {
                        return Ok(None);
                    }
                    keys.push(term.to_string());
                }
            }
        }
        Ok(Some(keys))
    }

    /// Expand `key_prefix` over only the dictionary blocks overlapping it,
    /// selecting at most `max_expansions` terms prioritized by exact match and
    /// then largest `postings_len` (#945). Never materializes `full_term_arena`.
    pub(crate) fn expand_prefix_ranked(
        &self,
        key_prefix: &str,
        max_expansions: usize,
    ) -> Result<kosha_core::PrefixExpandResult, KoshaError> {
        if key_prefix.is_empty() {
            return Ok(kosha_core::PrefixExpandResult::default());
        }
        let mut top = kosha_core::prefix::PrefixTopK::new(max_expansions);
        let mut scanned = 0usize;
        for block_idx in self.prefix.blocks_for_prefix(key_prefix) {
            let Some(block) = self.load_block(block_idx) else {
                return Err(KoshaError::NotFound(format!(
                    "{}/inverted.idx: dictionary block {block_idx} is not local",
                    self.segment_dir.display()
                )));
            };
            let start = block.entries.partition_point(|e| {
                &block.terms_pool[e.term_off as usize..(e.term_off + e.term_len) as usize]
                    < key_prefix
            });
            for local_i in start..block.entries.len() {
                let term = block.term_at(local_i);
                if !term.starts_with(key_prefix) {
                    return Ok(top.finish());
                }
                if scanned >= kosha_core::prefix::PREFIX_RANK_SCAN_LIMIT {
                    top.mark_truncated();
                    return Ok(top.finish());
                }
                let postings_len = block.entries[local_i].postings_len;
                top.push(term.to_string(), 0, term == key_prefix, postings_len);
                scanned += 1;
            }
        }
        Ok(top.finish())
    }

    /// Load every term in sorted order (used only by wildcard / fuzzy / tests).
    /// Returns `None` if whole `inverted.idx` / blocks are not local yet.
    pub(crate) fn full_term_arena(&self) -> Option<&Arc<FullTermArena>> {
        if let Some(arena) = self.full_terms.get() {
            return Some(arena);
        }
        let mut pool = String::new();
        let mut spans = Vec::with_capacity(self.prefix.term_count());
        let mut postings_lens = Vec::with_capacity(self.prefix.term_count());
        let mut file = fs::File::open(self.segment_dir.join("inverted.idx")).ok();
        let span_index = if file.is_none() {
            Some(span_cache::SpanIndex::load(
                &self.segment_dir,
                "inverted.idx",
            ))
        } else {
            None
        };
        for block_idx in 0..self.prefix.block_count() {
            let block = if let Some(hit) = self.block_cache.get(block_idx) {
                hit
            } else {
                let meta = &self.prefix.blocks[block_idx];
                let raw = read_block_bytes_with(
                    &self.segment_dir,
                    &mut file,
                    span_index.as_ref(),
                    meta.block_off,
                    u64::from(meta.block_len),
                )?;
                Arc::new(
                    DecodedDictBlock::decode(
                        &raw,
                        meta.first_term_idx as usize,
                        meta.block_term_count as usize,
                        self.prefix.shard_count(),
                        self.prefix.is_tiered(),
                    )
                    .ok()?,
                )
            };
            let base = pool.len();
            pool.push_str(&block.terms_pool);
            for e in &block.entries {
                spans.push((base as u32 + e.term_off, e.term_len));
                postings_lens.push(e.postings_len);
            }
        }
        let arena = Arc::new(FullTermArena {
            pool,
            spans,
            postings_lens,
        });
        let _ = self.full_terms.set(arena);
        self.full_terms.get()
    }

    /// Collect all posting shard filenames referenced across this segment
    /// directly from the resident prefix header bitmap (no `inverted.idx` I/O).
    pub(crate) fn shard_inventory(&self) -> Result<std::collections::HashSet<String>, KoshaError> {
        Ok(self.prefix.shard_inventory())
    }

    fn load_block(&self, block_idx: usize) -> Option<Arc<DecodedDictBlock>> {
        if let Some(hit) = self.block_cache.get(block_idx) {
            return Some(hit);
        }
        let meta = self.prefix.blocks.get(block_idx)?;
        let raw = self.read_block_bytes(meta.block_off, u64::from(meta.block_len))?;
        let block = DecodedDictBlock::decode(
            &raw,
            meta.first_term_idx as usize,
            meta.block_term_count as usize,
            self.prefix.shard_count(),
            self.prefix.is_tiered(),
        )
        .ok()?;
        let approx = block.approx_bytes();
        let admit = self.block_cache.admit_on_miss(block_idx);
        Some(
            self.block_cache
                .publish(block_idx, block, approx, admit, |v, c| v.charge = Some(c)),
        )
    }

    fn read_block_bytes(&self, offset: u64, len: u64) -> Option<Vec<u8>> {
        let end = offset.checked_add(len)?;
        if let Some(bytes) =
            read_whole_file_range(&self.segment_dir.join("inverted.idx"), offset, len)
        {
            return Some(bytes);
        }
        let spans = span_cache::SpanIndex::load(&self.segment_dir, "inverted.idx");
        if let Some(bytes) = spans.read(offset, end) {
            return Some(bytes);
        }
        // Background promotion may have landed the whole file and dropped the
        // spans between the two checks.
        read_whole_file_range(&self.segment_dir.join("inverted.idx"), offset, len)
    }
}

fn read_whole_file_range(path: &Path, offset: u64, len: u64) -> Option<Vec<u8>> {
    let mut file = fs::File::open(path).ok()?;
    let end = offset.checked_add(len)?;
    if file.metadata().ok()?.len() < end {
        return None;
    }
    file.seek(SeekFrom::Start(offset)).ok()?;
    let mut buf = vec![0u8; len as usize];
    file.read_exact(&mut buf).ok()?;
    Some(buf)
}

fn read_block_bytes_with(
    segment_dir: &Path,
    file: &mut Option<fs::File>,
    spans: Option<&span_cache::SpanIndex>,
    offset: u64,
    len: u64,
) -> Option<Vec<u8>> {
    let end = offset.checked_add(len)?;
    if let Some(f) = file.as_mut() {
        if f.metadata().ok()?.len() >= end && f.seek(SeekFrom::Start(offset)).is_ok() {
            let mut buf = vec![0u8; len as usize];
            if f.read_exact(&mut buf).is_ok() {
                return Some(buf);
            }
        }
    }
    if let Some(idx) = spans {
        if let Some(bytes) = idx.read(offset, end) {
            return Some(bytes);
        }
    }
    read_whole_file_range(&segment_dir.join("inverted.idx"), offset, len)
}

/// Read the [`InvertedPrefixIndex`] from a local v9 `inverted.idx` by seeking
/// straight to `prefix_index_offset` — never reading the body blocks.
pub fn read_prefix_from_blocked_inverted(path: &Path) -> Result<InvertedPrefixIndex, KoshaError> {
    let corrupt = |msg: &str| KoshaError::CorruptSegment(format!("blocked inverted.idx: {msg}"));
    let mut file = fs::File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut header = [0u8; BLOCKED_INVERTED_HEADER_LEN];
    file.read_exact(&mut header)
        .map_err(|_| corrupt("truncated 32-byte header"))?;
    if header[0..4] != INVERTED_MAGIC.to_le_bytes() {
        return Err(corrupt("invalid magic"));
    }
    let version = u32::from_le_bytes(header[4..8].try_into().unwrap());
    if version != BLOCKED_SPLIT_INVERTED_VERSION {
        return Err(corrupt(&format!(
            "expected version {BLOCKED_SPLIT_INVERTED_VERSION}, got {version}"
        )));
    }
    let prefix_off = u64::from_le_bytes(header[24..32].try_into().unwrap());
    if prefix_off < BLOCKED_INVERTED_HEADER_LEN as u64 || prefix_off > file_len {
        return Err(corrupt("prefix_index_offset out of bounds"));
    }
    let prefix_len = (file_len - prefix_off) as usize;
    file.seek(SeekFrom::Start(prefix_off))?;
    let mut raw_prefix = vec![0u8; prefix_len];
    file.read_exact(&mut raw_prefix)?;
    let prefix = InvertedPrefixIndex::parse(&raw_prefix)?;
    let header_terms = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
    let header_shards = u32::from_le_bytes(header[12..16].try_into().unwrap()) as usize;
    let header_encoding = u32::from_le_bytes(header[16..20].try_into().unwrap());
    let header_blocks = u32::from_le_bytes(header[20..24].try_into().unwrap()) as usize;
    if prefix.term_count() != header_terms
        || prefix.shard_count() != header_shards
        || prefix.postings_encoding_version() != header_encoding
        || prefix.block_count() != header_blocks
        || prefix.inverted_file_len() != file_len
    {
        return Err(corrupt("header does not match trailing prefix index"));
    }
    Ok(prefix)
}

/// Read the [`InvertedPrefixIndex`] from `inverted.prefix` (preferred when
/// present) or from the tail of a local v9 `inverted.idx`.
pub fn read_local_inverted_prefix(segment_dir: &Path) -> Result<InvertedPrefixIndex, KoshaError> {
    let sidecar = segment_dir.join(INVERTED_PREFIX_FILE);
    if sidecar.is_file() {
        let raw = fs::read(&sidecar)?;
        return InvertedPrefixIndex::parse(&raw);
    }
    read_prefix_from_blocked_inverted(&segment_dir.join("inverted.idx"))
}

/// Whether `segment_dir` has either `inverted.prefix` or a local v9 blocked
/// `inverted.idx`. Reads at most 8 bytes from `inverted.idx`.
pub fn is_blocked_inverted_local(segment_dir: &Path) -> bool {
    if segment_dir.join(INVERTED_PREFIX_FILE).is_file() {
        return true;
    }
    let Ok(mut file) = fs::File::open(segment_dir.join("inverted.idx")) else {
        return false;
    };
    let mut head = [0u8; 8];
    file.read_exact(&mut head).is_ok()
        && head[0..4] == INVERTED_MAGIC.to_le_bytes()
        && head[4..8] == BLOCKED_SPLIT_INVERTED_VERSION.to_le_bytes()
}

/// Byte size of the trailing prefix index inside a local v9 `inverted.idx`
/// (for accurate `approx_segment_bytes` when `inverted.prefix` isn't present).
pub fn blocked_inverted_prefix_bytes(segment_dir: &Path) -> Option<u64> {
    let mut file = fs::File::open(segment_dir.join("inverted.idx")).ok()?;
    let file_len = file.metadata().ok()?.len();
    let mut header = [0u8; BLOCKED_INVERTED_HEADER_LEN];
    file.read_exact(&mut header).ok()?;
    if header[0..4] != INVERTED_MAGIC.to_le_bytes()
        || header[4..8] != BLOCKED_SPLIT_INVERTED_VERSION.to_le_bytes()
    {
        return None;
    }
    let prefix_off = u64::from_le_bytes(header[24..32].try_into().unwrap());
    file_len.checked_sub(prefix_off)
}

/// Read the dictionary block byte ranges inside `inverted.idx` needed for
/// `terms`, using only `inverted.prefix` (or the tail of local v9 `inverted.idx`).
pub fn inverted_prefix_block_spans(
    segment_dir: &Path,
    terms: &[String],
) -> Result<Vec<DictBlockSpan>, KoshaError> {
    let prefix = read_local_inverted_prefix(segment_dir)?;
    Ok(prefix.block_spans_for_terms(terms))
}

/// Encode sorted term entries into `(inverted.idx bytes, inverted.prefix bytes)`.
pub(crate) fn encode_blocked_inverted(
    entries: &[BlockedTermInput<'_>],
    postings_encoding_version: u32,
    shard_count: usize,
    target_block_bytes: usize,
) -> Result<(Vec<u8>, Vec<u8>), KoshaError> {
    if !is_inner_split_version(postings_encoding_version) {
        return Err(KoshaError::CorruptSegment(format!(
            "cannot wrap postings version {postings_encoding_version} in blocked dictionary"
        )));
    }
    if !valid_posting_blob_shards(shard_count) {
        return Err(KoshaError::CorruptSegment(format!(
            "invalid shard_count {shard_count}"
        )));
    }
    let target = target_block_bytes.max(1);
    let tiered = postings_encoding_version == TIERED_SPLIT_INVERTED_VERSION;

    // Reserve 32-byte header; fill after blocks + prefix are serialized.
    let mut idx_buf = vec![0u8; BLOCKED_INVERTED_HEADER_LEN];
    let mut block_metas: Vec<PrefixBlockMeta> = Vec::new();
    let mut first_terms_pool = String::new();
    let mut shard_bitmap = [0u8; 32];

    let mut pos = 0usize;
    while pos < entries.len() {
        let block_start_idx = pos;
        let mut raw_body = Vec::with_capacity(target + 256);
        // Reserve 4 bytes for entry_count.
        raw_body.extend_from_slice(&0u32.to_le_bytes());

        let mut prev_term: &str = "";
        let mut count_in_block = 0u32;
        while pos < entries.len() {
            let item = &entries[pos];
            if (item.blob_id as usize) < 256 {
                shard_bitmap[(item.blob_id as usize) / 8] |= 1u8 << ((item.blob_id as usize) % 8);
            }
            let shared = if count_in_block == 0 {
                0
            } else {
                common_prefix_len(prev_term.as_bytes(), item.term.as_bytes())
            };
            let suffix = &item.term.as_bytes()[shared..];
            put_var_u32(&mut raw_body, shared as u32);
            put_var_u32(&mut raw_body, suffix.len() as u32);
            raw_body.extend_from_slice(suffix);
            put_var_u32(&mut raw_body, item.blob_id);
            put_var_u64(&mut raw_body, item.postings_off);
            put_var_u32(&mut raw_body, item.postings_len);
            if tiered {
                let tier = item.tier.as_ref().ok_or_else(|| {
                    KoshaError::CorruptSegment(
                        "tiered blocked dictionary missing tier metadata".into(),
                    )
                })?;
                put_var_u32(&mut raw_body, tier.df);
                put_var_u64(&mut raw_body, tier.tail_start);
                put_var_u32(&mut raw_body, tier.tail_len);
                put_var_u32(&mut raw_body, tier.frontier.len() as u32);
                for &(dl, tf) in tier.frontier {
                    put_var_u32(&mut raw_body, dl);
                    put_var_u32(&mut raw_body, tf);
                }
            }
            prev_term = item.term;
            count_in_block += 1;
            pos += 1;
            if raw_body.len() >= target {
                break;
            }
        }
        raw_body[0..4].copy_from_slice(&count_in_block.to_le_bytes());

        let block_off = idx_buf.len() as u64;
        let raw_len = u32::try_from(raw_body.len()).map_err(|_| {
            KoshaError::CorruptSegment("dictionary block exceeds u32 length".into())
        })?;
        let compressed = if raw_body.len() >= 128 {
            zstd::bulk::compress(&raw_body, INVERTED_COMPRESSION_LEVEL)
                .ok()
                .filter(|c| c.len() < raw_body.len())
        } else {
            None
        };
        match compressed {
            Some(c) => {
                idx_buf.push(BLOCK_FLAG_ZSTD);
                idx_buf.extend_from_slice(&raw_len.to_le_bytes());
                idx_buf.extend_from_slice(&c);
            }
            None => {
                idx_buf.push(BLOCK_FLAG_RAW);
                idx_buf.extend_from_slice(&raw_len.to_le_bytes());
                idx_buf.extend_from_slice(&raw_body);
            }
        }
        let block_len = u32::try_from(idx_buf.len() as u64 - block_off).map_err(|_| {
            KoshaError::CorruptSegment("compressed dictionary block exceeds u32".into())
        })?;

        let first_term = entries[block_start_idx].term;
        let first_term_off = u32::try_from(first_terms_pool.len())
            .map_err(|_| KoshaError::CorruptSegment("prefix index term pool exceeds u32".into()))?;
        first_terms_pool.push_str(first_term);
        block_metas.push(PrefixBlockMeta {
            first_term_off,
            first_term_len: first_term.len() as u32,
            first_term_idx: block_start_idx as u32,
            block_term_count: count_in_block,
            block_off,
            block_len,
        });
    }

    let prefix_index_offset = idx_buf.len() as u64;
    // Serialize the raw prefix index twice? No: serialize once with placeholder
    // `inverted_file_len`, compress/wrap if large, then patch if uncompressed.
    // Because compression depends on the final `inverted_file_len` (which equals
    // `prefix_index_offset + encoded_prefix.len()`), we compute `encoded_prefix`
    // in a short fixed-point loop (converges in at most 2 iterations, 1 when
    // uncompressed).
    let raw_prefix_len = INVERTED_PREFIX_HEADER_LEN
        + block_metas.len() * INVERTED_PREFIX_ENTRY_LEN
        + first_terms_pool.len();
    let mut raw_prefix = Vec::with_capacity(raw_prefix_len);
    raw_prefix.extend_from_slice(&INVERTED_PREFIX_MAGIC.to_le_bytes());
    raw_prefix.extend_from_slice(&INVERTED_PREFIX_VERSION.to_le_bytes());
    raw_prefix.extend_from_slice(&postings_encoding_version.to_le_bytes());
    raw_prefix.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    raw_prefix.extend_from_slice(&(shard_count as u32).to_le_bytes());
    raw_prefix.extend_from_slice(&(block_metas.len() as u32).to_le_bytes());
    raw_prefix.extend_from_slice(&0u64.to_le_bytes()); // patched below
    raw_prefix.extend_from_slice(&shard_bitmap);
    for b in &block_metas {
        raw_prefix.extend_from_slice(&b.first_term_off.to_le_bytes());
        raw_prefix.extend_from_slice(&b.first_term_len.to_le_bytes());
        raw_prefix.extend_from_slice(&b.first_term_idx.to_le_bytes());
        raw_prefix.extend_from_slice(&b.block_term_count.to_le_bytes());
        raw_prefix.extend_from_slice(&b.block_off.to_le_bytes());
        raw_prefix.extend_from_slice(&b.block_len.to_le_bytes());
    }
    raw_prefix.extend_from_slice(first_terms_pool.as_bytes());

    // Keep `inverted.prefix` raw when small, or KIZC-compressed when >= 4 KiB
    // (exact same rule as `maybe_compress_inverted`). When compressed, patch
    // `inverted_file_len` to match the final `idx_buf` length; if re-compressing
    // changes the compressed length by a byte or two, pad with nothing — simply
    // store `inverted_file_len = prefix_index_offset + raw_or_compressed.len()`
    // using an uncompressed sidecar if a 3-step fixed point doesn't settle
    // (in practice zstd output length settles in 2 iterations).
    let mut encoded_prefix = maybe_compress_inverted(&raw_prefix);
    let mut settled = false;
    for _ in 0..4 {
        let total_len = prefix_index_offset + encoded_prefix.len() as u64;
        raw_prefix[24..32].copy_from_slice(&total_len.to_le_bytes());
        let next = maybe_compress_inverted(&raw_prefix);
        if next.len() == encoded_prefix.len() {
            encoded_prefix = next;
            settled = true;
            break;
        }
        encoded_prefix = next;
    }
    if !settled {
        let total_len = prefix_index_offset + raw_prefix.len() as u64;
        raw_prefix[24..32].copy_from_slice(&total_len.to_le_bytes());
        encoded_prefix = raw_prefix;
    }

    idx_buf.extend_from_slice(&encoded_prefix);

    // Fill the 32-byte v9 header.
    idx_buf[0..4].copy_from_slice(&INVERTED_MAGIC.to_le_bytes());
    idx_buf[4..8].copy_from_slice(&BLOCKED_SPLIT_INVERTED_VERSION.to_le_bytes());
    idx_buf[8..12].copy_from_slice(&(entries.len() as u32).to_le_bytes());
    idx_buf[12..16].copy_from_slice(&(shard_count as u32).to_le_bytes());
    idx_buf[16..20].copy_from_slice(&postings_encoding_version.to_le_bytes());
    idx_buf[20..24].copy_from_slice(&(block_metas.len() as u32).to_le_bytes());
    idx_buf[24..32].copy_from_slice(&prefix_index_offset.to_le_bytes());

    Ok((idx_buf, encoded_prefix))
}

/// Convert an existing local monolithic split segment (v3–v8) in place into a
/// v9 blocked `inverted.idx` + `inverted.prefix` and flip
/// `footer.inverted_prefix_index = true`. Does not touch `doc_store.bin`,
/// `doc_store.offsets`, `postings-*.bin`, or vector files.
///
/// Returns `Ok(true)` if converted, `Ok(false)` if already blocked or non-split.
pub fn rewrite_inverted_to_blocked(
    segment_dir: &Path,
    target_block_bytes: Option<usize>,
) -> Result<bool, KoshaError> {
    if is_blocked_inverted_local(segment_dir) {
        return Ok(false);
    }
    let inv_path = segment_dir.join("inverted.idx");
    let raw = read_inverted_payload(fs::read(&inv_path)?)?;
    if !crate::SplitInvertedIndex::detect(&raw) {
        return Ok(false);
    }
    let toc_version = u32::from_le_bytes(raw[4..8].try_into().unwrap());
    if !is_inner_split_version(toc_version) {
        return Ok(false);
    }
    let split = crate::SplitInvertedIndex::from_bytes(raw, segment_dir.to_path_buf(), None)?;
    let shard_count = split.shard_count();
    let mut terms: Vec<String> = Vec::with_capacity(split.term_count);
    let mut meta: Vec<(u32, u64, u32)> = Vec::with_capacity(split.term_count);
    for i in 0..split.term_count {
        let (_, _, blob_id, p_off, p_len) = split.monolithic_raw_entry(i);
        terms.push(split.monolithic_term_at(i).to_owned());
        meta.push((blob_id as u32, p_off as u64, p_len as u32));
    }
    let tiers = split.monolithic_tier_terms();
    let inputs: Vec<BlockedTermInput<'_>> = terms
        .iter()
        .zip(&meta)
        .enumerate()
        .map(
            |(i, (term, &(blob_id, postings_off, postings_len)))| BlockedTermInput {
                term: term.as_str(),
                blob_id,
                postings_off,
                postings_len,
                tier: tiers.map(|ts| {
                    let t = &ts[i];
                    TierTermInput {
                        df: t.df,
                        tail_start: t.tail_start,
                        tail_len: (t.tail_end - t.tail_start) as u32,
                        frontier: &t.frontier,
                    }
                }),
            },
        )
        .collect();

    let (idx_bytes, prefix_bytes) = encode_blocked_inverted(
        &inputs,
        toc_version,
        shard_count,
        target_block_bytes.unwrap_or(DEFAULT_DICT_BLOCK_TARGET_BYTES),
    )?;

    let mut footer = crate::SegmentReader::read_footer(segment_dir)?;
    footer.inverted_prefix_index = true;
    let footer_json = serde_json::to_vec_pretty(&footer)
        .map_err(|e| KoshaError::Io(std::io::Error::other(e.to_string())))?;

    // Atomic temp-file writes so a crash never leaves half-written files.
    write_atomic(&segment_dir.join(INVERTED_PREFIX_FILE), &prefix_bytes)?;
    write_atomic(&inv_path, &idx_bytes)?;
    write_atomic(&segment_dir.join("footer.json"), &footer_json)?;
    Ok(true)
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), KoshaError> {
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

fn put_var_u64(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn take_var_u64(buf: &mut &[u8]) -> Option<u64> {
    let mut value = 0u64;
    let mut shift = 0u32;
    for _ in 0..10 {
        let (&byte, rest) = buf.split_first()?;
        *buf = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
        shift += 7;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        inverted_uses_posting_blobs, posting_blob_inventory, posting_blob_shard_count,
        posting_term_spans, SegmentReader, SegmentWriter,
    };
    use kosha_core::fuzzy::SortedTerms;
    use kosha_core::{Bm25Params, Document, DocumentId, Field, SegmentId};

    fn write_test_span(segment_dir: &Path, file: &str, start: u64, bytes: &[u8]) {
        let dir = span_cache::spans_dir(segment_dir, file);
        fs::create_dir_all(&dir).unwrap();
        let end = start + bytes.len() as u64;
        fs::write(dir.join(span_cache::span_file_name(start, end)), bytes).unwrap();
        span_cache::note_span_written(&dir, start, end, None);
    }

    fn test_dir(tag: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "kosha-ipx-test-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn rich_docs() -> Vec<Document> {
        let mut docs = Vec::new();
        // ~120 distinct sorted terms spanning ASCII, multi-byte UTF-8, and per-field keys.
        let extras = [
            "aardvark",
            "alpha",
            "apple",
            "banana",
            "café",
            "contract",
            "deliberation",
            "elephant",
            "falcon",
            "giraffe",
            "horizon",
            "indigo",
            "jackal",
            "kangaroo",
            "lemon",
            "mango",
            "nectar",
            "orchid",
            "papaya",
            "quartz",
            "raspberry",
            "saffron",
            "tangerine",
            "umbrella",
            "velvet",
            "walrus",
            "xenon",
            "yarrow",
            "zebra",
            "東京",
            "über",
        ];
        for i in 0..80usize {
            let extra = extras[i % extras.len()];
            let prefix_term = match i % 3 {
                0 => format!("aa_tok_{i:03}"),
                1 => format!("mm_tok_{i:03}"),
                _ => format!("zz_tok_{i:03}"),
            };
            docs.push(Document {
                id: DocumentId(format!("doc-{i:03}")),
                fields: vec![
                    Field::text("title", format!("heading {extra} {prefix_term}")),
                    Field::text(
                        "body",
                        format!("document {i} discusses {extra} and {prefix_term} term_{i:03}"),
                    ),
                ],
            });
        }
        docs
    }

    fn write_segment(dir: &Path, blocked: bool, target_block_bytes: usize) {
        let mut writer = SegmentWriter::new(SegmentId("seg-000001".into()), dir.to_path_buf())
            .with_inverted_prefix_index(blocked)
            .with_dict_block_target_bytes(target_block_bytes);
        for doc in rich_docs() {
            writer.add_document(doc.id, doc.fields);
        }
        writer.finalize(Bm25Params::default()).unwrap();
    }

    #[test]
    fn blocked_inverted_matches_monolithic_across_all_readers() {
        let mono_dir = test_dir("mono");
        let blk_dir = test_dir("blocked");
        write_segment(&mono_dir, false, DEFAULT_DICT_BLOCK_TARGET_BYTES);
        write_segment(&blk_dir, true, 96);

        let mono_footer = SegmentReader::read_footer(&mono_dir).unwrap();
        let blk_footer = SegmentReader::read_footer(&blk_dir).unwrap();
        assert!(!mono_footer.inverted_prefix_index);
        assert!(blk_footer.inverted_prefix_index);
        assert!(!mono_dir.join(INVERTED_PREFIX_FILE).exists());
        assert!(blk_dir.join(INVERTED_PREFIX_FILE).is_file());

        let prefix = read_local_inverted_prefix(&blk_dir).unwrap();
        assert!(
            prefix.block_count() >= 5,
            "expected multi-block dictionary, got {} blocks",
            prefix.block_count()
        );
        // Trailing prefix inside inverted.idx matches standalone sidecar.
        let tail_prefix = read_prefix_from_blocked_inverted(&blk_dir.join("inverted.idx")).unwrap();
        assert_eq!(tail_prefix.term_count(), prefix.term_count());
        assert_eq!(tail_prefix.block_count(), prefix.block_count());
        assert_eq!(tail_prefix.shard_inventory(), prefix.shard_inventory());

        assert!(is_blocked_inverted_local(&blk_dir));
        assert!(!is_blocked_inverted_local(&mono_dir));
        assert!(inverted_uses_posting_blobs(&blk_dir));
        assert_eq!(
            posting_blob_shard_count(&blk_dir),
            posting_blob_shard_count(&mono_dir)
        );

        let mono_inv = posting_blob_inventory(&mono_dir).unwrap();
        let blk_inv = posting_blob_inventory(&blk_dir).unwrap();
        assert_eq!(blk_inv, mono_inv);

        let mono_reader = SegmentReader::open(mono_dir.clone()).unwrap();
        let blk_reader = SegmentReader::open(blk_dir.clone()).unwrap();
        assert!(blk_reader.is_blocked_inverted());
        assert!(!mono_reader.is_blocked_inverted());

        assert_eq!(blk_reader.all_terms(), mono_reader.all_terms());
        let blk_dict = blk_reader.term_dictionary();
        let mono_dict = mono_reader.term_dictionary();
        assert_eq!(blk_dict.term_count(), mono_dict.term_count());
        for i in 0..mono_dict.term_count() {
            assert_eq!(blk_dict.term(i), mono_dict.term(i));
        }

        let probe_terms: Vec<String> = [
            "aardvark",
            "banana",
            "café",
            "contract",
            "mm_tok_001",
            "zebra",
            "東京",
            "über",
            "not_present_aaa",
            "not_present_zzz",
            &kosha_core::fields::field_term_key("title", "banana"),
            &kosha_core::fields::field_norms_key("title"),
            &kosha_core::fields::field_norms_key("body"),
        ]
        .into_iter()
        .map(String::from)
        .collect();

        for term in &probe_terms {
            assert_eq!(
                blk_reader.contains_term(term),
                mono_reader.contains_term(term),
                "contains_term mismatch for {term:?}"
            );
            let mono_p = mono_reader.read_postings(term).unwrap();
            let blk_p = blk_reader.read_postings(term).unwrap();
            assert_eq!(
                blk_p.as_deref(),
                mono_p.as_deref(),
                "postings mismatch for {term:?}"
            );
        }
        assert!(!blk_reader.take_blob_read_failure());

        assert_eq!(
            blk_reader.field_lengths("title").unwrap(),
            mono_reader.field_lengths("title").unwrap()
        );
        assert_eq!(
            blk_reader.field_lengths("body").unwrap(),
            mono_reader.field_lengths("body").unwrap()
        );

        let mono_spans = posting_term_spans(&mono_dir, &probe_terms).unwrap();
        let blk_spans = posting_term_spans(&blk_dir, &probe_terms).unwrap();
        assert_eq!(blk_spans.len(), mono_spans.len());
        for (a, b) in blk_spans.iter().zip(&mono_spans) {
            assert_eq!(a.term, b.term);
            assert_eq!(a.file, b.file);
            assert_eq!(a.len, b.len);
        }
    }

    #[test]
    fn blocked_segment_reads_from_prefix_and_spans_and_flags_missing_blocks() {
        let dir = test_dir("spans-only");
        write_segment(&dir, true, 96);

        let inv_bytes = fs::read(dir.join("inverted.idx")).unwrap();
        let expected_banana = SegmentReader::open(dir.clone())
            .unwrap()
            .read_postings("banana")
            .unwrap()
            .unwrap()
            .to_vec();
        let expected_all: Vec<String> = SegmentReader::open(dir.clone())
            .unwrap()
            .all_terms()
            .into_iter()
            .map(String::from)
            .collect();
        let expected_inventory = posting_blob_inventory(&dir).unwrap();

        // Remove whole `inverted.idx` so ONLY `inverted.prefix` is local.
        fs::remove_file(dir.join("inverted.idx")).unwrap();

        // `posting_blob_inventory` still works from the 32-byte header bitmap!
        assert_eq!(posting_blob_inventory(&dir).unwrap(), expected_inventory);

        // Cache ONLY the single dictionary block covering "banana".
        let spans = inverted_prefix_block_spans(&dir, &["banana".to_string()]).unwrap();
        assert_eq!(spans.len(), 1);
        let span = spans[0];
        let start = span.offset as usize;
        let end = (span.offset + span.len) as usize;
        write_test_span(&dir, "inverted.idx", span.offset, &inv_bytes[start..end]);

        // Open SegmentReader with NO `inverted.idx` on disk.
        let reader = SegmentReader::open(dir.clone()).unwrap();
        assert!(reader.is_blocked_inverted());

        // Cached block: exact hit, no failure flag.
        assert!(reader.contains_term("banana"));
        let got_banana = reader.read_postings("banana").unwrap().unwrap().to_vec();
        assert_eq!(got_banana, expected_banana);
        assert!(!reader.take_blob_read_failure());

        // Absent term strictly before the first block: 0 block reads, no failure flag.
        assert!(!reader.contains_term("\x00"));
        assert!(!reader.take_blob_read_failure());

        // Absent term inside the cached block: no failure flag.
        assert!(!reader.contains_term("banana_absent_xyz"));
        assert!(!reader.take_blob_read_failure());

        // Uncached block ("zebra"): MUST set blob_read_failure and err on posting_term_spans.
        assert!(!reader.contains_term("zebra"));
        assert!(
            reader.take_blob_read_failure(),
            "uncached dict block must set blob_read_failure, never silently return absent"
        );
        let err = reader
            .posting_term_spans(&["zebra".to_string()])
            .unwrap()
            .unwrap_err();
        assert!(matches!(err, KoshaError::NotFound(_)), "{err:?}");

        // `all_terms()` while blocks are missing flags failure and must NOT poison OnceLock.
        assert!(reader.all_terms().is_empty());
        assert!(reader.take_blob_read_failure());

        // Restore whole `inverted.idx` on disk: the ALREADY-OPEN reader self-heals!
        fs::write(dir.join("inverted.idx"), &inv_bytes).unwrap();
        let recovered: Vec<String> = reader.all_terms().into_iter().map(String::from).collect();
        assert_eq!(recovered, expected_all);
        assert!(!reader.take_blob_read_failure());
    }

    #[test]
    fn blocked_prefix_scan_touches_only_overlapping_blocks() {
        let dir = test_dir("prefix-scan");
        write_segment(&dir, true, 96);

        let inv_bytes = fs::read(dir.join("inverted.idx")).unwrap();
        let prefix = read_local_inverted_prefix(&dir).unwrap();
        let mm_blocks = prefix.blocks_for_prefix("mm_tok_");
        assert!(
            !mm_blocks.is_empty() && mm_blocks.len() < prefix.block_count(),
            "prefix should touch only a strict subset of blocks ({} of {})",
            mm_blocks.len(),
            prefix.block_count()
        );

        fs::remove_file(dir.join("inverted.idx")).unwrap();
        for idx in mm_blocks {
            let meta = &prefix.blocks[idx];
            let start = meta.block_off as usize;
            let end = start + meta.block_len as usize;
            write_test_span(&dir, "inverted.idx", meta.block_off, &inv_bytes[start..end]);
        }

        let toc = BlockedToc::new(prefix, dir.clone(), None);
        let keys = toc
            .keys_with_prefix_bounded("mm_tok_", 1000, |_| true)
            .unwrap()
            .unwrap();
        assert!(!keys.is_empty());
        assert!(keys.iter().all(|k| k.starts_with("mm_tok_")));
    }

    #[test]
    fn rewrite_inverted_to_blocked_converts_monolithic_segment_in_place() {
        let dir = test_dir("rewrite");
        write_segment(&dir, false, DEFAULT_DICT_BLOCK_TARGET_BYTES);

        let before = SegmentReader::open(dir.clone()).unwrap();
        let expected_terms: Vec<String> =
            before.all_terms().into_iter().map(String::from).collect();
        let expected_banana = before.read_postings("banana").unwrap().unwrap().to_vec();
        let expected_inv = posting_blob_inventory(&dir).unwrap();
        drop(before);

        assert!(rewrite_inverted_to_blocked(&dir, Some(96)).unwrap());
        // Second call is a no-op (already blocked).
        assert!(!rewrite_inverted_to_blocked(&dir, Some(96)).unwrap());

        let footer = SegmentReader::read_footer(&dir).unwrap();
        assert!(footer.inverted_prefix_index);
        assert!(dir.join(INVERTED_PREFIX_FILE).is_file());
        assert_eq!(posting_blob_inventory(&dir).unwrap(), expected_inv);

        let after = SegmentReader::open(dir.clone()).unwrap();
        assert!(after.is_blocked_inverted());
        let got_terms: Vec<String> = after.all_terms().into_iter().map(String::from).collect();
        assert_eq!(got_terms, expected_terms);
        assert_eq!(
            after.read_postings("banana").unwrap().unwrap().to_vec(),
            expected_banana
        );
    }

    #[test]
    fn corrupt_prefix_and_block_frames_return_errors() {
        assert!(InvertedPrefixIndex::parse(b"short").is_err());
        let mut bad_magic = vec![0u8; INVERTED_PREFIX_HEADER_LEN];
        bad_magic[0..4].copy_from_slice(b"NOPE");
        assert!(InvertedPrefixIndex::parse(&bad_magic).is_err());

        // Corrupt a valid block frame's payload and verify lookup reports Unavailable.
        let dir = test_dir("corrupt-block");
        write_segment(&dir, true, 96);
        let spans = inverted_prefix_block_spans(&dir, &["banana".to_string()]).unwrap();
        let mut raw = fs::read(dir.join("inverted.idx")).unwrap();
        let start = spans[0].offset as usize;
        raw[start] = 99; // invalid compression flag
        fs::write(dir.join("inverted.idx"), &raw).unwrap();

        let reader = SegmentReader::open(dir.clone()).unwrap();
        assert!(!reader.contains_term("banana"));
        assert!(reader.take_blob_read_failure());
    }

    #[test]
    fn inverted_prefix_mode_parsing_and_inheritance() {
        assert_eq!(InvertedPrefixMode::parse(None), InvertedPrefixMode::Auto);
        assert_eq!(
            InvertedPrefixMode::parse(Some("auto")),
            InvertedPrefixMode::Auto
        );
        assert_eq!(
            InvertedPrefixMode::parse(Some("ON")),
            InvertedPrefixMode::On
        );
        assert_eq!(InvertedPrefixMode::parse(Some("1")), InvertedPrefixMode::On);
        assert_eq!(
            InvertedPrefixMode::parse(Some("true")),
            InvertedPrefixMode::On
        );
        assert_eq!(
            InvertedPrefixMode::parse(Some("off")),
            InvertedPrefixMode::Off
        );
        assert_eq!(
            InvertedPrefixMode::parse(Some("0")),
            InvertedPrefixMode::Off
        );
        assert_eq!(
            InvertedPrefixMode::parse(Some("bogus")),
            InvertedPrefixMode::Auto
        );

        assert!(!InvertedPrefixMode::Auto.should_write(false));
        assert!(InvertedPrefixMode::Auto.should_write(true));
        assert!(InvertedPrefixMode::On.should_write(false));
        assert!(!InvertedPrefixMode::Off.should_write(true));
    }

    #[test]
    fn bloom_and_field_pruned_terms_skip_uncached_dict_blocks() {
        let dir = test_dir("bloom-short-circuit");
        write_segment(&dir, true, 96);

        let inv_bytes = fs::read(dir.join("inverted.idx")).unwrap();
        let footer = SegmentReader::read_footer(&dir).unwrap();
        assert!(footer.term_bloom.is_some());
        assert!(footer.field_index.is_some());

        // Pick an absent term guaranteed rejected by this segment's term_bloom
        // whose sort key falls in an uncached block (well after "banana").
        let absent_plain = (0..1000)
            .map(|i| format!("triage_absent_{i:04}"))
            .find(|t| !kosha_core::fields::term_may_exist_in_footer(t, &footer))
            .expect("bloom must reject an absent term");
        let absent_field_key = kosha_core::fields::field_term_key("title", &absent_plain);
        let absent_field_norms = kosha_core::fields::field_norms_key("nonexistent_field");
        assert!(!kosha_core::fields::term_may_exist_in_footer(
            &absent_field_key,
            &footer
        ));
        assert!(!kosha_core::fields::term_may_exist_in_footer(
            &absent_field_norms,
            &footer
        ));

        // Remove whole `inverted.idx` and cache ONLY the single block covering "banana".
        fs::remove_file(dir.join("inverted.idx")).unwrap();
        let banana_spans = inverted_prefix_block_spans(&dir, &["banana".to_string()]).unwrap();
        assert_eq!(banana_spans.len(), 1);
        let span = banana_spans[0];
        let start = span.offset as usize;
        let end = (span.offset + span.len) as usize;
        write_test_span(&dir, "inverted.idx", span.offset, &inv_bytes[start..end]);

        let reader = SegmentReader::open(dir.clone()).unwrap();
        assert!(reader.is_blocked_inverted());

        // Bloom- and field-index-rejected terms must NEVER touch uncached dict
        // blocks or set `blob_read_failure`.
        assert!(!reader.contains_term(&absent_plain));
        assert!(!reader.contains_term(&absent_field_key));
        assert!(reader.postings(&absent_plain).is_none());
        assert!(reader.read_postings(&absent_field_key).unwrap().is_none());
        assert!(reader.posting_span_len(&absent_field_key).is_none());

        let probe = vec![absent_plain.clone(), absent_field_key.clone()];
        assert!(reader.postings_for_terms(&probe).is_empty());
        assert!(reader.scoring_postings_for_terms(&probe).is_empty());
        assert!(reader
            .read_scoring_postings_for_terms(&probe)
            .unwrap()
            .is_empty());
        assert_eq!(reader.doc_frequencies(&probe), Some(Vec::new()));
        assert_eq!(reader.dict_block_spans(&probe), Some(Vec::new()));
        assert_eq!(
            reader.posting_term_spans(&probe).unwrap().unwrap(),
            Vec::new()
        );

        // Absent field's norms must return zeroed lengths without reading dict blocks.
        let lengths = reader.field_lengths("nonexistent_field").unwrap().unwrap();
        assert_eq!(lengths.len(), reader.doc_count() as usize);
        assert!(lengths.iter().all(|&l| l == 0));

        assert!(
            !reader.take_blob_read_failure(),
            "bloom/field-index-pruned terms must not trip blob_read_failure"
        );

        // A genuinely present term in an uncached block ("zebra") still fails loudly.
        assert!(!reader.contains_term("zebra"));
        assert!(reader.take_blob_read_failure());
    }
}
