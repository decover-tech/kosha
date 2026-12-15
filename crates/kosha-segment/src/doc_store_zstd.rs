//! Compressed document store (research #388, experimental, default off).
//!
//! `doc_store.bin` keeps its raw layout by default. With
//! `KOSHA_DOC_STORE_COMPRESSION=zstd`, a writer stores each record as its
//! own zstd frame, compressed with a dictionary trained on a sample of the
//! segment's own records. Per-record frames keep random access: the
//! `doc_store.offsets` entries give each frame's `(offset, length)` exactly
//! as they give a raw record's, so the ranged page reads of #245
//! (`kosha-server/src/doc_spans.rs`) still fetch only the page's records,
//! now fewer bytes each.
//!
//! # Layout (only when `Footer::doc_store_compression` is `Some`)
//!
//! - `doc_store.bin`: `[doc_count:u32]` then one stored record per
//!   document, back to back. A stored record is either a zstd frame (it
//!   starts with the zstd magic `28 B5 2F FD` and records its content size)
//!   or the raw record, kept when compressing it would not shrink it. A
//!   raw record starts with its id length as a `u32`, which can never equal
//!   the zstd magic (that would be a 4 GiB id), so the two never collide.
//!   After the last record comes a copy of the dictionary, read from the
//!   end of the file: `[dict][dict_len:u32][magic "KDZ1":u32]`. No offsets
//!   entry points into it, so ranged page reads never fetch it.
//! - `doc_store.offsets`: the usual header and entries (spans of the stored
//!   bytes), then a trailer `[magic "KDZ1":u32][dict_len:u32][dict]`.
//!   Readers that predate #388 stop after the entries and never look at the
//!   trailer; `doc_store.offsets` is fetched for every lazily opened
//!   segment anyway, so the dictionary needs no new file to hydrate.
//!
//! # Recovery
//!
//! `doc_store.offsets` is the fast path, not the only copy of anything:
//! frames are self-delimiting (`ZSTD_findFrameCompressedSize`), raw records
//! parse, and the dictionary has its second copy at the end of
//! `doc_store.bin`. [`rebuild_offsets`] regenerates the whole sidecar,
//! trailer included, from `doc_store.bin` alone. The reader uses it when
//! the sidecar is missing or broken and `doc_store.bin` is local (slower,
//! still correct, as for a raw doc store), and
//! `SegmentReader::backfill_offset_tables` uses it to write a new one.
//!
//! The footer, not the bytes, decides the format: a reader decompresses
//! only when `Footer::doc_store_compression` names a codec it knows, and
//! refuses to open a segment naming one it does not.
//!
//! Vectors never sit in a compressed doc store: a writer with compression
//! on always moves them to `doc_vectors.bin` (#243), whatever
//! `KOSHA_VECTOR_STORE` says.

use std::borrow::Cow;
use std::fs;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Mutex, OnceLock};

use kosha_core::{DocStoreCompression, KoshaError};

/// Magic of the dictionary trailer in `doc_store.offsets` ("KDZ1").
pub const DOC_STORE_DICT_MAGIC: u32 = u32::from_le_bytes(*b"KDZ1");

/// The zstd frame magic, little-endian, as a stored record starts with it.
const ZSTD_FRAME_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];

/// Fewer records than this train no dictionary (plain zstd per record):
/// the trainer needs a spread of samples to find anything shared.
const MIN_TRAIN_RECORDS: usize = 16;

/// Longest prefix of one record fed to the trainer.
const MAX_SAMPLE_RECORD_BYTES: usize = 128 * 1024;

/// Decoders kept per segment for reuse. Each holds a zstd context plus a
/// digested copy of the dictionary (roughly 100-200 KiB), and none of it
/// is charged to the postings memory ledger, so the pool stays small: a
/// burst beyond it allocates a context per decode and drops it after.
const DECODER_POOL_MAX: usize = 4;

/// Upper bound on a frame's decompressed size per stored byte. zstd's
/// densest encoding is an RLE block (a 3-byte header plus 1 byte for up to
/// 128 KiB), so a valid frame never claims more than ~32 KiB per stored
/// byte; this is twice that. A damaged header that claims more is an
/// error, not a multi-GiB allocation.
const MAX_FRAME_EXPANSION: usize = 64 * 1024;

/// Bytes of the dictionary tail copy's fixed part in `doc_store.bin`
/// (`[dict_len:u32][magic:u32]`).
const DICT_TAIL_FIXED: usize = 8;

/// `KOSHA_DOC_STORE_COMPRESSION`: whether new segments compress
/// `doc_store.bin` (research #388).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocStoreCompressionMode {
    /// Unset (the default): fresh segments are raw; a merge keeps its
    /// inputs' format (compressed output if any input is compressed).
    Auto,
    /// `none` / `off`: always raw, merges included (the way back).
    Off,
    /// `zstd`: always compressed.
    Zstd,
}

impl DocStoreCompressionMode {
    pub fn from_env() -> Self {
        static MODE: OnceLock<DocStoreCompressionMode> = OnceLock::new();
        *MODE.get_or_init(|| {
            Self::parse(std::env::var("KOSHA_DOC_STORE_COMPRESSION").ok().as_deref())
        })
    }

    pub fn parse(raw: Option<&str>) -> Self {
        match raw.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
            None | Some("") | Some("auto") => Self::Auto,
            Some("none") | Some("off") | Some("raw") => Self::Off,
            Some("zstd") => Self::Zstd,
            Some(other) => {
                eprintln!(
                    "WARN: KOSHA_DOC_STORE_COMPRESSION={other} not auto|none|zstd — using auto"
                );
                Self::Auto
            }
        }
    }
}

/// Tuning of a compressed doc store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DocStoreZstdConfig {
    /// zstd level (`KOSHA_DOC_STORE_ZSTD_LEVEL`, default 3).
    pub level: i32,
    /// Dictionary size to train (`KOSHA_DOC_STORE_ZSTD_DICT_BYTES`,
    /// default 64 KiB); `0` compresses each record without a dictionary.
    pub dict_bytes: usize,
    /// Record bytes sampled for training
    /// (`KOSHA_DOC_STORE_ZSTD_SAMPLE_BYTES`, default 100x the dictionary,
    /// at most 16 MiB), taken at an even stride across the segment.
    pub sample_bytes: usize,
}

impl Default for DocStoreZstdConfig {
    fn default() -> Self {
        Self::with_dict_bytes(3, 64 * 1024)
    }
}

impl DocStoreZstdConfig {
    /// `level` and `dict_bytes` with the default sample size for them.
    pub fn with_dict_bytes(level: i32, dict_bytes: usize) -> Self {
        Self {
            level,
            dict_bytes,
            sample_bytes: (dict_bytes * 100).min(16 * 1024 * 1024),
        }
    }

    pub fn from_env() -> Self {
        static CONFIG: OnceLock<DocStoreZstdConfig> = OnceLock::new();
        *CONFIG.get_or_init(|| {
            let var = |key: &str| std::env::var(key).ok();
            Self::parse(
                var("KOSHA_DOC_STORE_ZSTD_LEVEL").as_deref(),
                var("KOSHA_DOC_STORE_ZSTD_DICT_BYTES").as_deref(),
                var("KOSHA_DOC_STORE_ZSTD_SAMPLE_BYTES").as_deref(),
            )
        })
    }

    pub fn parse(
        level: Option<&str>,
        dict_bytes: Option<&str>,
        sample_bytes: Option<&str>,
    ) -> Self {
        let default = Self::default();
        let level = level
            .and_then(|v| v.trim().parse::<i32>().ok())
            .filter(|l| (1..=22).contains(l))
            .unwrap_or(default.level);
        let dict_bytes = dict_bytes
            .and_then(|v| v.trim().parse::<usize>().ok())
            .map(|d| d.min(4 * 1024 * 1024))
            .unwrap_or(default.dict_bytes);
        let mut config = Self::with_dict_bytes(level, dict_bytes);
        if let Some(sample) = sample_bytes.and_then(|v| v.trim().parse::<usize>().ok()) {
            config.sample_bytes = sample.min(256 * 1024 * 1024);
        }
        config
    }
}

/// One `doc_store.offsets` entry, borrowed from the file's bytes.
struct OffsetsEntry<'a> {
    id: &'a [u8],
    field_length: u32,
    offset: u64,
    length: u32,
}

fn take<'a>(cursor: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    if cursor.len() < n {
        return None;
    }
    let (head, rest) = cursor.split_at(n);
    *cursor = rest;
    Some(head)
}

fn u32_of(cursor: &mut &[u8]) -> Option<u32> {
    take(cursor, 4).map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
}

fn u64_of(cursor: &mut &[u8]) -> Option<u64> {
    take(cursor, 8).map(|b| u64::from_le_bytes(b.try_into().unwrap_or_default()))
}

/// Every entry of a raw-layout `doc_store.offsets` buffer.
fn parse_offsets_entries(data: &[u8]) -> Option<Vec<OffsetsEntry<'_>>> {
    let mut cursor = data;
    let count = u32_of(&mut cursor)? as usize;
    let mut entries = Vec::with_capacity(count.min(cursor.len() / 20));
    for _ in 0..count {
        let id_len = u32_of(&mut cursor)? as usize;
        let id = take(&mut cursor, id_len)?;
        let field_length = u32_of(&mut cursor)?;
        let offset = u64_of(&mut cursor)?;
        let length = u32_of(&mut cursor)?;
        entries.push(OffsetsEntry {
            id,
            field_length,
            offset,
            length,
        });
    }
    Some(entries)
}

/// The dictionary in a `doc_store.offsets` trailer (the bytes after the
/// entries). `None`: no trailer, or a malformed one.
pub(crate) fn parse_dict_trailer(trailer: &[u8]) -> Option<Vec<u8>> {
    let mut cursor = trailer;
    if u32_of(&mut cursor)? != DOC_STORE_DICT_MAGIC {
        return None;
    }
    let len = u32_of(&mut cursor)? as usize;
    let dict = take(&mut cursor, len)?;
    cursor.is_empty().then(|| dict.to_vec())
}

/// Train a dictionary on an even-stride sample of the raw records. Empty
/// when disabled, when the segment is too small, or when training fails
/// (the store is then plain per-record zstd, still correct).
fn train_dictionary(
    raw_path: &Path,
    entries: &[OffsetsEntry<'_>],
    config: DocStoreZstdConfig,
) -> Result<Vec<u8>, KoshaError> {
    if config.dict_bytes == 0 || entries.len() < MIN_TRAIN_RECORDS {
        return Ok(Vec::new());
    }
    let total: u64 = entries.iter().map(|e| e.length as u64).sum();
    let budget = config.sample_bytes.max(config.dict_bytes) as u64;
    let stride = (total / budget.max(1)).max(1) as usize;
    let mut file = fs::File::open(raw_path)?;
    let mut samples = Vec::with_capacity(budget.min(total) as usize);
    let mut sizes = Vec::new();
    for entry in entries.iter().step_by(stride) {
        if samples.len() as u64 >= budget {
            break;
        }
        let len = (entry.length as usize).min(MAX_SAMPLE_RECORD_BYTES);
        if len == 0 {
            continue;
        }
        let start = samples.len();
        samples.resize(start + len, 0);
        file.seek(SeekFrom::Start(entry.offset))?;
        file.read_exact(&mut samples[start..])?;
        sizes.push(len);
    }
    if sizes.len() < MIN_TRAIN_RECORDS {
        return Ok(Vec::new());
    }
    match zstd::dict::from_continuous(&samples, &sizes, config.dict_bytes) {
        Ok(dict) => Ok(dict),
        Err(e) => {
            eprintln!(
                "WARN: {}: zstd dictionary training failed ({e}); compressing records \
                 without a dictionary",
                raw_path.display()
            );
            Ok(Vec::new())
        }
    }
}

/// Rewrite a finished raw `doc_store.bin` (`raw_path`, with its offsets
/// `raw_offsets`) as a compressed one at `out_path`. Returns the new
/// `doc_store.offsets` bytes (dictionary trailer included) and the footer
/// entry describing it.
pub(crate) fn compress_doc_store(
    raw_path: &Path,
    out_path: &Path,
    raw_offsets: &[u8],
    config: DocStoreZstdConfig,
) -> Result<(Vec<u8>, DocStoreCompression), KoshaError> {
    let corrupt = || {
        KoshaError::CorruptSegment(format!(
            "{}: doc store offsets being compressed are malformed",
            raw_path.display()
        ))
    };
    let entries = parse_offsets_entries(raw_offsets).ok_or_else(corrupt)?;
    let dict = train_dictionary(raw_path, &entries, config)?;
    let mut compressor = if dict.is_empty() {
        zstd::bulk::Compressor::new(config.level)?
    } else {
        zstd::bulk::Compressor::with_dictionary(config.level, &dict)?
    };
    // The dictionary is per segment, so its id would only cost bytes; the
    // frame keeps its content size, which the reader sizes its buffer by.
    compressor.set_parameter(zstd::zstd_safe::CParameter::DictIdFlag(false))?;
    compressor.set_parameter(zstd::zstd_safe::CParameter::ContentSizeFlag(true))?;

    let mut input = BufReader::new(fs::File::open(raw_path)?);
    let mut out = BufWriter::new(fs::File::create(out_path)?);
    out.write_all(&raw_offsets[0..4])?;
    let mut offsets = Vec::with_capacity(raw_offsets.len() + 8 + dict.len());
    offsets.extend_from_slice(&raw_offsets[0..4]);
    let mut written = 4u64;
    let mut position = 0u64;
    let mut record = Vec::new();
    let mut packed = Vec::new();
    for entry in &entries {
        if entry.offset != position {
            input.seek(SeekFrom::Start(entry.offset))?;
        }
        record.resize(entry.length as usize, 0);
        input.read_exact(&mut record)?;
        position = entry.offset + entry.length as u64;
        packed.clear();
        packed.reserve(zstd::zstd_safe::compress_bound(record.len()));
        compressor.compress_to_buffer(&record[..], &mut packed)?;
        let stored: &[u8] = if packed.len() < record.len() {
            &packed
        } else {
            if record.starts_with(&ZSTD_FRAME_MAGIC) {
                return Err(corrupt());
            }
            &record
        };
        out.write_all(stored)?;
        offsets.extend_from_slice(&(entry.id.len() as u32).to_le_bytes());
        offsets.extend_from_slice(entry.id);
        offsets.extend_from_slice(&entry.field_length.to_le_bytes());
        offsets.extend_from_slice(&written.to_le_bytes());
        offsets.extend_from_slice(&(stored.len() as u32).to_le_bytes());
        written += stored.len() as u64;
    }
    // Second copy of the dictionary, after the last record, so the
    // sidecar can be rebuilt from doc_store.bin alone (see Recovery).
    out.write_all(&dict)?;
    out.write_all(&(dict.len() as u32).to_le_bytes())?;
    out.write_all(&DOC_STORE_DICT_MAGIC.to_le_bytes())?;
    out.flush()?;
    offsets.extend_from_slice(&DOC_STORE_DICT_MAGIC.to_le_bytes());
    offsets.extend_from_slice(&(dict.len() as u32).to_le_bytes());
    offsets.extend_from_slice(&dict);
    Ok((
        offsets,
        DocStoreCompression {
            codec: DocStoreCompression::ZSTD_DICT.to_string(),
            level: config.level,
            dict_bytes: dict.len() as u32,
        },
    ))
}

/// Decodes one segment's stored records: holds its dictionary and a small
/// pool of zstd contexts with it already loaded.
pub(crate) struct DocStoreDecoder {
    dict: Vec<u8>,
    pool: Mutex<Vec<zstd::bulk::Decompressor<'static>>>,
}

impl DocStoreDecoder {
    pub(crate) fn new(dict: Vec<u8>) -> Self {
        Self {
            dict,
            pool: Mutex::new(Vec::new()),
        }
    }

    /// Bytes the decoder keeps resident (the dictionary; pooled contexts
    /// are not counted).
    pub(crate) fn dict_len(&self) -> usize {
        self.dict.len()
    }

    /// The raw record for one stored record's bytes.
    pub(crate) fn decode<'a>(
        &self,
        stored: &'a [u8],
        doc_seq: u32,
    ) -> Result<Cow<'a, [u8]>, KoshaError> {
        if !stored.starts_with(&ZSTD_FRAME_MAGIC) {
            return Ok(Cow::Borrowed(stored));
        }
        let corrupt = |why: String| {
            KoshaError::CorruptSegment(format!(
                "doc_store.bin: compressed record {doc_seq} is malformed: {why}"
            ))
        };
        let cap = stored.len().saturating_mul(MAX_FRAME_EXPANSION) as u64;
        let size = match zstd::zstd_safe::get_frame_content_size(stored) {
            Ok(Some(size)) if size <= u32::MAX as u64 && size <= cap => size as usize,
            other => return Err(corrupt(format!("frame content size {other:?}"))),
        };
        let pooled = self.pool.lock().unwrap().pop();
        let mut decompressor = match pooled {
            Some(d) => d,
            None if self.dict.is_empty() => zstd::bulk::Decompressor::new()?,
            None => zstd::bulk::Decompressor::with_dictionary(&self.dict)?,
        };
        let mut out = Vec::with_capacity(size);
        let result = decompressor.decompress_to_buffer(stored, &mut out);
        {
            let mut pool = self.pool.lock().unwrap();
            if pool.len() < DECODER_POOL_MAX {
                pool.push(decompressor);
            }
        }
        match result {
            Ok(n) if n == size => Ok(Cow::Owned(out)),
            Ok(n) => Err(corrupt(format!("{n} bytes, frame says {size}"))),
            Err(e) => Err(corrupt(e.to_string())),
        }
    }
}

/// The dictionary copy at the end of a compressed `doc_store.bin`, and
/// where the records end (the copy's start). `None`: no valid tail. The
/// reader and the rebuild read the tail from the file
/// ([`read_dict_tail_from`]); this is the reference the tests hold it to.
#[cfg(test)]
pub(crate) fn read_dict_tail(store: &[u8]) -> Option<(&[u8], usize)> {
    let fixed_at = store.len().checked_sub(DICT_TAIL_FIXED)?;
    let mut cursor = &store[fixed_at..];
    let dict_len = u32_of(&mut cursor)? as usize;
    if u32_of(&mut cursor)? != DOC_STORE_DICT_MAGIC {
        return None;
    }
    let records_end = fixed_at.checked_sub(dict_len)?;
    if records_end < 4 {
        return None;
    }
    Some((&store[records_end..fixed_at], records_end))
}

/// Bytes a [`RecordWindow`] reads per refill: a few hundred typical
/// records per `read`, and the window's floor. Its ceiling is set by the
/// data (see [`RecordWindow`]), not by this.
const RECORD_WINDOW_BYTES: usize = 1 << 20;

/// What a record measurer (see [`RecordWindow::record_at`]) makes of the
/// bytes a record starts with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Extent {
    /// The record is this many bytes long.
    Len(usize),
    /// The bytes held stop inside the record's own framing: it is at least
    /// this many bytes long (more than were given), and these are needed to
    /// measure further. Never more than the record claims.
    NeedMore(usize),
    /// The framing is invalid: no amount of further bytes will make it a
    /// record.
    Malformed(String),
}

/// A sliding read window over the records of a `doc_store.bin`, so a scan
/// of every record holds about [`RECORD_WINDOW_BYTES`] plus the largest
/// record, never the whole file: a prod `doc_store.bin` is 1.4 GiB, and
/// reading it whole to rebuild a 30 MiB sidecar is what pushed query pods
/// towards their memory limit. It grows only to what a record's own
/// framing claims, and a claim past the end of the records fails at once,
/// so a corrupt length prefix costs a refill, not the rest of the file.
pub(crate) struct RecordWindow<R> {
    src: R,
    /// The file's bytes `[start, start + buf.len())`.
    buf: Vec<u8>,
    start: u64,
    /// Where the records end (exclusive).
    end: u64,
}

impl<R: Read + Seek> RecordWindow<R> {
    /// A window over `src`'s records from byte `start` to `end`.
    pub(crate) fn new(mut src: R, start: u64, end: u64) -> std::io::Result<Self> {
        src.seek(SeekFrom::Start(start))?;
        Ok(Self {
            src,
            buf: Vec::new(),
            start,
            end,
        })
    }

    /// The record starting at `pos` (at or after the last one returned).
    /// `measure` says how long the record a slice starts with is, or how
    /// many bytes it needs to tell ([`Extent`]). The window reads what it
    /// asks for (at least a refill more each time) and never more than the
    /// records hold: a record that is malformed, or that claims more bytes
    /// than are left before `end`, is [`KoshaError::CorruptSegment`].
    pub(crate) fn record_at(
        &mut self,
        pos: u64,
        measure: impl Fn(&[u8]) -> Extent,
    ) -> Result<&[u8], KoshaError> {
        let corrupt = |why: String| {
            KoshaError::CorruptSegment(format!("doc_store.bin: record at byte {pos}: {why}"))
        };
        let held_end = self.start + self.buf.len() as u64;
        if pos < self.start || pos > held_end || pos > self.end {
            return Err(corrupt(format!(
                "outside the records' window [{}, {}]",
                self.start, self.end
            )));
        }
        let remain = self.end - pos;
        let len = loop {
            let at = (pos - self.start) as usize;
            let rest = &self.buf[at..];
            let need = match measure(rest) {
                Extent::Len(len) if len <= rest.len() => break len,
                Extent::Len(n) | Extent::NeedMore(n) => n,
                Extent::Malformed(why) => return Err(corrupt(why)),
            };
            if need <= rest.len() {
                // A measurer that asks for bytes it already has would spin.
                return Err(corrupt(format!(
                    "measurer asked for {need} bytes with {} held",
                    rest.len()
                )));
            }
            if need as u64 > remain {
                return Err(corrupt(format!(
                    "claims at least {need} bytes; {remain} are left before the records end"
                )));
            }
            // Drop what was consumed, then read what the record claims and
            // at least a refill more, never past `end`: the window holds at
            // most the largest record plus one refill.
            self.buf.drain(..at);
            self.start = pos;
            let target = need
                .max(self.buf.len() + RECORD_WINDOW_BYTES)
                .min(usize::try_from(remain).unwrap_or(usize::MAX));
            let old = self.buf.len();
            self.buf.reserve_exact(target - old);
            self.buf.resize(target, 0);
            self.src.read_exact(&mut self.buf[old..])?;
        };
        let at = (pos - self.start) as usize;
        Ok(&self.buf[at..at + len])
    }
}

/// Bytes the largest zstd block holds (`Block_Maximum_Size`, RFC 8878).
const ZSTD_BLOCK_MAX: usize = 128 * 1024;

/// The [`Extent`] of the zstd frame `rest` starts with, read from the
/// frame header and block headers alone (RFC 8878 3.1.1), so a frame cut
/// off by the window ([`Extent::NeedMore`]) is told apart from a broken
/// one ([`Extent::Malformed`]). The frame must declare its content size,
/// as [`DocStoreDecoder::decode`] requires, and may not be longer than
/// that content stored in raw blocks.
pub(crate) fn zstd_frame_extent(rest: &[u8]) -> Extent {
    let bad = |why: &str| Extent::Malformed(format!("zstd frame: {why}"));
    if rest.len() < 5 {
        return Extent::NeedMore(5);
    }
    if rest[..4] != ZSTD_FRAME_MAGIC {
        return bad("no magic");
    }
    let descriptor = rest[4];
    if descriptor & 0x08 != 0 {
        return bad("reserved header bit set");
    }
    let single_segment = descriptor & 0x20 != 0;
    let checksum = if descriptor & 0x04 != 0 { 4 } else { 0 };
    let window = usize::from(!single_segment);
    let dict_id = [0, 1, 2, 4][usize::from(descriptor & 0x03)];
    let content_size_bytes = match descriptor >> 6 {
        0 => usize::from(single_segment),
        1 => 2,
        2 => 4,
        _ => 8,
    };
    let header = 5 + window + dict_id + content_size_bytes;
    if rest.len() < header {
        return Extent::NeedMore(header);
    }
    let content = match zstd::zstd_safe::get_frame_content_size(&rest[..header]) {
        Ok(Some(size)) if size <= u32::MAX as u64 => size as usize,
        other => return bad(&format!("content size {other:?}")),
    };
    // The longest a frame of `content` bytes can be: every block raw and
    // full, plus an empty last block and the checksum.
    let blocks = content / ZSTD_BLOCK_MAX + 2;
    let longest = header + content + 3 * blocks + checksum;
    let mut at = header;
    loop {
        if at + 3 > longest {
            return bad(&format!(
                "runs past {longest} bytes for {content} of content"
            ));
        }
        if rest.len() < at + 3 {
            return Extent::NeedMore(at + 3);
        }
        let block =
            u32::from(rest[at]) | u32::from(rest[at + 1]) << 8 | u32::from(rest[at + 2]) << 16;
        let last = block & 1 != 0;
        let size = (block >> 3) as usize;
        if size > ZSTD_BLOCK_MAX {
            return bad(&format!("block of {size} bytes"));
        }
        let stored = match (block >> 1) & 3 {
            0 | 2 => size,
            1 => 1,
            _ => return bad("reserved block type"),
        };
        at += 3 + stored;
        if last {
            at += checksum;
            break;
        }
    }
    if at > longest {
        return bad(&format!(
            "runs past {longest} bytes for {content} of content"
        ));
    }
    if rest.len() < at {
        return Extent::NeedMore(at);
    }
    match zstd::zstd_safe::find_frame_compressed_size(&rest[..at]) {
        Ok(len) if len == at => Extent::Len(at),
        other => bad(&format!("{at} bytes by its blocks, zstd says {other:?}")),
    }
}

/// Regenerate a compressed segment's `doc_store.offsets` (entries and
/// dictionary trailer) from its `doc_store.bin` at `path` alone, reading
/// it through a [`RecordWindow`]: memory is the sidecar being built plus
/// the window, not the file. Errors when the file is not a complete
/// compressed doc store of `expected_doc_count` records whose dictionary
/// is `expected_dict_len` bytes long.
pub(crate) fn rebuild_offsets(
    path: &Path,
    expected_doc_count: u32,
    expected_dict_len: u32,
) -> Result<Vec<u8>, KoshaError> {
    let corrupt = |why: String| {
        KoshaError::CorruptSegment(format!(
            "doc_store.bin: cannot rebuild doc_store.offsets of a compressed doc store: {why}"
        ))
    };
    let mut file = fs::File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut head = [0u8; 4];
    if file_len < 4 {
        return Err(corrupt("no header".into()));
    }
    file.read_exact(&mut head)?;
    let doc_count = u32::from_le_bytes(head);
    if doc_count != expected_doc_count {
        return Err(corrupt(format!(
            "{doc_count} record(s), footer.json says {expected_doc_count}"
        )));
    }
    let (dict, records_end) = read_dict_tail_from(&mut file, file_len)?
        .ok_or_else(|| corrupt("no dictionary tail".into()))?;
    if dict.len() != expected_dict_len as usize {
        return Err(corrupt(format!(
            "dictionary tail is {} bytes, footer.json says {expected_dict_len}",
            dict.len()
        )));
    }
    let decoder = DocStoreDecoder::new(dict);
    let mut window = RecordWindow::new(file, 4, records_end)?;
    let measure = |rest: &[u8]| -> Extent {
        if rest.starts_with(&ZSTD_FRAME_MAGIC) {
            zstd_frame_extent(rest)
        } else {
            crate::doc_record_extent(rest)
        }
    };
    // About what the sidecar holds per record beyond its id (20 B) plus a
    // typical id; grown as needed.
    let mut offsets =
        Vec::with_capacity(4 + doc_count as usize * 32 + 8 + expected_dict_len as usize);
    offsets.extend_from_slice(&doc_count.to_le_bytes());
    let mut pos = 4u64;
    for doc_seq in 0..doc_count {
        let stored = window.record_at(pos, measure)?;
        let len = stored.len();
        let raw = decoder.decode(stored, doc_seq)?;
        let mut cursor = &raw[..];
        let record = crate::parse_one_doc_record(&mut cursor, doc_seq)?;
        if !cursor.is_empty() {
            return Err(corrupt(format!("record {doc_seq} has trailing bytes")));
        }
        let id = record.doc_id.0.as_bytes();
        offsets.extend_from_slice(&(id.len() as u32).to_le_bytes());
        offsets.extend_from_slice(id);
        offsets.extend_from_slice(&record.field_length.to_le_bytes());
        offsets.extend_from_slice(&pos.to_le_bytes());
        offsets.extend_from_slice(&(len as u32).to_le_bytes());
        pos += len as u64;
    }
    if pos != records_end {
        return Err(corrupt(format!(
            "records end at byte {pos}, the dictionary tail starts at {records_end}"
        )));
    }
    offsets.extend_from_slice(&DOC_STORE_DICT_MAGIC.to_le_bytes());
    offsets.extend_from_slice(&expected_dict_len.to_le_bytes());
    offsets.extend_from_slice(&decoder.dict);
    Ok(offsets)
}

/// [`read_dict_tail`] over a file of `file_len` bytes: the dictionary copy
/// (read) and where the records end, with only the tail read.
fn read_dict_tail_from(
    file: &mut (impl Read + Seek),
    file_len: u64,
) -> std::io::Result<Option<(Vec<u8>, u64)>> {
    let Some(fixed_at) = file_len.checked_sub(DICT_TAIL_FIXED as u64) else {
        return Ok(None);
    };
    let mut fixed = [0u8; DICT_TAIL_FIXED];
    file.seek(SeekFrom::Start(fixed_at))?;
    file.read_exact(&mut fixed)?;
    let mut cursor = &fixed[..];
    let (Some(dict_len), Some(magic)) = (u32_of(&mut cursor), u32_of(&mut cursor)) else {
        return Ok(None);
    };
    if magic != DOC_STORE_DICT_MAGIC {
        return Ok(None);
    }
    let Some(records_end) = fixed_at.checked_sub(u64::from(dict_len)) else {
        return Ok(None);
    };
    if records_end < 4 {
        return Ok(None);
    }
    let mut dict = vec![0u8; dict_len as usize];
    file.seek(SeekFrom::Start(records_end))?;
    file.read_exact(&mut dict)?;
    Ok(Some((dict, records_end)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mode_parses_with_auto_default() {
        assert_eq!(
            DocStoreCompressionMode::parse(None),
            DocStoreCompressionMode::Auto
        );
        assert_eq!(
            DocStoreCompressionMode::parse(Some("")),
            DocStoreCompressionMode::Auto
        );
        assert_eq!(
            DocStoreCompressionMode::parse(Some(" ZSTD ")),
            DocStoreCompressionMode::Zstd
        );
        assert_eq!(
            DocStoreCompressionMode::parse(Some("none")),
            DocStoreCompressionMode::Off
        );
        assert_eq!(
            DocStoreCompressionMode::parse(Some("off")),
            DocStoreCompressionMode::Off
        );
        assert_eq!(
            DocStoreCompressionMode::parse(Some("lz4")),
            DocStoreCompressionMode::Auto
        );
    }

    #[test]
    fn config_parses_and_clamps() {
        assert_eq!(
            DocStoreZstdConfig::parse(None, None, None),
            DocStoreZstdConfig::default()
        );
        let c = DocStoreZstdConfig::parse(Some("9"), Some("16384"), None);
        assert_eq!(
            (c.level, c.dict_bytes, c.sample_bytes),
            (9, 16384, 1_638_400)
        );
        let c = DocStoreZstdConfig::parse(Some("99"), Some("0"), Some("1000"));
        assert_eq!((c.level, c.dict_bytes, c.sample_bytes), (3, 0, 1000));
    }

    #[test]
    fn trailer_round_trips_and_rejects_garbage() {
        let mut t = DOC_STORE_DICT_MAGIC.to_le_bytes().to_vec();
        t.extend_from_slice(&3u32.to_le_bytes());
        t.extend_from_slice(b"abc");
        assert_eq!(parse_dict_trailer(&t).as_deref(), Some(&b"abc"[..]));
        assert!(parse_dict_trailer(&t[..t.len() - 1]).is_none());
        assert!(parse_dict_trailer(&[]).is_none());
        let mut extra = t.clone();
        extra.push(0);
        assert!(parse_dict_trailer(&extra).is_none());
    }

    #[test]
    fn raw_records_pass_through_and_bad_frames_error() {
        let decoder = DocStoreDecoder::new(Vec::new());
        let raw = [5u8, 0, 0, 0, b'h'];
        assert!(matches!(decoder.decode(&raw, 0).unwrap(), Cow::Borrowed(_)));
        let frame = zstd::bulk::compress(b"hello hello hello", 3).unwrap();
        assert_eq!(&*decoder.decode(&frame, 0).unwrap(), b"hello hello hello");
        assert!(decoder.decode(&frame[..frame.len() - 2], 0).is_err());
    }

    /// A frame header claiming far more content than its stored bytes
    /// could hold is refused before any allocation; a legitimately dense
    /// frame (1 MiB of zeros) is not.
    #[test]
    fn implausible_frame_content_size_is_refused() {
        let decoder = DocStoreDecoder::new(Vec::new());
        let zeros = vec![0u8; 1 << 20];
        let dense = zstd::bulk::compress(&zeros, 3).unwrap();
        assert_eq!(&*decoder.decode(&dense, 0).unwrap(), &zeros[..]);

        let frame = zstd::bulk::compress(b"hello hello hello", 3).unwrap();
        let fhd = frame[4];
        assert!(fhd & 0x20 != 0, "single-segment frame expected");
        let fcs_len = match fhd >> 6 {
            0 => 1,
            1 => 2,
            2 => 4,
            _ => 8,
        };
        assert_eq!(fhd & 0x03, 0, "no dictionary id expected");
        // Rewrite the content size as an 8-byte 3 GiB.
        let mut forged = frame[..4].to_vec();
        forged.push(fhd | 0xC0);
        forged.extend_from_slice(&(3u64 << 30).to_le_bytes());
        forged.extend_from_slice(&frame[5 + fcs_len..]);
        assert_eq!(
            zstd::zstd_safe::get_frame_content_size(&forged).unwrap(),
            Some(3u64 << 30)
        );
        let err = decoder.decode(&forged, 0).unwrap_err().to_string();
        assert!(err.contains("frame content size"), "{err}");
    }

    #[test]
    fn dict_tail_parses_and_rejects_garbage() {
        let mut store = 2u32.to_le_bytes().to_vec();
        store.extend_from_slice(b"rec");
        store.extend_from_slice(b"dict!");
        store.extend_from_slice(&5u32.to_le_bytes());
        store.extend_from_slice(&DOC_STORE_DICT_MAGIC.to_le_bytes());
        assert_eq!(read_dict_tail(&store), Some((&b"dict!"[..], 7)));
        assert!(read_dict_tail(&store[..store.len() - 1]).is_none());
        assert!(read_dict_tail(&[0u8; 6]).is_none());
        let n = store.len();
        let mut huge = store.clone();
        huge[n - 8..n - 4].copy_from_slice(&1000u32.to_le_bytes());
        assert!(read_dict_tail(&huge).is_none());

        // The file reader the rebuild uses agrees on every case.
        let from_file = |bytes: &[u8]| {
            read_dict_tail_from(&mut std::io::Cursor::new(bytes), bytes.len() as u64).unwrap()
        };
        assert_eq!(from_file(&store), Some((b"dict!".to_vec(), 7)));
        assert_eq!(from_file(&store[..store.len() - 1]), None);
        assert_eq!(from_file(&[0u8; 6]), None);
        assert_eq!(from_file(&huge), None);
    }

    /// `[len:u32][len bytes]` records, measured as a window measurer.
    fn len_prefixed(rest: &[u8]) -> Extent {
        match rest.get(..4) {
            Some(head) => Extent::Len(4 + u32::from_le_bytes(head.try_into().unwrap()) as usize),
            None => Extent::NeedMore(4),
        }
    }

    /// Records of 3 bytes up to three times the window: each comes back
    /// whole and in order, and the window never holds more than the
    /// largest record plus one refill.
    #[test]
    fn record_window_returns_every_record_whatever_its_size() {
        // Record = [len:u32][len bytes of (index as u8)].
        let sizes = [
            3usize,
            RECORD_WINDOW_BYTES - 2,
            7,
            3 * RECORD_WINDOW_BYTES,
            1,
            0,
            5,
        ];
        let mut file = vec![0xAAu8; 4];
        for (i, len) in sizes.iter().enumerate() {
            file.extend_from_slice(&(*len as u32).to_le_bytes());
            file.extend(std::iter::repeat_n(i as u8, *len));
        }
        let end = file.len() as u64;
        file.extend_from_slice(b"tail");
        let mut window = RecordWindow::new(std::io::Cursor::new(&file), 4, end).unwrap();
        let mut pos = 4u64;
        for (i, len) in sizes.iter().enumerate() {
            let record = window.record_at(pos, len_prefixed).expect("record");
            assert_eq!(record.len(), 4 + len, "record {i}");
            assert!(record[4..].iter().all(|&b| b == i as u8), "record {i}");
            pos += record.len() as u64;
            assert!(
                window.buf.capacity() <= 4 + 3 * RECORD_WINDOW_BYTES + RECORD_WINDOW_BYTES,
                "window grew to {}",
                window.buf.capacity()
            );
        }
        assert_eq!(pos, end);
        // Past the records: an error, never the tail.
        assert!(window.record_at(pos, len_prefixed).is_err());
        // A record claiming more than is left is not returned.
        let mut short = RecordWindow::new(std::io::Cursor::new(&file), 4, 10).unwrap();
        assert!(short.record_at(4, len_prefixed).is_err());
    }

    /// A corrupt length prefix early in a large store fails at once: the
    /// window reads one refill, not up to the end of the records (the
    /// review's case: `None` for both "need more" and "malformed" used to
    /// double the window to the whole file before failing).
    #[test]
    fn a_corrupt_length_prefix_fails_without_reading_the_rest() {
        let records = 64usize;
        let mut file = vec![0u8; 4];
        for i in 0..records {
            file.extend_from_slice(&(RECORD_WINDOW_BYTES as u32).to_le_bytes());
            file.extend(std::iter::repeat_n(i as u8, RECORD_WINDOW_BYTES));
        }
        let end = file.len() as u64;
        // Record 1's prefix claims 4 GiB.
        let second = 4 + 4 + RECORD_WINDOW_BYTES;
        file[second..second + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        let mut window = RecordWindow::new(std::io::Cursor::new(&file), 4, end).unwrap();
        let first = window.record_at(4, len_prefixed).unwrap().len() as u64;
        let err = window.record_at(4 + first, len_prefixed).unwrap_err();
        assert!(
            matches!(err, KoshaError::CorruptSegment(ref why) if why.contains("claims")),
            "{err}"
        );
        assert!(
            window.buf.capacity() <= 3 * RECORD_WINDOW_BYTES,
            "window grew to {} of a {end}-byte store",
            window.buf.capacity()
        );

        // A malformed record stops the scan where it is.
        let mut window = RecordWindow::new(std::io::Cursor::new(&file), 4, end).unwrap();
        let err = window
            .record_at(4, |_| Extent::Malformed("bad".into()))
            .unwrap_err();
        assert!(matches!(err, KoshaError::CorruptSegment(_)), "{err}");
        assert!(window.buf.capacity() == 0);
    }

    fn frame(len: usize, seed: u64, checksum: bool) -> Vec<u8> {
        let mut x = seed;
        let data: Vec<u8> = (0..len)
            .map(|i| {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                // Half compressible, half noise, so blocks of every type.
                if (i / 4096) % 2 == 0 {
                    b'a' + (i % 7) as u8
                } else {
                    (x >> 33) as u8
                }
            })
            .collect();
        let mut c = zstd::bulk::Compressor::new(3).unwrap();
        c.include_checksum(checksum).unwrap();
        c.include_contentsize(true).unwrap();
        c.compress(&data).unwrap()
    }

    /// The block walk measures every real frame exactly as zstd does, asks
    /// for more at every cut short of the end, and never claims more than
    /// the frame is long.
    #[test]
    fn zstd_frame_extent_measures_like_zstd_and_tells_short_from_broken() {
        for (len, checksum) in [
            (0usize, false),
            (1, true),
            (5000, false),
            (300_000, true),
            (1 << 20, false),
        ] {
            let f = frame(len, len as u64 + 1, checksum);
            let mut buf = f.clone();
            buf.extend_from_slice(&frame(100, 9, false));
            assert_eq!(zstd_frame_extent(&buf), Extent::Len(f.len()), "len {len}");
            for cut in 0..f.len() {
                match zstd_frame_extent(&f[..cut]) {
                    Extent::NeedMore(n) => {
                        assert!(n > cut && n <= f.len(), "len {len} cut {cut}: {n}")
                    }
                    other => panic!("len {len} cut {cut}: {other:?}"),
                }
            }
        }
        let f = frame(300_000, 3, false);
        // Reserved header bit.
        let mut bad = f.clone();
        bad[4] |= 0x08;
        assert!(matches!(zstd_frame_extent(&bad[..6]), Extent::Malformed(_)));
        // No content size: decode refuses it, so the walk does too.
        let mut c = zstd::bulk::Compressor::new(3).unwrap();
        c.include_contentsize(false).unwrap();
        let unsized_frame = c.compress(&[7u8; 1000]).unwrap();
        assert!(matches!(
            zstd_frame_extent(&unsized_frame),
            Extent::Malformed(_)
        ));
        // A block header claiming more than a block can hold, on the
        // first block, seen with just the header bytes in hand.
        let header = 5
            + usize::from(f[4] & 0x20 == 0)
            + [0, 1, 2, 4][usize::from(f[4] & 3)]
            + match f[4] >> 6 {
                0 => usize::from(f[4] & 0x20 != 0),
                1 => 2,
                2 => 4,
                _ => 8,
            };
        let mut bad = f.clone();
        bad[header..header + 3].copy_from_slice(&[0xF8, 0xFF, 0xFF]);
        assert!(matches!(
            zstd_frame_extent(&bad[..header + 3]),
            Extent::Malformed(_)
        ));
        // A frame longer than its declared content could ever be.
        let mut bad = f.clone();
        let fcs_at = header
            - match f[4] >> 6 {
                1 => 2,
                2 => 4,
                3 => 8,
                _ => 1,
            };
        bad[fcs_at..header].iter_mut().for_each(|b| *b = 0);
        bad[fcs_at] = 1;
        assert!(
            matches!(zstd_frame_extent(&bad), Extent::Malformed(_)),
            "{:?}",
            zstd_frame_extent(&bad)
        );
    }

    /// The raw record walk agrees with `parse_one_doc_record` on where a
    /// record ends, asks for more at every cut, and turns an absurd length
    /// prefix into a claim the window refuses rather than a read.
    #[test]
    fn doc_record_extent_matches_the_parser() {
        let mut record = Vec::new();
        record.extend_from_slice(&3u32.to_le_bytes());
        record.extend_from_slice(b"abc");
        record.extend_from_slice(&5u32.to_le_bytes()); // field_length
        record.extend_from_slice(&2u32.to_le_bytes()); // field_count
        for (name, value) in [("body", "hello world"), ("t", "")] {
            record.extend_from_slice(&(name.len() as u32).to_le_bytes());
            record.extend_from_slice(name.as_bytes());
            record.push(0);
            record.extend_from_slice(&(value.len() as u64).to_le_bytes());
            record.extend_from_slice(value.as_bytes());
        }
        let mut cursor = &record[..];
        crate::parse_one_doc_record(&mut cursor, 0).unwrap();
        assert!(cursor.is_empty());
        let mut followed = record.clone();
        followed.extend_from_slice(&[9; 40]);
        assert_eq!(
            crate::doc_record_extent(&followed),
            Extent::Len(record.len())
        );
        for cut in 0..record.len() {
            match crate::doc_record_extent(&record[..cut]) {
                Extent::NeedMore(n) => assert!(n > cut && n <= record.len(), "cut {cut}: {n}"),
                other => panic!("cut {cut}: {other:?}"),
            }
            let mut cursor = &record[..cut];
            assert!(
                crate::parse_one_doc_record(&mut cursor, 0).is_err(),
                "cut {cut}"
            );
        }
        // A value claiming u64::MAX bytes: a claim, not a read.
        let mut bad = record.clone();
        let val_len_at = 4 + 3 + 8 + 4 + 4 + 1;
        bad[val_len_at..val_len_at + 8].copy_from_slice(&u64::MAX.to_le_bytes());
        match crate::doc_record_extent(&bad) {
            Extent::NeedMore(n) => assert!(n as u64 >= u64::MAX / 2, "{n}"),
            other => panic!("{other:?}"),
        }
    }
}
