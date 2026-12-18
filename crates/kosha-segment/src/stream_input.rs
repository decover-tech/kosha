//! Streamed merge input (G2/G3 phase G; design `design-g2g3-bulk-sort-once.md`
//! §2.2, P2): one segment's records read front to back by byte range, from
//! object storage or local disk, without the segment being hydrated.
//!
//! A sorted input of a clustered merge is consumed in doc_seq order, so the
//! two files that hold its records, `doc_store.bin` and the
//! `doc_vectors.bin` sidecar, are read sequentially. [`StreamedSegment`]
//! reads `doc_store.offsets` whole (the record spans; ids are dropped after
//! the parse), the `doc_vectors.bin` header, and then both data files
//! through one [`Window`] each: [`STREAM_WINDOW_BYTES`] ranged reads, the
//! next one fetched in the background while the current one is parsed
//! (double buffering). Records are decoded by the same functions as
//! [`crate::SegmentReader::doc_record_raw`], so a streamed record is the
//! record the hydrated reader returns.
//!
//! Resident per input: two windows per file (current + prefetch, plus the
//! tail of a record that straddles a window), and the record spans: 4 B per
//! document when the records are contiguous (every segment this crate
//! writes), 16 B otherwise. A compressed doc store adds its dictionary.
//!
//! The byte source is a [`RangeSource`]: kosha-server's reads S3 (local
//! whole files and the sparse span cache first, see
//! [`LocalRangeSource`]); tests and local-only mode read the local files.
//! A transient read error is retried ([`STREAM_READ_ATTEMPTS`]); any other
//! error fails the read, and the merge that asked for it publishes nothing.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use kosha_core::{FieldType, Footer, KoshaError};

use crate::doc_store_zstd::{parse_dict_trailer, DocStoreDecoder};
use crate::{
    parse_doc_index_bytes, parse_doc_vectors_header, parse_stored_doc_record,
    parse_vector_idx_header, parse_vector_offsets, span_cache, vector_entry_size, DocSpans,
    DocVectors, HeaderParse, RawDocRecord, VectorPostingLayout, VectorPostingMembers,
    DOC_STORE_FILE, DOC_VECTORS_FILE, DOC_VECTORS_HEADER_PROBE, VECTOR_IDX_HEADER_LEN,
    VECTOR_MAGIC,
};

/// Bytes of one ranged read (design §2.2: W = 1 MiB). At the measured
/// ~20-50 ms per S3 GET a 1 MiB read keeps a stream at 20-50 MB/s, about
/// the 43 MB/s a clustered merge consumes (diag-layout-convergence), and
/// 128 inputs x 2 files x 2 windows hold 0.5 GiB (design case 5).
pub const STREAM_WINDOW_BYTES: u64 = 1 << 20;

/// Attempts per ranged read when the error is transient
/// ([`KoshaError::StorageUnavailable`], or an interrupted / timed-out /
/// reset I/O). The store's own client already retries each GET; these
/// cover an outage longer than its backoff. A failed read fails the whole
/// job (up to θ / 43 MB/s ≈ 19 min of work at θ = 50 GB), so three
/// attempts over ~1.5 s cost nothing next to that.
pub const STREAM_READ_ATTEMPTS: u32 = 3;

/// Pause before retry `n` (1-based): `n` x this.
const STREAM_RETRY_PAUSE: Duration = Duration::from_millis(500);

/// Where a streamed segment's bytes come from. One source per segment;
/// `file` is a basename (`doc_store.bin`).
pub trait RangeSource: Send + Sync {
    /// Bytes `[start, start + len)` of `file`. Fewer bytes only when the
    /// range runs past the end of the file. `complete_len` is the file's
    /// whole length when the caller knows it (a local source then serves a
    /// range from the sparse span cache too).
    fn read(
        &self,
        file: &str,
        start: u64,
        len: u64,
        complete_len: Option<u64>,
    ) -> Result<Vec<u8>, KoshaError>;

    /// The whole file. `KoshaError::NotFound` (or an `Io` NotFound) when it
    /// does not exist.
    fn read_all(&self, file: &str) -> Result<Vec<u8>, KoshaError>;

    /// The segment, for messages.
    fn describe(&self) -> String;
}

/// A segment's files on local disk: the whole file when it is present
/// (the real path is never written partially), else the sparse span cache
/// (#245) when the caller gives the file's length, else `NotFound`.
pub struct LocalRangeSource {
    dir: PathBuf,
}

impl LocalRangeSource {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }
}

/// Bytes `[start, start + len)` of the whole local file at `path`, clipped
/// at its end; `None` when it does not exist.
pub fn read_local_file_range(path: &Path, start: u64, len: u64) -> Option<Vec<u8>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).ok()?;
    let size = file.metadata().ok()?.len();
    if start >= size {
        return Some(Vec::new());
    }
    let len = len.min(size - start);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = vec![0u8; len as usize];
    file.read_exact(&mut buf).ok()?;
    Some(buf)
}

impl RangeSource for LocalRangeSource {
    fn read(
        &self,
        file: &str,
        start: u64,
        len: u64,
        complete_len: Option<u64>,
    ) -> Result<Vec<u8>, KoshaError> {
        // With the file's length known: the whole file when it is that
        // long, else one cached span covering the range, else the whole
        // file again (a promotion may have landed it meanwhile, #1050).
        // Without it (a header probe, which may run past the end): the
        // whole file clipped at its end, else the cached prefix span.
        let local = match complete_len {
            Some(complete) => span_cache::read_local_range(&self.dir, file, complete, start, len),
            None => read_local_file_range(&self.dir.join(file), start, len).or_else(|| {
                let spans = span_cache::SpanIndex::load(&self.dir, file);
                spans.read(start, start + len).or_else(|| {
                    let prefix = spans.read_prefix()?;
                    let from = (start as usize).min(prefix.len());
                    let to = (start.saturating_add(len) as usize).min(prefix.len());
                    (to > from).then(|| prefix[from..to].to_vec())
                })
            }),
        };
        if let Some(buf) = local {
            return Ok(buf);
        }
        Err(KoshaError::NotFound(format!(
            "{file} bytes {start}..{} are not local in segment {:?}",
            start + len,
            self.dir
        )))
    }

    fn read_all(&self, file: &str) -> Result<Vec<u8>, KoshaError> {
        Ok(std::fs::read(self.dir.join(file))?)
    }

    fn describe(&self) -> String {
        self.dir.display().to_string()
    }
}

/// Counters of one merge job's streamed reads (all its inputs share one).
#[derive(Debug, Default)]
pub struct StreamStats {
    /// Bytes returned by ranged reads (whole-file reads included).
    pub bytes_read: AtomicU64,
    /// Ranged and whole-file reads issued (retries included).
    pub reads: AtomicU64,
    /// Reads retried after a transient error.
    pub retries: AtomicU64,
    /// Window bytes held right now (current buffers + prefetches in flight).
    pub resident_bytes: AtomicU64,
    /// High-water of `resident_bytes`.
    pub peak_resident_bytes: AtomicU64,
}

impl StreamStats {
    fn hold(&self, bytes: u64) {
        let now = self.resident_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.peak_resident_bytes.fetch_max(now, Ordering::Relaxed);
    }

    fn release(&self, bytes: u64) {
        self.resident_bytes.fetch_sub(bytes, Ordering::Relaxed);
    }
}

fn transient(e: &KoshaError) -> bool {
    match e {
        KoshaError::StorageUnavailable { .. } => true,
        KoshaError::Io(io) => matches!(
            io.kind(),
            std::io::ErrorKind::Interrupted
                | std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
        ),
        _ => false,
    }
}

/// One ranged read with [`STREAM_READ_ATTEMPTS`]; exactly `len` bytes or an
/// error (a short answer means the file is shorter than its index says).
fn fetch(
    source: &dyn RangeSource,
    file: &str,
    start: u64,
    len: u64,
    complete_len: u64,
    stats: &StreamStats,
) -> Result<Vec<u8>, KoshaError> {
    let mut attempt = 1;
    loop {
        stats.reads.fetch_add(1, Ordering::Relaxed);
        match source.read(file, start, len, Some(complete_len)) {
            Ok(bytes) if bytes.len() as u64 == len => {
                stats.bytes_read.fetch_add(len, Ordering::Relaxed);
                return Ok(bytes);
            }
            Ok(bytes) => {
                return Err(KoshaError::CorruptSegment(format!(
                    "{}: {file} bytes {start}..{} came back as {} bytes (the file is shorter \
                     than its index says)",
                    source.describe(),
                    start + len,
                    bytes.len()
                )))
            }
            Err(e) if attempt < STREAM_READ_ATTEMPTS && transient(&e) => {
                stats.retries.fetch_add(1, Ordering::Relaxed);
                eprintln!(
                    "WARN: streamed read of {} {file} bytes {start}..{} failed (attempt \
                     {attempt}/{STREAM_READ_ATTEMPTS}), retrying: {e}",
                    source.describe(),
                    start + len
                );
                std::thread::sleep(STREAM_RETRY_PAUSE * attempt);
                attempt += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

/// `read` with the same transient-error retries as a window read: the
/// small objects a streamed input opens with (footer, offsets, headers).
fn retrying<T>(
    source: &dyn RangeSource,
    what: &str,
    stats: &StreamStats,
    mut read: impl FnMut() -> Result<T, KoshaError>,
) -> Result<T, KoshaError> {
    let mut attempt = 1;
    loop {
        stats.reads.fetch_add(1, Ordering::Relaxed);
        match read() {
            Err(e) if attempt < STREAM_READ_ATTEMPTS && transient(&e) => {
                stats.retries.fetch_add(1, Ordering::Relaxed);
                eprintln!(
                    "WARN: streamed read of {} {what} failed (attempt {attempt}/\
                     {STREAM_READ_ATTEMPTS}), retrying: {e}",
                    source.describe()
                );
                std::thread::sleep(STREAM_RETRY_PAUSE * attempt);
                attempt += 1;
            }
            other => return other,
        }
    }
}

/// A read running in the background: the window after the current one.
struct Prefetch {
    start: u64,
    len: u64,
    handle: JoinHandle<Result<Vec<u8>, KoshaError>>,
}

/// Sequential reader of one file: holds `[start, start + buf.len())`, and
/// fetches the next [`STREAM_WINDOW_BYTES`] in the background.
struct Window {
    source: Arc<dyn RangeSource>,
    file: String,
    /// Length of the whole file (reads never go past it).
    complete_len: u64,
    width: u64,
    start: u64,
    buf: Vec<u8>,
    next: Option<Prefetch>,
    stats: Arc<StreamStats>,
}

impl Window {
    fn new(
        source: Arc<dyn RangeSource>,
        file: &str,
        complete_len: u64,
        width: u64,
        stats: Arc<StreamStats>,
    ) -> Self {
        Self {
            source,
            file: file.to_string(),
            complete_len,
            width: width.max(1),
            start: 0,
            buf: Vec::new(),
            next: None,
            stats,
        }
    }

    fn set_buf(&mut self, buf: Vec<u8>) {
        self.stats.release(self.buf.len() as u64);
        self.stats.hold(buf.len() as u64);
        self.buf = buf;
    }

    /// Drop the read in flight (its thread finishes on its own; its bytes
    /// stop counting here).
    fn drop_prefetch(&mut self) {
        if let Some(p) = self.next.take() {
            self.stats.release(p.len);
        }
    }

    /// Bytes `[at, at + len)` of the file.
    fn slice(&mut self, at: u64, len: u64) -> Result<&[u8], KoshaError> {
        let end = at.checked_add(len).filter(|&e| e <= self.complete_len);
        let Some(end) = end else {
            return Err(KoshaError::CorruptSegment(format!(
                "{}: {} bytes {at}..+{len} lie past its end ({})",
                self.source.describe(),
                self.file,
                self.complete_len
            )));
        };
        if self.buf.is_empty() && self.next.is_none() {
            self.start = at;
        }
        let buf_end = self.start + self.buf.len() as u64;
        if at >= self.start && end <= buf_end {
            let from = (at - self.start) as usize;
            return Ok(&self.buf[from..from + len as usize]);
        }
        if at < self.start || at > buf_end.saturating_add(self.width) {
            // Backwards, or further ahead than one window: start over at
            // `at` (sorted inputs never go back; a long run of deleted
            // documents skips ahead).
            self.drop_prefetch();
            self.set_buf(Vec::new());
            self.start = at;
        } else {
            // Keep only what is at or after `at`.
            let keep_from = (at.min(buf_end) - self.start) as usize;
            if keep_from > 0 {
                let mut buf = std::mem::take(&mut self.buf);
                buf.drain(..keep_from);
                self.stats.release(keep_from as u64);
                self.buf = buf;
                self.start += keep_from as u64;
            }
        }
        while self.start + (self.buf.len() as u64) < end {
            let have = self.start + self.buf.len() as u64;
            let chunk = match self.next.take() {
                Some(p) if p.start == have => {
                    let joined = p.handle.join().unwrap_or_else(|_| {
                        Err(KoshaError::Io(std::io::Error::other(
                            "streamed read thread panicked",
                        )))
                    });
                    self.stats.release(p.len);
                    joined?
                }
                other => {
                    if let Some(p) = other {
                        self.stats.release(p.len);
                    }
                    let want = (end - have).max(self.width).min(self.complete_len - have);
                    fetch(
                        &*self.source,
                        &self.file,
                        have,
                        want,
                        self.complete_len,
                        &self.stats,
                    )?
                }
            };
            self.stats.hold(chunk.len() as u64);
            self.buf.extend_from_slice(&chunk);
        }
        let have = self.start + self.buf.len() as u64;
        if self.next.is_none() && have < self.complete_len {
            let len = self.width.min(self.complete_len - have);
            let (source, file, stats) = (
                Arc::clone(&self.source),
                self.file.clone(),
                Arc::clone(&self.stats),
            );
            let complete = self.complete_len;
            let spawned = std::thread::Builder::new()
                .name("kosha-stream-read".into())
                .spawn(move || fetch(&*source, &file, have, len, complete, &stats));
            // Without a thread the next refill reads synchronously.
            if let Ok(handle) = spawned {
                self.stats.hold(len);
                self.next = Some(Prefetch {
                    start: have,
                    len,
                    handle,
                });
            }
        }
        let from = (at - self.start) as usize;
        Ok(&self.buf[from..from + len as usize])
    }
}

impl Drop for Window {
    fn drop(&mut self) {
        self.drop_prefetch();
        self.stats.release(self.buf.len() as u64);
    }
}

/// Every record's `(offset, length)` in `doc_store.bin`.
enum Spans {
    /// Record `i` starts where record `i - 1` ends: lengths only, with a
    /// cursor for in-order reads.
    Contiguous {
        base: u64,
        lens: Vec<u32>,
        cursor_seq: usize,
        cursor_off: u64,
    },
    Explicit(Vec<(u64, u32)>),
}

impl Spans {
    fn of(spans: Vec<(u64, u32)>) -> Self {
        let contiguous = spans
            .windows(2)
            .all(|w| w[0].0 + u64::from(w[0].1) == w[1].0);
        if !contiguous {
            return Spans::Explicit(spans);
        }
        let base = spans.first().map_or(0, |s| s.0);
        Spans::Contiguous {
            base,
            lens: spans.iter().map(|s| s.1).collect(),
            cursor_seq: 0,
            cursor_off: base,
        }
    }

    fn get(&mut self, seq: usize) -> Option<(u64, u32)> {
        match self {
            Spans::Explicit(v) => v.get(seq).copied(),
            Spans::Contiguous {
                base,
                lens,
                cursor_seq,
                cursor_off,
            } => {
                let len = *lens.get(seq)?;
                if seq < *cursor_seq {
                    *cursor_seq = 0;
                    *cursor_off = *base;
                }
                while *cursor_seq < seq {
                    *cursor_off += u64::from(lens[*cursor_seq]);
                    *cursor_seq += 1;
                }
                Some((*cursor_off, len))
            }
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Spans::Explicit(v) => v.capacity() * 16,
            Spans::Contiguous { lens, .. } => lens.capacity() * 4,
        }
    }
}

/// One segment read record by record through ranged reads (module docs).
pub struct StreamedSegment {
    source: Arc<dyn RangeSource>,
    footer: Footer,
    spans: Spans,
    decoder: Option<DocStoreDecoder>,
    store: Window,
    vectors: Option<(DocVectors, Window)>,
    stats: Arc<StreamStats>,
    width: u64,
}

impl StreamedSegment {
    /// Open `source`'s segment for streaming: reads `footer.json`,
    /// `doc_store.offsets` and the `doc_vectors.bin` header. `Ok(None)`
    /// when the segment cannot be streamed and must be read hydrated: no
    /// usable `doc_store.offsets` (a legacy segment, or a broken sidecar the
    /// hydrated reader rebuilds from `doc_store.bin`).
    pub fn open(
        source: Arc<dyn RangeSource>,
        stats: Arc<StreamStats>,
    ) -> Result<Option<Self>, KoshaError> {
        Self::open_with_window(source, stats, STREAM_WINDOW_BYTES)
    }

    /// [`Self::open`] with another window width (tests).
    pub fn open_with_window(
        source: Arc<dyn RangeSource>,
        stats: Arc<StreamStats>,
        width: u64,
    ) -> Result<Option<Self>, KoshaError> {
        let label = PathBuf::from(source.describe());
        let read_all = |file: &str| -> Result<Option<Vec<u8>>, KoshaError> {
            match retrying(&*source, file, &stats, || source.read_all(file)) {
                Ok(bytes) => {
                    stats
                        .bytes_read
                        .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                    Ok(Some(bytes))
                }
                Err(KoshaError::NotFound(_)) | Err(KoshaError::SegmentNotFound(_)) => Ok(None),
                Err(KoshaError::Io(io)) if io.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e),
            }
        };
        let footer_json = read_all("footer.json")?.ok_or_else(|| {
            KoshaError::NotFound(format!("footer.json of segment {}", source.describe()))
        })?;
        let footer: Footer = serde_json::from_slice(&footer_json)?;
        drop(footer_json);
        let Some(offsets) = read_all("doc_store.offsets")? else {
            return Ok(None);
        };
        let offsets_path = label.join("doc_store.offsets");
        let Some((index, trailer)) =
            parse_doc_index_bytes(&offsets, &offsets_path, footer.doc_count)
        else {
            return Ok(None);
        };
        drop(offsets);
        let decoder = match &footer.doc_store_compression {
            None => None,
            Some(compression) => {
                if compression.codec != kosha_core::DocStoreCompression::ZSTD_DICT {
                    return Err(KoshaError::CorruptSegment(format!(
                        "{}: compressed doc store ({}): unknown codec; this binary is too old \
                         for the segment",
                        label.display(),
                        compression.codec
                    )));
                }
                match parse_dict_trailer(&trailer)
                    .filter(|d| d.len() == compression.dict_bytes as usize)
                {
                    Some(dict) => Some(DocStoreDecoder::new(dict)),
                    None => return Ok(None),
                }
            }
        };
        let complete_len = index.complete_len;
        let spans = match index.spans {
            DocSpans::Resident(spans) => Spans::of(spans),
            // Parsed from bytes, the spans are always resident (neither a
            // sidecar handle nor a G1 map is behind them); any other shape
            // falls back to the hydrated merge, as before.
            DocSpans::Sidecar(_) | DocSpans::Mapped(_) => return Ok(None),
        };
        let store_window = Window::new(
            Arc::clone(&source),
            DOC_STORE_FILE,
            complete_len,
            width,
            Arc::clone(&stats),
        );
        let vectors = if footer.doc_vectors {
            let dv = Self::open_doc_vectors(&*source, &label, &stats)?;
            let window = Window::new(
                Arc::clone(&source),
                DOC_VECTORS_FILE,
                dv.file_len(),
                width,
                Arc::clone(&stats),
            );
            Some((dv, window))
        } else {
            None
        };
        Ok(Some(Self {
            source,
            footer,
            spans,
            decoder,
            store: store_window,
            vectors,
            stats,
            width,
        }))
    }

    /// The `doc_vectors.bin` header, read by a [`DOC_VECTORS_HEADER_PROBE`]
    /// prefix (and the rest of the header when it is longer).
    fn open_doc_vectors(
        source: &dyn RangeSource,
        label: &Path,
        stats: &StreamStats,
    ) -> Result<DocVectors, KoshaError> {
        let path = label.join(DOC_VECTORS_FILE);
        let mut want = DOC_VECTORS_HEADER_PROBE;
        let mut prefix: Vec<u8> = Vec::new();
        loop {
            if want > prefix.len() as u64 {
                let have = prefix.len() as u64;
                let more = retrying(source, DOC_VECTORS_FILE, stats, || {
                    source.read(DOC_VECTORS_FILE, have, want - have, None)
                })?;
                stats
                    .bytes_read
                    .fetch_add(more.len() as u64, Ordering::Relaxed);
                let short = (more.len() as u64) < want - have;
                prefix.extend_from_slice(&more);
                if short && (prefix.len() as u64) < want {
                    // The file ends before `want`: parse what there is.
                    want = prefix.len() as u64;
                }
            }
            match parse_doc_vectors_header(&prefix, &path)? {
                HeaderParse::Done(header) => {
                    return Ok(DocVectors::from_header(label.to_path_buf(), header))
                }
                HeaderParse::Need(n) if n <= prefix.len() as u64 => {
                    return Err(KoshaError::CorruptSegment(format!(
                        "{}: truncated header",
                        path.display()
                    )))
                }
                HeaderParse::Need(n) => {
                    if (prefix.len() as u64) < want {
                        // Asked for more than the file holds.
                        return Err(KoshaError::CorruptSegment(format!(
                            "{}: truncated header",
                            path.display()
                        )));
                    }
                    want = n;
                }
            }
        }
    }

    pub fn footer(&self) -> &Footer {
        &self.footer
    }

    pub fn doc_count(&self) -> u32 {
        self.footer.doc_count
    }

    /// The segment, for messages.
    pub fn describe(&self) -> String {
        self.source.describe()
    }

    /// Heap bytes this reader holds besides its windows (spans, the
    /// doc-vectors header, the dictionary).
    pub fn index_heap_bytes(&self) -> usize {
        self.spans.heap_bytes()
            + self.vectors.as_ref().map_or(0, |(dv, _)| {
                dv.entries.capacity() * 12 + dv.offsets.capacity() * 8
            })
            + self.decoder.as_ref().map_or(0, |d| d.dict_len())
    }

    /// Document `seq`, as [`crate::SegmentReader::doc_record_raw`] returns
    /// it. Cheapest in ascending `seq` order.
    pub fn record(&mut self, seq: u32) -> Result<RawDocRecord, KoshaError> {
        let Some((offset, length)) = self.spans.get(seq as usize) else {
            return Err(KoshaError::NotFound(format!(
                "doc_seq {seq} missing from doc_store in segment {:?} (doc_count={})",
                self.source.describe(),
                self.footer.doc_count
            )));
        };
        let bytes = self.store.slice(offset, u64::from(length))?;
        let record = parse_stored_doc_record(self.decoder.as_ref(), bytes, seq)?;
        let vectors = self.sidecar_vectors(&record)?;
        Ok(RawDocRecord { record, vectors })
    }

    /// [`crate::SegmentReader::sidecar_vectors`] over the vectors window.
    fn sidecar_vectors(
        &mut self,
        record: &crate::DocRecord,
    ) -> Result<Vec<(usize, Vec<f32>)>, KoshaError> {
        let is_placeholder =
            |f: &kosha_core::Field| f.field_type == FieldType::Vector && f.value.is_empty();
        if !self.footer.doc_vectors || !record.fields.iter().any(is_placeholder) {
            return Ok(Vec::new());
        }
        let label = self.source.describe();
        let Some((dv, window)) = self.vectors.as_mut() else {
            return Err(KoshaError::NotFound(format!(
                "{DOC_VECTORS_FILE} missing from segment {label:?}, whose footer says vectors \
                 are stored there"
            )));
        };
        let mut stored: Vec<(&str, Vec<f32>)> = Vec::new();
        if let Some((span_start, span_end)) = dv.doc_span(record.doc_seq) {
            let (start, end) = dv.entry_range(record.doc_seq);
            let buf = window.slice(span_start, span_end - span_start)?;
            for i in start..end {
                let (_, field_idx, dim) = dv.entries[i];
                let at = (dv.offsets[i] - span_start) as usize;
                let vector = buf[at..at + dim as usize * 4]
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|b| f32::from_le_bytes(*b))
                    .collect();
                stored.push((dv.fields[field_idx as usize].as_str(), vector));
            }
        }
        let mut stored = stored.into_iter();
        let mut out = Vec::new();
        for (index, field) in record.fields.iter().enumerate() {
            if !is_placeholder(field) {
                continue;
            }
            match stored.next() {
                Some((name, vector)) if name == field.name => out.push((index, vector)),
                _ => {
                    return Err(KoshaError::CorruptSegment(format!(
                        "{DOC_VECTORS_FILE} in {label:?} has no vector for doc_seq {} field '{}'",
                        record.doc_seq, field.name
                    )))
                }
            }
        }
        Ok(out)
    }

    /// [`crate::SegmentReader::vector_posting_layout`] for a named column
    /// (`slot` from the footer), read by range: the column's
    /// `vector[.<n>].offsets` whole, then its idx file posting by posting
    /// through one window, keeping only the member ids.
    pub fn vector_posting_layout(
        &self,
        field: &str,
    ) -> Result<Option<VectorPostingLayout>, KoshaError> {
        let Some(meta) = self
            .footer
            .vector_fields
            .iter()
            .flatten()
            .find(|m| m.name == field)
        else {
            return Ok(None);
        };
        let idx_file = kosha_core::vector_idx_file(meta.slot);
        let offsets_file = kosha_core::vector_offsets_file(meta.slot);
        let header = retrying(&*self.source, &idx_file, &self.stats, || {
            self.source
                .read(&idx_file, 0, VECTOR_IDX_HEADER_LEN as u64, None)
        })?;
        if header.len() >= 8 && header[0..4] == VECTOR_MAGIC.to_le_bytes() {
            let version = u32::from_le_bytes(header[4..8].try_into().unwrap());
            if !crate::is_known_vector_index_version(version) {
                return Err(KoshaError::CorruptSegment(format!(
                    "{}/{idx_file} has vector index version {version}, which this build cannot \
                     read",
                    self.source.describe()
                )));
            }
        }
        let Some((dim, _total, version)) = parse_vector_idx_header(&header) else {
            return Ok(None);
        };
        let offsets = match retrying(&*self.source, &offsets_file, &self.stats, || {
            self.source.read_all(&offsets_file)
        }) {
            Ok(bytes) => bytes,
            Err(KoshaError::NotFound(_)) => return Ok(None),
            Err(KoshaError::Io(io)) if io.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None)
            }
            Err(e) => return Err(e),
        };
        self.stats
            .bytes_read
            .fetch_add(offsets.len() as u64, Ordering::Relaxed);
        let Some(parsed) = parse_vector_offsets(&offsets, dim, version) else {
            return Ok(None);
        };
        drop(offsets);
        let entry_size = vector_entry_size(dim, version);
        let end = parsed
            .iter()
            .map(|p| p.offset + u64::from(p.length))
            .max()
            .unwrap_or(0);
        let mut window = Window::new(
            Arc::clone(&self.source),
            &idx_file,
            end,
            self.width,
            Arc::clone(&self.stats),
        );
        let mut postings = Vec::with_capacity(parsed.len());
        for p in parsed {
            if !(p.length as usize).is_multiple_of(entry_size) {
                return Err(KoshaError::CorruptSegment(format!(
                    "{}/{idx_file}: posting at {} is {} bytes, not a multiple of {entry_size}",
                    self.source.describe(),
                    p.offset,
                    p.length
                )));
            }
            let doc_seqs = window
                .slice(p.offset, u64::from(p.length))?
                .chunks_exact(entry_size)
                .map(|entry| u32::from_le_bytes(entry[..4].try_into().unwrap()))
                .collect();
            postings.push(VectorPostingMembers {
                centroid: p.centroid,
                doc_seqs,
            });
        }
        Ok(Some(VectorPostingLayout {
            dim: dim as usize,
            version,
            postings,
        }))
    }
}

#[cfg(test)]
mod tests;
