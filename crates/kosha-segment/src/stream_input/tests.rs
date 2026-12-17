//! The streamed reader returns exactly what the hydrated reader returns.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use kosha_core::{Bm25Params, DocumentId, Field, KoshaError, SegmentId};

use super::*;
use crate::{DocStoreZstdConfig, SegmentReader, SegmentWriter, VectorStoreMode};

fn scratch(name: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "kosha-stream-input-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn noise(seed: u64, n: usize) -> Vec<f32> {
    let mut s = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..n)
        .map(|_| {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            (s >> 40) as f32 / (1u64 << 23) as f32 - 1.0
        })
        .collect()
}

/// `docs` documents, varied sizes (some records far over a 4 KiB window),
/// two vector columns (one missing on every 5th document).
fn write(dir: &Path, docs: u64, zstd: Option<DocStoreZstdConfig>, mode: VectorStoreMode) {
    let mut w = SegmentWriter::new(SegmentId("s".into()), dir.to_path_buf())
        .with_vector_store_mode(mode)
        .with_doc_store_zstd(zstd);
    for i in 0..docs {
        let mut fields = vec![
            Field::text(
                "body",
                format!("doc {i} {}", "word ".repeat((i as usize * 37) % 2000)),
            ),
            Field::integer("n", i as i64),
            Field::vector("emb", noise(i, 16)),
        ];
        if i % 5 != 0 {
            fields.push(Field::vector("alt", noise(i + 9_999, 4)));
        }
        w.add_document(DocumentId(format!("d{i:05}")), fields);
    }
    w.finalize(Bm25Params::default()).unwrap();
}

fn assert_same(a: &RawDocRecord, b: &RawDocRecord) {
    assert_eq!(a.record.doc_id, b.record.doc_id);
    assert_eq!(a.record.doc_seq, b.record.doc_seq);
    assert_eq!(a.record.field_length, b.record.field_length);
    assert_eq!(a.record.fields.len(), b.record.fields.len());
    for (x, y) in a.record.fields.iter().zip(&b.record.fields) {
        assert_eq!(
            (&x.name, x.field_type, &x.value),
            (&y.name, y.field_type, &y.value)
        );
    }
    assert_eq!(a.vectors, b.vectors);
}

fn stream(dir: &Path, width: u64) -> (StreamedSegment, Arc<StreamStats>) {
    let stats = Arc::new(StreamStats::default());
    let s = StreamedSegment::open_with_window(
        Arc::new(LocalRangeSource::new(dir.to_path_buf())),
        Arc::clone(&stats),
        width,
    )
    .unwrap()
    .expect("streamable");
    (s, stats)
}

fn check_all(dir: &Path, width: u64) -> Arc<StreamStats> {
    let reader = SegmentReader::open(dir.to_path_buf()).unwrap();
    let (mut s, stats) = stream(dir, width);
    assert_eq!(s.doc_count(), reader.doc_count());
    for seq in 0..reader.doc_count() {
        assert_same(
            &s.record(seq).unwrap(),
            &reader.doc_record_raw(seq).unwrap(),
        );
    }
    stats
}

#[test]
fn streamed_records_equal_the_hydrated_readers() {
    for (name, zstd, mode) in [
        ("raw", None, VectorStoreMode::Sidecar),
        (
            "zstd",
            Some(DocStoreZstdConfig::with_dict_bytes(3, 4096)),
            VectorStoreMode::Sidecar,
        ),
        ("inline", None, VectorStoreMode::Inline),
    ] {
        let dir = scratch(name);
        write(&dir, 600, zstd, mode);
        // A window far smaller than many records, and the real one.
        for width in [4096, STREAM_WINDOW_BYTES] {
            let stats = check_all(&dir, width);
            assert!(stats.bytes_read.load(Ordering::Relaxed) > 0, "{name}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn skipping_documents_and_reading_backwards_still_match() {
    let dir = scratch("skip");
    write(&dir, 400, None, VectorStoreMode::Sidecar);
    let reader = SegmentReader::open(dir.clone()).unwrap();
    let (mut s, _) = stream(&dir, 4096);
    // Runs of "deleted" documents (skipped), then a jump back.
    let order: Vec<u32> = (0..400)
        .filter(|i| i % 7 != 3 && !(100..180).contains(i))
        .chain([5, 2, 399, 0])
        .collect();
    for seq in order {
        assert_same(
            &s.record(seq).unwrap(),
            &reader.doc_record_raw(seq).unwrap(),
        );
    }
    assert!(matches!(s.record(400), Err(KoshaError::NotFound(_))));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every byte of the data files is read once, in windows: the bytes read
/// are the files plus the small ones, and the windows held at once stay
/// under 2 files x (2 windows + the largest record).
#[test]
fn reads_each_byte_once_and_holds_two_windows_per_file() {
    let dir = scratch("once");
    write(&dir, 800, None, VectorStoreMode::Sidecar);
    let width = 8192;
    let stats = check_all(&dir, width);
    let len = |f: &str| std::fs::metadata(dir.join(f)).unwrap().len();
    let data = len(DOC_STORE_FILE) + len(DOC_VECTORS_FILE);
    let small = len("footer.json") + len("doc_store.offsets");
    let read = stats.bytes_read.load(Ordering::Relaxed);
    // The vectors header is read once by the probe and then, being under
    // one window ahead, again by the window: at most one header extra.
    assert!(read >= data, "read {read} < data {data}");
    assert!(
        read <= data + small + DOC_VECTORS_HEADER_PROBE,
        "read {read} vs data {data} + small {small}"
    );
    let reader = SegmentReader::open(dir.clone()).unwrap();
    let largest = (0..reader.doc_count())
        .map(|s| reader.doc_span(s).unwrap().1 as u64)
        .max()
        .unwrap();
    let peak = stats.peak_resident_bytes.load(Ordering::Relaxed);
    assert!(
        peak <= 2 * (2 * width + largest),
        "peak {peak} vs 2 x (2 x {width} + {largest})"
    );
    assert_eq!(stats.resident_bytes.load(Ordering::Relaxed), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Fails the `fail_at`-th..`fail_at + fails`-th ranged reads of the data
/// files with a transient (or permanent) error.
struct Flaky {
    inner: LocalRangeSource,
    calls: AtomicUsize,
    fail_at: usize,
    fails: usize,
    transient: bool,
}

impl RangeSource for Flaky {
    fn read(
        &self,
        file: &str,
        start: u64,
        len: u64,
        complete_len: Option<u64>,
    ) -> Result<Vec<u8>, KoshaError> {
        if complete_len.is_some() {
            let n = self.calls.fetch_add(1, Ordering::Relaxed);
            if n >= self.fail_at && n < self.fail_at + self.fails {
                return Err(if self.transient {
                    KoshaError::storage_unavailable("injected S3 503", false)
                } else {
                    KoshaError::Io(std::io::Error::other("injected 403"))
                });
            }
        }
        self.inner.read(file, start, len, complete_len)
    }

    fn read_all(&self, file: &str) -> Result<Vec<u8>, KoshaError> {
        self.inner.read_all(file)
    }

    fn describe(&self) -> String {
        self.inner.describe()
    }
}

#[test]
fn a_transient_error_mid_stream_is_retried_and_the_records_are_unchanged() {
    let dir = scratch("flaky");
    write(&dir, 300, None, VectorStoreMode::Sidecar);
    let reader = SegmentReader::open(dir.clone()).unwrap();
    let stats = Arc::new(StreamStats::default());
    let flaky = Arc::new(Flaky {
        inner: LocalRangeSource::new(dir.clone()),
        calls: AtomicUsize::new(0),
        fail_at: 5,
        fails: (STREAM_READ_ATTEMPTS - 1) as usize,
        transient: true,
    });
    let mut s = StreamedSegment::open_with_window(flaky, Arc::clone(&stats), 4096)
        .unwrap()
        .unwrap();
    for seq in 0..reader.doc_count() {
        assert_same(
            &s.record(seq).unwrap(),
            &reader.doc_record_raw(seq).unwrap(),
        );
    }
    assert_eq!(
        stats.retries.load(Ordering::Relaxed),
        u64::from(STREAM_READ_ATTEMPTS - 1)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_persistent_or_permanent_error_mid_stream_fails_the_read() {
    let dir = scratch("broken");
    write(&dir, 300, None, VectorStoreMode::Sidecar);
    for (transient, fails) in [(true, STREAM_READ_ATTEMPTS as usize), (false, 1)] {
        let stats = Arc::new(StreamStats::default());
        let flaky = Arc::new(Flaky {
            inner: LocalRangeSource::new(dir.clone()),
            calls: AtomicUsize::new(0),
            fail_at: 5,
            fails,
            transient,
        });
        let mut s = StreamedSegment::open_with_window(flaky, Arc::clone(&stats), 4096)
            .unwrap()
            .unwrap();
        let failed = (0..300).map(|seq| s.record(seq)).find_map(Result::err);
        assert!(failed.is_some(), "transient={transient}");
        // A permanent error is not retried.
        if !transient {
            assert_eq!(stats.retries.load(Ordering::Relaxed), 0);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A partially local input (#245 spans, no whole data files): served from
/// the span cache; with the whole file promoted meanwhile, from the file.
#[test]
fn a_span_only_local_segment_streams_from_its_spans() {
    let dir = scratch("spans");
    write(&dir, 200, None, VectorStoreMode::Sidecar);
    let reader = SegmentReader::open(dir.clone()).unwrap();
    let expected: Vec<RawDocRecord> = (0..200)
        .map(|s| reader.doc_record_raw(s).unwrap())
        .collect();
    drop(reader);
    for file in [DOC_STORE_FILE, DOC_VECTORS_FILE] {
        let bytes = std::fs::read(dir.join(file)).unwrap();
        let spans = span_cache::spans_dir(&dir, file);
        std::fs::create_dir_all(&spans).unwrap();
        std::fs::write(
            spans.join(span_cache::span_file_name(0, bytes.len() as u64)),
            &bytes,
        )
        .unwrap();
        std::fs::remove_file(dir.join(file)).unwrap();
    }
    let (mut s, _) = stream(&dir, 4096);
    for (seq, want) in expected.iter().enumerate() {
        assert_same(&s.record(seq as u32).unwrap(), want);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_data_file_shorter_than_its_index_is_corruption_not_a_short_record() {
    let dir = scratch("short");
    write(&dir, 100, None, VectorStoreMode::Sidecar);
    let path = dir.join(DOC_STORE_FILE);
    let len = std::fs::metadata(&path).unwrap().len();
    let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    f.set_len(len - 10).unwrap();
    // An object store answers a range past the end with what there is.
    struct ObjectLike(LocalRangeSource);
    impl RangeSource for ObjectLike {
        fn read(
            &self,
            file: &str,
            start: u64,
            len: u64,
            _complete_len: Option<u64>,
        ) -> Result<Vec<u8>, KoshaError> {
            self.0.read(file, start, len, None)
        }
        fn read_all(&self, file: &str) -> Result<Vec<u8>, KoshaError> {
            self.0.read_all(file)
        }
        fn describe(&self) -> String {
            self.0.describe()
        }
    }
    let mut s = StreamedSegment::open_with_window(
        Arc::new(ObjectLike(LocalRangeSource::new(dir.clone()))),
        Arc::new(StreamStats::default()),
        4096,
    )
    .unwrap()
    .unwrap();
    let err = (0..100).map(|seq| s.record(seq)).find_map(Result::err);
    assert!(
        matches!(err, Some(KoshaError::CorruptSegment(_))),
        "{err:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_segment_without_doc_store_offsets_is_not_streamable() {
    let dir = scratch("legacy");
    write(&dir, 20, None, VectorStoreMode::Sidecar);
    std::fs::remove_file(dir.join("doc_store.offsets")).unwrap();
    let stats = Arc::new(StreamStats::default());
    let opened =
        StreamedSegment::open(Arc::new(LocalRangeSource::new(dir.clone())), stats).unwrap();
    assert!(opened.is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn streamed_posting_layout_equals_the_readers() {
    let dir = scratch("layout");
    // Enough vectors for a clustered (v2) index with several postings.
    write(&dir, 3000, None, VectorStoreMode::Sidecar);
    let reader = SegmentReader::open(dir.clone()).unwrap();
    let (s, _) = stream(&dir, 4096);
    let mut some = 0;
    for field in ["emb", "alt", "missing"] {
        let want = reader.vector_posting_layout(field).unwrap();
        let got = s.vector_posting_layout(field).unwrap();
        assert_eq!(got, want, "{field}");
        some += usize::from(got.is_some());
    }
    assert!(some >= 1, "no clustered column was written");
    let _ = std::fs::remove_dir_all(&dir);
}
