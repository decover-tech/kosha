//! Peak heap of opening a segment whose `doc_store.offsets` is gone while
//! `doc_store.bin` is local (prod 12-14: the disk cache evicted the
//! sidecar and kept the data file; 725 rebuilds a day, each reading a
//! ~1.4 GiB `doc_store.bin` whole into memory). The rebuild, and the
//! `backfill_offset_tables` repair, must stream the file: their peak is the
//! sidecar being built plus a bounded window, not O(`doc_store.bin`).
//! Its own test binary so the peak counter only sees this.

use std::path::{Path, PathBuf};
use std::process::Command;

use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};
use kosha_segment::{DocStoreZstdConfig, SegmentReader, SegmentWriter};

#[global_allocator]
static ALLOC: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

/// Set in the child process that does one measurement: `<op>:<dir>`.
const CHILD_ENV: &str = "KOSHA_DOC_STORE_REBUILD_MEMORY_CHILD";

/// Peak heap of `op` on `dir`, measured in a fresh process (this test
/// binary re-run on [`child_measures`]): `cap`'s high-water mark never
/// resets, and building the fixture in this process sets a higher one.
fn measure_in_child(op: &str, dir: &Path) -> usize {
    let out = Command::new(std::env::current_exe().unwrap())
        .args([
            "child_measures",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_ENV, format!("{op}:{}", dir.display()))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "child {op} failed: {stdout}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    stdout
        .lines()
        .find_map(|l| l.split_once("PEAK=").map(|(_, v)| v))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or_else(|| panic!("no PEAK line from child {op}: {stdout}"))
}

/// The child half of [`measure_in_child`]; a no-op in a normal run.
#[test]
fn child_measures() {
    let Ok(spec) = std::env::var(CHILD_ENV) else {
        return;
    };
    let (op, dir) = spec.split_once(':').unwrap();
    let dir = PathBuf::from(dir);
    let base = ALLOC.allocated();
    match op {
        "open" => {
            // The doc store only, as a search's page materialization opens it.
            let reader =
                SegmentReader::open_with_arc_footer_lazy(dir, false, None, None, false, true)
                    .unwrap();
            reader.ensure_doc_store_loaded().unwrap();
            drop(reader);
        }
        "backfill" => {
            SegmentReader::backfill_offset_tables(&dir).unwrap();
        }
        // A damaged doc_store.bin: the repair and the open must fail, and
        // fail without reading the rest of the file.
        "backfill_corrupt" => {
            let err = SegmentReader::backfill_offset_tables(&dir).unwrap_err();
            assert!(
                matches!(err, kosha_core::KoshaError::CorruptSegment(_)),
                "{err}"
            );
        }
        "open_corrupt" => {
            let err = SegmentReader::open_with_arc_footer_lazy(dir, false, None, None, false, true)
                .and_then(|reader| reader.ensure_doc_store_loaded().map(|_| reader))
                .err()
                .expect("a damaged doc store must not open");
            assert!(
                matches!(err, kosha_core::KoshaError::CorruptSegment(_)),
                "{err}"
            );
        }
        other => panic!("unknown op {other}"),
    }
    println!("PEAK={}", ALLOC.max_allocated().saturating_sub(base));
}

const MIB: usize = 1024 * 1024;
const DOCS: usize = 4_000;

/// ~8 KB per document of words drawn from a 50,000-word vocabulary, so
/// the compressed store stays several MiB.
fn doc(i: usize) -> (DocumentId, Vec<Field>) {
    let mut text = String::with_capacity(8300);
    let mut x = (i as u64).wrapping_mul(6364136223846793005).wrapping_add(1);
    while text.len() < 8000 {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        text.push_str(&format!("w{:x} ", (x >> 20) % 50_000));
    }
    (
        DocumentId(format!("doc-{i:06}")),
        vec![Field::text("body", text)],
    )
}

fn build(dir: &Path, zstd: bool) {
    let _ = std::fs::remove_dir_all(dir);
    let mut w = SegmentWriter::new(SegmentId("s".into()), dir.to_path_buf())
        .with_doc_store_zstd(zstd.then(|| DocStoreZstdConfig::with_dict_bytes(3, 4096)));
    for i in 0..DOCS {
        let (id, fields) = doc(i);
        w.add_document(id, fields);
    }
    w.finalize(Bm25Params::default()).unwrap();
}

fn scratch(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "kosha-doc-store-rebuild-memory-{name}-{}",
        std::process::id()
    ))
}

/// What the rebuild may hold: the rebuilt sidecar and the reader's index
/// parsed from it (each about 35 B per document here, up to 2x with `Vec`
/// growth), the decoder (dictionary plus a zstd context, a few hundred
/// KiB), and the read window (1 MiB floor; twice the largest record, 8 KB).
fn bound() -> usize {
    3 * MIB + DOCS * 160
}

#[test]
fn opening_a_compressed_segment_without_its_sidecar_streams_doc_store_bin() {
    let dir = scratch("zstd");
    build(&dir, true);
    let bin_len = std::fs::metadata(dir.join("doc_store.bin")).unwrap().len() as usize;
    assert!(
        bin_len > 2 * bound(),
        "doc_store.bin {bin_len} B: too small to tell"
    );

    // Reference documents, read through the sidecar.
    let expected: Vec<_> = {
        let reader = SegmentReader::open(dir.clone()).unwrap();
        (0..DOCS as u32)
            .map(|seq| reader.doc_record_full(seq).unwrap().unwrap())
            .collect()
    };
    let written = std::fs::read(dir.join("doc_store.offsets")).unwrap();
    std::fs::remove_file(dir.join("doc_store.offsets")).unwrap();
    let peak = measure_in_child("open", &dir);
    eprintln!(
        "open without doc_store.offsets: peak heap {:.2} MiB, doc_store.bin {:.2} MiB, bound {:.2} MiB",
        peak as f64 / MIB as f64,
        bin_len as f64 / MIB as f64,
        bound() as f64 / MIB as f64
    );
    assert!(
        peak < bound(),
        "open peaked at {peak} B with a {bin_len}-byte doc_store.bin (bound {})",
        bound()
    );
    let reader = SegmentReader::open(dir.clone()).unwrap();
    for (seq, want) in expected.iter().enumerate() {
        let got = reader.doc_record_full(seq as u32).unwrap().unwrap();
        assert_eq!(got.doc_id, want.doc_id);
        assert_eq!(got.field_length, want.field_length);
        assert_eq!(format!("{:?}", got.fields), format!("{:?}", want.fields));
    }
    drop(reader);

    // The repair writes the same sidecar the writer did, also streamed.
    let peak = measure_in_child("backfill", &dir);
    assert!(peak < bound(), "backfill peaked at {peak} B");
    assert_eq!(
        std::fs::read(dir.join("doc_store.offsets")).unwrap(),
        written,
        "the backfilled sidecar must match the writer's byte for byte"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn backfilling_a_raw_segment_streams_doc_store_bin() {
    let dir = scratch("raw");
    build(&dir, false);
    let bin_len = std::fs::metadata(dir.join("doc_store.bin")).unwrap().len() as usize;
    assert!(
        bin_len > 2 * bound(),
        "doc_store.bin {bin_len} B: too small to tell"
    );
    let written = std::fs::read(dir.join("doc_store.offsets")).unwrap();
    std::fs::remove_file(dir.join("doc_store.offsets")).unwrap();

    let peak = measure_in_child("backfill", &dir);
    eprintln!(
        "raw backfill: peak heap {:.2} MiB, doc_store.bin {:.2} MiB",
        peak as f64 / MIB as f64,
        bin_len as f64 / MIB as f64
    );
    assert!(
        peak < bound(),
        "backfill peaked at {peak} B (doc_store.bin {bin_len} B)"
    );
    assert_eq!(
        std::fs::read(dir.join("doc_store.offsets")).unwrap(),
        written,
        "the backfilled sidecar must match the writer's byte for byte"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Where record `seq` starts in `doc_store.bin`, from a sidecar's entries
/// (`[id_len:u32][id][field_length:u32][offset:u64][len:u32]`).
fn record_offset(offsets: &[u8], seq: usize) -> usize {
    let mut at = 4;
    for i in 0.. {
        let id_len = u32::from_le_bytes(offsets[at..at + 4].try_into().unwrap()) as usize;
        let off_at = at + 4 + id_len + 4;
        if i == seq {
            return u64::from_le_bytes(offsets[off_at..off_at + 8].try_into().unwrap()) as usize;
        }
        at = off_at + 12;
    }
    unreachable!()
}

fn corrupt_at(dir: &Path, at: usize, bytes: &[u8]) {
    let path = dir.join("doc_store.bin");
    let mut bin = std::fs::read(&path).unwrap();
    bin[at..at + bytes.len()].copy_from_slice(bytes);
    std::fs::write(&path, bin).unwrap();
}

/// Review of the window: "need more bytes" and "malformed" were one
/// answer, so a corrupt length prefix (raw id length, broken zstd frame
/// header) doubled the window to the end of the records before failing,
/// reading the whole file. Now the first record that cannot be framed
/// fails, at a peak far below the file's size.
#[test]
fn a_corrupt_length_prefix_fails_fast_with_bounded_memory() {
    // Compressed: record 100 carries a zstd frame header with its
    // reserved bit set; both the open fallback and the repair refuse it.
    let dir = scratch("corrupt-zstd");
    build(&dir, true);
    let bin_len = std::fs::metadata(dir.join("doc_store.bin")).unwrap().len() as usize;
    let offsets = std::fs::read(dir.join("doc_store.offsets")).unwrap();
    let at = record_offset(&offsets, 100);
    let bin = std::fs::read(dir.join("doc_store.bin")).unwrap();
    assert_eq!(
        bin[at..at + 4],
        [0x28, 0xB5, 0x2F, 0xFD],
        "record 100 is a frame"
    );
    corrupt_at(&dir, at + 4, &[bin[at + 4] | 0x08]);
    drop(bin);
    std::fs::remove_file(dir.join("doc_store.offsets")).unwrap();
    for op in ["open_corrupt", "backfill_corrupt"] {
        let peak = measure_in_child(op, &dir);
        eprintln!(
            "{op} (zstd): peak heap {:.2} MiB, doc_store.bin {:.2} MiB",
            peak as f64 / MIB as f64,
            bin_len as f64 / MIB as f64
        );
        assert!(
            peak < bound(),
            "{op} peaked at {peak} B (doc_store.bin {bin_len} B)"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);

    // Raw: record 100's id length claims 4 GiB.
    let dir = scratch("corrupt-raw");
    build(&dir, false);
    let bin_len = std::fs::metadata(dir.join("doc_store.bin")).unwrap().len() as usize;
    let offsets = std::fs::read(dir.join("doc_store.offsets")).unwrap();
    corrupt_at(&dir, record_offset(&offsets, 100), &u32::MAX.to_le_bytes());
    std::fs::remove_file(dir.join("doc_store.offsets")).unwrap();
    let peak = measure_in_child("backfill_corrupt", &dir);
    eprintln!(
        "backfill_corrupt (raw): peak heap {:.2} MiB, doc_store.bin {:.2} MiB",
        peak as f64 / MIB as f64,
        bin_len as f64 / MIB as f64
    );
    assert!(
        peak < bound(),
        "backfill peaked at {peak} B (doc_store.bin {bin_len} B)"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
