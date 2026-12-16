//! `KOSHA_DOC_IDS_MMAP` (G1): a reader whose doc index maps
//! `doc_store.offsets` answers every id, span and record exactly as the
//! heap-held index does, keeps answering after the disk cache evicts the
//! sidecar, and degrades a broken sidecar the same way.
//!
//! Its own test binary: the mode is a process-wide override
//! ([`kosha_segment::set_doc_ids_mmap`]), so the tests here take one lock.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};
use kosha_segment::{
    doc_ids_evicted_mapped_bytes, doc_ids_mapped_bytes, doc_index_resident_bytes,
    doc_index_sidecar_wanted, segment_doc_ids, set_doc_ids_mmap, DocStoreZstdConfig, SegmentReader,
    SegmentWriter,
};

static MODE: Mutex<()> = Mutex::new(());

fn temp_dir(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("kosha-doc-ids-mmap-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Haven-shaped ids plus multibyte ones, so byte and char lengths differ.
fn build(dir: &Path, docs: usize, zstd: bool) -> usize {
    let mut w = SegmentWriter::new(SegmentId("s".into()), dir.to_path_buf());
    if zstd {
        w = w.with_doc_store_zstd(Some(DocStoreZstdConfig::default()));
    }
    let mut id_bytes = 0;
    for i in 0..docs {
        let id = if i % 7 == 3 {
            format!("dök-ü-日本-{i}")
        } else {
            format!(
                "{:08x}-0000-4000-8000-{:012x}:{}:{}",
                i / 20,
                i,
                i % 20 / 4,
                i % 4
            )
        };
        id_bytes += id.len();
        w.add_document(
            DocumentId(id),
            vec![
                Field::text("t", format!("hello world doc {i} body {}", i % 13)),
                Field::keyword("k", format!("k{}", i % 5)),
            ],
        );
    }
    w.finalize(Bm25Params::default()).unwrap();
    id_bytes
}

/// Everything a reader answers from its doc index, in a comparable form.
#[derive(Debug, PartialEq)]
struct Answers {
    meta: Vec<(String, u32, u32)>,
    spans: Vec<Option<(u64, u32)>>,
    out_of_range: (bool, bool),
    store_len: Option<u64>,
    records: Vec<(String, Vec<(String, String)>)>,
    full: Vec<String>,
    ids_file: Vec<(String, u32)>,
    sorted: Vec<u32>,
}

fn answers(dir: &Path) -> Answers {
    let r = SegmentReader::open(dir.to_path_buf()).unwrap();
    let n = r.doc_count();
    let meta = r
        .iter_doc_meta()
        .map(|m| (m.doc_id.to_string(), m.doc_seq, m.field_length))
        .collect();
    let spans = (0..n).map(|s| r.try_doc_span(s).unwrap()).collect();
    let records = r
        .iter_doc_records()
        .map(|rec| {
            let rec = rec.unwrap();
            let fields = rec
                .fields
                .iter()
                .map(|f| (f.name.clone(), f.value.to_string()))
                .collect();
            (rec.doc_id.0, fields)
        })
        .collect();
    let full = (0..n)
        .step_by(37)
        .map(|s| r.doc_record_full(s).unwrap().unwrap().doc_id.0)
        .collect();
    let mut sorted: Vec<u32> = (0..n).rev().collect();
    sorted.sort_by(|&a, &b| {
        r.doc_meta(a)
            .unwrap()
            .doc_id
            .cmp(r.doc_meta(b).unwrap().doc_id)
    });
    let ids_file = segment_doc_ids(dir)
        .unwrap()
        .into_iter()
        .map(|(id, seq)| (id.to_string(), seq))
        .collect();
    Answers {
        meta,
        spans,
        out_of_range: (
            r.doc_meta(n).is_none(),
            r.try_doc_span(n).unwrap().is_none(),
        ),
        store_len: r.doc_store_len(),
        records,
        full,
        ids_file,
        sorted,
    }
}

fn with_mode<T>(on: bool, f: impl FnOnce() -> T) -> T {
    set_doc_ids_mmap(Some(on));
    let out = f();
    set_doc_ids_mmap(None);
    out
}

#[test]
fn mapped_and_heap_doc_indexes_answer_identically() {
    let _g = MODE.lock().unwrap_or_else(|e| e.into_inner());
    for zstd in [false, true] {
        let dir = temp_dir(&format!("same-{zstd}"));
        let docs = 3_000;
        let id_bytes = build(&dir, docs, zstd);
        let off = with_mode(false, || answers(&dir));
        let on = with_mode(true, || answers(&dir));
        assert_eq!(off.meta.len(), docs);
        assert_eq!(off, on, "zstd={zstd}");

        // Heap and charge: ids leave the heap and the charge when mapped.
        let dict = if zstd {
            SegmentReader::read_footer(&dir)
                .unwrap()
                .doc_store_compression
                .map_or(0, |c| 8 + c.dict_bytes as u64)
        } else {
            0
        };
        let (heap_off, charge_off) = with_mode(false, || {
            let r = SegmentReader::open(dir.clone()).unwrap();
            (
                r.doc_index_heap_bytes(),
                doc_index_resident_bytes(&dir).unwrap(),
            )
        });
        let mapped_before = doc_ids_mapped_bytes();
        let (heap_on, charge_on, mapped) = with_mode(true, || {
            let r = SegmentReader::open(dir.clone()).unwrap();
            (
                r.doc_index_heap_bytes(),
                doc_index_resident_bytes(&dir).unwrap(),
                doc_ids_mapped_bytes(),
            )
        });
        let offsets_len = std::fs::metadata(dir.join("doc_store.offsets"))
            .unwrap()
            .len();
        assert_eq!(heap_off, id_bytes + 8 * docs, "zstd={zstd}");
        assert_eq!(heap_on, 8 * docs, "zstd={zstd}");
        assert_eq!(charge_off, (id_bytes + 8 * docs) as u64 + dict);
        assert_eq!(charge_on, (8 * docs) as u64 + dict);
        assert!(mapped >= mapped_before + offsets_len);
        // The reader dropped: its map is gone.
        assert_eq!(doc_ids_mapped_bytes(), mapped_before);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[test]
fn a_mapped_reader_keeps_answering_after_the_sidecar_is_evicted_or_replaced() {
    let _g = MODE.lock().unwrap_or_else(|e| e.into_inner());
    let dir = temp_dir("evict");
    build(&dir, 2_000, true);
    let expected = with_mode(false, || answers(&dir));
    let sidecar = dir.join("doc_store.offsets");
    let original = std::fs::read(&sidecar).unwrap();

    let r = with_mode(true, || SegmentReader::open(dir.clone()).unwrap());
    let check = |r: &SegmentReader| {
        for (seq, (id, _, fl)) in expected.meta.iter().enumerate() {
            let m = r.doc_meta(seq as u32).unwrap();
            assert_eq!((m.doc_id, m.field_length), (id.as_str(), *fl));
            assert_eq!(r.try_doc_span(seq as u32).unwrap(), expected.spans[seq]);
        }
        for (seq, (id, _)) in expected.records.iter().enumerate().step_by(97) {
            assert_eq!(
                &r.doc_record_full(seq as u32).unwrap().unwrap().doc_id.0,
                id
            );
        }
    };
    // Replaced by rename (atomic_write's shape): the map keeps the old inode.
    let tmp = dir.join("doc_store.offsets.tmp");
    std::fs::write(&tmp, b"garbage").unwrap();
    std::fs::rename(&tmp, &sidecar).unwrap();
    check(&r);
    // Evicted by the disk cache: unlinked and reported.
    std::fs::remove_file(&sidecar).unwrap();
    kosha_core::note_local_removal(&sidecar);
    check(&r);
    // No handle closed, so nothing asks to fetch a second copy.
    assert!(!doc_index_sidecar_wanted(&dir));
    // The segment directory itself reported gone (namespace removal shape).
    kosha_core::note_local_removal(&dir);
    check(&r);
    drop(r);

    // A new reader after the sidecar comes back answers the same.
    replace(&sidecar, &original);
    assert_eq!(with_mode(true, || answers(&dir)), expected);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Replace the sidecar by rename (never in place: a mapped reader of the
/// old file must not see it change).
fn replace(path: &Path, bytes: &[u8]) {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, bytes).unwrap();
    std::fs::rename(&tmp, path).unwrap();
}

#[test]
fn a_broken_sidecar_degrades_the_same_mapped_or_not() {
    let _g = MODE.lock().unwrap_or_else(|e| e.into_inner());
    for zstd in [false, true] {
        let dir = temp_dir(&format!("broken-{zstd}"));
        build(&dir, 500, zstd);
        let sidecar = dir.join("doc_store.offsets");
        let original = std::fs::read(&sidecar).unwrap();
        let expected = with_mode(false, || answers(&dir));
        // Truncated mid-record, truncated to the header, an id length past
        // the end, a header-only stub: each falls back to a full parse of
        // doc_store.bin (or a rebuilt index), with the same answers.
        let mut past_end = original.clone();
        past_end[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("mid-record", original[..original.len() / 2].to_vec()),
            ("header-only", original[..4].to_vec()),
            ("short-header", original[..2].to_vec()),
            ("id-len-past-end", past_end),
        ];
        for (name, bytes) in cases {
            let mut by_mode = Vec::new();
            for on in [false, true] {
                replace(&sidecar, &bytes);
                let got = with_mode(on, || {
                    SegmentReader::open(dir.clone())
                        .map(|_| answers(&dir))
                        .map_err(|e| e.to_string())
                });
                if let Ok(got) = &got {
                    // The fallback (full parse of doc_store.bin, or an index
                    // rebuilt from it) serves the same documents; its span
                    // form may differ from the sidecar's.
                    assert_eq!(got.meta, expected.meta, "{name} zstd={zstd} mmap={on}");
                    assert_eq!(
                        got.records, expected.records,
                        "{name} zstd={zstd} mmap={on}"
                    );
                    assert_eq!(
                        got.ids_file, expected.ids_file,
                        "{name} zstd={zstd} mmap={on}"
                    );
                    assert_eq!(got.sorted, expected.sorted, "{name} zstd={zstd} mmap={on}");
                }
                by_mode.push(got);
            }
            // Mapped or not, a broken sidecar degrades identically (a clean
            // error is acceptable if both modes give it; never a panic).
            assert_eq!(by_mode[0], by_mode[1], "{name} zstd={zstd}");
        }
        replace(&sidecar, &original);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[test]
fn a_non_utf8_id_keeps_ids_in_the_heap_when_mapped() {
    let _g = MODE.lock().unwrap_or_else(|e| e.into_inner());
    let dir = temp_dir("non-utf8");
    let docs = 200;
    build(&dir, docs, false);
    let sidecar = dir.join("doc_store.offsets");
    let mut bytes = std::fs::read(&sidecar).unwrap();
    // First record's id starts at byte 8: make its first byte invalid.
    bytes[8] = 0xFF;
    replace(&sidecar, &bytes);
    let off = with_mode(false, || {
        let r = SegmentReader::open(dir.clone()).unwrap();
        let ids: Vec<String> = r.iter_doc_meta().map(|m| m.doc_id.to_string()).collect();
        (ids, r.doc_index_heap_bytes())
    });
    let on = with_mode(true, || {
        let r = SegmentReader::open(dir.clone()).unwrap();
        let ids: Vec<String> = r.iter_doc_meta().map(|m| m.doc_id.to_string()).collect();
        (ids, r.doc_index_heap_bytes(), doc_ids_mapped_bytes())
    });
    assert!(off.0[0].starts_with('\u{FFFD}'));
    assert_eq!(off.0, on.0);
    // Heap-held ids and resident spans in both modes.
    assert_eq!(off.1, on.1);
    assert!(on.1 > 8 * docs + 16 * docs);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn an_evicted_mapped_sidecar_counts_as_held_disk_until_its_last_reader_drops() {
    let _g = MODE.lock().unwrap_or_else(|e| e.into_inner());
    let dir = temp_dir("held");
    build(&dir, 1_000, false);
    let sidecar = dir.join("doc_store.offsets");
    let len = std::fs::metadata(&sidecar).unwrap().len();
    let (held0, evicted0) = (
        kosha_core::removed_local_bytes_held(),
        doc_ids_evicted_mapped_bytes(),
    );
    // Two readers map the same inode (the kNN and plain cache entries).
    let (a, b) = with_mode(true, || {
        (
            SegmentReader::open(dir.clone()).unwrap(),
            SegmentReader::open(dir.clone()).unwrap(),
        )
    });
    assert_eq!(kosha_core::removed_local_bytes_held(), held0);
    std::fs::remove_file(&sidecar).unwrap();
    kosha_core::note_local_removal(&sidecar);
    // One inode: counted once, however many maps hold it.
    assert_eq!(kosha_core::removed_local_bytes_held(), held0 + len);
    assert_eq!(doc_ids_evicted_mapped_bytes(), evicted0 + len);
    // Reported again (the directory going): still once.
    kosha_core::note_local_removal(&dir);
    assert_eq!(kosha_core::removed_local_bytes_held(), held0 + len);
    drop(a);
    assert_eq!(kosha_core::removed_local_bytes_held(), held0 + len);
    assert!(b.doc_meta(0).is_some());
    drop(b);
    assert_eq!(kosha_core::removed_local_bytes_held(), held0);
    assert_eq!(doc_ids_evicted_mapped_bytes(), evicted0);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn the_charge_follows_the_mode_a_live_reader_ended_in() {
    let _g = MODE.lock().unwrap_or_else(|e| e.into_inner());
    let dir = temp_dir("charge");
    let docs = 1_500;
    let id_bytes = build(&dir, docs, false) as u64;
    let heap = id_bytes + 8 * docs as u64;
    let mapped = 8 * docs as u64;
    // No live reader: the charge predicts the flag's mode.
    assert_eq!(
        with_mode(false, || doc_index_resident_bytes(&dir)),
        Some(heap)
    );
    assert_eq!(
        with_mode(true, || doc_index_resident_bytes(&dir)),
        Some(mapped)
    );
    // A heap-mode reader is live: heap charge even with the flag on now.
    let r = with_mode(false, || SegmentReader::open(dir.clone()).unwrap());
    assert_eq!(
        with_mode(true, || doc_index_resident_bytes(&dir)),
        Some(heap)
    );
    drop(r);
    // A mapped reader is live: its exact heap even with the flag off now.
    let r = with_mode(true, || SegmentReader::open(dir.clone()).unwrap());
    assert_eq!(r.doc_index_heap_bytes() as u64, mapped);
    assert_eq!(
        with_mode(false, || doc_index_resident_bytes(&dir)),
        Some(mapped)
    );
    drop(r);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn id_bytes_order_matches_id_order() {
    let _g = MODE.lock().unwrap_or_else(|e| e.into_inner());
    let dir = temp_dir("bytes");
    build(&dir, 700, true);
    for on in [false, true] {
        let r = with_mode(on, || SegmentReader::open(dir.clone()).unwrap());
        for seq in 0..r.doc_count() {
            assert_eq!(
                r.doc_id_bytes(seq).unwrap(),
                r.doc_meta(seq).unwrap().doc_id.as_bytes()
            );
        }
        assert!(r.doc_id_bytes(r.doc_count()).is_none());
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
