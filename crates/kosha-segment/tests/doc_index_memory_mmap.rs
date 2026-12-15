//! Heap a reader holds once its doc index is loaded with
//! `KOSHA_DOC_IDS_MMAP` on (G1): 8 B per document (id ends and field
//! lengths), the ids themselves read from a map of `doc_store.offsets`.
//! Its own test binary so the process-wide counter only sees this.

use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};
use kosha_segment::{set_doc_ids_mmap, SegmentReader, SegmentWriter};

#[global_allocator]
static ALLOC: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

#[test]
fn mapped_doc_index_holds_eight_bytes_per_document() {
    let dir = std::env::temp_dir().join(format!(
        "kosha-doc-index-memory-mmap-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let docs = 50_000usize;
    let mut id_bytes = 0;
    let mut w = SegmentWriter::new(SegmentId("s".into()), dir.clone());
    for i in 0..docs {
        let id = format!(
            "{:08x}-0000-4000-8000-{:012x}:{}:{}",
            i / 20,
            i,
            i % 20 / 4,
            i % 4
        );
        id_bytes += id.len();
        w.add_document(DocumentId(id), vec![Field::text("t", "hello world")]);
    }
    w.finalize(Bm25Params::default()).unwrap();

    let held = |mmap: bool| {
        set_doc_ids_mmap(Some(mmap));
        let reader =
            SegmentReader::open_with_arc_footer_lazy(dir.clone(), false, None, None, false, false)
                .unwrap();
        let base = ALLOC.allocated();
        reader.ensure_doc_store_loaded().unwrap();
        let held = ALLOC.allocated().saturating_sub(base);
        drop(reader);
        held
    };
    let off = held(false);
    let on = held(true);
    set_doc_ids_mmap(None);
    let bound = 8 * docs + 4096;
    println!(
        "held: heap ids {off} B ({:.1} B/doc), mapped ids {on} B ({:.1} B/doc); ids {id_bytes} B",
        off as f64 / docs as f64,
        on as f64 / docs as f64
    );
    assert!(off >= id_bytes + 8 * docs, "heap mode holds the ids: {off}");
    assert!(
        on <= bound,
        "mapped doc index holds {on} B; 8 B/doc is {bound} B"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
