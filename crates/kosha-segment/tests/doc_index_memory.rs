//! Heap a reader holds once its doc index (`doc_store.offsets`) is loaded.
//! Its own test binary so the process-wide counter only sees this.
//!
//! The bound: the id bytes plus 8 B per document (field length + id end),
//! plus slack for the reader's fixed allocations. The parse that kept each
//! record's span resident held 24 B per document plus the ids and fails it.

use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};
use kosha_segment::{SegmentReader, SegmentWriter};

#[global_allocator]
static ALLOC: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

#[test]
fn loaded_doc_index_holds_ids_and_eight_bytes_per_document() {
    let dir = std::env::temp_dir().join(format!("kosha-doc-index-memory-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let docs = 50_000usize;
    let mut id_bytes = 0;
    let mut w = SegmentWriter::new(SegmentId("s".into()), dir.clone());
    for i in 0..docs {
        // Haven-shaped: `<uuid>:<page>:<seq>`, ~41 bytes.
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

    let reader =
        SegmentReader::open_with_arc_footer_lazy(dir.clone(), false, None, None, false, false)
            .unwrap();
    let base = ALLOC.allocated();
    reader.ensure_doc_store_loaded().unwrap();
    let held = ALLOC.allocated().saturating_sub(base);
    let bound = id_bytes + 8 * docs + 4096;
    println!(
        "held {held} B ({:.1} B/doc), bound {bound} B, ids {id_bytes} B",
        held as f64 / docs as f64
    );
    assert!(
        held <= bound,
        "doc index holds {held} B for {docs} docs; ids + 8 B/doc is {bound} B"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
