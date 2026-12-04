//! A write whose WAL record is durable and that then fails says it may
//! have taken effect: a transient object-store failure after the append is
//! `maybe_applied: true`, whatever the failed request itself was (an id
//! index fetch refused with `503 SlowDown` is `false` on its own). The API
//! answers it `details.outcome: "unknown"`, not `"not_applied"`.

use kosha_core::{Document, DocumentId, Field, KoshaError, NamespaceId};
use kosha_write::Indexer;

#[test]
fn a_failure_after_the_wal_append_may_have_applied_the_write() {
    let dir = std::env::temp_dir().join(format!("kosha-after-durable-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let indexer = Indexer::new(dir.clone());
    let ns = NamespaceId("ns".into());
    let doc = |id: &str| Document {
        id: DocumentId(id.into()),
        fields: vec![Field::text("text", "hello")],
    };
    let scenario = fail::FailScenario::setup();
    fail::cfg("write.after_durable", "1*return").unwrap();
    let error = indexer
        .index_documents_deferred(ns.clone(), vec![doc("a")])
        .unwrap_err();
    scenario.teardown();
    assert!(
        matches!(
            error,
            KoshaError::StorageUnavailable {
                maybe_applied: true,
                ..
            }
        ),
        "{error:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
