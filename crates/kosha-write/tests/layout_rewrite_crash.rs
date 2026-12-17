//! G2/G3 phase B: a learned key applied to a populated namespace starts a
//! rewrite of every existing (legacy) segment, in bounded jobs that each
//! publish atomically. A job that fails after writing its outputs and
//! before its publish (a crash or I/O error) leaves the manifest, and so
//! every answer, exactly as it was, removes its outputs, and the next pass
//! re-plans from the manifest. Answers are identical before, during and
//! after the rewrite.

use kosha_core::{Document, DocumentId, Field, Manifest, NamespaceId, SearchQuery};
use kosha_query::Searcher;
use kosha_write::layout_compaction::LayoutPolicy;
use kosha_write::{CompactOptions, CompactionPolicy, Indexer};

fn doc(i: u64) -> Document {
    Document {
        id: DocumentId(format!("d{i:06}")),
        fields: vec![
            Field::text("body", if i.is_multiple_of(3) { "alpha" } else { "beta" }),
            Field::keyword("cust", format!("custodian-{:04}", (i * 7919) % 300)),
            Field::integer("seq", i as i64),
        ],
    }
}

fn answers(dir: &std::path::Path, ns: &NamespaceId, m: &Manifest) -> Vec<String> {
    let mut out = Vec::new();
    for c in (0..300).step_by(37) {
        for filter in [
            serde_json::json!({"term": {"cust": format!("custodian-{c:04}")}}),
            serde_json::json!({"range": {"seq": {"gte": (c * 3).to_string(), "lt": (c * 3 + 90).to_string()}}}),
        ] {
            let q: SearchQuery = serde_json::from_value(serde_json::json!({
                "query_text": "", "max_results": 5000, "exact_total_hits": true,
                "sort": [{"_id": {"order": "asc"}}], "filter": filter}))
            .unwrap();
            let r = Searcher::new(dir.to_path_buf())
                .search(ns, m, &q, Some(&m.tombstones))
                .unwrap();
            let ids: Vec<&str> = r.results.iter().map(|d| d.doc_id.0.as_str()).collect();
            out.push(format!("{} {ids:?}", r.total_hits));
        }
    }
    out
}

fn compact_dirs(dir: &std::path::Path, ns: &NamespaceId) -> Vec<String> {
    std::fs::read_dir(dir.join(&ns.0))
        .map(|rd| {
            rd.flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.contains("-compact-"))
                .collect()
        })
        .unwrap_or_default()
}

#[test]
fn learned_key_rewrite_is_atomic_per_job_and_keeps_answers() {
    std::env::set_var("KOSHA_FILTERS_WRITE_VERSION", "3");
    let dir =
        std::env::temp_dir().join(format!("kosha-layout-rewrite-crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let ns = NamespaceId("rw".into());
    let mut policy = CompactionPolicy {
        max_mergeable_docs: 0,
        max_segments_per_merge: 4,
        min_mergeable_segments: 2,
        trigger_mergeable_segments: 4,
        max_merged_segment_bytes: 0,
        tombstone_ratio_bp: None,
        layout: LayoutPolicy::on(),
    };
    let idx = Indexer::new(dir.clone())
        .with_wal(false)
        .with_compaction_policy(policy.clone());
    for f in 0..12u64 {
        idx.index_documents(ns.clone(), (f * 100..f * 100 + 100).map(doc).collect())
            .unwrap();
        idx.flush_namespace(&ns).unwrap();
    }
    let before = idx.manifest(&ns).unwrap();
    // Segment cap: about two flushes, so the rewrite takes several jobs.
    let flush_bytes = before.segments[0].size_bytes.unwrap();
    policy.max_merged_segment_bytes = flush_bytes * 2;
    let want = answers(&dir, &ns, &before);
    assert!(idx
        .apply_learned_layout(&ns, vec!["cust".into()], Some("test".into()))
        .unwrap());
    let applied = idx.manifest(&ns).unwrap();
    assert_eq!(answers(&dir, &ns, &applied), want);

    // The first rewrite job (budget: four flushes) fails before its publish.
    let mut throttled = policy.clone();
    throttled.layout.rewrite_budget = Some(flush_bytes * 4 + 1);
    let scenario = fail::FailScenario::setup();
    fail::cfg("compaction.clustered.before_publish", "1*return").unwrap();
    let err = idx
        .compact_namespace_with_options(&ns, CompactOptions::tiered(throttled.clone()))
        .unwrap_err();
    scenario.teardown();
    assert!(err.to_string().contains("before_publish"), "{err}");
    let after_crash = idx.manifest(&ns).unwrap();
    let ids = |m: &Manifest| -> Vec<String> {
        let mut v: Vec<String> = m.segments.iter().map(|e| e.segment_id.0.clone()).collect();
        v.sort();
        v
    };
    assert_eq!(
        ids(&after_crash),
        ids(&applied),
        "a failed job published nothing"
    );
    assert!(compact_dirs(&dir, &ns).is_empty(), "outputs left behind");
    assert_eq!(answers(&dir, &ns, &after_crash), want);

    // One throttled job publishes: part rewritten, answers unchanged.
    let r = idx
        .compact_namespace_with_options(&ns, CompactOptions::tiered(throttled))
        .unwrap();
    assert!(r.merged && r.merged_inputs.len() <= 4 && !r.outputs.is_empty());
    let mid = idx.manifest(&ns).unwrap();
    assert!(
        mid.segments.iter().any(|e| e.level.is_none()),
        "still partly legacy"
    );
    assert_eq!(answers(&dir, &ns, &mid), want);

    // Unthrottled to the end: every segment in the new layout.
    for _ in 0..200 {
        let r = idx
            .compact_namespace_with_options(&ns, CompactOptions::tiered(policy.clone()))
            .unwrap();
        if !r.merged {
            break;
        }
    }
    let done = idx.manifest(&ns).unwrap();
    assert!(
        done.segments.iter().all(|e| e.level.is_some()),
        "rewrite unfinished"
    );
    assert_eq!(answers(&dir, &ns, &done), want);
    let _ = std::fs::remove_dir_all(&dir);
}
