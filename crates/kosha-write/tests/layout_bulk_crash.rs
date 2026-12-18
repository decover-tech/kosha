//! G2/G3 phase F (`KOSHA_LAYOUT_COMPACTION=bulk`): a bulk sort that fails
//! after writing its outputs and before its publish (a crash or I/O error)
//! leaves the manifest, and so every answer, exactly as it was, removes its
//! outputs, and the next pass plans the same job again (idempotent). The
//! layout never changes a query's answer: before, during and after the
//! bulk, and against the same data compacted by main's selector.

use std::collections::HashMap;

use kosha_core::{Document, DocumentId, Field, Manifest, NamespaceId, SearchQuery, SegmentId};
use kosha_query::Searcher;
use kosha_write::layout_bulk::{BulkKind, BulkTrigger};
use kosha_write::layout_compaction::LayoutPolicy;
use kosha_write::{plan_merge_group, CompactOptions, CompactionPolicy, Indexer, MergePlan};

fn doc(i: u64, version: u64) -> Document {
    Document {
        id: DocumentId(format!("d{i:06}")),
        fields: vec![
            Field::text("body", if i.is_multiple_of(3) { "alpha" } else { "beta" }),
            Field::keyword("cust", format!("custodian-{:04}", (i * 7919) % 300)),
            Field::integer("seq", i as i64),
            Field::integer("ver", version as i64),
        ],
    }
}

fn answers(dir: &std::path::Path, ns: &NamespaceId, m: &Manifest) -> Vec<String> {
    let mut out = Vec::new();
    for c in (0..300).step_by(37) {
        for filter in [
            serde_json::json!({"term": {"cust": format!("custodian-{c:04}")}}),
            serde_json::json!({"range": {"seq": {"gte": (c * 3).to_string(), "lt": (c * 3 + 90).to_string()}}}),
            serde_json::json!({"term": {"ver": "2"}}),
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
        let q: SearchQuery = serde_json::from_value(serde_json::json!({
            "query_text": "alpha", "max_results": 50, "exact_total_hits": true,
            "filter": {"term": {"cust": format!("custodian-{c:04}")}}}))
        .unwrap();
        let r = Searcher::new(dir.to_path_buf())
            .search(ns, m, &q, Some(&m.tombstones))
            .unwrap();
        let mut ids: Vec<&str> = r.results.iter().map(|d| d.doc_id.0.as_str()).collect();
        ids.sort();
        out.push(format!("bm25 {} {ids:?}", r.total_hits));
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

fn ids(m: &Manifest) -> Vec<String> {
    let mut v: Vec<String> = m.segments.iter().map(|e| e.segment_id.0.clone()).collect();
    v.sort();
    v
}

fn plan(m: &Manifest, policy: &CompactionPolicy) -> Option<MergePlan> {
    let sizes: HashMap<SegmentId, u64> = m
        .segments
        .iter()
        .filter_map(|e| Some((e.segment_id.clone(), e.size_bytes?)))
        .collect();
    plan_merge_group(m, &CompactOptions::tiered(policy.clone()), |id| {
        sizes.get(id).copied()
    })
}

fn compact_all(idx: &Indexer, ns: &NamespaceId, policy: &CompactionPolicy) -> usize {
    let mut jobs = 0;
    for _ in 0..200 {
        let r = idx
            .compact_namespace_with_options(ns, CompactOptions::tiered(policy.clone()))
            .unwrap();
        if !r.merged {
            break;
        }
        jobs += 1;
    }
    jobs
}

/// Index `flushes` flushes of 50 documents each (every flush spans the
/// whole `cust` key range), then upsert every 10th document once more.
fn load(idx: &Indexer, ns: &NamespaceId, from: u64, flushes: u64) {
    for f in from..from + flushes {
        idx.index_documents(
            ns.clone(),
            (f * 50..f * 50 + 50).map(|i| doc(i, 1)).collect(),
        )
        .unwrap();
        idx.flush_namespace(ns).unwrap();
    }
    idx.index_documents(
        ns.clone(),
        (from * 50..(from + flushes) * 50)
            .step_by(10)
            .map(|i| doc(i, 2))
            .collect(),
    )
    .unwrap();
    idx.flush_namespace(ns).unwrap();
}

#[test]
fn bulk_sort_is_idempotent_across_a_crash_and_keeps_answers() {
    std::env::set_var("KOSHA_FILTERS_WRITE_VERSION", "3");
    let root = std::env::temp_dir().join(format!("kosha-layout-bulk-crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (dir, main_dir) = (root.join("bulk"), root.join("main"));
    let ns = NamespaceId("bk".into());
    let schema = kosha_core::NamespaceSchema {
        layout: Some(kosha_core::LayoutConfig {
            key: vec!["cust".into()],
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut policy = CompactionPolicy {
        max_mergeable_docs: 0,
        max_segments_per_merge: 32,
        min_mergeable_segments: 2,
        trigger_mergeable_segments: 8,
        max_merged_segment_bytes: 0,
        tombstone_ratio_bp: None,
        layout: LayoutPolicy::bulk_on(),
    };
    let idx = Indexer::new(dir.clone())
        .with_wal(false)
        .with_compaction_policy(policy.clone());
    idx.set_initial_schema(&ns, schema.clone()).unwrap();
    // The same data through main's selector (switch off), for the answers.
    let main_policy = CompactionPolicy {
        layout: LayoutPolicy::off(),
        ..policy.clone()
    };
    let main = Indexer::new(main_dir.clone())
        .with_wal(false)
        .with_compaction_policy(main_policy.clone());
    main.set_initial_schema(&ns, schema).unwrap();
    load(&idx, &ns, 0, 12);
    load(&main, &ns, 0, 12);

    let before = idx.manifest(&ns).unwrap();
    assert!(
        before
            .segments
            .iter()
            .all(|e| e.level.as_ref().is_some_and(|t| t.level == 0)),
        "every flush is a sorted level-0 run"
    );
    let want = answers(&dir, &ns, &before);
    // Main's selector, compacted to the end: the same answers.
    let flush_bytes = before.segments[0].size_bytes.unwrap();
    let main_policy = CompactionPolicy {
        max_merged_segment_bytes: flush_bytes * 3,
        ..main_policy
    };
    compact_all(&main, &ns, &main_policy);
    assert_eq!(answers(&main_dir, &ns, &main.manifest(&ns).unwrap()), want);

    // Segment cap: three flushes, so the data is several caps (not a small
    // namespace) and the bulk cuts several outputs. Nothing is cold yet and
    // θ (default 50 GB) is far off: no plan (13 runs < the tier fan-in).
    policy.max_merged_segment_bytes = flush_bytes * 3;
    assert!(plan(&before, &policy).is_none());
    assert_eq!(compact_all(&idx, &ns, &policy), 0);

    // Cold: one bulk of every run into generation 1.
    policy.layout.bulk.cold_before_version = Some(before.version + 1);
    let planned = plan(&before, &policy).unwrap();
    let job = planned.layout.as_ref().unwrap().bulk.clone().unwrap();
    assert_eq!((job.kind, job.trigger), (BulkKind::Bulk, BulkTrigger::Cold));
    assert_eq!(planned.inputs.len(), before.segments.len());

    // The job fails before its publish.
    let scenario = fail::FailScenario::setup();
    fail::cfg("compaction.clustered.before_publish", "1*return").unwrap();
    let err = idx
        .compact_namespace_with_options(&ns, CompactOptions::tiered(policy.clone()))
        .unwrap_err();
    scenario.teardown();
    assert!(err.to_string().contains("before_publish"), "{err}");
    let after_crash = idx.manifest(&ns).unwrap();
    assert_eq!(
        ids(&after_crash),
        ids(&before),
        "a failed job published nothing"
    );
    assert!(compact_dirs(&dir, &ns).is_empty(), "outputs left behind");
    assert_eq!(answers(&dir, &ns, &after_crash), want);
    // Idempotent: the same job is planned again.
    let again = plan(&after_crash, &policy).unwrap();
    assert_eq!(again.input_ids(), planned.input_ids());

    // It publishes: one sorted generation, answers unchanged.
    assert_eq!(compact_all(&idx, &ns, &policy), 1);
    let done = idx.manifest(&ns).unwrap();
    let mut tags: Vec<_> = done
        .segments
        .iter()
        .map(|e| e.level.clone().expect("placed"))
        .collect();
    assert!(tags.iter().all(|t| t.level == 1), "{tags:?}");
    assert!(tags.len() >= 2, "cut at the segment cap: {}", tags.len());
    tags.sort_by(|a, b| a.lo.cmp(&b.lo));
    for w in tags.windows(2) {
        assert!(w[0].hi < w[1].lo, "a generation does not overlap itself");
    }
    assert_eq!(answers(&dir, &ns, &done), want);

    // More data lands (a new key range of runs over the whole key space):
    // hot, it waits; cold, it becomes generation 2. Answers still match
    // main's on the same data.
    policy.layout.bulk.cold_before_version = None;
    load(&idx, &ns, 12, 6);
    load(&main, &ns, 12, 6);
    compact_all(&main, &ns, &main_policy);
    let hot = idx.manifest(&ns).unwrap();
    let want = answers(&main_dir, &ns, &main.manifest(&ns).unwrap());
    assert_eq!(answers(&dir, &ns, &hot), want);
    assert_eq!(
        compact_all(&idx, &ns, &policy),
        0,
        "nothing cold, nothing large"
    );
    policy.layout.bulk.cold_before_version = Some(hot.version + 1);
    assert_eq!(compact_all(&idx, &ns, &policy), 1);
    let done = idx.manifest(&ns).unwrap();
    let levels: std::collections::BTreeSet<u8> = done
        .segments
        .iter()
        .map(|e| e.level.as_ref().unwrap().level)
        .collect();
    assert_eq!(levels.into_iter().collect::<Vec<_>>(), [1, 2]);
    assert_eq!(answers(&dir, &ns, &done), want);
    let _ = std::fs::remove_dir_all(&root);
}

fn kind(p: &MergePlan) -> BulkKind {
    p.layout.as_ref().unwrap().bulk.as_ref().unwrap().kind
}

/// A segment's `[lo, hi]` sort key range.
type KeyRange = (Vec<u8>, Vec<u8>);

/// Levels >= 1: no level overlaps itself; returns the deepest key's depth
/// (generations a point lookup there opens).
fn levels_disjoint_and_depth(m: &Manifest) -> usize {
    let mut by: std::collections::BTreeMap<u8, Vec<KeyRange>> = Default::default();
    for e in &m.segments {
        let t = e.level.as_ref().expect("placed");
        if t.level >= 1 {
            by.entry(t.level)
                .or_default()
                .push((t.lo.clone(), t.hi.clone()));
        }
    }
    for (l, v) in by.iter_mut() {
        v.sort();
        for w in v.windows(2) {
            assert!(w[0].1 < w[1].0, "level {l} overlaps itself");
        }
    }
    by.values()
        .flatten()
        .map(|(k, _)| {
            by.values()
                .filter(|v| v.iter().any(|(lo, hi)| lo <= k && k <= hi))
                .count()
        })
        .max()
        .unwrap_or(0)
}

/// G2/G3 phase H: a runs-merge over the job bound runs as several units,
/// each a whole-segment job published in its own CAS. Five generations
/// over the whole key range (depth 5), job bound 16 flushes, so the 4
/// smallest (~28 flushes) need several units. Deletes land between units;
/// the second unit fails before its publish (crash between units): the
/// manifest is the one the first unit published, answers are unchanged,
/// the same unit is planned again. At the end every key's depth is <= 4,
/// no level overlaps itself, and answers equal main's on the same data.
#[test]
fn runs_merge_units_survive_a_crash_between_units_and_keep_answers() {
    std::env::set_var("KOSHA_FILTERS_WRITE_VERSION", "3");
    let root =
        std::env::temp_dir().join(format!("kosha-layout-units-crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (dir, main_dir) = (root.join("bulk"), root.join("main"));
    let ns = NamespaceId("bu".into());
    let schema = kosha_core::NamespaceSchema {
        layout: Some(kosha_core::LayoutConfig {
            key: vec!["cust".into()],
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut policy = CompactionPolicy {
        max_mergeable_docs: 0,
        max_segments_per_merge: 32,
        min_mergeable_segments: 2,
        trigger_mergeable_segments: 8,
        max_merged_segment_bytes: 0,
        tombstone_ratio_bp: None,
        layout: LayoutPolicy::bulk_on(),
    };
    let idx = Indexer::new(dir.clone())
        .with_wal(false)
        .with_compaction_policy(policy.clone());
    idx.set_initial_schema(&ns, schema.clone()).unwrap();
    let mut main_policy = CompactionPolicy {
        layout: LayoutPolicy::off(),
        ..policy.clone()
    };
    let main = Indexer::new(main_dir.clone())
        .with_wal(false)
        .with_compaction_policy(main_policy.clone());
    main.set_initial_schema(&ns, schema).unwrap();

    let once = |policy: &CompactionPolicy| {
        idx.compact_namespace_with_options(&ns, CompactOptions::tiered(policy.clone()))
            .unwrap()
            .merged
    };
    // Five rounds of 6 flushes + 1 upsert flush, each sorted cold into
    // its own generation (every round spans the whole key range).
    for round in 0..5u64 {
        load(&idx, &ns, round * 6, 6);
        load(&main, &ns, round * 6, 6);
        if round == 0 {
            let flush_bytes = idx.manifest(&ns).unwrap().segments[0].size_bytes.unwrap();
            policy.max_merged_segment_bytes = flush_bytes * 3;
            policy.layout.scratch_bytes = Some(flush_bytes * 2 * 16);
            main_policy.max_merged_segment_bytes = flush_bytes * 3;
        }
        let m = idx.manifest(&ns).unwrap();
        policy.layout.bulk.cold_before_version = Some(m.version + 1);
        while let Some(p) = plan(&idx.manifest(&ns).unwrap(), &policy) {
            if kind(&p) == BulkKind::RunsMerge {
                break;
            }
            assert!(once(&policy));
        }
    }
    compact_all(&main, &ns, &main_policy);
    let mut want = answers(&main_dir, &ns, &main.manifest(&ns).unwrap());
    let before = idx.manifest(&ns).unwrap();
    assert_eq!(levels_disjoint_and_depth(&before), 5, "five generations");
    assert_eq!(answers(&dir, &ns, &before), want);

    // Unit 1: a bounded part of the runs-merge.
    let p1 = plan(&before, &policy).unwrap();
    assert_eq!(kind(&p1), BulkKind::RunsMerge);
    let gen_segments = before
        .segments
        .iter()
        .filter(|e| e.level.as_ref().unwrap().level >= 2)
        .count();
    assert!(p1.inputs.len() < gen_segments, "a unit, not whole levels");
    let bound = policy.layout.scratch_bytes.unwrap() / 2;
    let bytes: u64 = p1.inputs.iter().map(|e| e.size_bytes.unwrap()).sum();
    assert!(bytes <= bound, "unit {bytes} > {bound}");
    assert!(once(&policy));
    let after1 = idx.manifest(&ns).unwrap();
    levels_disjoint_and_depth(&after1);
    assert_eq!(answers(&dir, &ns, &after1), want);

    // Deletes between units (some in unit 1's outputs, some not yet merged).
    let gone: Vec<DocumentId> = (0..1500)
        .step_by(13)
        .map(|i| DocumentId(format!("d{i:06}")))
        .collect();
    idx.delete_by_ids_measured(&ns, &gone, Vec::new()).unwrap();
    main.delete_by_ids_measured(&ns, &gone, Vec::new()).unwrap();
    want = answers(&main_dir, &ns, &main.manifest(&ns).unwrap());
    let deleted = idx.manifest(&ns).unwrap();
    assert_eq!(answers(&dir, &ns, &deleted), want);

    // Unit 2 fails before its publish.
    let p2 = plan(&deleted, &policy).unwrap();
    assert_eq!(kind(&p2), BulkKind::RunsMerge);
    let mut dirs_before = compact_dirs(&dir, &ns);
    dirs_before.sort();
    let scenario = fail::FailScenario::setup();
    fail::cfg("compaction.clustered.before_publish", "1*return").unwrap();
    let err = idx
        .compact_namespace_with_options(&ns, CompactOptions::tiered(policy.clone()))
        .unwrap_err();
    scenario.teardown();
    assert!(err.to_string().contains("before_publish"), "{err}");
    let crashed = idx.manifest(&ns).unwrap();
    assert_eq!(ids(&crashed), ids(&deleted), "unit 2 published nothing");
    let mut dirs_after = compact_dirs(&dir, &ns);
    dirs_after.sort();
    assert_eq!(dirs_after, dirs_before, "unit 2's outputs left behind");
    assert_eq!(answers(&dir, &ns, &crashed), want);
    assert_eq!(
        plan(&crashed, &policy).unwrap().input_ids(),
        p2.input_ids(),
        "the same unit is planned again"
    );

    // The rest of the units.
    let mut units = 1;
    while let Some(p) = plan(&idx.manifest(&ns).unwrap(), &policy) {
        let k = kind(&p);
        let bytes: u64 = p.inputs.iter().map(|e| e.size_bytes.unwrap()).sum();
        assert!(bytes <= bound || k == BulkKind::Purge, "{k:?} {bytes}");
        assert!(once(&policy));
        if k == BulkKind::RunsMerge {
            units += 1;
        }
        levels_disjoint_and_depth(&idx.manifest(&ns).unwrap());
        assert!(units < 50);
    }
    assert!(units >= 2, "units {units}");
    let done = idx.manifest(&ns).unwrap();
    assert!(levels_disjoint_and_depth(&done) <= 4);
    assert_eq!(answers(&dir, &ns, &done), want);
    let _ = std::fs::remove_dir_all(&root);
}
