//! G2/G3 phase D: `KOSHA_LAYOUT_COMPACTION` is scoped per namespace.
//!
//! With the switch on, a namespace whose schema says `layout.disabled`, and
//! a namespace outside `KOSHA_LAYOUT_COMPACTION_NAMESPACES`, must behave
//! exactly as with the switch off: the same flushes (row order, no arrival
//! field, no level tag), the same `needs_compaction` answers, the same merge
//! choices and the same manifests after every pass. A matching namespace
//! gets arrival-neighbour merges. The learned-key apply is refused outside
//! the scope.

use kosha_core::{
    Document, DocumentId, Field, LayoutConfig, ManifestEntry, NamespaceId, NamespaceSchema,
};
use kosha_write::layout_compaction::{LayoutPolicy, LayoutScope};
use kosha_write::{CompactOptions, CompactionPolicy, Indexer};

fn policy(layout: LayoutPolicy) -> CompactionPolicy {
    CompactionPolicy {
        max_mergeable_docs: 0,
        max_segments_per_merge: 2,
        min_mergeable_segments: 2,
        trigger_mergeable_segments: 2,
        max_merged_segment_bytes: 0,
        tombstone_ratio_bp: None,
        layout,
    }
}

fn scoped_on(scope: &str) -> LayoutPolicy {
    LayoutPolicy {
        scope: LayoutScope::parse(scope),
        ..LayoutPolicy::on()
    }
}

fn docs(flush: usize, n: usize) -> Vec<Document> {
    // Ids descend so a key-sorted flush would reorder them.
    (0..n)
        .map(|i| Document {
            id: DocumentId(format!("f{flush}-{:04}", n - i)),
            fields: vec![
                Field::text("body", "alpha"),
                Field::keyword("cust", format!("c{:03}", (n - i) % 17)),
            ],
        })
        .collect()
}

/// Everything a segment's manifest entry says, minus its id and byte size
/// (ids carry a per-indexer prefix; sizes are not under test).
type Shape = (
    u32,
    Option<[i64; 2]>,
    Option<String>,
    Option<[u64; 2]>,
    Option<String>,
);

fn shape(e: &ManifestEntry) -> Shape {
    (
        e.doc_count,
        e.time_bounds,
        e.key_bounds.as_ref().map(|k| format!("{k:?}")),
        e.arrival,
        e.level.as_ref().map(|l| format!("{l:?}")),
    )
}

/// What one namespace went through: the manifest after the flushes, then
/// for every compaction pass `needs_compaction`, the manifest positions of
/// the merged inputs, and the manifest after it.
#[derive(Debug, PartialEq)]
struct Trace {
    flushed: Vec<Shape>,
    first_rows: Vec<String>,
    passes: Vec<(bool, Vec<usize>, Vec<Shape>)>,
}

fn run(layout: LayoutPolicy, name: &str, schema: Option<NamespaceSchema>) -> Trace {
    let dir = std::env::temp_dir().join(format!(
        "kosha-layout-scope-{}-{name}-{}",
        std::process::id(),
        layout.enabled
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let ns = NamespaceId(name.into());
    let idx = Indexer::new(dir.clone())
        .with_wal(false)
        .with_compaction_policy(policy(layout));
    if let Some(schema) = schema {
        idx.set_initial_schema(&ns, schema).unwrap();
    }
    // Big and small flushes alternate: smallest-first (main) merges the
    // small ones across the big ones; arrival merging joins neighbours.
    for (f, n) in [40, 1, 40, 1, 40, 1].into_iter().enumerate() {
        idx.index_documents(ns.clone(), docs(f, n)).unwrap();
        idx.flush_namespace(&ns).unwrap();
    }
    let m = idx.manifest(&ns).unwrap();
    let flushed = m.segments.iter().map(shape).collect();
    let first_rows = first_segment_rows(&dir, &ns, &m);
    let mut passes = Vec::new();
    for _ in 0..12 {
        let before = idx.manifest(&ns).unwrap();
        let needs = idx.needs_compaction(&ns);
        let r = idx.compact_namespace(&ns).unwrap();
        let positions = r
            .merged_inputs
            .iter()
            .map(|id| {
                before
                    .segments
                    .iter()
                    .position(|e| &e.segment_id == id)
                    .unwrap()
            })
            .collect();
        let after = idx.manifest(&ns).unwrap();
        passes.push((needs, positions, after.segments.iter().map(shape).collect()));
        if !r.merged {
            break;
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    Trace {
        flushed,
        first_rows,
        passes,
    }
}

/// Row order of the first flushed segment (a clustered flush sorts it).
fn first_segment_rows(
    dir: &std::path::Path,
    ns: &NamespaceId,
    m: &kosha_core::Manifest,
) -> Vec<String> {
    let seg = m.segment_dir(dir, ns, &m.segments[0].segment_id);
    let reader = kosha_segment::SegmentReader::open(seg).unwrap();
    (0..reader.doc_count())
        .map(|d| reader.doc_record_full(d).unwrap().unwrap().doc_id.0)
        .collect()
}

fn disabled() -> Option<NamespaceSchema> {
    Some(NamespaceSchema {
        layout: Some(LayoutConfig {
            disabled: true,
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn declared_key() -> Option<NamespaceSchema> {
    Some(NamespaceSchema {
        layout: Some(LayoutConfig {
            key: vec!["cust".into()],
            ..Default::default()
        }),
        ..Default::default()
    })
}

#[test]
fn out_of_scope_and_disabled_namespaces_compact_exactly_like_the_switch_off() {
    let scope = "pilot-,canary-*-b";
    // (namespace, schema, in scope and active)
    let cases = [
        ("app-plain", None, false),
        ("app-declared", declared_key(), false),
        ("pilot-off", disabled(), false),
        ("canary-x-b-off", disabled(), false),
        ("app-off", disabled(), false),
        ("pilot-plain", None, true),
        ("canary-x-b", None, true),
    ];
    for (name, schema, active) in cases {
        let main = run(LayoutPolicy::off(), name, schema.clone());
        let scoped = run(scoped_on(scope), name, schema.clone());
        assert!(
            main.flushed.iter().all(|s| s.3.is_none() && s.4.is_none()),
            "{name}: the switch-off reference wrote layout fields"
        );
        assert!(main.passes[0].0 && main.passes[0].2.len() < 6, "{name}");
        if active {
            assert!(
                scoped.flushed.iter().all(|s| s.3.is_some()),
                "{name}: in scope, flushes carry an arrival interval"
            );
            // Arrival neighbours (positions 0 and 1), not main's smallest
            // two (1 and 3).
            assert_eq!(main.passes[0].1, vec![1, 3], "{name}: main's choice");
            assert_eq!(scoped.passes[0].1, vec![0, 1], "{name}: arrival choice");
        } else {
            assert_eq!(scoped, main, "{name}: differs from the switch off");
        }
    }
    // The everything-scope (unset) still means every namespace.
    let all = run(LayoutPolicy::on(), "app-plain", None);
    assert_eq!(all.passes[0].1, vec![0, 1]);
    // ... except a disabled one.
    assert_eq!(
        run(LayoutPolicy::on(), "app-off", disabled()),
        run(LayoutPolicy::off(), "app-off", disabled())
    );
}

/// The server plans from remote sizes with the namespace-less
/// `plan_merge_group`, under a policy resolved for the namespace.
#[test]
fn a_policy_scoped_to_a_namespace_plans_like_main_outside_the_scope() {
    let dir = std::env::temp_dir().join(format!("kosha-layout-scope-plan-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let on = policy(scoped_on("pilot-"));
    let idx = Indexer::new(dir.clone())
        .with_wal(false)
        .with_compaction_policy(on.clone());
    let off_idx = Indexer::new(dir.join("off"))
        .with_wal(false)
        .with_compaction_policy(policy(LayoutPolicy::off()));
    for (name, schema) in [("app", None), ("pilot-x", disabled()), ("pilot-y", None)] {
        let ns = NamespaceId(name.into());
        for i in [&idx, &off_idx] {
            if let Some(s) = schema.clone() {
                i.set_initial_schema(&ns, s).unwrap();
            }
            for (f, n) in [40, 1, 40, 1].into_iter().enumerate() {
                i.index_documents(ns.clone(), docs(f, n)).unwrap();
                i.flush_namespace(&ns).unwrap();
            }
        }
        let plan = |i: &Indexer, p: &CompactionPolicy| {
            let m = i.manifest(&ns).unwrap();
            let opts = CompactOptions::tiered(p.scoped(name).into_owned());
            let plan = kosha_write::plan_merge_group(&m, &opts, |id| {
                m.segments
                    .iter()
                    .find(|e| &e.segment_id == id)
                    .and_then(|e| e.size_bytes)
            })
            .unwrap();
            let pos: Vec<usize> = plan
                .inputs
                .iter()
                .map(|e| {
                    m.segments
                        .iter()
                        .position(|s| s.segment_id == e.segment_id)
                        .unwrap()
                })
                .collect();
            (
                pos,
                plan.layout.is_some(),
                kosha_write::needs_compaction(&m, &opts.policy),
            )
        };
        let got = plan(&idx, &on);
        let main = plan(&off_idx, &policy(LayoutPolicy::off()));
        if name == "pilot-y" {
            assert_eq!(got.0, vec![0, 1], "{name}: arrival neighbours");
            assert_eq!(main.0, vec![1, 3], "{name}: main's smallest two");
        } else {
            assert_eq!(got, main, "{name}");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_learned_key_is_never_applied_outside_the_scope() {
    let dir = std::env::temp_dir().join(format!("kosha-layout-scope-learn-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let idx = Indexer::new(dir.clone())
        .with_wal(false)
        .with_compaction_policy(policy(scoped_on("pilot-")));
    let (out, inside) = (NamespaceId("app".into()), NamespaceId("pilot-a".into()));
    for ns in [&out, &inside] {
        idx.index_documents(ns.clone(), docs(0, 5)).unwrap();
        idx.flush_namespace(ns).unwrap();
    }
    let before = idx.manifest(&out).unwrap();
    assert!(!idx
        .apply_learned_layout(&out, vec!["cust".into()], None)
        .unwrap());
    let after = idx.manifest(&out).unwrap();
    assert_eq!(after.version, before.version);
    assert!(after.schema.and_then(|s| s.layout).is_none());
    assert!(idx
        .apply_learned_layout(&inside, vec!["cust".into()], None)
        .unwrap());
    let _ = std::fs::remove_dir_all(&dir);
}
