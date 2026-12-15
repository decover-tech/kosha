//! G3 phase A: every writer path records a declared clustering key's
//! per-segment bounds in the manifest entry it publishes
//! (`ManifestEntry::key_bounds`), and none records anything without a
//! declared `layout`.
//!
//! Key bounds come from the footer's columnar filter stats, so this binary
//! writes columnar (v3) filters. `filters_write_version` is read once per
//! process, which is why these tests live in their own test binary.

use std::collections::HashSet;
use std::path::PathBuf;

use kosha_core::{
    Document, DocumentId, Field, FilterClause, FilterStatValue, KeyColumnBounds, LayoutConfig,
    Manifest, ManifestEntry, NamespaceId, NamespaceSchema, TimePartitionConfig,
};
use kosha_write::{CompactOptions, Indexer};

fn columnar() {
    std::env::set_var("KOSHA_FILTERS_WRITE_VERSION", "3");
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "kosha-layout-key-bounds-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn doc(id: &str, matter: &str, n: i64) -> Document {
    Document {
        id: DocumentId(id.into()),
        fields: vec![
            Field::text("body", "hello world"),
            Field::keyword("matter", matter),
            Field::integer("n", n),
            Field::keyword("other", "x"),
        ],
    }
}

fn layout_schema(key: &[&str]) -> NamespaceSchema {
    NamespaceSchema {
        layout: Some(LayoutConfig {
            key: key.iter().map(|k| k.to_string()).collect(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn bounds_of<'a>(entry: &'a ManifestEntry, name: &str) -> &'a KeyColumnBounds {
    entry
        .key_bounds
        .as_ref()
        .unwrap_or_else(|| panic!("{} has no key bounds", entry.segment_id.0))
        .iter()
        .find(|b| b.name == name)
        .unwrap_or_else(|| panic!("{} has no bounds for {name}", entry.segment_id.0))
}

fn string_bounds(entry: &ManifestEntry, name: &str) -> (String, String) {
    let b = bounds_of(entry, name);
    match (&b.stats.min, &b.stats.max) {
        (Some(FilterStatValue::String(lo)), Some(FilterStatValue::String(hi))) => {
            (lo.clone(), hi.clone())
        }
        other => panic!("{name}: {other:?}"),
    }
}

/// The entry the last write published (the newest segment id).
fn newest(manifest: &Manifest, before: &HashSet<String>) -> ManifestEntry {
    let fresh: Vec<&ManifestEntry> = manifest
        .segments
        .iter()
        .filter(|e| !before.contains(&e.segment_id.0))
        .collect();
    assert_eq!(fresh.len(), 1, "expected exactly one new segment");
    fresh[0].clone()
}

fn ids(manifest: &Manifest) -> HashSet<String> {
    manifest
        .segments
        .iter()
        .map(|e| e.segment_id.0.clone())
        .collect()
}

#[test]
fn every_writer_path_records_declared_key_bounds() {
    columnar();
    let dir = temp_dir("paths");
    let ns = NamespaceId("kb".into());
    let idx = Indexer::new(dir.clone()).with_wal(false);
    // Declared as `matter.keyword`: the same key as `matter`.
    idx.set_initial_schema(&ns, layout_schema(&["matter.keyword", "n"]))
        .unwrap();

    // 1. Buffered write + flush (flush pass).
    let before = ids(&idx.manifest(&ns).unwrap());
    idx.index_documents(ns.clone(), vec![doc("a1", "m03", 30), doc("a2", "m05", 50)])
        .unwrap();
    idx.flush_namespace(&ns).unwrap();
    let m = idx.manifest(&ns).unwrap();
    let e = newest(&m, &before);
    assert_eq!(string_bounds(&e, "matter"), ("m03".into(), "m05".into()));
    let n = bounds_of(&e, "n");
    assert_eq!(n.stats.min, Some(FilterStatValue::Integer(30)));
    assert_eq!(n.stats.max, Some(FilterStatValue::Integer(50)));
    assert!(e
        .key_bounds
        .as_ref()
        .unwrap()
        .iter()
        .all(|b| b.name != "other" && b.name != "body"));

    // 2. Delete-by-query flushes the buffer first (flush_namespace_in) and
    //    prunes on the key bounds without opening the other segments.
    let before = ids(&m);
    idx.index_documents(ns.clone(), vec![doc("b1", "m10", 100)])
        .unwrap();
    let filter: FilterClause =
        serde_json::from_value(serde_json::json!({"term": {"matter": "m10"}})).unwrap();
    let m = idx.manifest(&ns).unwrap();
    let outcome = idx.delete_by_query_measured(&ns, &m, &filter).unwrap();
    assert_eq!(outcome.documents, 1);
    let m = idx.manifest(&ns).unwrap();
    let e = newest(&m, &before);
    assert_eq!(string_bounds(&e, "matter"), ("m10".into(), "m10".into()));
    assert_eq!(
        outcome.segments_pruned, 1,
        "the m03..m05 segment is ruled out"
    );

    // 3. replace_documents (upsert path).
    let before = ids(&m);
    idx.replace_documents(ns.clone(), vec![doc("c1", "m20", 200)])
        .unwrap();
    let m = idx.manifest(&ns).unwrap();
    let e = newest(&m, &before);
    assert_eq!(string_bounds(&e, "matter"), ("m20".into(), "m20".into()));

    // 4. replace_documents_with_options.
    let before = ids(&m);
    idx.replace_documents_with_options(ns.clone(), vec![(doc("d1", "m30", 300), vec![])], false)
        .unwrap();
    let m = idx.manifest(&ns).unwrap();
    let e = newest(&m, &before);
    assert_eq!(string_bounds(&e, "matter"), ("m30".into(), "m30".into()));

    // 5. Compaction: the merged output spans its inputs.
    idx.compact_namespace_with_options(&ns, CompactOptions::full())
        .unwrap();
    let m = idx.manifest(&ns).unwrap();
    assert_eq!(m.segments.len(), 1, "{:?}", ids(&m));
    assert_eq!(
        string_bounds(&m.segments[0], "matter"),
        ("m03".into(), "m30".into())
    );
    let n = bounds_of(&m.segments[0], "n");
    assert_eq!(n.stats.min, Some(FilterStatValue::Integer(30)));
    assert_eq!(n.stats.max, Some(FilterStatValue::Integer(300)));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Without a `layout` (plain and `time_partition` namespaces alike) no
/// entry carries key bounds and the persisted manifest has no `ck`.
#[test]
fn without_a_layout_nothing_is_recorded() {
    columnar();
    let dir = temp_dir("none");
    let idx = Indexer::new(dir.clone()).with_wal(false);
    let tp = NamespaceSchema {
        time_partition: Some(TimePartitionConfig {
            field: None,
            window_secs: 3600,
            sort_within_segment: true,
            split_late_events: true,
            max_windows_per_flush: 8,
        }),
        ..Default::default()
    };
    for (name, schema) in [("plain", None), ("tp", Some(tp))] {
        let ns = NamespaceId(name.into());
        if let Some(schema) = schema {
            idx.set_initial_schema(&ns, schema).unwrap();
        }
        for i in 0..3 {
            let mut d = doc(&format!("{name}{i}"), "m1", i);
            d.fields.push(Field::date_val(
                "@timestamp",
                format!("2026-01-0{}T00:00:00Z", i + 1),
            ));
            idx.index_documents(ns.clone(), vec![d]).unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        idx.compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        idx.replace_documents(ns.clone(), vec![doc("r", "m2", 9)])
            .unwrap();
        let m = idx.manifest(&ns).unwrap();
        assert!(m.segments.iter().all(|e| e.key_bounds.is_none()), "{name}");
        let json = serde_json::to_string(&m).unwrap();
        assert!(!json.contains("\"ck\""), "{name}: {json}");
        assert!(!json.contains("\"layout\""), "{name}: {json}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Declaring a layout on a namespace that already has segments leaves the
/// old entries without bounds (they stay searchable and are never pruned
/// on the key); new segments get bounds.
#[test]
fn a_layout_declared_later_applies_to_new_segments_only() {
    columnar();
    let dir = temp_dir("later");
    let ns = NamespaceId("later".into());
    let idx = Indexer::new(dir.clone()).with_wal(false);
    idx.index_documents(ns.clone(), vec![doc("o1", "m1", 1)])
        .unwrap();
    idx.flush_namespace(&ns).unwrap();
    idx.set_schema(&ns, layout_schema(&["matter"])).unwrap();
    idx.index_documents(ns.clone(), vec![doc("n1", "m2", 2)])
        .unwrap();
    idx.flush_namespace(&ns).unwrap();
    let m = idx.manifest(&ns).unwrap();
    let with: Vec<bool> = m.segments.iter().map(|e| e.key_bounds.is_some()).collect();
    assert_eq!(with, [false, true]);
    // The old segment is kept by a key filter it cannot be judged on; the
    // new one is ruled out.
    let filter: FilterClause =
        serde_json::from_value(serde_json::json!({"term": {"matter": "m1"}})).unwrap();
    let outcome = idx.delete_by_query_measured(&ns, &m, &filter).unwrap();
    assert_eq!(outcome.documents, 1);
    assert_eq!(outcome.segments_pruned, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The layout is a system property: Kosha applies a learned key through
/// the same schema path as an override, with provenance; a client schema
/// without `layout` keeps it; an override (pin or `disabled`) wins and the
/// system never replaces it.
#[test]
fn learned_layout_is_applied_by_the_system_and_overrides_win() {
    columnar();
    let dir = temp_dir("learned");
    let ns = NamespaceId("learned".into());
    let idx = Indexer::new(dir.clone()).with_wal(false);
    // No client declaration at all.
    idx.index_documents(ns.clone(), vec![doc("a", "m1", 1)])
        .unwrap();
    idx.flush_namespace(&ns).unwrap();
    assert!(idx
        .apply_learned_layout(&ns, vec!["matter".into()], Some("snap-1".into()))
        .unwrap());
    let layout = idx.manifest(&ns).unwrap().schema.unwrap().layout.unwrap();
    assert!(matches!(
        &layout.source,
        kosha_core::KeySource::Learned { evidence: Some(e), applied_at_ms } if e == "snap-1" && *applied_at_ms > 0
    ));
    idx.index_documents(ns.clone(), vec![doc("b", "m2", 2)])
        .unwrap();
    idx.flush_namespace(&ns).unwrap();
    let m = idx.manifest(&ns).unwrap();
    assert!(m.segments.last().unwrap().key_bounds.is_some());

    // A client schema update without `layout` keeps the learned key.
    let client = NamespaceSchema {
        default_analyzer: vec!["standard".into()],
        ..Default::default()
    };
    idx.set_schema(&ns, client.clone()).unwrap();
    let schema = idx.manifest(&ns).unwrap().schema.unwrap();
    assert_eq!(schema.default_analyzer, ["standard"]);
    assert_eq!(schema.layout_key_columns(), ["matter"]);

    // An operator override: disable. The system cannot re-apply.
    let disabled = NamespaceSchema {
        layout: Some(LayoutConfig {
            disabled: true,
            ..Default::default()
        }),
        ..client.clone()
    };
    idx.set_schema(&ns, disabled).unwrap();
    assert!(!idx
        .apply_learned_layout(&ns, vec!["n".into()], None)
        .unwrap());
    // A client that never sends `layout` (the Decover backend) keeps it.
    idx.set_schema(&ns, client.clone()).unwrap();
    let kept = idx.manifest(&ns).unwrap().schema.unwrap().layout.unwrap();
    assert!(kept.disabled);
    let schema = idx.manifest(&ns).unwrap().schema.unwrap();
    assert!(schema.layout_key_columns().is_empty());
    idx.index_documents(ns.clone(), vec![doc("c", "m3", 3)])
        .unwrap();
    idx.flush_namespace(&ns).unwrap();
    assert!(idx
        .manifest(&ns)
        .unwrap()
        .segments
        .last()
        .unwrap()
        .key_bounds
        .is_none());

    // A pinned key is an override too.
    idx.set_schema(&ns, layout_schema(&["n"])).unwrap();
    assert!(!idx
        .apply_learned_layout(&ns, vec!["matter".into()], None)
        .unwrap());
    assert_eq!(
        idx.manifest(&ns)
            .unwrap()
            .schema
            .unwrap()
            .layout_key_columns(),
        ["n"]
    );
    idx.set_schema(&ns, client.clone()).unwrap();
    let pinned = idx.manifest(&ns).unwrap().schema.unwrap();
    assert_eq!(
        pinned.layout_key_columns(),
        ["n"],
        "no layout sent keeps the pin"
    );
    // A schema that makes the pinned key invalid is refused, not silently
    // stripped of the operator's pin.
    let store_only = |field: &str| -> NamespaceSchema {
        serde_json::from_value(serde_json::json!({
            "honours_indexed": true,
            "fields": {field: {"type": "keyword", "indexed": false}},
        }))
        .unwrap()
    };
    let refused = idx
        .set_schema(&ns, store_only("n"))
        .unwrap_err()
        .to_string();
    assert!(refused.contains("layout override"), "{refused}");
    // A learned key the new schema rules out is dropped instead.
    let ns2 = NamespaceId("learned-3".into());
    idx.index_documents(ns2.clone(), vec![doc("y", "m1", 1)])
        .unwrap();
    assert!(idx
        .apply_learned_layout(&ns2, vec!["matter".into()], None)
        .unwrap());
    idx.set_schema(&ns2, store_only("matter")).unwrap();
    assert!(idx.manifest(&ns2).unwrap().schema.unwrap().layout.is_none());
    // An invalid learned key is refused.
    let other = NamespaceId("learned-2".into());
    idx.index_documents(other.clone(), vec![doc("x", "m1", 1)])
        .unwrap();
    assert!(idx
        .apply_learned_layout(&other, vec!["a.keyword.raw".into()], None)
        .is_err());
    let _ = std::fs::remove_dir_all(&dir);
}
