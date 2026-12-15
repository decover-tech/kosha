//! A write that builds its own segment (a materialized upsert, a partial
//! replacement, a delete by id, the replacement size estimate) used to copy
//! the whole namespace state under the state lock first: every buffered
//! document, both tombstone maps and the manifest. Its cost then grew with
//! the write buffer, not with the write. These tests pin that the copy is
//! gone (heap bytes requested per write do not grow with the buffer) and
//! that the outcome of every such write is unchanged (a digest of results,
//! errors, visible fields and manifest generated from the parent commit).
//!
//! Its own test binary: the allocation counter is process-wide, so the
//! tests here hold one lock while they run.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Mutex;

use kosha_core::{Document, DocumentId, Field, NamespaceId, VersionedTombstone};
use kosha_write::Indexer;

#[global_allocator]
static ALLOC: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

static SERIAL: Mutex<()> = Mutex::new(());

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "kosha-write-state-clone-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn id(s: impl Into<String>) -> DocumentId {
    DocumentId(s.into())
}

/// ~1 KiB of text per buffered document.
fn filler(i: usize) -> Document {
    Document {
        id: id(format!("buffered-{i:08}")),
        fields: vec![
            Field::text("body", "x".repeat(1000)),
            Field::keyword("grp", format!("g{}", i % 7)),
        ],
    }
}

fn flushed(i: usize) -> Document {
    Document {
        id: id(format!("flushed-{i:04}")),
        fields: vec![
            Field::text("body", format!("flushed {i}")),
            Field::keyword("grp", "f"),
        ],
    }
}

/// Bytes the heap was asked for (freed ones included) while `f` ran.
fn requested<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = ALLOC.total_allocated();
    let out = f();
    (out, ALLOC.total_allocated() - before)
}

/// Per-write heap bytes for each kind of segment-building write, with
/// `buffered` ~1 KiB documents sitting in the write buffer.
fn per_write_bytes(buffered: usize) -> [usize; 4] {
    let dir = temp_dir(&format!("alloc-{buffered}"));
    let idx = Indexer::new(dir.clone())
        .with_flush_threshold(usize::MAX)
        .with_buffered_upserts(false);
    let ns = NamespaceId("ns".into());
    idx.index_documents(ns.clone(), (0..64).map(flushed).collect())
        .unwrap();
    idx.flush_namespace(&ns).unwrap();
    for start in (0..buffered).step_by(10_000) {
        idx.index_documents(
            ns.clone(),
            (start..(start + 10_000).min(buffered))
                .map(filler)
                .collect(),
        )
        .unwrap();
    }
    // Warm the per-namespace caches (vector dims, known fields) once.
    idx.index_documents(ns.clone(), vec![flushed(63)]).unwrap();

    let (_, upsert) = requested(|| idx.index_documents(ns.clone(), vec![flushed(1)]).unwrap());
    let (_, replace) = requested(|| {
        idx.replace_documents_with_options(
            ns.clone(),
            vec![(
                Document {
                    id: id("flushed-0002"),
                    fields: vec![Field::keyword("grp", "patched")],
                },
                vec![],
            )],
            false,
        )
        .unwrap()
    });
    let (_, estimate) = requested(|| {
        idx.merged_replacement_bytes(
            &ns,
            vec![Document {
                id: id("flushed-0003"),
                fields: vec![Field::keyword("grp", "patched")],
            }],
        )
        .unwrap()
    });
    let (_, delete) = requested(|| {
        idx.delete_by_ids_measured(&ns, &[id("flushed-0004")], vec![])
            .unwrap()
    });
    drop(idx);
    let _ = std::fs::remove_dir_all(dir);
    [upsert, replace, estimate, delete]
}

#[test]
fn per_write_heap_does_not_grow_with_the_write_buffer() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let small = per_write_bytes(1_000);
    let large = per_write_bytes(50_000);
    // 49,000 more buffered documents is ~49 MB more buffer (~1 KiB of text
    // each, plus ids): a copy of the buffer shows up as that much more heap
    // per write. Without one the two runs differ by noise (a few KiB:
    // hash-map growth, path strings), far under 1 MiB.
    let mut copies = Vec::new();
    for (name, (s, l)) in ["upsert", "replace", "estimate", "delete"]
        .iter()
        .zip(small.iter().zip(large.iter()))
    {
        eprintln!("{name}: {s} B with 1K buffered, {l} B with 50K buffered");
        if l.saturating_sub(*s) >= 1 << 20 {
            copies.push(format!("{name}: {l} B with 50K buffered vs {s} B with 1K"));
        }
    }
    assert!(copies.is_empty(), "writes copy the buffer: {copies:?}");
}

/// FNV-1a, so the digest does not depend on std's hasher.
fn fnv(s: &str) -> u64 {
    s.bytes().fold(0xcbf29ce484222325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
    })
}

fn describe(idx: &Indexer, ns: &NamespaceId, ids: &[&str], out: &mut String) {
    let wanted: Vec<DocumentId> = ids.iter().map(|s| id(*s)).collect();
    let found = idx.latest_fields_for(ns, &wanted, None).unwrap();
    let found: BTreeMap<_, _> = found.into_iter().map(|(k, v)| (k.0, v)).collect();
    for (k, fields) in found {
        let fields: Vec<_> = fields
            .iter()
            .map(|f| format!("{}:{:?}={}", f.name, f.field_type, f.value))
            .collect();
        out.push_str(&format!("  {k} -> {fields:?}\n"));
    }
    if let Some(m) = idx.manifest_cloned(ns) {
        let position: BTreeMap<_, _> = m
            .segments
            .iter()
            .enumerate()
            .map(|(i, e)| (e.segment_id.0.clone(), i))
            .collect();
        let counts: Vec<_> = m.segments.iter().map(|e| e.doc_count).collect();
        let tombs = idx.get_tombstones(ns).unwrap_or_default();
        let mut tombs: Vec<(usize, Vec<u32>)> = tombs
            .into_iter()
            .map(|(seg, seqs)| {
                let mut seqs: Vec<u32> = seqs.into_iter().collect();
                seqs.sort_unstable();
                (position.get(&seg.0).copied().unwrap_or(usize::MAX), seqs)
            })
            .collect();
        tombs.sort();
        let vt: Vec<_> = m
            .versioned_tombstones
            .iter()
            .map(|(k, v)| format!("{k}@{}={}", v.field, v.version))
            .collect();
        out.push_str(&format!(
            "  manifest v{} segs {counts:?} tombs {tombs:?} vt {vt:?}\n",
            m.version
        ));
    }
    let token = idx.read_token(ns).map(|t| t.wal_sequence);
    out.push_str(&format!("  wal {token:?}\n"));
}

fn patch(doc_id: &str, fields: Vec<Field>, remove: &[&str]) -> (Document, Vec<String>) {
    (
        Document {
            id: id(doc_id),
            fields,
        },
        remove.iter().map(|s| s.to_string()).collect(),
    )
}

/// One fixed sequence of every segment-building write, over flushed,
/// buffered, tombstoned, repeated and absent ids, recording each outcome.
fn script(buffered_upserts: bool) -> String {
    let dir = temp_dir(&format!("script-{buffered_upserts}"));
    let idx = Indexer::new(dir.clone())
        .with_flush_threshold(usize::MAX)
        .with_buffered_upserts(buffered_upserts)
        .with_default_total_fields_limit(Some(8));
    let ns = NamespaceId("ns".into());
    let all = [
        "a", "b", "c", "d", "e", "v", "buf1", "buf2", "gone", "never",
    ];
    let mut out = String::new();
    let doc = |i: &str, body: &str| Document {
        id: id(i),
        fields: vec![
            Field::text("body", body),
            Field::keyword("grp", "g"),
            Field::integer("version", 1),
        ],
    };
    let step = |name: &str, out: &mut String, r: String| {
        out.push_str(&format!("{name}: {r}\n"));
        describe(&idx, &ns, &all, out);
    };

    let r = idx.index_documents(
        ns.clone(),
        vec![
            doc("a", "a1"),
            doc("b", "b1"),
            doc("c", "c1"),
            doc("d", "d1"),
            doc("gone", "g1"),
            Document {
                id: id("v"),
                fields: vec![Field::vector("emb", vec![0.1, 0.2, 0.3])],
            },
        ],
    );
    step("seed", &mut out, format!("{r:?}"));
    idx.flush_namespace(&ns).unwrap();
    let r = idx.index_documents(ns.clone(), vec![doc("buf1", "x1"), doc("buf2", "x2")]);
    step("buffer", &mut out, format!("{r:?}"));
    // Materialized upsert of a flushed id (or buffered upsert).
    let r = idx.index_documents(ns.clone(), vec![doc("a", "a2"), doc("buf1", "x1b")]);
    step("upsert", &mut out, format!("{r:?}"));
    // Merge upsert over flushed + buffered + absent ids.
    let r = idx.replace_documents(
        ns.clone(),
        vec![
            Document {
                id: id("b"),
                fields: vec![Field::keyword("grp", "merged")],
            },
            Document {
                id: id("buf2"),
                fields: vec![Field::keyword("extra", "e")],
            },
            Document {
                id: id("e"),
                fields: vec![Field::text("body", "e-new")],
            },
        ],
    );
    step("merge-upsert", &mut out, format!("{r:?}"));
    // Partial replacement with if_exists, removals, repeats and absents.
    let r = idx.replace_documents_with_options(
        ns.clone(),
        vec![
            patch("never", vec![Field::keyword("grp", "n")], &[]),
            patch("c", vec![Field::keyword("grp", "c-patched")], &["version"]),
            patch("buf1", vec![], &["grp"]),
            patch("never", vec![Field::keyword("grp", "n2")], &[]),
            patch("c", vec![Field::keyword("tag", "t")], &[]),
            patch("a", vec![Field::keyword("tag", "a-tag")], &[]),
        ],
        true,
    );
    step("replace-if-exists", &mut out, format!("{r:?}"));
    let r = idx.replace_documents_with_options(
        ns.clone(),
        vec![
            patch("never", vec![Field::keyword("grp", "n")], &["body"]),
            patch("d", vec![], &["body"]),
        ],
        false,
    );
    step("replace-upsert", &mut out, format!("{r:?}"));
    // Validation errors are unchanged.
    let r = idx.replace_documents_with_options(
        ns.clone(),
        vec![patch("v", vec![Field::vector("emb", vec![0.1, 0.2])], &[])],
        false,
    );
    step("replace-bad-dims", &mut out, format!("{r:?}"));
    let r = idx.replace_documents_with_options(
        ns.clone(),
        vec![patch(
            "a",
            (0..9)
                .map(|i| Field::keyword(format!("f{i}"), "x"))
                .collect(),
            &[],
        )],
        false,
    );
    step("replace-too-many-fields", &mut out, format!("{r:?}"));
    let r = idx.index_documents(
        ns.clone(),
        vec![Document {
            id: id("a"),
            fields: vec![Field::vector("emb", vec![1.0])],
        }],
    );
    step("upsert-bad-dims", &mut out, format!("{r:?}"));
    // Size estimate.
    let r = idx.merged_replacement_bytes_with_options(
        &ns,
        vec![
            patch("a", vec![Field::keyword("grp", "z")], &["body"]),
            patch("buf2", vec![], &[]),
            patch("never", vec![Field::keyword("grp", "z")], &[]),
        ],
        true,
    );
    step("estimate-if-exists", &mut out, format!("{r:?}"));
    let r = idx.merged_replacement_bytes(
        &ns,
        vec![
            Document {
                id: id("never"),
                fields: vec![Field::keyword("grp", "z")],
            },
            Document {
                id: id("c"),
                fields: vec![],
            },
        ],
    );
    step("estimate", &mut out, format!("{r:?}"));
    // Deletes: flushed, buffered, absent, versioned.
    let r = idx
        .delete_by_ids_measured(&ns, &[id("gone"), id("buf2"), id("nobody")], vec![])
        .map(|o| (o.documents, o.stored_bytes, o.segments_pruned));
    step("delete", &mut out, format!("{r:?}"));
    let r = idx
        .delete_by_ids_measured(
            &ns,
            &[id("d")],
            vec![(
                id("d"),
                VersionedTombstone {
                    field: "version".into(),
                    version: "7".into(),
                    deleted_at_ms: 1,
                },
            )],
        )
        .map(|o| (o.documents, o.stored_bytes, o.segments_pruned));
    step("delete-versioned", &mut out, format!("{r:?}"));
    idx.flush_namespace(&ns).unwrap();
    step("flushed", &mut out, String::new());
    drop(idx);
    let _ = std::fs::remove_dir_all(dir);
    out
}

#[test]
fn segment_building_write_outcomes_are_unchanged() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Digests of `script` on the parent commit (5b4eb938), before the
    // state copy was removed.
    const EXPECTED: [(bool, u64); 2] = [(false, 0xce61f3bf720845db), (true, 0x8c30b2bbe260e811)];
    let mut failed = Vec::new();
    for (buffered, expected) in EXPECTED {
        let got = script(buffered);
        let digest = fnv(&got);
        eprintln!("buffered_upserts={buffered} digest {digest:#x}\n{got}");
        if digest != expected {
            failed.push((buffered, digest));
        }
    }
    assert!(failed.is_empty(), "outcomes changed: {failed:?}");
}
