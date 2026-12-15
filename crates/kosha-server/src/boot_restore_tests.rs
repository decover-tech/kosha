//! Boot restore (#847) against the fake bucket of
//! `doc_store_fallback_tests`, with a per-request delay standing in for an
//! object store's round trip.
//!
//! Each fixture is a set of namespaces whose segments are mostly durable
//! in the bucket (`_COMMIT` plus the files it lists, so a check is a LIST
//! and a GET, as in production), a few complete only on local disk (the
//! reconciliation re-uploads them), one missing everywhere (the re-upload
//! fails) and a deletion vector on every tenth segment.

use super::boot_restore::{BootRestore, Restored};
use super::doc_store_fallback_tests::{temp_dir, FakeS3};
use super::*;
use kosha_core::deletes::DeletionVector;
use kosha_core::{Document, DocumentId, Field, Manifest, ManifestEntry, SegmentId};
use std::collections::{BTreeSet, HashSet};
use std::fs;
use std::sync::atomic::Ordering;

const DOC_COUNT: u32 = 100;

/// A complete segment directory built by a real writer, copied in place of
/// the segments only local disk holds.
fn template_segment() -> PathBuf {
    let dir = temp_dir("boot-restore-template");
    let state = AppState::with_options(
        dir.clone(),
        StateOptions {
            role: Some(role::Role::Standalone),
            ..Default::default()
        },
    );
    let ns = NamespaceId("template".into());
    drop(state.ensure_writable(&ns).unwrap());
    let docs = (0..5)
        .map(|i| Document {
            id: DocumentId(format!("d{i}")),
            fields: vec![Field::text("text", format!("restore template {i}"))],
        })
        .collect();
    state.indexer.index_documents(ns.clone(), docs).unwrap();
    state.indexer.flush_namespace(&ns).unwrap();
    let manifest = state.indexer.manifest_cloned(&ns).unwrap();
    manifest.segment_dir(&dir, &ns, &manifest.segments[0].segment_id)
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            copy_dir(&path, &to.join(entry.file_name()));
        } else {
            fs::copy(&path, to.join(entry.file_name())).unwrap();
        }
    }
}

fn put_object(root: &Path, key: &str, bytes: &[u8]) {
    let path = root.join(key);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

/// A segment durable in the bucket: its files, then a `_COMMIT` listing
/// them.
fn put_durable_segment(root: &Path, rel: &str) {
    let mut files = Vec::new();
    for name in [
        "footer.json",
        "doc_store.bin",
        "inverted.idx",
        "filters.bin",
    ] {
        let bytes = format!("{rel}/{name}").into_bytes();
        put_object(root, &format!("{rel}/{name}"), &bytes);
        files.push(segment_commit::SegmentCommit::entry(name, &bytes));
    }
    put_object(
        root,
        &format!("{rel}/{}", segment_commit::COMMIT_FILE),
        &segment_commit::SegmentCommit::new(files).to_bytes(),
    );
}

struct Fixture {
    s3: FakeS3,
    storage: s3_storage::S3Storage,
    data_dir: PathBuf,
    namespaces: Vec<(NamespaceId, Manifest)>,
    /// Segments only local disk holds: reconciliation re-uploads them.
    local_only: Vec<String>,
    /// The segment held nowhere: its re-upload fails.
    missing: String,
    /// Deleted row ids per segment prefix.
    deleted: HashMap<String, HashSet<u32>>,
}

/// `namespaces` × `segments` segment refs. Deterministic, so two fixtures
/// of one shape hold the same data.
fn fixture(
    template: &Path,
    namespaces: usize,
    segments: usize,
    latency: Duration,
    keep_alive: bool,
) -> Fixture {
    let s3 = FakeS3::start_with(temp_dir("boot-restore-bucket"), keep_alive);
    let data_dir = temp_dir("boot-restore-data");
    let mut out = Vec::new();
    let mut local_only = Vec::new();
    let mut deleted = HashMap::new();
    let mut missing = String::new();
    for n in 0..namespaces {
        let ns = NamespaceId(format!("boot-{n:03}"));
        let mut manifest: Manifest =
            serde_json::from_value(serde_json::json!({"version": 1, "segments": []})).unwrap();
        for j in 0..segments {
            let segment = SegmentId(format!("seg-{j:05}"));
            let rel = manifest.segment_rel_dir(&ns, &segment);
            if n == 0 && j == 3 {
                missing = rel.clone();
            } else if j % 25 == 7 {
                copy_dir(template, &data_dir.join(&rel));
                local_only.push(rel.clone());
            } else {
                put_durable_segment(&s3.root, &rel);
            }
            if j % 10 == 0 {
                let ids: HashSet<u32> = [j as u32 % DOC_COUNT, (n as u32 * 7 + 1) % DOC_COUNT]
                    .into_iter()
                    .collect();
                let (vector, bytes) = DeletionVector::encode(&ids).unwrap();
                put_object(&s3.root, &vector.path(&ns, &segment).unwrap(), &bytes);
                manifest.deletion_vectors.insert(segment.clone(), vector);
                deleted.insert(rel, ids);
            }
            manifest.segments.push(ManifestEntry {
                segment_id: segment,
                doc_count: DOC_COUNT,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
                key_bounds: None,
                arrival: None,
                level: None,
                row_ids: None,
            });
        }
        out.push((ns, manifest));
    }
    let storage = s3.storage(&data_dir);
    *s3.latency.lock().unwrap() = latency;
    Fixture {
        s3,
        storage,
        data_dir,
        namespaces: out,
        local_only,
        missing,
        deleted,
    }
}

fn restore(fixture: &Fixture, concurrency: usize) -> (Restored, Duration) {
    restore_confirmed(fixture, concurrency, None)
}

/// [`restore`] trusting the upload journal's `confirmed` segments (#857).
fn restore_confirmed(
    fixture: &Fixture,
    concurrency: usize,
    confirmed: Option<&HashSet<(NamespaceId, SegmentId)>>,
) -> (Restored, Duration) {
    let start = Instant::now();
    let restored = BootRestore {
        data_dir: &fixture.data_dir,
        s3: Some(&fixture.storage),
        reconcile: true,
        confirmed,
        concurrency,
    }
    .run(fixture.namespaces.clone());
    (restored, start.elapsed())
}

/// A manifest with its tombstones split off: they are sets, which
/// serialize in no fixed order.
fn comparable(manifest: &Manifest) -> (serde_json::Value, HashMap<SegmentId, HashSet<u32>>) {
    let mut without = manifest.clone();
    let tombstones = std::mem::take(&mut without.tombstones);
    (serde_json::to_value(&without).unwrap(), tombstones)
}

/// Segment prefixes whose `_COMMIT` was PUT: the re-uploads.
fn reuploaded(s3: &FakeS3) -> BTreeSet<String> {
    s3.puts
        .lock()
        .unwrap()
        .iter()
        .filter_map(|key| key.strip_suffix(&format!("/{}", segment_commit::COMMIT_FILE)))
        .map(str::to_string)
        .collect()
}

/// Everything the restore decides: the manifests (deletes not loaded,
/// none read, #858), the synced set and the re-uploads.
fn check(fixture: &Fixture, restored: &Restored) {
    assert_eq!(restored.manifests.len(), fixture.namespaces.len());
    let total: usize = fixture
        .namespaces
        .iter()
        .map(|(_, m)| m.segments.len())
        .sum();
    assert_eq!(restored.segments, total);
    for ((ns, manifest), (want_ns, _)) in restored.manifests.iter().zip(&fixture.namespaces) {
        assert_eq!(ns, want_ns, "control-store order kept");
        for entry in &manifest.segments {
            let rel = manifest.segment_rel_dir(ns, &entry.segment_id);
            assert!(
                !manifest.tombstones.contains_key(&entry.segment_id),
                "boot loads no tombstones of {rel}"
            );
            let key = synced_key(manifest, ns, &entry.segment_id);
            assert_eq!(
                restored.synced.contains(&key),
                rel != fixture.missing,
                "synced state of {rel}"
            );
        }
    }
    let gets = fixture.s3.gets.lock().unwrap().clone();
    for rel in fixture.deleted.keys() {
        assert!(
            !gets
                .iter()
                .any(|key| key.starts_with(rel.as_str()) && key.ends_with(".roaring")),
            "boot read a deletion vector of {rel}"
        );
    }
    assert_eq!(restored.reconciled_missing, fixture.local_only.len());
    assert_eq!(
        reuploaded(&fixture.s3),
        fixture.local_only.iter().cloned().collect::<BTreeSet<_>>()
    );
}

/// Sixteen threads restore the same manifests, bitmaps, synced set and
/// re-uploads as one, and with a 10 ms round trip at least four times
/// faster.
#[test]
fn parallel_restore_matches_sequential_and_is_faster() {
    let template = template_segment();
    let latency = Duration::from_millis(10);
    let sequential = fixture(&template, 4, 30, latency, false);
    let parallel = fixture(&template, 4, 30, latency, false);

    let (one, one_took) = restore(&sequential, 1);
    let (many, many_took) = restore(&parallel, 16);
    check(&sequential, &one);
    check(&parallel, &many);

    assert_eq!(one.synced, many.synced);
    assert_eq!(one.reconciled_missing, many.reconciled_missing);
    assert_eq!(reuploaded(&sequential.s3), reuploaded(&parallel.s3));
    for ((ns_a, a), (ns_b, b)) in one.manifests.iter().zip(&many.manifests) {
        assert_eq!(ns_a, ns_b);
        assert_eq!(comparable(a), comparable(b), "{ns_a:?} differs");
    }
    assert_eq!(
        sequential.s3.requests.load(Ordering::SeqCst),
        parallel.s3.requests.load(Ordering::SeqCst),
        "the same requests, only concurrently"
    );
    println!(
        "boot restore of 120 segments at 10 ms: 1 thread {one_took:?}, 16 threads {many_took:?}"
    );
    assert!(
        many_took * 4 < one_took,
        "16 threads took {many_took:?}, 1 thread {one_took:?}"
    );
}

/// A deletion vector that cannot be read no longer fails the boot: boot
/// reads none, and the namespace fails on its first use instead (#858).
#[test]
fn an_unreadable_deletion_vector_does_not_fail_the_boot() {
    let template = template_segment();
    let fixture = fixture(&template, 2, 20, Duration::ZERO, false);
    let (ns, manifest) = &fixture.namespaces[1];
    let (segment, vector) = manifest.deletion_vectors.iter().next().unwrap();
    fs::remove_file(fixture.s3.root.join(vector.path(ns, segment).unwrap())).unwrap();
    let (restored, _) = restore(&fixture, 16);
    assert_eq!(restored.manifests.len(), 2);
}

/// The restore threads share the storage's one client: with an object
/// store that keeps connections open, hundreds of requests reuse a small
/// pool instead of connecting per request. (Locally: 579 requests over 16
/// connections at one thread, where a re-upload's 16 parallel PUTs set the
/// pool size, and over 31 to 50 at sixteen, depending on machine load.)
#[test]
fn restore_reuses_connections() {
    let template = template_segment();
    for concurrency in [1, 16] {
        let fixture = fixture(&template, 2, 100, Duration::from_millis(2), true);
        let (restored, _) = restore(&fixture, concurrency);
        check(&fixture, &restored);
        let requests = fixture.s3.requests.load(Ordering::SeqCst);
        let connections = fixture.s3.connections.load(Ordering::SeqCst);
        println!("concurrency {concurrency}: {requests} requests over {connections} connection(s)");
        assert!(requests > 400, "{requests} requests");
        // A fresh connection per request would make the two equal. Under
        // load hyper may open a connection while an idle one is on its way
        // back to the pool, so the bound is loose.
        assert!(
            connections * 4 < requests,
            "concurrency {concurrency}: {connections} connections for {requests} requests"
        );
    }
}

/// Every segment key of `fixture`, keyed like `synced_segments`, with its
/// segment prefix.
fn keys(fixture: &Fixture) -> Vec<((NamespaceId, SegmentId), String)> {
    fixture
        .namespaces
        .iter()
        .flat_map(|(ns, manifest)| {
            manifest.segments.iter().map(move |entry| {
                (
                    synced_key(manifest, ns, &entry.segment_id),
                    manifest.segment_rel_dir(ns, &entry.segment_id),
                )
            })
        })
        .collect()
}

/// Drop the segments of `fixture` that are not durable in its bucket (the
/// local-only ones and the missing one): every segment left is durable.
fn only_durable(mut fixture: Fixture) -> Fixture {
    let durable = |ns: &NamespaceId, m: &Manifest, id: &SegmentId| {
        let rel = m.segment_rel_dir(ns, id);
        rel != fixture.missing && !fixture.local_only.contains(&rel)
    };
    for (ns, manifest) in &mut fixture.namespaces {
        let snapshot = manifest.clone();
        manifest
            .segments
            .retain(|e| durable(ns, &snapshot, &e.segment_id));
        manifest
            .deletion_vectors
            .retain(|id, _| durable(ns, &snapshot, id));
    }
    fixture
}

/// #857: with the upload journal confirming every segment, boot makes no
/// S3 request at all (deletion vectors load on first use, #858), and every
/// segment is synced.
#[test]
fn a_journal_confirming_every_segment_makes_no_durability_request() {
    let template = template_segment();
    // Three copies of one fixture: a read caches what it fetched locally,
    // so each restore gets its own.
    let fresh = || only_durable(fixture(&template, 3, 40, Duration::ZERO, false));
    let requests = |f: &Fixture| f.s3.requests.load(Ordering::SeqCst);

    let journaled = fresh();
    let all: HashSet<_> = keys(&journaled).into_iter().map(|(key, _)| key).collect();
    let (restored, _) = restore_confirmed(&journaled, 16, Some(&all));
    assert_eq!(requests(&journaled), 0);
    assert_eq!(restored.synced, all);
    assert_eq!(restored.reconciled_missing, 0);
    assert!(journaled.s3.puts.lock().unwrap().is_empty());

    // The full sweep over the same segments makes a LIST and a GET each.
    let swept = fresh();
    let (probed, _) = restore(&swept, 16);
    assert!(requests(&swept) >= 2 * all.len());
    assert_eq!(probed.synced, all);
}

/// #857: segments the journal does not confirm (never seen to become
/// durable: a crash between building a segment and its upload, or a
/// journal record lost) are checked as before, re-uploaded when they are
/// only local, and left unsynced when they are nowhere. The confirmed
/// ones are not checked.
#[test]
fn segments_the_journal_does_not_confirm_are_checked_and_reuploaded() {
    let template = template_segment();
    let fixture = fixture(&template, 3, 40, Duration::ZERO, false);
    let unconfirmed: HashSet<&String> = fixture
        .local_only
        .iter()
        .chain([&fixture.missing])
        .collect();
    let confirmed: HashSet<_> = keys(&fixture)
        .into_iter()
        .filter(|(_, rel)| !unconfirmed.contains(rel))
        .map(|(key, _)| key)
        .collect();
    let (restored, _) = restore_confirmed(&fixture, 16, Some(&confirmed));
    check(&fixture, &restored);
    for key in fixture.s3.gets.lock().unwrap().iter() {
        if let Some(rel) = key.strip_suffix(&format!("/{}", segment_commit::COMMIT_FILE)) {
            assert!(
                unconfirmed.contains(&rel.to_string()),
                "confirmed segment {rel} was probed"
            );
        }
    }
}

/// The issue's numbers: `BOOT_RESTORE_BENCH_SEGMENTS` (default 2,000)
/// segment refs at `BOOT_RESTORE_BENCH_LATENCY_MS` (default 50) per
/// request, sequential against `KOSHA_BOOT_RESTORE_CONCURRENCY`'s default.
/// Minutes long, so ignored:
/// `cargo test -p kosha-server --features s3 boot_restore_bench -- --ignored --nocapture`
#[test]
#[ignore]
fn boot_restore_bench() {
    let env = |name: &str, default: usize| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    };
    let segments = env("BOOT_RESTORE_BENCH_SEGMENTS", 2000);
    let latency = Duration::from_millis(env("BOOT_RESTORE_BENCH_LATENCY_MS", 50) as u64);
    let template = template_segment();
    // One large namespace, like the one that held most of production's
    // segments, plus a few small ones.
    let namespaces = 4;
    let per_namespace = segments / namespaces;
    let mut results = Vec::new();
    for concurrency in [1, 4, boot_restore::DEFAULT_CONCURRENCY, 32] {
        let fixture = fixture(&template, namespaces, per_namespace, latency, false);
        let (restored, took) = restore(&fixture, concurrency);
        check(&fixture, &restored);
        results.push((concurrency, took));
    }
    for (concurrency, took) in &results {
        println!(
            "BENCH boot restore: {} segment refs, {latency:?}/request, concurrency {concurrency}: {:.1}s ({:.1}x)",
            namespaces * per_namespace,
            took.as_secs_f64(),
            results[0].1.as_secs_f64() / took.as_secs_f64()
        );
    }
}
