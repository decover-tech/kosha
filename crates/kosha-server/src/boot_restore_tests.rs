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
    state.ensure_writable(&ns).unwrap();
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
    let start = Instant::now();
    let restored = BootRestore {
        data_dir: &fixture.data_dir,
        s3: Some(&fixture.storage),
        reconcile: true,
        concurrency,
        snapshots: crate::deletion_snapshot::Settings::default(),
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

/// Everything the restore decides: the hydrated manifests, the synced
/// set and the re-uploads.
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
            let want = fixture.deleted.get(&rel);
            assert_eq!(
                manifest.tombstones.get(&entry.segment_id),
                want,
                "tombstones of {rel}"
            );
            let key = synced_key(manifest, ns, &entry.segment_id);
            assert_eq!(
                restored.synced.contains(&key),
                rel != fixture.missing,
                "synced state of {rel}"
            );
        }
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

/// A deletion vector that cannot be read still fails the boot, as it did
/// when the restore ran one request at a time.
#[test]
#[should_panic(expected = "cannot restore manifest deletion bitmaps")]
fn an_unreadable_deletion_vector_still_fails_the_boot() {
    let template = template_segment();
    let fixture = fixture(&template, 2, 20, Duration::ZERO, false);
    let (ns, manifest) = &fixture.namespaces[1];
    let (segment, vector) = manifest.deletion_vectors.iter().next().unwrap();
    fs::remove_file(fixture.s3.root.join(vector.path(ns, segment).unwrap())).unwrap();
    restore(&fixture, 16);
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

/// The deletion snapshot (#858) of `fixture`'s namespace `n`, holding
/// every bitmap its manifest names except those of `leave_out`.
fn snapshot_of(
    fixture: &Fixture,
    n: usize,
    leave_out: &[SegmentId],
) -> kosha_core::deletes::DeletionSnapshot {
    let (ns, manifest) = &fixture.namespaces[n];
    let mut snapshot = kosha_core::deletes::DeletionSnapshot::default();
    for (segment, vector) in &manifest.deletion_vectors {
        if leave_out.contains(segment) {
            continue;
        }
        let ids = &fixture.deleted[&manifest.segment_rel_dir(ns, segment)];
        let (encoded, bytes) = DeletionVector::encode(ids).unwrap();
        assert_eq!(encoded.generation, vector.generation);
        snapshot.insert(segment.clone(), vector.generation.clone(), bytes);
    }
    snapshot
}

/// Bitmap objects of namespace `n` the restore GET.
fn bitmap_gets(fixture: &Fixture, n: usize) -> BTreeSet<String> {
    let (ns, manifest) = &fixture.namespaces[n];
    let bitmaps: HashSet<String> = manifest
        .deletion_vectors
        .iter()
        .map(|(segment, vector)| vector.path(ns, segment).unwrap())
        .collect();
    fixture
        .s3
        .gets
        .lock()
        .unwrap()
        .iter()
        .filter(|key| bitmaps.contains(key.as_str()))
        .cloned()
        .collect()
}

/// #858: a namespace whose deletion snapshot holds every bitmap its
/// manifest names restores with one GET for its deletes and none per
/// segment; one with a stale snapshot reads only the bitmaps it lacks;
/// one with none reads every bitmap. The tombstones are the same either
/// way, and the namespaces whose snapshot is missing or stale are handed
/// to the writer to rewrite.
#[test]
fn a_covering_deletion_snapshot_replaces_per_segment_reads() {
    let template = template_segment();
    // 200 segments, a vector on every tenth: 20 per namespace, above the
    // default `KOSHA_DELETION_SNAPSHOT_MIN_VECTORS`.
    let fixture = fixture(&template, 3, 200, Duration::ZERO, false);
    let snapshot_key = |n: usize| kosha_core::deletes::snapshot_path(&fixture.namespaces[n].0);
    put_object(
        &fixture.s3.root,
        &snapshot_key(0),
        &snapshot_of(&fixture, 0, &[]).encode(),
    );
    let (ns1, stale_manifest) = &fixture.namespaces[1];
    let newer: Vec<SegmentId> = stale_manifest
        .deletion_vectors
        .keys()
        .take(2)
        .cloned()
        .collect();
    put_object(
        &fixture.s3.root,
        &snapshot_key(1),
        &snapshot_of(&fixture, 1, &newer).encode(),
    );

    let (restored, _) = restore(&fixture, 8);
    check(&fixture, &restored);

    assert!(
        bitmap_gets(&fixture, 0).is_empty(),
        "covered bitmaps read on their own: {:?}",
        bitmap_gets(&fixture, 0)
    );
    let want: BTreeSet<String> = newer
        .iter()
        .map(|segment| {
            stale_manifest.deletion_vectors[segment]
                .path(ns1, segment)
                .unwrap()
        })
        .collect();
    assert_eq!(
        bitmap_gets(&fixture, 1),
        want,
        "only what the snapshot lacks"
    );
    assert_eq!(
        bitmap_gets(&fixture, 2).len(),
        fixture.namespaces[2].1.deletion_vectors.len(),
        "no snapshot: every bitmap"
    );
    let gets = fixture.s3.gets.lock().unwrap().clone();
    for n in 0..3 {
        assert_eq!(
            gets.iter().filter(|key| **key == snapshot_key(n)).count(),
            1,
            "one snapshot GET for namespace {n}"
        );
    }
    assert_eq!(
        restored.stale_snapshots,
        vec![
            fixture.namespaces[1].0.clone(),
            fixture.namespaces[2].0.clone()
        ]
    );
}

/// A corrupt snapshot costs the per-segment reads, never a delete.
#[test]
fn a_corrupt_deletion_snapshot_falls_back_to_each_bitmap() {
    let template = template_segment();
    let fixture = fixture(&template, 1, 200, Duration::ZERO, false);
    let mut bytes = snapshot_of(&fixture, 0, &[]).encode();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x40;
    put_object(
        &fixture.s3.root,
        &kosha_core::deletes::snapshot_path(&fixture.namespaces[0].0),
        &bytes,
    );
    let (restored, _) = restore(&fixture, 8);
    check(&fixture, &restored);
    assert_eq!(
        bitmap_gets(&fixture, 0).len(),
        fixture.namespaces[0].1.deletion_vectors.len()
    );
    assert_eq!(
        restored.stale_snapshots,
        vec![fixture.namespaces[0].0.clone()]
    );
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
