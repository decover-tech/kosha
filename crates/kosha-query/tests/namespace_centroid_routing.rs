use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use kosha_core::{
    Document, DocumentId, Field, KnnQuery, Manifest, ManifestEntry, NamespaceId, SearchQuery,
    SegmentId, TAIL_SEGMENT_PREFIX,
};
use kosha_query::Searcher;
use kosha_segment::namespace_centroids::{Directory, Snapshot, FILE_NAME};
use kosha_segment::{SegmentReader, SegmentWriter};
use kosha_write::{CompactOptions, Indexer};

fn append(idx: &Indexer, ns: &NamespaceId, range: std::ops::Range<usize>) -> Vec<Document> {
    let docs: Vec<_> = range
        .map(|i| {
            let sign = if i / 20 < 10 { 1.0 } else { -1.0 };
            let offset = (i % 20) as f32 * 0.001 + (i / 20 % 10) as f32 * 0.02;
            Document {
                id: DocumentId(format!("doc-{i:05}")),
                fields: vec![Field::vector("emb", vec![sign, offset, 0.0, 0.0])],
            }
        })
        .collect();
    idx.index_documents(ns.clone(), docs.clone()).unwrap();
    idx.flush_namespace(ns).unwrap();
    docs
}

fn commit(indexer: &Indexer, ns: &NamespaceId) -> Manifest {
    let (_, manifest) = indexer.prepare_publication(ns).unwrap().unwrap();
    indexer.acknowledge_manifest(ns, &manifest).unwrap();
    indexer
        .update_namespace_centroids(
            ns,
            &manifest,
            None,
            Some(&|_| panic!("routing opened metadata outside the locally flushed segment set")),
        )
        .unwrap();
    manifest
}

fn snapshot(root: &Path, ns: &NamespaceId) -> Snapshot {
    serde_json::from_slice(&std::fs::read(root.join(&ns.0).join(FILE_NAME)).unwrap()).unwrap()
}

fn rebuild(root: &Path, ns: &NamespaceId, manifest: &Manifest) -> Directory {
    let mut directory = Directory::default();
    for entry in &manifest.segments {
        directory.insert_segment(
            &entry.segment_id.0,
            SegmentReader::namespace_centroids(&manifest.segment_dir(root, ns, &entry.segment_id))
                .unwrap(),
        );
    }
    directory
}

#[test]
fn flush_and_compaction_maintain_the_same_directory_as_rebuilding() {
    let root = tempfile::tempdir().unwrap();
    let ns = NamespaceId("incremental".into());
    let idx = Indexer::new(root.path().into()).with_wal(false);
    append(&idx, &ns, 0..20);
    let first = commit(&idx, &ns);
    let retained = first.segment_dir(root.path(), &ns, &first.segments[0].segment_id);
    let offsets = retained.join("vector.offsets");
    let hidden = retained.join("hidden-offsets");
    std::fs::rename(&offsets, &hidden).unwrap();
    append(&idx, &ns, 20..40);
    let second = commit(&idx, &ns); // the retained sidecar cannot be read here
    std::fs::rename(&hidden, &offsets).unwrap();
    assert_eq!(
        snapshot(root.path(), &ns).directory,
        rebuild(root.path(), &ns, &second)
    );

    assert!(
        idx.compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap()
            .merged
    );
    let compacted = commit(&idx, &ns);
    let checkpoint = snapshot(root.path(), &ns);
    assert_eq!(checkpoint.version, compacted.version);
    assert_eq!(compacted.segments.len(), 1);
    assert_eq!(checkpoint.directory, rebuild(root.path(), &ns, &compacted));
}

#[test]
fn directory_can_bootstrap_from_metadata_without_writing_segment_files() {
    let root = tempfile::tempdir().unwrap();
    let replica = tempfile::tempdir().unwrap();
    let ns = NamespaceId("cold".into());
    let idx = Indexer::new(root.path().into()).with_wal(false);
    append(&idx, &ns, 0..20);
    let manifest = commit(&idx, &ns);
    let cold = Indexer::new(replica.path().into()).with_wal(false);
    cold.update_namespace_centroids(
        &ns,
        &manifest,
        None,
        Some(&|file| {
            assert!(file.ends_with("/footer.json") || file.ends_with("/vector.offsets"));
            Ok(std::fs::read(root.path().join(file))?)
        }),
    )
    .unwrap();

    assert_eq!(
        snapshot(replica.path(), &ns).directory,
        snapshot(root.path(), &ns).directory
    );
    let segment = &manifest.segments[0].segment_id;
    assert!(!manifest.segment_dir(replica.path(), &ns, segment).exists());
}

fn query(vector: Vec<f32>) -> SearchQuery {
    let mut query: SearchQuery = serde_json::from_value(serde_json::json!({
        "query_text": "",
        "max_results": 10
    }))
    .unwrap();
    query.knn = Some(KnnQuery {
        query_text: None,
        embedding_model: None,
        field: "emb".into(),
        vector,
        k: 10,
        num_candidates: 10,
        filter: None,
        scoring: None,
        vectors: None,
        exact: false,
    });
    query
}

#[test]
fn alternating_namespaces_fetch_each_routing_snapshot_once() {
    let root = tempfile::tempdir().unwrap();
    let idx = Indexer::new(root.path().into()).with_wal(false);
    let a = NamespaceId("routing-a".into());
    let b = NamespaceId("routing-b".into());
    let snapshot_key = |ns: &NamespaceId| format!("{}/{FILE_NAME}", ns.0);
    let take_snapshot = |ns: &NamespaceId| {
        let path = root.path().join(snapshot_key(ns));
        let bytes = std::fs::read(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        bytes
    };
    append(&idx, &a, 0..20);
    append(&idx, &b, 20..40);
    let a_v1 = commit(&idx, &a);
    let b_v1 = commit(&idx, &b);
    let a_key = snapshot_key(&a);
    let b_key = snapshot_key(&b);
    let snapshots = Arc::new(Mutex::new(HashMap::from([
        (a_key.clone(), take_snapshot(&a)),
        (b_key.clone(), take_snapshot(&b)),
    ])));
    let fetches = Arc::new(Mutex::new(HashMap::<String, usize>::new()));
    let routed = Searcher::new(root.path().into())
        .with_knn_namespace_centroids(true)
        .with_namespace_centroid_source({
            let snapshots = Arc::clone(&snapshots);
            let fetches = Arc::clone(&fetches);
            move |key| {
                *fetches.lock().unwrap().entry(key.to_owned()).or_default() += 1;
                snapshots.lock().unwrap().get(key).cloned()
            }
        });
    let q = query(vec![1.0, 0.0713, 0.0, 0.0]);
    let search = |ns: &NamespaceId, manifest: &Manifest| {
        routed.search_with_stats(ns, manifest, &q, None).unwrap()
    };
    for (ns, manifest) in [(&a, &a_v1), (&b, &b_v1), (&a, &a_v1), (&b, &b_v1)] {
        let (result, stats) = search(ns, manifest);
        assert_eq!(result.results.len(), 10);
        assert_eq!(stats.knn_postings_probed, 1);
    }
    assert_eq!(
        *fetches.lock().unwrap(),
        HashMap::from([(a_key.clone(), 1), (b_key.clone(), 1)])
    );

    append(&idx, &a, 40..60);
    let a_v2 = commit(&idx, &a);
    assert_ne!(a_v1.version, a_v2.version);
    snapshots
        .lock()
        .unwrap()
        .insert(a_key.clone(), take_snapshot(&a));
    let (_, stats) = search(&a, &a_v2);
    assert_eq!(stats.knn_postings_probed, 2);
    search(&b, &b_v1);
    assert_eq!(
        *fetches.lock().unwrap(),
        HashMap::from([(a_key.clone(), 2), (b_key.clone(), 1)])
    );

    let churn = 64;
    for i in 3..3 + churn {
        append(&idx, &a, (i * 20)..((i + 1) * 20));
        let current = commit(&idx, &a);
        snapshots
            .lock()
            .unwrap()
            .insert(a_key.clone(), take_snapshot(&a));
        search(&a, &current);
    }
    search(&b, &b_v1);
    assert_eq!(
        *fetches.lock().unwrap(),
        HashMap::from([(a_key, 2 + churn), (b_key, 1)])
    );
}

#[test]
fn strong_tail_searches_keep_the_published_routing_snapshot_cached() {
    let root = tempfile::tempdir().unwrap();
    let idx = Indexer::new(root.path().into()).with_wal(false);
    let ns = NamespaceId("routing-tail".into());
    append(&idx, &ns, 0..20);
    let published = commit(&idx, &ns);
    let key = format!("{}/{FILE_NAME}", ns.0);
    let path = root.path().join(&key);
    let snapshot = std::fs::read(&path).unwrap();
    std::fs::remove_file(path).unwrap();

    let mut strong = published.clone();
    let tail = SegmentId(format!("{TAIL_SEGMENT_PREFIX}test"));
    let mut writer = SegmentWriter::new(tail.clone(), strong.segment_dir(root.path(), &ns, &tail))
        .with_analysis(&published.analysis_config());
    for i in 0..20 {
        writer.add_document(
            DocumentId(format!("tail-doc-{i}")),
            vec![Field::vector("emb", vec![0.0, 0.0, 1.0, 0.0])],
        );
    }
    let footer = Arc::new(writer.finalize(idx.bm25_params().clone()).unwrap());
    strong.segments.push(ManifestEntry {
        segment_id: tail,
        doc_count: footer.doc_count,
        size_bytes: None,
        time_bounds: None,
        inverted_prefix_index: false,
        key_bounds: None,
        arrival: None,
        level: None,
        row_ids: None,
    });
    strong.remember_segment_footer(footer);

    let fetches = Arc::new(Mutex::new(0));
    let routed = Searcher::new(root.path().into())
        .with_knn_namespace_centroids(true)
        .with_namespace_centroid_source({
            let fetches = Arc::clone(&fetches);
            move |requested| {
                assert_eq!(requested, key);
                *fetches.lock().unwrap() += 1;
                Some(snapshot.clone())
            }
        });
    let q = query(vec![0.0, 0.0, 1.0, 0.0]);
    for (manifest, expect_tail) in [
        (&published, false),
        (&strong, true),
        (&published, false),
        (&strong, true),
        (&published, false),
    ] {
        let (result, _) = routed.search_with_stats(&ns, manifest, &q, None).unwrap();
        assert_eq!(result.results.len(), 10);
        assert_eq!(
            result.results[0].doc_id.0.starts_with("tail-doc-"),
            expect_tail
        );
    }
    assert_eq!(*fetches.lock().unwrap(), 1);
}

#[test]
fn namespace_lookup_preserves_the_probe_floor_and_recall_of_the_old_plan() {
    let root = tempfile::tempdir().unwrap();
    let ns = NamespaceId("routing".into());
    let idx = Indexer::new(root.path().into()).with_wal(false);
    let mut live = Vec::new();
    for i in 0..10 {
        live.extend(append(&idx, &ns, (i * 20)..((i + 1) * 20)));
    }
    let small = commit(&idx, &ns);
    assert_eq!(small.segments.len(), 10);
    let routed = Searcher::new(root.path().into()).with_knn_namespace_centroids(true);
    let old = Searcher::new(root.path().into()).with_knn_namespace_centroids(false);
    let q = query(vec![1.0, 0.0713, 0.0, 0.0]);
    let (_, small_stats) = routed.search_with_stats(&ns, &small, &q, None).unwrap();
    assert_eq!(small_stats.knn_postings_probed, 10);
    assert_eq!(small_stats.knn_centroids_scanned, 10);

    for i in 10..1000 {
        live.extend(append(&idx, &ns, (i * 20)..((i + 1) * 20)));
    }
    let big = commit(&idx, &ns);
    assert_eq!(big.segments.len(), 1000);

    let mut total_routed = 0;
    let mut total_old = 0;
    for target in [0.0041f32, 0.0553, 0.0981, 0.1422, 0.1913] {
        let q = query(vec![1.0, target, 0.0, 0.0]);
        let (routed_result, stats) = routed.search_with_stats(&ns, &big, &q, None).unwrap();
        let (old_result, old_stats) = old.search_with_stats(&ns, &big, &q, None).unwrap();
        assert_eq!(stats.knn_postings_probed, old_stats.knn_postings_probed);
        assert!(
            stats.knn_postings_probed >= 50,
            "preserve the 5% floor on 1,000 centroids"
        );
        assert!(stats.knn_centroids_scanned <= old_stats.knn_centroids_scanned);
        assert_eq!(old_stats.knn_centroids_scanned, 1000);
        let mut truth: Vec<_> = live
            .iter()
            .enumerate()
            .map(|(i, doc)| {
                let sign = if i / 20 < 10 { 1.0 } else { -1.0 };
                let offset = (i % 20) as f64 * 0.001 + (i / 20 % 10) as f64 * 0.02;
                let similarity = (sign + target as f64 * offset) / (1.0 + offset * offset).sqrt();
                (&doc.id, similarity)
            })
            .collect();
        truth.sort_by(|a, b| b.1.total_cmp(&a.1));
        let truth: HashSet<_> = truth[..10].iter().map(|(id, _)| *id).collect();
        total_routed += routed_result
            .results
            .iter()
            .filter(|hit| truth.contains(&hit.doc_id))
            .count();
        total_old += old_result
            .results
            .iter()
            .filter(|hit| truth.contains(&hit.doc_id))
            .count();
    }
    let (routed_recall, old_recall) = (total_routed as f64 / 50.0, total_old as f64 / 50.0);
    eprintln!("equal-budget recall@10: routed {routed_recall:.4}, current {old_recall:.4}");
    assert!(old_recall >= 0.99);
    assert!((routed_recall - old_recall).abs() <= 0.005);

    let mut stale = big.clone();
    stale.version += 1;
    let (_, stats) = routed.search_with_stats(&ns, &stale, &q, None).unwrap();
    assert_eq!(stats.knn_centroids_scanned, 1000);
}

#[test]
fn sharded_knn_uses_namespace_centroids() {
    let root = tempfile::tempdir().unwrap();
    let idx = Indexer::new(root.path().into()).with_wal(false);
    let root_ns = NamespaceId("sharded-knn".into());
    let shards = 4u32;

    // Route documents across 4 shards into 16 segments per shard (64 total),
    // half in the positive orthant and half in the negative orthant.
    let mut all_docs = Vec::new();
    for batch in 0..16 {
        let mut by_shard: Vec<Vec<Document>> = vec![Vec::new(); shards as usize];
        for j in 0..80 {
            let i = batch * 80 + j;
            let sign = if batch < 8 { 1.0 } else { -1.0 };
            let offset = (j % 20) as f32 * 0.001 + (batch % 8) as f32 * 0.02;
            let id = format!("doc-{i:05}");
            let s = kosha_core::sharding::shard_for_document(&id, shards) as usize;
            let doc = Document {
                id: DocumentId(id),
                fields: vec![Field::vector("emb", vec![sign, offset, 0.0, 0.0])],
            };
            all_docs.push(doc.clone());
            by_shard[s].push(doc);
        }
        for (s, docs) in by_shard.into_iter().enumerate() {
            if docs.is_empty() {
                continue;
            }
            let shard_ns = kosha_core::sharding::shard_namespace(&root_ns, s as u32);
            idx.index_documents(shard_ns.clone(), docs).unwrap();
            idx.flush_namespace(&shard_ns).unwrap();
        }
    }

    let shard_manifests: Vec<Option<Arc<Manifest>>> = (0..shards)
        .map(|s| {
            let shard_ns = kosha_core::sharding::shard_namespace(&root_ns, s);
            Some(Arc::new(commit(&idx, &shard_ns)))
        })
        .collect();
    let mut root_manifest = Manifest::empty(1);
    root_manifest.shards = Some(shards);
    let merged = kosha_core::sharding::merge_shard_manifests(&root_manifest, &shard_manifests);
    let total_segs = merged.segments.len();
    assert!(
        total_segs >= 40,
        "expected >=40 shard segments, got {total_segs}"
    );

    let q = query(vec![1.0, 0.045, 0.0, 0.0]);
    let off = Searcher::new(root.path().into())
        .with_knn_namespace_centroids(true)
        .with_sharded_knn_centroids(false);
    let (res_off, stats_off) = off.search_with_stats(&root_ns, &merged, &q, None).unwrap();

    let on = Searcher::new(root.path().into());
    let (res_on, stats_on) = on.search_with_stats(&root_ns, &merged, &q, None).unwrap();

    // With sharded centroids enabled, only the matching orthant's centroids
    // are scored (~half of total_segs), proving the merged centroid planner ran
    // instead of falling back to scanning every segment.
    assert!(
        stats_on.knn_centroids_scanned < stats_off.knn_centroids_scanned,
        "expected sharded centroid planner to scan fewer centroids: on={} off={}",
        stats_on.knn_centroids_scanned,
        stats_off.knn_centroids_scanned
    );
    assert_eq!(res_on.results.len(), 10);
    let ids_off: HashSet<_> = res_off.results.iter().map(|h| &h.doc_id).collect();
    let ids_on: HashSet<_> = res_on.results.iter().map(|h| &h.doc_id).collect();
    assert_eq!(ids_on, ids_off);
    // A partially published shard set must use the baseline for the whole query.
    let shard_ns = kosha_core::sharding::shard_namespace(&root_ns, 0);
    std::fs::remove_file(root.path().join(&shard_ns.0).join(FILE_NAME)).unwrap();
    let (fallback, stats) = Searcher::new(root.path().into())
        .search_with_stats(&root_ns, &merged, &q, None)
        .unwrap();
    assert_eq!(
        fallback
            .results
            .iter()
            .map(|h| &h.doc_id)
            .collect::<HashSet<_>>(),
        ids_off
    );
    assert_eq!(stats.knn_centroids_scanned, stats_off.knn_centroids_scanned);
}

#[test]
fn knn_centroids_with_tombstones_recall_within_0_005() {
    let root = tempfile::tempdir().unwrap();
    let idx = Indexer::new(root.path().into()).with_wal(false);
    let ns = NamespaceId("tombstone-centroids".into());
    let mut all_docs = Vec::new();
    for seg in 0..40 {
        let docs = append(&idx, &ns, (seg * 20)..((seg + 1) * 20));
        all_docs.extend(docs);
    }
    let manifest = commit(&idx, &ns);
    assert_eq!(manifest.segments.len(), 40);

    // Tombstone 50% of positions in every segment (even doc seqs), plus
    // tombstone 100% of one segment to verify fully-deleted skipping.
    let mut tombstones: HashMap<SegmentId, HashSet<u32>> = HashMap::new();
    let mut dead_ids: HashSet<DocumentId> = HashSet::new();
    for (seg_idx, entry) in manifest.segments.iter().enumerate() {
        let mut del = HashSet::new();
        for pos in 0..entry.doc_count {
            if seg_idx == 0 || pos % 2 == 0 {
                del.insert(pos);
                let global_i = seg_idx * 20 + pos as usize;
                dead_ids.insert(DocumentId(format!("doc-{global_i:05}")));
            }
        }
        tombstones.insert(entry.segment_id.clone(), del);
    }

    let routed = Searcher::new(root.path().into()).with_knn_namespace_centroids(true);
    let baseline = Searcher::new(root.path().into()).with_knn_namespace_centroids(false);

    let targets = [0.0041f32, 0.0553, 0.0981, 0.1422, 0.1913];
    let mut routed_hits = 0usize;
    let mut base_hits = 0usize;
    for target in targets {
        let q = query(vec![1.0, target, 0.0, 0.0]);
        let (r_res, r_stats) = routed
            .search_with_stats(&ns, &manifest, &q, Some(&tombstones))
            .unwrap();
        let (b_res, b_stats) = baseline
            .search_with_stats(&ns, &manifest, &q, Some(&tombstones))
            .unwrap();
        // Centroid planner stayed active even with tombstones present.
        assert!(
            r_stats.knn_centroids_scanned < b_stats.knn_centroids_scanned,
            "tombstones should not disable centroid planning: routed={} baseline={}",
            r_stats.knn_centroids_scanned,
            b_stats.knn_centroids_scanned
        );
        // Compute exact top-10 among live documents.
        let mut truth: Vec<_> = all_docs
            .iter()
            .enumerate()
            .filter(|(_, d)| !dead_ids.contains(&d.id))
            .map(|(i, doc)| {
                let sign = if i / 20 < 10 { 1.0 } else { -1.0 };
                let offset = (i % 20) as f32 * 0.001 + (i / 20 % 10) as f32 * 0.02;
                let sim = (sign + target as f64 * offset as f64)
                    / (1.0 + (offset as f64) * (offset as f64)).sqrt();
                (&doc.id, sim)
            })
            .collect();
        truth.sort_by(|a, b| b.1.total_cmp(&a.1));
        let truth: HashSet<_> = truth[..10].iter().map(|(id, _)| *id).collect();
        routed_hits += r_res
            .results
            .iter()
            .filter(|h| truth.contains(&h.doc_id))
            .count();
        base_hits += b_res
            .results
            .iter()
            .filter(|h| truth.contains(&h.doc_id))
            .count();
    }
    let routed_recall = routed_hits as f64 / (targets.len() * 10) as f64;
    let base_recall = base_hits as f64 / (targets.len() * 10) as f64;
    assert!(
        (base_recall - routed_recall) <= 0.005,
        "tombstone-aware centroid recall dropped: routed={routed_recall:.4} base={base_recall:.4}"
    );
}

#[test]
fn default_routing_preserves_floor_and_rejects_corrupt_metadata() {
    let root = tempfile::tempdir().unwrap();
    let ns = NamespaceId("routing-validation".into());
    let idx = Indexer::new(root.path().into()).with_wal(false);
    for i in 0..40 {
        append(&idx, &ns, i * 20..(i + 1) * 20);
    }
    let manifest = commit(&idx, &ns);
    let path = root.path().join(&ns.0).join(FILE_NAME);
    let bytes = std::fs::read(&path).unwrap();
    let mut q = query(vec![1.0, 0.0713, 0.0, 0.0]);
    q.knn.as_mut().unwrap().num_candidates = 1;
    q.knn.as_mut().unwrap().k = 1;
    let baseline = Searcher::new(root.path().into()).with_knn_namespace_centroids(false);
    let (expected, base_stats) = baseline
        .search_with_stats(&ns, &manifest, &q, None)
        .unwrap();
    let ids = |result: &kosha_core::SearchResult| {
        result
            .results
            .iter()
            .map(|hit| hit.doc_id.clone())
            .collect::<Vec<_>>()
    };
    let (actual, stats) = Searcher::new(root.path().into())
        .search_with_stats(&ns, &manifest, &q, None)
        .unwrap();
    assert_eq!(ids(&actual), ids(&expected));
    assert_eq!(stats.knn_postings_probed, base_stats.knn_postings_probed);
    assert!(stats.knn_postings_probed >= 2);
    let good: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let field = good["directory"]["fields"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    let cell = good["directory"]["fields"][&field]["cells"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    let segment = good["directory"]["fields"][&field]["cells"][&cell]["segments"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    for corruption in 0..8 {
        let mut bad = good.clone();
        let entry =
            &mut bad["directory"]["fields"][&field]["cells"][&cell]["segments"][&segment][0];
        match corruption {
            0 => entry["posting"] = 99.into(),
            1 => entry["centroid"]["vector"] = serde_json::json!([1.0]),
            2 => entry["centroid"]["radius"] = (-1.0).into(),
            3 => {
                bad["directory"]["fields"][&field]["cells"][&cell]["radii"] = serde_json::json!({})
            }
            4 => bad["version"] = (manifest.version + 1).into(),
            5 => bad["directory"]["format"] = 999.into(),
            _ => bad["directory"]["segments"]
                .as_object_mut()
                .unwrap()
                .remove(&segment)
                .map(|_| ())
                .unwrap(),
        }
        if corruption == 6 {
            std::fs::remove_file(&path).unwrap();
        } else {
            std::fs::write(&path, serde_json::to_vec(&bad).unwrap()).unwrap();
        }
        let (actual, stats) = Searcher::new(root.path().into())
            .search_with_stats(&ns, &manifest, &q, None)
            .unwrap();
        assert_eq!(ids(&actual), ids(&expected), "corruption {corruption}");
        assert_eq!(
            stats.knn_centroids_scanned,
            base_stats.knn_centroids_scanned
        );
    }
    // A malformed checkpoint is rebuilt from immutable segment metadata.
    idx.update_namespace_centroids(&ns, &manifest, None, None)
        .unwrap();
    assert_eq!(
        snapshot(root.path(), &ns).directory,
        rebuild(root.path(), &ns, &manifest)
    );
}

#[test]
fn incompatible_metrics_and_filtered_queries_keep_baseline_semantics() {
    for metric in ["cosine", "euclidean_squared", "dot_product"] {
        let root = tempfile::tempdir().unwrap();
        let ns = NamespaceId(format!("fallback-{metric}"));
        let idx = Indexer::new(root.path().into()).with_wal(false);
        idx.set_initial_schema(
            &ns,
            serde_json::from_value(serde_json::json!({
                "embedding": {"distance_metric": metric},
                "fields": {"emb": {"type": "vector"}}
            }))
            .unwrap(),
        )
        .unwrap();
        for batch in 0..4 {
            append(&idx, &ns, batch * 20..(batch + 1) * 20);
        }
        let manifest = commit(&idx, &ns);
        let mut q = query(vec![1.0, 0.043, 0.0, 0.0]);
        if metric == "cosine" {
            q.knn.as_mut().unwrap().filter = Some(
                serde_json::from_value(
                    serde_json::json!({"ids": {"values": ["doc-00001", "doc-00042"]}}),
                )
                .unwrap(),
            );
        }
        let (baseline, baseline_stats) = Searcher::new(root.path().into())
            .with_knn_namespace_centroids(false)
            .search_with_stats(&ns, &manifest, &q, None)
            .unwrap();
        let (default, default_stats) = Searcher::new(root.path().into())
            .search_with_stats(&ns, &manifest, &q, None)
            .unwrap();
        assert!(!baseline.results.is_empty());
        assert_eq!(
            serde_json::to_value(default).unwrap(),
            serde_json::to_value(baseline).unwrap()
        );
        assert_eq!(
            default_stats.knn_centroids_scanned,
            baseline_stats.knn_centroids_scanned
        );
        assert_eq!(
            default_stats.knn_postings_probed,
            baseline_stats.knn_postings_probed
        );
    }
}
