// Opt-in research harness. Offline immutable, fully hydrated snapshots only.
use kosha_core::{
    sharding, Bm25Params, Bm25StatsScope, DocumentId, Field, Manifest, ManifestEntry, NamespaceId,
    SearchQuery, SegmentId,
};
use kosha_query::Searcher;
use kosha_segment::SegmentWriter;
use serde_json::{json, Value};
use std::{
    io::{self, BufRead},
    path::PathBuf,
    sync::Arc,
};

fn main() {
    let mut args = std::env::args().skip(1);
    let dir = PathBuf::from(args.next().unwrap());
    let snapshot = args.next().unwrap();
    let count: u32 = args.next().unwrap().parse().unwrap();
    let docs: u32 = args.next().unwrap().parse().unwrap();
    let mode = args.next().unwrap();
    let build = mode == "build";
    let blocks: usize = args.next().unwrap().parse().unwrap();
    let cap: u64 = args.next().unwrap().parse().unwrap();
    let assigned: Vec<usize> = args
        .next()
        .unwrap()
        .split(',')
        .map(|x| x.parse().unwrap())
        .collect();
    assert!(matches!(
        mode.as_str(),
        "build" | "compact" | "serve" | "reference" | "paired"
    ));
    let indexer = (mode == "compact").then(|| kosha_write::Indexer::new(dir.clone()));
    assert!((2..=256).contains(&count) && docs >= 100);
    let root = NamespaceId("lab".to_string());
    let names = sharding::shard_namespaces(&root, count);
    let mut parts = Vec::new();
    for (s, ns) in names.iter().enumerate() {
        if !assigned.contains(&s) {
            parts.push(None);
            continue;
        }
        let file = dir.join(&ns.0).join("manifest.json");
        if !build {
            let mut m: Manifest = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
            assert!(
                m.shards.is_none()
                    && m.branch.is_none()
                    && m.reindex_pending.is_empty()
                    && m.deletion_vectors.is_empty()
                    && m.deletion_snapshot.is_none()
                    && !m.segments.is_empty()
            );
            m.rebuild_tombstone_bitmaps();
            for entry in m.segments.clone() {
                let footer = kosha_segment::SegmentReader::read_footer(
                    &dir.join(&ns.0).join(&entry.segment_id.0),
                )
                .unwrap();
                assert_eq!(footer.doc_count, entry.doc_count);
                assert_eq!(footer.segment_id, entry.segment_id);
                m.remember_segment_footer(footer);
            }
            if let Some(idx) = &indexer {
                compact(idx, ns, &mut m, blocks, cap, &dir);
                std::fs::write(file, serde_json::to_vec(&m).unwrap()).unwrap();
            }
            parts.push(Some(Arc::new(m)));
            continue;
        }
        let mut m = Manifest {
            version: 1,
            ..Default::default()
        };
        for block in 0..blocks {
            let id = SegmentId(format!("seg{s}-{block}"));
            let path = dir.join(&ns.0).join(&id.0);
            {
                let mut w = SegmentWriter::new(id.clone(), path).with_filters_write_version(2);
                for row in 0..docs {
                    let mut salt = 0;
                    let doc = loop {
                        let doc = format!("s{s:03}-{block}-{row:07}-{salt}");
                        if sharding::shard_for_document(&doc, count) == s as u32 {
                            break doc;
                        }
                        salt += 1;
                    };
                    let mut body = format!("contract order shared code{} ", row % 29);
                    if row % (s as u32 + 2) == 0 {
                        body.push_str("payment ");
                    }
                    if s == 0 && row % 100 == 0 {
                        body.push_str("uncommon ");
                    }
                    if row % 3 == 0 {
                        body.push_str("order appeal ");
                    }
                    body.push_str(&"filing ".repeat(row as usize % 7));
                    w.add_document(
                        DocumentId(doc),
                        vec![
                            Field::text("body", body),
                            Field::keyword("team", if row % 2 == 0 { "blue" } else { "gold" }),
                        ],
                    );
                }
                w.finalize(Bm25Params::default()).unwrap();
            }
            m.segments.push(ManifestEntry {
                segment_id: id,
                doc_count: docs,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
            });
        }
        std::fs::write(file, serde_json::to_vec(&m).unwrap()).unwrap();
        parts.push(Some(Arc::new(m)));
    }
    if build || indexer.is_some() {
        return;
    }
    if mode == "reference" || mode == "paired" {
        assert!(parts.iter().all(Option::is_some));
    }
    let schema = parts.iter().flatten().next().unwrap().schema.clone();
    let whole = sharding::merge_shard_manifests_for(
        Some(&root),
        &Manifest {
            version: 1,
            shards: Some(count),
            schema,
            ..Default::default()
        },
        &parts,
    );
    let capacity = std::env::var("LAB_ENTRIES").unwrap().parse().unwrap();
    let se = match std::env::var("LAB_CACHE_MIB") {
        Ok(value) => {
            let mib: u64 = value.parse().expect("invalid LAB_CACHE_MIB");
            assert!((1..=1_048_576).contains(&mib));
            Searcher::with_segment_cache_limits(dir, capacity, mib * 1024 * 1024)
        }
        Err(_) => Searcher::with_segment_cache_capacity(dir, capacity),
    };
    if mode == "paired" {
        let limit: usize = std::env::var("LAB_COLUMN_MIB").unwrap().parse().unwrap();
        assert!((1..=1_048_576).contains(&limit));
        let mut replay =
            kosha_query::packed_replay::Replay::new(se, &root, &whole, limit * 1024 * 1024);
        println!("@reply {}", json!({"ready":snapshot}));
        for line in io::stdin().lock().lines() {
            let req: Value = serde_json::from_str(&line.unwrap()).unwrap();
            assert_eq!(req["snapshot"], snapshot);
            assert_eq!(req["op"], "pair");
            let mut q: SearchQuery = serde_json::from_value(json!({
                "query_text": req["text"], "max_results": req["k"],
                "source_includes": [], "filter": req["filter"],
                "operator": req["operator"], "exact_total_hits": req["exact_total_hits"],
                "total_hits_cap": req["total_hits_cap"],
            }))
            .unwrap();
            q.bm25_params.stats = Some(Bm25StatsScope::Namespace);
            let first = req["packed_first"].as_bool().unwrap();
            let a = replay.run(&q, first).expect("first arm failed");
            let b = replay.run(&q, !first).expect("second arm failed");
            let ((base, reference), (candidate, packed)) = if first { (b, a) } else { (a, b) };
            // Never emit document IDs, scores, filters or query text from paired mode.
            let equal = base.total_hits == candidate.total_hits
                && base.total_hits_relation == candidate.total_hits_relation
                && base
                    .results
                    .iter()
                    .map(|d| (&d.doc_id, d.score.to_bits()))
                    .eq(candidate
                        .results
                        .iter()
                        .map(|d| (&d.doc_id, d.score.to_bits())));
            let size = if base.total_hits >= 10_000 {
                "10k-plus"
            } else if base.total_hits_relation == kosha_core::TotalHitsRelation::Eq {
                "under-10k"
            } else {
                "lower-cap"
            };
            let pair = json!({
                "part":0, "equal":equal, "baseline":reference, "packed":packed, "size":size
            });
            println!(
                "@reply {}",
                json!({"op":"pair","snapshot":snapshot,"id":req["id"],"parts":[pair],"bytes":0})
            );
        }
        return;
    }
    println!("@reply {}", json!({"ready":snapshot}));
    for line in io::stdin().lock().lines() {
        let req: Value = serde_json::from_str(&line.unwrap()).unwrap();
        if req["snapshot"] != snapshot {
            println!("@reply {}", json!({"error":"stale snapshot"}));
            continue;
        }
        let op = req["op"].as_str().unwrap();
        assert_eq!(op == "reference", mode == "reference");
        let mut q: SearchQuery = serde_json::from_value(json!({
            "query_text": req["text"],
            "source_includes": [],
            "max_results": req["k"],
            "exact_total_hits": true,
            "filter": req["filter"],
        }))
        .unwrap();
        q.bm25_params.stats = Some(Bm25StatsScope::Namespace);
        let mut replies = vec![];
        for shard in req["parts"].as_array().unwrap() {
            let (ns, m) = if op == "reference" {
                (&root, &whole)
            } else {
                let i = shard.as_u64().unwrap() as usize;
                (&names[i], parts[i].as_deref().unwrap())
            };
            if op == "stats" {
                replies.push(json!({"part":shard,"stats":se.affinity_collect(ns,m,&q).unwrap()}));
            } else {
                let (r, p) = match op {
                    "score" => se
                        .affinity_score(
                            ns,
                            m,
                            &q,
                            serde_json::from_value(req["global"].clone()).unwrap(),
                        )
                        .unwrap(),
                    "reference" => se
                        .search_with_stats(ns, m, &q, Some(&m.tombstones))
                        .unwrap(),
                    _ => panic!("unsupported operation"),
                };
                assert!(
                    matches!(p.bm25_stats, kosha_query::Bm25StatsUsed::Namespace),
                    "namespace statistics missing"
                );
                assert!(matches!(
                    r.total_hits_relation,
                    kosha_core::TotalHitsRelation::Eq
                ));
                let hits: Vec<_> = r
                    .results
                    .iter()
                    .map(|x| (&x.doc_id.0, x.score.to_bits()))
                    .collect();
                replies.push(json!({"part":shard,"hits":hits,"total":r.total_hits,"cold":p.open_cold,"cached":p.open_cached}));
            }
        }
        println!(
            "@reply {}",
            json!({"op":op,"snapshot":snapshot,"id":req["id"],"parts":replies,"bytes":se.segment_cache_bytes()})
        );
    }
}

// Only invoked on a new private copy. Refuse impossible targets rather
// than relaxing the requested byte budget or publishing partial layouts.
fn compact(
    idx: &kosha_write::Indexer,
    ns: &NamespaceId,
    m: &mut Manifest,
    target: usize,
    cap: u64,
    dir: &std::path::Path,
) {
    assert!(target > 0 && cap > 0 && m.tombstones.is_empty() && m.versioned_tombstones.is_empty());
    assert!(m.schema.as_ref().is_none_or(|s| s.time_field.is_none()));
    if m.segments.len() <= target {
        return;
    }
    let n = m.segments.len();
    let mut plans = Vec::new();
    for i in 0..target {
        let inputs = m.segments[i * n / target..(i + 1) * n / target].to_vec();
        if inputs.len() < 2 {
            continue;
        }
        assert!(inputs.len() <= 32);
        let mut bytes = 0u64;
        let mut docs = 0u64;
        for e in &inputs {
            docs += u64::from(e.doc_count);
            let path = dir.join(&ns.0).join(&e.segment_id.0);
            for entry in std::fs::read_dir(path).unwrap() {
                let f = entry.unwrap();
                assert!(f.file_type().unwrap().is_file());
                bytes = bytes.checked_add(f.metadata().unwrap().len()).unwrap();
            }
        }
        assert!(
            bytes <= cap && docs <= u64::from(u32::MAX),
            "merge group exceeds configured cap"
        );
        plans.push(kosha_write::MergePlan { inputs });
    }
    let docs = |m: &Manifest| {
        m.segments
            .iter()
            .map(|e| u64::from(e.doc_count))
            .sum::<u64>()
    };
    let before = docs(m);
    idx.restore_manifest(ns.clone(), m.clone());
    for plan in plans {
        let r = idx.compact_planned(ns, &plan).unwrap();
        assert!(r.merged && r.segments_merged == plan.inputs.len());
    }
    *m = idx.manifest(ns).unwrap();
    assert_eq!(m.segments.len(), target);
    assert_eq!(docs(m), before);
}
