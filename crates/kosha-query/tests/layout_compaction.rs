//! G2 phase B: layout compaction end to end (kosha-write merges, kosha-query
//! searches).
//!
//! - Step 1, arrival-neighbour merges: with the switch on, merges only join
//!   segments adjacent in arrival order, so an arrival-correlated filter
//!   keeps pruning; with it off nothing new is written.
//! - Step 2, clustered levels: see the `clustered_*` tests.
//!
//! Columnar filters (v3) are required for key bounds, and
//! `KOSHA_FILTERS_WRITE_VERSION` is read once per process, which is why
//! these tests live in their own binary.

use std::collections::BTreeMap;
use std::path::PathBuf;

use kosha_core::{Document, DocumentId, Field, Manifest, NamespaceId, SearchQuery};
use kosha_query::Searcher;
use kosha_write::layout_compaction::LayoutPolicy;
use kosha_write::{CompactOptions, CompactionPolicy, Indexer};

fn columnar() {
    std::env::set_var("KOSHA_FILTERS_WRITE_VERSION", "3");
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "kosha-layout-compaction-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

struct Lcg(u64);

impl Lcg {
    fn step(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 17
    }

    fn below(&mut self, n: u64) -> u64 {
        self.step() % n
    }
}

/// A document whose `seq` follows arrival and whose other fields do not.
fn doc(i: u64, rng: &mut Lcg) -> Document {
    Document {
        id: DocumentId(format!("d{i:07}")),
        fields: vec![
            Field::text(
                "body",
                ["alpha beta", "alpha gamma", "delta"][rng.below(3) as usize],
            ),
            Field::integer("seq", i as i64),
            Field::keyword("cust", format!("custodian-{:05}", rng.below(400))),
            Field::integer("amount", rng.below(1_000_000) as i64),
            Field::keyword("lo", format!("v{}", rng.below(8))),
        ],
    }
}

fn policy(layout: LayoutPolicy) -> CompactionPolicy {
    CompactionPolicy {
        // Outputs of 150+ docs stop merging, so several segments remain.
        max_mergeable_docs: 150,
        max_segments_per_merge: 8,
        min_mergeable_segments: 2,
        trigger_mergeable_segments: 4,
        max_merged_segment_bytes: 0,
        tombstone_ratio_bp: None,
        layout,
    }
}

/// The scheduler's loop: tiered passes while one is called for.
fn settle(idx: &Indexer, ns: &NamespaceId, policy: &CompactionPolicy) -> usize {
    let mut merges = 0;
    for _ in 0..200 {
        if !idx.needs_compaction(ns) {
            break;
        }
        let r = idx
            .compact_namespace_with_options(ns, CompactOptions::tiered(policy.clone()))
            .unwrap();
        if !r.merged {
            break;
        }
        merges += 1;
    }
    merges
}

fn search(
    dir: &std::path::Path,
    ns: &NamespaceId,
    m: &Manifest,
    q: serde_json::Value,
) -> (String, usize) {
    let q: SearchQuery = serde_json::from_value(q).unwrap();
    let (r, stats) = Searcher::new(dir.to_path_buf())
        .search_with_stats(ns, m, &q, Some(&m.tombstones))
        .unwrap();
    let mut hits: Vec<&str> = r.results.iter().map(|d| d.doc_id.0.as_str()).collect();
    hits.sort();
    (
        format!("{} {hits:?}", r.total_hits),
        stats.open_cold + stats.open_cached,
    )
}

fn filtered(filter: serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "query_text": "",
        "max_results": 2000,
        "exact_total_hits": true,
        "sort": [{"_id": {"order": "asc"}}],
        "filter": filter,
    })
}

/// Step 1. 40 flushes, each followed by the scheduler's tiered loop.
/// With the switch on: every segment carries an arrival interval, the
/// intervals are disjoint (no merge ever skipped a neighbour), a filter on
/// the arrival-correlated `seq` opens only the segments covering it, and
/// every answer equals the switch-off run's. With it off: no `av` at all.
#[test]
fn arrival_neighbour_merges_keep_arrival_filters_prunable() {
    columnar();
    let ns = NamespaceId("arr".into());
    let mut runs = BTreeMap::new();
    for on in [false, true] {
        let dir = temp_dir(if on { "arr-on" } else { "arr-off" });
        let p = policy(if on {
            LayoutPolicy::on()
        } else {
            LayoutPolicy::off()
        });
        let idx = Indexer::new(dir.clone())
            .with_wal(false)
            .with_compaction_policy(p.clone());
        let mut rng = Lcg(7);
        let mut i = 0u64;
        for flush in 0..40u64 {
            // Uneven flush sizes, so smallest-first would mix ages.
            let n = 20 + (flush * 37) % 60;
            let docs: Vec<Document> = (0..n)
                .map(|_| {
                    i += 1;
                    doc(i, &mut rng)
                })
                .collect();
            idx.index_documents(ns.clone(), docs).unwrap();
            idx.flush_namespace(&ns).unwrap();
            settle(&idx, &ns, &p);
        }
        let m = idx.manifest(&ns).unwrap();
        let json = serde_json::to_string(&m.segments).unwrap();
        if on {
            let mut av: Vec<[u64; 2]> = m.segments.iter().map(|e| e.arrival.unwrap()).collect();
            av.sort();
            for w in av.windows(2) {
                assert!(w[0][1] < w[1][0], "arrival intervals overlap: {av:?}");
            }
            assert!(m.segments.iter().all(|e| e.level.is_none()));
        } else {
            assert!(!json.contains("\"av\""), "switch off wrote arrival");
            assert!(!json.contains("\"lv\""));
        }
        let mut answers = Vec::new();
        let mut opens = 0;
        for lo in (0..i).step_by(173) {
            let (a, o) = search(
                &dir,
                &ns,
                &m,
                filtered(
                    serde_json::json!({"range": {"seq": {"gte": lo.to_string(), "lt": (lo + 50).to_string()}}}),
                ),
            );
            answers.push(a);
            opens += o;
        }
        for v in 0..8 {
            answers.push(
                search(
                    &dir,
                    &ns,
                    &m,
                    filtered(serde_json::json!({"term": {"lo": format!("v{v}")}})),
                )
                .0,
            );
        }
        println!(
            "arrival switch {}: {} segments, seq-range opens {opens}",
            if on { "on" } else { "off" },
            m.segments.len()
        );
        runs.insert(on, (answers, opens, m.segments.len()));
        let _ = std::fs::remove_dir_all(&dir);
    }
    let (off, on) = (&runs[&false], &runs[&true]);
    assert_eq!(off.0, on.0, "answers differ between switch on and off");
    // One seq window of 50 docs lies in at most 2 arrival-contiguous
    // segments.
    let windows = on.0.len() - 8;
    assert!(on.1 <= 2 * windows, "{} opens for {windows} windows", on.1);
}
