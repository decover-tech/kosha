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

// ─── Step 2: clustered levels ──────────────────────────────────────────────

const DIM: usize = 8;

fn vec_of(i: u64) -> Vec<f32> {
    let mut r = Lcg(i.wrapping_mul(0x9E37_79B9) ^ 0x55);
    (0..DIM)
        .map(|_| (r.below(2000) as f32 / 1000.0) - 1.0)
        .collect()
}

fn cdoc(i: u64, rng: &mut Lcg, version: u64) -> Document {
    let mut d = doc(i, rng);
    d.fields
        .push(Field::vector("emb", vec_of(i * 31 + version)));
    d.fields.push(Field::integer("ver", version as i64));
    d
}

fn layout_schema(key: &[&str]) -> kosha_core::NamespaceSchema {
    kosha_core::NamespaceSchema {
        layout: Some(kosha_core::LayoutConfig {
            key: key.iter().map(|k| k.to_string()).collect(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

struct Run {
    dir: PathBuf,
    idx: Indexer,
    policy: CompactionPolicy,
    /// Bytes written by flushes and by compaction (every segment ever
    /// published, by its manifest size).
    flushed: u64,
    compacted: u64,
}

impl Run {
    fn wa(&self) -> f64 {
        (self.flushed + self.compacted) as f64 / self.flushed.max(1) as f64
    }
}

/// Add the sizes of segments not seen before to (flushed, compacted).
fn account(m: &Manifest, seen: &mut std::collections::HashSet<String>, acc: &mut (u64, u64)) {
    for e in &m.segments {
        if seen.insert(e.segment_id.0.clone()) {
            let b = e.size_bytes.unwrap_or(0);
            if e.segment_id.0.contains("-compact-") {
                acc.1 += b;
            } else {
                acc.0 += b;
            }
        }
    }
}

/// The same write history into a namespace: flushes of random sizes,
/// re-indexed ids (new versions), delete-by-query, with the scheduler's
/// tiered loop after every flush.
fn write_history(
    name: &str,
    layout: LayoutPolicy,
    key: Option<&[&str]>,
    seg_cap: u64,
    flushes: u64,
) -> Run {
    let dir = temp_dir(name);
    let ns = NamespaceId("cl".into());
    let mut p = policy(layout);
    p.max_mergeable_docs = 0;
    p.max_merged_segment_bytes = seg_cap;
    let idx = Indexer::new(dir.clone())
        .with_wal(false)
        .with_compaction_policy(p.clone());
    if let Some(key) = key {
        idx.set_initial_schema(&ns, layout_schema(key)).unwrap();
    }
    let mut rng = Lcg(42);
    let mut next = 0u64;
    let mut seen = std::collections::HashSet::new();
    let mut acc = (0u64, 0u64);
    for flush in 0..flushes {
        let n = 60 + rng.below(80);
        let mut docs = Vec::new();
        for _ in 0..n {
            // One in eight writes re-indexes an existing id.
            let id = if next > 100 && rng.below(8) == 0 {
                rng.below(next)
            } else {
                next += 1;
                next
            };
            docs.push(cdoc(id, &mut rng, flush));
        }
        idx.index_documents(ns.clone(), docs).unwrap();
        idx.flush_namespace(&ns).unwrap();
        account(&idx.manifest(&ns).unwrap(), &mut seen, &mut acc);
        if flush % 7 == 3 {
            let m = idx.manifest(&ns).unwrap();
            let f: kosha_core::FilterClause = serde_json::from_value(serde_json::json!({
                "bool": {"must": [
                    {"term": {"lo": format!("v{}", flush % 8)}},
                    {"range": {"amount": {"lt": "150000"}}}
                ]}
            }))
            .unwrap();
            idx.delete_by_query(&ns, &m, &f).unwrap();
        }
        settle(&idx, &ns, &p);
        account(&idx.manifest(&ns).unwrap(), &mut seen, &mut acc);
    }
    Run {
        dir,
        idx,
        policy: p,
        flushed: acc.0,
        compacted: acc.1,
    }
}

fn level_report(m: &Manifest) -> BTreeMap<u8, usize> {
    let mut out = BTreeMap::new();
    for e in &m.segments {
        *out.entry(e.level.as_ref().map_or(255, |t| t.level))
            .or_default() += 1;
    }
    out
}

/// Every level >= 1 of the current epoch is non-overlapping, and every
/// tagged segment's rows really lie in its key range.
fn check_levels(run: &Run, ns: &NamespaceId, key: &[&str]) {
    let m = run.idx.manifest(ns).unwrap();
    let epoch = m.schema.as_ref().unwrap().layout.as_ref().unwrap().epoch;
    let spec = kosha_core::layout::SortKeySpec::from_layout(
        m.schema.as_ref().unwrap().layout.as_ref().unwrap(),
    )
    .unwrap();
    let mut by_level: BTreeMap<u8, Vec<&kosha_core::layout::LevelTag>> = BTreeMap::new();
    for e in &m.segments {
        let Some(tag) = e.level.as_ref().filter(|t| t.epoch == epoch) else {
            continue;
        };
        by_level.entry(tag.level).or_default().push(tag);
        let reader =
            kosha_segment::SegmentReader::open(m.segment_dir(&run.dir, ns, &e.segment_id)).unwrap();
        let mut prev: Option<Vec<u8>> = None;
        for rec in reader.iter_doc_records_raw() {
            let rec = rec.unwrap();
            let k = spec.sort_key(&rec.record.fields);
            assert!(
                k >= tag.lo && k <= tag.hi,
                "{} row outside its range",
                e.segment_id.0
            );
            if let Some(p) = &prev {
                assert!(*p <= k, "{} not sorted", e.segment_id.0);
            }
            prev = Some(k);
        }
    }
    for (level, mut tags) in by_level {
        if level == 0 {
            continue;
        }
        tags.sort_by(|a, b| a.lo.cmp(&b.lo));
        for w in tags.windows(2) {
            assert!(w[0].hi <= w[1].lo, "level {level} overlaps ({key:?})");
        }
    }
}

fn knn_query(i: u64, filter: Option<serde_json::Value>, exact: bool) -> serde_json::Value {
    let mut q = serde_json::json!({
        "query_text": "",
        "max_results": 10,
        "knn": {"field": "emb", "vector": vec_of(i * 7 + 3), "k": 10, "num_candidates": 10000, "exact": exact},
    });
    if let Some(f) = filter {
        q["knn"]["filter"] = f;
    }
    q
}

/// Random filters, keywords and exact kNN over the clustered namespace
/// and the same history written with the switch off: identical answers.
/// Returns (opens on, opens off) for key filters.
fn compare(
    on: &Run,
    off: &Run,
    key_filter: impl Fn(&mut Lcg) -> serde_json::Value,
) -> (usize, usize) {
    let (on_opens, off_opens, _) = compare_with_l0(on, off, key_filter);
    (on_opens, off_opens)
}

/// [`compare`], plus the key-filter opens of the clustered run's level-0
/// segments alone (searched over a manifest holding only those).
fn compare_with_l0(
    on: &Run,
    off: &Run,
    key_filter: impl Fn(&mut Lcg) -> serde_json::Value,
) -> (usize, usize, usize) {
    let ns = NamespaceId("cl".into());
    let mon = on.idx.manifest(&ns).unwrap();
    let moff = off.idx.manifest(&ns).unwrap();
    let mut l0_only = mon.clone();
    l0_only
        .segments
        .retain(|e| e.level.as_ref().is_some_and(|t| t.level == 0));
    let mut rng = Lcg(99);
    let (mut opens_on, mut opens_off, mut opens_l0) = (0, 0, 0);
    for case in 0..160u64 {
        let q = match case % 8 {
            // ANN (the default kNN path): with num_candidates above the
            // corpus every posting is probed, so its answer is fixed too.
            6 => knn_query(case, None, false),
            7 => knn_query(case, Some(key_filter(&mut rng)), false),
            0 => filtered(key_filter(&mut rng)),
            1 => filtered(
                serde_json::json!({"range": {"amount": {"gte": (rng.below(900_000)).to_string(), "lt": (rng.below(900_000) + 100_000).to_string()}}}),
            ),
            2 => filtered(
                serde_json::json!({"bool": {"must": [key_filter(&mut rng)], "must_not": [{"term": {"lo": "v1"}}]}}),
            ),
            3 => {
                serde_json::json!({"query_text": "alpha", "max_results": 2000, "exact_total_hits": true})
            }
            4 => knn_query(case, None, true),
            _ => knn_query(case, Some(key_filter(&mut rng)), true),
        };
        let (a, o_on) = search(&on.dir, &ns, &mon, q.clone());
        let (b, o_off) = search(&off.dir, &ns, &moff, q.clone());
        assert_eq!(a, b, "case {case}: {q}");
        if case % 8 == 0 {
            opens_on += o_on;
            opens_off += o_off;
            if !l0_only.segments.is_empty() {
                opens_l0 += search(&on.dir, &ns, &l0_only, q.clone()).1;
            }
        }
    }
    (opens_on, opens_off, opens_l0)
}

fn cust_term(rng: &mut Lcg) -> serde_json::Value {
    serde_json::json!({"term": {"cust": format!("custodian-{:05}", rng.below(400))}})
}

/// Step 2, Single key: levels are non-overlapping and sorted, answers are
/// identical to the unclustered run (filters, keywords, exact kNN with
/// and without filters, deletes and re-indexed ids), and a key filter
/// opens far fewer segments.
#[test]
fn clustered_single_key_levels_prune_and_answer_identically() {
    columnar();
    let ns = NamespaceId("cl".into());
    // ~60 KB segments: about 4 flushes each.
    let cap = 200_000;
    let off = write_history("cl-off", LayoutPolicy::off(), None, cap, 120);
    let on = write_history("cl-on", LayoutPolicy::on(), Some(&["cust"]), cap, 120);
    let mon = on.idx.manifest(&ns).unwrap();
    println!(
        "single: on {} segments levels {:?} WA {:.2}; off {} segments WA {:.2}",
        mon.segments.len(),
        level_report(&mon),
        on.wa(),
        off.idx.manifest(&ns).unwrap().segments.len(),
        off.wa()
    );
    check_levels(&on, &ns, &["cust"]);
    let (o_on, o_off) = compare(&on, &off, cust_term);
    println!("single: key-filter opens on {o_on} off {o_off} (20 queries)");
    assert!(
        o_on * 3 < o_off,
        "clustering did not cut opens: {o_on} vs {o_off}"
    );
    for r in [&on, &off] {
        let _ = std::fs::remove_dir_all(&r.dir);
    }
    let _ = (&on.policy, &off.policy);
}

fn amount_range(rng: &mut Lcg) -> serde_json::Value {
    let lo = rng.below(1_000_000);
    serde_json::json!({"range": {"amount": {"gte": lo.to_string(), "lt": (lo + 20_000).to_string()}}})
}

/// Step 2, Z-order on (cust, amount): `cust` values share the 10-byte
/// prefix `custodian-`, so raw 8-byte images carry no `cust` information
/// and the curve degenerates to `amount` order. Quantile normalisation
/// (sampled at the epoch's first rewrite) restores pruning on `cust`
/// while keeping it on `amount`. Answers identical in every variant.
#[test]
fn clustered_z_order_quantiles_separate_shared_prefixes() {
    columnar();
    let ns = NamespaceId("cl".into());
    let cap = 200_000;
    let off = write_history("z-off", LayoutPolicy::off(), None, cap, 120);
    let mut rows = Vec::new();
    for quantiles in [false, true] {
        let mut lp = LayoutPolicy::on();
        lp.quantiles = quantiles;
        let on = write_history(
            if quantiles { "z-q" } else { "z-raw" },
            lp,
            Some(&["cust", "amount"]),
            cap,
            120,
        );
        // Finish any rewrite the quantile epoch left behind.
        settle(&on.idx, &ns, &on.policy);
        let m = on.idx.manifest(&ns).unwrap();
        let layout = m.schema.as_ref().unwrap().layout.clone().unwrap();
        assert_eq!(layout.quantiles.is_some(), quantiles);
        check_levels(&on, &ns, &["cust", "amount"]);
        let (cust_on, cust_off, cust_l0) = compare_with_l0(&on, &off, cust_term);
        let (amt_on, amt_off) = compare(&on, &off, amount_range);
        println!(
            "z-order quantiles={quantiles}: epoch {} segments {} levels {:?}; cust-term opens {cust_on} (L0 {cust_l0}, off {cust_off}); amount-range opens {amt_on} (off {amt_off})",
            layout.epoch,
            m.segments.len(),
            level_report(&m)
        );
        // The quantile effect is on the levels: level 0 (< trigger segments
        // left when ingest stops, full-range under phase E's L0 tiers) is
        // opened by every key filter in both variants.
        rows.push((cust_on - cust_l0, amt_on, cust_off, amt_off));
        let _ = std::fs::remove_dir_all(&on.dir);
    }
    let (raw, q) = (rows[0], rows[1]);
    assert!(
        q.0 * 2 < raw.0,
        "quantiles did not help cust on the levels: {q:?} vs {raw:?}"
    );
    assert!(q.1 < q.3, "z-order lost amount pruning: {q:?}");
    let _ = std::fs::remove_dir_all(&off.dir);
}

// ─── Scale curve (in-process, the curves harness' shape) ──────────────────

/// Segments opened per filtered search vs N, prod-shaped segments
/// (~45K docs each, as `work/testbench/curves` `prod-shaped`), with the
/// switch off (today) and on with a clustered key on the 100K-value
/// uniform field `hi_u`. Measurement, release only:
/// `KOSHA_CURVE_N=100000,300000,1000000 cargo test --release -p kosha-query --test layout_compaction scale_curve -- --ignored --nocapture`
#[test]
#[ignore = "measurement; run in release with --ignored --nocapture"]
fn scale_curve_opens_per_filtered_search() {
    columnar();
    let points: Vec<u64> = std::env::var("KOSHA_CURVE_N")
        .unwrap_or_else(|_| "100000,300000".into())
        .split(',')
        .filter_map(|v| v.trim().parse().ok())
        .collect();
    let ns = NamespaceId("curve".into());
    let gen = |i: u64| {
        let mut r = Lcg(i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        Document {
            id: DocumentId(format!("d{i:010}")),
            fields: vec![
                Field::text(
                    "text_s",
                    format!("w{} w{} w{}", r.below(3000), r.below(3000), r.below(300)),
                ),
                Field::keyword("lo_u", format!("L{}", r.below(8))),
                Field::keyword("hi_u", format!("H{:06}", r.below(100_000))),
                Field::keyword("corr_hi", format!("B{}", i / 1000)),
                Field::integer("seq", i as i64),
            ],
        }
    };
    for on in [false, true] {
        let dir = temp_dir(if on { "curve-on" } else { "curve-off" });
        // Segment cap from the measured bytes of a 45K-doc flush.
        let probe = Indexer::new(dir.join("probe")).with_wal(false);
        let pns = NamespaceId("p".into());
        probe
            .index_documents(pns.clone(), (0..45_000).map(gen).collect())
            .unwrap();
        probe.flush_namespace(&pns).unwrap();
        let cap = probe.manifest(&pns).unwrap().segments[0]
            .size_bytes
            .unwrap();
        drop(probe);
        let p = CompactionPolicy {
            max_mergeable_docs: if on { 0 } else { 50_000 },
            max_segments_per_merge: 32,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: 8,
            max_merged_segment_bytes: cap,
            tombstone_ratio_bp: None,
            layout: if on {
                LayoutPolicy::on()
            } else {
                LayoutPolicy::off()
            },
        };
        let idx = Indexer::new(dir.clone())
            .with_wal(false)
            .with_compaction_policy(p.clone());
        if on {
            idx.set_initial_schema(&ns, layout_schema(&["hi_u"]))
                .unwrap();
        }
        let mut seen = std::collections::HashSet::new();
        let mut acc = (0u64, 0u64);
        let mut n = 0u64;
        for &target in &points {
            while n < target {
                let end = (n + 5_000).min(target);
                idx.index_documents(ns.clone(), (n..end).map(gen).collect())
                    .unwrap();
                idx.flush_namespace(&ns).unwrap();
                account(&idx.manifest(&ns).unwrap(), &mut seen, &mut acc);
                settle(&idx, &ns, &p);
                account(&idx.manifest(&ns).unwrap(), &mut seen, &mut acc);
                n = end;
            }
            let m = idx.manifest(&ns).unwrap();
            let mut rng = Lcg(5);
            let mut opens = BTreeMap::new();
            for q in 0..20 {
                for (name, f) in [
                    (
                        "hi_u",
                        serde_json::json!({"term": {"hi_u": format!("H{:06}", rng.below(100_000))}}),
                    ),
                    (
                        "lo_u",
                        serde_json::json!({"term": {"lo_u": format!("L{}", rng.below(8))}}),
                    ),
                    (
                        "corr_hi",
                        serde_json::json!({"term": {"corr_hi": format!("B{}", rng.below(n / 1000))}}),
                    ),
                    (
                        "seq_range",
                        serde_json::json!({"range": {"seq": {"gte": (q * n / 20).to_string(), "lt": (q * n / 20 + 500).to_string()}}}),
                    ),
                ] {
                    let q = serde_json::json!({"query_text": "", "max_results": 10,
                        "sort": [{"_id": {"order": "asc"}}], "filter": f});
                    *opens.entry(name).or_insert(0usize) += search(&dir, &ns, &m, q).1;
                }
            }
            let opens: Vec<String> = opens
                .iter()
                .map(|(k, v)| format!("{k} {:.1}", *v as f64 / 20.0))
                .collect();
            println!(
                "curve {} N={n}: segments {} levels {:?} WA {:.2}; opens/search: {}",
                if on { "clustered(hi_u)" } else { "today" },
                m.segments.len(),
                level_report(&m),
                (acc.0 + acc.1) as f64 / acc.0.max(1) as f64,
                opens.join(", ")
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ─── Phase E: vector index of clustered (multi-output) merges ────────────

const VDIM: usize = 64;
const VCENTRES: usize = 256;

struct XorShift(u64);
impl XorShift {
    fn unit(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 40) as f32 / (1u64 << 24) as f32
    }
}

/// A mixture of 256 random directions, jittered so clusters overlap (the
/// tester corpus draws each vector's cluster iid among 256 centres).
fn mixture_point(centres: &[Vec<f32>], rng: &mut XorShift) -> Vec<f32> {
    let c = &centres[(rng.unit() * centres.len() as f32) as usize % centres.len()];
    c.iter().map(|x| x + (rng.unit() * 3.2 - 1.6)).collect()
}

fn cos(a: &[f32], b: &[f32]) -> f64 {
    let dot: f64 = a.iter().zip(b).map(|(x, y)| *x as f64 * *y as f64).sum();
    let na: f64 = a.iter().map(|x| (*x as f64).powi(2)).sum::<f64>().sqrt();
    let nb: f64 = b.iter().map(|x| (*x as f64).powi(2)).sum::<f64>().sqrt();
    dot / (na * nb)
}

fn vcentres() -> Vec<Vec<f32>> {
    let mut crng = XorShift(0xC0FF_EE11);
    (0..VCENTRES)
        .map(|_| (0..VDIM).map(|_| crng.unit() * 2.0 - 1.0).collect())
        .collect()
}

/// Mean recall@10 of `queries` over the namespace at `num_candidates` (1 =
/// the 5% probe floor), against brute force over `live`.
fn knn_recall(
    dir: &std::path::Path,
    ns: &NamespaceId,
    m: &Manifest,
    live: &[(String, Vec<f32>)],
    queries: &[Vec<f32>],
    num_candidates: u32,
) -> f64 {
    let searcher = Searcher::new(dir.to_path_buf());
    let mut total = 0.0;
    for q in queries {
        let mut truth: Vec<(&str, f64)> = live
            .iter()
            .map(|(id, v)| (id.as_str(), cos(q, v)))
            .collect();
        truth.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());
        let truth: std::collections::HashSet<&str> =
            truth[..10].iter().map(|(id, _)| *id).collect();
        let q: SearchQuery = serde_json::from_value(serde_json::json!({
            "query_text": "",
            "max_results": 10,
            "knn": {"field": "emb", "vector": q, "k": 10, "num_candidates": num_candidates},
        }))
        .unwrap();
        let r = searcher.search(ns, m, &q, Some(&m.tombstones)).unwrap();
        total += r
            .results
            .iter()
            .filter(|d| truth.contains(d.doc_id.0.as_str()))
            .count() as f64
            / 10.0;
    }
    total / queries.len() as f64
}

/// Flushes of 10,000 docs (64-d, 256 overlapping centres; each input
/// large enough to offer centroids) with a layout key `k` unrelated to the
/// vectors and to arrival.
///
/// - `clustered == false`: main's normal merge (layout off, `full`, one
///   output seeded from the inputs' postings), after the same flushes.
/// - `clustered == true`: 4 flushes are cut by the clustered kernel into 4
///   key-range outputs (L1); then `rewrites` times one more full-range
///   flush lands and everything is rewritten into the next level with a
///   different output count (3, 5, 4, ...), so every rewrite re-cuts every
///   segment across outputs, as levelled merges of overlapping ranges do.
///
/// Returns (segments, recall at the 5% floor, recall at 50 candidates, the
/// last clustered merge's build counts).
fn knn_after_merges(
    clustered: bool,
    rewrites: usize,
    seed: u64,
    queries: &[Vec<f32>],
) -> (usize, f64, f64, Option<kosha_write::VectorSeeding>) {
    use kosha_write::layout_compaction::{PlanKind, PlanLayout};
    columnar();
    let dir = temp_dir(&format!("knn-rw-{clustered}-{rewrites}-{seed}"));
    let ns = NamespaceId("kv".into());
    let mut p = policy(if clustered {
        LayoutPolicy::on()
    } else {
        LayoutPolicy::off()
    });
    p.max_mergeable_docs = 0;
    p.max_merged_segment_bytes = 0;
    let idx = Indexer::new(dir.clone())
        .with_wal(false)
        .with_max_concurrent_flush_writers(1)
        .with_compaction_policy(p.clone());
    if clustered {
        idx.set_initial_schema(&ns, layout_schema(&["k"])).unwrap();
    }
    let centres = vcentres();
    let mut rng = XorShift(0x1234_5678 ^ seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let mut live: Vec<(String, Vec<f32>)> = Vec::new();
    let flush_docs = 10_000u64;
    let mut flushed = 0u64;
    let mut flush = |idx: &Indexer, live: &mut Vec<(String, Vec<f32>)>, rng: &mut XorShift| {
        let docs: Vec<Document> = (0..flush_docs)
            .map(|i| {
                let id = flushed * flush_docs + i;
                let v = mixture_point(&centres, rng);
                live.push((format!("d{id}"), v.clone()));
                Document {
                    id: DocumentId(format!("d{id}")),
                    fields: vec![
                        Field::text("body", format!("doc {id}")),
                        Field::keyword("k", format!("k{:05}", (rng.unit() * 100_000.0) as u32)),
                        Field::vector("emb", v),
                    ],
                }
            })
            .collect();
        flushed += 1;
        idx.index_documents(ns.clone(), docs).unwrap();
        idx.flush_namespace(&ns).unwrap();
    };
    for _ in 0..4 {
        flush(&idx, &mut live, &mut rng);
    }
    let mut seeding = None;
    if clustered {
        let outputs = [4u64, 3, 5, 4, 3, 5];
        for step in 0..=rewrites {
            if step > 0 {
                flush(&idx, &mut live, &mut rng);
            }
            let level = step as u8 + 1;
            let m = idx.manifest(&ns).unwrap();
            let epoch = m.schema.as_ref().unwrap().layout.as_ref().unwrap().epoch;
            let total: u64 = m.segments.iter().filter_map(|e| e.size_bytes).sum();
            let plan = kosha_write::MergePlan {
                inputs: m.segments.clone(),
                layout: Some(PlanLayout {
                    kind: PlanKind::Merge,
                    epoch,
                    target_level: level,
                    target_bytes: total / outputs[step % outputs.len()] + 1,
                    bulk: None,
                }),
            };
            let r = idx.compact_planned(&ns, &plan).unwrap();
            assert!(r.merged);
            seeding = r.vector_seeding;
            let m = idx.manifest(&ns).unwrap();
            assert!(m
                .segments
                .iter()
                .all(|e| e.level.as_ref().is_some_and(|t| t.level == level)));
        }
    } else {
        for _ in 0..rewrites {
            flush(&idx, &mut live, &mut rng);
        }
        let r = idx
            .compact_namespace_with_options(
                &ns,
                CompactOptions::full().with_vector_index(kosha_segment::VectorCompactionMode::Lire),
            )
            .unwrap();
        assert!(r.merged);
    }
    let m = idx.manifest(&ns).unwrap();
    let floor = knn_recall(&dir, &ns, &m, &live, queries, 1);
    let wide = knn_recall(&dir, &ns, &m, &live, queries, 50);
    let _ = std::fs::remove_dir_all(&dir);
    (m.segments.len(), floor, wide, seeding)
}

/// diag-layout-knn-recall: a clustered merge builds each output's vector
/// index from the contributors' centroids (every vector at its exact
/// nearest, refined), not from their postings' memberships. With a key
/// unrelated to the vectors, recall after 1 + 3 successive clustered
/// rewrites stays within noise of main's normal merge of the same data
/// (and no output takes another path).
#[test]
fn clustered_rewrites_keep_knn_recall_of_a_normal_merge() {
    let mut qrng = XorShift(0xABCD_EF01);
    let centres = vcentres();
    let queries: Vec<Vec<f32>> = (0..150)
        .map(|_| mixture_point(&centres, &mut qrng))
        .collect();
    let datasets = 2u64;
    let (mut main_floor, mut main_wide, mut c_floor, mut c_wide) = (0.0, 0.0, 0.0, 0.0);
    for seed in 0..datasets {
        let (n, f, w, _) = knn_after_merges(false, 3, seed, &queries);
        assert_eq!(n, 1);
        main_floor += f;
        main_wide += w;
        let (n, f, w, s) = knn_after_merges(true, 3, seed, &queries);
        assert!(n >= 3);
        let s = s.expect("clustered merges report their vector builds");
        assert!(
            s.centroids >= 3 && s.other == 0,
            "every output built from centroids: {s:?}"
        );
        c_floor += f;
        c_wide += w;
    }
    let d = datasets as f64;
    let (main_floor, main_wide, c_floor, c_wide) =
        (main_floor / d, main_wide / d, c_floor / d, c_wide / d);
    eprintln!(
        "recall@10 floor / 50 candidates: main normal merge {main_floor:.4} / {main_wide:.4}; \
         clustered after 1 + 3 rewrites {c_floor:.4} / {c_wide:.4}"
    );
    // Noise: 2 datasets x 150 queries; two clusterings of the same data
    // differ by about a point of recall@10.
    let noise = 0.02;
    assert!(
        c_floor >= main_floor - noise,
        "floor: clustered {c_floor:.4} vs main {main_floor:.4}"
    );
    assert!(
        c_wide >= main_wide - noise,
        "50 candidates: clustered {c_wide:.4} vs main {main_wide:.4}"
    );
}
