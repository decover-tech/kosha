//! G3 phase A: manifest-level clustering-key bounds (`ManifestEntry::key_bounds`)
//! prune segments before their footer is read or the segment opened, and
//! never change an answer.
//!
//! Every test builds real columnar segments, then searches the same data
//! twice: once with each entry's key bounds recorded from its footer (as a
//! flush or compaction of a namespace with a declared `layout` does), once
//! with them stripped (today's manifest). Hits, totals, scores and
//! aggregations must be identical; only the segments opened may differ.

use super::*;
use std::collections::{HashMap, HashSet};

struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 17
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

const KEYS: &[&str] = &["cat", "n", "f", "d", "tag"];
const SEGMENTS: usize = 12;
const DOCS: usize = 20;
const BASE_DAY_MS: i64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z
const DAY_MS: i64 = 86_400_000;

fn iso(ms: i64) -> String {
    kosha_core::datetime::format_epoch_millis(ms)
}

/// The segment a document of `seg` draws its key values from: itself when
/// the data is clustered, a random one otherwise.
fn doc_fields(rng: &mut Lcg, seg: usize, d: usize, clustered: bool) -> Vec<Field> {
    let home = if clustered {
        seg as i64
    } else {
        rng.below(SEGMENTS as u64) as i64
    };
    let mut fields = vec![Field::text(
        "body",
        if d.is_multiple_of(3) {
            "alpha beta"
        } else {
            "alpha gamma"
        },
    )];
    if !rng.chance(10) {
        let cat = format!("c{:02}", home * 3 + rng.below(3) as i64);
        // One segment holds a list value, whose elements min/max do not
        // bound: it must never be pruned on `cat`.
        if seg == 5 && d == 0 {
            fields.push(Field::keyword("cat", format!("[\"{cat}\", \"c99\"]")));
        } else {
            fields.push(Field::keyword("cat", cat));
        }
    }
    if !rng.chance(10) {
        fields.push(Field::integer("n", home * 100 + rng.below(100) as i64));
    }
    if !rng.chance(10) {
        let f = home as f64 + rng.below(100) as f64 / 128.0;
        fields.push(Field::float_val("f", f));
    }
    if !rng.chance(10) {
        let ms = BASE_DAY_MS + home * DAY_MS + rng.below(DAY_MS as u64) as i64;
        fields.push(Field::date_val("d", iso(ms)));
    }
    // `tag` and `tag.keyword` are distinct columns with distinct values: a
    // filter on `tag.keyword` must resolve to its own column, not `tag`'s.
    if rng.chance(70) {
        fields.push(Field::keyword("tag", format!("t{:02}", home)));
    }
    if seg.is_multiple_of(2) && rng.chance(50) {
        fields.push(Field::keyword("tag.keyword", format!("k{:02}", home)));
    }
    // A non-key column: never pruned at manifest level.
    fields.push(Field::keyword("g", format!("g{}", rng.below(4))));
    fields
}

struct Corpus {
    root: std::path::PathBuf,
    ns: NamespaceId,
    with_bounds: Manifest,
    without_bounds: Manifest,
    tombstones: HashMap<SegmentId, HashSet<u32>>,
}

impl Drop for Corpus {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn build(tag: &str, seed: u64, clustered: bool) -> Corpus {
    let root = std::env::temp_dir().join(format!(
        "kosha-q-key-bounds-{tag}-{seed}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let ns = NamespaceId("kb".into());
    let mut rng = Lcg(seed);
    let keys: Vec<String> = KEYS.iter().map(|k| k.to_string()).collect();
    let mut with = Vec::new();
    let mut without = Vec::new();
    let mut tombstones: HashMap<SegmentId, HashSet<u32>> = HashMap::new();
    for s in 0..SEGMENTS {
        let id = SegmentId(format!("seg-{s:03}"));
        let mut w = SegmentWriter::new(id.clone(), root.join(&ns.0).join(&id.0))
            .with_filters_write_version(if s == 7 { 2 } else { 3 });
        for d in 0..DOCS {
            w.add_document(
                DocumentId(format!("s{s}-d{d}")),
                doc_fields(&mut rng, s, d, clustered),
            );
            if rng.chance(15) {
                tombstones.entry(id.clone()).or_default().insert(d as u32);
            }
        }
        let footer = w.finalize(Bm25Params::default()).unwrap();
        let entry = ManifestEntry::from_footer(&footer, "@timestamp");
        assert!(entry.key_bounds.is_none(), "from_footer alone records none");
        without.push(entry.clone());
        let entry = entry.with_key_bounds(&footer, &keys);
        assert!(
            entry.key_bounds.is_some(),
            "columnar segment records bounds"
        );
        with.push(entry);
    }
    let manifest = |segments| Manifest {
        version: 1,
        segments,
        ..Default::default()
    };
    Corpus {
        root,
        ns,
        with_bounds: manifest(with),
        without_bounds: manifest(without),
        tombstones,
    }
}

fn leaf(rng: &mut Lcg) -> serde_json::Value {
    use serde_json::json;
    let seg = rng.below(SEGMENTS as u64 + 2) as i64 - 1; // may fall outside the data
    match rng.below(14) {
        0 => json!({"term": {"cat": format!("c{:02}", seg * 3 + rng.below(3) as i64)}}),
        1 => json!({"term": {"cat.keyword": format!("c{:02}", seg * 3)}}),
        2 => {
            json!({"terms": {"cat": [format!("c{:02}", seg * 3), "c99", format!("c{:02}", rng.below(40))]}})
        }
        3 => json!({"term": {"n": (seg * 100 + rng.below(100) as i64).to_string()}}),
        // Wrong-type values on a numeric key never prune.
        4 => json!({"term": {"n": (["abc", "5.5", " 7 "][rng.below(3) as usize])}}),
        5 => {
            json!({"range": {"n": {"gte": (seg * 100).to_string(), "lt": (seg * 100 + 1 + rng.below(250) as i64).to_string()}}})
        }
        6 => json!({"range": {"f": {"gt": seg.to_string(), "lte": format!("{}.5", seg)}}}),
        7 => json!({"term": {"f": format!("{}", seg as f64 + rng.below(100) as f64 / 128.0)}}),
        8 => {
            json!({"range": {"d": {"gte": iso(BASE_DAY_MS + seg * DAY_MS), "lt": iso(BASE_DAY_MS + (seg + 1) * DAY_MS)}}})
        }
        9 => json!({"term": {"tag": format!("t{:02}", seg)}}),
        10 => json!({"term": {"tag.keyword": format!("k{:02}", seg)}}),
        11 => json!({"term": {"g": format!("g{}", rng.below(5))}}),
        12 => {
            json!({"range": {"cat": {"gte": format!("c{:02}", seg * 3), "lte": format!("c{:02}", seg * 3 + 5)}}})
        }
        _ => json!({"prefix": {"cat": {"value": format!("c{}", rng.below(3))}}}),
    }
}

fn filter(rng: &mut Lcg, depth: u32) -> serde_json::Value {
    use serde_json::json;
    if depth == 0 || rng.chance(40) {
        return leaf(rng);
    }
    let mut kids = |n: u64| -> Vec<serde_json::Value> {
        (0..rng.below(n)).map(|_| filter(rng, depth - 1)).collect()
    };
    let must = kids(3);
    let should = kids(3);
    let must_not = kids(2);
    let msm = if should.is_empty() {
        0
    } else {
        rng.below(should.len() as u64 + 1)
    };
    json!({"bool": {"must": must, "should": should, "must_not": must_not,
                    "minimum_should_match": msm}})
}

/// The answer: total, every hit in order with its score (all fit in one
/// page) and aggregations. Key-bound prunes do not trigger the #702 rule
/// that switches BM25 to segment-level statistics, so lexical scores and
/// order are identical too.
fn summary(r: &SearchResult, _lexical: bool) -> String {
    let hits: Vec<String> = r
        .results
        .iter()
        .map(|d| format!("{}:{:.6}", d.doc_id.0, d.score))
        .collect();
    let aggs = r
        .aggregations
        .as_ref()
        .map(|a| {
            let v = serde_json::to_value(a).unwrap();
            let sorted: std::collections::BTreeMap<String, serde_json::Value> =
                serde_json::from_value(v).unwrap();
            serde_json::to_string(&sorted).unwrap()
        })
        .unwrap_or_default();
    format!("{} {hits:?} {aggs}", r.total_hits)
}

fn query(rng: &mut Lcg, filter: serde_json::Value) -> (SearchQuery, bool) {
    let lexical = rng.chance(30);
    query_with(filter, lexical)
}

fn query_with(filter: serde_json::Value, lexical: bool) -> (SearchQuery, bool) {
    let q = serde_json::from_value(serde_json::json!({
        "query_text": if lexical { "alpha" } else { "" },
        "max_results": 500,
        "exact_total_hits": true,
        "sort": if lexical { serde_json::json!([]) } else { serde_json::json!([{"_id": {"order": "asc"}}]) },
        "filter": filter,
        "aggs": {"cats": {"terms": {"field": "g"}}, "ns": {"value_count": {"field": "n"}}},
    }))
    .unwrap();
    (q, lexical)
}

fn opened(stats: &SearchPhaseStats) -> usize {
    stats.open_cold + stats.open_cached
}

/// Random data (clustered and not), random filters (bool nesting, wrong
/// types, list values, `.keyword` names, non-key fields, pattern clauses),
/// random tombstones: the answer with manifest key bounds equals the answer
/// without them, query by query, and the bounds never open more segments.
#[test]
fn key_bounds_never_change_an_answer() {
    let mut pruned_total = 0usize;
    for (seed, clustered) in [(1u64, true), (2, false), (3, true), (4, false)] {
        let corpus = build("eq", seed, clustered);
        let mut rng = Lcg(seed * 7919);
        for case in 0..150 {
            let f = filter(&mut rng, 2);
            let (q, lexical) = query(&mut rng, f.clone());
            let tombstones = (case % 2 == 0).then_some(&corpus.tombstones);
            let (want, want_stats) = Searcher::new(corpus.root.clone())
                .search_with_stats(&corpus.ns, &corpus.without_bounds, &q, tombstones)
                .unwrap();
            let (got, got_stats) = Searcher::new(corpus.root.clone())
                .search_with_stats(&corpus.ns, &corpus.with_bounds, &q, tombstones)
                .unwrap();
            assert_eq!(
                summary(&got, lexical),
                summary(&want, lexical),
                "seed {seed} case {case} filter {f}"
            );
            assert!(
                opened(&got_stats) <= opened(&want_stats),
                "seed {seed} case {case}: bounds opened more segments ({} > {}) for {f}",
                opened(&got_stats),
                opened(&want_stats)
            );
            pruned_total += got_stats.segments_pruned_by_range;
        }
    }
    assert!(pruned_total > 0, "the random filters never pruned: vacuous");
}

/// On clustered data a filter on a declared key opens only the segments
/// whose bounds admit it. Every other segment directory is deleted from
/// disk first, so a single open (or footer read) of one of them fails the
/// search: the prune happens before the footer.
#[test]
fn key_bounds_prune_clustered_segments_before_the_footer() {
    let corpus = build("open", 11, true);
    let target = 4i64;
    let cases = [
        serde_json::json!({"range": {"n": {"gte": (target * 100).to_string(), "lt": (target * 100 + 100).to_string()}}}),
        serde_json::json!({"term": {"tag": format!("t{target:02}")}}),
        serde_json::json!({"terms": {"cat": [format!("c{:02}", target * 3), format!("c{:02}", target * 3 + 2)]}}),
        serde_json::json!({"range": {"d": {"gte": iso(BASE_DAY_MS + target * DAY_MS), "lt": iso(BASE_DAY_MS + (target + 1) * DAY_MS)}}}),
        serde_json::json!({"bool": {"must": [{"term": {"g": "g1"}}, {"range": {"f": {"gte": target.to_string(), "lt": format!("{}.99", target)}}}]}}),
    ];
    // Segment-scoped BM25 statistics: a query scored with namespace
    // statistics reads every segment's footer (and the postings of those
    // that may hold its terms) for `N`, `avgdl` and `df`, pruned or not, so
    // its scores match today's (covered by
    // `key_bounds_never_change_an_answer`); it still never opens a pruned
    // segment for scoring. Without namespace statistics nothing of a
    // pruned segment is read, which is what deleting them proves here.
    let mut expected = Vec::new();
    for f in &cases {
        let (mut q, lexical) = query_with(f.clone(), false);
        q.bm25_params.stats = Some(kosha_core::Bm25StatsScope::Segment);
        let (want, want_stats) = Searcher::new(corpus.root.clone())
            .search_with_stats(&corpus.ns, &corpus.without_bounds, &q, None)
            .unwrap();
        assert!(want.total_hits > 0, "vacuous case {f}");
        expected.push((q, lexical, summary(&want, lexical), opened(&want_stats)));
    }
    // Remove every segment but the target and the list-holding one (seg 5,
    // which can never be pruned on `cat`).
    for entry in &corpus.with_bounds.segments {
        let s: i64 = entry.segment_id.0[4..].parse().unwrap();
        if s != target && s != 5 {
            std::fs::remove_dir_all(corpus.root.join(&corpus.ns.0).join(&entry.segment_id.0))
                .unwrap();
        }
    }
    for (i, (q, lexical, want, opened_without)) in expected.iter().enumerate() {
        let (got, stats) = Searcher::new(corpus.root.clone())
            .search_with_stats(&corpus.ns, &corpus.with_bounds, q, None)
            .unwrap_or_else(|e| panic!("case {i}: a pruned segment was opened: {e}"));
        assert_eq!(&summary(&got, *lexical), want, "case {i}");
        assert!(
            stats.segments_pruned_by_range >= SEGMENTS - 2,
            "case {i}: pruned {}",
            stats.segments_pruned_by_range
        );
        assert!(opened(&stats) <= 2, "case {i}: opened {}", opened(&stats));
        assert!(
            opened(&stats) <= *opened_without,
            "case {i}: opened {} > {opened_without}",
            opened(&stats)
        );
        // Today's manifest needs every segment's footer to decide, and the
        // footers of the deleted segments are gone.
        assert!(
            Searcher::new(corpus.root.clone())
                .search(&corpus.ns, &corpus.without_bounds, q, None)
                .is_err(),
            "case {i}: the manifest without bounds answered without footers"
        );
    }
}

/// A manifest mixing entries with and without bounds (segments written
/// before the layout was declared, or by an older binary) answers exactly
/// as the manifest without any: entries without bounds are always kept.
#[test]
fn mixed_old_and_new_entries_answer_identically() {
    let corpus = build("mixed", 21, true);
    let mut mixed = corpus.with_bounds.clone();
    for entry in mixed.segments.iter_mut().step_by(2) {
        entry.key_bounds = None;
    }
    // The old binary's JSON (no `ck`) still parses.
    let old_json = serde_json::to_string(&corpus.without_bounds).unwrap();
    assert!(!old_json.contains("\"ck\""));
    let reparsed: Manifest = serde_json::from_str(&old_json).unwrap();
    assert!(reparsed.segments.iter().all(|e| e.key_bounds.is_none()));
    let mut rng = Lcg(77);
    let mut pruned = 0;
    for case in 0..120 {
        let f = filter(&mut rng, 2);
        let (q, lexical) = query(&mut rng, f.clone());
        let want = Searcher::new(corpus.root.clone())
            .search(&corpus.ns, &reparsed, &q, Some(&corpus.tombstones))
            .unwrap();
        let (got, stats) = Searcher::new(corpus.root.clone())
            .search_with_stats(&corpus.ns, &mixed, &q, Some(&corpus.tombstones))
            .unwrap();
        assert_eq!(
            summary(&got, lexical),
            summary(&want, lexical),
            "case {case} filter {f}"
        );
        pruned += stats.segments_pruned_by_range;
    }
    assert!(pruned > 0, "vacuous");
}

/// A segment opened because its bounds admit the filter, but holding no
/// matching document, is reported as a wasted open (learned-key evidence).
#[test]
fn wasted_opens_are_counted() {
    let root = std::env::temp_dir().join(format!("kosha-q-wasted-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let ns = NamespaceId("w".into());
    let mut entries = Vec::new();
    for (s, values) in [(0, [1i64, 10]), (1, [4, 4])] {
        let id = SegmentId(format!("w{s}"));
        let mut w = SegmentWriter::new(id.clone(), root.join(&ns.0).join(&id.0))
            .with_filters_write_version(3);
        for (d, v) in values.iter().enumerate() {
            w.add_document(
                DocumentId(format!("{s}-{d}")),
                vec![Field::text("body", "x"), Field::integer("n", *v)],
            );
        }
        let footer = w.finalize(Bm25Params::default()).unwrap();
        entries.push(ManifestEntry::from_footer(&footer, "@timestamp"));
    }
    let m = Manifest {
        version: 1,
        segments: entries,
        ..Default::default()
    };
    let q: SearchQuery = serde_json::from_value(serde_json::json!({
        "query_text": "", "max_results": 10, "exact_total_hits": true,
        "filter": {"range": {"n": {"gte": "3", "lte": "5"}}}}))
    .unwrap();
    let (res, stats) = Searcher::new(root.clone())
        .search_with_stats(&ns, &m, &q, None)
        .unwrap();
    assert_eq!(res.total_hits, 2);
    assert_eq!(stats.segments_opened_no_filter_match, 1);
    let _ = std::fs::remove_dir_all(&root);
}

/// Edge values under declared keys: one field holding the string "5" and
/// the integer 5 in the same segment (a string and an integer column),
/// non-ASCII and over-length (> 64 B, so no recorded bound) strings, and
/// UUID-like values whose min starts with a digit and max with a letter
/// (min/max alone cannot rule out list values; the column's `no_lists`
/// flag does). Every filter answers as without bounds, scores included.
#[test]
fn edge_values_answer_identically() {
    let root = std::env::temp_dir().join(format!("kosha-q-kb-edge-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let ns = NamespaceId("edge".into());
    let keys: Vec<String> = ["mix", "s", "u"].iter().map(|k| k.to_string()).collect();
    let long = |c: char| c.to_string().repeat(70);
    let segments: Vec<Vec<Vec<Field>>> = vec![
        vec![
            vec![
                Field::keyword("mix", "5"),
                Field::keyword("s", "été"),
                Field::keyword("u", "0a1b-c"),
            ],
            vec![
                Field::integer("mix", 5),
                Field::keyword("s", "日本"),
                Field::keyword("u", "9f00-a"),
            ],
            vec![
                Field::integer("mix", 7),
                Field::keyword("s", long('z')),
                Field::keyword("u", "ab12-z"),
            ],
        ],
        vec![
            vec![
                Field::keyword("mix", "x"),
                Field::keyword("s", "abc"),
                Field::keyword("u", "c0de-1"),
            ],
            vec![
                Field::integer("mix", 50),
                Field::keyword("s", "abd"),
                Field::keyword("u", "f00d-2"),
            ],
        ],
        vec![
            vec![
                Field::integer("mix", 100),
                Field::keyword("s", long('a')),
                Field::keyword("u", "1234-x"),
            ],
            vec![
                Field::integer("mix", 200),
                Field::keyword("s", "émile 🙂"),
                Field::keyword("u", "dead-y"),
            ],
        ],
    ];
    let mut with = Vec::new();
    let mut without = Vec::new();
    for (s, docs) in segments.into_iter().enumerate() {
        let id = SegmentId(format!("e{s}"));
        let mut w = SegmentWriter::new(id.clone(), root.join(&ns.0).join(&id.0))
            .with_filters_write_version(3);
        for (d, mut fields) in docs.into_iter().enumerate() {
            fields.push(Field::text("body", "alpha"));
            w.add_document(DocumentId(format!("e{s}-{d}")), fields);
        }
        let footer = w.finalize(Bm25Params::default()).unwrap();
        let entry = ManifestEntry::from_footer(&footer, "@timestamp");
        without.push(entry.clone());
        with.push(entry.with_key_bounds(&footer, &keys));
    }
    // Segment 1's `u` (c0de-1..f00d-2) is list-free by its bounds; segment
    // 0's (0a1b-c..ab12-z) and 2's (1234-x..dead-y) are not (a digit and a
    // lowercase letter straddle `[`), and carry the writer's `no_lists`
    // flag instead.
    let u_flag = |e: &ManifestEntry| {
        e.key_bounds
            .as_ref()
            .unwrap()
            .iter()
            .find(|b| b.name == "u")
            .unwrap()
            .stats
            .no_lists
    };
    assert_eq!(
        with.iter().map(u_flag).collect::<Vec<_>>(),
        [true, false, true]
    );
    let manifest = |segments| Manifest {
        version: 1,
        segments,
        ..Default::default()
    };
    let (with, without) = (manifest(with), manifest(without));
    let filters = [
        serde_json::json!({"term": {"mix": "5"}}),
        serde_json::json!({"term": {"mix": "7"}}),
        serde_json::json!({"term": {"mix": "100"}}),
        serde_json::json!({"terms": {"mix": ["x", "200"]}}),
        serde_json::json!({"range": {"mix": {"gte": "6", "lte": "60"}}}),
        serde_json::json!({"range": {"mix": {"gte": "150"}}}),
        serde_json::json!({"term": {"s": "été"}}),
        serde_json::json!({"term": {"s": "日本"}}),
        serde_json::json!({"term": {"s": "émile 🙂"}}),
        serde_json::json!({"term": {"s": long('z')}}),
        serde_json::json!({"term": {"s": long('a')}}),
        serde_json::json!({"term": {"s": "abd"}}),
        serde_json::json!({"range": {"s": {"gte": "é"}}}),
        serde_json::json!({"range": {"s": {"lt": "abd"}}}),
        serde_json::json!({"term": {"u": "ab12-z"}}),
        serde_json::json!({"term": {"u": "dead-y"}}),
        serde_json::json!({"term": {"u": "f00d-2"}}),
        serde_json::json!({"term": {"u": "zzzz"}}),
        serde_json::json!({"terms": {"u": ["0000", "9f00-a"]}}),
    ];
    let mut pruned = 0;
    for f in &filters {
        for lexical in [false, true] {
            let (q, _) = query_with(f.clone(), lexical);
            let want = Searcher::new(root.clone())
                .search(&ns, &without, &q, None)
                .unwrap();
            let (got, stats) = Searcher::new(root.clone())
                .search_with_stats(&ns, &with, &q, None)
                .unwrap();
            assert_eq!(
                summary(&got, lexical),
                summary(&want, lexical),
                "{f} lexical={lexical}"
            );
            pruned += stats.segments_pruned_by_range;
        }
    }
    // "0000" is below every segment's `u` minimum; segments 0 and 2 are
    // pruned on it only thanks to `no_lists`.
    let q: SearchQuery = serde_json::from_value(serde_json::json!({
        "query_text": "", "filter": {"term": {"u": "0000"}}}))
    .unwrap();
    let kept: Vec<bool> = with
        .segments
        .iter()
        .map(|e| !q.manifest_entry_pruned_by_range("@timestamp", e))
        .collect();
    assert_eq!(kept, [false, false, false]);
    assert!(pruned > 0);
    let _ = std::fs::remove_dir_all(&root);
}
