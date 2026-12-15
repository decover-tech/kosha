//! `_id`-ordered filter-only paging ([`crate::IdOrderPlan`]): every page the
//! seek and heap paths serve must equal the general path's, hit for hit
//! (ids, scores, sort values) with the same `total_hits` and relation, and
//! equal a brute-force oracle over the live documents; and the seek's work
//! must be bounded by the page and the count cap, not the rows ahead.

use std::collections::{HashMap, HashSet};

use kosha_core::{
    Bm25Params, DocumentId, Field, Manifest, ManifestEntry, NamespaceId, SearchQuery, SearchResult,
    SegmentId, TotalHitsRelation,
};
use kosha_segment::SegmentWriter;
use serde_json::{json, Value};

use crate::Searcher;

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// One stored document, as the oracle sees it.
#[derive(Clone)]
struct Doc {
    id: String,
    m: String,
    v: i64,
    live: bool,
    /// Holds the `id` field (one `s3` document does not, so no `range` on
    /// `id` passes it).
    has_id: bool,
}

struct Corpus {
    ns: NamespaceId,
    manifest: Manifest,
    docs: Vec<Doc>,
    root: std::path::PathBuf,
}

/// Five segments over one id space:
/// * `s0` columnar (v2), `s1` packed columnar (v3): `id` is an id column, so
///   they seek;
/// * `s2` `filters.bin` (v1): no columns, the heap path;
/// * `s3` columnar, but one document has no `id`: not an id column, the
///   heap path;
/// * `s4` columnar: newer copies of `s0`'s first 300 documents, whose old
///   copies are deleted (tombstones), so the same id lives in two segments
///   and only one copy may be returned.
///
/// `s1` also has every 11th document deleted. Ids are random hex plus a
/// few multi-byte UTF-8 ones, so byte order (the dictionary's, the
/// cursor comparison's) is exercised beyond ASCII.
fn corpus(name: &str) -> Corpus {
    let root = std::env::temp_dir().join(format!("kosha-id-order-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let ns = NamespaceId("ns".into());
    let mut docs = Vec::new();
    let mut entries = Vec::new();
    let mut tombstones: HashMap<SegmentId, HashSet<u32>> = HashMap::new();
    let id_for = |s: u64, d: u64| -> String {
        if d % 97 == 5 {
            format!("é{:08x}", mix(s << 32 | d) as u32)
        } else {
            format!("{:012x}", mix(s << 32 | d) >> 16)
        }
    };
    let specs: [(u64, u32, u64); 5] = [
        (0, 2, 1500),
        (1, 3, 1500),
        (2, 1, 800),
        (3, 2, 800),
        (4, 2, 300),
    ];
    for (s, version, count) in specs {
        let seg = SegmentId(format!("s{s}"));
        let mut w = SegmentWriter::new(seg.clone(), root.join(&ns.0).join(&seg.0))
            .with_filters_write_version(version);
        let mut dead = HashSet::new();
        for d in 0..count {
            // `s4` re-writes `s0`'s first 300 ids.
            let id = if s == 4 { id_for(0, d) } else { id_for(s, d) };
            let m = format!("m{}", mix(d ^ s) % 3);
            let mut fields = vec![
                Field::keyword("m", m.clone()),
                Field::integer("v", (d % 50) as i64),
            ];
            let has_id = !(s == 3 && d == 7);
            if has_id {
                fields.push(Field::keyword("id", id.clone()));
            }
            w.add_document(DocumentId(id.clone()), fields);
            let deleted = (s == 0 && d < 300) || (s == 1 && d % 11 == 0);
            if deleted {
                dead.insert(d as u32);
            }
            docs.push(Doc {
                id,
                m,
                v: (d % 50) as i64,
                live: !deleted,
                has_id,
            });
        }
        w.finalize(Bm25Params::default()).unwrap();
        if !dead.is_empty() {
            tombstones.insert(seg.clone(), dead);
        }
        entries.push(ManifestEntry {
            segment_id: seg,
            doc_count: count as u32,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        });
    }
    let manifest = Manifest {
        version: 1,
        segments: entries,
        tombstones,
        ..Default::default()
    };
    Corpus {
        ns,
        manifest,
        docs,
        root,
    }
}

impl Drop for Corpus {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn query(body: Value) -> SearchQuery {
    serde_json::from_value(body).unwrap()
}

/// What a page is compared on: every hit's id, score bits, sort values and
/// returned fields, plus the total and its relation.
type Page = (Vec<(String, u64, Value, Value)>, usize, TotalHitsRelation);

fn page_of(r: &SearchResult) -> Page {
    (
        r.results
            .iter()
            .map(|h| {
                (
                    h.doc_id.0.clone(),
                    h.score.to_bits(),
                    serde_json::to_value(&h.sort).unwrap(),
                    serde_json::to_value(&h.fields).unwrap(),
                )
            })
            .collect(),
        r.total_hits,
        r.total_hits_relation,
    )
}

/// The oracle: live documents passing `pass`, in `_id` order.
fn oracle(c: &Corpus, pass: &dyn Fn(&Doc) -> bool, desc: bool) -> Vec<String> {
    let mut ids: Vec<String> = c
        .docs
        .iter()
        .filter(|d| d.live && pass(d))
        .map(|d| d.id.clone())
        .collect();
    ids.sort();
    if desc {
        ids.reverse();
    }
    ids
}

fn sorted_live_ids(c: &Corpus) -> Vec<String> {
    oracle(c, &|_| true, false)
}

struct Case {
    label: String,
    body: Value,
    /// Live documents the filter passes (before the cursor).
    pass: Box<dyn Fn(&Doc) -> bool>,
    desc: bool,
    cursor: Option<String>,
    from: usize,
    size: usize,
    cap: Option<usize>,
    exact: bool,
}

fn cases(c: &Corpus) -> Vec<Case> {
    let ids = sorted_live_ids(c);
    let n = ids.len();
    // Cursors: before everything, the first id, mid-run, an id that is
    // deleted (lives only in a tombstoned copy), the last id, past the end.
    let deleted = c
        .docs
        .iter()
        .find(|d| !d.live && !ids.contains(&d.id))
        .unwrap()
        .id
        .clone();
    let cursors: Vec<String> = vec![
        String::new(),
        ids[0].clone(),
        ids[n / 3].clone(),
        ids[n / 2].clone() + "0",
        deleted,
        ids[n - 2].clone(),
        ids[n - 1].clone(),
        "\u{10FFFF}".to_string(),
    ];
    let mut out = Vec::new();
    for size in [1usize, 7, 250, 5000] {
        for cur in &cursors {
            for desc in [false, true] {
                let order = if desc { "desc" } else { "asc" };
                let sort = json!([{"_id": {"order": order}}]);
                let after = move |id: &str, cur: &str| if desc { id < cur } else { id > cur };
                let (c1, c2) = (cur.clone(), cur.clone());
                // The port's shape: the cursor in the filter.
                let op = if desc { "lt" } else { "gt" };
                out.push(Case {
                    label: format!("range {op} {cur:?} {order} size {size}"),
                    body: json!({"query_text": "", "max_results": size, "sort": sort,
                                 "filter": {"range": {"id": {op: cur}}}}),
                    pass: Box::new(move |d| d.has_id && after(&d.id, &c1)),
                    desc,
                    cursor: None,
                    from: 0,
                    size,
                    cap: None,
                    exact: false,
                });
                // The rest of the filter beside the range, as `and_` builds it.
                out.push(Case {
                    label: format!("bool term+range {op} {cur:?} {order} size {size}"),
                    body: json!({"query_text": "", "max_results": size, "sort": sort,
                                 "filter": {"bool": {"must": [
                                     {"term": {"m": "m1"}},
                                     {"range": {"id": {op: cur}}}]}}}),
                    pass: Box::new(move |d| d.has_id && d.m == "m1" && after(&d.id, &c2)),
                    desc,
                    cursor: None,
                    from: 0,
                    size,
                    cap: None,
                    exact: false,
                });
                // OpenSearch's shape: the cursor in `search_after`.
                out.push(Case {
                    label: format!("search_after {cur:?} {order} size {size}"),
                    body: json!({"query_text": "", "max_results": size, "sort": sort,
                                 "filter": {"match_all": {}}, "search_after": [cur]}),
                    pass: Box::new(|_| true),
                    desc,
                    cursor: Some(cur.clone()),
                    from: 0,
                    size,
                    cap: None,
                    exact: false,
                });
            }
        }
    }
    let (lo, hi) = (ids[n / 5].clone(), ids[4 * n / 5].clone());
    // The port's real body: `source_includes` (`id` plus attributes), and
    // `and_(user filter, id > cursor)` where the user filter can hold a
    // range of its own ahead of the cursor's (a numeric `v` range, a string
    // `m` range: neither is an id column, so the seek must try `id` next).
    // A very selective rest (`v` = one value of 50) takes the rest-driven
    // count; `m1` (a third) and the plain range take the walk.
    for cur in [String::new(), ids[n / 3].clone(), ids[n - 3].clone()] {
        for desc in [false, true] {
            let order = if desc { "desc" } else { "asc" };
            let op = if desc { "lt" } else { "gt" };
            let after = move |id: &str, cur: &str| if desc { id < cur } else { id > cur };
            for size in [5usize, 1000] {
                let c1 = cur.clone();
                out.push(Case {
                    label: format!("v range ahead of id {op} {cur:?} {order} size {size}"),
                    body: json!({"query_text": "", "max_results": size, "sort": [{"_id": {"order": order}}],
                                 "source_includes": ["id", "m"],
                                 "filter": {"bool": {"must": [
                                     {"range": {"v": {"gte": "10"}}},
                                     {"range": {"id": {op: cur}}}]}}}),
                    pass: Box::new(move |d| d.has_id && d.v >= 10 && after(&d.id, &c1)),
                    desc,
                    cursor: None,
                    from: 0,
                    size,
                    cap: None,
                    exact: false,
                });
                let c2 = cur.clone();
                out.push(Case {
                    label: format!("m range ahead of id {op} {cur:?} {order} size {size}"),
                    body: json!({"query_text": "", "max_results": size, "sort": [{"_id": {"order": order}}],
                                 "source_includes": ["id", "m", "v"],
                                 "filter": {"bool": {"must": [
                                     {"range": {"m": {"gte": "m1"}}},
                                     {"range": {"id": {op: cur}}}]}}}),
                    pass: Box::new(move |d| d.has_id && d.m.as_str() >= "m1" && after(&d.id, &c2)),
                    desc,
                    cursor: None,
                    from: 0,
                    size,
                    cap: None,
                    exact: false,
                });
                // Selective rest with a `search_after` cursor: the
                // rest-driven count must still page after the cursor.
                let lo3 = ids[n / 10].clone();
                let l3 = lo3.clone();
                out.push(Case {
                    label: format!("selective rest + search_after {cur:?} {order} size {size}"),
                    body: json!({"query_text": "", "max_results": size, "sort": [{"_id": {"order": order}}],
                                 "filter": {"bool": {"must": [
                                     {"term": {"v": "7"}},
                                     {"range": {"id": {"gte": lo3}}}]}},
                                 "search_after": [cur]}),
                    pass: Box::new(move |d| d.has_id && d.v == 7 && d.id >= l3),
                    desc,
                    cursor: Some(cur.clone()),
                    from: 0,
                    size,
                    cap: None,
                    exact: false,
                });
                let c3 = cur.clone();
                out.push(Case {
                    label: format!("selective rest v=7 {op} {cur:?} {order} size {size}"),
                    body: json!({"query_text": "", "max_results": size, "sort": [{"_id": {"order": order}}],
                                 "source_includes": ["id"],
                                 "filter": {"bool": {"must": [
                                     {"term": {"v": "7"}},
                                     {"range": {"id": {op: cur}}}]}}}),
                    pass: Box::new(move |d| d.has_id && d.v == 7 && after(&d.id, &c3)),
                    desc,
                    cursor: None,
                    from: 0,
                    size,
                    cap: None,
                    exact: false,
                });
            }
        }
    }
    // One-hit pages from consecutive cursors: whenever the next id lives in
    // the cursor's own segment, that segment alone fills the page, so a
    // segment that handed back its cursor document would come up short.
    for (i, at) in ids.iter().enumerate().skip(n / 2).take(40) {
        for desc in [false, true] {
            let order = if desc { "desc" } else { "asc" };
            let l = lo.clone();
            out.push(Case {
                label: format!("range + search_after at {i} {order} size 1"),
                body: json!({"query_text": "", "max_results": 1,
                             "sort": [{"_id": {"order": order}}],
                             "filter": {"range": {"id": {"gte": lo}}},
                             "search_after": [at]}),
                pass: Box::new(move |d| d.has_id && d.id >= l),
                desc,
                cursor: Some(at.clone()),
                from: 0,
                size: 1,
                cap: None,
                exact: false,
            });
        }
    }
    for desc in [false, true] {
        let order = if desc { "desc" } else { "asc" };
        let sort = json!([{"_id": {"order": order}}]);
        for size in [3usize, 400] {
            let (l, h) = (lo.clone(), hi.clone());
            out.push(Case {
                label: format!("range gte+lt {order} size {size}"),
                body: json!({"query_text": "", "max_results": size, "sort": sort,
                             "filter": {"range": {"id": {"gte": lo, "lt": hi}}}}),
                pass: Box::new(move |d| d.has_id && d.id >= l && d.id < h),
                desc,
                cursor: None,
                from: 0,
                size,
                cap: None,
                exact: false,
            });
            let (l, h) = (lo.clone(), hi.clone());
            out.push(Case {
                label: format!("two must ranges + must_not {order} size {size}"),
                body: json!({"query_text": "", "max_results": size, "sort": sort,
                             "filter": {"bool": {
                                 "must": [{"range": {"id": {"gt": lo}}},
                                          {"range": {"id": {"lte": hi}}}],
                                 "must_not": [{"term": {"m": "m2"}}]}}}),
                pass: Box::new(move |d| d.has_id && d.id > l && d.id <= h && d.m != "m2"),
                desc,
                cursor: None,
                from: 0,
                size,
                cap: None,
                exact: false,
            });
            let h = hi.clone();
            out.push(Case {
                label: format!("bool.filter range + should {order} size {size}"),
                body: json!({"query_text": "", "max_results": size, "sort": sort,
                             "filter": {"bool": {
                                 "filter": [{"range": {"id": {"lte": hi}}}],
                                 "should": [{"term": {"m": "m0"}}, {"term": {"m": "m1"}}]}}}),
                pass: Box::new(move |d| d.has_id && d.id <= h && d.m != "m2"),
                desc,
                cursor: None,
                from: 0,
                size,
                cap: None,
                exact: false,
            });
            // Cursor and range together: the range bounds the count, the
            // cursor only the page.
            let (l, h) = (lo.clone(), hi.clone());
            let mid = ids[n / 2].clone();
            out.push(Case {
                label: format!("range + search_after {order} size {size}"),
                body: json!({"query_text": "", "max_results": size, "sort": sort,
                             "filter": {"range": {"id": {"gte": lo, "lte": hi}}},
                             "search_after": [mid]}),
                pass: Box::new(move |d| d.has_id && d.id >= l && d.id <= h),
                desc,
                cursor: Some(ids[n / 2].clone()),
                from: 0,
                size,
                cap: None,
                exact: false,
            });
            // `from` without a cursor.
            let l = lo.clone();
            out.push(Case {
                label: format!("from 5 {order} size {size}"),
                body: json!({"query_text": "", "max_results": size, "from": 5, "sort": sort,
                             "filter": {"range": {"id": {"gt": lo}}}}),
                pass: Box::new(move |d| d.has_id && d.id > l),
                desc,
                cursor: None,
                from: 5,
                size,
                cap: None,
                exact: false,
            });
            // A small count cap (some segments stop counting) and exact
            // counting (the seek declines).
            for (cap, exact) in [(Some(5usize), false), (Some(1), false), (None, true)] {
                let l = lo.clone();
                let mut body = json!({"query_text": "", "max_results": size, "sort": sort,
                                      "filter": {"range": {"id": {"gt": lo}}}});
                if let Some(cap) = cap {
                    body["total_hits_cap"] = json!(cap);
                }
                if exact {
                    body["exact_total_hits"] = json!(true);
                }
                out.push(Case {
                    label: format!("cap {cap:?} exact {exact} {order} size {size}"),
                    body,
                    pass: Box::new(move |d| d.has_id && d.id > l),
                    desc,
                    cursor: None,
                    from: 0,
                    size,
                    cap,
                    exact,
                });
            }
        }
    }
    out
}

#[test]
fn id_order_pages_equal_the_general_path_and_the_oracle() {
    let c = corpus("equal");
    let fast = Searcher::new(c.root.clone());
    let general = Searcher::new(c.root.clone()).with_id_order_paging(false);
    let mut seeks = 0usize;
    for case in cases(&c) {
        let q = query(case.body.clone());
        let (got, stats) = fast
            .search_with_stats(&c.ns, &c.manifest, &q, None)
            .unwrap();
        let (want, _) = general
            .search_with_stats(&c.ns, &c.manifest, &q, None)
            .unwrap();
        assert_eq!(
            page_of(&got),
            page_of(&want),
            "{}: seek/heap vs general",
            case.label
        );
        seeks += stats.id_order_segments;
        if ["v range", "m range", "selective"]
            .iter()
            .any(|p| case.label.starts_with(p))
        {
            // `s0`, `s1` and `s4` seek on `id` past the non-id range.
            assert_eq!(stats.id_order_segments, 3, "{}: seek used", case.label);
        }

        // The oracle: ids after the cursor, `from` skipped, `size` kept;
        // the total counts every match (the cursor does not narrow it).
        let all = oracle(&c, &*case.pass, case.desc);
        let total = all.len();
        let after: Vec<&String> = all
            .iter()
            .filter(|id| match &case.cursor {
                None => true,
                Some(cur) if case.desc => id.as_str() < cur.as_str(),
                Some(cur) => id.as_str() > cur.as_str(),
            })
            .skip(if case.cursor.is_some() { 0 } else { case.from })
            .take(case.size)
            .collect();
        let ids: Vec<&String> = got.results.iter().map(|h| &h.doc_id.0).collect();
        assert_eq!(ids, after, "{}: page vs oracle", case.label);
        let cap = case.cap.unwrap_or(10_000);
        let want_total = if !case.exact && total > cap {
            (cap, TotalHitsRelation::Gte)
        } else {
            (total, TotalHitsRelation::Eq)
        };
        assert_eq!(
            (got.total_hits, got.total_hits_relation),
            want_total,
            "{}: total vs oracle",
            case.label
        );
    }
    assert!(seeks > 0, "the seek path never ran");
}

/// A whole walk in each shape, page by page with the last id as the next
/// cursor, returns every live document once, in order: the port's
/// `iter_rows` and an OpenSearch `search_after` scan.
#[test]
fn id_order_walks_return_every_live_document_once() {
    let c = corpus("walk");
    let fast = Searcher::new(c.root.clone());
    for desc in [false, true] {
        for shape in ["filter", "search_after"] {
            // The filter walk's `range` on `id` never passes the one
            // document without an `id`.
            let want = oracle(&c, &|d| shape == "search_after" || d.has_id, desc);
            let mut got: Vec<String> = Vec::new();
            let mut cursor: Option<String> = if shape == "filter" {
                Some(if desc {
                    "\u{10FFFF}".into()
                } else {
                    String::new()
                })
            } else {
                None
            };
            loop {
                let order = if desc { "desc" } else { "asc" };
                let mut body = json!({"query_text": "", "max_results": 97,
                                      "sort": [{"_id": {"order": order}}],
                                      "filter": {"match_all": {}}});
                if let Some(cur) = &cursor {
                    if shape == "filter" {
                        let op = if desc { "lt" } else { "gt" };
                        body["filter"] = json!({"range": {"id": {op: cur}}});
                    } else {
                        body["search_after"] = json!([cur]);
                    }
                }
                let r = fast.search(&c.ns, &c.manifest, &query(body), None).unwrap();
                got.extend(r.results.iter().map(|h| h.doc_id.0.clone()));
                if r.results.len() < 97 {
                    break;
                }
                cursor = got.last().cloned();
            }
            assert_eq!(got, want, "{shape} walk, desc {desc}");
        }
    }
}

/// The seek's work per page is the page plus the count cap, wherever the
/// cursor is: the same at the first page as at the last. The general path
/// collects every match after the cursor instead (and the switch that
/// turns the plan off shows no seek work at all).
#[test]
fn id_order_seek_work_is_bounded_by_the_page_not_the_rows_ahead() {
    let c = corpus("bounded");
    let fast = Searcher::new(c.root.clone());
    let ids = sorted_live_ids(&c);
    let (size, cap) = (10usize, 20usize);
    let mut per_page = Vec::new();
    for pos in [0usize, ids.len() / 2, ids.len() - 40] {
        let body = json!({"query_text": "", "max_results": size, "total_hits_cap": cap,
                          "sort": [{"_id": {"order": "asc"}}],
                          "filter": {"range": {"id": {"gt": ids[pos]}}}});
        let (r, stats) = fast
            .search_with_stats(&c.ns, &c.manifest, &query(body.clone()), None)
            .unwrap();
        assert_eq!(r.results.len(), size);
        // `s0`, `s1` and `s4` hold `id` columns.
        assert_eq!(stats.id_order_segments, 3, "at {pos}");
        // Each seeking segment walks at most `cap + 1` live documents plus
        // the deleted ones on the way (`s0`'s and `s1`'s are spread out,
        // under one in four here).
        assert!(
            stats.id_order_docs_visited <= 3 * 2 * (cap + 1),
            "at {pos}: visited {}",
            stats.id_order_docs_visited
        );
        per_page.push(stats.id_order_docs_visited);

        let off = Searcher::new(c.root.clone()).with_id_order_paging(false);
        let (_, off_stats) = off
            .search_with_stats(&c.ns, &c.manifest, &query(body), None)
            .unwrap();
        assert_eq!(off_stats.id_order_segments, 0);
        assert_eq!(off_stats.id_order_docs_visited, 0);
    }
    // The first page (every row ahead) costs what a page near the end does.
    assert!(
        per_page[0] <= per_page[2] + 3 * 2 * (cap + 1),
        "{per_page:?}"
    );
}

/// The id-column check (a walk over each segment's dictionary) runs once
/// per segment: concurrent first queries share one walk, and a segment
/// evicted and reopened keeps its verdict.
#[test]
fn id_column_check_runs_once_per_segment() {
    let c = corpus("verdicts");
    let ids = sorted_live_ids(&c);
    let body = |i: usize| {
        query(json!({"query_text": "", "max_results": 10,
                     "sort": [{"_id": {"order": "asc"}}],
                     "filter": {"range": {"id": {"gt": ids[i]}}}}))
    };
    // `s0`, `s1`, `s3`, `s4` have a string `id` column to check (`s2` has
    // no columns at all).
    let fresh = Searcher::new(c.root.clone());
    std::thread::scope(|scope| {
        for t in 0..8 {
            let (fresh, q, c) = (&fresh, body(t * 7), &c);
            scope.spawn(move || fresh.search(&c.ns, &c.manifest, &q, None).unwrap());
        }
    });
    assert_eq!(
        fresh
            .id_column_verdicts
            .checks
            .load(std::sync::atomic::Ordering::Relaxed),
        4
    );

    // A one-segment cache evicts on every segment open: each query reopens
    // every segment, and no check repeats.
    let tiny = Searcher::with_segment_cache_capacity(c.root.clone(), 1);
    let general = Searcher::new(c.root.clone()).with_id_order_paging(false);
    for i in [0, 100, 2000] {
        let got = tiny.search(&c.ns, &c.manifest, &body(i), None).unwrap();
        let want = general.search(&c.ns, &c.manifest, &body(i), None).unwrap();
        assert_eq!(page_of(&got), page_of(&want), "after reopen at {i}");
    }
    assert_eq!(
        tiny.id_column_verdicts
            .checks
            .load(std::sync::atomic::Ordering::Relaxed),
        4
    );
}

/// Timing check of the same claim, with more rows: on main the first page
/// costs ~100x the last; with the seek they are within noise. Ignored by
/// default (wall-clock); run with `--ignored` on main and on the branch.
#[test]
#[ignore]
fn id_order_first_page_costs_about_the_last_timing() {
    let root = std::env::temp_dir().join(format!("kosha-id-order-timing-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let ns = NamespaceId("ns".into());
    let mut entries = Vec::new();
    let mut ids = Vec::new();
    for s in 0..3u64 {
        let seg = SegmentId(format!("s{s}"));
        let mut w = SegmentWriter::new(seg.clone(), root.join(&ns.0).join(&seg.0))
            .with_filters_write_version(2);
        for d in 0..200_000u64 {
            let id = format!("{:016x}", mix(s << 32 | d));
            w.add_document(
                DocumentId(id.clone()),
                vec![Field::keyword("id", id.clone())],
            );
            ids.push(id);
        }
        w.finalize(Bm25Params::default()).unwrap();
        entries.push(ManifestEntry {
            segment_id: seg,
            doc_count: 200_000,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        });
    }
    ids.sort();
    let manifest = Manifest {
        version: 1,
        segments: entries,
        ..Default::default()
    };
    let searcher = Searcher::new(root.clone());
    let median_at = |pos: usize| -> f64 {
        let mut samples: Vec<f64> = (0..7)
            .map(|i| {
                let body = json!({"query_text": "", "max_results": 10,
                                  "sort": [{"_id": {"order": "asc"}}],
                                  "filter": {"range": {"id": {"gt": ids[pos + i]}}}});
                let t = std::time::Instant::now();
                searcher.search(&ns, &manifest, &query(body), None).unwrap();
                t.elapsed().as_secs_f64()
            })
            .collect();
        samples.sort_by(f64::total_cmp);
        samples[3]
    };
    median_at(0); // open and warm the segments
    let (first, last) = (median_at(1), median_at(ids.len() - 100));
    let _ = std::fs::remove_dir_all(&root);
    eprintln!(
        "first page {:.3} ms, last page {:.3} ms",
        first * 1e3,
        last * 1e3
    );
    assert!(
        first < 5.0 * last + 0.002,
        "first page {:.2} ms vs last {:.2} ms",
        first * 1e3,
        last * 1e3
    );
}
