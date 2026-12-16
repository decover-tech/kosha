//! Get by id ([`crate::IdsLookup`]): every `ids` request answered from a
//! segment's id column must equal the general path's answer hit for hit
//! (ids, scores, sort values, fields, total, relation, aggregations) and
//! the live documents an oracle picks; the lookup's work must follow the
//! ids asked for, not the segment's size.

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

#[derive(Clone)]
struct Doc {
    id: String,
    m: String,
    v: i64,
    live: bool,
}

struct Corpus {
    ns: NamespaceId,
    manifest: Manifest,
    docs: Vec<Doc>,
    root: std::path::PathBuf,
}

impl Drop for Corpus {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// Six segments over one id space:
/// * `s0` columnar v2 and `s1` packed v3: `id` is an id column;
/// * `s2` `filters.bin` (v1): no columns, the general path;
/// * `s3` v2 whose `id` values are one per document and distinct (so its
///   footer statistics make it a candidate) but document 13's is not its
///   own id: not an id column, the general path;
/// * `s4` v2: new copies of `s0`'s first 300 documents, whose old copies
///   are deleted;
/// * `s5` v2 without `id`: its id column is `uid`, found by the footer.
///
/// `s1` has every 11th document deleted. A few ids are multi-byte UTF-8.
fn corpus(name: &str) -> Corpus {
    let root = std::env::temp_dir().join(format!("kosha-id-lookup-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let ns = NamespaceId("ns".into());
    let id_for = |s: u64, d: u64| -> String {
        if d % 97 == 5 {
            format!("é{:08x}", mix(s << 32 | d) as u32)
        } else {
            format!("{:012x}", mix(s << 32 | d) >> 16)
        }
    };
    let specs: [(u64, u32, u64); 6] = [
        (0, 2, 1500),
        (1, 3, 1500),
        (2, 1, 800),
        (3, 2, 800),
        (4, 2, 300),
        (5, 2, 400),
    ];
    let (mut docs, mut entries) = (Vec::new(), Vec::new());
    let mut tombstones: HashMap<SegmentId, HashSet<u32>> = HashMap::new();
    for (s, version, count) in specs {
        let seg = SegmentId(format!("s{s}"));
        let mut w = SegmentWriter::new(seg.clone(), root.join(&ns.0).join(&seg.0))
            .with_filters_write_version(version);
        let mut dead = HashSet::new();
        for d in 0..count {
            let id = if s == 4 { id_for(0, d) } else { id_for(s, d) };
            let m = format!("m{}", mix(d ^ s) % 3);
            let mut fields = vec![
                Field::keyword("m", m.clone()),
                Field::integer("v", (d % 50) as i64),
            ];
            match (s, d) {
                (3, 13) => fields.push(Field::keyword("id", format!("zz-{id}"))),
                (5, _) => fields.push(Field::keyword("uid", id.clone())),
                _ => fields.push(Field::keyword("id", id.clone())),
            }
            w.add_document(DocumentId(id.clone()), fields);
            let deleted = (s == 0 && d < 300) || (s == 1 && d.is_multiple_of(11));
            if deleted {
                dead.insert(d as u32);
            }
            docs.push(Doc {
                id,
                m,
                v: (d % 50) as i64,
                live: !deleted,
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
    Corpus {
        ns,
        manifest: Manifest {
            version: 1,
            segments: entries,
            tombstones,
            ..Default::default()
        },
        docs,
        root,
    }
}

fn query(body: Value) -> SearchQuery {
    serde_json::from_value(body).unwrap()
}

/// What makes a get able to use a segment's id column: an `_id` page with
/// a range on the column (the port's `iter_rows`), which loads the column
/// and verifies it. Gets themselves never do either.
fn warm(s: &Searcher, ns: &NamespaceId, manifest: &Manifest) {
    for field in ["id", "uid"] {
        let page = json!({"query_text": "", "max_results": 1,
                          "sort": [{"_id": {"order": "asc"}}],
                          "filter": {"range": {field: {"gt": ""}}}});
        s.search(ns, manifest, &query(page), None).unwrap();
    }
}

type Page = (
    Vec<(String, u64, Value, Value)>,
    usize,
    TotalHitsRelation,
    Value,
);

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
        serde_json::to_value(&r.aggregations).unwrap(),
    )
}

/// Id lists: a live `s0` document, a re-written id (old copy deleted in
/// `s0`, live in `s4`), a deleted `s1` document, a missing id, a `v1`
/// document, `s3`'s mislabelled document and a plain one, an `s5`
/// document, a multi-byte id, a mixed bag with duplicates, 600 ids, none.
fn id_lists(c: &Corpus) -> Vec<(String, Vec<String>)> {
    let seg = |s: usize, d: usize| -> &Doc {
        let start: usize = [0, 1500, 3000, 3800, 4600, 4900][s];
        &c.docs[start + d]
    };
    let mut bag: Vec<String> = (0..60)
        .map(|i| c.docs[(mix(i) as usize) % c.docs.len()].id.clone())
        .collect();
    bag.push("nope".into());
    bag.push(bag[3].clone());
    let many: Vec<String> = (0..600)
        .map(|i| c.docs[(mix(i + 1000) as usize) % c.docs.len()].id.clone())
        .collect();
    let utf8 = c.docs.iter().find(|d| d.id.starts_with('é')).unwrap();
    vec![
        ("live s0".into(), vec![seg(0, 400).id.clone()]),
        ("rewritten".into(), vec![seg(0, 10).id.clone()]),
        ("deleted s1".into(), vec![seg(1, 22).id.clone()]),
        ("missing".into(), vec!["nope".into()]),
        ("v1 segment".into(), vec![seg(2, 9).id.clone()]),
        (
            "not an id column".into(),
            vec![seg(3, 13).id.clone(), seg(3, 14).id.clone()],
        ),
        ("uid column".into(), vec![seg(5, 77).id.clone()]),
        ("multi-byte".into(), vec![utf8.id.clone()]),
        ("bag".into(), bag),
        ("600".into(), many),
        ("none".into(), Vec::new()),
    ]
}

/// Request shapes around an `ids` clause: alone (direct when every match
/// fits `k`), in `_id` order, sorted by a column, after a cursor, beside
/// other required / excluded / optional clauses, cut by `max_results` /
/// `from`, counted exactly or capped, with `source_includes`, with an
/// aggregation. `pass` is the rest of the filter for the oracle.
type Shape = (String, Value, Box<dyn Fn(&Doc) -> bool>);

fn shapes(ids: &[String], first: &str) -> Vec<Shape> {
    let n = ids.len().max(1);
    let f = json!({"ids": {"values": ids}});
    let all = |_: &Doc| true;
    vec![
        (
            "plain".into(),
            json!({"query_text": "", "max_results": n, "filter": f}),
            Box::new(all),
        ),
        (
            "one result".into(),
            json!({"query_text": "", "max_results": 1, "filter": f}),
            Box::new(all),
        ),
        (
            "from 2".into(),
            json!({"query_text": "", "max_results": n, "from": 2, "filter": f}),
            Box::new(all),
        ),
        (
            "_id asc".into(),
            json!({"query_text": "", "max_results": n, "filter": f,
                   "sort": [{"_id": {"order": "asc"}}]}),
            Box::new(all),
        ),
        (
            "_id desc, size 3".into(),
            json!({"query_text": "", "max_results": 3, "filter": f,
                   "sort": [{"_id": {"order": "desc"}}]}),
            Box::new(all),
        ),
        (
            "v asc".into(),
            json!({"query_text": "", "max_results": n, "filter": f,
                   "sort": [{"v": {"order": "asc"}}]}),
            Box::new(all),
        ),
        (
            "search_after".into(),
            json!({"query_text": "", "max_results": n, "filter": f,
                   "sort": [{"_id": {"order": "asc"}}], "search_after": [first]}),
            Box::new(all),
        ),
        (
            "must term".into(),
            json!({"query_text": "", "max_results": n,
                   "filter": {"bool": {"must": [{"term": {"m": "m1"}}, f]}}}),
            Box::new(|d: &Doc| d.m == "m1"),
        ),
        (
            "must_not term".into(),
            json!({"query_text": "", "max_results": n,
                   "filter": {"bool": {"must": [f], "must_not": [{"term": {"m": "m0"}}]}}}),
            Box::new(|d: &Doc| d.m != "m0"),
        ),
        (
            "should".into(),
            json!({"query_text": "", "max_results": n,
                   "filter": {"bool": {"must": [f], "should": [
                       {"term": {"m": "m2"}}, {"range": {"v": {"lt": "10"}}}]}}}),
            Box::new(|d: &Doc| d.m == "m2" || d.v < 10),
        ),
        (
            "mandatory range".into(),
            json!({"query_text": "", "max_results": n,
                   "filter": {"bool": {"must": [f, {"range": {"v": {"gte": "20"}}}]}}}),
            Box::new(|d: &Doc| d.v >= 20),
        ),
        (
            "exact".into(),
            json!({"query_text": "", "max_results": n, "filter": f, "exact_total_hits": true}),
            Box::new(all),
        ),
        (
            "cap 1".into(),
            json!({"query_text": "", "max_results": n, "filter": f, "total_hits_cap": 1}),
            Box::new(all),
        ),
        (
            "includes".into(),
            json!({"query_text": "", "max_results": n, "filter": f,
                   "source_includes": ["id", "v"]}),
            Box::new(all),
        ),
        (
            "aggs".into(),
            json!({"query_text": "", "max_results": n, "filter": f,
                   "aggs": {"by_m": {"terms": {"field": "m"}}}}),
            Box::new(all),
        ),
    ]
}

#[test]
fn ids_lookup_equals_the_general_path_and_the_oracle() {
    let c = corpus("equal");
    // Cold: no column loaded, every segment takes the general path.
    let cold = Searcher::new(c.root.clone());
    let fast = Searcher::new(c.root.clone());
    warm(&fast, &c.ns, &c.manifest);
    let general = Searcher::new(c.root.clone()).with_id_order_paging(false);
    let mut cases = 0;
    for (list, ids) in id_lists(&c) {
        let wanted: HashSet<&str> = ids.iter().map(String::as_str).collect();
        let first = ids.first().cloned().unwrap_or_default();
        for (shape, body, pass) in shapes(&ids, &first) {
            let label = format!("{list} / {shape}");
            let q = query(body.clone());
            let a = fast
                .search_with_stats(&c.ns, &c.manifest, &q, None)
                .unwrap_or_else(|e| panic!("{label}: {e}"))
                .0;
            let b = general.search(&c.ns, &c.manifest, &q, None).unwrap();
            assert_eq!(page_of(&a), page_of(&b), "{label}");
            let (r_cold, cold_stats) = cold
                .search_with_stats(&c.ns, &c.manifest, &q, None)
                .unwrap();
            assert_eq!(page_of(&r_cold), page_of(&b), "cold: {label}");
            assert_eq!(cold_stats.id_lookup_segments, 0, "cold: {label}");
            // The oracle: every live document named and passing the rest.
            if body.get("from").is_none()
                && body.get("search_after").is_none()
                && body["max_results"].as_u64() == Some(ids.len().max(1) as u64)
            {
                let mut want: Vec<&str> = c
                    .docs
                    .iter()
                    .filter(|d| d.live && wanted.contains(d.id.as_str()) && pass(d))
                    .map(|d| d.id.as_str())
                    .collect();
                want.sort_unstable();
                let mut got: Vec<&str> = a.results.iter().map(|h| h.doc_id.0.as_str()).collect();
                got.sort_unstable();
                assert_eq!(got, want, "{label}");
            }
            cases += 1;
        }
    }
    assert!(cases > 150, "{cases}");
}

#[test]
fn ids_lookup_work_follows_the_ids_not_the_segment() {
    let c = corpus("bounded");
    let fast = Searcher::new(c.root.clone());
    let off = Searcher::new(c.root.clone()).with_id_order_paging(false);
    let id = c.docs[400].id.clone();
    let body = json!({"query_text": "", "max_results": 1, "filter": {"ids": {"values": [id]}}});
    // Before any page: no column loaded, so no lookup and no check.
    let checks = fast
        .id_column_verdicts
        .checks
        .load(std::sync::atomic::Ordering::Relaxed);
    let (_, stats) = fast
        .search_with_stats(&c.ns, &c.manifest, &query(body.clone()), None)
        .unwrap();
    assert_eq!(stats.id_lookup_segments, 0);
    assert_eq!(
        fast.id_column_verdicts
            .checks
            .load(std::sync::atomic::Ordering::Relaxed),
        checks,
        "a get ran an id-column check"
    );
    warm(&fast, &c.ns, &c.manifest);
    let (r, stats) = fast
        .search_with_stats(&c.ns, &c.manifest, &query(body.clone()), None)
        .unwrap();
    assert_eq!(r.results.len(), 1);
    assert_eq!(r.results[0].doc_id.0, id);
    // `s0`, `s1`, `s4` (`id`) and `s5` (`uid`) hold id columns; only `s0`
    // holds the id.
    assert_eq!(stats.id_lookup_segments, 4);
    assert_eq!(stats.id_lookup_docs_visited, 1);
    let (r_off, off_stats) = off
        .search_with_stats(&c.ns, &c.manifest, &query(body), None)
        .unwrap();
    assert_eq!(page_of(&r), page_of(&r_off));
    assert_eq!(off_stats.id_lookup_segments, 0);

    // `doc_read`'s old seek (`search_after` just past the id, `_id`
    // descending) finds the segments' id columns without a field name too.
    let seek = json!({"query_text": "", "max_results": 1, "filter": {"match_all": {}},
                      "sort": [{"_id": {"order": "desc"}}], "search_after": [format!("{id}\0")]});
    let (r, stats) = fast
        .search_with_stats(&c.ns, &c.manifest, &query(seek.clone()), None)
        .unwrap();
    assert_eq!(r.results[0].doc_id.0, id);
    assert_eq!(stats.id_order_segments, 4);
    let r_off = off.search(&c.ns, &c.manifest, &query(seek), None).unwrap();
    assert_eq!(page_of(&r), page_of(&r_off));
}

/// Wall clock, so not in the default run. A get by id costs the same on a
/// segment 100x larger: fails on the base branch, where every segment's
/// every id is read (MEASURED there: see the handoff).
#[test]
#[ignore]
fn get_by_id_costs_about_the_same_on_a_hundred_times_larger_segment() {
    let build = |name: &str,
                 docs: u64|
     -> (std::path::PathBuf, NamespaceId, Manifest, Vec<String>) {
        let root = std::env::temp_dir().join(format!("kosha-get-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let ns = NamespaceId("ns".into());
        let seg = SegmentId("s0".into());
        let mut w = SegmentWriter::new(seg.clone(), root.join("ns").join("s0"))
            .with_filters_write_version(2);
        let mut ids = Vec::new();
        for d in 0..docs {
            let id = format!("{:016x}", mix(d));
            w.add_document(
                DocumentId(id.clone()),
                vec![Field::keyword("id", id.clone())],
            );
            ids.push(id);
        }
        w.finalize(Bm25Params::default()).unwrap();
        let manifest = Manifest {
            version: 1,
            segments: vec![ManifestEntry {
                segment_id: seg,
                doc_count: docs as u32,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
                key_bounds: None,
                arrival: None,
                level: None,
                row_ids: None,
            }],
            ..Default::default()
        };
        (root, ns, manifest, ids)
    };
    let time = |root: &std::path::PathBuf, ns: &NamespaceId, m: &Manifest, ids: &[String]| {
        let s = Searcher::new(root.clone());
        let get = |id: &str| {
            query(json!({"query_text": "", "max_results": 1,
                         "filter": {"ids": {"values": [id]}}}))
        };
        let page = json!({"query_text": "", "max_results": 1, "sort": [{"_id": {"order": "asc"}}],
                          "filter": {"range": {"id": {"gt": ""}}}});
        s.search(ns, m, &query(page), None).unwrap();
        s.search(ns, m, &get(&ids[0]), None).unwrap();
        let mut ms: Vec<f64> = (0..40)
            .map(|i| {
                let id = &ids[(mix(i) as usize) % ids.len()];
                let t = std::time::Instant::now();
                let r = s.search(ns, m, &get(id), None).unwrap();
                assert_eq!(&r.results[0].doc_id.0, id);
                t.elapsed().as_secs_f64() * 1e3
            })
            .collect();
        ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
        ms[ms.len() / 2]
    };
    let small = build("small", 3_000);
    let large = build("large", 300_000);
    let (a, b) = (
        time(&small.0, &small.1, &small.2, &small.3),
        time(&large.0, &large.1, &large.2, &large.3),
    );
    let _ = std::fs::remove_dir_all(&small.0);
    let _ = std::fs::remove_dir_all(&large.0);
    eprintln!("get by id: 3K-doc segment {a:.3} ms, 300K-doc segment {b:.3} ms");
    assert!(b < a * 5.0 + 1.0, "3K: {a:.3} ms, 300K: {b:.3} ms");
}

/// A `search_after`-only `_id` page (no `range` on an id column) seeks the
/// id column each segment has under any name (`id`, or `s5`'s `uid`),
/// with the whole filter as the rest; pages equal the general path's.
#[test]
fn search_after_pages_seek_the_discovered_id_column() {
    let c = corpus("after");
    let fast = Searcher::new(c.root.clone());
    warm(&fast, &c.ns, &c.manifest);
    let general = Searcher::new(c.root.clone()).with_id_order_paging(false);
    let mut ids: Vec<String> = c
        .docs
        .iter()
        .filter(|d| d.live)
        .map(|d| d.id.clone())
        .collect();
    ids.sort();
    ids.dedup();
    let n = ids.len();
    let filters = [
        json!({"match_all": {}}),
        json!({"term": {"m": "m1"}}),
        json!({"range": {"v": {"gte": "40"}}}),
        json!({"bool": {"must": [{"term": {"m": "m2"}}], "must_not": [{"range": {"v": {"lt": "5"}}}]}}),
    ];
    let mut seeks = 0;
    for filter in &filters {
        for cur in ["", ids[n / 3].as_str(), ids[n - 2].as_str(), "\u{10FFFF}"] {
            for order in ["asc", "desc"] {
                for size in [1usize, 7, 500] {
                    let body = json!({"query_text": "", "max_results": size, "filter": filter,
                                      "sort": [{"_id": {"order": order}}],
                                      "search_after": [cur], "source_includes": ["m"]});
                    let label = format!("{filter} after {cur:?} {order} {size}");
                    let (a, stats) = fast
                        .search_with_stats(&c.ns, &c.manifest, &query(body.clone()), None)
                        .unwrap();
                    let b = general
                        .search(&c.ns, &c.manifest, &query(body), None)
                        .unwrap();
                    assert_eq!(page_of(&a), page_of(&b), "{label}");
                    seeks += stats.id_order_segments;
                }
            }
        }
    }
    assert!(seeks > 0, "no segment sought its discovered id column");
}

/// A query node holds only the filter column files its queries name, and
/// a get names none. With the id column's file absent (never fetched, or
/// evicted) the request bodies of `/read` (`doc_read::seek_id`), `_mget` /
/// `GET _doc` (OpenSearch `ids` lookups) and an OpenSearch `search_after`
/// page must still answer from the general path: before, the lookup asked
/// for the column, got "filter file not local" (NotFound), and the server
/// answered 404 for documents that exist. A column decoded before the
/// file went away keeps serving the open segment.
#[test]
fn gets_and_search_after_pages_never_need_the_id_column_file() {
    let c = corpus("evicted");
    let general = Searcher::new(c.root.clone()).with_id_order_paging(false);
    let ids: Vec<String> = (0..40)
        .map(|i| c.docs[(mix(i + 7) as usize) % c.docs.len()].id.clone())
        .collect();
    let mut sorted: Vec<String> = c
        .docs
        .iter()
        .filter(|d| d.live)
        .map(|d| d.id.clone())
        .collect();
    sorted.sort();
    let bodies = |ids: &[String]| -> Vec<(String, Value)> {
        let mut out = Vec::new();
        for id in ids.iter().take(8) {
            out.push((format!("/read {id}"), json!({"query_text": "", "max_results": 1,
                "filter": {"ids": {"values": [id]}}, "source_includes": ["m", "page", "page_count"]})));
            out.push((
                format!("GET _doc {id}"),
                json!({"query_text": "", "max_results": 1,
                "filter": {"ids": {"values": [id]}}}),
            ));
        }
        out.push((
            "_mget".into(),
            json!({"query_text": "", "max_results": ids.len(),
            "filter": {"ids": {"values": ids}}, "source_includes": ["v"]}),
        ));
        for cur in ["", sorted[sorted.len() / 2].as_str()] {
            out.push((
                format!("search_after {cur:?}"),
                json!({"query_text": "", "max_results": 50,
                "filter": {"match_all": {}}, "sort": [{"_id": {"order": "asc"}}],
                "search_after": [cur]}),
            ));
        }
        out
    };
    let want: Vec<Page> = bodies(&ids)
        .iter()
        .map(|(_, b)| {
            page_of(
                &general
                    .search(&c.ns, &c.manifest, &query(b.clone()), None)
                    .unwrap(),
            )
        })
        .collect();

    // Load and verify the columns, then remove every filter column file.
    let resident = Searcher::new(c.root.clone());
    warm(&resident, &c.ns, &c.manifest);
    let mut removed = 0;
    for e in &c.manifest.segments {
        let dir = c.root.join(&c.ns.0).join(&e.segment_id.0);
        for f in std::fs::read_dir(&dir).unwrap().flatten() {
            let name = f.file_name().to_string_lossy().to_string();
            if kosha_core::is_filter_column_file(&name) {
                std::fs::remove_file(f.path()).unwrap();
                removed += 1;
            }
        }
    }
    assert!(removed >= 5, "{removed}");

    // Never-loaded segments (a fresh searcher) and resident columns.
    let cold = Searcher::new(c.root.clone());
    for (label, s) in [("evicted", &cold), ("resident", &resident)] {
        for ((name, body), want) in bodies(&ids).into_iter().zip(&want) {
            let (r, stats) = s
                .search_with_stats(&c.ns, &c.manifest, &query(body), None)
                .unwrap_or_else(|e| panic!("{label} {name}: {e}"));
            assert_eq!(&page_of(&r), want, "{label} {name}");
            if label == "evicted" {
                assert_eq!(
                    stats.id_lookup_segments + stats.id_order_segments,
                    0,
                    "{name}"
                );
            }
        }
    }
}
