//! `filter`, `top_hits` and `reverse_nested` with sub-aggregations, and
//! `nested` over containers many documents share, against brute force
//! over the same documents, across several segments.

use super::*;
use kosha_core::{DocumentId, Field, ManifestEntry, SegmentId};
use kosha_segment::SegmentWriter;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

fn temp_root(tag: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "kosha-agg-hits-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&root);
    root
}

/// `(prefix, start, end, start label, end label)`.
type Stamp = (&'static str, i64, i64, String, String);

/// One chunk of a file, as a client indexes it: file-level fields repeated
/// on every chunk, a container of stamp assignments among them.
#[derive(Clone)]
struct Chunk {
    id: String,
    file: String,
    custodian: &'static str,
    file_type: &'static str,
    sent: Option<&'static str>,
    sender: Option<(&'static str, &'static str)>,
    recipients: Vec<&'static str>,
    rank: Option<i64>,
    text: &'static str,
    stamps: Vec<Stamp>,
}

impl Chunk {
    fn fields(&self) -> Vec<Field> {
        let mut fields = vec![
            Field::text("text", self.text),
            Field::keyword("documentId", self.file.clone()),
            Field::keyword("custodian", self.custodian),
            Field::keyword("fileType", self.file_type),
        ];
        if let Some(sent) = self.sent {
            fields.push(Field {
                name: "sentAt".into(),
                field_type: kosha_core::FieldType::Date,
                value: sent.into(),
            });
        }
        if let Some((email, display)) = self.sender {
            fields.push(Field::keyword("senderEmail", email));
            fields.push(Field::keyword("sender", display));
        }
        if !self.recipients.is_empty() {
            fields.push(Field::keyword(
                "recipientEmails",
                serde_json::to_string(&self.recipients).unwrap(),
            ));
        }
        if let Some(rank) = self.rank {
            fields.push(Field {
                name: "rank".into(),
                field_type: kosha_core::FieldType::Integer,
                value: rank.to_string(),
            });
        }
        if !self.stamps.is_empty() {
            let stamps: Vec<serde_json::Value> = self
                .stamps
                .iter()
                .map(|(prefix, start, end, sl, el)| {
                    json!({"prefix": prefix, "start": start, "end": end,
                           "startLabel": sl, "endLabel": el})
                })
                .collect();
            fields.push(Field::keyword(
                "batesAssignments",
                serde_json::to_string(&stamps).unwrap(),
            ));
        }
        fields
    }
}

/// Files of 1–4 chunks spread over three segments (a file's chunks can sit
/// in different segments). Stamps repeat on every chunk of their file, and
/// many files share one stamp set, as a production's do.
fn corpus() -> Vec<Vec<Chunk>> {
    let custodians = ["alice", "bob", "carol"];
    let types = ["email", "pdf", "docx", "xlsx"];
    let senders = [
        ("a@x.com", "Ann <a@x.com>"),
        ("b@x.com", "Ben <b@x.com>"),
        ("c@y.org", "Cat <c@y.org>"),
    ];
    let texts = ["report draft", "board report", "invoice", "memo"];
    let mut segments: Vec<Vec<Chunk>> = vec![Vec::new(), Vec::new(), Vec::new()];
    for f in 0..40u32 {
        let file = format!("f{f:03}");
        let chunks = 1 + (f % 4);
        // Every third file is unstamped; files 0..20 share one stamp set
        // per prefix pair; the rest carry their own ranges.
        let stamps = if f % 3 == 2 {
            Vec::new()
        } else if f < 20 {
            vec![
                (
                    "ABC",
                    100,
                    199,
                    "ABC000100".to_string(),
                    "ABC000199".to_string(),
                ),
                ("XYZ", 7, 9, "XYZ007".to_string(), "XYZ009".to_string()),
            ]
        } else {
            let start = i64::from(f) * 10;
            vec![(
                if f % 2 == 0 { "ABC" } else { "DEF" },
                start,
                start + 5,
                format!("L{start}"),
                format!("L{}", start + 5),
            )]
        };
        for c in 0..chunks {
            let chunk = Chunk {
                id: format!("{file}:{c}"),
                file: file.clone(),
                custodian: custodians[(f % 3) as usize],
                file_type: types[(f % 4) as usize],
                sent: (f % 5 != 0).then(|| {
                    // A fixed set of ISO days, chosen by the file.
                    [
                        "2014-03-01T10:00:00Z",
                        "2015-07-21T08:30:00Z",
                        "2013-11-05T23:59:59Z",
                        "2016-01-02T00:00:00Z",
                    ][(f % 4) as usize]
                }),
                sender: (f % 4 != 3).then(|| senders[(f % 3) as usize]),
                recipients: match f % 3 {
                    0 => vec!["a@x.com", "c@y.org"],
                    1 => vec!["b@x.com"],
                    _ => vec![],
                },
                rank: (f % 7 != 0).then(|| i64::from(f * 13 % 97) * 10 + i64::from(c)),
                text: texts[((f + c) % 4) as usize],
                stamps: stamps.clone(),
            };
            segments[((f + c) % 3) as usize].push(chunk);
        }
    }
    segments
}

fn build(root: &Path, segments: &[Vec<Chunk>]) -> (NamespaceId, Manifest) {
    let ns = NamespaceId("ns".into());
    let mut manifest = Manifest {
        version: 1,
        ..Default::default()
    };
    for (i, chunks) in segments.iter().enumerate() {
        let id = SegmentId(format!("seg{i}"));
        let mut writer = SegmentWriter::new(id.clone(), root.join(&ns.0).join(&id.0));
        for chunk in chunks {
            writer.add_document(DocumentId(chunk.id.clone()), chunk.fields());
        }
        let footer = writer.finalize(Bm25Params::default()).unwrap();
        manifest.segments.push(ManifestEntry {
            segment_id: id,
            doc_count: footer.doc_count,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
        });
        manifest.remember_segment_footer(footer);
    }
    (ns, manifest)
}

struct Fixture {
    root: PathBuf,
    ns: NamespaceId,
    manifest: Manifest,
    chunks: Vec<Chunk>,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let root = temp_root(tag);
        let segments = corpus();
        let (ns, manifest) = build(&root, &segments);
        Self {
            root,
            ns,
            manifest,
            chunks: segments.into_iter().flatten().collect(),
        }
    }

    fn search(&self, mut query: serde_json::Value) -> SearchResult {
        if query.get("query_text").is_none() {
            query["query_text"] = json!("");
        }
        if query.get("max_results").is_none() {
            query["max_results"] = json!(0);
        }
        if query["query_text"] == json!("") && query.get("filter").is_none() {
            query["filter"] = json!({"match_all": {}});
        }
        let q: SearchQuery = serde_json::from_value(query).unwrap();
        Searcher::new(self.root.clone())
            .search(&self.ns, &self.manifest, &q, None)
            .unwrap()
    }

    fn aggs(&self, aggs: serde_json::Value) -> serde_json::Value {
        self.aggs_with(json!({ "aggs": aggs }))
    }

    fn aggs_with(&self, query: serde_json::Value) -> serde_json::Value {
        serde_json::to_value(self.search(query).aggregations.expect("aggregations")).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn distinct_files<'a>(chunks: impl Iterator<Item = &'a Chunk>) -> usize {
    chunks
        .map(|c| c.file.as_str())
        .collect::<BTreeSet<_>>()
        .len()
}

/// The matter overview a document-review backend sends, verbatim in shape:
/// counts by type and custodian, email date range, per-prefix stamp ranges
/// with document counts, and unstamped documents.
#[test]
fn overview_matches_brute_force() {
    let f = Fixture::new("overview");
    let docs = json!({"cardinality": {"field": "documentId", "precision_threshold": 40000}});
    let edge = |field: &str, order: &str, label: &str| {
        json!({"top_hits": {"size": 1,
            "sort": [{format!("batesAssignments.{field}"): {"order": order, "unmapped_type": "integer"}}],
            "_source": [format!("batesAssignments.{label}"), format!("batesAssignments.{field}")]}})
    };
    let out = f.aggs(json!({
        "documents": docs,
        "types": {"terms": {"field": "fileType.keyword", "size": 50}, "aggs": {"docs": docs}},
        "custodians": {"terms": {"field": "custodian", "size": 50}, "aggs": {"docs": docs}},
        "first_sent": {"min": {"field": "sentAt"}},
        "last_sent": {"max": {"field": "sentAt"}},
        "stamps": {"nested": {"path": "batesAssignments"}, "aggs": {"prefixes": {
            "terms": {"field": "batesAssignments.prefix", "size": 20},
            "aggs": {
                "first": edge("start", "asc", "startLabel"),
                "last": edge("end", "desc", "endLabel"),
                "documents": {"reverse_nested": {}, "aggs": {"docs": docs}},
            }}}},
        "unstamped": {
            "filter": {"bool": {"must_not": [{"nested": {"path": "batesAssignments",
                "query": {"exists": {"field": "batesAssignments.prefix"}}}}]}},
            "aggs": {"docs": docs}},
    }));
    let chunks = &f.chunks;

    assert_eq!(
        out["documents"]["value"],
        json!(distinct_files(chunks.iter()))
    );
    for (agg, key_of) in [
        (
            "types",
            (|c: &Chunk| c.file_type) as fn(&Chunk) -> &'static str,
        ),
        ("custodians", |c: &Chunk| c.custodian),
    ] {
        let mut expected: BTreeMap<&str, (usize, BTreeSet<&str>)> = BTreeMap::new();
        for c in chunks {
            let e = expected.entry(key_of(c)).or_default();
            e.0 += 1;
            e.1.insert(&c.file);
        }
        let buckets = out[agg]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), expected.len(), "{agg}: {buckets:?}");
        for b in buckets {
            let (count, files) = &expected[b["key"].as_str().unwrap()];
            assert_eq!(b["doc_count"], json!(count), "{agg} {b}");
            assert_eq!(b["docs"]["value"], json!(files.len()), "{agg} {b}");
        }
    }
    let millis: Vec<i64> = chunks
        .iter()
        .filter_map(|c| c.sent)
        .map(|s| kosha_core::datetime::parse_epoch_millis(s).unwrap())
        .collect();
    assert_eq!(
        out["first_sent"]["value"].as_f64().unwrap() as i64,
        *millis.iter().min().unwrap()
    );
    assert_eq!(
        out["last_sent"]["value"].as_f64().unwrap() as i64,
        *millis.iter().max().unwrap()
    );

    // Stamps: every element of every stamped chunk is a nested document.
    let elements: Vec<(&Chunk, &Stamp)> = chunks
        .iter()
        .flat_map(|c| c.stamps.iter().map(move |s| (c, s)))
        .collect();
    assert_eq!(out["stamps"]["doc_count"], json!(elements.len()));
    let mut by_prefix: BTreeMap<&str, Vec<&(&Chunk, &Stamp)>> = BTreeMap::new();
    for e in &elements {
        by_prefix.entry(e.1 .0).or_default().push(e);
    }
    let buckets = out["stamps"]["prefixes"]["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), by_prefix.len(), "{buckets:?}");
    for b in buckets {
        let prefix = b["key"].as_str().unwrap();
        let els = &by_prefix[prefix];
        assert_eq!(b["doc_count"], json!(els.len()), "{b}");
        let first = els.iter().min_by_key(|e| e.1 .1).unwrap();
        let last = els.iter().max_by_key(|e| e.1 .2).unwrap();
        let first_hit = &b["first"]["hits"]["hits"][0];
        assert_eq!(
            first_hit["_source"],
            json!({"startLabel": first.1 .3, "start": first.1 .1}),
            "{b}"
        );
        assert_eq!(first_hit["_nested"]["field"], "batesAssignments");
        assert_eq!(first_hit["sort"], json!([first.1 .1 as f64]));
        assert_eq!(b["first"]["hits"]["total"]["value"], json!(els.len()));
        assert_eq!(
            b["last"]["hits"]["hits"][0]["_source"],
            json!({"endLabel": last.1 .4, "end": last.1 .2}),
            "{b}"
        );
        // The hit names a stamped chunk of the right prefix.
        let id = first_hit["_id"].as_str().unwrap();
        assert!(
            els.iter().any(|e| e.0.id == id),
            "{id} not a {prefix} chunk"
        );
        assert_eq!(
            b["documents"]["doc_count"],
            json!(els
                .iter()
                .map(|e| e.0.id.as_str())
                .collect::<BTreeSet<_>>()
                .len()),
            "{b}"
        );
        assert_eq!(
            b["documents"]["docs"]["value"],
            json!(distinct_files(els.iter().map(|e| e.0))),
            "{b}"
        );
    }
    let unstamped: Vec<&Chunk> = chunks.iter().filter(|c| c.stamps.is_empty()).collect();
    assert_eq!(out["unstamped"]["doc_count"], json!(unstamped.len()));
    assert_eq!(
        out["unstamped"]["docs"]["value"],
        json!(distinct_files(unstamped.into_iter()))
    );
}

/// The people facet: per address, documents and one display name.
#[test]
fn terms_with_top_hits_name_each_bucket() {
    let f = Fixture::new("people");
    let out = f.aggs(json!({"a": {
        "terms": {"field": "senderEmail", "size": 2000},
        "aggs": {"docs": {"cardinality": {"field": "documentId"}},
                 "one": {"top_hits": {"size": 1, "_source": ["sender"]}}}}}));
    let buckets = out["a"]["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 3);
    assert_eq!(out["a"]["sum_other_doc_count"], json!(0));
    // A cut list says how many it left out.
    let cut = f.aggs(json!({"a": {"terms": {"field": "senderEmail", "size": 1}}}));
    let with_sender = f.chunks.iter().filter(|c| c.sender.is_some()).count();
    let shown = cut["a"]["buckets"][0]["doc_count"].as_u64().unwrap() as usize;
    assert_eq!(cut["a"]["sum_other_doc_count"], json!(with_sender - shown));
    assert_eq!(cut["a"]["doc_count_error_upper_bound"], json!(0));
    for b in buckets {
        let address = b["key"].as_str().unwrap();
        let senders: Vec<&Chunk> = f
            .chunks
            .iter()
            .filter(|c| c.sender.map(|s| s.0) == Some(address))
            .collect();
        assert_eq!(b["doc_count"], json!(senders.len()));
        assert_eq!(
            b["docs"]["value"],
            json!(distinct_files(senders.iter().copied()))
        );
        let hit = &b["one"]["hits"]["hits"][0];
        assert_eq!(
            hit["_source"],
            json!({"sender": senders[0].sender.unwrap().1}),
            "{b}"
        );
        assert!(senders.iter().any(|c| c.id == hit["_id"].as_str().unwrap()));
        // A filter-only search scores nothing.
        assert_eq!(hit["_score"], json!(0.0));
        assert_eq!(b["one"]["hits"]["total"]["value"], json!(senders.len()));
        assert!(hit.get("sort").is_none());
    }
    // A multi-valued field buckets each value.
    let out = f.aggs(
        json!({"r": {"terms": {"field": "recipientEmails", "size": 10},
        "aggs": {"one": {"top_hits": {"size": 2, "_source": {"includes": ["recip*"]}}}}}}),
    );
    for b in out["r"]["buckets"].as_array().unwrap() {
        for hit in b["one"]["hits"]["hits"].as_array().unwrap() {
            let list = hit["_source"]["recipientEmails"].as_array().unwrap();
            assert!(list.contains(&b["key"]), "{b}");
        }
    }
}

/// Sorted `top_hits` with `from`, `size` and missing values, against
/// brute force (unique sort values, so the order is fully determined).
#[test]
fn top_hits_sort_from_size_and_missing_across_segments() {
    let f = Fixture::new("sorted");
    let mut ranked: Vec<&Chunk> = f.chunks.iter().filter(|c| c.rank.is_some()).collect();
    ranked.sort_by_key(|c| std::cmp::Reverse(c.rank));
    let out = f.aggs(json!({"best": {"top_hits": {
        "from": 1, "size": 4, "sort": [{"rank": "desc"}], "_source": ["rank", "custodian"]}}}));
    let hits = out["best"]["hits"]["hits"].as_array().unwrap();
    let got: Vec<&str> = hits.iter().map(|h| h["_id"].as_str().unwrap()).collect();
    let want: Vec<&str> = ranked[1..5].iter().map(|c| c.id.as_str()).collect();
    assert_eq!(got, want);
    assert_eq!(out["best"]["hits"]["total"]["value"], json!(f.chunks.len()));
    assert_eq!(hits[0]["_score"], serde_json::Value::Null);
    assert_eq!(out["best"]["hits"]["max_score"], serde_json::Value::Null);
    assert_eq!(hits[0]["sort"], json!([ranked[1].rank.unwrap() as f64]));
    assert_eq!(
        hits[0]["_source"],
        json!({"rank": ranked[1].rank.unwrap(), "custodian": ranked[1].custodian})
    );

    // Ascending: documents without a rank go last by default…
    let out = f.aggs(
        json!({"t": {"top_hits": {"size": 100, "sort": [{"rank": {"order": "asc"}}],
        "_source": false}}}),
    );
    let hits = out["t"]["hits"]["hits"].as_array().unwrap();
    let unranked = f.chunks.len() - ranked.len();
    assert!(hits[..hits.len() - unranked]
        .iter()
        .all(|h| h["sort"][0].is_number()));
    assert!(hits[hits.len() - unranked..]
        .iter()
        .all(|h| h["sort"][0].is_null()));
    assert!(hits.iter().all(|h| h.get("_source").is_none()));
    // …and first with `missing: _first`.
    let out = f.aggs(json!({"t": {"top_hits": {"size": 3,
        "sort": [{"rank": {"order": "asc", "missing": "_first"}}]}}}));
    assert!(out["t"]["hits"]["hits"][0]["sort"][0].is_null());

    // An unknown field with `unmapped_type`: every document missing.
    let out = f.aggs(json!({"t": {"top_hits": {"size": 2,
        "sort": [{"nope": {"order": "asc", "unmapped_type": "long"}}]}}}));
    assert_eq!(out["t"]["hits"]["hits"].as_array().unwrap().len(), 2);
}

/// By score (the default) in a scored search: the search's own order.
#[test]
fn top_hits_follow_scores_in_a_scored_search() {
    let f = Fixture::new("scored");
    let result = f.search(json!({"query_text": "board report", "max_results": 3,
        "aggs": {"t": {"top_hits": {"size": 3, "_source": ["text"]}}}}));
    let page: Vec<String> = result.results.iter().map(|r| r.doc_id.0.clone()).collect();
    let aggs = serde_json::to_value(result.aggregations.unwrap()).unwrap();
    let hits = aggs["t"]["hits"]["hits"].as_array().unwrap();
    let got: Vec<String> = hits
        .iter()
        .map(|h| h["_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(got, page);
    let top = result.results[0].score;
    assert!((hits[0]["_score"].as_f64().unwrap() - top).abs() < 1e-9);
    assert!((aggs["t"]["hits"]["max_score"].as_f64().unwrap() - top).abs() < 1e-9);
}

/// Elements many documents share are counted once per document holding
/// them, by every kind of aggregation under `nested`.
#[test]
fn shared_nested_elements_count_with_multiplicity() {
    let f = Fixture::new("shared");
    let out = f.aggs(
        json!({"s": {"nested": {"path": "batesAssignments"}, "aggs": {
            "n": {"value_count": {"field": "batesAssignments.start"}},
            "sum": {"sum": {"field": "batesAssignments.start"}},
            "avg": {"avg": {"field": "batesAssignments.end"}},
            "min": {"min": {"field": "batesAssignments.start"}},
            "p": {"percentiles": {"field": "batesAssignments.start", "percents": [50]}},
            "h": {"histogram": {"field": "batesAssignments.start", "interval": 100}},
            "f": {"filters": {"filters": {"abc": {"term": {"batesAssignments.prefix": "ABC"}}}}},
            "by": {"terms": {"field": "batesAssignments.prefix"},
                   "aggs": {"total": {"sum": {"field": "batesAssignments.end"}}}},
        }}}),
    );
    let starts: Vec<i64> = f
        .chunks
        .iter()
        .flat_map(|c| c.stamps.iter().map(|s| s.1))
        .collect();
    let ends: Vec<i64> = f
        .chunks
        .iter()
        .flat_map(|c| c.stamps.iter().map(|s| s.2))
        .collect();
    let s = &out["s"];
    assert_eq!(s["doc_count"], json!(starts.len()));
    assert_eq!(s["n"]["value"], json!(starts.len()));
    assert_eq!(
        s["sum"]["value"].as_f64().unwrap(),
        starts.iter().sum::<i64>() as f64
    );
    let avg = ends.iter().sum::<i64>() as f64 / ends.len() as f64;
    assert!((s["avg"]["value"].as_f64().unwrap() - avg).abs() < 1e-9);
    assert_eq!(
        s["min"]["value"].as_f64().unwrap(),
        *starts.iter().min().unwrap() as f64
    );
    let mut sorted = starts.clone();
    sorted.sort();
    // Exact form (few values): linear interpolation at rank 0.5 * (n - 1).
    let rank = 0.5 * (sorted.len() - 1) as f64;
    let (lo, hi) = (sorted[rank.floor() as usize], sorted[rank.ceil() as usize]);
    let median = lo as f64 + (hi - lo) as f64 * (rank - rank.floor());
    assert!((s["p"]["values"]["50.0"].as_f64().unwrap() - median).abs() < 1e-9);
    let mut hist: BTreeMap<i64, usize> = BTreeMap::new();
    for v in &starts {
        *hist.entry(v.div_euclid(100) * 100).or_default() += 1;
    }
    let got: BTreeMap<i64, usize> = s["h"]["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| {
            (
                b["key"].as_f64().unwrap() as i64,
                b["doc_count"].as_u64().unwrap() as usize,
            )
        })
        .filter(|(_, n)| *n > 0)
        .collect();
    assert_eq!(got, hist);
    let abc = f
        .chunks
        .iter()
        .flat_map(|c| c.stamps.iter())
        .filter(|s| s.0 == "ABC")
        .count();
    assert_eq!(s["f"]["buckets"]["abc"]["doc_count"], json!(abc));
    for b in s["by"]["buckets"].as_array().unwrap() {
        let prefix = b["key"].as_str().unwrap();
        let mine: Vec<i64> = f
            .chunks
            .iter()
            .flat_map(|c| c.stamps.iter())
            .filter(|s| s.0 == prefix)
            .map(|s| s.2)
            .collect();
        assert_eq!(b["doc_count"], json!(mine.len()));
        assert_eq!(
            b["total"]["value"].as_f64().unwrap(),
            mine.iter().sum::<i64>() as f64
        );
    }
}

/// `reverse_nested` runs its aggregations over the root documents of the
/// bucket's elements.
#[test]
fn reverse_nested_aggregates_the_roots() {
    let f = Fixture::new("reverse");
    let out = f.aggs(json!({"s": {"nested": {"path": "batesAssignments"}, "aggs": {
        "p": {"terms": {"field": "batesAssignments.prefix"}, "aggs": {
            "back": {"reverse_nested": {}, "aggs": {
                "who": {"terms": {"field": "custodian"}},
                "files": {"cardinality": {"field": "documentId"}},
                "latest": {"top_hits": {"size": 1, "sort": [{"rank": "desc"}], "_source": ["rank"]}},
            }}}},
        "all": {"reverse_nested": {}},
    }}}));
    let stamped: Vec<&Chunk> = f.chunks.iter().filter(|c| !c.stamps.is_empty()).collect();
    assert_eq!(out["s"]["all"]["doc_count"], json!(stamped.len()));
    for b in out["s"]["p"]["buckets"].as_array().unwrap() {
        let prefix = b["key"].as_str().unwrap();
        let roots: Vec<&Chunk> = stamped
            .iter()
            .copied()
            .filter(|c| c.stamps.iter().any(|s| s.0 == prefix))
            .collect();
        assert_eq!(b["back"]["doc_count"], json!(roots.len()), "{b}");
        for w in b["back"]["who"]["buckets"].as_array().unwrap() {
            let mine: Vec<&Chunk> = roots
                .iter()
                .copied()
                .filter(|c| c.custodian == w["key"].as_str().unwrap())
                .collect();
            assert_eq!(w["doc_count"], json!(mine.len()));
        }
        assert_eq!(
            b["back"]["files"]["value"],
            json!(distinct_files(roots.iter().copied()))
        );
        let best = roots
            .iter()
            .filter(|c| c.rank.is_some())
            .max_by_key(|c| c.rank)
            .unwrap();
        let hit = &b["back"]["latest"]["hits"]["hits"][0];
        assert_eq!(hit["_id"], json!(best.id));
        assert_eq!(hit["_source"], json!({"rank": best.rank.unwrap()}));
        assert!(hit.get("_nested").is_none());
    }
}

/// `filter`: one bucket, top level and under a bucket, with every kind of
/// sub-aggregation.
#[test]
fn filter_aggregation() {
    let f = Fixture::new("filter");
    let out = f.aggs(json!({
        "emails": {"filter": {"term": {"fileType": "email"}}, "aggs": {
            "files": {"cardinality": {"field": "documentId"}},
            "by": {"terms": {"field": "custodian"}},
            "first": {"top_hits": {"size": 1, "sort": [{"rank": "asc"}], "_source": ["rank"]}},
        }},
        "per": {"terms": {"field": "custodian"}, "aggs": {
            "pdf": {"filter": {"term": {"fileType": "pdf"}}}}},
    }));
    let emails: Vec<&Chunk> = f.chunks.iter().filter(|c| c.file_type == "email").collect();
    assert_eq!(out["emails"]["doc_count"], json!(emails.len()));
    assert_eq!(
        out["emails"]["files"]["value"],
        json!(distinct_files(emails.iter().copied()))
    );
    let by: usize = out["emails"]["by"]["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["doc_count"].as_u64().unwrap() as usize)
        .sum();
    assert_eq!(by, emails.len());
    let lowest = emails
        .iter()
        .filter(|c| c.rank.is_some())
        .min_by_key(|c| c.rank)
        .unwrap();
    assert_eq!(
        out["emails"]["first"]["hits"]["hits"][0]["_id"],
        json!(lowest.id)
    );
    for b in out["per"]["buckets"].as_array().unwrap() {
        let n = f
            .chunks
            .iter()
            .filter(|c| c.custodian == b["key"].as_str().unwrap() && c.file_type == "pdf")
            .count();
        assert_eq!(b["pdf"]["doc_count"], json!(n), "{b}");
    }
}

/// Only the hits the finished response keeps are fetched: buckets
/// `terms.size` cuts read nothing.
#[test]
fn top_hits_fetch_only_the_hits_the_response_keeps() {
    let f = Fixture::new("fetch");
    // Model a cold namespace: offsets local, `doc_store.bin` fetched on demand.
    for entry in &f.manifest.segments {
        let dir = f.root.join(&f.ns.0).join(&entry.segment_id.0);
        std::fs::rename(dir.join("doc_store.bin"), dir.join("doc_store.bin.bak")).unwrap();
    }
    let fetched: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&fetched);
    let hydrate = move |segs: &[PageSegment<'_>]| {
        for seg in segs {
            log.lock().unwrap().extend(&seg.doc_seqs);
            let _ = std::fs::copy(
                seg.segment_dir.join("doc_store.bin.bak"),
                seg.segment_dir.join("doc_store.bin"),
            );
        }
    };
    let q: SearchQuery = serde_json::from_value(json!({"query_text": "", "max_results": 0,
        "filter": {"match_all": {}},
        "aggs": {"t": {"terms": {"field": "custodian", "size": 1},
                       "aggs": {"one": {"top_hits": {"size": 2, "_source": ["custodian"]}}}}}}))
    .unwrap();
    let (result, _) = Searcher::new(f.root.clone())
        .search_with_doc_store_hydrator(&f.ns, &f.manifest, &q, None, Some(&hydrate))
        .unwrap();
    let aggs = serde_json::to_value(result.aggregations.unwrap()).unwrap();
    let buckets = aggs["t"]["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 1);
    let hits = buckets[0]["one"]["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 2);
    assert!(hits
        .iter()
        .all(|h| h["_source"]["custodian"] == buckets[0]["key"]));
    // Three custodians had winners; only the kept bucket's two were read.
    assert_eq!(
        fetched.lock().unwrap().len(),
        2,
        "{:?}",
        fetched.lock().unwrap()
    );
}

#[test]
fn top_hits_requests_are_validated() {
    let parse = |aggs: serde_json::Value| {
        serde_json::from_value::<SearchQuery>(json!({"query_text": "", "aggs": aggs}))
    };
    for (aggs, needle) in [
        (
            json!({"t": {"top_hits": {"size": 101}}}),
            "exceeds the maximum",
        ),
        (
            json!({"t": {"top_hits": {"from": 90, "size": 11}}}),
            "exceeds the maximum",
        ),
        (
            json!({"t": {"top_hits": {"highlight": {}}}}),
            "not supported",
        ),
        (
            json!({"t": {"top_hits": {"sort": [{"a": {"order": "up"}}]}}}),
            "order",
        ),
        (
            json!({"t": {"top_hits": {}, "aggs": {"x": {"max": {"field": "a"}}}}}),
            "sub-aggregations",
        ),
        (json!({"t": {"filter": null}}), "needs a filter"),
        (
            json!({"t": {"reverse_nested": {}, "aggs": {"x": {"max": {"field": "a"}}}}}),
            "inside a `nested`",
        ),
    ] {
        let err = match parse(aggs.clone()) {
            Err(e) => e.to_string(),
            Ok(q) => q
                .aggs
                .iter()
                .find_map(|(name, agg)| agg.validate(name).err())
                .unwrap_or_else(|| panic!("{aggs} was accepted")),
        };
        assert!(err.contains(needle), "{aggs}: {err}");
    }
    // A query round-trips through its serialized form (shard fan-out).
    let q = parse(json!({"t": {"top_hits": {"size": 2, "sort": ["_score", {"a": {"order": "asc", "missing": "_first"}}],
        "_source": {"includes": ["a*"], "excludes": ["ab"]}}}}))
    .unwrap();
    let again: SearchQuery = serde_json::from_value(serde_json::to_value(&q).unwrap()).unwrap();
    assert_eq!(
        serde_json::to_value(&q.aggs["t"]).unwrap(),
        serde_json::to_value(&again.aggs["t"]).unwrap()
    );
}

#[test]
fn source_filters_follow_dotted_paths() {
    let source = json!({"a": {"b": 1, "c": 2}, "list": [{"x": 1, "y": 2}, {"x": 3}], "z": 9});
    let map = source.as_object().unwrap().clone();
    let filter = |v: serde_json::Value| {
        let mut q: serde_json::Value = json!({"size": 1, "_source": v});
        q["size"] = json!(1);
        let th = kosha_core::AggTopHits::from_json(q).unwrap();
        serde_json::Value::Object(th.source.apply(map.clone()).unwrap_or_default())
    };
    assert_eq!(filter(json!(["a.b"])), json!({"a": {"b": 1}}));
    assert_eq!(filter(json!("a")), json!({"a": {"b": 1, "c": 2}}));
    assert_eq!(
        filter(json!(["list.x"])),
        json!({"list": [{"x": 1}, {"x": 3}]})
    );
    assert_eq!(
        filter(json!({"excludes": ["a.c", "list"]})),
        json!({"a": {"b": 1}, "z": 9})
    );
    assert_eq!(filter(json!(["a.*"])), json!({"a": {"b": 1, "c": 2}}));
    assert_eq!(filter(json!(true)), source);
    // Relative to a nested element: full paths in, relative keys out.
    let th = kosha_core::AggTopHits::from_json(json!({"_source": ["outer.x"]})).unwrap();
    let element = json!({"x": 1, "y": 2}).as_object().unwrap().clone();
    assert_eq!(
        serde_json::Value::Object(th.source.apply_at(element, "outer").unwrap()),
        json!({"x": 1})
    );
}

/// A value at the nested path that is not an object (an old opaque encoding
/// of the same field) fails the aggregation instead of being left out.
#[test]
fn nested_aggregation_refuses_values_that_are_not_objects() {
    let root = temp_root("not-objects");
    let mut segments = corpus();
    let mut fields = segments[0][0].fields();
    for f in &mut fields {
        if f.name == "batesAssignments" {
            f.value = format!("\u{1}{}", f.value);
        }
    }
    let ns = NamespaceId("ns".into());
    let (_, mut manifest) = build(&root, &segments);
    // One more segment: a tagged value, and the empty list (allowed).
    let id = SegmentId("seg_old".into());
    let mut writer = SegmentWriter::new(id.clone(), root.join(&ns.0).join(&id.0));
    writer.add_document(DocumentId("old:0".into()), fields);
    writer.add_document(
        DocumentId("old:1".into()),
        vec![
            Field::keyword("documentId", "old"),
            Field::keyword("batesAssignments", "[]"),
        ],
    );
    let footer = writer.finalize(Bm25Params::default()).unwrap();
    manifest.segments.push(ManifestEntry {
        segment_id: id,
        doc_count: footer.doc_count,
        size_bytes: None,
        time_bounds: None,
        inverted_prefix_index: false,
    });
    manifest.remember_segment_footer(footer);
    segments.clear();
    let run = |filter: serde_json::Value| {
        let q: SearchQuery = serde_json::from_value(json!({"query_text": "", "max_results": 0,
            "filter": filter,
            "aggs": {"s": {"nested": {"path": "batesAssignments"}}}}))
        .unwrap();
        Searcher::new(root.clone()).search(&ns, &manifest, &q, None)
    };
    let err = run(json!({"match_all": {}})).unwrap_err().to_string();
    assert!(err.contains("1 matching document(s)"), "{err}");
    // Not matched, not counted: the empty list alone is fine.
    let ok = run(json!({"term": {"documentId": "old"}})).unwrap();
    let aggs = serde_json::to_value(ok.aggregations.unwrap()).unwrap();
    assert_eq!(aggs["s"]["doc_count"], json!(0));
    let _ = std::fs::remove_dir_all(&root);
}
