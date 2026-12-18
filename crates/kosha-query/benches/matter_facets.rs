//! cargo bench -p kosha-query --bench matter_facets
//! Time a synthetic overview and people queries with high-cardinality
//! single and multi-valued fields. An explicit count order forces eager
//! evaluation as a parity oracle for the adaptive default. One warmup,
//! six measured trials in rotating order. No network or backend included.
//!
//! Append `-- --cardinality` to isolate the four document-count paths.
//! This mode runs eight segments, one warmup and seven trials, excluding
//! request construction and JSON conversion. Override the default dataset
//! size with KOSHA_FACET_BENCH_CHUNKS (a multiple of 40).
use kosha_core::{
    Bm25Params, DocumentId, Field, Manifest, ManifestEntry, NamespaceId, SearchQuery, SegmentId,
};
use kosha_query::Searcher;
use kosha_segment::SegmentWriter;
use serde_json::{json, Value};

use std::time::Instant;

fn main() {
    let counts = std::env::args().any(|a| a == "--cardinality");
    let default = if counts { 240_000 } else { 100_000 };
    let n: usize =
        std::env::var("KOSHA_FACET_BENCH_CHUNKS").map_or(default, |s| s.parse().unwrap());
    assert!(n >= 40 && n.is_multiple_of(40));
    for (per_file, multi) in [(10, false), (2, false), (10, true)] {
        if counts && multi {
            continue;
        }
        println!("chunks={n} chunks_per_file={per_file} multi={multi}");
        run_case(n, per_file, multi, counts);
    }
}

fn run_case(n: usize, perfile: usize, multi: bool, counts: bool) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_owned();
    let ns = NamespaceId("ns".into());
    let mut m = Manifest {
        version: 1,
        ..Default::default()
    };
    let address = if multi {
        "recipientEmails"
    } else {
        "senderEmail"
    };
    let segments = if counts { 8 } else { 4 };
    for s in 0..segments {
        let id = SegmentId(format!("s{s}"));
        // Match the production writer even on developer machines defaulting to v1.
        let mut w = SegmentWriter::new(id.clone(), root.join("ns").join(&id.0))
            .with_filters_write_version(2);
        for i in s * n / segments..(s + 1) * n / segments {
            let f = i / perfile;
            let mut fields = vec![
                Field::keyword(
                    "documentId",
                    if counts {
                        format!("00b821f550f5db10508b{f:012}")
                    } else {
                        format!("file{f:08}")
                    },
                ),
                Field::keyword("custodian", format!("cust{}", f % 45)),
                Field::keyword("fileType", format!("type{}", f % 8)),
                Field::keyword(
                    address,
                    if multi {
                        json!([format!("sender{f}@x.co"), format!("team{}@x.co", f % 100)])
                            .to_string()
                    } else {
                        format!("sender{f}@x.co")
                    },
                ),
                Field::keyword("sender", format!("Sender {f} <sender{f}@x.co>")),
                Field::keyword("team", format!("team{}", f % 100)),
                Field::keyword("matterId", "abc"),
                Field::text(
                    "text",
                    if i % 2 == 0 {
                        "word filler filler filler filler filler"
                    } else {
                        "word word word"
                    },
                ),
                Field {
                    name: "sentAt".into(),
                    field_type: kosha_core::FieldType::Date,
                    value: "2023-01-01T00:00:00Z".into(),
                },
            ];
            if f % 3 != 2 {
                fields.push(Field::keyword("bates__start", json!([f]).to_string()));
                let assignments = json!([{
                    "prefix":"ABC", "start":f, "end":f+1,
                    "startLabel":format!("S{f}"), "endLabel":format!("E{}",f+1)
                }]);
                fields.push(Field::keyword("batesAssignments", assignments.to_string()));
            }
            w.add_document(DocumentId(format!("{i:08}")), fields);
        }
        let footer = w.finalize(Bm25Params::default()).unwrap();
        m.segments.push(ManifestEntry {
            segment_id: id,
            doc_count: footer.doc_count,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        });
        m.remember_segment_footer(footer);
    }
    let se = Searcher::new(root);
    let docs = json!({"cardinality":{"field":"documentId","precision_threshold":40000}});
    let edge = |field: &str, order: &str, label: &str| {
        json!({"top_hits": {
            "size": 1,
            "sort": [{format!("batesAssignments.{field}"): {
                "order":order, "unmapped_type":"integer"
            }}],
            "_source": [format!("batesAssignments.{label}"), format!("batesAssignments.{field}")]
        }})
    };
    let overview = json!({
        "documents":docs,
        "types":{"terms":{"field":"fileType","size":50},"aggs":{"docs":docs}},
        "custodians":{"terms":{"field":"custodian","size":50},"aggs":{"docs":docs}},
        "first":{"min":{"field":"sentAt"}},
        "last":{"max":{"field":"sentAt"}},
        "stamps":{"nested":{"path":"batesAssignments"},"aggs":{
            "prefixes":{
                "terms":{"field":"batesAssignments.prefix","size":20},
                "aggs":{
                    "first":edge("start","asc","startLabel"),
                    "last":edge("end","desc","endLabel"),
                    "documents":{"reverse_nested":{},"aggs":{"docs":docs}}
                }
            }
        }},
        "unstamped":{
            "filter":{"bool":{"must_not":[{"nested":{
                "path":"batesAssignments","query":{"exists":{"field":"batesAssignments.start"}}
            }}]}},
            "aggs":{"docs":docs}
        }
    });
    if counts {
        let mut base = overview;
        base.as_object_mut().unwrap().remove("stamps");
        base.as_object_mut().unwrap().remove("unstamped");
        compare_summary(&se, &ns, &m, &base);
        count_paths(
            &se,
            &ns,
            &m,
            n / perfile,
            [
                ("root", json!({"a":docs}), "/a/value"),
                (
                    "filter",
                    json!({"a":{"filter":{"match_all":{}},"aggs":{"docs":docs}}}),
                    "/a/docs/value",
                ),
                (
                    "terms",
                    json!({"a":{"terms":{"field":"matterId","size":1},"aggs":{"docs":docs}}}),
                    "/a/buckets/0/docs/value",
                ),
                ("overview_without_bates", base, "/documents/value"),
            ],
        );
        return;
    }
    compare_summary(&se, &ns, &m, &overview);
    let bucket = |field: &str, k: usize, subs: Value| json!({"a":{"terms":{"field":field,"size":k},"aggs":subs}});
    let sub = json!({"docs":docs,"hit":{"top_hits":{"size":1,"_source":["sender"]}}});
    let flat = json!({"unstamped":{"filter":{"bool":{"must_not":[{"exists":{"field":"bates__start"}}]}},"aggs":{"docs":docs}}});
    let mut alt = overview.clone();
    alt["unstamped"] = flat["unstamped"].clone();
    let run = |a: &Value, filter: &Value| -> Value {
        let q: SearchQuery = serde_json::from_value(
            json!({"query_text":"","max_results":0,"filter":filter,"aggs":a}),
        )
        .unwrap();
        let r = se.search(&ns, &m, &q, None).unwrap();
        serde_json::to_value(r.aggregations.unwrap()).unwrap()
    };
    let filter = json!({"term":{"matterId":"abc"}});
    let people = |size, eager| {
        let mut a = bucket(address, size, sub.clone());
        if eager {
            a["a"]["terms"]["order"] = json!({"_count":"desc"});
        }
        run(&a, &filter)
    };
    let mut timings = [vec![], vec![], vec![], vec![], vec![], vec![]];
    for t in 0..7 {
        let mut results = [
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ];
        for x in 0..6 {
            let i = (x + t) % 6;
            let now = Instant::now();
            results[i] = match i {
                0 => run(&overview, &filter),
                1 => run(&alt, &filter),
                2 => people(30, false),
                3 => people(30, true),
                4 => people(2000, false),
                _ => people(2000, true),
            };
            if t != 0 {
                timings[i].push(now.elapsed().as_micros());
            }
        }
        assert_eq!(results[0], results[1]);
        assert_eq!(results[2], results[3]);
        assert_eq!(results[4], results[5]);
    }
    for (name, t) in [
        "nested", "flat", "people30", "eager30", "people2k", "eager2k",
    ]
    .iter()
    .zip(timings.iter_mut())
    {
        t.sort();
        println!("{name} median_us={} all={t:?}", (t[2] + t[3]) / 2);
    }
}

fn count_paths(
    searcher: &Searcher,
    ns: &NamespaceId,
    manifest: &Manifest,
    actual: usize,
    cases: [(&str, Value, &str); 4],
) {
    let mut samples = vec![Vec::new(); cases.len()];
    let mut expected = None;
    for trial in 0..8 {
        for i in 0..cases.len() {
            let k = (i + trial) % cases.len();
            let (_, aggs, pointer) = &cases[k];
            let q: SearchQuery = serde_json::from_value(json!({
                "query_text":"","filter":{"term":{"matterId":"abc"}},"max_results":0,"aggs":aggs
            }))
            .unwrap();
            let start = Instant::now();
            let (r, stats) = searcher.search_with_stats(ns, manifest, &q, None).unwrap();
            let wall = start.elapsed().as_secs_f64() * 1000.;
            let result = serde_json::to_value(r.aggregations.unwrap()).unwrap();
            let count = result.pointer(pointer).unwrap().as_u64().unwrap() as usize;
            assert_eq!(count, *expected.get_or_insert(count));
            if actual <= 40_000 {
                assert_eq!(count, actual);
            }
            let agg = stats.aggregations;
            assert_eq!(agg.top_hits_fetched, 0);
            if cases[k].0 == "overview_without_bates" {
                assert_eq!(agg.summary_hits, manifest.segments.len());
                assert_eq!(agg.summary_builds + agg.summary_bypasses, 0);
            }
            if trial > 0 {
                samples[k].push([
                    wall,
                    stats.score_wall_ms,
                    stats.materialize_wall_ms,
                    agg.collect_total_ms,
                    agg.merge_ms,
                    agg.render_ms,
                ]);
            }
        }
    }
    println!("actual={actual} reported={}", expected.unwrap());
    for ((name, _, _), times) in cases.iter().zip(samples) {
        print!("{name}");
        for (i, label) in [
            "wall",
            "score",
            "materialize",
            "collect_total",
            "merge",
            "render",
        ]
        .iter()
        .enumerate()
        {
            let mut v: Vec<_> = times.iter().map(|row| row[i]).collect();
            v.sort_by(f64::total_cmp);
            print!(" {label}_ms={:.3}", v[v.len() / 2]);
        }
        println!();
    }
}

// Explicit default count ordering bypasses the overview summary. Keep
// everything else (including the filter, size and readers) identical.
fn compare_summary(se: &Searcher, ns: &NamespaceId, manifest: &Manifest, base: &Value) {
    let mut eager = base.clone();
    eager["types"]["terms"]["order"] = json!({"_count":"desc"});
    let run = |aggs: &Value| {
        let q: SearchQuery = serde_json::from_value(json!({
            "query_text":"","filter":{"term":{"matterId":"abc"}},"max_results":0,"aggs":aggs
        }))
        .unwrap();
        let start = Instant::now();
        let (r, stats) = se.search_with_stats(ns, manifest, &q, None).unwrap();
        (
            start.elapsed().as_micros(),
            stats.aggregations,
            serde_json::to_value(r.aggregations.unwrap()).unwrap(),
        )
    };
    let (_, _, oracle) = run(&eager);
    let (build, a, out) = run(base);
    assert_eq!(out, oracle);
    assert_eq!(a.summary_builds, manifest.segments.len());
    let mut samples = [vec![], vec![]];
    for i in 0..7 {
        for j in [i % 2, 1 - i % 2] {
            let (time, a, out) = run(if j == 0 { &eager } else { base });
            assert_eq!(out, oracle);
            assert_eq!(a.summary_hits, j * manifest.segments.len());
            assert_eq!(a.summary_builds + a.summary_bypasses, 0);
            samples[j].push(time);
        }
    }
    for t in &mut samples {
        t.sort_unstable();
    }
    println!(
        "overview segments={} build_us={build} uncached_median_us={} summary_median_us={}",
        manifest.segments.len(),
        samples[0][3],
        samples[1][3]
    );
}
