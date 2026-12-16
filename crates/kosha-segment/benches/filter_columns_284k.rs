//! Filter latency on one Haven-sized (284K-document) columnar segment
//! (OS3): term filters on low- and high-cardinality keyword columns,
//! `terms`, integer and string ranges, `exists`, `must_not`, bool combos,
//! plus the full-column entry walk and per-document value lookups that
//! sorts, aggregations and condition reads make. Uses only APIs that
//! exist before and after the compact column change, so the same file
//! times both.
//!
//! ```text
//! cargo bench -p kosha-segment --bench filter_columns_284k
//! ```

use std::time::Instant;

use kosha_core::{Bm25Params, DocumentId, Field, FilterClause, FilterColumnKind, SegmentId};
use kosha_segment::filter_columns::FilterColumn;
use kosha_segment::{SegmentReader, SegmentWriter};

const DOCS: u32 = 284_000;

fn build(dir: &std::path::Path) -> SegmentReader {
    let mut w = SegmentWriter::new(SegmentId("bench".into()), dir.to_path_buf())
        .with_filters_write_version(2);
    for i in 0..DOCS {
        let mut fields = vec![
            Field::text("t", format!("w{}", i % 13)),
            Field::keyword("matterId", format!("m{}", i % 3)),
            Field::keyword("isHot", if i % 17 == 0 { "true" } else { "false" }),
            Field::keyword("id", format!("{:08x}:{}:{}", i / 20, i % 20, i)),
            Field::keyword("custodian", format!("c{}", i % 40)),
            Field::integer("pageNumber", (i % 20) as i64),
            Field::integer("docBucket", (i / 1000) as i64),
        ];
        if i % 3 != 0 {
            fields.push(Field::float_val("score", (i % 101) as f64 / 8.0));
            fields.push(Field::keyword(
                "sentAt",
                format!("2024-{:02}-{:02}", i % 12 + 1, i % 28 + 1),
            ));
        }
        w.add_document(DocumentId(format!("d{i}")), fields);
    }
    w.finalize(Bm25Params::default()).unwrap();
    SegmentReader::open(dir.to_path_buf()).unwrap()
}

fn time<R>(label: &str, iters: usize, mut f: impl FnMut() -> R) {
    // Warm (first call decodes the column), then median of `iters`.
    std::hint::black_box(f());
    let mut samples: Vec<f64> = (0..iters)
        .map(|_| {
            let t = Instant::now();
            std::hint::black_box(f());
            t.elapsed().as_secs_f64() * 1e6
        })
        .collect();
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let p50 = samples[samples.len() / 2];
    let p90 = samples[samples.len() * 9 / 10];
    println!("{label:<44} p50 {p50:>9.1} us   p90 {p90:>9.1} us");
}

fn main() {
    let dir = std::env::temp_dir().join(format!("kosha-bench-fc284k-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let t = Instant::now();
    let reader = build(&dir);
    eprintln!("built {DOCS} docs in {:.1}s", t.elapsed().as_secs_f64());
    let iters: usize = std::env::var("KOSHA_BENCH_ITERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);

    let clauses: Vec<(&str, serde_json::Value)> = vec![
        (
            "term low-card (matterId)",
            serde_json::json!({"term": {"matterId": "m1"}}),
        ),
        (
            "term high-card (id)",
            serde_json::json!({"term": {"id": "00000abc:3:54963"}}),
        ),
        (
            "terms 5 of 40 (custodian)",
            serde_json::json!({"terms": {"custodian": ["c1","c2","c3","c4","c5"]}}),
        ),
        (
            "range int (pageNumber >= 5)",
            serde_json::json!({"range": {"pageNumber": {"gte": "5"}}}),
        ),
        (
            "range int narrow (docBucket 10..20)",
            serde_json::json!({"range": {"docBucket": {"gte": "10", "lt": "20"}}}),
        ),
        (
            "range string sparse (sentAt Mar-May)",
            serde_json::json!({"range": {"sentAt": {"gte": "2024-03-01", "lt": "2024-06-01"}}}),
        ),
        (
            "range string wide (id > 00001000)",
            serde_json::json!({"range": {"id": {"gt": "00001000"}}}),
        ),
        (
            "exists sparse (sentAt)",
            serde_json::json!({"exists": {"field": "sentAt"}}),
        ),
        (
            "must_not term (isHot=false)",
            serde_json::json!({"bool": {"must_not": [{"term": {"isHot": "false"}}]}}),
        ),
        (
            "bool term+term+range",
            serde_json::json!({"bool": {"filter": [
            {"term": {"matterId": "m1"}}, {"term": {"isHot": "false"}},
            {"range": {"pageNumber": {"lt": "10"}}}]}}),
        ),
        (
            "bool should + must_not exists",
            serde_json::json!({"bool": {
            "should": [{"term": {"matterId": "m0"}}, {"terms": {"custodian": ["c7","c9"]}}],
            "must_not": [{"exists": {"field": "sentAt"}}]}}),
        ),
    ];
    for (label, json) in &clauses {
        let clause: FilterClause = serde_json::from_value(json.clone()).unwrap();
        time(label, iters, || {
            reader.evaluate_filter(&clause).unwrap().count()
        });
    }

    // Sort/aggregation-shaped work straight on the columns.
    let col = |name: &str, kind| reader.filter_column(name, kind).unwrap().unwrap();
    let matter = col("matterId", FilterColumnKind::String);
    let page = col("pageNumber", FilterColumnKind::Integer);
    let id = col("id", FilterColumnKind::String);
    time("entry walk matterId (agg over all)", iters / 4 + 1, || {
        let FilterColumn::String(c) = &*matter else {
            unreachable!()
        };
        c.entries().filter(|(_, v)| v.len() == 2).count()
    });
    time(
        "entry walk pageNumber (agg over all)",
        iters / 4 + 1,
        || {
            let FilterColumn::Integer(c) = &*page else {
                unreachable!()
            };
            c.entries().map(|(_, v)| v).sum::<i64>()
        },
    );
    time("value_for_doc x10k matterId", iters, || {
        let FilterColumn::String(c) = &*matter else {
            unreachable!()
        };
        (0..10_000u32)
            .filter_map(|i| c.value_for_doc(i * 28))
            .count()
    });
    time("value_for_doc x10k id", iters, || {
        let FilterColumn::String(c) = &*id else {
            unreachable!()
        };
        (0..10_000u32)
            .filter_map(|i| c.value_for_doc(i * 28))
            .count()
    });
    let sent = col("sentAt", FilterColumnKind::String);
    time("value_for_doc x10k sentAt (sparse)", iters, || {
        let FilterColumn::String(c) = &*sent else {
            unreachable!()
        };
        (0..10_000u32)
            .filter_map(|i| c.value_for_doc(i * 28))
            .count()
    });

    // Completion with a weight field (kosha-query `complete`): every doc of
    // every scanned term reads its weight from a sparse float column.
    let score = col("score", FilterColumnKind::Float);
    let cust = col("custodian", FilterColumnKind::String);
    let FilterColumn::Float(sc) = &*score else {
        unreachable!()
    };
    let FilterColumn::String(cc) = &*cust else {
        unreachable!()
    };
    let FilterColumn::String(ic) = &*id else {
        unreachable!()
    };
    time(
        "complete weights per-doc: custodian (40 terms)",
        iters / 10 + 1,
        || {
            let mut sum = 0.0;
            for ord in 0..cc.term_count() as u32 {
                cc.for_each_doc(ord, |d| sum += sc.value_for_doc(d).unwrap_or(0.0));
            }
            sum
        },
    );
    time(
        "complete weights per-doc: id (50K singleton terms)",
        iters / 10 + 1,
        || {
            let mut sum = 0.0;
            for ord in 0..50_000u32 {
                ic.for_each_doc(ord, |d| sum += sc.value_for_doc(d).unwrap_or(0.0));
            }
            sum
        },
    );
    time(
        "complete weights per-doc: id (5K singleton terms)",
        iters / 10 + 1,
        || {
            let mut sum = 0.0;
            for ord in 0..5_000u32 {
                ic.for_each_doc(ord, |d| sum += sc.value_for_doc(d).unwrap_or(0.0));
            }
            sum
        },
    );
    // BRANCH-ONLY-BEGIN (ColumnDocs::for_each_wanted does not exist before OS3)
    // As kosha-query `complete` now reads weights: per-doc lookups until
    // they pass 1/32 of the segment's docs, then one pass lays the weights
    // out per doc (8 B/doc, per request and segment).
    let lazy_table = |c: &kosha_segment::filter_columns::StringColumn,
                      ords: std::ops::Range<u32>| {
        let values = sc.values();
        let mut table: Option<Vec<f64>> = None;
        let mut lookups = 0usize;
        let after = DOCS as usize / 32;
        let mut sum = 0.0;
        for ord in ords {
            c.for_each_doc(ord, |d| {
                if table.is_none() {
                    lookups += 1;
                    if lookups > after {
                        let mut t = vec![0.0f64; DOCS as usize];
                        sc.docs().for_each(|i, d| t[d as usize] = values[i]);
                        table = Some(t);
                    }
                }
                sum += match &table {
                    Some(t) => t[d as usize],
                    None => sc.value_for_doc(d).unwrap_or(0.0),
                };
            });
        }
        sum
    };
    time(
        "weight table build (one pass, 8 B/doc)",
        iters / 10 + 1,
        || {
            let values = sc.values();
            let mut t = vec![0.0f64; DOCS as usize];
            sc.docs().for_each(|i, d| t[d as usize] = values[i]);
            t
        },
    );
    time("weight lookups x23.6K, sparse", iters / 10 + 1, || {
        (0..23_666u32)
            .filter_map(|i| sc.value_for_doc(i * 12))
            .sum::<f64>()
    });
    time(
        "complete weights lazy table: custodian (40 terms)",
        iters / 10 + 1,
        || lazy_table(cc, 0..cc.term_count() as u32),
    );
    time(
        "complete weights lazy table: id (50K singleton terms)",
        iters / 10 + 1,
        || lazy_table(ic, 0..50_000),
    );
    time(
        "complete weights lazy table: id (5K singleton terms)",
        iters / 10 + 1,
        || lazy_table(ic, 0..5_000),
    );

    // Rank/merge switch of `for_each_wanted` on a sparse single-valued
    // column: time both strategies over a sweep of candidate densities.
    let docs = sc.docs();
    let n = docs.len();
    println!("for_each_wanted sweep on sparse column ({n} entries over {DOCS} docs):");
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    for &cands in &[
        16usize, 64, 256, 1_024, 2_048, 4_096, 8_192, 16_384, 65_536, 189_000,
    ] {
        let mut wanted: Vec<u32> = (0..cands)
            .map(|_| {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                ((x >> 33) % DOCS as u64) as u32
            })
            .collect();
        wanted.sort_unstable();
        wanted.dedup();
        let run = |ratio: usize| {
            let reps = 20;
            let mut best = f64::MAX;
            for _ in 0..reps {
                let t = Instant::now();
                let mut acc = 0usize;
                docs.for_each_wanted_with_ratio(&wanted, ratio, |wi, i| acc += wi ^ i);
                std::hint::black_box(acc);
                best = best.min(t.elapsed().as_secs_f64() * 1e9);
            }
            best
        };
        let (rank, merge) = (run(0), run(usize::MAX));
        let span = n; // candidates spread over the whole column
        println!(
            "  candidates {:>7}  merge {:>10.0} ns ({:.2} ns/entry)  rank {:>10.0} ns ({:.1} ns/cand)  span/cand {:>6.1}  rank/merge-step {:>5.1}  {}",
            wanted.len(),
            merge,
            merge / span as f64,
            rank,
            rank / wanted.len() as f64,
            span as f64 / wanted.len() as f64,
            (rank / wanted.len() as f64) / (merge / span as f64),
            if rank < merge { "rank wins" } else { "merge wins" }
        );
    }
    // BRANCH-ONLY-END
    let _ = std::fs::remove_dir_all(&dir);
}
