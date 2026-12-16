//! Loading a 10,000-row `_id` page (A3) and reading documents by id (A2)
//! over a few large, fully overlapping segments written as production
//! writes them (columnar filters v2, zstd doc store with a trained
//! dictionary).
//!
//! Rows look like the turbopuffer port's chunk rows: `id` keyword equal to
//! the row id, a dozen keyword / list / date / number attributes, `content`
//! (~1.5 KB) and its pre-tokenized `content__t` copy, a title and its
//! tokens. No vector: the page shapes measured never return it.
//!
//! Page shapes (the backend's body, `kosha_backend.search_body`):
//! `filter: {range: {id: {gt: cursor}}}`, `sort: [_id asc]`, page 10,000,
//! with `source_includes` either every stored attribute (chunk reads:
//! `_attrs(False)`) or `["id"]` (`include_attributes=False`).
//!
//! Run:
//! ```text
//! KOSHA_BENCH_SEGS=5 KOSHA_BENCH_DOCS=100000 KOSHA_BENCH_PAGE=10000 \
//!   cargo bench -p kosha-query --bench page_load
//! ```
//! `KOSHA_BENCH_LOOP=<shape>` repeats one page shape forever (for a
//! sampling profiler).

use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

use kosha_core::{
    Bm25Params, DocumentId, Field, Manifest, ManifestEntry, NamespaceId, SearchQuery, SegmentId,
};
use kosha_query::Searcher;
use kosha_segment::{DocStoreZstdConfig, SegmentWriter};

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn id_of(s: usize, d: usize) -> String {
    format!("{:016x}", mix(((s as u64) << 32) | d as u64))
}

/// Pseudo-random words from a 20K vocabulary, so the text compresses like
/// prose rather than like a repeated string.
fn words(seed: u64, n: usize) -> String {
    let mut out = String::with_capacity(n * 7);
    let mut x = seed;
    for i in 0..n {
        x = mix(x);
        if i > 0 {
            out.push(' ');
        }
        let r = (x % 20_000) as f64 / 20_000.0;
        out.push_str(&format!("w{}", (r * r * 20_000.0) as u32));
    }
    out
}

pub const ATTRS: &[&str] = &[
    "id",
    "documentId",
    "matterId",
    "userId",
    "fileType",
    "custodian",
    "senderEmail",
    "file_path",
    "recipientEmails",
    "tags",
    "sentAt",
    "pageNumber",
    "startMs",
    "isHot",
    "title",
    "title__t",
    "content",
    "content__t",
];

fn row(s: usize, d: usize) -> (String, Vec<Field>) {
    let id = id_of(s, d);
    let seed = mix(((s as u64) << 40) ^ d as u64);
    let content = words(seed, 220);
    let title = words(seed ^ 1, 8);
    let doc = format!("doc-{:08x}", (seed >> 20) as u32 % 50_000);
    let fields = vec![
        Field::keyword("id", id.clone()),
        Field::keyword("documentId", doc.clone()),
        Field::keyword("matterId", "1f0c6d2e-7a51-4c1b-9a0e-3c2b6e9f8d41"),
        Field::keyword("userId", "user-7"),
        Field::keyword("fileType", ["pdf", "msg", "docx", "xlsx"][d % 4]),
        Field::keyword("custodian", format!("custodian {}", d % 37)),
        Field::keyword("senderEmail", format!("person{}@example.com", d % 911)),
        Field::keyword("file_path", format!("/matter/box {}/{}.pdf", d % 97, doc)),
        Field::keyword(
            "recipientEmails",
            format!("[\"a{}@example.com\",\"b{}@example.com\"]", d % 13, d % 17),
        ),
        Field::keyword("tags", format!("[\"t{}\",\"t{}\"]", d % 7, d % 11)),
        Field::date_val(
            "sentAt",
            format!("2021-0{}-1{}T10:00:00Z", 1 + d % 9, d % 10),
        ),
        Field::integer("pageNumber", (d % 300) as i64),
        Field::integer("startMs", (d * 1000) as i64),
        Field::boolean("isHot", d.is_multiple_of(5)),
        Field::keyword("title", title.clone()),
        Field::text("title__t", title),
        Field::keyword("content", content.clone()),
        Field::text("content__t", content),
    ];
    (id, fields)
}

fn build(work: &Path, ns: &NamespaceId, segs: usize, docs: usize) -> Manifest {
    let marker = work.join(format!("built-v3-{segs}x{docs}"));
    let reuse = marker.exists();
    if !reuse {
        let _ = std::fs::remove_dir_all(work);
    }
    let mut entries = Vec::with_capacity(segs);
    for s in 0..segs {
        let seg_id = SegmentId(format!("s{s}"));
        if !reuse {
            let t = Instant::now();
            let seg_dir = work.join(&ns.0).join(&seg_id.0);
            // As `kosha-server` writes by default (CHANGELOG #985/#986, the
            // benchmark workflow's level/dictionary).
            let mut w = SegmentWriter::new(seg_id.clone(), seg_dir)
                .with_filters_write_version(2)
                .with_doc_store_zstd(Some(DocStoreZstdConfig::with_dict_bytes(1, 16 * 1024)));
            for d in 0..docs {
                let (id, fields) = row(s, d);
                w.add_document(DocumentId(id), fields);
            }
            w.finalize(Bm25Params::default()).unwrap();
            eprintln!(
                "  built s{s}: {docs} docs in {:.1}s",
                t.elapsed().as_secs_f64()
            );
        }
        entries.push(ManifestEntry {
            segment_id: seg_id,
            doc_count: docs as u32,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        });
    }
    if !reuse {
        std::fs::write(&marker, b"").unwrap();
    }
    Manifest {
        version: 1,
        segments: entries,
        ..Default::default()
    }
}

fn page_query(cursor: &str, page: usize, includes: &[&str]) -> SearchQuery {
    serde_json::from_value(serde_json::json!({
        "query_text": "",
        "max_results": page,
        "source_includes": includes,
        "sort": [{"_id": {"order": "asc"}}],
        "filter": {"range": {"id": {"gt": cursor}}},
    }))
    .unwrap()
}

/// `doc_read::seek_id`'s body before this change (`search_after` one past
/// the id, `_id` descending, one hit) and after (`ids` filter).
fn get_query(shape: &str, id: &str) -> SearchQuery {
    let body = match shape {
        "seek" => serde_json::json!({
            "query_text": "", "max_results": 1,
            "filter": {"match_all": {}},
            "sort": [{"_id": {"order": "desc"}}],
            "search_after": [format!("{id}\0")],
            "source_includes": ["content", "page", "page_count"],
        }),
        _ => serde_json::json!({
            "query_text": "", "max_results": 1,
            "filter": {"ids": {"values": [id]}},
            "source_includes": ["content", "page", "page_count"],
        }),
    };
    serde_json::from_value(body).unwrap()
}

fn main() {
    let segs = env_usize("KOSHA_BENCH_SEGS", 5);
    let docs = env_usize("KOSHA_BENCH_DOCS", 100_000);
    let page = env_usize("KOSHA_BENCH_PAGE", 10_000);
    let iters = env_usize("KOSHA_BENCH_ITERS", 7);
    let work = std::env::temp_dir().join("kosha-bench-page-load");
    let ns = NamespaceId("bench".into());
    let manifest = build(&work, &ns, segs, docs);
    let total = segs * docs;
    let mut all: Vec<String> = (0..segs)
        .flat_map(|s| (0..docs).map(move |d| id_of(s, d)))
        .collect();
    all.sort_unstable();
    let searcher = Searcher::new(work.clone());
    // Opens + id-column checks.
    let warm = page_query(&all[0], page, &["id"]);
    searcher
        .search_with_stats(&ns, &manifest, &warm, None)
        .unwrap();

    let shapes: [(&str, &[&str]); 2] = [("all-attrs", ATTRS), ("id-only", &["id"])];
    // `KOSHA_BENCH_DUMP=<file>`: write whole page bodies of several shapes
    // (for a byte comparison of two builds) and stop.
    if let Ok(path) = std::env::var("KOSHA_BENCH_DUMP") {
        let mut out = Vec::new();
        let bodies: Vec<(&str, serde_json::Value)> = vec![
            ("all-attrs", serde_json::json!({"source_includes": ATTRS})),
            ("id-only", serde_json::json!({"source_includes": ["id"]})),
            ("everything", serde_json::json!({})),
            (
                "excludes",
                serde_json::json!({"source_excludes": ["content__t", "title__t"]}),
            ),
            (
                "pattern",
                serde_json::json!({"source_includes": ["title*", "id"]}),
            ),
            ("none", serde_json::json!({"source_includes": []})),
        ];
        for (label, extra) in bodies {
            for p in [0usize, total / 2, total - page - 1] {
                let mut body = serde_json::json!({
                    "query_text": "", "max_results": page,
                    "sort": [{"_id": {"order": "asc"}}],
                    "filter": {"range": {"id": {"gt": all[p]}}},
                });
                for (k, v) in extra.as_object().unwrap() {
                    body[k] = v.clone();
                }
                let q: SearchQuery = serde_json::from_value(body).unwrap();
                let r = searcher.search(&ns, &manifest, &q, None).unwrap();
                out.extend_from_slice(format!("{label} {p}\n").as_bytes());
                out.extend_from_slice(&serde_json::to_vec(&r).unwrap());
                out.push(b'\n');
            }
        }
        for shape in ["seek", "ids"] {
            for i in 0..50usize {
                let id = &all[(mix(i as u64) as usize) % total];
                let r = searcher
                    .search(&ns, &manifest, &get_query(shape, id), None)
                    .unwrap();
                out.extend_from_slice(&serde_json::to_vec(&r.results).unwrap());
                out.push(b'\n');
            }
        }
        std::fs::write(path, out).unwrap();
        return;
    }
    if let Ok(shape) = std::env::var("KOSHA_BENCH_LOOP") {
        let includes = shapes.iter().find(|(s, _)| *s == shape).unwrap().1;
        let mut p = 1usize;
        loop {
            let q = page_query(&all[p % (total - page)], page, includes);
            black_box(
                searcher
                    .search_with_stats(&ns, &manifest, &q, None)
                    .unwrap(),
            );
            p += 7919;
        }
    }
    println!("\n  {segs} segs x {docs} docs = {total} rows, page = {page}");
    for (shape, includes) in shapes {
        let (mut wall, mut score, mut mat, mut json, mut bytes) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new(), 0usize);
        for i in 0..=iters {
            let p = (total / 3 + i * 7919) % (total - page);
            let q = page_query(&all[p], page, includes);
            let t = Instant::now();
            let (r, st) = searcher
                .search_with_stats(&ns, &manifest, &q, None)
                .unwrap();
            let ms = t.elapsed().as_secs_f64() * 1e3;
            assert_eq!(r.results.len(), page);
            assert_eq!(r.results[0].doc_id.0, all[p + 1]);
            let t = Instant::now();
            let body = serde_json::to_vec(&r).unwrap();
            let json_ms = t.elapsed().as_secs_f64() * 1e3;
            if i > 0 {
                wall.push(ms);
                score.push(st.score_wall_ms);
                mat.push(st.materialize_wall_ms);
                json.push(json_ms);
                bytes = body.len();
            }
            black_box(body);
        }
        println!(
            "    page {shape:>9}: search {:>8.2} ms (score {:>7.2}, materialize {:>7.2}), \
             serialize {:>7.2} ms, {:>6.1} MB",
            median(wall),
            median(score),
            median(mat),
            median(json),
            bytes as f64 / 1e6,
        );
    }
    for shape in ["seek", "ids"] {
        let mut wall = Vec::new();
        for i in 0..200usize {
            let id = &all[(mix(i as u64) as usize) % total];
            let q = get_query(shape, id);
            let t = Instant::now();
            let (r, _) = searcher
                .search_with_stats(&ns, &manifest, &q, None)
                .unwrap();
            wall.push(t.elapsed().as_secs_f64() * 1e3);
            assert_eq!(r.results.len(), 1);
            assert_eq!(&r.results[0].doc_id.0, id);
        }
        println!("    get-by-id {shape:>5}: median {:>8.3} ms", median(wall));
    }
}
