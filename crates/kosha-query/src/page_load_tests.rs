//! Materializing a result page (`Searcher::materialize_page`): the page's
//! documents are read per segment in doc-store order through one open file
//! (or cached span) and only the returned fields are decoded. Every page
//! must hold exactly what reading each hit's whole record and keeping its
//! returned fields gives, in page order, whether the doc store is a whole
//! local file, cached spans, or spans a hydrator fetches during the page;
//! with and without zstd; with sidecar vectors returned or not; and with a
//! highlight on a field the page does not return.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use kosha_core::{
    Bm25Params, DocumentId, Field, Manifest, ManifestEntry, NamespaceId, SearchQuery, SearchResult,
    SegmentId,
};
use kosha_segment::{span_cache, DocStoreZstdConfig, SegmentReader, SegmentWriter};
use serde_json::{json, Value};

use crate::{PageSegment, Searcher};

struct Corpus {
    ns: NamespaceId,
    manifest: Manifest,
    root: std::path::PathBuf,
}

impl Drop for Corpus {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// `s0` zstd with a vector field (sidecar `doc_vectors.bin`), `s1` raw,
/// `s2` zstd without vectors. Field order varies per document and one
/// field name repeats, so "kept in stored order" is exercised.
fn corpus(name: &str) -> Corpus {
    let root = std::env::temp_dir().join(format!("kosha-page-load-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let ns = NamespaceId("ns".into());
    let mut entries = Vec::new();
    for (s, zstd, vectors) in [(0u32, true, true), (1, false, false), (2, true, false)] {
        let seg = SegmentId(format!("s{s}"));
        let mut w = SegmentWriter::new(seg.clone(), root.join(&ns.0).join(&seg.0))
            .with_filters_write_version(2);
        if zstd {
            w = w.with_doc_store_zstd(Some(DocStoreZstdConfig::with_dict_bytes(1, 4096)));
        }
        let count = 400u32;
        for d in 0..count {
            let id = format!("s{s}-{d:04}");
            let mut fields = vec![
                Field::keyword("id", id.clone()),
                Field::text("body", format!("alpha beta gamma {d} delta {}", d * 7)),
                Field::keyword("title", format!("title é {d}")),
                Field::integer("n", d as i64),
            ];
            if d.is_multiple_of(3) {
                fields.push(Field::keyword("tag", "x"));
                fields.push(Field::keyword("tag", format!("y{d}")));
            }
            if d.is_multiple_of(2) {
                fields.reverse();
            }
            if vectors {
                fields.push(Field::vector(
                    "vec",
                    (0..8).map(|i| (d + i) as f32 / 10.0).collect(),
                ));
            }
            w.add_document(DocumentId(id), fields);
        }
        w.finalize(Bm25Params::default()).unwrap();
        entries.push(ManifestEntry {
            segment_id: seg,
            doc_count: count,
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
            ..Default::default()
        },
        root,
    }
}

fn query(body: Value) -> SearchQuery {
    serde_json::from_value(body).unwrap()
}

/// The page as returned: ids, scores, fields, highlights, sort values.
fn page_of(r: &SearchResult) -> Value {
    serde_json::to_value(&r.results).unwrap()
}

/// What each hit should carry: its whole stored record (sidecar vectors
/// filled in), cut to the fields the request returns.
fn oracle_fields(c: &Corpus, q: &SearchQuery, r: &SearchResult) -> Vec<Value> {
    let mut readers: HashMap<String, (SegmentReader, HashMap<String, u32>)> = HashMap::new();
    for e in &c.manifest.segments {
        let reader = SegmentReader::open(c.root.join(&c.ns.0).join(&e.segment_id.0)).unwrap();
        let seqs = reader
            .iter_doc_meta()
            .map(|m| (m.doc_id.to_string(), m.doc_seq))
            .collect();
        readers.insert(e.segment_id.0.clone(), (reader, seqs));
    }
    r.results
        .iter()
        .map(|hit| {
            let seg = hit.doc_id.0.split('-').next().unwrap();
            let (reader, seqs) = &readers[seg];
            let mut record = reader
                .doc_record_full(seqs[&hit.doc_id.0])
                .unwrap()
                .unwrap();
            if q.source_includes.is_some() || q.source_excludes.is_some() {
                record.fields.retain(|f| q.returns_field(&f.name));
            }
            serde_json::to_value(&record.fields).unwrap()
        })
        .collect()
}

fn bodies() -> Vec<(&'static str, Value)> {
    let base = |extra: Value| {
        let mut body = json!({"query_text": "", "max_results": 1000,
                              "filter": {"match_all": {}},
                              "sort": [{"_id": {"order": "asc"}}]});
        for (k, v) in extra.as_object().unwrap() {
            body[k] = v.clone();
        }
        body
    };
    vec![
        ("everything", base(json!({}))),
        ("id only", base(json!({"source_includes": ["id"]}))),
        ("no fields", base(json!({"source_includes": []}))),
        (
            "vector + title",
            base(json!({"source_includes": ["vec", "title"]})),
        ),
        (
            "excludes",
            base(json!({"source_excludes": ["body", "vec"]})),
        ),
        ("pattern", base(json!({"source_includes": ["t*"]}))),
        (
            "repeated name",
            base(json!({"source_includes": ["tag", "n"]})),
        ),
        (
            "desc, from, size",
            json!({"query_text": "", "max_results": 77, "from": 13,
                   "filter": {"match_all": {}}, "source_includes": ["id", "n"],
                   "sort": [{"_id": {"order": "desc"}}]}),
        ),
        (
            "highlight a field not returned",
            json!({"query_text": "gamma", "max_results": 50,
                   "source_includes": ["title"], "highlight": {"field": "body"}}),
        ),
        (
            "relevance order",
            json!({"query_text": "delta", "max_results": 300, "source_includes": ["id", "body"]}),
        ),
    ]
}

/// Move every `doc_store.bin` aside (kept as `.bak`) and serve its records
/// from the span cache: all of them (`every`) or every third one.
fn to_spans(c: &Corpus, every: bool) {
    for e in &c.manifest.segments {
        let dir = c.root.join(&c.ns.0).join(&e.segment_id.0);
        let bin = dir.join("doc_store.bin");
        let bak = dir.join("doc_store.bin.bak");
        if bin.exists() {
            std::fs::rename(&bin, &bak).unwrap();
        }
        let full = std::fs::read(&bak).unwrap();
        let reader = SegmentReader::open(dir.clone()).unwrap();
        let out = span_cache::spans_dir(&dir, "doc_store.bin");
        let _ = std::fs::remove_dir_all(&out);
        std::fs::create_dir_all(&out).unwrap();
        for d in (0..e.doc_count).filter(|d| every || d.is_multiple_of(3)) {
            let (o, l) = reader.doc_span(d).unwrap();
            let (s, end) = (o, o + l as u64);
            std::fs::write(
                out.join(span_cache::span_file_name(s, end)),
                &full[s as usize..end as usize],
            )
            .unwrap();
        }
    }
}

#[test]
fn pages_hold_every_hits_returned_fields_from_every_doc_store_source() {
    let c = corpus("sources");
    let mut whole: Vec<Value> = Vec::new();
    for (label, body) in bodies() {
        let q = query(body);
        let r = Searcher::new(c.root.clone())
            .search(&c.ns, &c.manifest, &q, None)
            .unwrap();
        assert!(!r.results.is_empty(), "{label}");
        // Page order: the same hits, ranked the same, as an ids-only page
        // (which reads no record) of the same request.
        let mut ids_only = q.clone();
        ids_only.source_includes = Some(Vec::new());
        ids_only.source_excludes = None;
        ids_only.highlight = None;
        let order = Searcher::new(c.root.clone())
            .search(&c.ns, &c.manifest, &ids_only, None)
            .unwrap();
        let rank = |r: &SearchResult| -> Vec<(String, u64)> {
            r.results
                .iter()
                .map(|h| (h.doc_id.0.clone(), h.score.to_bits()))
                .collect()
        };
        assert_eq!(rank(&r), rank(&order), "{label}: page order");
        let got: Vec<Value> = r
            .results
            .iter()
            .map(|h| serde_json::to_value(&h.fields).unwrap())
            .collect();
        if q.source_includes.as_ref().is_some_and(|f| f.is_empty()) {
            assert!(got.iter().all(|f| f == &json!([])), "{label}");
        } else {
            assert_eq!(got, oracle_fields(&c, &q, &r), "{label}");
        }
        if label.starts_with("highlight") {
            assert!(
                r.results.iter().all(|h| h.highlights.is_some()),
                "{label}: highlight lost"
            );
            assert!(r
                .results
                .iter()
                .all(|h| h.fields.iter().all(|f| f.name == "title")));
        }
        whole.push(page_of(&r));
    }

    // Every record from cached spans, no whole file.
    to_spans(&c, true);
    for ((label, body), want) in bodies().into_iter().zip(&whole) {
        let r = Searcher::new(c.root.clone())
            .search(&c.ns, &c.manifest, &query(body), None)
            .unwrap();
        assert_eq!(&page_of(&r), want, "spans: {label}");
    }

    // A third of the records cached; a hydrator fetches the rest as spans
    // mid-page (what a query pod does on a cold page).
    let calls = AtomicUsize::new(0);
    let root = c.root.clone();
    let ns = c.ns.0.clone();
    let hydrate = |segs: &[PageSegment<'_>]| {
        calls.fetch_add(1, Ordering::SeqCst);
        for seg in segs {
            let full = std::fs::read(seg.segment_dir.join("doc_store.bin.bak")).unwrap();
            let out = span_cache::spans_dir(seg.segment_dir, "doc_store.bin");
            for &d in &seg.doc_seqs {
                let (o, l) = seg.reader.doc_span(d).unwrap();
                let (s, e) = (o, o + l as u64);
                std::fs::write(
                    out.join(span_cache::span_file_name(s, e)),
                    &full[s as usize..e as usize],
                )
                .unwrap();
            }
        }
        let _ = (&root, &ns);
    };
    for ((label, body), want) in bodies().into_iter().zip(&whole) {
        to_spans(&c, false);
        let q = query(body);
        let (r, _) = Searcher::new(c.root.clone())
            .search_with_doc_store_hydrator(&c.ns, &c.manifest, &q, None, Some(&hydrate))
            .unwrap();
        assert_eq!(&page_of(&r), want, "hydrated: {label}");
    }
    assert!(calls.load(Ordering::SeqCst) > 0, "the hydrator never ran");
}
