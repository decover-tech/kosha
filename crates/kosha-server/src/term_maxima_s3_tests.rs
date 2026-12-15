//! G5c: term-maxima sidecars on S3-backed query pods, against the
//! in-process fake S3 ([`FakeS3`]).
//!
//! Each test writes segments with `term_maxima.bin` into the bucket and
//! searches them from cold query nodes whose only source is that bucket:
//! one with `KOSHA_TERM_MAXIMA_PLAN` on (lazy hydration) and one without
//! (today's eager scoring-set hydration). Results must be identical; the
//! GETs the fake recorded show which segments' scoring files were fetched.

use super::*;
use crate::doc_store_fallback_tests::{cold_node, temp_dir, FakeS3};
use kosha_core::{Document, DocumentId, Field};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;

const NS: &str = "maxima-s3";
const SIDECAR: &str = kosha_segment::term_maxima::TERM_MAXIMA_FILE;

/// One segment's documents: `(id, text)`, all in matter `m0`.
type Group = Vec<(String, String)>;

/// A namespace of one segment per group, written with term-maxima
/// sidecars (head 64) into a fresh bucket. The manifest comes from the
/// indexer; each segment is then rewritten into the bucket with the same
/// documents in the same order, and its footer cached on the manifest.
fn bucket_of(groups: &[Group]) -> (FakeS3, kosha_core::Manifest) {
    let writer = AppState::new(temp_dir("maxima-writer"));
    let id = NamespaceId(NS.into());
    let fields = |text: &str| vec![Field::text("text", text), Field::keyword("matter", "m0")];
    for group in groups {
        let docs = group
            .iter()
            .map(|(doc, text)| Document {
                id: DocumentId(doc.clone()),
                fields: fields(text),
            })
            .collect();
        writer.indexer.index_documents(id.clone(), docs).unwrap();
        writer.indexer.flush_namespace(&id).unwrap();
    }
    let mut manifest = writer.indexer.manifest_cloned(&id).unwrap();
    assert_eq!(
        manifest.segments.len(),
        groups.len(),
        "one segment per flush"
    );
    let bucket = temp_dir("maxima-bucket");
    let mut footers = Vec::new();
    for (group, entry) in groups.iter().zip(&manifest.segments) {
        let mut w = kosha_segment::SegmentWriter::new(
            entry.segment_id.clone(),
            bucket.join(NS).join(&entry.segment_id.0),
        )
        .with_term_maxima(Some(64));
        for (doc, text) in group {
            w.add_document(DocumentId(doc.clone()), fields(text));
        }
        footers.push(w.finalize(kosha_core::Bm25Params::default()).unwrap());
    }
    for (entry, footer) in manifest.segments.iter_mut().zip(footers) {
        assert!(bucket
            .join(NS)
            .join(&entry.segment_id.0)
            .join(SIDECAR)
            .exists());
        entry.inverted_prefix_index = footer.inverted_prefix_index;
        manifest
            .segment_footers
            .insert(entry.segment_id.clone(), Arc::new(footer));
    }
    (FakeS3::start(bucket), manifest)
}

/// 1 strong segment (600 short documents repeating `alpha`, all with
/// `beta`) between 40 weak ones (200 long documents with one `alpha`,
/// half of them with `beta`): the strong segment fills any top 10.
fn clustered() -> Vec<Group> {
    let weak = |g: usize| -> Group {
        (0..200)
            .map(|i| {
                let beta = if i % 2 == 0 { " beta" } else { "" };
                (
                    format!("weak-{g:02}-{i:03}"),
                    // A term of one document (`unique(3, 7)` = "zdzaah"),
                    // in the sidecar's tail (head 64), so its `df` needs
                    // the segment opened.
                    format!("alpha{beta} {}{}", unique(g, i), " pad".repeat(30 + i % 7)),
                )
            })
            .collect()
    };
    let mut groups: Vec<Group> = (0..20).map(weak).collect();
    groups.push(
        (0..600)
            .map(|i| {
                (
                    format!("strong-{i:03}"),
                    format!("{}beta{}", "alpha ".repeat(5 + i % 3), " pad".repeat(i % 4)),
                )
            })
            .collect(),
    );
    groups.extend((20..40).map(weak));
    groups
}

/// A word naming document `i` of weak segment `g`: digits as letters.
fn unique(g: usize, i: usize) -> String {
    format!("z{g:01}z{i:03}")
        .chars()
        .map(|c| match c.to_digit(10) {
            Some(d) => char::from(b'a' + d as u8),
            None => c,
        })
        .collect()
}

/// A cold query node on `s3`, with the plan on (`lazy`) or off.
fn node(s3: &FakeS3, manifest: &kosha_core::Manifest, lazy: bool) -> AppState {
    let mut state = cold_node(s3, NS, manifest.clone());
    if lazy {
        let searcher = std::mem::replace(
            &mut state.searcher,
            kosha_query::Searcher::new(temp_dir("maxima-unused")),
        );
        state.searcher = searcher.with_term_maxima_plan(true);
    }
    state
}

/// Status and body of a search; `extra` is merged into the request.
fn search(state: &AppState, text: &str, extra: serde_json::Value) -> (u16, serde_json::Value) {
    let mut body = serde_json::json!({
        "namespace": NS,
        "query_text": text,
        "max_results": 10,
        "no_cache": true,
    });
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    let response = handle_search_post(body.to_string().as_bytes(), state);
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status: u16 = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap();
    (status, serde_json::from_str(body).unwrap_or_default())
}

/// What must agree between the two nodes: the page (ids and scores, in
/// order) and the total with its relation.
fn answer(body: &serde_json::Value) -> serde_json::Value {
    let page: Vec<serde_json::Value> = body["results"]
        .as_array()
        .unwrap_or(&Vec::new())
        .iter()
        .map(|hit| serde_json::json!([hit["doc_id"], hit["score"]]))
        .collect();
    serde_json::json!({
        "page": page,
        "total_hits": body["total_hits"],
        "relation": body["total_hits_relation"],
    })
}

/// GETs since `from`, per segment id: the files (keys after the segment
/// directory) fetched, ranged or whole.
fn gets_by_segment(s3: &FakeS3, from: usize) -> BTreeMap<String, Vec<String>> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for key in s3.gets.lock().unwrap()[from..].iter() {
        let mut parts = key.splitn(3, '/');
        if let (Some(NS), Some(seg), Some(file)) = (parts.next(), parts.next(), parts.next()) {
            out.entry(seg.to_string())
                .or_default()
                .push(file.to_string());
        }
    }
    out
}

/// Segments with a GET of anything but `footer.json` and the sidecar.
fn scoring_fetched(gets: &BTreeMap<String, Vec<String>>) -> BTreeSet<String> {
    gets.iter()
        .filter(|(_, files)| files.iter().any(|f| f != "footer.json" && f != SIDECAR))
        .map(|(seg, _)| seg.clone())
        .collect()
}

fn sidecar_gets(gets: &BTreeMap<String, Vec<String>>) -> usize {
    gets.values().flatten().filter(|f| *f == SIDECAR).count()
}

fn get_count(s3: &FakeS3) -> usize {
    s3.gets.lock().unwrap().len()
}

fn skipped_unhydrated(state: &AppState) -> f64 {
    let text = state.metrics.render(&metrics::Scrape::default());
    let samples = metrics::tests::parse_exposition(&text).unwrap();
    metrics::tests::value(
        &samples,
        "kosha_search_segments_skipped_unhydrated_total",
        &[],
    )
    .unwrap_or(0.0)
}

/// 1 strong / 40 weak: a single-term search and a capped OR search fetch
/// the scoring files of the strong segment only (plus every segment's
/// sidecar, once); the same searches on a plan-off node fetch all 41. The
/// answers are identical. A repeat fetches nothing.
#[test]
fn only_the_strong_segment_is_hydrated() {
    let (s3, manifest) = bucket_of(&clustered());
    let strong = manifest.segments[20].segment_id.0.clone();
    let capped_or = serde_json::json!({
        "operator": "or", "exact_total_hits": false, "total_hits_cap": 20
    });
    for (text, extra) in [
        ("alpha", serde_json::json!({})),
        ("alpha beta", capped_or.clone()),
    ] {
        let eager = node(&s3, &manifest, false);
        let from = get_count(&s3);
        let (status, want) = search(&eager, text, extra.clone());
        assert_eq!(status, 200, "{want}");
        let eager_gets = gets_by_segment(&s3, from);
        assert_eq!(scoring_fetched(&eager_gets).len(), 41, "{text}: eager");
        assert_eq!(
            sidecar_gets(&eager_gets),
            0,
            "{text}: plan off fetches no sidecar"
        );

        let lazy = node(&s3, &manifest, true);
        let from = get_count(&s3);
        let (status, got) = search(&lazy, text, extra.clone());
        assert_eq!(status, 200, "{got}");
        assert_eq!(answer(&got), answer(&want), "{text}");
        let lazy_gets = gets_by_segment(&s3, from);
        assert_eq!(
            scoring_fetched(&lazy_gets),
            BTreeSet::from([strong.clone()]),
            "{text}: only the strong segment's scoring files"
        );
        assert_eq!(sidecar_gets(&lazy_gets), 41, "{text}: one sidecar GET each");
        eprintln!(
            "G5c GETs '{text}': eager {} (41 segments), lazy {} (1 segment + 41 sidecars)",
            eager_gets.values().map(Vec::len).sum::<usize>(),
            lazy_gets.values().map(Vec::len).sum::<usize>(),
        );
        assert_eq!(skipped_unhydrated(&lazy), 40.0, "{text}");

        // Warm repeat: sidecars parsed and cached, strong segment local,
        // weak ones skipped again: no GET at all.
        let from = get_count(&s3);
        let (status, again) = search(&lazy, text, extra);
        assert_eq!(status, 200);
        assert_eq!(answer(&again), answer(&want), "{text}: repeat");
        assert_eq!(get_count(&s3), from, "{text}: repeat fetched nothing");
    }
}

/// Shapes the floor cannot skip unopened are hydrated as today: an exact
/// count under a filter (deferral is off), and an AND of two terms over
/// segments holding one of them (bloom-pruned before hydration, and never
/// counted by `df`: the G5b review's `and_query_counts_only_full_matches`).
#[test]
fn unskippable_shapes_match_today() {
    let (s3, manifest) = bucket_of(&clustered());
    let filtered = serde_json::json!({
        "filter": {"term": {"matter": "m0"}}, "exact_total_hits": true
    });
    let eager = node(&s3, &manifest, false);
    let lazy = node(&s3, &manifest, true);
    let (_, want) = search(&eager, "alpha", filtered.clone());
    let from = get_count(&s3);
    let (status, got) = search(&lazy, "alpha", filtered);
    assert_eq!(status, 200, "{got}");
    assert_eq!(answer(&got), answer(&want));
    let gets = gets_by_segment(&s3, from);
    assert_eq!(
        scoring_fetched(&gets).len(),
        41,
        "deferral off: every segment"
    );
    assert_eq!(
        sidecar_gets(&gets),
        0,
        "no sidecar fetched when nothing is deferred"
    );

    // Capped (the server default) under a filter: not deferred either (a
    // filtered query skips only once its 10,000 count budget is spent):
    // hydrated as today, no sidecar fetched.
    let capped_filtered = serde_json::json!({"filter": {"term": {"matter": "m0"}}});
    let (_, want) = search(&eager, "alpha", capped_filtered.clone());
    let lazy = node(&s3, &manifest, true);
    let from = get_count(&s3);
    let (status, got) = search(&lazy, "alpha", capped_filtered);
    assert_eq!(status, 200, "{got}");
    assert_eq!(answer(&got), answer(&want));
    let gets = gets_by_segment(&s3, from);
    assert_eq!(scoring_fetched(&gets).len(), 41);
    assert_eq!(sidecar_gets(&gets), 0);
    assert_eq!(skipped_unhydrated(&lazy), 0.0);

    // A term in one weak segment's sidecar tail: the `df` pass must open
    // (so fetch) that segment before scoring; without that fetch the
    // search would fall back to per-segment statistics and score
    // differently.
    for (text, extra) in [
        ("zdzaah", serde_json::json!({"exact_total_hits": true})),
        ("alpha zdzaah", serde_json::json!({"operator": "or"})),
    ] {
        let eager = node(&s3, &manifest, false);
        let (_, want) = search(&eager, text, extra.clone());
        let lazy = node(&s3, &manifest, true);
        let from = get_count(&s3);
        let (status, got) = search(&lazy, text, extra.clone());
        assert_eq!(status, 200, "{got}");
        assert!(
            scoring_fetched(&gets_by_segment(&s3, from))
                .contains(&manifest.segments[3].segment_id.0),
            "{text}: the segment holding the term is fetched"
        );
        assert_eq!(answer(&got), answer(&want), "{text} {extra}");
        assert!(!want["results"].as_array().unwrap().is_empty(), "{text}");
    }

    // 5 segments with `alpha` only, 1 with both terms.
    let mut groups: Vec<Group> = (0..5)
        .map(|g| {
            (0..200)
                .map(|i| {
                    (
                        format!("alpha-only-{g}-{i:03}"),
                        format!("alpha{}", " pad".repeat(20 + i % 7)),
                    )
                })
                .collect()
        })
        .collect();
    groups.push(
        (0..600)
            .map(|i| {
                (
                    format!("both-{i:03}"),
                    format!("{}beta{}", "alpha ".repeat(5 + i % 3), " pad".repeat(i % 4)),
                )
            })
            .collect(),
    );
    let (s3, manifest) = bucket_of(&groups);
    let both = manifest.segments[5].segment_id.0.clone();
    let or = serde_json::json!({
        "operator": "or", "exact_total_hits": false, "total_hits_cap": 100_000
    });
    // (text, extra, the alpha-only segments skip unhydrated)
    for (text, extra, skips) in [
        // AND of two terms: an alpha-only segment has no hit, which only
        // opening it shows (G5b review: its `df` is not its count).
        (
            "alpha beta",
            serde_json::json!({"exact_total_hits": true}),
            false,
        ),
        // Capped (the default), budget never spent: no skip either.
        ("alpha beta", serde_json::json!({}), false),
        ("alpha beta", or, true),
        ("alpha", serde_json::json!({}), true),
    ] {
        let eager = node(&s3, &manifest, false);
        let from = get_count(&s3);
        let (_, want) = search(&eager, text, extra.clone());
        let eager_fetched = scoring_fetched(&gets_by_segment(&s3, from));
        let lazy = node(&s3, &manifest, true);
        let from = get_count(&s3);
        let (status, got) = search(&lazy, text, extra.clone());
        assert_eq!(status, 200, "{got}");
        assert_eq!(answer(&got), answer(&want), "{text} {extra}");
        if text == "alpha beta" && !skips {
            assert_eq!(got["total_hits"], 600, "only full matches count");
        }
        let fetched = scoring_fetched(&gets_by_segment(&s3, from));
        if skips {
            assert_eq!(fetched, BTreeSet::from([both.clone()]), "{text} {extra}");
        } else {
            assert_eq!(fetched, eager_fetched, "{text} {extra}: as today");
        }
    }
}

/// A segment whose sidecar is missing from S3, or corrupt, is hydrated
/// and opened as today; the 404 is remembered, so a repeat does not ask
/// again.
#[test]
fn missing_or_corrupt_sidecar_falls_back_to_hydration() {
    let (s3, manifest) = bucket_of(&clustered());
    let strong = manifest.segments[20].segment_id.0.clone();
    let missing = manifest.segments[3].segment_id.0.clone();
    let corrupt = manifest.segments[4].segment_id.0.clone();
    fs::remove_file(s3.root.join(NS).join(&missing).join(SIDECAR)).unwrap();
    let path = s3.root.join(NS).join(&corrupt).join(SIDECAR);
    let mut bytes = fs::read(&path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    fs::write(&path, bytes).unwrap();

    let eager = node(&s3, &manifest, false);
    let (_, want) = search(&eager, "alpha", serde_json::json!({}));
    let lazy = node(&s3, &manifest, true);
    let from = get_count(&s3);
    let (status, got) = search(&lazy, "alpha", serde_json::json!({}));
    assert_eq!(status, 200, "{got}");
    assert_eq!(answer(&got), answer(&want));
    let gets = gets_by_segment(&s3, from);
    assert_eq!(
        scoring_fetched(&gets),
        BTreeSet::from([strong, missing.clone(), corrupt.clone()]),
        "the two segments without a usable sidecar are hydrated eagerly"
    );
    assert_eq!(skipped_unhydrated(&lazy), 38.0);

    let from = get_count(&s3);
    let (status, again) = search(&lazy, "alpha", serde_json::json!({}));
    assert_eq!(status, 200);
    assert_eq!(answer(&again), answer(&want));
    assert_eq!(get_count(&s3), from, "the 404 is not asked again");
}

/// The request's hydration ceiling (`KOSHA_HYDRATE_REQUEST_MAX_BYTES`)
/// covers the lazily fetched segment: just above what the sidecars take,
/// the search sheds (429) while fetching the strong segment, never a
/// 500/503. With room for the lazy fetch (upper bound: the whole objects
/// it read) it answers, while the eager node, which needs every segment,
/// sheds under the same ceiling.
#[test]
fn hydration_ceiling_covers_lazy_fetches() {
    let (s3, manifest) = bucket_of(&clustered());
    let object_bytes = |gets: &BTreeMap<String, Vec<String>>, only: Option<&str>| -> u64 {
        gets.iter()
            .flat_map(|(seg, files)| files.iter().map(move |f| (seg, f)))
            .filter(|(_, f)| only.is_none_or(|o| *f == o))
            .map(|(seg, f)| {
                fs::metadata(s3.root.join(NS).join(seg).join(f))
                    .map(|m| m.len())
                    .unwrap_or(0)
            })
            .sum()
    };
    let probe = node(&s3, &manifest, true);
    let from = get_count(&s3);
    let (status, want) = search(&probe, "alpha", serde_json::json!({}));
    assert_eq!(status, 200);
    let gets = gets_by_segment(&s3, from);
    let sidecars = object_bytes(&gets, Some(SIDECAR));
    let lazy_upper = object_bytes(&gets, None);
    eprintln!("G5c bytes: sidecars {sidecars}, lazy (whole objects) {lazy_upper}");

    let mut tight = node(&s3, &manifest, true);
    tight.hydrate_request_max_bytes = sidecars + 1;
    let (status, body) = search(&tight, "alpha", serde_json::json!({}));
    assert_eq!(status, 429, "{body}");

    let mut room = node(&s3, &manifest, true);
    room.hydrate_request_max_bytes = lazy_upper;
    let (status, got) = search(&room, "alpha", serde_json::json!({}));
    assert_eq!(status, 200, "{got}");
    assert_eq!(answer(&got), answer(&want));

    let mut eager = node(&s3, &manifest, false);
    eager.hydrate_request_max_bytes = lazy_upper;
    let (status, body) = search(&eager, "alpha", serde_json::json!({}));
    assert_eq!(status, 429, "eager needs all 41 segments: {body}");
}

/// A lazy fetch the `df` pass needs fails (the segment holding a tail term
/// cannot be read from S3): the search answers the eager pass's 503, never
/// a 200 scored with per-segment statistics.
#[test]
fn failed_df_pass_fetch_is_a_503_not_other_scores() {
    let (s3, manifest) = bucket_of(&clustered());
    let seg = manifest.segments[3].segment_id.0.clone();
    s3.fail(
        "GET",
        &format!("{seg}/inverted"),
        crate::doc_store_fallback_tests::Fault::Status("404 Not Found", "NoSuchKey"),
        1_000,
    );
    let lazy = node(&s3, &manifest, true);
    let (status, body) = search(
        &lazy,
        &unique(3, 7),
        serde_json::json!({"exact_total_hits": true}),
    );
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["details"]["reason"], "hydration_failed", "{body}");
}

/// Warm latency, lazy vs eager node (`cargo test -- --ignored warm_latency
/// --nocapture`): the per-search cost of the plan once everything it
/// fetches is local.
#[test]
#[ignore]
fn warm_latency_lazy_vs_eager() {
    let (s3, manifest) = bucket_of(&clustered());
    for (name, lazy) in [
        ("eager", false),
        ("lazy", true),
        ("eager", false),
        ("lazy", true),
    ] {
        let state = node(&s3, &manifest, lazy);
        let (status, _) = search(&state, "alpha", serde_json::json!({}));
        assert_eq!(status, 200);
        let runs = 300;
        let started = Instant::now();
        for _ in 0..runs {
            let (status, _) = search(&state, "alpha", serde_json::json!({}));
            assert_eq!(status, 200);
        }
        eprintln!(
            "G5c warm {name}: {:.0} us/search over {runs}",
            started.elapsed().as_secs_f64() * 1e6 / runs as f64
        );
    }
}
