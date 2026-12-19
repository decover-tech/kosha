use super::*;

fn page(segments: usize, rows: u32) -> (tempfile::TempDir, Vec<HitCandidate>, SearchQuery) {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(MemoryLedger::new(u64::MAX, Duration::from_secs(1)));
    let mut readers = Vec::new();
    for i in 0..segments {
        let path = dir.path().join(i.to_string());
        let mut writer = SegmentWriter::new(SegmentId(i.to_string()), path.clone());
        for seq in 0..rows {
            writer.add_document(
                DocumentId(format!("{i}-{seq}")),
                vec![
                    Field::keyword("label", format!("{i}-{seq}")),
                    Field::vector("contentEmbedding", vec![1., 0., 0., 0.]),
                    Field::text("body", "text ".repeat(800)),
                ],
            );
        }
        writer.finalize(Bm25Params::default()).unwrap();
        readers.push(Arc::new(TrackedSegment::new(
            SegmentReader::open(path).unwrap(),
            1,
            ledger.clone(),
            "t",
        )));
    }
    let mut hits = Vec::new();
    for seq in (0..rows).rev() {
        for (i, reader) in readers.iter().enumerate() {
            hits.push(HitCandidate {
                reader: reader.clone(),
                doc_seq: seq,
                doc_id: DocumentId(format!("{i}-{seq}")),
                score: 1.0 / (hits.len() + 1) as f64,
                distance: Some(seq as f64),
                sort_values: Vec::new(),
                rank_details: None,
            });
        }
    }
    let mut q = mk_knn_circle_query(hits.len(), None);
    q.source_includes = Some(vec!["label".to_string(), "body".to_string()]);
    (dir, hits, q)
}

fn run(
    hits: &[HitCandidate],
    q: &SearchQuery,
    hydrate: DocStoreHydrator<'_>,
    cache: Option<&MsearchRecords>,
) -> Result<Vec<ScoredDocument>, KoshaError> {
    Searcher::materialize_page(
        hits,
        &Manifest::default(),
        q,
        &ResolvedSynonyms::new(),
        hydrate,
        cache,
        &mut SearchPhaseStats::default(),
    )
}

#[test]
fn vector_page_preserves_rank_projection_hydration_and_errors() {
    let (_dir, mut hits, mut q) = page(8, 4);
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(4)
        .build()
        .unwrap();
    let cache = MsearchRecords::default();
    let expected = run(&hits, &q, None, None).unwrap();
    for hit in hits.iter().take(8) {
        let path = hit.reader.segment_dir();
        std::fs::rename(path.join("doc_store.bin"), path.join("saved")).unwrap();
    }
    let fetched = pool.install(|| {
        let calls = std::cell::Cell::new(0);
        let result = run(
            &hits,
            &q,
            Some(&|segments| {
                calls.set(calls.get() + 1);
                assert_eq!(segments.len(), 8);
                for seg in segments {
                    assert!(!seg.vectors);
                    assert_eq!(seg.doc_seqs, vec![3, 2, 1, 0]);
                    std::fs::rename(
                        seg.segment_dir.join("saved"),
                        seg.segment_dir.join("doc_store.bin"),
                    )
                    .unwrap();
                }
            }),
            Some(&cache),
        )
        .unwrap();
        assert_eq!(calls.get(), 1);
        result
    });
    assert_eq!(
        serde_json::to_value(fetched).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
    q.source_includes = Some(vec!["label".to_string()]);
    let projected = pool
        .install(|| {
            run(
                &hits,
                &q,
                Some(&|_| panic!("unexpected hydration")),
                Some(&cache),
            )
        })
        .unwrap();
    for (hit, doc) in hits.iter().zip(projected) {
        assert_eq!(doc.fields.len(), 1);
        assert_eq!(doc.fields[0].value, hit.doc_id.0);
    }
    hits[3].doc_seq = 999;
    hits[8].doc_seq = 1234;
    let err = pool.install(|| run(&hits, &q, None, None)).unwrap_err();
    assert!(err.to_string().contains("999"), "{err}");
}

#[test]
#[ignore = "local warm vector materialization benchmark"]
fn vector_page_profile() {
    let (_dir, hits, q) = page(39, 5);
    let pools = [1, 2, 4].map(|width| {
        rayon::ThreadPoolBuilder::new()
            .num_threads(width)
            .build()
            .unwrap()
    });
    let mut elapsed = [vec![], vec![], vec![]];
    for i in 0..32 {
        for arm in [i % 3, (i + 1) % 3, (i + 2) % 3] {
            let start = Instant::now();
            let docs = pools[arm]
                .install(|| run(&hits, &q, Some(&|_| panic!("warm")), None))
                .unwrap();
            if i >= 2 {
                elapsed[arm].push(start.elapsed().as_micros());
            }
            assert_eq!(docs.len(), hits.len());
        }
    }
    for (i, times) in elapsed.iter_mut().enumerate() {
        times.sort_unstable();
        eprintln!(
            "page_threads={} p50_us={} p95_us={}",
            pools[i].current_num_threads(),
            times[14],
            times[28]
        );
    }
}
