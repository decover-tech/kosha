//! Posting shard count sized by segment (`KOSHA_POSTING_SHARD_LAYOUT`).
use super::*;

fn scratch(name: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "kosha-postshard-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    dir
}

/// 3,000 docs over a 400-word vocabulary (~190 KB of postings), plus a
/// phrase so positions are exercised.
fn build(dir: &Path, raw: bool, layout: impl FnOnce(SegmentWriter) -> SegmentWriter) -> Footer {
    let mut w = layout(
        SegmentWriter::new(SegmentId("s".into()), dir.to_path_buf()).with_raw_posting_blobs(raw),
    );
    for i in 0..3000u32 {
        let words: Vec<String> = (0..12)
            .map(|j| format!("w{}", (i * 7 + j * 13) % 400))
            .collect();
        let text = format!("alpha beta {} gamma", words.join(" "));
        w.add_document(DocumentId(format!("d{i}")), vec![Field::text("t", text)]);
    }
    w.finalize(Bm25Params::default()).unwrap()
}

fn fixed(w: SegmentWriter) -> SegmentWriter {
    w.with_sized_posting_shards(false)
}

fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter(|e| e.path().is_file())
        .map(|e| {
            (
                e.file_name().to_string_lossy().into_owned(),
                fs::read(e.path()).unwrap(),
            )
        })
        .collect()
}

fn shard_names(dir: &Path) -> Vec<String> {
    files(dir)
        .into_keys()
        .filter(|n| n.starts_with("postings-"))
        .collect()
}

/// Every term's postings, read three ways: one term at a time, as a
/// batch grouped by shard, and through the scoring path.
fn all_postings(dir: &Path) -> Vec<(String, Vec<Posting>, usize)> {
    let reader = SegmentReader::open_with_options(dir.to_path_buf(), false).unwrap();
    let terms: Vec<String> = reader.all_terms().into_iter().map(String::from).collect();
    let batch: HashMap<&str, Vec<Posting>> = reader
        .postings_for_terms(&terms)
        .into_iter()
        .map(|(t, p)| (t, p.to_vec()))
        .collect();
    let scoring: HashMap<&str, usize> = reader
        .scoring_postings_for_terms(&terms)
        .into_iter()
        .map(|(t, p)| (t, p.doc_count()))
        .collect();
    assert!(!reader.take_blob_read_failure());
    let out = terms
        .iter()
        .map(|t| {
            let one = reader.postings(t).unwrap().to_vec();
            assert_eq!(batch[t.as_str()], one, "{t}: batch read");
            (t.clone(), one, scoring[t.as_str()])
        })
        .collect();
    assert!(!reader.take_blob_read_failure());
    out
}

fn header_shards(dir: &Path) -> usize {
    posting_blob_shard_count(dir).expect("split TOC")
}

#[test]
fn shard_count_is_a_bounded_monotone_power_of_two() {
    let t = POSTING_SHARD_TARGET_BYTES;
    assert_eq!(posting_blob_shards_for(0), 1);
    assert_eq!(posting_blob_shards_for(1), 1);
    assert_eq!(posting_blob_shards_for(t), 1);
    assert_eq!(posting_blob_shards_for(t + 1), 2);
    assert_eq!(posting_blob_shards_for(256 * t), 256);
    assert_eq!(posting_blob_shards_for(u64::MAX), 256);
    let mut prev = 1;
    let mut bytes = 0u64;
    while bytes < 600 * t {
        let n = posting_blob_shards_for(bytes);
        assert!(
            n.is_power_of_two() && (1..=256).contains(&n),
            "{bytes}: {n}"
        );
        assert_eq!(256 % n, 0);
        assert!(n >= prev, "monotone at {bytes}");
        if n < 256 {
            // At most the target on average...
            assert!(bytes <= n as u64 * t, "{bytes}: {n}");
        }
        if n > 1 {
            // ...and, with more than one shard, over half of it.
            assert!(bytes * 2 > n as u64 * t, "{bytes}: {n}");
        }
        prev = n;
        bytes = bytes * 5 / 4 + 4099;
    }
}

#[test]
fn translated_names_are_the_files_a_sized_segment_holds_each_term_in() {
    let names: Vec<String> = all_posting_blob_files();
    for shards in [1, 2, 4, 16, 128] {
        let mapped = segment_posting_blob_files(&names, shards);
        assert_eq!(mapped.len(), shards, "256 names cover all {shards} files");
        // Idempotent: a segment's own names map to themselves.
        assert_eq!(segment_posting_blob_files(&mapped, shards), mapped);
    }
    assert!(matches!(
        segment_posting_blob_files(&names, 256),
        std::borrow::Cow::Borrowed(_)
    ));
    assert_eq!(
        segment_posting_blob_files(&["postings-ff.bin".into(), "postings-07.bin".into()], 4)
            .into_owned(),
        vec!["postings-03.bin".to_string()]
    );
}

#[test]
fn sized_and_fixed_layouts_read_identically() {
    for raw in [true, false] {
        let fixed_dir = scratch("fixed");
        let sized_dir = scratch("sized");
        let f = build(&fixed_dir, raw, fixed);
        let s = build(&sized_dir, raw, |w| w.with_sized_posting_shards(true));
        // ~190 KB of postings: one shard instead of 256.
        assert_eq!(f.posting_blob_shards, None);
        assert_eq!(header_shards(&fixed_dir), 256);
        assert!(
            shard_names(&fixed_dir).len() > 200,
            "vocabulary spans most of 256"
        );
        assert_eq!(s.posting_blob_shards, Some(1));
        assert_eq!(header_shards(&sized_dir), 1);
        assert_eq!(shard_names(&sized_dir), vec!["postings-00.bin".to_string()]);
        // Readers before this layout require exactly 256 in the header and
        // reject the segment ("unsupported shard count"): the reason the
        // writer is opt-in until every reader is upgraded.
        assert_ne!(header_shards(&sized_dir), POSTING_BLOB_SHARDS);
        // The footer field round-trips, and is omitted for 256.
        assert_eq!(
            SegmentReader::read_footer(&sized_dir)
                .unwrap()
                .posting_blob_shards,
            Some(1)
        );
        let json: serde_json::Value =
            serde_json::from_slice(&fs::read(fixed_dir.join("footer.json")).unwrap()).unwrap();
        assert!(json.get("posting_blob_shards").is_none());

        let a = all_postings(&fixed_dir);
        assert!(a.len() > 400);
        assert_eq!(a, all_postings(&sized_dir), "raw={raw}");
        let _ = fs::remove_dir_all(&fixed_dir);
        let _ = fs::remove_dir_all(&sized_dir);
    }
}

#[test]
fn every_shard_count_round_trips_and_names_its_terms_files() {
    let fixed_dir = scratch("fixed");
    build(&fixed_dir, true, fixed);
    let expected = all_postings(&fixed_dir);
    let total: u64 = files(&fixed_dir)
        .iter()
        .filter(|(n, _)| n.starts_with("postings-"))
        .map(|(_, b)| b.len() as u64)
        .sum();
    for want in [2usize, 4, 16, 64, 128] {
        for raw in [true, false] {
            let dir = scratch("n");
            let target = total.div_ceil(want as u64);
            let footer = build(&dir, raw, |w| w.with_posting_shard_target_bytes(target));
            assert_eq!(footer.posting_blob_shards, Some(want as u32));
            assert_eq!(header_shards(&dir), want);
            assert!(shard_names(&dir).len() <= want);
            assert_eq!(all_postings(&dir), expected, "{want} shards raw={raw}");
            // Hydration's names for a term (its 256-space file, translated)
            // are where the TOC keeps it.
            let terms: Vec<String> = expected.iter().map(|(t, ..)| t.clone()).collect();
            for span in posting_term_spans(&dir, &terms).unwrap() {
                let hashed = [posting_blob_file_for_term(&span.term)];
                let named = segment_posting_blob_files(&hashed, want);
                assert_eq!(named[0], span.file, "{}", span.term);
            }
            assert!(posting_blob_inventory(&dir)
                .unwrap()
                .iter()
                .all(|f| shard_names(&dir).contains(f)));
            let _ = fs::remove_dir_all(&dir);
        }
    }
    let _ = fs::remove_dir_all(&fixed_dir);
}

/// A segment big enough for 256 shards (here: a tiny target) is written
/// exactly as the fixed layout writes it, so large compaction outputs do
/// not change at all.
#[test]
fn a_sized_segment_at_256_shards_is_the_fixed_layout_byte_for_byte() {
    for raw in [true, false] {
        let fixed_dir = scratch("fixed");
        let sized_dir = scratch("sized");
        build(&fixed_dir, raw, fixed);
        let footer = build(&sized_dir, raw, |w| w.with_posting_shard_target_bytes(1));
        assert_eq!(footer.posting_blob_shards, None);
        let (mut a, mut b) = (files(&fixed_dir), files(&sized_dir));
        // `created_at` differs between two builds.
        let fa: Footer = serde_json::from_slice(&a.remove("footer.json").unwrap()).unwrap();
        let mut fb: Footer = serde_json::from_slice(&b.remove("footer.json").unwrap()).unwrap();
        fb.created_at = fa.created_at.clone();
        assert_eq!(
            serde_json::to_value(&fa).unwrap(),
            serde_json::to_value(&fb).unwrap()
        );
        assert_eq!(a, b, "raw={raw}");
        let _ = fs::remove_dir_all(&fixed_dir);
        let _ = fs::remove_dir_all(&sized_dir);
    }
}

/// The reader accepts only counts a writer produces, and only blob ids
/// below the header's count.
#[test]
fn reader_rejects_shard_counts_and_blob_ids_no_writer_produces() {
    let dir = scratch("toc");
    build(&dir, true, |w| w.with_posting_shard_target_bytes(1 << 14));
    let shards = header_shards(&dir);
    assert!(shards > 1 && shards < 256);
    let toc = read_inverted_payload(fs::read(dir.join("inverted.idx")).unwrap()).unwrap();
    let with_count = |n: u32| {
        let mut t = toc.clone();
        t[12..16].copy_from_slice(&n.to_le_bytes());
        SplitInvertedIndex::from_bytes(t, dir.clone(), None)
    };
    assert!(with_count(shards as u32).is_ok());
    for bad in [0, 3, 512] {
        assert!(with_count(bad).is_err(), "{bad}");
    }
    // Halving the count leaves entries whose blob id is past it.
    assert!(with_count(shards as u32 / 2).is_err());
    let _ = fs::remove_dir_all(&dir);
}

/// A raw whole shard is opened and read by term span, not copied whole,
/// so a one-shard segment costs a query its terms' bytes only.
#[test]
fn raw_whole_shard_terms_are_positioned_reads() {
    let dir = scratch("pread");
    build(&dir, true, |w| w.with_sized_posting_shards(true));
    let terms = vec!["w7".to_string()];
    let span = &posting_term_spans(&dir, &terms).unwrap()[0];
    let reader = SegmentReader::open_with_options(dir.clone(), false).unwrap();
    let expected = reader.postings("w7").unwrap().to_vec();
    // A corrupt span past the file end is a read failure, not a panic or
    // a huge allocation.
    let split = match reader.inverted.get() {
        Some(InvertedAccess::Split(split)) => split,
        _ => panic!("split"),
    };
    let blob = split.open_posting_blob(0).unwrap();
    assert!(matches!(blob, BlobSource::File { .. }));
    assert!(blob
        .term_bytes(span.start as usize, span.len as usize)
        .is_some());
    assert!(blob.term_bytes(usize::MAX / 2, 1 << 30).is_none());
    drop(reader);
    let reader = SegmentReader::open_with_options(dir.clone(), false).unwrap();
    assert_eq!(reader.postings("w7").unwrap().to_vec(), expected);
    let _ = fs::remove_dir_all(&dir);
}
