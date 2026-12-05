//! binary16 vector postings (`KOSHA_VECTOR_QUANTIZATION=f16`): `vector.idx`
//! holds each unit vector in half precision, `doc_vectors.bin` stays the
//! segment's only full-precision copy, and nothing rescores.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use kosha_core::{Bm25Params, DocumentId, Field, SegmentId, VectorQuantization};
use kosha_segment::{
    doc_vectors_kept_whole, SegmentReader, SegmentWriter, VectorQuantizationConfig,
    VectorStoreMode, F16_VECTOR_INDEX_VERSION, RADIUS_AWARE_VECTOR_INDEX_VERSION,
};

const DIM: usize = 64;

fn temp_dir(name: &str) -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "kosha-vector-f16-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Deterministic pseudo-random vector in `[-1, 1)^dim`.
fn vector(seed: u64, dim: usize) -> Vec<f32> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03;
    (0..dim)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 40) as f32 / (1u64 << 23) as f32 - 1.0
        })
        .collect()
}

fn docs(n: usize) -> Vec<(String, Vec<Field>)> {
    (0..n)
        .map(|i| {
            (
                format!("doc-{i:05}"),
                vec![
                    Field::text("body", format!("document {i}")),
                    Field::vector("emb", vector(i as u64, DIM)),
                    Field::vector("title_emb", vector(1_000_000 + i as u64, 8)),
                ],
            )
        })
        .collect()
}

fn write(
    dir: &Path,
    mode: VectorStoreMode,
    quantization: VectorQuantizationConfig,
    docs: Vec<(String, Vec<Field>)>,
) -> kosha_core::Footer {
    let mut w = SegmentWriter::new(SegmentId("half".into()), dir.to_path_buf())
        .with_vector_store_mode(mode)
        .with_vector_quantization(quantization);
    for (id, fields) in docs {
        w.add_document(DocumentId(id), fields);
    }
    w.finalize(Bm25Params::default()).unwrap()
}

fn f16_emb() -> VectorQuantizationConfig {
    VectorQuantizationConfig::default().with_field("emb", VectorQuantization::F16)
}

fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.is_file())
        .map(|p| {
            (
                p.file_name().unwrap().to_string_lossy().into_owned(),
                std::fs::read(&p).unwrap(),
            )
        })
        .collect()
}

fn header_version(idx: &[u8]) -> u32 {
    u32::from_le_bytes(idx[4..8].try_into().unwrap())
}

fn quantization(footer: &kosha_core::Footer, name: &str) -> VectorQuantization {
    footer
        .vector_fields
        .iter()
        .flatten()
        .find(|m| m.name == name)
        .unwrap()
        .quantization
}

fn cosine(a: &[f32], b: &[f32]) -> f64 {
    let dot: f64 = a.iter().zip(b).map(|(x, y)| *x as f64 * *y as f64).sum();
    let na: f64 = a.iter().map(|x| (*x as f64).powi(2)).sum::<f64>().sqrt();
    let nb: f64 = b.iter().map(|x| (*x as f64).powi(2)).sum::<f64>().sqrt();
    dot / (na * nb)
}

fn brute_force(n: usize, query: &[f32], k: usize) -> Vec<(u32, f64)> {
    let mut scored: Vec<(u32, f64)> = (0..n)
        .map(|i| (i as u32, cosine(query, &vector(i as u64, DIM))))
        .collect();
    scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());
    scored.truncate(k);
    scored
}

/// Exhaustive probe: every posting is read.
fn knn(reader: &SegmentReader, query: &[f32], k: usize) -> Vec<(u32, f64)> {
    reader
        .knn_search_filtered("emb", query, k, 10_000, None)
        .expect("column has a lazy index")
        .unwrap()
}

fn ids(hits: &[(u32, f64)]) -> Vec<u32> {
    hits.iter().map(|(id, _)| *id).collect()
}

/// Rounding a unit vector's components to binary16 moves each by at most
/// 2^-11 of itself, so the cosine against a unit query moves by at most
/// 2^-11 (Cauchy-Schwarz). The engine's f32 dot adds its own last-bit
/// error on top; 1e-6 covers it at this dimension.
const F16_SCORE_BOUND: f64 = 1.0 / 2048.0 + 1e-6;

#[test]
fn f16_column_is_half_the_f32_index_and_tagged_in_the_footer() {
    let n = 600;
    let f32_dir = temp_dir("f32");
    let f16_dir = temp_dir("f16");
    let f32_footer = write(
        &f32_dir,
        VectorStoreMode::Sidecar,
        VectorQuantizationConfig::default(),
        docs(n),
    );
    let f16_footer = write(&f16_dir, VectorStoreMode::Sidecar, f16_emb(), docs(n));
    assert_eq!(quantization(&f32_footer, "emb"), VectorQuantization::F32);
    assert_eq!(quantization(&f16_footer, "emb"), VectorQuantization::F16);
    assert_eq!(
        quantization(&f16_footer, "title_emb"),
        VectorQuantization::F32
    );
    let footer_json = std::fs::read_to_string(f16_dir.join("footer.json")).unwrap();
    assert!(
        footer_json.contains("\"quantization\": \"f16\""),
        "{footer_json}"
    );

    let (f32_files, f16_files) = (files(&f32_dir), files(&f16_dir));
    assert_eq!(
        header_version(&f32_files["vector.idx"]),
        RADIUS_AWARE_VECTOR_INDEX_VERSION
    );
    assert_eq!(
        header_version(&f16_files["vector.idx"]),
        F16_VECTOR_INDEX_VERSION
    );
    // Entry bytes: [id][f32 x 64] = 260 vs [id][f16 x 64] = 132.
    let entry = |idx: &[u8]| (idx.len() - 16) / n;
    assert_eq!(entry(&f32_files["vector.idx"]), 4 + 4 * DIM);
    assert_eq!(entry(&f16_files["vector.idx"]), 4 + 2 * DIM);
    // The exact copy, the other column and the documents are untouched.
    for name in [
        "vector.1.idx",
        "vector.1.offsets",
        "doc_vectors.bin",
        "doc_store.bin",
    ] {
        assert_eq!(f32_files[name], f16_files[name], "{name}");
    }
    // Same postings and centroids (clustering runs on the f32 vectors);
    // only the version and the idx offsets differ.
    assert_eq!(
        f32_files["vector.offsets"].len(),
        f16_files["vector.offsets"].len()
    );
    // f16 never rescores, so a query node never holds the sidecar whole
    // for it (it is as large as the f32 index).
    let f16_only = write(
        &temp_dir("f16-only"),
        VectorStoreMode::Sidecar,
        VectorQuantizationConfig::all(VectorQuantization::F16),
        docs(50),
    );
    assert!(f16_only.doc_vectors);
    assert!(!doc_vectors_kept_whole(&f16_only));
}

#[test]
fn f16_scores_are_within_the_half_precision_bound_and_rank_like_f32() {
    let n = 2000;
    let f32_dir = temp_dir("rank-f32");
    let f16_dir = temp_dir("rank-f16");
    write(
        &f32_dir,
        VectorStoreMode::Sidecar,
        VectorQuantizationConfig::default(),
        docs(n),
    );
    write(&f16_dir, VectorStoreMode::Sidecar, f16_emb(), docs(n));
    let f32_reader = SegmentReader::open(f32_dir).unwrap();
    let f16_reader = SegmentReader::open(f16_dir).unwrap();
    let mut worst = 0.0f64;
    let mut hits = 0usize;
    let queries = 40;
    for q in 0..queries {
        // Off-corpus queries, with magnitudes far from 1.
        let query: Vec<f32> = vector(77_000 + q, DIM)
            .into_iter()
            .map(|x| x * (1 + q % 5) as f32 * 3.0)
            .collect();
        let truth = brute_force(n, &query, 10);
        let got = knn(&f16_reader, &query, 10);
        let base = knn(&f32_reader, &query, 10);
        for (id, score) in &got {
            let exact = cosine(&query, &vector(*id as u64, DIM));
            worst = worst.max((score - exact).abs());
        }
        hits += ids(&got)
            .iter()
            .filter(|id| ids(&truth).contains(id))
            .count();
        // The f32 column of the same postings is the reference: a rank
        // may only differ where the two exact scores are within the bound.
        for (a, b) in got.iter().zip(&base) {
            if a.0 != b.0 {
                let (ea, eb) = (
                    cosine(&query, &vector(a.0 as u64, DIM)),
                    cosine(&query, &vector(b.0 as u64, DIM)),
                );
                assert!(
                    (ea - eb).abs() <= 2.0 * F16_SCORE_BOUND,
                    "query {q}: f16 ranks {} ({ea}) where f32 ranks {} ({eb})",
                    a.0,
                    b.0
                );
            }
        }
    }
    assert!(worst <= F16_SCORE_BOUND, "worst score error {worst}");
    assert!(worst > 0.0, "scores come from the half-precision copy");
    // Every posting is probed: recall is the encoding's alone.
    assert_eq!(
        hits,
        10 * queries as usize,
        "recall@10 over {queries} queries"
    );
}

#[test]
fn uncached_and_cached_f16_scans_agree() {
    // The first probe scans postings without admitting them (decoded into
    // the scan's scratch), the second admits them to the posting cache
    // (decoded into a cached f32 posting), the third reads the cache.
    let n = 1000;
    let dir = temp_dir("cache");
    write(&dir, VectorStoreMode::Sidecar, f16_emb(), docs(n));
    let reader = SegmentReader::open(dir).unwrap();
    let query = vector(4242, DIM);
    let first = knn(&reader, &query, 20);
    assert_eq!(reader.vector_cache_resident_bytes(), 0);
    let second = knn(&reader, &query, 20);
    assert!(reader.vector_cache_resident_bytes() > 0);
    let third = knn(&reader, &query, 20);
    assert_eq!(first, second);
    assert_eq!(second, third);
}

#[test]
fn inline_vector_store_keeps_a_requested_f16_column_f16() {
    // Unlike i8/RaBitQ (F42), f16 entries are never rescored, so inline
    // vectors (no `doc_vectors.bin`) do not force the column back to f32,
    // and the server-start conflict check does not fire for it.
    let n = 400;
    let dir = temp_dir("inline");
    let footer = write(&dir, VectorStoreMode::Inline, f16_emb(), docs(n));
    assert!(!dir.join("doc_vectors.bin").exists());
    assert_eq!(quantization(&footer, "emb"), VectorQuantization::F16);
    let reader = SegmentReader::open(dir).unwrap();
    let query = vector(31_337, DIM);
    assert_eq!(
        ids(&knn(&reader, &query, 10)),
        ids(&brute_force(n, &query, 10))
    );
}

#[test]
fn f16_column_without_its_sidecar_is_served_by_the_flat_scan() {
    let n = 300;
    let dir = temp_dir("eager");
    write(&dir, VectorStoreMode::Sidecar, f16_emb(), docs(n));
    std::fs::remove_file(dir.join("vector.offsets")).unwrap();
    let reader = SegmentReader::open(dir).unwrap();
    let index = reader.vector_field("emb").unwrap().unwrap();
    assert!(!index.has_lazy_index());
    let flat = &index.flat().vectors;
    assert_eq!(flat.len(), n);
    for (id, v) in flat {
        // Exactly the binary16 rounding of the unit vector the writer
        // normalized (with its own normalization).
        let mut unit = vector(*id as u64, DIM);
        kosha_vector_spfresh::normalize_in_place(&mut unit);
        for (x, u) in v.iter().zip(&unit) {
            assert_eq!(*x, half::f16::from_f32(*u).to_f32());
        }
    }
}

/// Compaction re-adds every document from `iter_doc_records`, which reads
/// vectors from `doc_vectors.bin` (or the doc store), never from the
/// index. So f16 -> f32 and f32 -> f16 rewrites give exactly the index a
/// direct build of the same documents gives: no rounding carries over,
/// and segments of both layouts that compaction merges come out in
/// whichever layout the writer is set to. (Compaction never rewrites a
/// namespace's lone segment, so this is not a rollback path: see
/// `KOSHA_VECTOR_QUANTIZATION` in docs/configuration.md.)
#[test]
fn compaction_converts_between_f16_and_f32_from_full_precision_vectors() {
    for mode in [VectorStoreMode::Sidecar, VectorStoreMode::Inline] {
        for (from, to) in [
            (f16_emb(), VectorQuantizationConfig::default()),
            (VectorQuantizationConfig::default(), f16_emb()),
        ] {
            let n = 300;
            let in_dir = temp_dir("compact-in");
            write(&in_dir, mode, from.clone(), docs(n));
            let reader = SegmentReader::open(in_dir).unwrap();
            let out_dir = temp_dir("compact-out");
            let mut w = SegmentWriter::new(SegmentId("half".into()), out_dir.clone())
                .with_vector_store_mode(mode)
                .with_vector_quantization(to.clone());
            for record in reader.iter_doc_records() {
                let record = record.unwrap();
                let i: u64 = record.doc_id.0[4..].parse().unwrap();
                let emb = record.fields.iter().find(|f| f.name == "emb").unwrap();
                let v: Vec<f32> = serde_json::from_str(&emb.value).unwrap();
                assert_eq!(
                    v,
                    vector(i, DIM),
                    "{mode:?}: doc {i} keeps its exact vector"
                );
                w.add_document(record.doc_id, record.fields);
            }
            w.finalize(Bm25Params::default()).unwrap();
            let direct_dir = temp_dir("compact-direct");
            write(&direct_dir, mode, to, docs(n));
            let (rewritten, direct) = (files(&out_dir), files(&direct_dir));
            for name in [
                "vector.idx",
                "vector.offsets",
                "vector.1.idx",
                "vector.1.offsets",
            ] {
                assert_eq!(rewritten[name], direct[name], "{mode:?}: {name}");
            }
        }
    }
}

#[test]
fn f16_env_value_parses() {
    assert_eq!(
        VectorQuantizationConfig::parse(Some("F16"), Some("t:f32")),
        VectorQuantizationConfig::all(VectorQuantization::F16)
            .with_field("t", VectorQuantization::F32)
    );
    assert!(!VectorQuantization::F16.rescores());
    assert!(VectorQuantization::I8.rescores() && VectorQuantization::RaBitQ.rescores());
    assert!(!VectorQuantization::F32.rescores());
}
