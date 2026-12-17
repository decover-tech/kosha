//! The vector build writes the same bytes after its full-column copies
//! were removed (normalize in place, move vectors into and out of the
//! index, absorb loose vectors without a centroid copy, stream
//! `vector.idx`, `doc_vectors.bin` and the late-interaction files to disk).
//! Every golden below was produced by the build as it was before that
//! change (main 58e3b713): each entry hashes what one configuration writes.
//!
//! `encode_vector_column` takes the write version as an argument;
//! `finalize` reads it through `vector_write_version`, which a test thread
//! overrides, so every version is checked in one run.

use super::*;
use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};

const DIM: usize = 24;
const DOCS: u32 = 900;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 40) as f32 / (1u64 << 24) as f32 * 2.0 - 1.0
    }
}

/// Every seventh doc has no vector, so doc_seqs have gaps. Vectors sit
/// around six centres and are not unit length.
fn doc_vector(rng: &mut Rng, doc: u32) -> Option<Vec<f32>> {
    let centre = (doc as usize % 6) * 4;
    let v: Vec<f32> = (0..DIM)
        .map(|d| rng.next() * 0.3 + f32::from(u8::from(d == centre)) * 2.0)
        .collect();
    (doc % 7 != 3).then_some(v)
}

fn column() -> Vec<(u32, Vec<f32>)> {
    let mut rng = Rng(0xC1C1_0000_0000_0001);
    (0..DOCS)
        .filter_map(|doc| doc_vector(&mut rng, doc).map(|v| (doc, v)))
        .collect()
}

/// Seeds for the column. `Good`: two inputs' postings, the first covering
/// 60% of the column and the second 25%, the rest loose; one posting has a
/// dropped member and one lists a doc_seq the column does not hold, so
/// both are recentred. `Sparse`: only the second input (25%), under the
/// half the seeds must cover, so the column is clustered from scratch.
/// `WrongDim`: centroids of another dimension, also a scratch fallback.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Seeds {
    None,
    Good,
    Sparse,
    WrongDim,
}

fn seed_postings(column: &[(u32, Vec<f32>)], seeds: Seeds) -> Vec<Vec<VectorSeedPosting>> {
    let n = column.len();
    let cut = [0, n * 60 / 100, n * 85 / 100];
    let mut groups = vec![Vec::new(), Vec::new()];
    for (g, group) in groups.iter_mut().enumerate() {
        for (i, chunk) in column[cut[g]..cut[g + 1]].chunks(50).enumerate() {
            let mut doc_seqs: Vec<u32> = chunk.iter().map(|(id, _)| *id).collect();
            let mut centroid =
                kosha_vector_spfresh::mean_vector(chunk.iter().map(|(_, v)| v.as_slice()), DIM);
            if seeds == Seeds::WrongDim {
                centroid.pop();
            }
            if g == 0 && i == 1 {
                doc_seqs.push(3);
            }
            group.push(VectorSeedPosting {
                centroid,
                doc_seqs,
                dropped: usize::from(g == 0 && i == 2),
            });
        }
    }
    match seeds {
        Seeds::None => Vec::new(),
        Seeds::Sparse => groups.split_off(1),
        Seeds::Good | Seeds::WrongDim => groups,
    }
}

fn seed_groups(column: &[(u32, Vec<f32>)], seeds: Seeds) -> Vec<SeedGroup> {
    seed_postings(column, seeds)
        .into_iter()
        .map(|postings| SeedGroup {
            postings,
            reference: None,
        })
        .collect()
}

/// Every threshold at 0: a seeded build is always rebuilt from scratch.
fn always_rebuild() -> VectorRebuildTrigger {
    VectorRebuildTrigger::parse(|key| {
        (key == "KOSHA_VECTOR_REBUILD_TOMBSTONE_RATIO").then(|| "0".to_string())
    })
}

fn fnv(hash: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        *hash ^= u64::from(b);
        *hash = hash.wrapping_mul(0x100_0000_01b3);
    }
}

const FNV_BASIS: u64 = 0xcbf2_9ce4_8422_2325;

/// `(vector.idx, vector.offsets, build)` for one column.
fn encode(
    column: Vec<(u32, Vec<f32>)>,
    seeds: Option<&Vec<SeedGroup>>,
    quantization: VectorQuantization,
    write_version: u32,
    trigger: VectorRebuildTrigger,
) -> (Vec<u8>, Vec<u8>, VectorIndexBuild) {
    let mut idx = Vec::new();
    let (offsets, build) = SegmentWriter::encode_vector_column(
        column,
        seeds,
        None,
        quantization,
        write_version,
        DistanceMetric::Cosine,
        trigger,
        None,
        true,
        true,
        &mut idx,
    )
    .unwrap();
    (idx, offsets, build)
}

const QUANTIZATIONS: [VectorQuantization; 4] = [
    VectorQuantization::F32,
    VectorQuantization::I8,
    VectorQuantization::F16,
    VectorQuantization::RaBitQ,
];

fn print_golden(got: &[String]) {
    if std::env::var_os("KOSHA_PRINT_GOLDEN").is_some() {
        println!("{got:#?}");
    }
}

#[test]
fn encode_vector_column_writes_the_golden_bytes() {
    let column = column();
    let good = seed_groups(&column, Seeds::Good);
    let sparse = seed_groups(&column, Seeds::Sparse);
    let mut got = Vec::new();
    for write_version in 2..=5 {
        for quantization in QUANTIZATIONS {
            for path in ["scratch", "seeded", "rebuild", "fallback"] {
                let (seeds, trigger) = match path {
                    "scratch" => (None, VectorRebuildTrigger::default()),
                    "seeded" => (Some(&good), VectorRebuildTrigger::default()),
                    "rebuild" => (Some(&good), always_rebuild()),
                    _ => (Some(&sparse), always_rebuild()),
                };
                let (idx, offsets, build) =
                    encode(column.clone(), seeds, quantization, write_version, trigger);
                assert_eq!(build.lire, path == "seeded", "{path}");
                assert_eq!(build.rebuild.is_some(), path == "rebuild", "{path}");
                let mut hash = FNV_BASIS;
                fnv(&mut hash, &idx);
                fnv(&mut hash, &offsets);
                // The additive log-only signals (`start_centroids`, 0 on
                // these paths; `cohesion`; `build_ms`, 0 here: set by the
                // writer) are left out so the golden pins the bytes and
                // signals of the parent commit.
                assert_eq!(build.start_centroids, 0);
                let debug = format!(
                    "{:?}",
                    VectorIndexBuild {
                        cohesion: 0.0,
                        ..build
                    }
                )
                .replace(", start_centroids: 0, cohesion: 0.0, build_ms: 0", "");
                fnv(&mut hash, debug.as_bytes());
                got.push(format!(
                    "{write_version} {quantization:?} {path} {hash:016x}"
                ));
            }
        }
    }
    print_golden(&got);
    assert_eq!(got, ENCODE_GOLDEN);
}

/// A late-interaction bag of three 8-d tokens.
fn bag(rng: &mut Rng) -> Field {
    let tokens: Vec<Vec<f32>> = (0..3)
        .map(|_| (0..8).map(|_| rng.next()).collect())
        .collect();
    Field {
        name: "toks".into(),
        field_type: kosha_core::FieldType::Vector,
        value: serde_json::to_string(&tokens).unwrap(),
    }
}

/// Hash of every vector and late-interaction file one `finalize` writes,
/// plus the footer's metadata for them, or the error it failed with. Two
/// columns (the second at slot 1, on every third doc), a late-interaction
/// field on every fifth doc, centroid summaries and radius references on.
/// `duplicate`: one doc carries the `emb` field twice.
fn finalize_hash(
    store: VectorStoreMode,
    quantization: VectorQuantization,
    seeds: Seeds,
    duplicate: bool,
) -> String {
    let dir = std::env::temp_dir().join(format!(
        "kosha-c1-golden-{}-{store:?}-{quantization:?}-{seeds:?}-{duplicate}-{}",
        vector_write_version(),
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let mut writer = SegmentWriter::new(SegmentId("golden".into()), dir.clone())
        .with_vector_store_mode(store)
        .with_vector_quantization(VectorQuantizationConfig::all(quantization))
        .with_vector_radius_reference(true);
    writer.knn_segment_summaries = true;
    let mut rng = Rng(0xC1C1_0000_0000_0001);
    let mut small = Rng(0xC1C1_0000_0000_0002);
    let mut tokens = Rng(0xC1C1_0000_0000_0003);
    for doc in 0..DOCS {
        let mut fields = vec![Field::text("body", format!("w{} w{}", doc % 13, doc % 7))];
        if let Some(v) = doc_vector(&mut rng, doc) {
            if duplicate && doc == 11 {
                fields.push(Field::vector("emb", v.iter().map(|x| -x).collect()));
            }
            fields.push(Field::vector("emb", v));
        }
        if doc % 3 == 0 {
            fields.push(Field::vector(
                "emb2",
                (0..8).map(|_| small.next()).collect(),
            ));
        }
        if doc % 5 == 0 {
            fields.push(bag(&mut tokens));
        }
        writer.add_document(DocumentId(format!("d{doc}")), fields);
    }
    for postings in seed_postings(&column(), seeds) {
        writer.seed_vector_postings("emb", postings);
    }
    let result = writer.finalize(Bm25Params::default());
    let footer = match result {
        Ok(footer) => footer,
        Err(e) => {
            let _ = fs::remove_dir_all(&dir);
            return format!("err {e}");
        }
    };
    let mut hash = FNV_BASIS;
    let metas = footer.vector_fields.clone().unwrap_or_default();
    for meta in &metas {
        for file in [meta.idx_file(), meta.offsets_file()] {
            fnv(&mut hash, file.as_bytes());
            fnv(&mut hash, &fs::read(dir.join(&file)).unwrap_or_default());
        }
    }
    for i in 0..footer.multi_vectors.len() {
        for file in [multivec::bags_file(i), multivec::ivf_file(i)] {
            fnv(&mut hash, file.as_bytes());
            fnv(&mut hash, &fs::read(dir.join(&file)).unwrap());
        }
    }
    fnv(
        &mut hash,
        &fs::read(dir.join(DOC_VECTORS_FILE)).unwrap_or_default(),
    );
    fnv(&mut hash, &fs::read(dir.join("doc_store.bin")).unwrap());
    fnv(&mut hash, serde_json::to_string(&metas).unwrap().as_bytes());
    fnv(
        &mut hash,
        serde_json::to_string(&footer.multi_vectors)
            .unwrap()
            .as_bytes(),
    );
    fnv(&mut hash, &[u8::from(footer.doc_vectors)]);
    let _ = fs::remove_dir_all(&dir);
    format!("{hash:016x}")
}

#[test]
fn finalize_writes_the_golden_vector_files() {
    let mut got = Vec::new();
    for version in 1..=5 {
        TEST_VECTOR_WRITE_VERSION.with(|v| v.set(Some(version)));
        for store in [VectorStoreMode::Sidecar, VectorStoreMode::Inline] {
            for quantization in QUANTIZATIONS {
                for seeds in [Seeds::None, Seeds::Good, Seeds::Sparse, Seeds::WrongDim] {
                    let hash = finalize_hash(store, quantization, seeds, false);
                    got.push(format!(
                        "{version} {store:?} {quantization:?} {seeds:?} {hash}"
                    ));
                }
            }
        }
        for seeds in [Seeds::None, Seeds::Good] {
            let hash = finalize_hash(
                VectorStoreMode::Sidecar,
                VectorQuantization::F32,
                seeds,
                true,
            );
            got.push(format!("{version} duplicate {seeds:?} {hash}"));
        }
    }
    TEST_VECTOR_WRITE_VERSION.with(|v| v.set(None));
    print_golden(&got);
    assert_eq!(got, FINALIZE_GOLDEN);
}

const ENCODE_GOLDEN: &[&str] = &[
    "2 F32 scratch d8f2b3ffec54e18d",
    "2 F32 seeded 17900ecc8fb4ba68",
    "2 F32 rebuild 2674d68abbc210e5",
    "2 F32 fallback c78cbc3c3116bf99",
    "2 I8 scratch d8f2b3ffec54e18d",
    "2 I8 seeded 17900ecc8fb4ba68",
    "2 I8 rebuild 2674d68abbc210e5",
    "2 I8 fallback c78cbc3c3116bf99",
    "2 F16 scratch d8f2b3ffec54e18d",
    "2 F16 seeded 17900ecc8fb4ba68",
    "2 F16 rebuild 2674d68abbc210e5",
    "2 F16 fallback c78cbc3c3116bf99",
    "2 RaBitQ scratch d8f2b3ffec54e18d",
    "2 RaBitQ seeded 17900ecc8fb4ba68",
    "2 RaBitQ rebuild 2674d68abbc210e5",
    "2 RaBitQ fallback c78cbc3c3116bf99",
    "3 F32 scratch 6d01f40fd78b32be",
    "3 F32 seeded da3523e741cc5d4d",
    "3 F32 rebuild 9a6d560d4e9bb9be",
    "3 F32 fallback b0b8dddb21642e4a",
    "3 I8 scratch 6d01f40fd78b32be",
    "3 I8 seeded da3523e741cc5d4d",
    "3 I8 rebuild 9a6d560d4e9bb9be",
    "3 I8 fallback b0b8dddb21642e4a",
    "3 F16 scratch 6d01f40fd78b32be",
    "3 F16 seeded da3523e741cc5d4d",
    "3 F16 rebuild 9a6d560d4e9bb9be",
    "3 F16 fallback b0b8dddb21642e4a",
    "3 RaBitQ scratch 6d01f40fd78b32be",
    "3 RaBitQ seeded da3523e741cc5d4d",
    "3 RaBitQ rebuild 9a6d560d4e9bb9be",
    "3 RaBitQ fallback b0b8dddb21642e4a",
    "4 F32 scratch 2db54f82dab32a08",
    "4 F32 seeded 762efc14a3276019",
    "4 F32 rebuild dd24bfae6ef91450",
    "4 F32 fallback 6341300979f7d65c",
    "4 I8 scratch c9bc12e2f01b23f6",
    "4 I8 seeded 184984d908ff58eb",
    "4 I8 rebuild 3a064909222c8332",
    "4 I8 fallback 1c4c875096f42542",
    "4 F16 scratch f56f33b33605e652",
    "4 F16 seeded c25753ef7ff3a808",
    "4 F16 rebuild 0ab601e16a0f240a",
    "4 F16 fallback f6c4fdb302e3761e",
    "4 RaBitQ scratch bcb7c1a4df63d3af",
    "4 RaBitQ seeded 3838db80b6ef44ea",
    "4 RaBitQ rebuild 1d20e6b449091059",
    "4 RaBitQ fallback b21d54611ca98453",
    "5 F32 scratch d8f0021659569454",
    "5 F32 seeded 0a4fab29c8584b92",
    "5 F32 rebuild 4ce9157af2d81b54",
    "5 F32 fallback add15be5a22a8b28",
    "5 I8 scratch c268d9f591af3a14",
    "5 I8 seeded 41c8a2ee495144fa",
    "5 I8 rebuild 75989bb9f1a5f820",
    "5 I8 fallback dbe142b230e1bb90",
    "5 F16 scratch 480665e6dccae132",
    "5 F16 seeded f1e6e917f794115f",
    "5 F16 rebuild 31562404c1906676",
    "5 F16 fallback a743aadaa7af2546",
    "5 RaBitQ scratch 6057730f2ae8b40b",
    "5 RaBitQ seeded 47b8a423ce5e9f21",
    "5 RaBitQ rebuild 4c541741ea0e8f71",
    "5 RaBitQ fallback 8cfdb2fd582fb3bf",
];

const FINALIZE_GOLDEN: &[&str] = &[
    "1 Sidecar F32 None 28bd6be2fb656b1c",
    "1 Sidecar F32 Good 28bd6be2fb656b1c",
    "1 Sidecar F32 Sparse 28bd6be2fb656b1c",
    "1 Sidecar F32 WrongDim 28bd6be2fb656b1c",
    "1 Sidecar I8 None 28bd6be2fb656b1c",
    "1 Sidecar I8 Good 28bd6be2fb656b1c",
    "1 Sidecar I8 Sparse 28bd6be2fb656b1c",
    "1 Sidecar I8 WrongDim 28bd6be2fb656b1c",
    "1 Sidecar F16 None 28bd6be2fb656b1c",
    "1 Sidecar F16 Good 28bd6be2fb656b1c",
    "1 Sidecar F16 Sparse 28bd6be2fb656b1c",
    "1 Sidecar F16 WrongDim 28bd6be2fb656b1c",
    "1 Sidecar RaBitQ None 28bd6be2fb656b1c",
    "1 Sidecar RaBitQ Good 28bd6be2fb656b1c",
    "1 Sidecar RaBitQ Sparse 28bd6be2fb656b1c",
    "1 Sidecar RaBitQ WrongDim 28bd6be2fb656b1c",
    "1 Inline F32 None e00f00c7793bd96e",
    "1 Inline F32 Good e00f00c7793bd96e",
    "1 Inline F32 Sparse e00f00c7793bd96e",
    "1 Inline F32 WrongDim e00f00c7793bd96e",
    "1 Inline I8 None e00f00c7793bd96e",
    "1 Inline I8 Good e00f00c7793bd96e",
    "1 Inline I8 Sparse e00f00c7793bd96e",
    "1 Inline I8 WrongDim e00f00c7793bd96e",
    "1 Inline F16 None e00f00c7793bd96e",
    "1 Inline F16 Good e00f00c7793bd96e",
    "1 Inline F16 Sparse e00f00c7793bd96e",
    "1 Inline F16 WrongDim e00f00c7793bd96e",
    "1 Inline RaBitQ None e00f00c7793bd96e",
    "1 Inline RaBitQ Good e00f00c7793bd96e",
    "1 Inline RaBitQ Sparse e00f00c7793bd96e",
    "1 Inline RaBitQ WrongDim e00f00c7793bd96e",
    "1 duplicate None 0754f4ec7c636317",
    "1 duplicate Good 0754f4ec7c636317",
    "2 Sidecar F32 None 323850623a1220a3",
    "2 Sidecar F32 Good 29d6203593f56623",
    "2 Sidecar F32 Sparse 323850623a1220a3",
    "2 Sidecar F32 WrongDim 323850623a1220a3",
    "2 Sidecar I8 None 323850623a1220a3",
    "2 Sidecar I8 Good 29d6203593f56623",
    "2 Sidecar I8 Sparse 323850623a1220a3",
    "2 Sidecar I8 WrongDim 323850623a1220a3",
    "2 Sidecar F16 None 323850623a1220a3",
    "2 Sidecar F16 Good 29d6203593f56623",
    "2 Sidecar F16 Sparse 323850623a1220a3",
    "2 Sidecar F16 WrongDim 323850623a1220a3",
    "2 Sidecar RaBitQ None 323850623a1220a3",
    "2 Sidecar RaBitQ Good 29d6203593f56623",
    "2 Sidecar RaBitQ Sparse 323850623a1220a3",
    "2 Sidecar RaBitQ WrongDim 323850623a1220a3",
    "2 Inline F32 None ffff5388d5e1eac5",
    "2 Inline F32 Good 6d707c3afe0c8ad3",
    "2 Inline F32 Sparse ffff5388d5e1eac5",
    "2 Inline F32 WrongDim ffff5388d5e1eac5",
    "2 Inline I8 None ffff5388d5e1eac5",
    "2 Inline I8 Good 6d707c3afe0c8ad3",
    "2 Inline I8 Sparse ffff5388d5e1eac5",
    "2 Inline I8 WrongDim ffff5388d5e1eac5",
    "2 Inline F16 None ffff5388d5e1eac5",
    "2 Inline F16 Good 6d707c3afe0c8ad3",
    "2 Inline F16 Sparse ffff5388d5e1eac5",
    "2 Inline F16 WrongDim ffff5388d5e1eac5",
    "2 Inline RaBitQ None ffff5388d5e1eac5",
    "2 Inline RaBitQ Good 6d707c3afe0c8ad3",
    "2 Inline RaBitQ Sparse ffff5388d5e1eac5",
    "2 Inline RaBitQ WrongDim ffff5388d5e1eac5",
    "2 duplicate None err corrupt segment data: failed to build vector index: id 11 already exists in the index",
    "2 duplicate Good err corrupt segment data: failed to build vector index: id 11 already exists in the index",
    "3 Sidecar F32 None 9e1d99ba27579c98",
    "3 Sidecar F32 Good bbb09cfd4841bdef",
    "3 Sidecar F32 Sparse 9e1d99ba27579c98",
    "3 Sidecar F32 WrongDim 9e1d99ba27579c98",
    "3 Sidecar I8 None 9e1d99ba27579c98",
    "3 Sidecar I8 Good bbb09cfd4841bdef",
    "3 Sidecar I8 Sparse 9e1d99ba27579c98",
    "3 Sidecar I8 WrongDim 9e1d99ba27579c98",
    "3 Sidecar F16 None 9e1d99ba27579c98",
    "3 Sidecar F16 Good bbb09cfd4841bdef",
    "3 Sidecar F16 Sparse 9e1d99ba27579c98",
    "3 Sidecar F16 WrongDim 9e1d99ba27579c98",
    "3 Sidecar RaBitQ None 9e1d99ba27579c98",
    "3 Sidecar RaBitQ Good bbb09cfd4841bdef",
    "3 Sidecar RaBitQ Sparse 9e1d99ba27579c98",
    "3 Sidecar RaBitQ WrongDim 9e1d99ba27579c98",
    "3 Inline F32 None 92ce594d9391971a",
    "3 Inline F32 Good 70086d6d7bd82e67",
    "3 Inline F32 Sparse 92ce594d9391971a",
    "3 Inline F32 WrongDim 92ce594d9391971a",
    "3 Inline I8 None 92ce594d9391971a",
    "3 Inline I8 Good 70086d6d7bd82e67",
    "3 Inline I8 Sparse 92ce594d9391971a",
    "3 Inline I8 WrongDim 92ce594d9391971a",
    "3 Inline F16 None 92ce594d9391971a",
    "3 Inline F16 Good 70086d6d7bd82e67",
    "3 Inline F16 Sparse 92ce594d9391971a",
    "3 Inline F16 WrongDim 92ce594d9391971a",
    "3 Inline RaBitQ None 92ce594d9391971a",
    "3 Inline RaBitQ Good 70086d6d7bd82e67",
    "3 Inline RaBitQ Sparse 92ce594d9391971a",
    "3 Inline RaBitQ WrongDim 92ce594d9391971a",
    "3 duplicate None err corrupt segment data: failed to build vector index: id 11 already exists in the index",
    "3 duplicate Good err corrupt segment data: failed to build vector index: id 11 already exists in the index",
    "4 Sidecar F32 None fd1b4804db9c07be",
    "4 Sidecar F32 Good 8ad858e2acf12ec3",
    "4 Sidecar F32 Sparse fd1b4804db9c07be",
    "4 Sidecar F32 WrongDim fd1b4804db9c07be",
    "4 Sidecar I8 None e24582b92457d681",
    "4 Sidecar I8 Good 6a1c2264193e7838",
    "4 Sidecar I8 Sparse e24582b92457d681",
    "4 Sidecar I8 WrongDim e24582b92457d681",
    "4 Sidecar F16 None 4c6cb74d4fbb8ad9",
    "4 Sidecar F16 Good eb7ba3cc8369f963",
    "4 Sidecar F16 Sparse 4c6cb74d4fbb8ad9",
    "4 Sidecar F16 WrongDim 4c6cb74d4fbb8ad9",
    "4 Sidecar RaBitQ None 7a319c5fbd452743",
    "4 Sidecar RaBitQ Good db3f26d75a3a2dc4",
    "4 Sidecar RaBitQ Sparse 7a319c5fbd452743",
    "4 Sidecar RaBitQ WrongDim 7a319c5fbd452743",
    "4 Inline F32 None 397cd821a50fb66c",
    "4 Inline F32 Good 5ea549f005b073fb",
    "4 Inline F32 Sparse 397cd821a50fb66c",
    "4 Inline F32 WrongDim 397cd821a50fb66c",
    "4 Inline I8 None 397cd821a50fb66c",
    "4 Inline I8 Good 5ea549f005b073fb",
    "4 Inline I8 Sparse 397cd821a50fb66c",
    "4 Inline I8 WrongDim 397cd821a50fb66c",
    "4 Inline F16 None fc39373352135e29",
    "4 Inline F16 Good 0bfc47608daa7397",
    "4 Inline F16 Sparse fc39373352135e29",
    "4 Inline F16 WrongDim fc39373352135e29",
    "4 Inline RaBitQ None 397cd821a50fb66c",
    "4 Inline RaBitQ Good 5ea549f005b073fb",
    "4 Inline RaBitQ Sparse 397cd821a50fb66c",
    "4 Inline RaBitQ WrongDim 397cd821a50fb66c",
    "4 duplicate None err corrupt segment data: failed to build vector index: id 11 already exists in the index",
    "4 duplicate Good err corrupt segment data: failed to build vector index: id 11 already exists in the index",
    "5 Sidecar F32 None 35b9e93f94a0fde9",
    "5 Sidecar F32 Good 6a6e963cc9331baf",
    "5 Sidecar F32 Sparse 35b9e93f94a0fde9",
    "5 Sidecar F32 WrongDim 35b9e93f94a0fde9",
    "5 Sidecar I8 None 0facfb4c617973fa",
    "5 Sidecar I8 Good d4f31e3bf8d273d0",
    "5 Sidecar I8 Sparse 0facfb4c617973fa",
    "5 Sidecar I8 WrongDim 0facfb4c617973fa",
    "5 Sidecar F16 None 0874ffc49adf8546",
    "5 Sidecar F16 Good 3908767e6db0062b",
    "5 Sidecar F16 Sparse 0874ffc49adf8546",
    "5 Sidecar F16 WrongDim 0874ffc49adf8546",
    "5 Sidecar RaBitQ None 0138eb141d7bed6c",
    "5 Sidecar RaBitQ Good e3480a3cefd134a0",
    "5 Sidecar RaBitQ Sparse 0138eb141d7bed6c",
    "5 Sidecar RaBitQ WrongDim 0138eb141d7bed6c",
    "5 Inline F32 None c92d3cd7056081c9",
    "5 Inline F32 Good 8dbef4650fbc93a7",
    "5 Inline F32 Sparse c92d3cd7056081c9",
    "5 Inline F32 WrongDim c92d3cd7056081c9",
    "5 Inline I8 None c92d3cd7056081c9",
    "5 Inline I8 Good 8dbef4650fbc93a7",
    "5 Inline I8 Sparse c92d3cd7056081c9",
    "5 Inline I8 WrongDim c92d3cd7056081c9",
    "5 Inline F16 None 57d45aaa5fc002bc",
    "5 Inline F16 Good ecaa29199b1af1ff",
    "5 Inline F16 Sparse 57d45aaa5fc002bc",
    "5 Inline F16 WrongDim 57d45aaa5fc002bc",
    "5 Inline RaBitQ None c92d3cd7056081c9",
    "5 Inline RaBitQ Good 8dbef4650fbc93a7",
    "5 Inline RaBitQ Sparse c92d3cd7056081c9",
    "5 Inline RaBitQ WrongDim c92d3cd7056081c9",
    "5 duplicate None err corrupt segment data: failed to build vector index: id 11 already exists in the index",
    "5 duplicate Good err corrupt segment data: failed to build vector index: id 11 already exists in the index",
];
