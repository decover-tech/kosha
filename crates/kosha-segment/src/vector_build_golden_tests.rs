//! The vector build writes the same bytes after its full-column copies
//! were removed (normalize in place, move vectors into and out of the
//! index, stream `vector.idx` and `doc_vectors.bin` to disk). Every golden
//! below was produced by the build as it was before that change (main
//! 58e3b713): each entry hashes the files one configuration writes.
//!
//! `encode_vector_column` takes the write version as an argument, so it is
//! covered for versions 2-5 in one process. `finalize` reads
//! `KOSHA_VECTOR_WRITE_VERSION` once per process; its goldens are keyed by
//! version, and the test checks the one the process runs with (run it with
//! the variable set to 1, 3, 4 and 5 to check them all).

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

/// Two inputs' postings: the first covers 60% of the column, the second
/// 25%, the rest is loose. One posting has a dropped member, one lists a
/// doc_seq the column does not hold, so both are recentred.
fn seed_postings(column: &[(u32, Vec<f32>)]) -> [Vec<VectorSeedPosting>; 2] {
    let n = column.len();
    let cut = [0, n * 60 / 100, n * 85 / 100];
    let mut groups = [Vec::new(), Vec::new()];
    for (g, group) in groups.iter_mut().enumerate() {
        for (i, chunk) in column[cut[g]..cut[g + 1]].chunks(50).enumerate() {
            let mut doc_seqs: Vec<u32> = chunk.iter().map(|(id, _)| *id).collect();
            let centroid =
                kosha_vector_spfresh::mean_vector(chunk.iter().map(|(_, v)| v.as_slice()), DIM);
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
    groups
}

fn seed_groups(column: &[(u32, Vec<f32>)]) -> Vec<SeedGroup> {
    seed_postings(column)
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
        quantization,
        write_version,
        trigger,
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

#[test]
fn encode_vector_column_writes_the_golden_bytes() {
    let column = column();
    let seeds = seed_groups(&column);
    let mut got = Vec::new();
    for write_version in 2..=5 {
        for quantization in QUANTIZATIONS {
            for path in ["scratch", "seeded", "rebuild"] {
                let (seeds, trigger) = match path {
                    "scratch" => (None, VectorRebuildTrigger::default()),
                    "seeded" => (Some(&seeds), VectorRebuildTrigger::default()),
                    _ => (Some(&seeds), always_rebuild()),
                };
                let (idx, offsets, build) =
                    encode(column.clone(), seeds, quantization, write_version, trigger);
                assert_eq!(build.lire, path == "seeded", "{path}");
                assert_eq!(build.rebuild.is_some(), path == "rebuild", "{path}");
                let mut hash = FNV_BASIS;
                fnv(&mut hash, &idx);
                fnv(&mut hash, &offsets);
                fnv(&mut hash, format!("{build:?}").as_bytes());
                got.push(format!(
                    "{write_version} {quantization:?} {path} {hash:016x}"
                ));
            }
        }
    }
    if std::env::var_os("KOSHA_PRINT_GOLDEN").is_some() {
        println!("{got:#?}");
    }
    assert_eq!(got, ENCODE_GOLDEN);
}

/// Hash of every vector file one `finalize` writes, plus the footer's
/// vector metadata. Two columns (the second at slot 1, on every third
/// doc), centroid summaries and radius references on.
fn finalize_hash(store: VectorStoreMode, quantization: VectorQuantization, seeded: bool) -> u64 {
    let dir = std::env::temp_dir().join(format!(
        "kosha-c1-golden-{store:?}-{quantization:?}-{seeded}-{}",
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
    for doc in 0..DOCS {
        let mut fields = vec![Field::text("body", format!("w{} w{}", doc % 13, doc % 7))];
        if let Some(v) = doc_vector(&mut rng, doc) {
            fields.push(Field::vector("emb", v));
        }
        if doc % 3 == 0 {
            fields.push(Field::vector(
                "emb2",
                (0..8).map(|_| small.next()).collect(),
            ));
        }
        writer.add_document(DocumentId(format!("d{doc}")), fields);
    }
    if seeded {
        for postings in seed_postings(&column()) {
            writer.seed_vector_postings("emb", postings);
        }
    }
    let footer = writer.finalize(Bm25Params::default()).unwrap();
    let mut hash = FNV_BASIS;
    let metas = footer.vector_fields.clone().unwrap_or_default();
    for meta in &metas {
        for file in [meta.idx_file(), meta.offsets_file()] {
            fnv(&mut hash, file.as_bytes());
            fnv(&mut hash, &fs::read(dir.join(&file)).unwrap_or_default());
        }
    }
    fnv(
        &mut hash,
        &fs::read(dir.join(DOC_VECTORS_FILE)).unwrap_or_default(),
    );
    fnv(&mut hash, &fs::read(dir.join("doc_store.bin")).unwrap());
    fnv(&mut hash, serde_json::to_string(&metas).unwrap().as_bytes());
    fnv(&mut hash, &[u8::from(footer.doc_vectors)]);
    let _ = fs::remove_dir_all(&dir);
    hash
}

#[test]
fn finalize_writes_the_golden_vector_files() {
    let version = vector_write_version();
    let mut got = Vec::new();
    for store in [VectorStoreMode::Sidecar, VectorStoreMode::Inline] {
        for quantization in QUANTIZATIONS {
            for seeded in [false, true] {
                let hash = finalize_hash(store, quantization, seeded);
                got.push(format!(
                    "{version} {store:?} {quantization:?} {seeded} {hash:016x}"
                ));
            }
        }
    }
    if std::env::var_os("KOSHA_PRINT_GOLDEN").is_some() {
        println!("{got:#?}");
    }
    let want: Vec<&str> = FINALIZE_GOLDEN
        .iter()
        .copied()
        .filter(|g| g.starts_with(&format!("{version} ")))
        .collect();
    assert_eq!(got, want);
}

const ENCODE_GOLDEN: &[&str] = &[
    "2 F32 scratch d8f2b3ffec54e18d",
    "2 F32 seeded 17900ecc8fb4ba68",
    "2 F32 rebuild 2674d68abbc210e5",
    "2 I8 scratch d8f2b3ffec54e18d",
    "2 I8 seeded 17900ecc8fb4ba68",
    "2 I8 rebuild 2674d68abbc210e5",
    "2 F16 scratch d8f2b3ffec54e18d",
    "2 F16 seeded 17900ecc8fb4ba68",
    "2 F16 rebuild 2674d68abbc210e5",
    "2 RaBitQ scratch d8f2b3ffec54e18d",
    "2 RaBitQ seeded 17900ecc8fb4ba68",
    "2 RaBitQ rebuild 2674d68abbc210e5",
    "3 F32 scratch 6d01f40fd78b32be",
    "3 F32 seeded da3523e741cc5d4d",
    "3 F32 rebuild 9a6d560d4e9bb9be",
    "3 I8 scratch 6d01f40fd78b32be",
    "3 I8 seeded da3523e741cc5d4d",
    "3 I8 rebuild 9a6d560d4e9bb9be",
    "3 F16 scratch 6d01f40fd78b32be",
    "3 F16 seeded da3523e741cc5d4d",
    "3 F16 rebuild 9a6d560d4e9bb9be",
    "3 RaBitQ scratch 6d01f40fd78b32be",
    "3 RaBitQ seeded da3523e741cc5d4d",
    "3 RaBitQ rebuild 9a6d560d4e9bb9be",
    "4 F32 scratch 2db54f82dab32a08",
    "4 F32 seeded 762efc14a3276019",
    "4 F32 rebuild dd24bfae6ef91450",
    "4 I8 scratch c9bc12e2f01b23f6",
    "4 I8 seeded 184984d908ff58eb",
    "4 I8 rebuild 3a064909222c8332",
    "4 F16 scratch f56f33b33605e652",
    "4 F16 seeded c25753ef7ff3a808",
    "4 F16 rebuild 0ab601e16a0f240a",
    "4 RaBitQ scratch bcb7c1a4df63d3af",
    "4 RaBitQ seeded 3838db80b6ef44ea",
    "4 RaBitQ rebuild 1d20e6b449091059",
    "5 F32 scratch d8f0021659569454",
    "5 F32 seeded 0a4fab29c8584b92",
    "5 F32 rebuild 4ce9157af2d81b54",
    "5 I8 scratch c268d9f591af3a14",
    "5 I8 seeded 41c8a2ee495144fa",
    "5 I8 rebuild 75989bb9f1a5f820",
    "5 F16 scratch 480665e6dccae132",
    "5 F16 seeded f1e6e917f794115f",
    "5 F16 rebuild 31562404c1906676",
    "5 RaBitQ scratch 6057730f2ae8b40b",
    "5 RaBitQ seeded 47b8a423ce5e9f21",
    "5 RaBitQ rebuild 4c541741ea0e8f71",
];

const FINALIZE_GOLDEN: &[&str] = &[
    "1 Sidecar F32 false 8934405418a913fe",
    "1 Sidecar F32 true 8934405418a913fe",
    "1 Sidecar I8 false 8934405418a913fe",
    "1 Sidecar I8 true 8934405418a913fe",
    "1 Sidecar F16 false 8934405418a913fe",
    "1 Sidecar F16 true 8934405418a913fe",
    "1 Sidecar RaBitQ false 8934405418a913fe",
    "1 Sidecar RaBitQ true 8934405418a913fe",
    "1 Inline F32 false 9f751d6589daa1a6",
    "1 Inline F32 true 9f751d6589daa1a6",
    "1 Inline I8 false 9f751d6589daa1a6",
    "1 Inline I8 true 9f751d6589daa1a6",
    "1 Inline F16 false 9f751d6589daa1a6",
    "1 Inline F16 true 9f751d6589daa1a6",
    "1 Inline RaBitQ false 9f751d6589daa1a6",
    "1 Inline RaBitQ true 9f751d6589daa1a6",
    "3 Sidecar F32 false 898f0ff796fbb96e",
    "3 Sidecar F32 true 0baa3e2757412e49",
    "3 Sidecar I8 false 898f0ff796fbb96e",
    "3 Sidecar I8 true 0baa3e2757412e49",
    "3 Sidecar F16 false 898f0ff796fbb96e",
    "3 Sidecar F16 true 0baa3e2757412e49",
    "3 Sidecar RaBitQ false 898f0ff796fbb96e",
    "3 Sidecar RaBitQ true 0baa3e2757412e49",
    "3 Inline F32 false 364c5d567c85b1b2",
    "3 Inline F32 true c62e828acc071b37",
    "3 Inline I8 false 364c5d567c85b1b2",
    "3 Inline I8 true c62e828acc071b37",
    "3 Inline F16 false 364c5d567c85b1b2",
    "3 Inline F16 true c62e828acc071b37",
    "3 Inline RaBitQ false 364c5d567c85b1b2",
    "3 Inline RaBitQ true c62e828acc071b37",
    "4 Sidecar F32 false 35179a0e487cc204",
    "4 Sidecar F32 true 764a43aa77bcb0f5",
    "4 Sidecar I8 false 1bf81ec9a364dc0f",
    "4 Sidecar I8 true fba21701d1eacac6",
    "4 Sidecar F16 false f610d87f82df0ed3",
    "4 Sidecar F16 true 03f32db617f898ad",
    "4 Sidecar RaBitQ false 65c1dc3426d3f301",
    "4 Sidecar RaBitQ true ed224d1065e45a1a",
    "4 Inline F32 false a72a3911a90059ac",
    "4 Inline F32 true 7af7aa264489e3b3",
    "4 Inline I8 false a72a3911a90059ac",
    "4 Inline I8 true 7af7aa264489e3b3",
    "4 Inline F16 false 97cd9962de60e1e9",
    "4 Inline F16 true d46085276f56db6f",
    "4 Inline RaBitQ false a72a3911a90059ac",
    "4 Inline RaBitQ true 7af7aa264489e3b3",
    "5 Sidecar F32 false 891153db75815ddf",
    "5 Sidecar F32 true 39e4a067dfb16489",
    "5 Sidecar I8 false 16edbbd35618fca8",
    "5 Sidecar I8 true d57b312c8c6a1dee",
    "5 Sidecar F16 false 6f02e741d5ff60b8",
    "5 Sidecar F16 true cd408400a3a45385",
    "5 Sidecar RaBitQ false 738494d3d3c5d3d2",
    "5 Sidecar RaBitQ true 0f08af8ac36b24ae",
    "5 Inline F32 false f5fcb0e48625261d",
    "5 Inline F32 true 1b02f97c3290cef7",
    "5 Inline I8 false f5fcb0e48625261d",
    "5 Inline I8 true 1b02f97c3290cef7",
    "5 Inline F16 false f0daddb3091d1428",
    "5 Inline F16 true 47003b786b5e5c27",
    "5 Inline RaBitQ false f5fcb0e48625261d",
    "5 Inline RaBitQ true 1b02f97c3290cef7",
];
