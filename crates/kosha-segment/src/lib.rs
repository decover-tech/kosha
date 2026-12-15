pub mod analysis;
pub mod bitpack;
pub mod doc_store_zstd;
pub mod filter_columns;
pub mod filter_eval;
pub mod inverted_prefix;
pub mod multivec;
pub mod reorder;
pub mod span_cache;
mod span_filter;
mod token_filter;
pub use inverted_prefix::{
    blocked_inverted_prefix_bytes, inverted_prefix_block_spans, is_blocked_inverted_local,
    read_local_inverted_prefix, rewrite_inverted_to_blocked, DictBlockSpan, InvertedPrefixIndex,
    InvertedPrefixMode, BLOCKED_SPLIT_INVERTED_VERSION, DEFAULT_DICT_BLOCK_TARGET_BYTES,
    INVERTED_PREFIX_FILE,
};
pub use token_filter::MAX_PREFIX_EXPANSIONS;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use instant_distance::{Builder, HnswMap, Point, Search};
use kosha_core::{
    build_filter_blooms, build_term_bloom, AggBucket, AggBucketResult, AggMetricResult,
    AggregationResults, Bm25Params, DistanceMetric, DocRecord, DocSet, DocumentId, Field,
    FieldType, FilterClause, FilterStore, Footer, KoshaError, LocalStorage, Posting, SegmentId,
    StorageBackend, VectorFieldMeta, VectorQuantization, VectorRadiusReference, VectorStore,
};
use kosha_core::{AnalysisConfig, AnalyzerSpec, SegmentAnalysis};

fn spfresh_metric(metric: DistanceMetric) -> kosha_vector_spfresh::DistanceMetric {
    match metric {
        DistanceMetric::Cosine => kosha_vector_spfresh::DistanceMetric::Cosine,
        DistanceMetric::EuclideanSquared => kosha_vector_spfresh::DistanceMetric::EuclideanSquared,
        DistanceMetric::DotProduct => kosha_vector_spfresh::DistanceMetric::DotProduct,
    }
}

pub use analysis::{AnalyzedToken, Analyzer};
use doc_store_zstd::{compress_doc_store, parse_dict_trailer, rebuild_offsets, DocStoreDecoder};
pub use doc_store_zstd::{DocStoreCompressionMode, DocStoreZstdConfig, DOC_STORE_DICT_MAGIC};
pub use kosha_vector_spfresh::{
    dot as vector_dot, l2_squared as vector_l2_squared, namespace_centroids,
};
pub use multivec::{LateInteractionHits, LateInteractionParams};
pub use reorder::{BpConfig, DocReorder};

/// A point in HNSW space using cosine distance.
#[derive(Clone)]
pub struct CosinePoint(pub Vec<f32>);

impl Point for CosinePoint {
    fn distance(&self, other: &Self) -> f32 {
        let dot: f32 = self.0.iter().zip(other.0.iter()).map(|(a, b)| a * b).sum();
        let na: f32 = self.0.iter().map(|x| x * x).sum::<f32>().sqrt();
        let nb: f32 = other.0.iter().map(|x| x * x).sum::<f32>().sqrt();
        if na == 0.0 || nb == 0.0 {
            return 1.0;
        }
        // Cosine distance = 1 - cosine_similarity, clamped to [0, 2]
        1.0 - (dot / (na * nb)).clamp(-1.0, 1.0)
    }
}

/// Build an HNSW index from a set of vectors.
/// Returns (HnswMap, Search) — map for searching, search for re-use.
pub fn build_hnsw(vectors: &[(u32, Vec<f32>)]) -> Option<(HnswMap<CosinePoint, u32>, Search)> {
    if vectors.is_empty() {
        return None;
    }
    let points: Vec<CosinePoint> = vectors
        .iter()
        .map(|(_, v)| CosinePoint(v.clone()))
        .collect();
    let values: Vec<u32> = vectors.iter().map(|(ds, _)| *ds).collect();
    let map = Builder::default().build(points, values);
    let search = Search::default();
    Some((map, search))
}

// ─── Segment writer ─────────────────────────────────────────────────────────

pub struct SegmentWriter {
    segment_id: SegmentId,
    output_dir: PathBuf,
    backend: Box<dyn StorageBackend>,
    /// Per-document BM25 field length, indexed by doc_seq. All the writer
    /// keeps per document: the stored record itself is streamed to disk as
    /// it is added (#242), not held until `finalize`.
    field_lengths: Vec<u32>,
    /// Streams `doc_store.bin` as documents are added. Opened lazily.
    doc_store: Option<DocStoreSink>,
    inverted_index: HashMap<String, Vec<Posting>>,
    /// Approximate heap bytes held by `inverted_index`.
    inverted_bytes: usize,
    /// Highest `inverted_bytes` seen (for tests and diagnostics).
    peak_inverted_bytes: usize,
    /// Spill `inverted_index` to a sorted run once `inverted_bytes` passes
    /// this. See [`segment_build_memory_bytes`].
    build_memory_bytes: usize,
    /// Inverted-index version `finalize` writes; see
    /// [`postings_write_version`].
    postings_write_version: u32,
    two_tier_head_fraction: Option<f64>,
    tier_build_params: Bm25Params,
    /// Leave every `postings-*.bin` shard raw (no zstd wrapper) so query
    /// nodes can range-read single terms (#245); recorded as
    /// `Footer::posting_blobs_raw`. See [`posting_blobs_raw`].
    posting_blobs_raw: bool,
    /// `Some(target)`: size the posting shard count to the segment's
    /// postings ([`posting_blob_shards_for`], `target` bytes per shard)
    /// instead of writing 256. See [`posting_shards_sized`].
    posting_shard_target_bytes: Option<u64>,
    /// Shards `write_inverted_index` wrote; recorded as
    /// `Footer::posting_blob_shards` when not 256.
    posting_blob_shards: usize,
    /// Write v9 blocked `inverted.idx` + tiny `inverted.prefix` sidecar
    /// (`KOSHA_INVERTED_PREFIX_INDEX`).
    inverted_prefix_index: bool,
    /// Uncompressed target size per dictionary block when
    /// `inverted_prefix_index` is enabled.
    dict_block_target_bytes: usize,
    /// Sorted posting runs spilled so far, oldest (lowest doc_seq) first.
    runs: Vec<PathBuf>,
    /// First I/O error from streaming in `add_document`, which can't return
    /// one; reported by `finalize`.
    io_error: Option<KoshaError>,
    /// Set once `finalize` succeeds; otherwise `Drop` removes the partial
    /// build files.
    finalized: bool,
    /// Term bloom built by `write_inverted_index` from the merged vocabulary
    /// (the in-memory index alone no longer holds every term).
    term_bloom: Option<kosha_core::BloomFilter>,
    /// Deletion-neighbourhood bloom for fuzzy pruning (#201), built with
    /// `term_bloom`; `None` when the vocabulary is too large for one.
    fuzzy_bloom: Option<kosha_core::BloomFilter>,
    total_field_length: u64,
    filter_string: HashMap<String, Vec<(u32, String)>>,
    filter_integer: HashMap<String, Vec<(u32, i64)>>,
    filter_float: HashMap<String, Vec<(u32, f64)>>,
    /// Filter index format `finalize` writes: `1` = `filters.bin`, `2` =
    /// columnar (#244). See [`filter_columns::filters_write_version`].
    filters_write_version: u32,
    /// The column directory `write_filters` produced in columnar mode,
    /// recorded as `Footer::filter_columns`.
    filter_columns_meta: Option<Vec<kosha_core::FilterColumnMeta>>,
    /// Parsed `Vector` field values, one column per field name in
    /// first-seen order (#204). Column `i` is written to file slot `i` (see
    /// [`kosha_core::VectorFieldMeta::slot`]), so a single-column segment
    /// keeps the `vector.idx` + `vector.offsets` layout it always had.
    vector_columns: Vec<VectorColumn>,
    knn_segment_summaries: bool,
    /// Vectors kept for `doc_vectors.bin` but not indexed: their dimension
    /// disagreed with the first vector seen for the same field in this
    /// segment. The write API rejects such documents up front; this only
    /// keeps a stray one from failing the whole flush.
    unindexed_vectors: Vec<Vec<f32>>,
    /// See [`text_filter_ignore_above`]. Captured per writer so tests can
    /// override it without touching the process-wide env.
    text_filter_ignore_above: Option<u32>,
    /// Where parsed `Vector` field values are stored (#243). See
    /// [`VectorStoreMode`].
    vector_store_mode: VectorStoreMode,
    /// `doc_vectors.bin` field-name table (sidecar mode only).
    doc_vector_fields: Vec<String>,
    /// How each vector column's posting entries are stored (#210). See
    /// [`VectorQuantizationConfig`].
    vector_quantization: VectorQuantizationConfig,
    /// Optional override for SPFresh LIRE `reassign_radius` (#459, #986).
    vector_reassign_radius: Option<usize>,
    /// `(doc_seq, field_idx, where the vector is buffered)` for each vector
    /// moved to the sidecar, in doc_seq then field order.
    doc_vector_entries: Vec<(u32, u32, VectorRef)>,
    /// Postings of compaction inputs to seed each vector column's index
    /// from, by field name, one group per input (#253). See
    /// [`Self::seed_vector_postings`].
    vector_seeds: HashMap<String, Vec<SeedGroup>>,
    /// When a seeded column is rebuilt from scratch instead (#464). See
    /// [`VectorRebuildTrigger`].
    vector_rebuild_trigger: VectorRebuildTrigger,
    /// Persist each clustered column's radius reference even without
    /// seeds. See [`Self::with_vector_radius_reference`].
    record_radius_reference: bool,
    /// How each column's index was built by `finalize`, for tests and
    /// diagnostics. See [`VectorIndexBuild`].
    vector_index_builds: Arc<Mutex<Vec<VectorIndexBuild>>>,
    profile_vector_compaction: bool,
    /// Chain for `Text` fields without their own (#220).
    default_analyzer: Analyzer,
    /// Per-field chains that differ from `default_analyzer`.
    field_analyzers: HashMap<String, Analyzer>,
    /// Fields indexed with a non-default chain, for the footer.
    analyzed_fields: BTreeMap<String, AnalyzerSpec>,
    /// Whether any `Text` value went through `default_analyzer`.
    default_analyzer_used: bool,
    /// Write per-field postings, norms and statistics, and separate the
    /// positions of consecutive `Text` values (#249). See
    /// [`field_index_enabled`].
    field_index: bool,
    /// Store-only fields (`indexed: false`, #727): their values go to the
    /// doc store and nowhere else.
    unindexed_fields: std::collections::BTreeSet<String>,
    /// Per-field statistics for the footer's `field_index`.
    field_stats: BTreeMap<String, kosha_core::FieldStats>,
    /// Late-interaction bags (#205), written to `multivec.*` at finalize.
    multi_vectors: multivec::MultiVectorBuilder,
    /// Vector fields the namespace schema embeds server-side, with their
    /// model id (#209), recorded in the columns' footer entries.
    embedding_models: BTreeMap<String, String>,
    /// Namespace-wide default vector distance metric (#815).
    default_distance_metric: DistanceMetric,
    /// Per-field vector distance metric overrides (#815).
    distance_metrics: BTreeMap<String, DistanceMetric>,
    /// Per-record zstd for `doc_store.bin` (research #388); `None` writes
    /// the raw layout. See [`DocStoreCompressionMode`].
    doc_store_zstd: Option<DocStoreZstdConfig>,
    /// What `write_doc_store` produced, recorded as
    /// `Footer::doc_store_compression`.
    doc_store_compression_meta: Option<kosha_core::DocStoreCompression>,
    /// Designated time field tracked for `Footer::time_bounds` and
    /// `ManifestEntry::time_bounds` (#702). Defaults to `@timestamp`.
    time_field: String,
    time_min_ms: Option<i64>,
    time_max_ms: Option<i64>,
    time_unparsed: bool,
}

/// Whether new segments get per-field indexes (#249):
/// `KOSHA_FIELD_INDEX`, on unless set to `off` / `0` / `false`. Off writes
/// segments exactly as before #249 (combined index only, no position
/// gaps), e.g. ahead of a rollback to an older binary.
pub fn field_index_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        parse_field_index_enabled(std::env::var("KOSHA_FIELD_INDEX").ok().as_deref())
    })
}

fn parse_field_index_enabled(raw: Option<&str>) -> bool {
    !matches!(
        raw.map(|v| v.trim().to_ascii_lowercase()).as_deref(),
        Some("off" | "0" | "false" | "no")
    )
}

/// Append one occurrence of `key` at `pos` in document `doc_seq` to an
/// in-memory postings map, keeping `inverted_bytes` up to date.
fn push_posting(
    index: &mut HashMap<String, Vec<Posting>>,
    inverted_bytes: &mut usize,
    key: &str,
    doc_seq: u32,
    pos: u32,
) {
    let postings = match index.get_mut(key) {
        Some(postings) => postings,
        None => {
            *inverted_bytes += TERM_ENTRY_OVERHEAD + key.len();
            index.entry(key.to_string()).or_default()
        }
    };
    if let Some(last) = postings.last_mut() {
        if last.doc_id == doc_seq {
            last.term_frequency += 1;
            last.positions.push(pos);
            *inverted_bytes += 4;
            return;
        }
    }
    postings.push(Posting {
        doc_id: doc_seq,
        term_frequency: 1,
        positions: vec![pos],
    });
    *inverted_bytes += POSTING_OVERHEAD + 4;
}

impl SegmentWriter {
    pub fn new(segment_id: SegmentId, output_dir: PathBuf) -> Self {
        let backend = Box::new(LocalStorage::new(output_dir.clone()));
        Self::new_with_backend(segment_id, output_dir, backend)
    }

    /// Create a writer with a custom storage backend (e.g., S3 via kosha-client).
    /// The large files (`doc_store.bin`, posting blobs, `doc_vectors.bin`,
    /// vector and late-interaction indexes) are streamed straight to
    /// `output_dir`, not through `backend`: `backend` must store under
    /// `output_dir` (as `LocalStorage` does).
    pub fn new_with_backend(
        segment_id: SegmentId,
        output_dir: PathBuf,
        backend: Box<dyn StorageBackend>,
    ) -> Self {
        Self {
            segment_id,
            output_dir,
            backend,
            field_lengths: Vec::new(),
            doc_store: None,
            inverted_index: HashMap::new(),
            inverted_bytes: 0,
            peak_inverted_bytes: 0,
            build_memory_bytes: segment_build_memory_bytes(),
            postings_write_version: postings_write_version(),
            two_tier_head_fraction: std::env::var("KOSHA_TWO_TIER_HEAD_FRACTION")
                .ok()
                .and_then(|value| value.parse::<f64>().ok())
                .filter(|&fraction| fraction > 0.0 && fraction < 1.0),
            tier_build_params: Bm25Params::default(),
            posting_blobs_raw: posting_blobs_raw(),
            posting_shard_target_bytes: posting_shards_sized()
                .then_some(POSTING_SHARD_TARGET_BYTES),
            posting_blob_shards: POSTING_BLOB_SHARDS,
            inverted_prefix_index: InvertedPrefixMode::from_env().should_write(false),
            dict_block_target_bytes: DEFAULT_DICT_BLOCK_TARGET_BYTES,
            runs: Vec::new(),
            io_error: None,
            finalized: false,
            term_bloom: None,
            fuzzy_bloom: None,
            total_field_length: 0,
            filter_string: HashMap::new(),
            filter_integer: HashMap::new(),
            filter_float: HashMap::new(),
            filters_write_version: filter_columns::filters_write_version(),
            filter_columns_meta: None,
            vector_columns: Vec::new(),
            knn_segment_summaries: std::env::var("KOSHA_KNN_SEGMENT_SUMMARIES").as_deref()
                == Ok("1"),
            unindexed_vectors: Vec::new(),
            text_filter_ignore_above: text_filter_ignore_above(),
            vector_store_mode: VectorStoreMode::from_env(),
            doc_vector_fields: Vec::new(),
            vector_quantization: VectorQuantizationConfig::from_env().clone(),
            vector_reassign_radius: vector_reassign_radius(),
            doc_vector_entries: Vec::new(),
            vector_seeds: HashMap::new(),
            vector_rebuild_trigger: VectorRebuildTrigger::from_env(),
            record_radius_reference: false,
            vector_index_builds: Arc::new(Mutex::new(Vec::new())),
            profile_vector_compaction: false,
            default_analyzer: Analyzer::new(&AnalyzerSpec::legacy()),
            field_analyzers: HashMap::new(),
            analyzed_fields: BTreeMap::new(),
            default_analyzer_used: false,
            field_index: field_index_enabled(),
            unindexed_fields: Default::default(),
            field_stats: BTreeMap::new(),
            multi_vectors: multivec::MultiVectorBuilder::default(),
            embedding_models: BTreeMap::new(),
            default_distance_metric: DistanceMetric::Cosine,
            distance_metrics: BTreeMap::new(),
            doc_store_zstd: match DocStoreCompressionMode::from_env() {
                DocStoreCompressionMode::Zstd => Some(DocStoreZstdConfig::from_env()),
                DocStoreCompressionMode::Auto | DocStoreCompressionMode::Off => None,
            },
            doc_store_compression_meta: None,
            time_field: kosha_core::analysis::DEFAULT_TIME_FIELD.to_string(),
            time_min_ms: None,
            time_max_ms: None,
            time_unparsed: false,
        }
    }

    /// Track chronological epoch-millisecond bounds for `field` in
    /// `Footer::time_bounds` (#702). Defaults to `@timestamp`.
    pub fn with_time_field(mut self, field: impl Into<String>) -> Self {
        let field = field.into();
        if !field.is_empty() {
            self.time_field = field;
        }
        self
    }

    /// Write a coarse kNN centroid for each indexed vector column (#380).
    pub fn with_knn_segment_summaries(mut self, enabled: bool) -> Self {
        self.knn_segment_summaries = enabled;
        self
    }

    /// Override SPFresh LIRE `reassign_radius` for vector builds in this
    /// writer (#986). Production writers fall back to
    /// `KOSHA_VECTOR_REASSIGN_RADIUS` (or `ClusterIndexConfig`'s default).
    pub fn with_vector_reassign_radius(mut self, radius: usize) -> Self {
        self.vector_reassign_radius = Some(radius.clamp(1, 1024));
        self
    }

    /// Override doc-store compression (research #388): `Some` writes
    /// per-record zstd frames with a dictionary trained on this segment's
    /// records, `None` the raw layout. Production writers follow
    /// `KOSHA_DOC_STORE_COMPRESSION`; see [`DocStoreCompressionMode`].
    /// While compression is on, vectors always go to `doc_vectors.bin`.
    pub fn with_doc_store_zstd(mut self, config: Option<DocStoreZstdConfig>) -> Self {
        self.doc_store_zstd = config;
        self
    }

    /// For merges: keep the inputs' doc-store format. With
    /// `KOSHA_DOC_STORE_COMPRESSION` unset (`auto`), a merge with any
    /// compressed input writes a compressed output, so compaction never
    /// silently undoes the format; `zstd` and `none` decide on their own
    /// (`none` is the way back to the raw layout). Call before adding
    /// documents.
    pub fn inherit_doc_store_compression(self, any_input_compressed: bool) -> Self {
        match DocStoreCompressionMode::from_env() {
            DocStoreCompressionMode::Auto if any_input_compressed => {
                self.with_doc_store_zstd(Some(DocStoreZstdConfig::from_env()))
            }
            _ => self,
        }
    }

    /// Whether this writer compresses `doc_store.bin` (research #388).
    pub fn doc_store_compressed(&self) -> bool {
        self.doc_store_zstd.is_some()
    }

    /// Override v9 blocked dictionary + `inverted.prefix` emission
    /// (`KOSHA_INVERTED_PREFIX_INDEX`).
    pub fn with_inverted_prefix_index(mut self, enabled: bool) -> Self {
        self.inverted_prefix_index = enabled;
        self
    }

    /// Override target uncompressed block size for the blocked dictionary
    /// (defaults to [`DEFAULT_DICT_BLOCK_TARGET_BYTES`]; tests use smaller
    /// blocks to exercise multi-block prefix search and span caching).
    pub fn with_dict_block_target_bytes(mut self, bytes: usize) -> Self {
        self.dict_block_target_bytes = bytes.max(1);
        self
    }

    /// For compaction: keep blocked dictionary format when any input segment
    /// uses it and `KOSHA_INVERTED_PREFIX_INDEX` is `auto`.
    pub fn inherit_inverted_prefix_index(mut self, any_input_blocked: bool) -> Self {
        self.inverted_prefix_index = InvertedPrefixMode::from_env().should_write(any_input_blocked);
        self
    }

    /// Where vectors go: the configured mode, except that a compressed
    /// doc store never takes inline vectors (research #388): JSON floats
    /// would be the bulk of every record and compress poorly.
    fn effective_vector_store_mode(&self) -> VectorStoreMode {
        if self.doc_store_zstd.is_some() {
            VectorStoreMode::Sidecar
        } else {
            self.vector_store_mode
        }
    }

    /// Override whether this writer builds per-field indexes (#249).
    /// Production writers use `KOSHA_FIELD_INDEX`; see
    /// [`field_index_enabled`].
    pub fn with_field_index(mut self, enabled: bool) -> Self {
        self.field_index = enabled;
        self
    }

    /// Analyze `Text` fields with `config` (the namespace schema's
    /// analyzers, #220) instead of the default `standard` chain. The chains
    /// actually used are recorded in the footer, and queries are analyzed
    /// with them, so this never affects how other segments are searched.
    pub fn with_analysis(mut self, config: &AnalysisConfig) -> Self {
        self.default_analyzer = Analyzer::new(&config.default);
        self.field_analyzers = config
            .fields
            .iter()
            .filter(|(_, spec)| **spec != config.default)
            .map(|(name, spec)| (name.clone(), Analyzer::new(spec)))
            .collect();
        self.embedding_models = config.embedding_models.clone();
        self.default_distance_metric = config.default_distance_metric;
        self.distance_metrics = config.distance_metrics.clone();
        self.unindexed_fields = config.unindexed.clone();
        self
    }

    /// Set the default vector distance metric for columns without a per-field
    /// override (#815).
    pub fn with_default_distance_metric(mut self, metric: DistanceMetric) -> Self {
        self.default_distance_metric = metric;
        self
    }

    /// Set the vector distance metric for `field` (#815).
    pub fn with_distance_metric(
        mut self,
        field: impl Into<String>,
        metric: DistanceMetric,
    ) -> Self {
        self.distance_metrics.insert(field.into(), metric);
        self
    }

    fn distance_metric_for(&self, field: &str) -> DistanceMetric {
        self.distance_metrics
            .get(field)
            .copied()
            .unwrap_or(self.default_distance_metric)
    }

    /// Whether `name` is a store-only field (#727), directly or as the
    /// `x.keyword` / `x.raw` view or nested path of one.
    fn is_store_only(&self, name: &str) -> bool {
        kosha_core::analysis::is_store_only_path(&self.unindexed_fields, name)
    }

    /// The footer's `analysis`: `None` when every `Text` value went
    /// through the legacy chain, which keeps default segments
    /// byte-identical to those written before analyzers existed.
    fn segment_analysis(&self) -> Option<SegmentAnalysis> {
        if self.default_analyzer.spec().is_legacy() && self.analyzed_fields.is_empty() {
            return None;
        }
        Some(SegmentAnalysis {
            default: self.default_analyzer.spec().clone(),
            fields: self.analyzed_fields.clone(),
            default_used: self.default_analyzer_used,
        })
    }

    /// Override the in-memory postings budget before a sorted run is spilled
    /// to disk (#242). Production writers use
    /// `KOSHA_SEGMENT_BUILD_MEMORY_BYTES`; see [`segment_build_memory_bytes`].
    pub fn with_build_memory_bytes(mut self, bytes: usize) -> Self {
        self.build_memory_bytes = bytes.max(1);
        self
    }

    /// Override the inverted-index version (tests, benches and mixed-version
    /// fixtures in other crates; production uses
    /// `KOSHA_POSTINGS_WRITE_VERSION`). Accepts 4, 5, 6 or 7.
    #[doc(hidden)]
    pub fn with_postings_write_version(mut self, version: u32) -> Self {
        assert!(
            matches!(
                version,
                SPLIT_INVERTED_VERSION
                    | SKIP_SPLIT_INVERTED_VERSION
                    | BITPACKED_SKIP_SPLIT_INVERTED_VERSION
                    | PACKED_POSITIONS_INVERTED_VERSION
            ),
            "unsupported postings write version {version}"
        );
        self.postings_write_version = version;
        self
    }

    /// Override whether posting shards are written raw (#245). Production
    /// writers use `KOSHA_POSTINGS_RAW_BLOBS`; see [`posting_blobs_raw`].
    pub fn with_raw_posting_blobs(mut self, raw: bool) -> Self {
        self.posting_blobs_raw = raw;
        self
    }

    /// Override whether the posting shard count is sized to the segment.
    /// Production writers use `KOSHA_POSTING_SHARD_LAYOUT`; see
    /// [`posting_shards_sized`].
    pub fn with_sized_posting_shards(mut self, sized: bool) -> Self {
        self.posting_shard_target_bytes = sized.then_some(POSTING_SHARD_TARGET_BYTES);
        self
    }

    /// Force all postings into a single `postings-000.bin` shard (#703).
    /// Used for transient unindexed-tail segments so strong searches create
    /// one posting file instead of 256 on disk.
    pub fn with_single_posting_shard(mut self) -> Self {
        self.posting_shard_target_bytes = Some(u64::MAX);
        self
    }

    /// Sized shards with another per-shard target, so tests reach every
    /// shard count without writing hundreds of MiB.
    #[cfg(test)]
    fn with_posting_shard_target_bytes(mut self, target: u64) -> Self {
        self.posting_shard_target_bytes = Some(target);
        self
    }

    #[doc(hidden)]
    pub fn with_two_tier_head_fraction(mut self, fraction: f64) -> Self {
        assert!(fraction > 0.0 && fraction < 1.0);
        self.two_tier_head_fraction = Some(fraction);
        self
    }

    /// Override the filter index format (#244): `1` writes `filters.bin`,
    /// `2` the columnar `filters.toc` + `filters-NNN.col`. Production
    /// writers use `KOSHA_FILTERS_WRITE_VERSION`; see
    /// [`filter_columns::filters_write_version`].
    pub fn with_filters_write_version(mut self, version: u32) -> Self {
        self.filters_write_version = version;
        self
    }

    /// Override where this writer stores parsed vector values (#243).
    /// Production writers use `KOSHA_VECTOR_STORE`; see [`VectorStoreMode`].
    pub fn with_vector_store_mode(mut self, mode: VectorStoreMode) -> Self {
        self.vector_store_mode = mode;
        self
    }

    /// Override how this writer stores vector posting entries (#210).
    /// Production writers use `KOSHA_VECTOR_QUANTIZATION` and
    /// `KOSHA_VECTOR_QUANTIZATION_FIELDS`; see [`VectorQuantizationConfig`].
    pub fn with_vector_quantization(mut self, config: VectorQuantizationConfig) -> Self {
        self.vector_quantization = config;
        self
    }

    /// Seed `field`'s vector index with existing postings instead of
    /// clustering its vectors from scratch (#253). Compaction calls this
    /// once per input segment with that input's postings, `doc_seqs`
    /// already remapped to this writer's doc_seqs (see
    /// [`SegmentReader::vector_posting_layout`]).
    ///
    /// The vectors themselves still come from [`Self::add_document`]:
    /// `doc_vectors.bin` needs them anyway, and the exact values are what
    /// an i8 column requantizes from and what radii are computed from. A
    /// seed only says which documents share a posting and where its
    /// centroid is. At `finalize` the largest input's postings seed the
    /// column's index
    /// ([`kosha_vector_spfresh::ClusterIndex::from_postings`]), every other
    /// input's postings — and vectors no seed covers — are absorbed into
    /// them ([`kosha_vector_spfresh::ClusterIndex::absorb_postings`]), and
    /// LIRE's split / merge / reassign repairs the postings that changed.
    /// If most of a column's vectors are not covered, or a seed's
    /// dimension disagrees with the column, the column is clustered from
    /// scratch as usual. Seeds are ignored when
    /// `KOSHA_VECTOR_WRITE_VERSION=1` (flat, unclustered).
    pub fn seed_vector_postings(
        &mut self,
        field: &str,
        postings: impl IntoIterator<Item = VectorSeedPosting>,
    ) {
        self.seed_vector_postings_with_reference(field, postings, None);
    }

    /// [`Self::seed_vector_postings`], plus the radius reference the
    /// input's column carried (`VectorFieldMeta::radius_reference`, #464).
    /// If this input's postings are adopted, the output column inherits
    /// the reference, so radius inflation is measured against the last
    /// from-scratch build rather than against the previous compaction.
    pub fn seed_vector_postings_with_reference(
        &mut self,
        field: &str,
        postings: impl IntoIterator<Item = VectorSeedPosting>,
        reference: Option<VectorRadiusReference>,
    ) {
        self.vector_seeds
            .entry(field.to_string())
            .or_default()
            .push(SeedGroup {
                postings: postings.into_iter().collect(),
                reference,
            });
    }

    /// Override when seeded vector columns are rebuilt from scratch
    /// (#464). Production writers use `KOSHA_VECTOR_REBUILD_*`; see
    /// [`VectorRebuildTrigger`].
    pub fn with_vector_rebuild_trigger(mut self, trigger: VectorRebuildTrigger) -> Self {
        self.vector_rebuild_trigger = trigger;
        self
    }

    /// Write `VectorFieldMeta::radius_reference` for every clustered
    /// column, seeded or not (#464). Compaction sets it, so an output
    /// clustered from scratch (no input big enough to seed from, or
    /// `KOSHA_VECTOR_COMPACTION=rebuild`) is the baseline its next LIRE
    /// merge measures against. Seeded columns always write one.
    pub fn with_vector_radius_reference(mut self, record: bool) -> Self {
        self.record_radius_reference = record;
        self
    }

    /// A handle to how `finalize` built each vector column's index — read
    /// it after `finalize` (which consumes the writer).
    pub fn vector_index_builds(&self) -> Arc<Mutex<Vec<VectorIndexBuild>>> {
        Arc::clone(&self.vector_index_builds)
    }

    /// Measure how much of the output has the same membership as an input
    /// posting. This is opt-in to keep comparison work off the write path.
    pub fn with_vector_compaction_profile(mut self) -> Self {
        self.profile_vector_compaction = true;
        self
    }

    /// Override the `Text` → filter-column cap for this writer (`None`
    /// disables it). Production writers use the
    /// `KOSHA_TEXT_FILTER_IGNORE_ABOVE` default; see
    /// [`text_filter_ignore_above`].
    pub fn with_text_filter_ignore_above(mut self, cap: Option<u32>) -> Self {
        self.text_filter_ignore_above = cap;
        self
    }

    pub fn add_document(&mut self, doc_id: DocumentId, fields: Vec<Field>) {
        self.add_document_with_vectors(doc_id, fields, Vec::new());
    }

    /// Recursive-graph-bisection order (#385) for `docs`, documents about
    /// to be added to this writer: `order[new] = old`, `old` indexing
    /// `docs`. Terms come from this writer's own analyzers, so they are the
    /// terms the documents' postings will hold. Adding `docs` in this order
    /// is all reordering takes: every `doc_seq`-keyed structure follows the
    /// add order. See [`reorder`].
    pub fn bp_order<'a, I>(&self, docs: I, config: &BpConfig) -> Vec<u32>
    where
        I: IntoIterator<Item = &'a [Field]>,
    {
        let mut forward = reorder::ForwardIndex::new();
        let mut terms: Vec<String> = Vec::new();
        for fields in docs {
            terms.clear();
            for field in fields {
                if field.field_type != FieldType::Text {
                    continue;
                }
                let analyzer = self
                    .field_analyzers
                    .get(&field.name)
                    .unwrap_or(&self.default_analyzer);
                terms.extend(analyzer.analyze(&field.value));
            }
            forward.push_doc(terms.iter());
        }
        forward.bp_order(config)
    }

    /// Posting order (#456, research) for `docs`, documents about to be
    /// added to this writer: clusters their `field` vectors exactly as
    /// `finalize` would, then numbers documents posting by posting, so each
    /// posting covers one contiguous `doc_seq` range. Documents without a
    /// usable `field` vector (absent, empty, or of another dimension than
    /// the first) go last, in their input order.
    ///
    /// Add `docs` in [`PostingOrder::order`] and pass
    /// [`PostingOrder::seeds`] to [`Self::seed_vector_postings`] for
    /// `field`: `finalize` then adopts these postings instead of
    /// clustering a second time (an input order change would give
    /// different postings). Its rebalance may still split or merge a few,
    /// which then cover more than one range. Other vector columns are
    /// clustered as usual and gain nothing: one segment has one order.
    /// The segment format is unchanged. `None` when no document has a
    /// usable vector, clustering fails, or vector write version 1 (a flat
    /// index, no postings) is in effect; keep the input order then.
    pub fn posting_order<'a, I>(&self, docs: I, field: &str) -> Option<PostingOrder>
    where
        I: IntoIterator<Item = &'a [Field]>,
    {
        // Vector write version 1 writes a flat index with no postings.
        if vector_write_version() == 1 {
            return None;
        }
        let mut dim = None;
        let mut vectors: Vec<(u32, Vec<f32>)> = Vec::new();
        let mut rest: Vec<u32> = Vec::new();
        for (i, fields) in docs.into_iter().enumerate() {
            let vector = fields
                .iter()
                .filter(|f| f.field_type == FieldType::Vector && f.name == field)
                .find_map(|f| serde_json::from_str::<Vec<f32>>(&f.value).ok())
                .filter(|v| !v.is_empty() && *dim.get_or_insert(v.len()) == v.len());
            match vector {
                Some(mut v) => {
                    if vector_write_version() >= 3 {
                        kosha_vector_spfresh::normalize_in_place(&mut v);
                    }
                    vectors.push((i as u32, v));
                }
                None => rest.push(i as u32),
            }
        }
        let dim = dim?;
        if vectors.is_empty() {
            return None;
        }
        let len = vectors.len();
        let index = kosha_vector_spfresh::ClusterIndex::build_owned(
            vectors,
            vector_cluster_config_with(dim, self.vector_reassign_radius),
        )
        .ok()?;
        let base = self.field_lengths.len() as u32;
        let mut order = Vec::with_capacity(len + rest.len());
        let mut seeds = Vec::new();
        for posting in index.into_snapshot() {
            let mut members: Vec<u32> = posting.entries.iter().map(|(id, _)| *id).collect();
            members.sort_unstable();
            let first = base + order.len() as u32;
            order.extend_from_slice(&members);
            seeds.push(VectorSeedPosting {
                centroid: posting.centroid,
                doc_seqs: (first..first + members.len() as u32).collect(),
                dropped: 0,
            });
        }
        order.extend(rest);
        Some(PostingOrder { order, seeds })
    }

    /// [`Self::add_document`] with some `Vector` fields' values supplied
    /// already parsed, as `(index into fields, vector)`. Compaction uses
    /// this with [`SegmentReader::iter_doc_records_raw`] so sidecar vectors
    /// pass through as f32 instead of being printed to JSON by the reader
    /// and parsed back here (#242). A supplied vector is used as is, so it
    /// stays bit-identical; the field's own value is ignored, and may be
    /// the empty sidecar placeholder. If the vector ends up stored inline
    /// (`KOSHA_VECTOR_STORE=inline`, or an empty vector) and the field's
    /// value is empty, the writer fills in its JSON, exactly as
    /// `SegmentReader::doc_record_full` would have.
    pub fn add_document_with_vectors(
        &mut self,
        doc_id: DocumentId,
        mut fields: Vec<Field>,
        mut vectors: Vec<(usize, Vec<f32>)>,
    ) {
        let doc_seq = self.field_lengths.len() as u32;
        let mut field_length: u32 = 0;
        // Vector fields whose value moves to `doc_vectors.bin` (#243); their
        // doc-store value is blanked after the loop below.
        let mut moved_to_sidecar: Vec<usize> = Vec::new();
        // Supplied vectors stored inline in place of an empty value:
        // `(field index, where it was buffered)`; `None` for an empty
        // vector, which is never buffered.
        let mut needs_json: Vec<(usize, Option<VectorRef>)> = Vec::new();
        let mut store_only_vectors: Vec<(usize, Vec<f32>)> = Vec::new();
        // Position of the next `Text` value's first token (#249): each
        // value starts `position_gap` past the previous one's last token,
        // so no phrase spans two values. Always 0 without a field index.
        let mut position_base: u32 = 0;
        // This document's token count per indexed field, in first-seen
        // order (a field may occur more than once).
        let mut doc_field_lengths: Vec<(usize, u32)> = Vec::new();

        for (index, field) in fields.iter().enumerate() {
            if !self.unindexed_fields.is_empty() && self.is_store_only(&field.name) {
                // A vector handed over apart from its (blanked) value, as
                // compaction does, is kept inline: nothing indexes it.
                if field.field_type == FieldType::Vector && field.value.is_empty() {
                    if let Some((_, vec)) = vectors.iter_mut().find(|(i, _)| *i == index) {
                        store_only_vectors.push((index, std::mem::take(vec)));
                    }
                }
                continue;
            }
            if field.field_type == FieldType::Text {
                let analyzer = match self.field_analyzers.get(&field.name) {
                    Some(analyzer) => {
                        if !self.analyzed_fields.contains_key(&field.name) {
                            self.analyzed_fields
                                .insert(field.name.clone(), analyzer.spec().clone());
                        }
                        analyzer
                    }
                    None => {
                        self.default_analyzer_used = true;
                        &self.default_analyzer
                    }
                };
                let tokens = analyzer.analyze_with_positions(&field.value);
                // Expanding filters (such as `edge_ngram`, #945) emit multiple
                // terms at the same position for one input word. Count unique
                // positions so BM25 length normalization reflects real words
                // instead of inflating `dl` / `avgdl` by the gram count.
                let token_count = if analyzer.has_expanding_filters() {
                    let mut count = 0u32;
                    let mut prev_pos: Option<u32> = None;
                    for &(_, pos) in &tokens {
                        if prev_pos != Some(pos) {
                            count += 1;
                            prev_pos = Some(pos);
                        }
                    }
                    count
                } else {
                    tokens.len() as u32
                };
                field_length += token_count;
                let per_field = self.field_index
                    && !tokens.is_empty()
                    && kosha_core::fields::is_indexable_field_name(&field.name);
                let field_prefix = if per_field {
                    let slot = match doc_field_lengths
                        .iter()
                        .position(|&(i, _)| fields[i].name == field.name)
                    {
                        Some(slot) => slot,
                        None => {
                            doc_field_lengths.push((index, 0));
                            doc_field_lengths.len() - 1
                        }
                    };
                    doc_field_lengths[slot].1 += token_count;
                    kosha_core::fields::field_term_key(&field.name, "")
                } else {
                    String::new()
                };
                let mut field_key = field_prefix.clone();
                let mut last_pos = 0u32;
                for (token, pos) in &tokens {
                    let pos = position_base.saturating_add(*pos);
                    last_pos = pos;
                    push_posting(
                        &mut self.inverted_index,
                        &mut self.inverted_bytes,
                        token,
                        doc_seq,
                        pos,
                    );
                    if per_field {
                        field_key.truncate(field_prefix.len());
                        field_key.push_str(token);
                        push_posting(
                            &mut self.inverted_index,
                            &mut self.inverted_bytes,
                            &field_key,
                            doc_seq,
                            pos,
                        );
                    }
                }
                if self.field_index && !tokens.is_empty() {
                    position_base = last_pos
                        .saturating_add(1)
                        .saturating_add(kosha_core::fields::DEFAULT_POSITION_GAP);
                }
            }
            if field.name == self.time_field {
                let parsed = match field.field_type {
                    FieldType::Integer => field.value.trim().parse::<i64>().ok(),
                    FieldType::Date | FieldType::Keyword | FieldType::Text => {
                        kosha_core::datetime::parse_epoch_millis(&field.value)
                            .or_else(|| field.value.trim().parse::<i64>().ok())
                    }
                    _ => None,
                };
                match parsed {
                    Some(ms) => {
                        self.time_min_ms = Some(self.time_min_ms.map_or(ms, |cur| cur.min(ms)));
                        self.time_max_ms = Some(self.time_max_ms.map_or(ms, |cur| cur.max(ms)));
                    }
                    None => {
                        self.time_unparsed = true;
                    }
                }
            }
            match field.field_type {
                FieldType::Keyword | FieldType::Uuid | FieldType::Boolean | FieldType::Date => {
                    self.filter_string
                        .entry(field.name.clone())
                        .or_default()
                        .push((doc_seq, field.value.clone()));
                    if field.field_type == FieldType::Keyword {
                        self.add_nested_columns(doc_seq, field);
                    }
                }
                FieldType::GeoPoint => {
                    // One canonical "lat,lon" entry per point (#212): what
                    // `geo_distance` and geo decays read. The stored value
                    // keeps whatever form the client sent. A value that is
                    // not a valid point is not indexed, as an unparseable
                    // Integer is not.
                    if let Some((lat, lon)) = kosha_core::rank::parse_geo_str(&field.value) {
                        self.filter_string
                            .entry(field.name.clone())
                            .or_default()
                            .push((doc_seq, kosha_core::rank::canonical_geo(lat, lon)));
                    }
                }
                FieldType::SparseVector => {
                    // Each non-zero dimension is a filter term, so
                    // `sparse_knn` finds its candidates with a terms
                    // filter; scoring reads the stored vector.
                    if let Ok(sparse) =
                        serde_json::from_str::<kosha_core::SparseVector>(&field.value)
                    {
                        let column = self.filter_string.entry(field.name.clone()).or_default();
                        for (index, value) in sparse.indices.iter().zip(&sparse.values) {
                            if *value != 0.0 {
                                column.push((doc_seq, index.to_string()));
                            }
                        }
                    }
                }
                // A `Uint` is an `Integer` by the time it is written (#825);
                // one handed over directly is indexed as the same column.
                FieldType::Integer | FieldType::Uint => {
                    if let Ok(v) = field.value.parse::<i64>() {
                        self.filter_integer
                            .entry(field.name.clone())
                            .or_default()
                            .push((doc_seq, v));
                    }
                }
                // Stored only (#825): no filter column, nothing to tokenize.
                FieldType::Bytes => {}
                FieldType::Float => {
                    if let Ok(v) = field.value.parse::<f64>() {
                        self.filter_float
                            .entry(field.name.clone())
                            .or_default()
                            .push((doc_seq, v));
                    }
                }
                FieldType::Text => {
                    // Clients map every JSON string to `Text` (there is no
                    // schema), so short Text values — ids, statuses, paths —
                    // are what production term filters run against and must
                    // stay filterable. Long ones are prose bodies nobody
                    // exact-matches; copying them made `filters.bin` and the
                    // footer blooms a second copy of the corpus (#243).
                    if text_value_within_cap(&field.value, self.text_filter_ignore_above) {
                        self.filter_string
                            .entry(field.name.clone())
                            .or_default()
                            .push((doc_seq, field.value.clone()));
                    }
                }
                FieldType::Vector => {
                    let supplied = vectors
                        .iter_mut()
                        .find(|(i, _)| *i == index)
                        .map(|(_, v)| std::mem::take(v));
                    let was_supplied = supplied.is_some();
                    let parsed = match supplied {
                        Some(vec) => Some(vec),
                        None => serde_json::from_str::<Vec<f32>>(&field.value).ok(),
                    };
                    if let Some(vec) = parsed {
                        // An empty vector has nothing to index (and no
                        // dimension to agree with); it stays inline.
                        if vec.is_empty() {
                            if was_supplied && field.value.is_empty() {
                                needs_json.push((index, None));
                            }
                            continue;
                        }
                        let location = self.buffer_vector(&field.name, doc_seq, vec);
                        // An empty value is the sidecar placeholder; a
                        // literal `[]` would be indistinguishable from it
                        // once blanked, so it stays inline (above).
                        if self.effective_vector_store_mode() == VectorStoreMode::Sidecar {
                            let field_idx = match self
                                .doc_vector_fields
                                .iter()
                                .position(|name| name == &field.name)
                            {
                                Some(i) => i,
                                None => {
                                    self.doc_vector_fields.push(field.name.clone());
                                    self.doc_vector_fields.len() - 1
                                }
                            };
                            self.doc_vector_entries
                                .push((doc_seq, field_idx as u32, location));
                            moved_to_sidecar.push(index);
                        } else if was_supplied && field.value.is_empty() {
                            needs_json.push((index, Some(location)));
                        }
                    } else if let Some(bag) = multivec::parse_bag(&field.value) {
                        // A bag of token vectors (#205): indexed for late
                        // interaction, and kept inline in the doc store.
                        if !self.multi_vectors.add(doc_seq, &field.name, &bag) {
                            eprintln!(
                                "WARN: late-interaction field '{}' of {:?}: token dimension {} \
                                 differs from earlier documents in this segment — stored, \
                                 not indexed",
                                field.name,
                                doc_id.0,
                                bag[0].len()
                            );
                        }
                    }
                    // Unparseable values stay inline as given: nothing
                    // indexes them, but the stored document is lossless.
                }
            }
        }
        // Norms: one posting per field this document has, whose term
        // frequency is the field's length (#249).
        for &(index, length) in &doc_field_lengths {
            let name = &fields[index].name;
            let norms = kosha_core::fields::field_norms_key(name);
            let postings = match self.inverted_index.get_mut(&norms) {
                Some(postings) => postings,
                None => {
                    self.inverted_bytes += TERM_ENTRY_OVERHEAD + norms.len();
                    self.inverted_index.entry(norms).or_default()
                }
            };
            postings.push(Posting {
                doc_id: doc_seq,
                term_frequency: length,
                positions: Vec::new(),
            });
            self.inverted_bytes += POSTING_OVERHEAD;
            let stats = self.field_stats.entry(name.clone()).or_default();
            stats.doc_count += 1;
            stats.total_length += length as u64;
        }
        for index in moved_to_sidecar {
            fields[index].value.clear();
        }
        for (index, vector) in store_only_vectors {
            match serde_json::to_string(&vector) {
                Ok(json) => fields[index].value = json,
                Err(e) => {
                    self.io_error.get_or_insert(e.into());
                }
            }
        }
        for (index, location) in needs_json {
            let vector = location.map_or(&[][..], |location| self.buffered_vector(location));
            match serde_json::to_string(vector) {
                Ok(json) => fields[index].value = json,
                Err(e) => {
                    self.io_error.get_or_insert(e.into());
                }
            }
        }

        self.total_field_length += field_length as u64;
        self.field_lengths.push(field_length);
        self.peak_inverted_bytes = self.peak_inverted_bytes.max(self.inverted_bytes);
        if self.io_error.is_some() {
            return;
        }
        let record = DocRecord {
            doc_id,
            doc_seq,
            field_length,
            fields,
        };
        let streamed = self.doc_store_sink().and_then(|sink| sink.append(&record));
        if let Err(e) = streamed {
            self.io_error = Some(e);
            return;
        }
        if self.inverted_bytes > self.build_memory_bytes {
            if let Err(e) = self.spill_run() {
                self.io_error = Some(e);
            }
        }
    }

    /// Index a nested container's leaves under their dotted paths (#206).
    ///
    /// Filter columns only: the doc store keeps the container as sent, so
    /// `_source` round-trips it, and the container's own column entry is
    /// unchanged. Nothing is written for a value that is not a container.
    /// See `kosha_core::nested` for the per-path encoding.
    fn add_nested_columns(&mut self, doc_seq: u32, field: &Field) {
        for (path, column) in kosha_core::nested::flatten_container(&field.name, &field.value) {
            match column {
                kosha_core::nested::NestedColumn::Text(value) => {
                    self.filter_string
                        .entry(path)
                        .or_default()
                        .push((doc_seq, value));
                }
                kosha_core::nested::NestedColumn::Numbers(values) => {
                    let entries = self.filter_float.entry(path).or_default();
                    entries.extend(values.into_iter().map(|v| (doc_seq, v)));
                }
            }
        }
    }

    /// Buffer one parsed vector under its field's column (#204), creating
    /// the column on first sight. A vector whose dimension differs from the
    /// column's is kept for the doc store but not indexed — one bad
    /// document must not fail the whole flush (the write API rejects it
    /// before it gets here; see `kosha_write`).
    fn buffer_vector(&mut self, field: &str, doc_seq: u32, vec: Vec<f32>) -> VectorRef {
        let column = match self.vector_columns.iter().position(|c| c.name == field) {
            Some(i) => i,
            None => {
                self.vector_columns.push(VectorColumn {
                    name: field.to_string(),
                    dim: vec.len(),
                    vectors: Vec::new(),
                });
                self.vector_columns.len() - 1
            }
        };
        let col = &mut self.vector_columns[column];
        if col.dim != vec.len() {
            eprintln!(
                "WARN: segment {}: vector field '{field}' of doc_seq {doc_seq} has {} dims, \
                 the field's index has {} — stored but not indexed",
                self.segment_id.0,
                vec.len(),
                col.dim
            );
            self.unindexed_vectors.push(vec);
            return VectorRef::Unindexed(self.unindexed_vectors.len() as u32 - 1);
        }
        col.vectors.push((doc_seq, vec));
        VectorRef::Column(column as u32, col.vectors.len() as u32 - 1)
    }

    /// The buffered vector `location` points at.
    fn buffered_vector(&self, location: VectorRef) -> &[f32] {
        match location {
            VectorRef::Column(c, i) => &self.vector_columns[c as usize].vectors[i as usize].1,
            VectorRef::Unindexed(i) => &self.unindexed_vectors[i as usize],
        }
    }

    /// Vectors buffered so far that were not indexed because of a
    /// dimension mismatch within their field.
    pub fn unindexed_vector_count(&self) -> usize {
        self.unindexed_vectors.len()
    }

    /// Number of sorted posting runs spilled so far.
    pub fn spilled_runs(&self) -> usize {
        self.runs.len()
    }

    /// Highest approximate in-memory postings size this writer reached.
    pub fn peak_inverted_bytes(&self) -> usize {
        self.peak_inverted_bytes
    }

    /// Scratch directory for this build's partial files, inside the output
    /// directory so every rename into place stays on one filesystem.
    fn build_dir(&self) -> PathBuf {
        self.output_dir.join(BUILD_DIR)
    }

    /// Writes the segment file `name` under `output_dir` by streaming
    /// `fill` into a temp file renamed into place (`atomic_write_with`, what
    /// `LocalStorage::write` does with a whole buffer): the bytes are the
    /// same, but the file is never held in memory whole.
    fn write_streamed<T>(
        &self,
        name: &str,
        fill: impl FnOnce(&mut std::io::BufWriter<fs::File>) -> Result<T, KoshaError>,
    ) -> Result<T, KoshaError> {
        let (mut value, mut failed) = (None, None);
        let written = kosha_core::atomic_write_with(&self.output_dir.join(name), |tmp| {
            let mut out = std::io::BufWriter::new(fs::File::create(tmp)?);
            match fill(&mut out) {
                Ok(v) => value = Some(v),
                Err(e) => {
                    failed = Some(e);
                    return Err(std::io::Error::other("streamed write failed"));
                }
            }
            out.into_inner().map_err(|e| e.into_error())?;
            Ok(())
        });
        // `fill`'s own error, not the placeholder it was carried out by.
        if let Some(e) = failed {
            return Err(e);
        }
        written?;
        Ok(value.expect("fill succeeded"))
    }

    fn doc_store_sink(&mut self) -> Result<&mut DocStoreSink, KoshaError> {
        if self.doc_store.is_none() {
            let dir = self.build_dir();
            fs::create_dir_all(&dir)?;
            self.doc_store = Some(DocStoreSink::create(dir.join("doc_store.bin"))?);
        }
        Ok(self.doc_store.as_mut().unwrap())
    }

    /// Write the in-memory postings to a sorted run file and free them.
    /// Runs hold contiguous, increasing doc_seq ranges, so a term's
    /// postings across runs are merged by concatenating in run order.
    fn spill_run(&mut self) -> Result<(), KoshaError> {
        if self.inverted_index.is_empty() {
            return Ok(());
        }
        let dir = self.build_dir();
        fs::create_dir_all(&dir)?;
        let path = dir.join(format!("run-{:05}", self.runs.len()));
        let mut terms: Vec<(String, Vec<Posting>)> = std::mem::take(&mut self.inverted_index)
            .into_iter()
            .collect();
        terms.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut out = std::io::BufWriter::new(fs::File::create(&path)?);
        for (term, postings) in &terms {
            write_run_entry(&mut out, term, postings)?;
        }
        std::io::Write::flush(&mut out)?;
        self.runs.push(path);
        self.inverted_bytes = 0;
        Ok(())
    }

    pub fn finalize(mut self, bm25_params: Bm25Params) -> Result<Footer, KoshaError> {
        if let Some(e) = self.io_error.take() {
            return Err(e);
        }
        self.backend.create_dir_all("")?;
        self.write_doc_store()?;
        self.write_doc_vectors()?;
        if self.two_tier_head_fraction.is_some() {
            self.posting_blobs_raw = true;
            self.tier_build_params = bm25_params.clone();
        }
        self.write_inverted_index()?;
        self.write_filters()?;
        let vector_fields = match vector_write_version() {
            1 => self.write_vectors()?,
            _ => self.write_vectors_v2()?,
        };
        let multi_vectors = self.multi_vectors.write(&self.output_dir)?;
        let footer = self.write_footer(bm25_params, vector_fields, multi_vectors)?;
        let _ = fs::remove_dir_all(self.build_dir());
        self.finalized = true;
        Ok(footer)
    }

    /// Finishes `doc_store.bin` (unchanged byte layout) and writes
    /// `doc_store.offsets` — a sidecar sized to `doc_count`, not content
    /// size, that lets `SegmentReader` open a segment without parsing every
    /// document's full field content into memory (see `DocStoreAccess`).
    /// Records were streamed to disk by `add_document` (#242); this patches
    /// the leading doc count and moves the file into place.
    fn write_doc_store(&mut self) -> Result<(), KoshaError> {
        let doc_count = self.field_lengths.len() as u32;
        let sink = match self.doc_store.take() {
            Some(sink) => sink,
            // No documents: the same 4-byte files as before.
            None => {
                self.backend
                    .write("doc_store.bin", &doc_count.to_le_bytes())?;
                self.backend
                    .write("doc_store.offsets", &doc_count.to_le_bytes())?;
                return Ok(());
            }
        };
        let (path, offsets) = sink.finish(doc_count)?;
        let (path, offsets) = match self.doc_store_zstd {
            None => (path, offsets),
            Some(config) => {
                let out = self.build_dir().join("doc_store.zst");
                let (offsets, meta) = compress_doc_store(&path, &out, &offsets, config)?;
                let _ = fs::remove_file(&path);
                self.doc_store_compression_meta = Some(meta);
                (out, offsets)
            }
        };
        fs::rename(&path, self.output_dir.join("doc_store.bin"))?;
        self.backend.write("doc_store.offsets", &offsets)?;
        Ok(())
    }

    /// Write `doc_vectors.bin` (#243) when any vector was moved out of the
    /// doc store. See [`DocVectors`] for the layout.
    fn write_doc_vectors(&self) -> Result<(), KoshaError> {
        if self.doc_vector_entries.is_empty() {
            return Ok(());
        }
        // Streamed: the file is one more copy of every buffered vector.
        self.write_streamed(DOC_VECTORS_FILE, |out| {
            out.write_all(&DOC_VECTORS_MAGIC.to_le_bytes())?;
            out.write_all(&(self.doc_vector_fields.len() as u32).to_le_bytes())?;
            for name in &self.doc_vector_fields {
                out.write_all(&(name.len() as u32).to_le_bytes())?;
                out.write_all(name.as_bytes())?;
            }
            out.write_all(&(self.doc_vector_entries.len() as u32).to_le_bytes())?;
            for &(doc_seq, field_idx, v) in &self.doc_vector_entries {
                out.write_all(&doc_seq.to_le_bytes())?;
                out.write_all(&field_idx.to_le_bytes())?;
                out.write_all(&(self.buffered_vector(v).len() as u32).to_le_bytes())?;
            }
            for &(_, _, v) in &self.doc_vector_entries {
                for x in self.buffered_vector(v) {
                    out.write_all(&x.to_le_bytes())?;
                }
            }
            Ok(())
        })
    }

    /// Write `inverted.idx` in the v3 table-of-contents layout (see
    /// [`LazyInvertedIndex`] for the format and why it exists). The legacy
    /// v1 stream layout and inline v2 layout are still readable for
    /// segments already on disk/S3.
    fn write_inverted_index(&mut self) -> Result<(), KoshaError> {
        // Every spilled run plus what's still in memory, merged in term
        // order. Sorted term order is load-bearing: the reader
        // binary-searches the term table (see `LazyInvertedIndex::find`).
        // Memory: the term table plus a bounded per-term encoder; a term's
        // postings stream from the runs into it and are never all resident,
        // however many documents contain the term (#242).
        let mut sources: Vec<PostingSource> = Vec::with_capacity(self.runs.len() + 1);
        for path in &self.runs {
            sources.push(PostingSource::Run(RunReader::open(path)?));
        }
        let mut in_memory: Vec<(String, Vec<Posting>)> = std::mem::take(&mut self.inverted_index)
            .into_iter()
            .collect();
        in_memory.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        sources.push(PostingSource::memory(in_memory));
        self.inverted_bytes = 0;

        // Postings go straight to one raw file per shard; query nodes can
        // then hydrate just the TOC (`inverted.idx`) plus the query-term
        // shard(s), not every term's postings in the segment.
        let build_dir = self.build_dir();
        fs::create_dir_all(&build_dir)?;
        let mut blobs: Vec<Option<std::io::BufWriter<fs::File>>> =
            (0..POSTING_BLOB_SHARDS).map(|_| None).collect();
        let mut blob_lens: Vec<u64> = vec![0; POSTING_BLOB_SHARDS];
        let mut pool: Vec<u8> = Vec::new();
        let mut entries = Vec::new();
        let fraction = self.two_tier_head_fraction;
        let write_version = fraction.map_or(self.postings_write_version, |_| {
            TIERED_SPLIT_INVERTED_VERSION
        });
        let mut tier_metadata = Vec::new();
        let mut tail_output = None;
        let mut tail_offset = 0u64;
        // Rollout/rollback compatibility: v4 (`KOSHA_POSTINGS_WRITE_VERSION=4`)
        // streams through the same encoder; see `postings_write_version`.
        let mut encoder = TermEncoder::new(
            fraction.map_or(write_version, |_| SKIP_SPLIT_INVERTED_VERSION),
            &build_dir,
            term_spill_limit(self.build_memory_bytes),
        );

        let mut merger = TermMerger::new(sources)?;
        while let Some(term) = merger.next_term(&mut encoder, &self.field_lengths)? {
            let blob_id = posting_blob_id_for_term(&term);
            let blob = match &mut blobs[blob_id] {
                Some(blob) => blob,
                slot => {
                    let file = fs::File::create(build_dir.join(format!("blob-{blob_id}")))?;
                    slot.insert(std::io::BufWriter::new(file))
                }
            };
            let tier_record = tier_metadata.len();
            let encoded_len = if let Some(fraction) = fraction {
                let mut full_span = Vec::new();
                encoder.finish(&mut full_span)?;
                let (mut postings, _) =
                    BlockedTermPostings::parse(Arc::new(full_span), SKIP_SPLIT_INVERTED_VERSION)
                        .and_then(|span| span.decode_full(&term))
                        .ok_or_else(|| {
                            KoshaError::CorruptSegment("newly encoded tier input".into())
                        })?;
                let df = u32::try_from(postings.len())
                    .map_err(|_| std::io::Error::other("tier document frequency exceeds u32"))?;
                let mut tail = Vec::new();
                let mut frontier = Vec::new();
                let lengths = if kosha_core::fields::is_field_key(&term) {
                    &[][..]
                } else {
                    &self.field_lengths
                };
                if !lengths.is_empty() && postings.len() >= SCORING_BLOCK_LEN {
                    let head_count =
                        ((postings.len() as f64 * fraction).ceil() as usize).min(postings.len());
                    let avgdl = self.total_field_length as f64 / lengths.len() as f64;
                    let impact = |posting: &Posting| {
                        let tf = f64::from(posting.term_frequency);
                        let dl = f64::from(lengths[posting.doc_id as usize]);
                        // IDF and k1 + 1 are constant within the term.
                        tf / (tf
                            + self.tier_build_params.k1
                                * (1.0 - self.tier_build_params.b
                                    + self.tier_build_params.b * dl / avgdl))
                    };
                    if head_count < postings.len() {
                        postings.select_nth_unstable_by(head_count, |a, b| {
                            impact(b)
                                .total_cmp(&impact(a))
                                .then(a.doc_id.cmp(&b.doc_id))
                        });
                        tail = postings.split_off(head_count);
                        postings.sort_unstable_by_key(|posting| posting.doc_id);
                        tail.sort_unstable_by_key(|posting| posting.doc_id);
                        frontier = tail_frontier(
                            &mut tail
                                .iter()
                                .map(|p| (p.term_frequency, lengths[p.doc_id as usize]))
                                .collect::<Vec<_>>(),
                        );
                    }
                }
                let mut span = Vec::new();
                if !tail.is_empty() {
                    write_postings_skip_split(&mut span, &tail, lengths);
                    if tail_output.is_none() {
                        tail_output = Some(std::io::BufWriter::new(fs::File::create(
                            build_dir.join(TIER_TAIL_FILE),
                        )?));
                    }
                    tail_output.as_mut().unwrap().write_all(&span)?;
                }
                let tail_len = u32::try_from(span.len())
                    .map_err(|_| std::io::Error::other("tier span exceeds u32"))?;
                tier_metadata.extend_from_slice(&df.to_le_bytes());
                tier_metadata.extend_from_slice(&tail_offset.to_le_bytes());
                tier_metadata.extend_from_slice(&tail_len.to_le_bytes());
                tier_metadata.extend_from_slice(&(frontier.len() as u32).to_le_bytes());
                for (dl, tf) in frontier {
                    tier_metadata.extend_from_slice(&dl.to_le_bytes());
                    tier_metadata.extend_from_slice(&tf.to_le_bytes());
                }
                tail_offset += u64::from(tail_len);
                span.clear();
                write_postings_skip_split(&mut span, &postings, lengths);
                blob.write_all(&span)?;
                span.len() as u64
            } else {
                encoder.finish(blob)?
            };
            let encoded_len = u32::try_from(encoded_len).map_err(|_| {
                KoshaError::Io(std::io::Error::other(format!(
                    "postings for term {term:?} encode to {encoded_len} bytes, over the \
                     4 GiB per-term limit of the inverted index format"
                )))
            })?;
            let p_off = blob_lens[blob_id];
            blob_lens[blob_id] += encoded_len as u64;
            let term_off = pool.len() as u64;
            pool.extend_from_slice(term.as_bytes());
            entries.push((
                term_off,
                term.len() as u32,
                blob_id as u32,
                p_off,
                encoded_len,
                tier_record,
            ));
        }
        drop(encoder);

        // Every term is in `pool` exactly once, sorted (no duplicates).
        // Per-field keys stay out of the bloom: each is also a combined
        // term, and queries test the bloom with that (#249).
        let combined_terms = || {
            entries
                .iter()
                .map(|&(off, len, ..)| {
                    std::str::from_utf8(&pool[off as usize..off as usize + len as usize])
                        .expect("pool holds UTF-8 terms")
                })
                .filter(|term| !kosha_core::fields::is_field_key(term))
        };
        self.term_bloom = Some(build_term_bloom(combined_terms()));
        self.fuzzy_bloom = kosha_core::fuzzy::build_fuzzy_bloom(combined_terms());

        // Postings were streamed into the 256 hash-space build blobs. A
        // sized segment ([`posting_blob_shards_for`]) concatenates blobs
        // `b ≡ s (mod shards)`, in ascending `b`, into shard `s`: `base[b]`
        // is where blob `b` starts inside its shard. With 256 shards every
        // base is 0 and the layout is the fixed one, byte for byte.
        let shards = self
            .posting_shard_target_bytes
            .map_or(POSTING_BLOB_SHARDS, |target| {
                shards_for_target(blob_lens.iter().sum(), target)
            });
        let mut base = vec![0u64; POSTING_BLOB_SHARDS];
        let mut shard_lens = vec![0u64; shards];
        for (blob_id, len) in blob_lens.iter().enumerate() {
            base[blob_id] = shard_lens[blob_id % shards];
            shard_lens[blob_id % shards] += len;
        }
        self.posting_blob_shards = shards;

        if self.inverted_prefix_index && fraction.is_none() {
            let blocked_entries: Vec<inverted_prefix::BlockedTermInput<'_>> = entries
                .iter()
                .map(|&(term_off, term_len, blob_id, p_off, p_len, _)| {
                    let term = std::str::from_utf8(
                        &pool[term_off as usize..term_off as usize + term_len as usize],
                    )
                    .expect("pool holds UTF-8 terms");
                    inverted_prefix::BlockedTermInput {
                        term,
                        blob_id: blob_id % shards as u32,
                        postings_off: base[blob_id as usize] + p_off,
                        postings_len: p_len,
                        tier: None,
                    }
                })
                .collect();
            let (idx_bytes, prefix_bytes) = inverted_prefix::encode_blocked_inverted(
                &blocked_entries,
                write_version,
                shards,
                self.dict_block_target_bytes,
            )?;
            self.backend.write("inverted.idx", &idx_bytes)?;
            self.backend.write(INVERTED_PREFIX_FILE, &prefix_bytes)?;
        } else {
            let table_len = entries.len() as u64 * SPLIT_INVERTED_TABLE_ENTRY_LEN as u64;
            let pool_base = INVERTED_HEADER_LEN as u64 + table_len;

            let mut buf = Vec::with_capacity(pool_base as usize + pool.len());
            buf.extend_from_slice(&INVERTED_MAGIC.to_le_bytes());
            buf.extend_from_slice(&write_version.to_le_bytes());
            buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            buf.extend_from_slice(&(shards as u32).to_le_bytes());
            for (term_off, term_len, blob_id, p_off, p_len, tier_record) in entries {
                buf.extend_from_slice(&(pool_base + term_off).to_le_bytes());
                buf.extend_from_slice(&term_len.to_le_bytes());
                buf.extend_from_slice(&(blob_id % shards as u32).to_le_bytes());
                buf.extend_from_slice(&(base[blob_id as usize] + p_off).to_le_bytes());
                buf.extend_from_slice(&p_len.to_le_bytes());
                let tier_offset = if fraction.is_some() {
                    u32::try_from(pool_base + pool.len() as u64 + tier_record as u64)
                        .map_err(|_| std::io::Error::other("tier TOC exceeds u32"))?
                } else {
                    0
                };
                buf.extend_from_slice(&tier_offset.to_le_bytes());
            }
            buf.extend_from_slice(&pool);
            buf.extend_from_slice(&tier_metadata);
            if let Some(mut tail) = tail_output {
                tail.flush()?;
                drop(tail);
                fs::rename(
                    build_dir.join(TIER_TAIL_FILE),
                    self.output_dir.join(TIER_TAIL_FILE),
                )?;
            }
            // TOC and every posting blob are wrapped independently (see
            // `maybe_compress_inverted`) so the lazy per-shard fetch/decode
            // semantics are unchanged — each artifact self-describes.
            let encoded_toc = if fraction.is_some() {
                buf
            } else {
                maybe_compress_inverted(&buf)
            };
            self.backend.write("inverted.idx", &encoded_toc)?;
        }
        let mut written: Vec<Option<PathBuf>> = Vec::with_capacity(POSTING_BLOB_SHARDS);
        for (blob_id, blob) in blobs.into_iter().enumerate() {
            written.push(match blob {
                Some(blob) => {
                    let file = blob
                        .into_inner()
                        .map_err(|e| KoshaError::Io(e.into_error()))?;
                    drop(file);
                    Some(build_dir.join(format!("blob-{blob_id}")))
                }
                None => None,
            });
        }
        for (shard, &shard_len) in shard_lens.iter().enumerate() {
            // Members in ascending blob id, the order `base` assumed. A
            // shard no term hashed into is not written, as before.
            let members: Vec<&PathBuf> = written
                .iter()
                .skip(shard)
                .step_by(shards)
                .flatten()
                .collect();
            let raw = match members.as_slice() {
                [] => continue,
                [only] => (*only).clone(),
                _ => {
                    // Streamed file to file: memory stays one copy buffer.
                    let joined = build_dir.join(format!("shard-{shard}"));
                    let mut out = std::io::BufWriter::new(fs::File::create(&joined)?);
                    for member in &members {
                        std::io::copy(&mut fs::File::open(member)?, &mut out)?;
                        fs::remove_file(member)?;
                    }
                    out.into_inner()
                        .map_err(|e| KoshaError::Io(e.into_error()))?;
                    joined
                }
            };
            let final_path = self.output_dir.join(posting_blob_file_for_id(shard));
            if self.posting_blobs_raw {
                // Rangeable: the TOC's spans index these exact bytes.
                fs::rename(&raw, &final_path)?;
            } else {
                maybe_compress_inverted_file(&raw, &final_path, shard_len)?;
            }
        }
        for run in self.runs.drain(..) {
            let _ = fs::remove_file(run);
        }
        Ok(())
    }

    fn write_filters(&mut self) -> Result<(), KoshaError> {
        if self.filters_write_version >= 3 {
            return self.write_filter_columns_packed();
        }
        if self.filters_write_version == 2 {
            return self.write_filter_columns();
        }
        let mut buf = Vec::new();
        let total_fields =
            self.filter_string.len() + self.filter_integer.len() + self.filter_float.len();
        buf.extend_from_slice(&(total_fields as u32).to_le_bytes());

        let mut string_names: Vec<&String> = self.filter_string.keys().collect();
        string_names.sort();
        for name in string_names {
            let entries = &self.filter_string[name];
            let name_bytes = name.as_bytes();
            buf.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(name_bytes);
            buf.push(0);
            buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            for &(doc_seq, ref val) in entries {
                buf.extend_from_slice(&doc_seq.to_le_bytes());
                let val_bytes = val.as_bytes();
                buf.extend_from_slice(&(val_bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(val_bytes);
            }
        }

        let mut int_names: Vec<&String> = self.filter_integer.keys().collect();
        int_names.sort();
        for name in int_names {
            let entries = &self.filter_integer[name];
            let name_bytes = name.as_bytes();
            buf.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(name_bytes);
            buf.push(1);
            buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            for &(doc_seq, val) in entries {
                buf.extend_from_slice(&doc_seq.to_le_bytes());
                buf.extend_from_slice(&val.to_le_bytes());
            }
        }

        let mut float_names: Vec<&String> = self.filter_float.keys().collect();
        float_names.sort();
        for name in float_names {
            let entries = &self.filter_float[name];
            let name_bytes = name.as_bytes();
            buf.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(name_bytes);
            buf.push(2);
            buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            for &(doc_seq, val) in entries {
                buf.extend_from_slice(&doc_seq.to_le_bytes());
                buf.extend_from_slice(&val.to_le_bytes());
            }
        }

        self.backend.write("filters.bin", &buf)?;
        Ok(())
    }

    /// Columnar filter index (#244): one `filters-NNN.col` per `(field,
    /// kind)` and `filters.toc`, written last so a TOC on disk implies its
    /// columns are. See [`filter_columns`] for the layout. Always writes the
    /// TOC, even with zero columns, so "TOC absent" only ever means "not
    /// hydrated yet".
    fn write_filter_columns(&mut self) -> Result<(), KoshaError> {
        let doc_count = self.field_lengths.len() as u32;
        let backend = &self.backend;
        let metas = filter_columns::build_columns(
            doc_count,
            &self.filter_string,
            &self.filter_integer,
            &self.filter_float,
            |meta, bytes| backend.write(&meta.file_name(), bytes),
        )?;
        let toc = filter_columns::FiltersToc {
            doc_count,
            columns: metas,
        };
        self.backend
            .write(kosha_core::FILTERS_TOC_FILE, &toc.encode())?;
        self.filter_columns_meta = Some(toc.columns);
        Ok(())
    }

    /// Packed columnar filter index (`KOSHA_FILTERS_WRITE_VERSION=3`, #704):
    /// one `filters.pack` holding all columns contiguously plus `filters.toc`
    /// written last. Eliminates per-field file sprawl for wide schemas while
    /// preserving O(1) per-column range reads.
    fn write_filter_columns_packed(&mut self) -> Result<(), KoshaError> {
        let doc_count = self.field_lengths.len() as u32;
        let (metas, pack) = filter_columns::build_packed_columns(
            doc_count,
            &self.filter_string,
            &self.filter_integer,
            &self.filter_float,
        )?;
        if !pack.is_empty() {
            self.backend.write(kosha_core::FILTERS_PACK_FILE, &pack)?;
        }
        let toc = filter_columns::FiltersToc {
            doc_count,
            columns: metas,
        };
        self.backend
            .write(kosha_core::FILTERS_TOC_FILE, &toc.encode())?;
        self.filter_columns_meta = Some(toc.columns);
        Ok(())
    }

    /// Legacy flat format: `[dim:u32][count:u32]` then `count ×
    /// [doc_seq:u32][f32×dim]`. No magic, no version — a v2 reader
    /// distinguishes this from the new format purely by the absence of
    /// `VECTOR_MAGIC` in the first 4 bytes (see `parse_vector_idx_header`).
    /// `finalize` only calls this when `KOSHA_VECTOR_WRITE_VERSION=1` is
    /// set (mixed-fleet rollback gate, see `vector_write_version`) —
    /// `write_vectors_v2` is the default.
    ///
    /// One file per vector column (#204), at the column's slot — see
    /// [`kosha_core::VectorFieldMeta::slot`].
    fn write_vectors(&self) -> Result<Vec<VectorFieldMeta>, KoshaError> {
        let mut metas = Vec::with_capacity(self.vector_columns.len());
        for (slot, column) in self.vector_columns.iter().enumerate() {
            if column.vectors.is_empty() {
                continue;
            }
            let dim = column.dim as u32;
            // The flat format has no version field to tag quantization
            // with: it is always f32 (see `write_vectors_v2`).
            let metric = self.distance_metric_for(&column.name);
            let meta = VectorFieldMeta {
                name: column.name.clone(),
                dim,
                count: column.vectors.len() as u32,
                slot: slot as u32,
                offsets: false,
                quantization: VectorQuantization::F32,
                embedding_model: self.embedding_models.get(&column.name).cloned(),
                knn_segment_centroid: None,
                radius_reference: None,
                distance_metric: metric,
            };
            self.write_streamed(&meta.idx_file(), |out| {
                out.write_all(&dim.to_le_bytes())?;
                out.write_all(&(column.vectors.len() as u32).to_le_bytes())?;
                for &(doc_seq, ref v) in &column.vectors {
                    out.write_all(&doc_seq.to_le_bytes())?;
                    for &val in v {
                        out.write_all(&val.to_le_bytes())?;
                    }
                }
                Ok(())
            })?;
            metas.push(meta);
        }
        Ok(metas)
    }

    /// v2 format (default, see `vector_write_version`): `vector.idx`
    /// (posting entries, magic-prefixed) + `vector.offsets` (centroids +
    /// byte ranges, for lazy per-posting hydration at read time). Builds a
    /// `kosha_vector_spfresh::ClusterIndex` from this segment's buffered
    /// vectors and serializes its postings — see the "Vector index format"
    /// section below for the byte layout.
    ///
    /// One index per vector column (#204), each at its column's slot: a
    /// single-column segment gets exactly the `vector.idx` +
    /// `vector.offsets` it always did, and further columns get
    /// `vector.<slot>.idx` + `vector.<slot>.offsets`.
    ///
    /// Takes the buffered columns: each is normalized and moved into its
    /// index rather than copied, so a column is held once (`finalize` has
    /// already written `doc_vectors.bin`, the only other reader).
    fn write_vectors_v2(&mut self) -> Result<Vec<VectorFieldMeta>, KoshaError> {
        let write_version = vector_write_version();
        let columns = std::mem::take(&mut self.vector_columns);
        let mut metas = Vec::with_capacity(columns.len());
        for (slot, column) in columns.into_iter().enumerate() {
            if column.vectors.is_empty() {
                continue;
            }
            // i8/RaBitQ/f16 entries need the newest header version: a
            // writer pinned to an older `KOSHA_VECTOR_WRITE_VERSION` for a
            // rolling deploy keeps writing f32, which every reader of that
            // version reads.
            let requested = self.vector_quantization.for_field(&column.name);
            // A rescored (i8/RaBitQ) column is only searchable with its
            // exact vectors in `doc_vectors.bin` to rescore from: inline
            // vectors (JSON in the doc store) leave nothing to rescore, so
            // the writer keeps such a column f32 instead (F42). f16 entries
            // are never rescored, so they need no sidecar.
            let inline = self.effective_vector_store_mode() == VectorStoreMode::Inline;
            let quantization = if requested.is_f32() {
                requested
            } else if write_version < 4 {
                warn_quantization_needs_v4();
                VectorQuantization::F32
            } else if inline && requested.rescores() {
                warn_quantization_needs_sidecar();
                VectorQuantization::F32
            } else {
                requested
            };
            let metric = self.distance_metric_for(&column.name);
            let seeds = self.vector_seeds.get(&column.name);
            let mut meta = VectorFieldMeta {
                name: column.name.clone(),
                dim: column.dim as u32,
                count: column.vectors.len() as u32,
                slot: slot as u32,
                offsets: true,
                quantization,
                embedding_model: self.embedding_models.get(&column.name).cloned(),
                // From the raw vectors, before they are normalized below.
                knn_segment_centroid: (self.knn_segment_summaries
                    && metric == DistanceMetric::Cosine)
                    .then(|| coarse_vector_centroid(&column))
                    .flatten(),
                radius_reference: None,
                distance_metric: metric,
            };
            let (offsets_bytes, build) = self.write_streamed(&meta.idx_file(), |out| {
                Self::encode_vector_column(
                    column.vectors,
                    seeds,
                    quantization,
                    write_version,
                    metric,
                    self.vector_rebuild_trigger,
                    self.vector_reassign_radius,
                    self.profile_vector_compaction,
                    out,
                )
            })?;
            // Compaction outputs only: a flush segment's footer stays as it
            // was before #464.
            meta.radius_reference = (self.record_radius_reference || seeds.is_some())
                .then_some(build.radius_reference)
                .flatten();
            self.vector_index_builds
                .lock()
                .unwrap()
                .push(VectorIndexBuild {
                    field: column.name,
                    ..build
                });
            self.backend.write(&meta.offsets_file(), &offsets_bytes)?;
            metas.push(meta);
        }
        Ok(metas)
    }

    /// Cluster one column's vectors, write its `vector.idx` to `idx_out`
    /// and return its `vector.offsets` bytes. Every vector must share one
    /// dimension (`buffer_vector` guarantees it). With `seeds`, the index
    /// is seeded from them and repaired by LIRE when they cover enough of
    /// the column (see [`Self::seed_vector_postings`]); otherwise it is
    /// clustered from scratch. A seeded column whose staleness signals
    /// cross `trigger` is clustered from scratch after all (#464).
    ///
    /// The column is taken by value and its vectors are moved, never
    /// copied: normalized in place, into the index, and out into the
    /// postings that are encoded, so one copy of the column is resident.
    #[allow(clippy::too_many_arguments)]
    fn encode_vector_column(
        mut column: Vec<(u32, Vec<f32>)>,
        seeds: Option<&Vec<SeedGroup>>,
        quantization: VectorQuantization,
        write_version: u32,
        metric: DistanceMetric,
        trigger: VectorRebuildTrigger,
        reassign_radius: Option<usize>,
        profile_compaction: bool,
        idx_out: &mut impl Write,
    ) -> Result<(Vec<u8>, VectorIndexBuild), KoshaError> {
        let dim = column[0].1.len();
        let len = column.len();
        // Unit-norm (cosine write version >= 3): normalize once here so the
        // read path can score with a bare dot product. Clustering runs on the
        // normalized vectors too (spherical k-means — the geometry cosine
        // actually ranks by), and snapshot centroids are re-normalized
        // afterwards because a mean of unit vectors is not itself unit-length.
        // Non-cosine metrics (`euclidean_squared`, `dot_product`, #815) MUST
        // keep raw vectors and raw centroids with no unit normalization.
        let unit_norm = metric == DistanceMetric::Cosine && write_version >= 3;
        if unit_norm {
            for (_, v) in &mut column {
                kosha_vector_spfresh::normalize_in_place(v);
            }
        }
        let mut config = vector_cluster_config_with(dim, reassign_radius);
        config.metric = spfresh_metric(metric);
        let seeded = match seeds {
            Some(seeds) if !seeds.is_empty() => {
                seed_cluster_index(&mut column, seeds, config.clone())?
            }
            _ => None,
        };
        let build_from_scratch = |vectors, config| {
            kosha_vector_spfresh::ClusterIndex::build_owned(vectors, config)
                .map_err(vector_index_build_error)
        };
        let (mut postings, mut build) = match seeded {
            Some((index, mut build)) => {
                let postings = index.into_snapshot();
                build.measure_staleness(&postings, len);
                match trigger.evaluate(&build) {
                    None => (postings, build),
                    Some(reason) => {
                        // The seeded index held every vector of the column
                        // (`column` is empty now): take them back, in the
                        // column's doc_seq order.
                        let mut vectors = Vec::with_capacity(len);
                        vectors.extend(postings.into_iter().flat_map(|p| p.entries));
                        vectors.sort_unstable_by_key(|&(doc_seq, _)| doc_seq);
                        let postings = build_from_scratch(vectors, config)?.into_snapshot();
                        let fresh = radius_profile(&postings, len);
                        build.lire = false;
                        build.rebuild = Some(reason);
                        build.radius_p50 = fresh.p50;
                        build.radius_p90 = fresh.p90;
                        build.radius_reference = Some(fresh);
                        (postings, build)
                    }
                }
            }
            None => {
                let postings = build_from_scratch(column, config)?.into_snapshot();
                let fresh = radius_profile(&postings, len);
                let build = VectorIndexBuild {
                    radius_p50: fresh.p50,
                    radius_p90: fresh.p90,
                    radius_reference: Some(fresh),
                    ..VectorIndexBuild::default()
                };
                (postings, build)
            }
        };
        build.postings = postings.len();
        build.imbalance_factor = kosha_vector_spfresh::posting_imbalance_factor(
            postings.iter().map(|p| p.entries.len()),
        );
        if unit_norm {
            for p in &mut postings {
                kosha_vector_spfresh::normalize_in_place(&mut p.centroid);
                // Renormalizing shifts both direction and magnitude (a mean
                // of unit vectors isn't itself unit-length), which
                // invalidates the radius `ClusterIndex::snapshot` computed
                // against the pre-renormalization centroid. Recompute
                // against the final, on-disk centroid — cheap (one more
                // pass over this posting's already-small entry list, not
                // the whole segment) and only when it'll actually be
                // persisted.
                if write_version == 4 {
                    p.radius = p
                        .entries
                        .iter()
                        .map(|(_, v)| kosha_vector_spfresh::cosine_distance(&p.centroid, v))
                        .fold(0.0f32, f32::max);
                }
            }
        }
        let format_version = if metric != DistanceMetric::Cosine {
            match quantization {
                VectorQuantization::F32 => RAW_F32_QUANTILE_VECTOR_INDEX_VERSION,
                VectorQuantization::I8 => RAW_I8_QUANTILE_VECTOR_INDEX_VERSION,
                VectorQuantization::RaBitQ => RAW_RABITQ_QUANTILE_VECTOR_INDEX_VERSION,
                VectorQuantization::F16 => RAW_F16_QUANTILE_VECTOR_INDEX_VERSION,
            }
        } else {
            match (write_version, quantization) {
                (5, VectorQuantization::F32) => QUANTILE_VECTOR_INDEX_VERSION,
                (5, VectorQuantization::I8) => I8_QUANTILE_VECTOR_INDEX_VERSION,
                (5, VectorQuantization::RaBitQ) => RABITQ_QUANTILE_VECTOR_INDEX_VERSION,
                (5, VectorQuantization::F16) => F16_QUANTILE_VECTOR_INDEX_VERSION,
                (4, VectorQuantization::F32) => RADIUS_AWARE_VECTOR_INDEX_VERSION,
                (4, VectorQuantization::I8) => I8_VECTOR_INDEX_VERSION,
                (4, VectorQuantization::RaBitQ) => RABITQ_VECTOR_INDEX_VERSION,
                (4, VectorQuantization::F16) => F16_VECTOR_INDEX_VERSION,
                (3, _) => UNIT_NORM_VECTOR_INDEX_VERSION,
                _ => VECTOR_INDEX_VERSION,
            }
        };
        let (idx_len, offsets) =
            write_vector_index_v2(dim as u32, &postings, format_version, metric, idx_out)?;
        if profile_compaction {
            build.rewrite_profile = Some(VectorPostingRewriteProfile::measure(
                seeds.map_or(&[], Vec::as_slice),
                &postings,
                vector_entry_size(dim as u32, format_version),
                idx_len + offsets.len(),
            ));
        }
        Ok((offsets, build))
    }

    fn write_footer(
        &self,
        bm25_params: Bm25Params,
        vector_fields: Vec<VectorFieldMeta>,
        multi_vectors: Vec<kosha_core::MultiVectorField>,
    ) -> Result<Footer, KoshaError> {
        let doc_count = self.field_lengths.len() as u32;
        let avg = if doc_count > 0 {
            self.total_field_length as f64 / doc_count as f64
        } else {
            0.0
        };
        let footer = Footer {
            segment_id: self.segment_id.clone(),
            doc_count,
            total_field_length: self.total_field_length,
            avg_field_length: avg,
            bm25_params,
            created_at: chrono_like_now(),
            filter_blooms: Some(build_filter_blooms(&self.filter_string)),
            term_bloom: Some(
                self.term_bloom
                    .clone()
                    .unwrap_or_else(|| build_term_bloom(std::iter::empty())),
            ),
            format_version: kosha_core::SEGMENT_FORMAT_VERSION,
            text_filter_ignore_above: self.text_filter_ignore_above,
            doc_vectors: !self.doc_vector_entries.is_empty(),
            posting_blobs_raw: self.posting_blobs_raw,
            posting_blob_shards: (self.posting_blob_shards != POSTING_BLOB_SHARDS)
                .then_some(self.posting_blob_shards as u32),
            inverted_prefix_index: self.inverted_prefix_index
                && self.two_tier_head_fraction.is_none(),
            filter_columns: self.filter_columns_meta.clone(),
            analysis: self.segment_analysis(),
            field_index: self.field_index.then(|| kosha_core::FieldIndex {
                position_gap: kosha_core::fields::DEFAULT_POSITION_GAP,
                fields: self.field_stats.clone(),
            }),
            // Built with the term bloom; without one, nothing to prune on.
            fuzzy_bloom: self.fuzzy_bloom.clone(),
            vector_fields: Some(vector_fields),
            multi_vectors,
            doc_store_compression: self.doc_store_compression_meta.clone(),
            time_bounds: (!self.time_unparsed)
                .then(|| {
                    self.time_min_ms
                        .zip(self.time_max_ms)
                        .map(|(min_ms, max_ms)| kosha_core::SegmentTimeBounds {
                            field: self.time_field.clone(),
                            min_ms,
                            max_ms,
                        })
                })
                .flatten(),
        };
        // Compact JSON for wide schemas (>64 filter columns or string blooms):
        // shrinks footer.json ~2.5x and cuts parse latency roughly in half (#704).
        let wide = footer.filter_columns.as_ref().is_some_and(|c| c.len() > 64)
            || footer.filter_blooms.as_ref().is_some_and(|b| b.len() > 64);
        let json = if wide {
            serde_json::to_vec(&footer)?
        } else {
            serde_json::to_string_pretty(&footer)?.into_bytes()
        };
        self.backend.write("footer.json", &json)?;
        Ok(footer)
    }
}

/// One vector field's buffered values in a [`SegmentWriter`] (#204).
struct VectorColumn {
    name: String,
    dim: usize,
    vectors: Vec<(u32, Vec<f32>)>,
}

fn coarse_vector_centroid(column: &VectorColumn) -> Option<Vec<i8>> {
    let mut mean = vec![0.0; column.dim];
    for (_, vector) in &column.vectors {
        let norm = vector
            .iter()
            .map(|&x| f64::from(x).powi(2))
            .sum::<f64>()
            .sqrt();
        if !norm.is_finite() {
            return None;
        }
        if norm > 0.0 {
            for (m, &x) in mean.iter_mut().zip(vector) {
                *m += f64::from(x) / norm;
            }
        }
    }
    let max = mean.iter().map(|x| x.abs()).fold(0.0, f64::max);
    (max > 0.0).then(|| {
        mean.iter()
            .map(|x| (127.0 * (x / max)).round() as i8)
            .collect()
    })
}

/// Return the summarized segments outside the top `nprobe` coarse
/// centroids by cosine similarity. Missing or unusable summaries are
/// never pruned. Segment keys break ties deterministically.
pub fn knn_pruned_by_centroid<'a, T: Ord>(
    query: &[f32],
    centroids: impl IntoIterator<Item = (T, &'a [i8])>,
    nprobe: usize,
) -> Vec<T> {
    if nprobe == 0 || query.iter().any(|x| !x.is_finite()) || !query.iter().any(|&x| x != 0.0) {
        return Vec::new();
    }
    let mut scored: Vec<_> = centroids
        .into_iter()
        .filter(|(_, centroid)| centroid.len() == query.len())
        .filter_map(|(key, centroid)| {
            let (dot, norm) = query
                .iter()
                .zip(centroid)
                .fold((0.0, 0.0), |(d, n), (&q, &c)| {
                    let c = f64::from(c);
                    (d + f64::from(q) * c, n + c * c)
                });
            (norm > 0.0).then(|| (dot / norm.sqrt(), key))
        })
        .collect();
    if scored.len() <= nprobe {
        return Vec::new();
    }
    scored.select_nth_unstable_by(nprobe, |(a, x), (b, y)| {
        b.total_cmp(a).then_with(|| x.cmp(y))
    });
    scored
        .into_iter()
        .skip(nprobe)
        .map(|(_, key)| key)
        .collect()
}

/// Where a [`SegmentWriter`] buffered one parsed vector.
#[derive(Clone, Copy)]
enum VectorRef {
    /// `(column, index)` into `vector_columns`.
    Column(u32, u32),
    /// Index into `unindexed_vectors`.
    Unindexed(u32),
}

/// One posting of a compaction input, handed to
/// [`SegmentWriter::seed_vector_postings`] (#253).
#[derive(Debug, Clone, PartialEq)]
pub struct VectorSeedPosting {
    /// The input posting's stored centroid.
    pub centroid: Vec<f32>,
    /// Its members that survive into the output, as output doc_seqs.
    pub doc_seqs: Vec<u32>,
    /// How many members were dropped (deleted or tombstoned) on the way.
    /// Non-zero: the centroid is recomputed from the survivors. The sum
    /// over a column's seeds is its tombstone ratio's numerator (#464).
    pub dropped: usize,
}

/// One compaction input's seeds for a column, with the radius reference
/// its column carried (see
/// [`SegmentWriter::seed_vector_postings_with_reference`]).
#[derive(Debug, Clone, PartialEq)]
struct SeedGroup {
    postings: Vec<VectorSeedPosting>,
    reference: Option<VectorRadiusReference>,
}

/// [`SegmentWriter::posting_order`]'s result (#456).
#[derive(Debug, Clone, PartialEq)]
pub struct PostingOrder {
    /// `order[new] = old`, `old` indexing the documents passed in.
    pub order: Vec<u32>,
    /// The column's postings in the new numbering, for
    /// [`SegmentWriter::seed_vector_postings`].
    pub seeds: Vec<VectorSeedPosting>,
}

/// How [`SegmentWriter::finalize`] built one vector column's index.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct VectorIndexBuild {
    pub field: String,
    /// Seeded from compaction inputs' postings and repaired by LIRE
    /// (`false`: clustered from scratch).
    pub lire: bool,
    /// Postings adopted as-is from the largest input (non-empty ones).
    pub seeded_postings: usize,
    /// Adopted postings whose centroid was recomputed (members dropped).
    pub recentred_postings: usize,
    /// Postings of the other inputs folded into the adopted ones.
    pub absorbed_postings: usize,
    /// Vectors no seed covered, absorbed one by one.
    pub inserted_vectors: usize,
    /// LIRE work done by the final rebalance.
    pub postings_split: usize,
    pub postings_merged: usize,
    /// Postings written.
    pub postings: usize,
    /// Membership and byte accounting, only when profiling is enabled.
    pub rewrite_profile: Option<VectorPostingRewriteProfile>,
    /// Faiss imbalance factor over the posting sizes written for this field.
    pub imbalance_factor: f64,
    /// Staleness signals of a seeded build (#464); zero / `None` for a
    /// column clustered from scratch without seeds.
    ///
    /// Share of the seeds' members dropped on the way (deleted,
    /// tombstoned, or upserted away).
    pub tombstone_ratio: f32,
    /// Share of the column's vectors not in an untouched posting of the
    /// adopted input: everything absorbed, inserted, or in a posting that
    /// lost members. O'Neil's batch-merge M, the fraction a merge changed.
    pub changed_ratio: f32,
    /// Median and p90 posting radius (cosine distance to the centroid) of
    /// the index LIRE produced, or of the from-scratch build that replaced
    /// it.
    pub radius_p50: f32,
    pub radius_p90: f32,
    /// What the radii are compared with: inherited from the adopted
    /// input's column, else measured on the adopted postings themselves.
    /// For a from-scratch build, its own profile. Persisted as
    /// `VectorFieldMeta::radius_reference`.
    pub radius_reference: Option<VectorRadiusReference>,
    /// `radius_p90 / radius_reference.p90` of the LIRE-produced index.
    pub radius_inflation: Option<f32>,
    /// Share of sampled vectors (up to [`NPA_SAMPLE`]) with a nearer
    /// centroid than their own posting's: the nearest-partition-assignment
    /// property LIRE's reassign maintains, measured after the build.
    pub npa_violation_rate: Option<f32>,
    /// Set when the seeded build was discarded and the column clustered
    /// from scratch; the signals above are the discarded build's (radii
    /// excepted).
    pub rebuild: Option<VectorRebuildReason>,
}

/// #463 baseline: unchanged membership is not proof of byte-for-byte reuse.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct VectorPostingRewriteProfile {
    /// Postings actually read as seeds, including those with dropped members.
    pub input_postings_examined: usize,
    pub output_postings: usize,
    /// Output postings whose entire member set matches one input posting.
    pub membership_unchanged_postings: usize,
    /// Output `.idx` and `.offsets` file bytes, excluding the doc vectors sidecar.
    pub index_bytes_written: usize,
    /// Output entry bytes in membership-matched postings, excluding metadata.
    pub membership_unchanged_payload_bytes: usize,
    /// Bytes written minus the matched payload bytes. This estimate omits
    /// any future remap overhead and does not validate codecs or centroids.
    pub membership_changed_bytes_estimate: usize,
}

impl VectorPostingRewriteProfile {
    fn measure(
        seeds: &[SeedGroup],
        postings: &[kosha_vector_spfresh::PostingSnapshot],
        entry_bytes: usize,
        index_bytes_written: usize,
    ) -> Self {
        let inputs: HashSet<Vec<u32>> = seeds
            .iter()
            .flat_map(|g| &g.postings)
            .filter(|p| p.dropped == 0 && !p.doc_seqs.is_empty())
            .map(|p| {
                let mut members = p.doc_seqs.clone();
                members.sort_unstable();
                members
            })
            .collect();
        let (mut membership_unchanged_postings, mut unchanged_entries) = (0, 0);
        let mut members = Vec::new();
        for posting in postings {
            members.clear();
            members.extend(posting.entries.iter().map(|(doc_seq, _)| *doc_seq));
            members.sort_unstable();
            if inputs.contains(&members) {
                membership_unchanged_postings += 1;
                unchanged_entries += members.len();
            }
        }
        let membership_unchanged_payload_bytes = unchanged_entries * entry_bytes;
        Self {
            input_postings_examined: seeds.iter().map(|g| g.postings.len()).sum(),
            output_postings: postings.len(),
            membership_unchanged_postings,
            index_bytes_written,
            membership_unchanged_payload_bytes,
            membership_changed_bytes_estimate: index_bytes_written
                - membership_unchanged_payload_bytes,
        }
    }
}

impl VectorIndexBuild {
    fn measure_staleness(
        &mut self,
        postings: &[kosha_vector_spfresh::PostingSnapshot],
        vectors: usize,
    ) {
        let profile = radius_profile(postings, vectors);
        self.radius_p50 = profile.p50;
        self.radius_p90 = profile.p90;
        // A zero baseline (every posting's members on its centroid) is
        // inflated by any spread at all.
        self.radius_inflation =
            self.radius_reference
                .map(|r| match (r.p90 > 0.0, profile.p90 > 0.0) {
                    (true, _) => profile.p90 / r.p90,
                    (false, true) => f32::INFINITY,
                    (false, false) => 1.0,
                });
        self.npa_violation_rate = sampled_npa_violation_rate(postings);
    }
}

impl std::fmt::Display for VectorIndexBuild {
    /// One line of the signals, for compaction logs.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let opt = |v: Option<f32>| v.map_or_else(|| "-".to_string(), |v| format!("{v:.3}"));
        write!(
            f,
            "lire={} rebuild={} postings={} tombstone_ratio={:.3} changed_ratio={:.3} \
             radius_p50={:.4} radius_p90={:.4} radius_inflation={} npa_violation_rate={}",
            self.lire,
            self.rebuild.map_or("-", VectorRebuildReason::as_str),
            self.postings,
            self.tombstone_ratio,
            self.changed_ratio,
            self.radius_p50,
            self.radius_p90,
            opt(self.radius_inflation),
            opt(self.npa_violation_rate),
        )
    }
}

/// Vectors [`VectorIndexBuild::npa_violation_rate`] checks: every
/// `n / NPA_SAMPLE`-th in posting order, each against every centroid.
pub const NPA_SAMPLE: usize = 256;

/// A nearer centroid must be nearer by more than this to count as a
/// violation, so float noise between equidistant centroids does not.
const NPA_TOLERANCE: f32 = 1e-6;

fn sampled_npa_violation_rate(postings: &[kosha_vector_spfresh::PostingSnapshot]) -> Option<f32> {
    use kosha_vector_spfresh::cosine_distance;
    let total: usize = postings.iter().map(|p| p.entries.len()).sum();
    if total == 0 {
        return None;
    }
    let stride = total.div_ceil(NPA_SAMPLE);
    let (mut sampled, mut violations, mut i) = (0usize, 0usize, 0usize);
    for (own, posting) in postings.iter().enumerate() {
        for (_, v) in &posting.entries {
            if i % stride == 0 {
                let d = cosine_distance(&posting.centroid, v) - NPA_TOLERANCE;
                sampled += 1;
                violations += postings
                    .iter()
                    .enumerate()
                    .any(|(q, other)| q != own && cosine_distance(&other.centroid, v) < d)
                    as usize;
            }
            i += 1;
        }
    }
    Some(violations as f32 / sampled as f32)
}

/// Median and p90 of the postings' radii, recomputed from their entries
/// (a snapshot's own `radius` predates the unit-norm renormalization).
fn radius_profile(
    postings: &[kosha_vector_spfresh::PostingSnapshot],
    vectors: usize,
) -> VectorRadiusReference {
    let mut radii: Vec<f32> = postings
        .iter()
        .filter(|p| !p.entries.is_empty())
        .map(|p| {
            p.entries
                .iter()
                .map(|(_, v)| kosha_vector_spfresh::cosine_distance(&p.centroid, v))
                .fold(0.0f32, f32::max)
        })
        .collect();
    radii.sort_by(f32::total_cmp);
    let quantile = |q: f64| {
        if radii.is_empty() {
            0.0
        } else {
            radii[((radii.len() - 1) as f64 * q).round() as usize]
        }
    };
    VectorRadiusReference {
        p50: quantile(0.5),
        p90: quantile(0.9),
        vectors: vectors as u32,
    }
}

/// When compaction discards a column's LIRE-repaired index and clusters
/// the column from scratch (#464). LIRE keeps postings balanced but lets
/// partitions drift from where a fresh k-means would put them; each
/// threshold here names one sign of that drift. `None` disables it; all
/// `None` (the default) is the pre-#464 behaviour, LIRE always kept.
///
/// `KOSHA_VECTOR_REBUILD_TOMBSTONE_RATIO`,
/// `KOSHA_VECTOR_REBUILD_RADIUS_INFLATION`,
/// `KOSHA_VECTOR_REBUILD_NPA_VIOLATIONS`: rebuild when the
/// [`VectorIndexBuild`] signal of that name is at or above the value.
/// `KOSHA_VECTOR_REBUILD_MIN_CHANGED` (default `0`): rebuild only when at
/// least this share of the column changed in this compaction, so a merge
/// that rewrote little of a stale column does not pay for a full rebuild.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct VectorRebuildTrigger {
    pub tombstone_ratio: Option<f32>,
    pub radius_inflation: Option<f32>,
    pub npa_violation_rate: Option<f32>,
    pub min_changed_ratio: f32,
}

/// Which [`VectorRebuildTrigger`] threshold fired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorRebuildReason {
    Tombstones,
    RadiusInflation,
    NpaViolations,
}

impl VectorRebuildReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tombstones => "tombstones",
            Self::RadiusInflation => "radius_inflation",
            Self::NpaViolations => "npa_violations",
        }
    }
}

impl VectorRebuildTrigger {
    /// `KOSHA_VECTOR_REBUILD_*`, read once.
    pub fn from_env() -> Self {
        static TRIGGER: OnceLock<VectorRebuildTrigger> = OnceLock::new();
        *TRIGGER.get_or_init(|| Self::parse(|key| std::env::var(key).ok()))
    }

    /// Unset, empty, or `off` disables a threshold; anything else must be
    /// a non-negative number (warned about and disabled otherwise).
    pub fn parse(get: impl Fn(&str) -> Option<String>) -> Self {
        let threshold = |key: &str| {
            let raw = get(key)?;
            let raw = raw.trim();
            if raw.is_empty() || raw.eq_ignore_ascii_case("off") {
                return None;
            }
            match raw.parse::<f32>() {
                Ok(v) if v.is_finite() && v >= 0.0 => Some(v),
                _ => {
                    eprintln!("WARN: {key}={raw} is not a non-negative number — ignoring it");
                    None
                }
            }
        };
        Self {
            tombstone_ratio: threshold("KOSHA_VECTOR_REBUILD_TOMBSTONE_RATIO"),
            radius_inflation: threshold("KOSHA_VECTOR_REBUILD_RADIUS_INFLATION"),
            npa_violation_rate: threshold("KOSHA_VECTOR_REBUILD_NPA_VIOLATIONS"),
            min_changed_ratio: threshold("KOSHA_VECTOR_REBUILD_MIN_CHANGED").unwrap_or(0.0),
        }
    }

    /// Whether a seeded `build` (signals measured) should be discarded for
    /// a from-scratch one, and why. Thresholds are checked in the order of
    /// the fields.
    pub fn evaluate(&self, build: &VectorIndexBuild) -> Option<VectorRebuildReason> {
        if !build.lire || build.changed_ratio < self.min_changed_ratio {
            return None;
        }
        let over = |threshold: Option<f32>, value: Option<f32>| matches!((threshold, value), (Some(t), Some(v)) if v >= t);
        if over(self.tombstone_ratio, Some(build.tombstone_ratio)) {
            Some(VectorRebuildReason::Tombstones)
        } else if over(self.radius_inflation, build.radius_inflation) {
            Some(VectorRebuildReason::RadiusInflation)
        } else if over(self.npa_violation_rate, build.npa_violation_rate) {
            Some(VectorRebuildReason::NpaViolations)
        } else {
            None
        }
    }
}

/// Compaction inputs with fewer indexed vectors in a column than this
/// contribute no postings: their vectors are absorbed into the merged
/// index one by one (#253). A small segment's postings are clustered over
/// too few points to be useful — a 50-vector segment is one posting whose
/// centroid is the mean of everything — and its few vectors are cheap to
/// place individually. Eight postings' worth at the default
/// `max_posting_size` (128).
pub const LIRE_ADOPT_MIN_VECTORS: usize = 1024;

/// How compaction builds a merged segment's vector indexes (#253):
/// `KOSHA_VECTOR_COMPACTION=lire` (the default) seeds each column from its
/// inputs' postings and repairs them with LIRE; `rebuild` clusters every
/// vector from scratch, as before. Either way the output is the same
/// on-disk format every reader already reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VectorCompactionMode {
    #[default]
    Lire,
    Rebuild,
}

impl VectorCompactionMode {
    /// `KOSHA_VECTOR_COMPACTION`, read once.
    pub fn from_env() -> Self {
        static MODE: OnceLock<VectorCompactionMode> = OnceLock::new();
        *MODE.get_or_init(|| Self::parse(std::env::var("KOSHA_VECTOR_COMPACTION").ok().as_deref()))
    }

    pub fn parse(raw: Option<&str>) -> Self {
        match raw.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
            None | Some("") | Some("lire") => Self::Lire,
            Some("rebuild") => Self::Rebuild,
            Some(other) => {
                eprintln!("WARN: KOSHA_VECTOR_COMPACTION={other} not lire|rebuild — using lire");
                Self::Lire
            }
        }
    }
}

/// How many of the largest input's postings each absorbed posting is
/// matched against (by centroid) before its members pick the nearest. The
/// default `reassign_radius`: the neighbourhood LIRE already treats as
/// "nearby".
const LIRE_ABSORB_CANDIDATES: usize = 8;

/// Seeds a column's [`kosha_vector_spfresh::ClusterIndex`] from compaction
/// inputs' postings (see [`SegmentWriter::seed_vector_postings`]):
/// `vectors` is the column (doc_seq ascending, already normalized when the
/// index is unit-norm), `groups` one list of seeds per input. `None` when
/// the seeds cannot be used — a dimension mismatch, or fewer than half of
/// the column's vectors covered (absorbing the rest one by one would then
/// cost about as much as clustering, for worse postings) — and the caller
/// clusters from scratch.
///
/// `column` is left as it was when this returns `Ok(None)`. Otherwise its
/// vectors have been moved into the index and it is left empty: an error
/// after that point (an id twice in the column, which a from-scratch build
/// rejects too) is returned rather than falling back.
fn seed_cluster_index(
    column: &mut Vec<(u32, Vec<f32>)>,
    groups: &[SeedGroup],
    config: kosha_vector_spfresh::ClusterIndexConfig,
) -> Result<Option<(kosha_vector_spfresh::ClusterIndex, VectorIndexBuild)>, KoshaError> {
    use kosha_vector_spfresh::PostingSnapshot;
    let dim = config.dim;
    let seeds = || groups.iter().flat_map(|g| &g.postings);
    if seeds().any(|s| s.centroid.len() != dim) {
        return Ok(None);
    }
    let vectors: &[(u32, Vec<f32>)] = column;
    let dropped: usize = seeds().map(|s| s.dropped).sum();
    let seeded_members: usize = seeds().map(|s| s.doc_seqs.len()).sum::<usize>() + dropped;
    let position = |doc_seq: u32| vectors.binary_search_by_key(&doc_seq, |(id, _)| *id).ok();
    let mut covered = vec![false; vectors.len()];
    let mut recentred = vec![0usize; groups.len()];
    // Per input: members in postings kept exactly as they were.
    let mut intact = vec![0usize; groups.len()];
    // Per input: its non-empty postings as (centroid, member positions in
    // the column). Vectors are only read here; they move once the seeds
    // are known to be usable.
    let mut planned: Vec<Vec<(Vec<f32>, Vec<usize>)>> = Vec::with_capacity(groups.len());
    for (g, seeds) in groups.iter().enumerate() {
        let seeds = &seeds.postings;
        let mut group = Vec::with_capacity(seeds.len());
        for seed in seeds {
            let mut members = Vec::with_capacity(seed.doc_seqs.len());
            for &doc_seq in &seed.doc_seqs {
                // A doc_seq the column does not hold (its vector was not
                // indexed) or one an earlier seed already claimed is
                // dropped.
                if let Some(i) = position(doc_seq) {
                    if !std::mem::replace(&mut covered[i], true) {
                        members.push(i);
                    }
                }
            }
            if members.is_empty() {
                continue;
            }
            let centroid = if seed.dropped > 0 || members.len() != seed.doc_seqs.len() {
                recentred[g] += 1;
                kosha_vector_spfresh::mean_vector(
                    members.iter().map(|&i| vectors[i].1.as_slice()),
                    dim,
                )
            } else {
                intact[g] += members.len();
                seed.centroid.clone()
            };
            group.push((centroid, members));
        }
        planned.push(group);
    }
    let len = vectors.len();
    let uncovered: Vec<usize> = (0..len).filter(|&i| !covered[i]).collect();
    if uncovered.len() * 2 > len {
        return Ok(None);
    }
    // The largest input's postings are adopted as they are; the others'
    // overlap them (each input partitioned the same space on its own), so
    // they are absorbed rather than kept side by side.
    let members = |g: &Vec<(Vec<f32>, Vec<usize>)>| g.iter().map(|p| p.1.len()).sum::<usize>();
    let Some(base) = (0..planned.len()).max_by_key(|&g| members(&planned[g])) else {
        return Ok(None);
    };
    // From here on the vectors move out of the column into the index.
    let mut vectors = std::mem::take(column);
    let mut take = |i: usize| (vectors[i].0, std::mem::take(&mut vectors[i].1));
    let mut snapshots: Vec<Vec<PostingSnapshot>> = planned
        .into_iter()
        .map(|group| {
            group
                .into_iter()
                .map(|(centroid, members)| PostingSnapshot {
                    centroid,
                    entries: members.into_iter().map(&mut take).collect(),
                    radius: 0.0,
                })
                .collect()
        })
        .collect();
    let members = |g: &Vec<PostingSnapshot>| g.iter().map(|p| p.entries.len()).sum::<usize>();
    let reference = groups[base]
        .reference
        .unwrap_or_else(|| radius_profile(&snapshots[base], members(&snapshots[base])));
    let mut build = VectorIndexBuild {
        lire: true,
        seeded_postings: snapshots[base].len(),
        recentred_postings: recentred[base],
        inserted_vectors: uncovered.len(),
        tombstone_ratio: if seeded_members == 0 {
            0.0
        } else {
            dropped as f32 / seeded_members as f32
        },
        changed_ratio: 1.0 - intact[base] as f32 / len as f32,
        radius_reference: Some(reference),
        ..VectorIndexBuild::default()
    };
    let adopted = snapshots.swap_remove(base);
    let mut index = kosha_vector_spfresh::ClusterIndex::from_postings(adopted, config)
        .map_err(vector_index_build_error)?;
    for group in snapshots {
        build.absorbed_postings += group.len();
        index
            .absorb_postings(group, LIRE_ABSORB_CANDIDATES)
            .map_err(vector_index_build_error)?;
    }
    // A loose vector is a one-posting partition centred on itself: it goes
    // to its exact nearest posting.
    let loose = uncovered.into_iter().map(take).collect();
    index
        .absorb_loose(loose, LIRE_ABSORB_CANDIDATES)
        .map_err(vector_index_build_error)?;
    let stats = index.rebalance();
    build.postings_split = stats.postings_split;
    build.postings_merged = stats.postings_merged;
    Ok(Some((index, build)))
}

/// A `ClusterIndex` build failure (practically always DimensionMismatch —
/// inconsistent vector dimensionality across documents in the same
/// segment, or an id twice). The legacy writer would have silently written
/// ragged, unparseable bytes instead; fail loud rather than emit a corrupt
/// vector.idx.
fn vector_index_build_error(e: kosha_vector_spfresh::VectorIndexError) -> KoshaError {
    KoshaError::CorruptSegment(format!("failed to build vector index: {e}"))
}

/// One vector column's posting structure as stored: each posting's
/// centroid and member doc_seqs, in `vector.offsets` order. See
/// [`SegmentReader::vector_posting_layout`].
#[derive(Debug, Clone, PartialEq)]
pub struct VectorPostingLayout {
    pub dim: usize,
    /// The index's header version (see [`is_known_vector_index_version`]).
    pub version: u32,
    pub postings: Vec<VectorPostingMembers>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorPostingMembers {
    pub centroid: Vec<f32>,
    pub doc_seqs: Vec<u32>,
}

// ─── Vector index format (v2: posting-based, LIRE) ──────────────────────────
//
// `vector.idx` v2 is a magic-prefixed, self-describing file — a legacy (v1)
// file has no magic and starts directly with its `dim` field instead (a
// small u32, e.g. 128/384/1536); colliding with `VECTOR_MAGIC` would require
// an oddly specific "dimension," the same reasoning `INVERTED_MAGIC`'s doc
// comment (above `is_split_inverted_version`) uses for `inverted.idx`.
//
// Layout:
//   vector.idx:     [magic][version][dim][total_count] then, per posting in
//                    the same order `vector.offsets` lists them, that
//                    posting's live entries concatenated: [id:u32][f32×dim]
//                    each. Self-parseable as one flat (id, vector) list even
//                    without the sidecar (see `parse_vector_idx_eager`) —
//                    posting *boundaries* live only in the sidecar.
//   vector.offsets: [magic][version][dim][posting_count] then, per posting:
//                    [centroid:f32×dim][offset:u64][length:u32] into
//                    vector.idx, plus — version >= RADIUS_AWARE_VECTOR_INDEX_VERSION
//                    only — [radius:f32] (max cosine distance from centroid
//                    to any live member; see that constant's doc comment).
//                    Versions 6–8 append [p50:f32][p90:f32] to each record.
//                    Small — always resident once read (mirrors
//                    `doc_store.offsets`/`DocStoreAccess::Lazy`).
//
// Four-way read dispatch (see `SegmentReader::open_with_footer_options`):
// no `vector.idx` at all -> no vectors (unchanged from today); sidecar
// present and valid -> lazy (centroids resident, entries seek+read per
// posting on demand); magic present but sidecar missing/corrupt -> eager
// full parse of the v2 blob into a flat `VectorStore`, served by exact
// `flat_knn`; no magic -> legacy v1 parse, also served by `flat_knn`.
// No branch builds an ANN structure — that happens at write time only
// (issue #126: open-path `build_hnsw` was a rayon all-core, minutes-long
// build at bench scale, and admission control turned it into 100% 429s).

/// Magic prefix of a v2 `vector.idx` ("KVE2", little-endian u32).
pub const VECTOR_MAGIC: u32 = u32::from_le_bytes(*b"KVE2");
/// File name of the clustered vector index.
pub const VECTOR_IDX_FILE: &str = "vector.idx";

/// Callback a reader calls with byte ranges of one vector column's idx file
/// (`{segment_dir}/{file}`: `vector.idx`, or `vector.<n>.idx` for column
/// slot `n`, #204) it is about to read but does not hold locally (#245).
/// After it returns,
/// those ranges should be readable from the whole file or the span cache
/// (`span_cache`) for as long as the reader keeps the returned holds (the
/// fetched spans that are only in memory, see `span_cache::PendingSpan`);
/// any still missing fail the search as an IO error.
pub type VectorSpanFetch<'a> =
    &'a (dyn Fn(&Path, &str, &[(u64, u64)]) -> span_cache::SpanHolds + Sync);

/// Cold byte limit for optional exact shortlist expansion. The baseline
/// shortlist is always scored, regardless of this limit.
#[derive(Clone, Copy)]
pub struct ShortlistHydrationLimit {
    pub max_bytes: u64,
    pub coalesce_gap: u64,
}

impl ShortlistHydrationLimit {
    pub const UNLIMITED: Self = Self {
        max_bytes: u64::MAX,
        coalesce_gap: 0,
    };
}

/// A kNN probe's restriction (filter, tombstones or both): `true` for a
/// document that may be a hit. `Sync` because one probe's postings are
/// scored on several threads (see [`KNN_PARALLEL_MIN_POSTINGS`]).
pub type KnnAccept<'a> = &'a (dyn Fn(u32) -> bool + Sync);

/// The fewest postings one task of a budgeted kNN probe scans; a probe
/// with fewer than twice this many is scanned serially on its caller's
/// thread. A 1536-d f32 posting of ~90 vectors scores in ~50 µs (staging,
/// `evalruns/exp-knn-groups-segments`), so a task is at least ~0.8 ms of
/// work: far above rayon's per-task cost, and small enough that a
/// 1,600-posting probe splits across every core of the pool.
const KNN_PARALLEL_MIN_POSTINGS: usize = 16;

/// Postings fetched per call when a restricted kNN probe runs past its
/// budget (see `knn_search_within_filtered`).
const VECTOR_PREFETCH_CHUNK: usize = 8;

/// Most postings one prefetch's scan refetches, one at a time, when a
/// posting it covered is no longer local by the time it is scanned (see
/// [`PrefetchHolds::refetch`]). A backstop for a span file evicted from
/// disk mid-probe, not a second fetch path: past it the scan fails as
/// before rather than make one serial GET per posting of a segment.
const VECTOR_REFETCH_MAX: usize = 8;

/// What [`SegmentReader::prefetch_vector_postings`] keeps readable until
/// the postings it was handed have been scanned: the spans it fetched that
/// are only in memory, and the decoded postings it skipped fetching
/// because the vector cache held them. Those are pinned here, so a cache
/// eviction between the prefetch and the scan (another request's insert,
/// or this probe's own second-touch admissions) cannot leave a skipped
/// posting with no local copy (finding 31). Dropping it early makes those
/// postings unreadable, hence `must_use`, as for [`span_cache::SpanHolds`].
///
/// It also carries the fetch, for the one bounded refetch of a posting
/// that is still not local when scanned (see [`Self::refetch`]).
#[must_use = "the prefetched postings are readable only while their holds live"]
struct PrefetchHolds<'f> {
    spans: span_cache::SpanHolds,
    decoded: HashMap<usize, SharedVectorPosting>,
    fetch: Option<VectorSpanFetch<'f>>,
    refetches: std::sync::atomic::AtomicUsize,
}

impl<'f> PrefetchHolds<'f> {
    fn new(fetch: Option<VectorSpanFetch<'f>>) -> Self {
        Self {
            spans: span_cache::SpanHolds::new(),
            decoded: HashMap::new(),
            fetch,
            refetches: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// The decoded posting `range_idx` the prefetch pinned, if any.
    fn pinned(&self, range_idx: usize) -> Option<&SharedVectorPosting> {
        self.decoded.get(&range_idx)
    }

    /// Fetch `[start, end)` of `file` once more, for a posting that is not
    /// local although the prefetch covered it: its span file was evicted
    /// from disk, or its queued write failed, after the prefetch looked.
    /// `None` without a fetch or once [`VECTOR_REFETCH_MAX`] refetches have
    /// been spent; otherwise the holds of the refetched span, to keep until
    /// it has been read.
    fn refetch(
        &self,
        segment_dir: &Path,
        file: &str,
        start: u64,
        end: u64,
    ) -> Option<span_cache::SpanHolds> {
        let fetch = self.fetch?;
        let spent = self
            .refetches
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if spent >= VECTOR_REFETCH_MAX {
            return None;
        }
        eprintln!(
            "WARN: vector posting [{start}, +{}) of {}/{file} not local after its prefetch — refetching it once",
            end - start,
            segment_dir.display()
        );
        Some(fetch(segment_dir, file, &[(start, end)]))
    }
}

/// Magic prefix of the `vector.offsets` sidecar ("KVOF", little-endian u32).
pub const VECTOR_OFFSETS_MAGIC: u32 = u32::from_le_bytes(*b"KVOF");
/// Version 1: vectors and centroids stored exactly as ingested (raw
/// magnitudes) — scoring must normalize per comparison.
pub const VECTOR_INDEX_VERSION: u32 = 1;
/// Version 2: every stored vector and centroid is unit-L2-normalized at
/// write time (zero vectors stay zero). Cosine then collapses to a plain
/// dot product, so the read path skips the two norms + sqrts per
/// comparison that dominate scoring at high `dim`. Scores are unchanged in
/// meaning: dot of unit vectors *is* the cosine of the originals.
pub const UNIT_NORM_VECTOR_INDEX_VERSION: u32 = 2;
/// Version 3: unit-norm (implies everything version 2 does — see
/// `is_unit_norm_vector_index_version`) plus a `radius` field per posting in
/// `vector.offsets`: the max cosine distance from that posting's centroid to
/// any of its live members. Ranking postings by
/// `(distance(query, centroid) - radius).max(0.0)` instead of raw centroid distance lets a
/// "diffuse" posting (mediocre centroid, but a genuinely close member
/// buried inside it) still get probed — see kosha-query's
/// `thin_global_budget_can_bury_the_true_neighbour_in_a_diluted_centroid`
/// for the failure mode this exists to fix at the source rather than
/// compensate for with a wider raw probe budget. Older sidecars (version 1
/// or 2) have no radius field on disk; readers treat that as radius = 0.0,
/// which degrades exactly to today's raw-centroid-distance ranking — no
/// regression, just no improvement, until a segment is rewritten.
pub const RADIUS_AWARE_VECTOR_INDEX_VERSION: u32 = 3;
/// Version 4 (#210): everything version 3 is (unit-norm vectors and
/// centroids, per-posting radius in `vector.offsets`), but each
/// `vector.idx` entry is scalar-quantized to i8: `[id:u32][scale:f32]
/// [i8×dim]` instead of `[id:u32][f32×dim]` — ~4x smaller at embedding
/// dimensions. `scale` is `max|x_i| / 127` of the unit vector, so `x_i ≈
/// scale * code_i` and a query scores with `scale * Σ q_i·code_i` (see
/// `kosha_vector_spfresh::dot_i8`). Centroids and radii stay f32 (they are
/// small and resident) and radii are computed from the exact vectors.
///
/// Written only when `KOSHA_VECTOR_QUANTIZATION` (or its per-field
/// override) asks for `i8`: a reader that predates this version cannot
/// read it, so the flag must stay off until every query pod runs a build
/// that knows it. The footer's `VectorFieldMeta::quantization` records the
/// choice per column; the header version alone decides how entries parse.
pub const I8_VECTOR_INDEX_VERSION: u32 = 4;
/// Version 5: everything version 3 is, but each `vector.idx` entry is a
/// RaBitQ 1-bit code of the entry's residual from its posting centroid
/// (see `kosha_vector_spfresh::encode_rabitq`): `[id:u32]
/// [residual_norm:f32][ip:f32][bits: rabitq_code_bytes(dim)]`. At
/// `dim = 1024` that is 140 bytes instead of 4100 (f32) or 1032 (i8).
/// The code needs its posting's centroid to decode, so a column without a
/// valid `vector.offsets` cannot fall back to the eager flat scan; it is
/// served as degraded instead.
///
/// Scores are estimates with a per-entry error bound; the probe rescores
/// the candidates the bound cannot rule out (at least `k *
/// vector_rescore_factor`) from `doc_vectors.bin`. Same rollout rule as
/// version 4: written only when `KOSHA_VECTOR_QUANTIZATION` (or a per-field
/// override) asks for `rabitq`, which must stay off until every query pod
/// reads this version.
pub const RABITQ_VECTOR_INDEX_VERSION: u32 = 5;
/// Posting radius quantiles, with the same f32 entry layout as version 3.
pub const QUANTILE_VECTOR_INDEX_VERSION: u32 = 6;
/// Posting radius quantiles, with the same i8 entry layout as version 4.
pub const I8_QUANTILE_VECTOR_INDEX_VERSION: u32 = 7;
/// Posting radius quantiles, with the same RaBitQ entry layout as version 5.
pub const RABITQ_QUANTILE_VECTOR_INDEX_VERSION: u32 = 8;
/// Version 9: everything version 3 is, but each `vector.idx` entry is the
/// unit vector in IEEE binary16: `[id:u32][f16×dim]`, half the bytes of an
/// f32 entry. Entries decode to f32 and score exactly like version 3 (no
/// rescoring; see `VectorQuantization::F16` for the error bound), so
/// `doc_vectors.bin` stays the segment's only full-precision copy. Written
/// only when `KOSHA_VECTOR_QUANTIZATION` (or a per-field override) asks
/// for `f16`, which must stay off until every pod reads this version. The
/// footer then records `"quantization": "f16"`, which an older release
/// cannot parse at all, and compaction never rewrites a lone segment, so
/// turning it on is one-way for the server version (as sized posting
/// shards are): roll back the setting, never the reader.
pub const F16_VECTOR_INDEX_VERSION: u32 = 9;
/// Posting radius quantiles, with the same f16 entry layout as version 9.
pub const F16_QUANTILE_VECTOR_INDEX_VERSION: u32 = 10;
/// Version 11 (#815): raw (unnormalized) f32 vectors & centroids for non-cosine
/// metrics (`euclidean_squared`, `dot_product`), with L2 posting radius quantiles.
pub const RAW_F32_QUANTILE_VECTOR_INDEX_VERSION: u32 = 11;
/// Version 12 (#815): raw (unnormalized) i8 vectors with stored squared L2 norm
/// `[id:u32][scale:f32][norm_sq:f32][i8×dim]` and raw f32 centroids, with L2
/// posting radius quantiles.
pub const RAW_I8_QUANTILE_VECTOR_INDEX_VERSION: u32 = 12;
/// Version 13 (#815): raw (unnormalized) RaBitQ codes with stored centroid
/// projection `[id:u32][residual_norm:f32][ip:f32][centroid_proj:f32][bits]`
/// and raw f32 centroids, with L2 posting radius quantiles.
pub const RAW_RABITQ_QUANTILE_VECTOR_INDEX_VERSION: u32 = 13;
/// Version 14 (#815): raw (unnormalized) binary16 vectors and raw f32 centroids,
/// with L2 posting radius quantiles.
pub const RAW_F16_QUANTILE_VECTOR_INDEX_VERSION: u32 = 14;

pub fn is_known_vector_index_version(version: u32) -> bool {
    version == VECTOR_INDEX_VERSION
        || version == UNIT_NORM_VECTOR_INDEX_VERSION
        || version == RADIUS_AWARE_VECTOR_INDEX_VERSION
        || version == I8_VECTOR_INDEX_VERSION
        || version == RABITQ_VECTOR_INDEX_VERSION
        || version == F16_VECTOR_INDEX_VERSION
        || has_radius_quantiles(version)
}

fn has_radius_quantiles(version: u32) -> bool {
    matches!(
        version,
        QUANTILE_VECTOR_INDEX_VERSION
            | I8_QUANTILE_VECTOR_INDEX_VERSION
            | RABITQ_QUANTILE_VECTOR_INDEX_VERSION
            | F16_QUANTILE_VECTOR_INDEX_VERSION
            | RAW_F32_QUANTILE_VECTOR_INDEX_VERSION
            | RAW_I8_QUANTILE_VECTOR_INDEX_VERSION
            | RAW_RABITQ_QUANTILE_VECTOR_INDEX_VERSION
            | RAW_F16_QUANTILE_VECTOR_INDEX_VERSION
    )
}

/// Whether `version` stores raw (unnormalized) vectors & centroids for a
/// non-cosine distance metric (#815).
pub fn is_raw_metric_vector_index_version(version: u32) -> bool {
    matches!(
        version,
        RAW_F32_QUANTILE_VECTOR_INDEX_VERSION
            | RAW_I8_QUANTILE_VECTOR_INDEX_VERSION
            | RAW_RABITQ_QUANTILE_VECTOR_INDEX_VERSION
            | RAW_F16_QUANTILE_VECTOR_INDEX_VERSION
    )
}

/// Whether `version`'s `vector.idx` entries are i8-quantized.
pub fn is_i8_vector_index_version(version: u32) -> bool {
    matches!(
        version,
        I8_VECTOR_INDEX_VERSION
            | I8_QUANTILE_VECTOR_INDEX_VERSION
            | RAW_I8_QUANTILE_VECTOR_INDEX_VERSION
    )
}

/// Whether `version`'s `vector.idx` entries are RaBitQ codes.
pub fn is_rabitq_vector_index_version(version: u32) -> bool {
    matches!(
        version,
        RABITQ_VECTOR_INDEX_VERSION
            | RABITQ_QUANTILE_VECTOR_INDEX_VERSION
            | RAW_RABITQ_QUANTILE_VECTOR_INDEX_VERSION
    )
}

/// Whether `version`'s `vector.idx` entries are binary16 vectors.
pub fn is_f16_vector_index_version(version: u32) -> bool {
    matches!(
        version,
        F16_VECTOR_INDEX_VERSION
            | F16_QUANTILE_VECTOR_INDEX_VERSION
            | RAW_F16_QUANTILE_VECTOR_INDEX_VERSION
    )
}

/// Whether `version`'s entries score approximately (i8 or RaBitQ), so the
/// probe rescores its shortlist at full precision.
fn is_quantized_vector_index_version(version: u32) -> bool {
    is_i8_vector_index_version(version) || is_rabitq_vector_index_version(version)
}

/// Bytes of one `vector.idx` entry (id included) for `version`.
fn vector_entry_size(dim: u32, version: u32) -> usize {
    if version == RAW_I8_QUANTILE_VECTOR_INDEX_VERSION {
        4 + 4 + 4 + dim as usize
    } else if is_i8_vector_index_version(version) {
        4 + 4 + dim as usize
    } else if version == RAW_RABITQ_QUANTILE_VECTOR_INDEX_VERSION {
        4 + 4 + 4 + 4 + kosha_vector_spfresh::rabitq_code_bytes(dim as usize)
    } else if is_rabitq_vector_index_version(version) {
        4 + 4 + 4 + kosha_vector_spfresh::rabitq_code_bytes(dim as usize)
    } else if is_f16_vector_index_version(version) {
        4 + 2 * dim as usize
    } else {
        4 + 4 * dim as usize
    }
}

/// Whether `version` stores unit-L2-normalized vectors/centroids (cosine
/// versions 2..=10). Raw non-cosine versions (11..=14) keep original vector
/// norms and MUST NOT take the unit-norm dot-only cosine fast path (#815).
pub fn is_unit_norm_vector_index_version(version: u32) -> bool {
    matches!(
        version,
        UNIT_NORM_VECTOR_INDEX_VERSION
            | RADIUS_AWARE_VECTOR_INDEX_VERSION
            | I8_VECTOR_INDEX_VERSION
            | RABITQ_VECTOR_INDEX_VERSION
            | QUANTILE_VECTOR_INDEX_VERSION
            | I8_QUANTILE_VECTOR_INDEX_VERSION
            | RABITQ_QUANTILE_VECTOR_INDEX_VERSION
            | F16_VECTOR_INDEX_VERSION
            | F16_QUANTILE_VECTOR_INDEX_VERSION
    )
}

/// `magic(4) + version(4) + dim(4) + total_count(4)`.
const VECTOR_IDX_HEADER_LEN: usize = 16;
/// `magic(4) + version(4) + dim(4) + posting_count(4)`.
const VECTOR_OFFSETS_HEADER_LEN: usize = 16;

/// One posting's parsed sidecar entry: its centroid plus the byte range in
/// `vector.idx` holding its live entries. `radius` is `0.0` when parsed from
/// a pre-radius-aware sidecar (version 1 or 2) — that degrades ranking
/// exactly to raw centroid distance, the pre-existing behavior, not a wrong
/// answer.
#[derive(Debug, Clone)]
struct VectorPostingIndex {
    centroid: Vec<f32>,
    offset: u64,
    length: u32,
    radius: f32,
    radius_quantiles: Option<[f32; 2]>,
}

/// Nearest-rank cosine distance percentiles for a posting's members.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PostingRadii {
    pub p50: f32,
    pub p90: f32,
    pub max: f32,
}

impl PostingRadii {
    /// Sort the distances in place and summarize them. Empty postings have
    /// radius zero at every percentile.
    pub fn from_distances(distances: &mut [f32]) -> Self {
        distances.sort_unstable_by(f32::total_cmp);
        let at = |percent: usize| {
            let rank = (distances.len() * percent).div_ceil(100);
            distances
                .get(rank.saturating_sub(1))
                .copied()
                .unwrap_or(0.0)
        };
        Self {
            p50: at(50),
            p90: at(90),
            max: at(100),
        }
    }
}

/// Serializes posting snapshots (as produced by `ClusterIndex::snapshot`) to
/// the v2 `vector.idx` + `vector.offsets` byte layout: `vector.idx` is
/// streamed to `idx_out` one posting at a time (as
/// [`SegmentReader::rewrite_vector_column_rabitq`] does), and its length is
/// returned with the `vector.offsets` bytes.
fn write_vector_index_v2(
    dim: u32,
    postings: &[kosha_vector_spfresh::PostingSnapshot],
    version: u32,
    metric: DistanceMetric,
    idx_out: &mut impl Write,
) -> std::io::Result<(usize, Vec<u8>)> {
    let total_count: u32 = postings.iter().map(|p| p.entries.len() as u32).sum();
    let header = vector_file_header(VECTOR_MAGIC, version, dim, total_count);
    idx_out.write_all(&header)?;
    let mut written = header.len();
    let mut offsets_buf =
        vector_file_header(VECTOR_OFFSETS_MAGIC, version, dim, postings.len() as u32);
    let mut encoder = VectorPostingEncoder::new(dim, version, metric);
    let mut body = Vec::new();
    for p in postings {
        body.clear();
        encoder.encode(p, written as u64, &mut body, &mut offsets_buf);
        idx_out.write_all(&body)?;
        written += body.len();
    }
    Ok((written, offsets_buf))
}

/// [`write_vector_index_v2`] into memory: `(vector.idx, vector.offsets)`.
#[cfg(test)]
fn encode_vector_index_v2(
    dim: u32,
    postings: &[kosha_vector_spfresh::PostingSnapshot],
    version: u32,
) -> (Vec<u8>, Vec<u8>) {
    let mut idx = Vec::new();
    let (_, offsets) =
        write_vector_index_v2(dim, postings, version, DistanceMetric::Cosine, &mut idx)
            .expect("writing to a Vec cannot fail");
    (idx, offsets)
}

/// `[magic][version][dim][count]`: the 16-byte header both `vector.idx`
/// (count = entries) and `vector.offsets` (count = postings) start with.
fn vector_file_header(magic: u32, version: u32, dim: u32, count: u32) -> Vec<u8> {
    let mut header = Vec::with_capacity(VECTOR_IDX_HEADER_LEN);
    for word in [magic, version, dim, count] {
        header.extend_from_slice(&word.to_le_bytes());
    }
    header
}

/// Encodes one posting at a time into the v2 layout of `version`: the body
/// of [`encode_vector_index_v2`], shared with
/// [`SegmentReader::rewrite_vector_column_rabitq`], which streams a column
/// posting by posting instead of holding all of it.
struct VectorPostingEncoder {
    metric: DistanceMetric,
    radius_aware: bool,
    quantile_aware: bool,
    quantized: bool,
    raw_i8: bool,
    raw_rabitq: bool,
    half: bool,
    rabitq: Option<kosha_vector_spfresh::RaBitQRotation>,
    codes: Vec<i8>,
    bits: Vec<u8>,
    distances: Vec<f32>,
}

impl VectorPostingEncoder {
    fn new(dim: u32, version: u32, metric: DistanceMetric) -> Self {
        Self {
            metric,
            radius_aware: version >= RADIUS_AWARE_VECTOR_INDEX_VERSION,
            quantile_aware: has_radius_quantiles(version),
            quantized: is_i8_vector_index_version(version),
            raw_i8: version == RAW_I8_QUANTILE_VECTOR_INDEX_VERSION,
            raw_rabitq: version == RAW_RABITQ_QUANTILE_VECTOR_INDEX_VERSION,
            half: is_f16_vector_index_version(version),
            rabitq: is_rabitq_vector_index_version(version)
                .then(|| kosha_vector_spfresh::RaBitQRotation::new(dim as usize)),
            codes: Vec::with_capacity(dim as usize),
            bits: Vec::new(),
            distances: Vec::new(),
        }
    }

    /// Appends `p`'s entries to `idx_buf` and its record to `offsets_buf`.
    /// `idx_base` is how many bytes of `vector.idx` precede `idx_buf`, so
    /// the record's offset is `idx_base + idx_buf.len()` (0 when `idx_buf`
    /// is the whole file).
    fn encode(
        &mut self,
        p: &kosha_vector_spfresh::PostingSnapshot,
        idx_base: u64,
        idx_buf: &mut Vec<u8>,
        offsets_buf: &mut Vec<u8>,
    ) {
        let start = idx_buf.len();
        let rotated_centroid = self
            .rabitq
            .as_ref()
            .filter(|_| self.raw_rabitq)
            .map(|rot| rot.apply(&p.centroid));
        for (id, v) in &p.entries {
            idx_buf.extend_from_slice(&id.to_le_bytes());
            if let Some(rotation) = &self.rabitq {
                let code =
                    kosha_vector_spfresh::encode_rabitq(rotation, v, &p.centroid, &mut self.bits);
                idx_buf.extend_from_slice(&code.residual_norm.to_le_bytes());
                idx_buf.extend_from_slice(&code.ip.to_le_bytes());
                if let Some(rc) = &rotated_centroid {
                    let cproj = kosha_vector_spfresh::rabitq_code_dot_rotated(&self.bits, rc);
                    idx_buf.extend_from_slice(&cproj.to_le_bytes());
                }
                idx_buf.extend_from_slice(&self.bits);
            } else if self.quantized {
                let scale = kosha_vector_spfresh::quantize_i8(v, &mut self.codes);
                idx_buf.extend_from_slice(&scale.to_le_bytes());
                if self.raw_i8 {
                    let norm_sq = kosha_vector_spfresh::dot(v, v);
                    idx_buf.extend_from_slice(&norm_sq.to_le_bytes());
                }
                idx_buf.extend(self.codes.iter().map(|&c| c as u8));
            } else if self.half {
                for &x in v {
                    idx_buf.extend_from_slice(&half::f16::from_f32(x).to_le_bytes());
                }
            } else {
                for &x in v {
                    idx_buf.extend_from_slice(&x.to_le_bytes());
                }
            }
        }
        let offset = idx_base + start as u64;
        let length = (idx_buf.len() - start) as u32;

        for &x in &p.centroid {
            offsets_buf.extend_from_slice(&x.to_le_bytes());
        }
        offsets_buf.extend_from_slice(&offset.to_le_bytes());
        offsets_buf.extend_from_slice(&length.to_le_bytes());
        if self.quantile_aware {
            let metric = spfresh_metric(self.metric);
            self.distances.clear();
            self.distances.extend(p.entries.iter().map(|(_, v)| {
                kosha_vector_spfresh::metric_radius_distance(metric, &p.centroid, v)
            }));
            let radii = PostingRadii::from_distances(&mut self.distances);
            offsets_buf.extend_from_slice(&radii.max.to_le_bytes());
            offsets_buf.extend_from_slice(&radii.p50.to_le_bytes());
            offsets_buf.extend_from_slice(&radii.p90.to_le_bytes());
        } else if self.radius_aware {
            offsets_buf.extend_from_slice(&p.radius.to_le_bytes());
        }
    }
}

/// The first `VECTOR_IDX_HEADER_LEN` bytes of a `vector.idx` (fewer if the
/// file is shorter); `None` if it can't be opened or read.
fn read_vector_idx_header(idx_path: &Path) -> Option<Vec<u8>> {
    let mut header = Vec::with_capacity(VECTOR_IDX_HEADER_LEN);
    fs::File::open(idx_path)
        .ok()?
        .take(VECTOR_IDX_HEADER_LEN as u64)
        .read_to_end(&mut header)
        .ok()?;
    Some(header)
}

/// Whether `segment_dir`'s `vector.idx` is the clustered format, which is
/// always written together with a `vector.offsets` sidecar. Without the
/// sidecar such a segment is still searchable, but only by exact scan.
pub fn vector_index_needs_offsets(segment_dir: &Path) -> bool {
    vector_file_needs_offsets(segment_dir, VECTOR_IDX_FILE)
}

/// [`vector_index_needs_offsets`] for any vector column's idx file
/// (`vector.idx` or `vector.<n>.idx`, #204). `false` when the file is not
/// local.
pub fn vector_file_needs_offsets(segment_dir: &Path, idx_file: &str) -> bool {
    read_vector_idx_header(&segment_dir.join(idx_file))
        .is_some_and(|header| parse_vector_idx_header(&header).is_some())
}

/// One vector column a kNN on some field reads from a segment (#204) — see
/// [`knn_vector_columns`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnnVectorColumn {
    /// `vector.idx` or `vector.<n>.idx`.
    pub idx_file: String,
    /// Its offsets sidecar, when the column has one — or, for a legacy
    /// segment, may have one (only the idx header tells, see
    /// [`vector_file_needs_offsets`]).
    pub offsets_file: Option<String>,
    /// The single unnamed index of a segment written before vector
    /// columns existed.
    pub legacy: bool,
}

/// The vector columns a kNN on `field` reads, decided from the segment's
/// footer (#204): `field`'s own column when the footer lists columns
/// (nothing when it has none — another column's files are never fetched
/// for this query), else the one unnamed legacy index. `None` (no footer
/// known) is treated as legacy.
pub fn knn_vector_columns(footer: Option<&Footer>, field: &str) -> Vec<KnnVectorColumn> {
    match footer.and_then(|f| f.vector_fields.as_ref()) {
        Some(fields) => fields
            .iter()
            .filter(|meta| meta.name == field)
            .map(|meta| KnnVectorColumn {
                idx_file: meta.idx_file(),
                offsets_file: meta.offsets.then(|| meta.offsets_file()),
                legacy: false,
            })
            .collect(),
        None => vec![KnnVectorColumn {
            idx_file: VECTOR_IDX_FILE.to_string(),
            offsets_file: Some("vector.offsets".to_string()),
            legacy: true,
        }],
    }
}

/// Whether a kNN on a segment with this footer needs `doc_vectors.bin`
/// local: a legacy segment (no `vector_fields`) that stores its vectors
/// there, since the sidecar's field table is what binds its unnamed index
/// to a field name (#204, see [`SegmentReader::vector_field_status`]).
pub fn knn_needs_doc_vectors(footer: Option<&Footer>) -> bool {
    footer.is_some_and(|f| f.vector_fields.is_none() && f.doc_vectors)
}

/// Whether a query node should hold this segment's `doc_vectors.bin`
/// WHOLE, i.e. whether background promotion and warm-up fetch it.
///
/// Only a rescored (i8 / RaBitQ) column keeps it whole: every kNN on it
/// rescores its shortlist from it, and the whole file makes that read
/// local. Without it the rescore reads the shortlisted vectors by range
/// ([`SegmentReader::knn_exact_scores_fetching`]). An f32 or f16 column never
/// rescores, and every other reader works from ranges — page documents'
/// vectors ([`SegmentReader::doc_is_local`]), exact filtered kNN
/// (`knn_exact_filtered_fetching`) and global rescoring — so for f32
/// columns the whole file (as large as the f32 vector index) is never
/// worth its download or its disk. A legacy footer that lists no columns cannot say, so it keeps
/// the whole file as before. `false` when the segment has no sidecar.
pub fn doc_vectors_kept_whole(footer: &Footer) -> bool {
    footer.doc_vectors
        && footer
            .vector_fields
            .as_ref()
            .is_none_or(|cols| cols.iter().any(|c| c.quantization.rescores()))
}

/// An upper bound on `doc_vectors.bin`'s header length from the footer
/// alone, at least [`DOC_VECTORS_HEADER_PROBE`]: 12 bytes per entry, at
/// most one entry per document per vector column, plus the field table.
/// Reading this many bytes first fetches the whole header in one round
/// (any surplus is the first vectors). A legacy footer that lists no
/// columns gives the plain probe.
pub fn doc_vectors_header_estimate(footer: &Footer) -> u64 {
    let Some(cols) = footer.vector_fields.as_ref() else {
        return DOC_VECTORS_HEADER_PROBE;
    };
    let names: u64 = cols.iter().map(|c| 4 + c.name.len() as u64).sum();
    let entries = footer.doc_count as u64 * cols.len() as u64;
    (12 + names + 12 * entries).max(DOC_VECTORS_HEADER_PROBE)
}

/// [`doc_vectors_kept_whole`] for `segment_dir`'s local `footer.json`;
/// `false` if it can't be read (as [`segment_uses_doc_vectors`]).
pub fn segment_keeps_doc_vectors_whole(segment_dir: &Path) -> bool {
    SegmentReader::read_footer(segment_dir).is_ok_and(|footer| doc_vectors_kept_whole(&footer))
}

/// The files a kNN on `field` needs from `segment_dir` (#204), each paired
/// with whether the segment cannot be searched without it. Decided from
/// the local `footer.json`:
///
/// * a footer listing vector columns needs just `field`'s column (nothing
///   when it has none) — another column's files are never fetched for
///   this query;
/// * a legacy footer (or none readable) needs the one unnamed index —
///   `vector.offsets` only when `vector.idx` is in the clustered format,
///   see [`vector_index_needs_offsets`] — plus `doc_vectors.bin` when the
///   footer says vectors live there, since its field table is what binds
///   the unnamed index to a field name
///   (see [`SegmentReader::vector_field_status`]).
pub fn knn_vector_files(segment_dir: &Path, field: &str) -> Vec<(String, bool)> {
    let footer = SegmentReader::read_footer(segment_dir).ok();
    let mut files = Vec::new();
    for column in knn_vector_columns(footer.as_ref(), field) {
        if let Some(offsets) = column.offsets_file {
            let required =
                !column.legacy || vector_file_needs_offsets(segment_dir, &column.idx_file);
            files.push((column.idx_file, true));
            files.push((offsets, required));
        } else {
            files.push((column.idx_file, true));
        }
    }
    if knn_needs_doc_vectors(footer.as_ref()) {
        files.push((DOC_VECTORS_FILE.to_string(), true));
    }
    files
}

/// Every vector-index file `segment_dir`'s local footer lists (#204): each
/// column's idx file plus its offsets sidecar. A legacy footer (or none
/// readable) lists `vector.idx` and `vector.offsets`, whether or not the
/// segment has them.
pub fn vector_index_files(segment_dir: &Path) -> Vec<String> {
    match SegmentReader::read_footer(segment_dir)
        .ok()
        .and_then(|f| f.vector_fields)
    {
        Some(fields) => fields
            .iter()
            .flat_map(|meta| {
                let mut files = vec![meta.idx_file()];
                if meta.offsets {
                    files.push(meta.offsets_file());
                }
                files
            })
            .collect(),
        None => vec!["vector.idx".to_string(), "vector.offsets".to_string()],
    }
}

/// Whether every vector file `footer` says the segment has is local: each
/// column's idx file, its offsets sidecar where the writer emitted one,
/// and `doc_vectors.bin` when vectors are stored there (#243). For callers
/// that need a segment's vectors in full (merges, rewrites), as
/// [`filter_columns::filter_files_present`] is for its filter index.
///
/// A legacy footer (no `vector_fields`) cannot say whether the segment has
/// a vector index, so only its `doc_vectors.bin` is checked: requiring
/// `vector.idx` there would make every vectorless legacy segment
/// permanently incomplete.
pub fn vector_files_present(segment_dir: &Path, footer: &Footer) -> bool {
    let present = |name: &str| segment_dir.join(name).is_file();
    footer
        .vector_fields
        .iter()
        .flatten()
        .all(|meta| present(&meta.idx_file()) && (!meta.offsets || present(&meta.offsets_file())))
        && (!footer.doc_vectors || present(DOC_VECTORS_FILE))
}

/// Whether `v` is the `e1 = [1.0, 0.0, ..., 0.0]` placeholder vector written
/// by legacy Turbopuffer clients for rows that lack a real embedding.
pub fn is_e1_placeholder(v: &[f32]) -> bool {
    v.first().copied() == Some(1.0) && v[1..].iter().all(|&x| x == 0.0)
}

/// Result of inspecting `<offsets_file>` for placeholder-vector pruning via
/// [`SegmentReader::plan_prune_placeholder_vectors`].
#[derive(Debug, Clone)]
pub struct PlaceholderPrunePlan {
    pub field: String,
    pub old_slot: u32,
    pub new_slot: u32,
    pub idx_file: String,
    pub offsets_file: String,
    pub version: u32,
    pub dim: u32,
    pub metric: DistanceMetric,
    pub total_postings: usize,
    pub pure_placeholder_postings: usize,
    /// Byte spans `(start, end)` in `idx_file` of postings that are NOT pure
    /// `e1` placeholder postings and must be inspected for real vectors.
    pub candidate_ranges: Vec<(u64, u64)>,
    candidates: Vec<VectorPostingIndex>,
}

/// Outcome of [`SegmentReader::apply_prune_placeholder_vectors`].
#[derive(Debug, Clone)]
pub struct PrunePlaceholderResult {
    pub old_vectors: u32,
    pub kept_vectors: u32,
    pub old_postings: usize,
    pub kept_postings: usize,
    /// New immutable slot holding the pruned column, or `None` when zero real
    /// vectors remained and the column was removed from `footer.vector_fields`.
    pub new_slot: Option<u32>,
    /// Files written under the segment directory, in safe upload order (new
    /// slot files before `footer.json`).
    pub written_files: Vec<String>,
}

/// Parses a v2 `vector.idx`'s header only — `(dim, total_count, version)`.
/// `None` for anything that isn't a valid, recognized-version v2 header
/// (legacy file, truncated, corrupt, unknown version) — callers fall back
/// accordingly, never panic on untrusted disk content.
fn parse_vector_idx_header(data: &[u8]) -> Option<(u32, u32, u32)> {
    if data.len() < VECTOR_IDX_HEADER_LEN || data[0..4] != VECTOR_MAGIC.to_le_bytes() {
        return None;
    }
    let mut cursor = &data[4..];
    let version = read_u32_le(&mut cursor);
    if !is_known_vector_index_version(version) {
        return None;
    }
    let dim = read_u32_le(&mut cursor);
    let total_count = read_u32_le(&mut cursor);
    Some((dim, total_count, version))
}

/// Eager fallback: parses the *entire* v2 blob into a flat vector list,
/// ignoring posting boundaries — the same shape `read_vectors` already
/// produces for legacy files. Used when the header is valid but
/// `vector.offsets` is missing/corrupt, so vector search still works (just
/// without the lazy-hydration benefit) instead of losing it for the segment
/// entirely. Validates the file's total length against the header's
/// `total_count` before trusting any per-record read — a truncated file
/// returns `None`, same "never trust blindly" discipline as
/// `try_read_doc_index`'s doc-count cross-check.
fn parse_vector_idx_eager(data: &[u8]) -> Option<VectorStore> {
    let (dim, total_count, version) = parse_vector_idx_header(data)?;
    if is_rabitq_vector_index_version(version) {
        // RaBitQ codes are residuals from posting centroids, which live in
        // the sidecar this fallback is serving without.
        return None;
    }
    let record_size = vector_entry_size(dim, version);
    // Checked: a corrupt header's dim and count can overflow the product
    // (#257 fuzzing), which must read as corruption, not wrap or panic.
    let expected_len = (total_count as usize)
        .checked_mul(record_size)
        .and_then(|body| body.checked_add(VECTOR_IDX_HEADER_LEN))?;
    if data.len() != expected_len {
        return None;
    }
    // An i8 column served without its sidecar is dequantized: the flat
    // scan only knows f32 vectors, and this path is a fallback anyway.
    let vectors = match decode_posting_entries(&data[VECTOR_IDX_HEADER_LEN..], dim, version) {
        VectorPosting::RaBitQ { .. } => return None,
        posting => posting.dequantized(),
    };
    Some(VectorStore {
        vectors,
        dimensions: dim as usize,
    })
}

/// Parses `vector.offsets` into the lazy posting index. `expected_dim` and
/// `expected_version` cross-check against `vector.idx`'s own header (already
/// parsed by the caller) — any mismatch is treated as corruption, matching
/// the same "never trust one file over the other" discipline
/// `try_read_doc_index` applies to its doc-count check. The version check
/// matters since unit-norm (v2): a stale sidecar paired with a rewritten
/// blob could otherwise flip the scoring path. Also validates total file
/// length against the header-implied size before trusting any per-record
/// read.
fn parse_vector_offsets(
    data: &[u8],
    expected_dim: u32,
    expected_version: u32,
) -> Option<Vec<VectorPostingIndex>> {
    if data.len() < VECTOR_OFFSETS_HEADER_LEN || data[0..4] != VECTOR_OFFSETS_MAGIC.to_le_bytes() {
        return None;
    }
    let mut cursor = &data[4..];
    let version = read_u32_le(&mut cursor);
    if !is_known_vector_index_version(version) || version != expected_version {
        return None;
    }
    let dim = read_u32_le(&mut cursor);
    if dim != expected_dim {
        return None;
    }
    let posting_count = read_u32_le(&mut cursor);
    let radius_aware = version >= RADIUS_AWARE_VECTOR_INDEX_VERSION;
    let quantile_aware = has_radius_quantiles(version);
    let radius_bytes = if quantile_aware {
        12
    } else if radius_aware {
        4
    } else {
        0
    };
    let record_size = 4 * dim as usize + 8 + 4 + radius_bytes;
    // Checked, like `parse_vector_idx_eager`: overflow is corruption.
    let expected_len = (posting_count as usize)
        .checked_mul(record_size)
        .and_then(|body| body.checked_add(VECTOR_OFFSETS_HEADER_LEN))?;
    if data.len() != expected_len {
        return None;
    }
    let mut out = Vec::with_capacity(posting_count as usize);
    for _ in 0..posting_count {
        let mut centroid = Vec::with_capacity(dim as usize);
        for _ in 0..dim {
            centroid.push(read_f32_le(&mut cursor));
        }
        let offset = read_u64_le(&mut cursor);
        let length = read_u32_le(&mut cursor);
        let radius = if radius_aware {
            read_f32_le(&mut cursor)
        } else {
            0.0
        };
        let radius_quantiles = if quantile_aware {
            let p50 = read_f32_le(&mut cursor);
            let p90 = read_f32_le(&mut cursor);
            let valid = if is_raw_metric_vector_index_version(version) {
                p50.is_finite()
                    && p90.is_finite()
                    && radius.is_finite()
                    && 0.0 <= p50
                    && p50 <= p90
                    && p90 <= radius
            } else {
                0.0 <= p50 && p50 <= p90 && p90 <= radius && radius <= 2.0
            };
            if !valid {
                return None;
            }
            Some([p50, p90])
        } else {
            None
        };
        out.push(VectorPostingIndex {
            centroid,
            offset,
            length,
            radius,
            radius_quantiles,
        });
    }
    Some(out)
}

/// Parse a `vector.idx` / `vector.offsets` pair with the same parsers a
/// segment open uses (header, lazy sidecar, eager fallback), returning the
/// number of postings and of vectors recovered. For property tests and
/// fuzzing (#257): never panics, whatever the bytes.
#[doc(hidden)]
pub fn parse_vector_index_files(idx: &[u8], offsets: &[u8]) -> (Option<usize>, Option<usize>) {
    let Some((dim, _, version)) = parse_vector_idx_header(idx) else {
        return (None, None);
    };
    let postings = parse_vector_offsets(offsets, dim, version);
    if let Some(postings) = &postings {
        // Slice each posting the way a lazy read would, bounds-checked.
        for p in postings {
            let start = usize::try_from(p.offset).unwrap_or(usize::MAX);
            if let Some(bytes) = start
                .checked_add(p.length as usize)
                .and_then(|end| idx.get(start..end))
            {
                let _ = decode_posting_entries(bytes, dim, version);
            }
        }
    }
    let vectors = parse_vector_idx_eager(idx).map(|store| store.vectors.len());
    (postings.map(|p| p.len()), vectors)
}

/// Decodes one posting's raw entry bytes (sliced from `vector.idx` via a
/// `VectorPostingIndex`'s `offset`/`length`) for an index of `version`.
fn decode_posting_entries(mut cursor: &[u8], dim: u32, version: u32) -> VectorPosting {
    // record_size is always >= 4 (id alone, even at dim=0), so this never divides by zero.
    let record_size = vector_entry_size(dim, version);
    let count = cursor.len() / record_size;
    if is_i8_vector_index_version(version) {
        let dim = dim as usize;
        let has_norms = version == RAW_I8_QUANTILE_VECTOR_INDEX_VERSION;
        let mut ids = Vec::with_capacity(count);
        let mut scales = Vec::with_capacity(count);
        let mut norm_sqs = has_norms.then(|| Vec::with_capacity(count));
        let mut codes = Vec::with_capacity(count * dim);
        for _ in 0..count {
            ids.push(read_u32_le(&mut cursor));
            scales.push(read_f32_le(&mut cursor));
            if let Some(norms) = norm_sqs.as_mut() {
                norms.push(read_f32_le(&mut cursor));
            }
            codes.extend(cursor[..dim].iter().map(|&b| b as i8));
            cursor = &cursor[dim..];
        }
        return VectorPosting::I8 {
            dim,
            ids,
            scales,
            norm_sqs,
            codes,
        };
    }
    if is_rabitq_vector_index_version(version) {
        let code_bytes = kosha_vector_spfresh::rabitq_code_bytes(dim as usize);
        let has_cproj = version == RAW_RABITQ_QUANTILE_VECTOR_INDEX_VERSION;
        let mut ids = Vec::with_capacity(count);
        let mut codes = Vec::with_capacity(count);
        let mut centroid_projs = has_cproj.then(|| Vec::with_capacity(count));
        let mut bits = Vec::with_capacity(count * code_bytes);
        for _ in 0..count {
            ids.push(read_u32_le(&mut cursor));
            let residual_norm = read_f32_le(&mut cursor);
            let ip = read_f32_le(&mut cursor);
            if let Some(projs) = centroid_projs.as_mut() {
                projs.push(read_f32_le(&mut cursor));
            }
            codes.push(kosha_vector_spfresh::RaBitQCode { residual_norm, ip });
            bits.extend_from_slice(&cursor[..code_bytes]);
            cursor = &cursor[code_bytes..];
        }
        return VectorPosting::RaBitQ {
            code_bytes,
            ids,
            codes,
            centroid_projs,
            bits,
        };
    }
    let dim = dim as usize;
    let mut ids = Vec::with_capacity(count);
    let mut vectors = Vec::with_capacity(count * dim);
    if is_f16_vector_index_version(version) {
        decode_f16_entries_into(cursor, dim, &mut ids, &mut vectors);
    } else {
        decode_f32_entries_into(cursor, dim, &mut ids, &mut vectors);
    }
    VectorPosting::F32 { dim, ids, vectors }
}

/// [`decode_f32_entries_into`] for binary16 entries (`[doc_seq: u32][dim ×
/// f16]`, little endian): each vector widens to f32 exactly (every f16 is
/// an f32), so an f16 posting is held and scored as an f32 one. A 2-byte
/// aligned run of halves is widened in one slice conversion (`half`'s,
/// which uses the CPU's f16 instructions where it has them); otherwise
/// value by value. Both give the same bits. Trailing bytes short of one
/// entry are ignored.
fn decode_f16_entries_into(bytes: &[u8], dim: usize, ids: &mut Vec<u32>, vectors: &mut Vec<f32>) {
    use half::slice::{HalfBitsSliceExt, HalfFloatSliceExt};
    ids.clear();
    vectors.clear();
    // At least 4 (the id alone, at dim 0), so `chunks_exact` cannot panic.
    let record_size = 4 + 2 * dim;
    let count = bytes.len() / record_size;
    ids.reserve(count);
    vectors.resize(count * dim, 0.0);
    for (i, entry) in bytes.chunks_exact(record_size).enumerate() {
        let (id, raw) = entry.split_at(4);
        ids.push(u32::from_le_bytes([id[0], id[1], id[2], id[3]]));
        let out = &mut vectors[i * dim..(i + 1) * dim];
        match bytemuck::try_cast_slice::<u8, u16>(raw) {
            Ok(bits) if cfg!(target_endian = "little") => {
                bits.reinterpret_cast::<half::f16>()
                    .convert_to_f32_slice(out);
            }
            _ => {
                let (raw, _) = raw.as_chunks::<2>();
                for (x, b) in out.iter_mut().zip(raw) {
                    *x = half::f16::from_le_bytes(*b).to_f32();
                }
            }
        }
    }
}

/// Decodes a posting's f32 entries (`[doc_seq: u32][dim × f32]`, little
/// endian) into `ids` and the flat `vectors`, replacing what they held:
/// entry `i` is `ids[i]` with `vectors[i * dim..(i + 1) * dim]`. Each
/// vector is converted as one run of 4-byte chunks rather than a cursor
/// read per float, and nothing is allocated when the two `Vec`s already
/// have the capacity (#435: a probe reuses them across its postings).
/// Trailing bytes short of one entry are ignored.
fn decode_f32_entries_into(bytes: &[u8], dim: usize, ids: &mut Vec<u32>, vectors: &mut Vec<f32>) {
    ids.clear();
    vectors.clear();
    // At least 4 (the id alone, at dim 0), so `chunks_exact` cannot panic.
    let record_size = 4 + 4 * dim;
    let count = bytes.len() / record_size;
    ids.reserve(count);
    vectors.reserve(count * dim);
    for entry in bytes.chunks_exact(record_size) {
        let (id, floats) = entry.split_at(4);
        ids.push(u32::from_le_bytes([id[0], id[1], id[2], id[3]]));
        let (floats, _) = floats.as_chunks::<4>();
        vectors.extend(floats.iter().map(|b| f32::from_le_bytes(*b)));
    }
}

/// A posting's f32 entries viewed in place, without decoding: entry `i` is
/// `words[i * (dim + 1)]` (the id's bits) followed by its `dim` floats.
/// `None` when `bytes` is not 4-byte aligned or the target is big endian;
/// the caller then decodes with [`decode_f32_entries_into`]. Both give the
/// same ids and the same float bits. Trailing bytes short of one entry are
/// ignored.
fn f32_entries_in_place(bytes: &[u8], dim: usize) -> Option<&[f32]> {
    if !cfg!(target_endian = "little") {
        return None;
    }
    let record_size = 4 + 4 * dim;
    let whole = bytes.len() / record_size * record_size;
    bytemuck::try_cast_slice(&bytes[..whole]).ok()
}

/// [`for_each_f32_similarity`] over entries viewed in place by
/// [`f32_entries_in_place`].
fn for_each_f32_similarity_in_place(
    words: &[f32],
    dim: usize,
    accept: Option<KnnAccept<'_>>,
    f32_similarity: impl Fn(&[f32]) -> f32,
    mut emit: impl FnMut(u32, f32, f32),
) {
    for entry in words.chunks_exact(dim + 1) {
        let (id, vector) = entry.split_at(1);
        let id = id[0].to_bits();
        if accept.is_some_and(|accept| !accept(id)) {
            continue;
        }
        emit(id, f32_similarity(vector), 0.0);
    }
}

/// Calls `emit(id, similarity, 0.0)` for each flat f32 entry `accept` lets
/// through (see [`decode_f32_entries_into`] for the layout).
fn for_each_f32_similarity(
    ids: &[u32],
    vectors: &[f32],
    dim: usize,
    accept: Option<KnnAccept<'_>>,
    f32_similarity: impl Fn(&[f32]) -> f32,
    mut emit: impl FnMut(u32, f32, f32),
) {
    for (i, &id) in ids.iter().enumerate() {
        if accept.is_some_and(|accept| !accept(id)) {
            continue;
        }
        emit(id, f32_similarity(&vectors[i * dim..(i + 1) * dim]), 0.0);
    }
}

/// What [`VectorPosting::resident_bytes`] reports for an f32 posting of
/// `count` entries, known before it is decoded.
fn f32_posting_resident_bytes(count: usize, dim: usize) -> usize {
    std::mem::size_of::<VectorPosting>() + count * 4 + count * dim * 4
}

/// One vector posting's decoded live entries, in the encoding its
/// `vector.idx` stores (#210). Cached as-is, so an i8 column's posting
/// cache holds ~4x more postings in the same bytes.
#[derive(Debug, Clone, PartialEq)]
enum VectorPosting {
    /// Entry `i` is `ids[i]`, vector `vectors[i * dim..(i + 1) * dim]`:
    /// flat like the other variants (#435), so a cached posting is two
    /// allocations and its scan walks one contiguous run of floats.
    F32 {
        dim: usize,
        ids: Vec<u32>,
        vectors: Vec<f32>,
    },
    /// Entry `i` is `ids[i]`, scale `scales[i]`, optional exact squared norm
    /// `norm_sqs[i]` (version 12 raw i8), codes `codes[i * dim..(i + 1) * dim]`.
    I8 {
        dim: usize,
        ids: Vec<u32>,
        scales: Vec<f32>,
        norm_sqs: Option<Vec<f32>>,
        codes: Vec<i8>,
    },
    /// RaBitQ codes (versions 5, 8, 13). Entry `i` is `ids[i]`, `codes[i]`,
    /// optional centroid projection `centroid_projs[i]` (version 13 raw RaBitQ),
    /// bits `bits[i * code_bytes..(i + 1) * code_bytes]`. Only scorable with
    /// the posting's centroid (see [`ProbeQuery`]).
    RaBitQ {
        code_bytes: usize,
        ids: Vec<u32>,
        codes: Vec<kosha_vector_spfresh::RaBitQCode>,
        centroid_projs: Option<Vec<f32>>,
        bits: Vec<u8>,
    },
}

/// A kNN query prepared once per vector column, for scoring that column's
/// postings with [`VectorPosting::for_each_similarity`].
struct ProbeQuery<'q> {
    metric: DistanceMetric,
    /// The query unit-normalized for cosine quantized columns, or the raw query
    /// for non-cosine quantized columns (`euclidean_squared`, `dot_product`).
    unit: std::borrow::Cow<'q, [f32]>,
    /// `‖query‖²` for raw i8 Euclidean distance estimation.
    query_norm_sq: f32,
    /// The rotated query lookup table, for a RaBitQ column.
    rabitq: Option<std::sync::Arc<kosha_vector_spfresh::RaBitQQuery>>,
    /// An i8 entry's error bound per unit of its `scale` (#381).
    i8_error_per_scale: f32,
}

/// How an i8 entry's error bound is derived (#381, global rescoring only;
/// `KOSHA_KNN_I8_BOUND`).
///
/// * `strict` (default): each coordinate was rounded to the nearest code,
///   so `|x_i - scale * code_i| <= scale / 2` and the estimate is within
///   `scale / 2 * ||q||_1` of the exact dot product. A guarantee, but a
///   loose one at high dimension (`||q||_1` of a unit 1024-dim query is
///   ~25).
/// * `probabilistic`: treats the rounding errors as independent and
///   uniform on `[-scale/2, scale/2]`, so the error has standard deviation
///   `scale * ||q||_2 / sqrt(12)`; the bound is `RABITQ_EPSILON0` of those
///   (the same confidence the RaBitQ bound uses). Not a guarantee.
fn i8_error_per_scale(unit_query: &[f32]) -> f32 {
    static PROBABILISTIC: OnceLock<bool> = OnceLock::new();
    let probabilistic = *PROBABILISTIC.get_or_init(|| {
        matches!(
            std::env::var("KOSHA_KNN_I8_BOUND")
                .ok()
                .as_deref()
                .map(str::trim),
            Some("probabilistic")
        )
    });
    // Slack for f32 accumulation in `dot_i8` and in the exact cosine the
    // bound is compared against.
    const SLACK: f32 = 1e-4;
    if probabilistic {
        let l2 = unit_query.iter().map(|x| x * x).sum::<f32>().sqrt();
        kosha_vector_spfresh::RABITQ_EPSILON0 * l2 / 12f32.sqrt() + SLACK
    } else {
        0.5 * unit_query.iter().map(|x| x.abs()).sum::<f32>() + SLACK
    }
}

/// `KOSHA_VECTOR_DOT_LANES`, read once: accumulator lanes of the f32 dot
/// that kNN posting scans score f32 entries with (#382). `8` (the default)
/// is [`kosha_vector_spfresh::dot`], exactly as before; `16`, `32` or `64`
/// use [`kosha_vector_spfresh::dot_lanes`], whose sums differ in the last
/// float bits. Experimental: for measuring the FMA latency chain on the
/// bench host, together with the image's `KOSHA_RUSTFLAGS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DotLanes {
    Eight,
    Sixteen,
    ThirtyTwo,
    SixtyFour,
}

impl DotLanes {
    fn from_env() -> Self {
        static LANES: OnceLock<DotLanes> = OnceLock::new();
        *LANES.get_or_init(|| Self::parse(std::env::var("KOSHA_VECTOR_DOT_LANES").ok().as_deref()))
    }

    fn parse(raw: Option<&str>) -> Self {
        match raw.map(str::trim) {
            None | Some("") | Some("8") => Self::Eight,
            Some("16") => Self::Sixteen,
            Some("32") => Self::ThirtyTwo,
            Some("64") => Self::SixtyFour,
            Some(other) => {
                eprintln!("WARN: KOSHA_VECTOR_DOT_LANES={other} not 8|16|32|64 — using 8");
                Self::Eight
            }
        }
    }

    fn dot(self, a: &[f32], b: &[f32]) -> f32 {
        match self {
            Self::Eight => kosha_vector_spfresh::dot(a, b),
            Self::Sixteen => kosha_vector_spfresh::dot_lanes::<16>(a, b),
            Self::ThirtyTwo => kosha_vector_spfresh::dot_lanes::<32>(a, b),
            Self::SixtyFour => kosha_vector_spfresh::dot_lanes::<64>(a, b),
        }
    }

    fn l2_squared(self, a: &[f32], b: &[f32]) -> f32 {
        match self {
            Self::Eight => kosha_vector_spfresh::l2_squared(a, b),
            Self::Sixteen => kosha_vector_spfresh::l2_squared_lanes::<16>(a, b),
            Self::ThirtyTwo => kosha_vector_spfresh::l2_squared_lanes::<32>(a, b),
            Self::SixtyFour => kosha_vector_spfresh::l2_squared_lanes::<64>(a, b),
        }
    }

    /// [`kosha_vector_spfresh::cosine_similarity`] with this dot.
    fn cosine_similarity(self, a: &[f32], b: &[f32]) -> f32 {
        if self == Self::Eight {
            return kosha_vector_spfresh::cosine_similarity(a, b);
        }
        let d = self.dot(a, b);
        let (na, nb) = (self.dot(a, a).sqrt(), self.dot(b, b).sqrt());
        if na == 0.0 || nb == 0.0 {
            return 0.0;
        }
        1.0 - (1.0 - (d / (na * nb)).clamp(-1.0, 1.0))
    }
}

/// `KOSHA_VECTOR_RABITQ_ESTIMATOR`, read once: how a RaBitQ column's codes
/// are scored at query time (#382). `lut` (the default) is the per-byte
/// lookup table; `popcount` quantizes the rotated query to 4 bits and
/// scores with AND + popcount (RaBitQ §3.3.2). Query-time only: the
/// on-disk codes are the same either way.
fn rabitq_estimator() -> kosha_vector_spfresh::RaBitQEstimator {
    static ESTIMATOR: OnceLock<kosha_vector_spfresh::RaBitQEstimator> = OnceLock::new();
    *ESTIMATOR.get_or_init(|| {
        parse_rabitq_estimator(
            std::env::var("KOSHA_VECTOR_RABITQ_ESTIMATOR")
                .ok()
                .as_deref(),
        )
    })
}

fn parse_rabitq_estimator(raw: Option<&str>) -> kosha_vector_spfresh::RaBitQEstimator {
    use kosha_vector_spfresh::RaBitQEstimator;
    match raw.map(str::trim) {
        None | Some("") => RaBitQEstimator::Lut,
        Some(raw) => RaBitQEstimator::parse(raw).unwrap_or_else(|| {
            eprintln!("WARN: KOSHA_VECTOR_RABITQ_ESTIMATOR={raw} not lut|popcount — using lut");
            RaBitQEstimator::Lut
        }),
    }
}

/// x86-64 target features above the baseline that this binary was compiled
/// with (`-C target-cpu=x86-64-v3` turns on `avx2`, `fma`, `bmi2` and
/// `popcnt`). Empty on the default image and on other architectures.
fn compiled_x86_features() -> Vec<&'static str> {
    let x86 = cfg!(target_arch = "x86_64");
    [
        ("popcnt", cfg!(target_feature = "popcnt")),
        ("avx2", cfg!(target_feature = "avx2")),
        ("fma", cfg!(target_feature = "fma")),
        ("bmi2", cfg!(target_feature = "bmi2")),
        ("avx512f", cfg!(target_feature = "avx512f")),
    ]
    .into_iter()
    .filter(|&(_, enabled)| x86 && enabled)
    .map(|(name, _)| name)
    .collect()
}

/// The experimental #382 kernel configuration in effect, for one startup
/// log line: `None` when everything is at its default (neither
/// `KOSHA_VECTOR_DOT_LANES` nor `KOSHA_VECTOR_RABITQ_ESTIMATOR` set, and a
/// baseline-x86-64 build), so a default server logs nothing new. Reading it
/// also resolves both settings, so an unknown value warns at startup rather
/// than on the first kNN query. The benchmark checks this line to confirm
/// that a run's `server_env` / `rustflags` actually took effect.
pub fn experimental_vector_kernels_summary() -> Option<String> {
    let env_set = |key: &str| {
        std::env::var(key)
            .map(|v| !v.trim().is_empty())
            .unwrap_or(false)
    };
    let lanes = DotLanes::from_env();
    let estimator = rabitq_estimator();
    let features = compiled_x86_features();
    let any_set = env_set("KOSHA_VECTOR_DOT_LANES")
        || env_set("KOSHA_VECTOR_RABITQ_ESTIMATOR")
        || !features.is_empty();
    any_set.then(|| format_vector_kernels_summary(lanes, estimator, &features))
}

fn format_vector_kernels_summary(
    lanes: DotLanes,
    estimator: kosha_vector_spfresh::RaBitQEstimator,
    features: &[&str],
) -> String {
    let lanes = match lanes {
        DotLanes::Eight => 8,
        DotLanes::Sixteen => 16,
        DotLanes::ThirtyTwo => 32,
        DotLanes::SixtyFour => 64,
    };
    let estimator = match estimator {
        kosha_vector_spfresh::RaBitQEstimator::Lut => "lut",
        kosha_vector_spfresh::RaBitQEstimator::Popcount4 => "popcount",
    };
    let features = if features.is_empty() {
        "baseline".to_string()
    } else {
        features.join(",")
    };
    format!(
        "vector kernels (#382, experimental): dot_lanes={lanes} \
         rabitq_estimator={estimator} x86_features={features}"
    )
}

/// The [`kosha_vector_spfresh::RaBitQQuery`] for `query` (unit-normalized when
/// `unit_norm` is true, raw when false). Cached per thread so a query probing
/// many segments builds its lookup table once per scoring thread.
fn rabitq_query_for(
    query: &[f32],
    unit_norm: bool,
) -> std::sync::Arc<kosha_vector_spfresh::RaBitQQuery> {
    type Last = Option<(
        bool,
        Vec<f32>,
        std::sync::Arc<kosha_vector_spfresh::RaBitQQuery>,
    )>;
    thread_local! {
        static LAST: std::cell::RefCell<Last> = const { std::cell::RefCell::new(None) };
    }
    LAST.with(|last| {
        let mut last = last.borrow_mut();
        if let Some((was_unit, prev, built)) = last.as_ref() {
            if *was_unit == unit_norm && prev.as_slice() == query {
                return std::sync::Arc::clone(built);
            }
        }
        let rotation = kosha_vector_spfresh::RaBitQRotation::new(query.len());
        let built = std::sync::Arc::new(if unit_norm {
            kosha_vector_spfresh::RaBitQQuery::with_estimator(&rotation, query, rabitq_estimator())
        } else {
            kosha_vector_spfresh::RaBitQQuery::with_estimator_raw(
                &rotation,
                query,
                rabitq_estimator(),
            )
        });
        *last = Some((unit_norm, query.to_vec(), std::sync::Arc::clone(&built)));
        built
    })
}

impl VectorPosting {
    /// Approximate heap + inline bytes, for the posting cache's budget.
    fn resident_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + match self {
                VectorPosting::F32 { ids, vectors, .. } => ids.len() * 4 + vectors.len() * 4,
                VectorPosting::I8 {
                    ids,
                    scales,
                    norm_sqs,
                    codes,
                    ..
                } => {
                    ids.len() * 4
                        + scales.len() * 4
                        + norm_sqs.as_ref().map_or(0, |n| n.len() * 4)
                        + codes.len()
                }
                VectorPosting::RaBitQ {
                    ids,
                    codes,
                    centroid_projs,
                    bits,
                    ..
                } => {
                    ids.len() * 4
                        + codes.len() * std::mem::size_of::<kosha_vector_spfresh::RaBitQCode>()
                        + centroid_projs.as_ref().map_or(0, |p| p.len() * 4)
                        + bits.len()
                }
            }
    }

    /// Calls `emit(id, rank_score, error_bound)` for every entry `accept`
    /// lets through (all of them when `None`). Rank scores are higher-is-better
    /// in the column's metric (`cos` for `Cosine`, `-d²` for `EuclideanSquared`,
    /// `dot` for `DotProduct`) with additive error bounds.
    fn for_each_similarity(
        &self,
        accept: Option<KnnAccept<'_>>,
        f32_similarity: impl Fn(&[f32]) -> f32,
        probe: &ProbeQuery<'_>,
        centroid: &[f32],
        mut emit: impl FnMut(u32, f32, f32),
    ) {
        match self {
            VectorPosting::F32 { dim, ids, vectors } => {
                for_each_f32_similarity(ids, vectors, *dim, accept, f32_similarity, emit);
            }
            VectorPosting::I8 {
                dim,
                ids,
                scales,
                norm_sqs,
                codes,
            } => {
                for (i, (&id, &scale)) in ids.iter().zip(scales).enumerate() {
                    if accept.is_some_and(|accept| !accept(id)) {
                        continue;
                    }
                    let entry = &codes[i * dim..(i + 1) * dim];
                    match probe.metric {
                        DistanceMetric::Cosine => {
                            let sim = kosha_vector_spfresh::dot_i8(&probe.unit, entry, scale);
                            emit(id, sim.clamp(-1.0, 1.0), scale * probe.i8_error_per_scale);
                        }
                        DistanceMetric::EuclideanSquared => {
                            let v_norm_sq = norm_sqs.as_ref().map_or(1.0, |n| n[i]);
                            let d2 = kosha_vector_spfresh::l2_squared_i8(
                                &probe.unit,
                                probe.query_norm_sq,
                                entry,
                                scale,
                                v_norm_sq,
                            );
                            emit(id, -d2, 2.0 * scale * probe.i8_error_per_scale);
                        }
                        DistanceMetric::DotProduct => {
                            let sim = kosha_vector_spfresh::dot_i8(&probe.unit, entry, scale);
                            emit(id, sim, scale * probe.i8_error_per_scale);
                        }
                    }
                }
            }
            VectorPosting::RaBitQ {
                code_bytes,
                ids,
                codes,
                centroid_projs,
                bits,
            } => {
                let Some(query) = probe.rabitq.as_ref() else {
                    return;
                };
                match probe.metric {
                    DistanceMetric::Cosine => {
                        let centroid_dot = kosha_vector_spfresh::dot(&probe.unit, centroid);
                        for (i, (&id, code)) in ids.iter().zip(codes).enumerate() {
                            if accept.is_some_and(|accept| !accept(id)) {
                                continue;
                            }
                            let entry = &bits[i * code_bytes..(i + 1) * code_bytes];
                            let (sim, err) = query.estimate(code, entry, centroid_dot);
                            emit(id, sim.clamp(-1.0, 1.0), err);
                        }
                    }
                    DistanceMetric::EuclideanSquared => {
                        let centroid_l2_sq =
                            kosha_vector_spfresh::l2_squared(&probe.unit, centroid);
                        for (i, (&id, code)) in ids.iter().zip(codes).enumerate() {
                            if accept.is_some_and(|accept| !accept(id)) {
                                continue;
                            }
                            let entry = &bits[i * code_bytes..(i + 1) * code_bytes];
                            let cproj = centroid_projs.as_ref().map_or(0.0, |p| p[i]);
                            let (d2, err) =
                                query.estimate_l2_squared(code, entry, cproj, centroid_l2_sq);
                            emit(id, -d2, err);
                        }
                    }
                    DistanceMetric::DotProduct => {
                        let centroid_dot = kosha_vector_spfresh::dot(&probe.unit, centroid);
                        for (i, (&id, code)) in ids.iter().zip(codes).enumerate() {
                            if accept.is_some_and(|accept| !accept(id)) {
                                continue;
                            }
                            let entry = &bits[i * code_bytes..(i + 1) * code_bytes];
                            let (sim, err) = query.estimate(code, entry, centroid_dot);
                            emit(id, sim, err);
                        }
                    }
                }
            }
        }
    }

    /// The entries as f32 vectors (an i8 posting dequantized). RaBitQ
    /// entries cannot be decoded without their centroid: ids only, with
    /// empty vectors — callers that need vectors exclude version 5 first.
    fn dequantized(self) -> Vec<(u32, Vec<f32>)> {
        match self {
            VectorPosting::RaBitQ { ids, .. } => {
                ids.into_iter().map(|id| (id, Vec::new())).collect()
            }
            VectorPosting::F32 { dim, ids, vectors } => ids
                .into_iter()
                .enumerate()
                .map(|(i, id)| (id, vectors[i * dim..(i + 1) * dim].to_vec()))
                .collect(),
            VectorPosting::I8 {
                dim,
                ids,
                scales,
                codes,
                ..
            } => ids
                .into_iter()
                .zip(scales)
                .enumerate()
                .map(|(i, (id, scale))| {
                    let entry = &codes[i * dim..(i + 1) * dim];
                    (id, kosha_vector_spfresh::dequantize_i8(entry, scale))
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod posting_scan_tests;

#[cfg(test)]
mod vector_build_golden_tests;

#[cfg(test)]
mod bound_stop_tests;

#[cfg(test)]
mod posting_shard_tests;

#[cfg(test)]
mod centroid_codes_tests;

#[cfg(test)]
mod centroid_cap_tests;

#[cfg(test)]
mod vector_index_v2_tests {
    use super::*;

    fn sample_postings() -> Vec<kosha_vector_spfresh::PostingSnapshot> {
        vec![
            kosha_vector_spfresh::PostingSnapshot {
                centroid: vec![1.0, 0.0],
                entries: vec![(0, vec![1.0, 0.0]), (1, vec![0.9, 0.1])],
                radius: 0.0,
            },
            kosha_vector_spfresh::PostingSnapshot {
                centroid: vec![0.0, 1.0],
                entries: vec![(2, vec![0.0, 1.0])],
                radius: 0.0,
            },
        ]
    }

    #[test]
    fn rewrite_profile_matches_whole_postings_in_remapped_order() {
        let seed = |doc_seqs, dropped| VectorSeedPosting {
            centroid: vec![1.0, 0.0],
            doc_seqs,
            dropped,
        };
        let group = |postings| SeedGroup {
            postings,
            reference: None,
        };
        let seeds = vec![
            group(vec![seed(vec![3, 0], 0), seed(vec![2], 1)]),
            group(vec![seed(vec![1, 0], 0)]),
        ];
        let postings = sample_postings();
        for version in [RADIUS_AWARE_VECTOR_INDEX_VERSION, I8_VECTOR_INDEX_VERSION] {
            let (idx, offsets) = encode_vector_index_v2(2, &postings, version);
            let bytes = idx.len() + offsets.len();
            let entry_bytes = vector_entry_size(2, version);
            let profile =
                VectorPostingRewriteProfile::measure(&seeds, &postings, entry_bytes, bytes);
            assert_eq!(profile.input_postings_examined, 3);
            assert_eq!(profile.output_postings, 2);
            assert_eq!(profile.membership_unchanged_postings, 1);
            assert_eq!(profile.index_bytes_written, bytes);
            assert_eq!(profile.membership_unchanged_payload_bytes, 2 * entry_bytes);
            assert_eq!(
                profile.membership_changed_bytes_estimate,
                entry_bytes + VECTOR_IDX_HEADER_LEN + offsets.len()
            );
        }
    }

    /// Distinct, non-zero, non-uniform radii so a round trip is a real
    /// check — `sample_postings()` above stays radius-0.0 for the format
    /// tests that predate radius-awareness and aren't about it.
    fn sample_postings_with_radius() -> Vec<kosha_vector_spfresh::PostingSnapshot> {
        vec![
            kosha_vector_spfresh::PostingSnapshot {
                centroid: vec![1.0, 0.0],
                entries: vec![(0, vec![1.0, 0.0]), (1, vec![0.9, 0.1])],
                radius: 0.123,
            },
            kosha_vector_spfresh::PostingSnapshot {
                centroid: vec![0.0, 1.0],
                entries: vec![(2, vec![0.0, 1.0])],
                radius: 0.456,
            },
        ]
    }

    #[test]
    fn round_trips_header_and_posting_boundaries() {
        let postings = sample_postings();
        let (idx_bytes, offsets_bytes) = encode_vector_index_v2(2, &postings, VECTOR_INDEX_VERSION);

        let (dim, total_count, version) =
            parse_vector_idx_header(&idx_bytes).expect("valid v2 header");
        assert_eq!(version, VECTOR_INDEX_VERSION);
        assert_eq!(dim, 2);
        assert_eq!(total_count, 3);

        let parsed_offsets =
            parse_vector_offsets(&offsets_bytes, dim, VECTOR_INDEX_VERSION).expect("valid sidecar");
        assert_eq!(parsed_offsets.len(), 2);
        assert_eq!(parsed_offsets[0].centroid, vec![1.0, 0.0]);
        assert_eq!(parsed_offsets[1].centroid, vec![0.0, 1.0]);

        for (i, entry) in parsed_offsets.iter().enumerate() {
            let slice =
                &idx_bytes[entry.offset as usize..(entry.offset as usize + entry.length as usize)];
            let decoded = decode_posting_entries(slice, dim, VECTOR_INDEX_VERSION);
            assert_eq!(
                f32_posting_resident_bytes(postings[i].entries.len(), dim as usize),
                decoded.resident_bytes()
            );
            assert_eq!(decoded.dequantized(), postings[i].entries);
        }
    }

    #[test]
    fn radius_round_trips_only_at_radius_aware_version() {
        let postings = sample_postings_with_radius();

        // At the radius-aware version, radius is written and read back
        // exactly.
        let (_idx_bytes, offsets_bytes) =
            encode_vector_index_v2(2, &postings, RADIUS_AWARE_VECTOR_INDEX_VERSION);
        let parsed = parse_vector_offsets(&offsets_bytes, 2, RADIUS_AWARE_VECTOR_INDEX_VERSION)
            .expect("valid sidecar");
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].radius, 0.123);
        assert_eq!(parsed[1].radius, 0.456);

        // At an older version, radius is never written to disk at all (not
        // just ignored) — a pre-radius-aware sidecar is genuinely smaller,
        // and a reader sees 0.0, the value that degrades exactly to
        // pre-existing raw-centroid-distance behavior.
        let (_idx_bytes_v2, offsets_bytes_v2) =
            encode_vector_index_v2(2, &postings, UNIT_NORM_VECTOR_INDEX_VERSION);
        assert!(
            offsets_bytes_v2.len() < offsets_bytes.len(),
            "a v2 sidecar must be smaller than a v3 one for the same postings \
             — the radius field must not be written"
        );
        let parsed_v2 = parse_vector_offsets(&offsets_bytes_v2, 2, UNIT_NORM_VECTOR_INDEX_VERSION)
            .expect("valid sidecar");
        assert_eq!(parsed_v2[0].radius, 0.0);
        assert_eq!(parsed_v2[1].radius, 0.0);
    }

    #[test]
    fn quantile_radius_changes_probe_order_without_changing_entry_encoding() {
        let postings = [
            kosha_vector_spfresh::PostingSnapshot {
                centroid: vec![0.0, 1.0],
                entries: (0..8)
                    .map(|id| (id, vec![0.0, 1.0]))
                    .chain([(8, vec![0.75f32.sqrt(), 0.5]), (9, vec![0.0, -1.0])])
                    .collect(),
                radius: 2.0,
            },
            kosha_vector_spfresh::PostingSnapshot {
                centroid: vec![0.6, 0.8],
                entries: vec![(10, vec![0.6, 0.8])],
                radius: 0.0,
            },
        ];
        assert_eq!(KnnProbeRadius::parse(None), KnnProbeRadius::Max);
        assert_eq!(KnnProbeRadius::parse(Some("p50")), KnnProbeRadius::P50);
        assert_eq!(KnnProbeRadius::parse(Some("p90")), KnnProbeRadius::P90);
        assert_eq!(KnnProbeRadius::parse(Some("invalid")), KnnProbeRadius::Max);

        for (old, new) in [
            (
                RADIUS_AWARE_VECTOR_INDEX_VERSION,
                QUANTILE_VECTOR_INDEX_VERSION,
            ),
            (I8_VECTOR_INDEX_VERSION, I8_QUANTILE_VECTOR_INDEX_VERSION),
            (
                RABITQ_VECTOR_INDEX_VERSION,
                RABITQ_QUANTILE_VECTOR_INDEX_VERSION,
            ),
        ] {
            let (old_idx, old_offsets) = encode_vector_index_v2(2, &postings, old);
            let (new_idx, new_offsets) = encode_vector_index_v2(2, &postings, new);
            assert_eq!(parse_vector_idx_header(&new_idx), Some((2, 11, new)));
            assert_eq!(
                &new_idx[VECTOR_IDX_HEADER_LEN..],
                &old_idx[VECTOR_IDX_HEADER_LEN..]
            );
            assert_eq!(new_offsets.len() - old_offsets.len(), 8 * postings.len());
            assert!(parse_vector_offsets(&new_offsets, 2, old).is_none());
            assert!(parse_vector_offsets(&new_offsets[..new_offsets.len() - 1], 2, new).is_none());
            let parsed = parse_vector_offsets(&new_offsets, 2, new).unwrap();
            assert_eq!(parsed[0].radius, 2.0);
            assert_eq!(parsed[0].radius_quantiles, Some([0.0, 0.5]));
            let mut corrupt = new_offsets;
            let p50 = VECTOR_OFFSETS_HEADER_LEN + 8 + 8 + 4 + 4;
            corrupt[p50..p50 + 4].copy_from_slice(&1.0f32.to_le_bytes());
            assert!(parse_vector_offsets(&corrupt, 2, new).is_none());

            let open = |records, version| {
                LazyVectorIndex::from_parsed(
                    Path::new(VECTOR_IDX_FILE),
                    0,
                    2,
                    version,
                    records,
                    None,
                )
            };
            let mut current = open(parsed, new);
            let mut legacy = open(parse_vector_offsets(&old_offsets, 2, old).unwrap(), old);
            let query = [1.0, 0.0];
            for (mode, expected, first) in [
                (KnnProbeRadius::Max, 0.0, 0),
                (KnnProbeRadius::P50, 1.0, 1),
                (KnnProbeRadius::P90, 0.5, 1),
            ] {
                current.probe_radius = mode;
                legacy.probe_radius = mode;
                assert_eq!(legacy.probe_radii(), &[2.0, 0.0]);
                let scores = SegmentReader::centroid_scores(&current, &query, 1.0);
                assert_eq!(scores[0], expected);
                assert_eq!(KnnSegmentRanking::rank_all(&scores)[0].0, first);
                assert_eq!(
                    SegmentReader::centroid_scores_at(&current, &query, &[0, 1], 1.0),
                    scores
                );
                if let Some(bounds) = SegmentReader::centroid_score_bounds(&current, &query, 1.0) {
                    for (i, score) in scores.into_iter().enumerate() {
                        assert!(bounds.lower[i] <= score && score <= bounds.upper[i]);
                    }
                }
            }
        }
    }

    #[test]
    fn quantile_write_tier_keeps_max_radii_from_exact_members() {
        let column = vec![(0, vec![2.0, 0.0]), (1, vec![0.0, 3.0])];
        for (quantization, older, newer) in [
            (
                VectorQuantization::F32,
                RADIUS_AWARE_VECTOR_INDEX_VERSION,
                QUANTILE_VECTOR_INDEX_VERSION,
            ),
            (
                VectorQuantization::I8,
                I8_VECTOR_INDEX_VERSION,
                I8_QUANTILE_VECTOR_INDEX_VERSION,
            ),
            (
                VectorQuantization::RaBitQ,
                RABITQ_VECTOR_INDEX_VERSION,
                RABITQ_QUANTILE_VECTOR_INDEX_VERSION,
            ),
        ] {
            let (old_offsets, _) = SegmentWriter::encode_vector_column(
                column.clone(),
                None,
                quantization,
                4,
                DistanceMetric::Cosine,
                VectorRebuildTrigger::default(),
                None,
                false,
                &mut std::io::sink(),
            )
            .unwrap();
            let mut idx = Vec::new();
            let (new_offsets, _) = SegmentWriter::encode_vector_column(
                column.clone(),
                None,
                quantization,
                5,
                DistanceMetric::Cosine,
                VectorRebuildTrigger::default(),
                None,
                false,
                &mut idx,
            )
            .unwrap();
            assert_eq!(parse_vector_idx_header(&idx), Some((2, 2, newer)));
            let old = parse_vector_offsets(&old_offsets, 2, older).unwrap();
            let new = parse_vector_offsets(&new_offsets, 2, newer).unwrap();
            assert_eq!(old.len(), new.len());
            for (old, new) in old.iter().zip(&new) {
                assert_eq!(old.radius, new.radius);
                assert_eq!(new.radius_quantiles.unwrap()[1], new.radius);
            }
        }
    }

    #[test]
    fn eager_fallback_recovers_flat_vector_list_without_sidecar() {
        let postings = sample_postings();
        let (idx_bytes, _offsets_bytes) =
            encode_vector_index_v2(2, &postings, VECTOR_INDEX_VERSION);
        let store = parse_vector_idx_eager(&idx_bytes).expect("valid v2 blob");
        assert_eq!(store.dimensions, 2);
        let mut ids: Vec<u32> = store.vectors.iter().map(|(id, _)| *id).collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![0, 1, 2]);
    }

    #[test]
    fn legacy_header_has_no_magic_and_is_rejected() {
        // A legacy v1 file starts with `dim` directly — using a real
        // dimension value here proves it can never collide with the v2
        // magic.
        let mut legacy = Vec::new();
        legacy.extend_from_slice(&128u32.to_le_bytes());
        legacy.extend_from_slice(&0u32.to_le_bytes());
        assert!(parse_vector_idx_header(&legacy).is_none());
    }

    #[test]
    fn truncated_vector_idx_is_rejected_not_panicked_on() {
        let postings = sample_postings();
        let (mut idx_bytes, _offsets_bytes) =
            encode_vector_index_v2(2, &postings, VECTOR_INDEX_VERSION);
        idx_bytes.truncate(idx_bytes.len() - 3);
        assert!(parse_vector_idx_eager(&idx_bytes).is_none());
    }

    #[test]
    fn truncated_offsets_sidecar_is_rejected_not_panicked_on() {
        let postings = sample_postings();
        let (_idx_bytes, mut offsets_bytes) =
            encode_vector_index_v2(2, &postings, VECTOR_INDEX_VERSION);
        offsets_bytes.truncate(offsets_bytes.len() - 3);
        assert!(parse_vector_offsets(&offsets_bytes, 2, VECTOR_INDEX_VERSION).is_none());
    }

    #[test]
    fn dim_mismatch_between_files_is_rejected() {
        let postings = sample_postings();
        let (_idx_bytes, offsets_bytes) =
            encode_vector_index_v2(2, &postings, VECTOR_INDEX_VERSION);
        // vector.idx claims dim=3, but the sidecar was built for dim=2.
        assert!(parse_vector_offsets(&offsets_bytes, 3, VECTOR_INDEX_VERSION).is_none());
    }

    #[test]
    fn version_mismatch_between_files_is_rejected() {
        let postings = sample_postings();
        // Sidecar written raw (v1) but vector.idx claims unit-norm (v2):
        // trusting the pair would score raw-magnitude vectors with the
        // dot-only path — reject, falling back to the eager parse.
        let (_idx_bytes, offsets_bytes) =
            encode_vector_index_v2(2, &postings, VECTOR_INDEX_VERSION);
        assert!(parse_vector_offsets(&offsets_bytes, 2, UNIT_NORM_VECTOR_INDEX_VERSION).is_none());
    }

    #[test]
    fn write_vectors_v2_then_parse_round_trips_through_a_real_backend() {
        let dir = std::env::temp_dir().join(format!("kosha-v2-vec-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let mut writer = SegmentWriter::new(SegmentId("s1".into()), dir.clone());
        writer.add_document(
            DocumentId("d0".into()),
            vec![Field {
                name: "v".into(),
                field_type: FieldType::Vector,
                value: "[1.0,0.0]".into(),
            }],
        );
        writer.add_document(
            DocumentId("d1".into()),
            vec![Field {
                name: "v".into(),
                field_type: FieldType::Vector,
                value: "[0.0,1.0]".into(),
            }],
        );
        writer.write_vectors_v2().unwrap();

        let data = fs::read(dir.join("vector.idx")).unwrap();
        let (dim, total_count, version) = parse_vector_idx_header(&data).expect("valid v2 header");
        assert_eq!(dim, 2);
        assert_eq!(total_count, 2);
        // The real writer defaults to the radius-aware version (write gate 4).
        assert_eq!(version, RADIUS_AWARE_VECTOR_INDEX_VERSION);

        let offsets_data = fs::read(dir.join("vector.offsets")).unwrap();
        let postings = parse_vector_offsets(&offsets_data, dim, version).expect("valid sidecar");
        // Two docs, opposite corners — one posting (well under
        // min_posting_size), radius must be the real distance from the
        // (unit-norm) centroid to whichever of the two is farther, not 0.0.
        assert!(
            postings.iter().any(|p| p.radius > 0.0),
            "default writer must persist a real (non-placeholder) radius"
        );
        let mut ids: Vec<u32> = postings
            .iter()
            .flat_map(|p| {
                decode_posting_entries(
                    &data[p.offset as usize..(p.offset + p.length as u64) as usize],
                    dim,
                    version,
                )
                .dequantized()
            })
            .map(|(id, _)| id)
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![0, 1]);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn unit_norm_writes_store_unit_vectors_and_score_like_cosine() {
        let dir = std::env::temp_dir().join(format!("kosha-v2-unitnorm-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        // Deliberately non-unit magnitudes: cosine must ignore them, and the
        // stored representation must not preserve them.
        let originals: Vec<(&str, Vec<f32>)> = vec![
            ("d0", vec![3.0, 0.0, 0.0]),
            ("d1", vec![0.0, 0.5, 0.0]),
            ("d2", vec![4.0, 4.0, 0.0]),
            ("d3", vec![0.0, 0.0, 10.0]),
        ];
        let mut writer = SegmentWriter::new(SegmentId("s1".into()), dir.clone());
        for (id, v) in &originals {
            writer.add_document(
                DocumentId(id.to_string()),
                vec![Field::vector("embedding", v.clone())],
            );
        }
        writer.backend.create_dir_all("").unwrap();
        writer.write_doc_store().unwrap();
        writer.write_inverted_index().unwrap();
        writer.write_filters().unwrap();
        let vector_fields = writer.write_vectors_v2().unwrap();
        writer
            .write_footer(Bm25Params::default(), vector_fields, Vec::new())
            .unwrap();

        // On disk: header says unit-norm, and every stored vector and
        // centroid actually is unit-L2.
        let data = fs::read(dir.join("vector.idx")).unwrap();
        let (dim, _, version) = parse_vector_idx_header(&data).expect("valid header");
        assert_eq!(version, RADIUS_AWARE_VECTOR_INDEX_VERSION);
        let store = parse_vector_idx_eager(&data).expect("valid blob");
        for (_, v) in &store.vectors {
            let norm = kosha_vector_spfresh::dot(v, v).sqrt();
            assert!((norm - 1.0).abs() < 1e-5, "stored vector not unit: {norm}");
        }
        let offsets_data = fs::read(dir.join("vector.offsets")).unwrap();
        for p in parse_vector_offsets(&offsets_data, dim, version).expect("valid sidecar") {
            let norm = kosha_vector_spfresh::dot(&p.centroid, &p.centroid).sqrt();
            assert!((norm - 1.0).abs() < 1e-5, "centroid not unit: {norm}");
        }

        // Dot-only scoring must reproduce the cosine similarities of the
        // *original* raw-magnitude vectors (up to float rounding).
        let reader = SegmentReader::open(dir.clone()).unwrap();
        assert!(reader.has_lazy_vector_index());
        let query = [2.0, 1.0, 0.0];
        let results = reader
            .knn_search(&query, originals.len(), 16)
            .expect("lazy index")
            .unwrap();
        assert_eq!(results.len(), originals.len());
        for (doc_seq, sim) in results {
            let expected =
                kosha_vector_spfresh::cosine_similarity(&query, &originals[doc_seq as usize].1);
            assert!(
                (sim - expected as f64).abs() < 1e-5,
                "doc {doc_seq}: dot-path {sim} vs cosine {expected}"
            );
        }

        let _ = fs::remove_dir_all(&dir);
    }
}

// ─── Inverted index format (v2: lazy, zero-parse-at-open) ───────────────────

/// Magic prefix of a v2 `inverted.idx` ("KINV" bytes, little-endian u32).
/// A legacy (v1) file starts with its term count instead — colliding with
/// this value would require ~1.26 billion distinct terms in one segment, so
/// the magic doubles as the format discriminator for the read-side fallback.
pub const INVERTED_MAGIC: u32 = u32::from_le_bytes(*b"KINV");
/// Inline-lazy version: table + term pool + postings all in `inverted.idx`.
const INLINE_INVERTED_VERSION: u32 = 2;
/// Fixed-width split version: table + term pool in `inverted.idx`, postings in
/// `postings-*.bin` shard files.
const FIXED_SPLIT_INVERTED_VERSION: u32 = 3;
/// Varint/delta split version: same table as v3, with posting blobs encoded
/// as varints and delta-coded doc ids/positions.
pub const SPLIT_INVERTED_VERSION: u32 = 4;
/// Skip-pointer split version: v4's TOC + shard layout, but each term's
/// blob span is `[n_postings][skip table][scoring bytes][positions bytes]`.
/// Scoring (BM25/WAND) decodes only `(doc_id, tf)` pairs, block by block;
/// the per-128-posting skip entries (`last_doc_id`, byte length, `max_tf`,
/// `min_field_length`) let block-max WAND read upper bounds straight from
/// the index and skip whole blocks without ever varint-decoding them.
/// Positions are decoded only by the full [`SegmentReader::postings`] path
/// (phrase queries, legacy consumers).
pub const SKIP_SPLIT_INVERTED_VERSION: u32 = 5;
/// Experimental bit-packed skip-split version (#386): byte-for-byte the v5
/// span layout and skip table, but every *full* 128-posting scoring block
/// is frame-of-reference bit-packed (SIMD-BP128 layout, see
/// [`bitpack`]) instead of varint pairs. A term's partial last block and
/// the positions section stay v5 varints. Written only when
/// `KOSHA_POSTINGS_WRITE_VERSION=6`; never the default.
pub const BITPACKED_SKIP_SPLIT_INVERTED_VERSION: u32 = 6;
/// Experimental v7 (#386): v6 full scoring blocks, singleton scoring
/// blocks implied by their skip entry, and packed position delta groups
/// per scoring block. Position counts normally come from a posting's tf;
/// field norms keys use a marked varint stream with explicit counts.
pub const PACKED_POSITIONS_INVERTED_VERSION: u32 = 7;
const NO_POSITIONS_MARKER: u8 = 34;
const EXPLICIT_POSITION_COUNTS_MARKER: u8 = 35;

fn is_field_norms_key(term: &str) -> bool {
    term.strip_prefix('\0')
        .and_then(|s| s.strip_suffix('\0'))
        .is_some_and(kosha_core::fields::is_indexable_field_name)
}

/// THE canonical "is this a split-format inverted TOC?" predicate. Every
/// site that dispatches on split-ness (the server's posting-blob hydration
/// gate, `SplitInvertedIndex::detect`, format probes) must call this
/// instead of enumerating versions locally: a version list that drifts
/// between the hydration gate and the reader is exactly the PR #83
/// silent-zero-hits bug — the reader accepts the segment while hydration
/// never fetches its blobs.
pub fn is_split_inverted_version(version: u32) -> bool {
    version == TIERED_SPLIT_INVERTED_VERSION
        || version == FIXED_SPLIT_INVERTED_VERSION
        || version == SPLIT_INVERTED_VERSION
        || version == SKIP_SPLIT_INVERTED_VERSION
        || version == BITPACKED_SKIP_SPLIT_INVERTED_VERSION
        || version == PACKED_POSITIONS_INVERTED_VERSION
        || version == BLOCKED_SPLIT_INVERTED_VERSION
}

/// The inverted-postings version the writer emits —
/// `KOSHA_POSTINGS_WRITE_VERSION`, accepted values `4` (varint-delta
/// split), `5` (skip-split), `6` (bit-packed scoring blocks) and `7`
/// (experimental: bit-packed scoring and positions, #386); default `6`.
/// On 10M MS MARCO, v6 postings are 10.3% smaller than v5 and warm OR
/// p50/p99 is 7-10% lower (#386). This is the mixed-fleet
/// rollout/rollback gate: a reader only understands versions up to its own
/// build, so during a rolling deploy (writer upgraded before all query
/// replicas) or ahead of a possible rollback, set `5` until the whole
/// fleet reads v6 — segments written as v6 are permanently unreadable by
/// pre-v6 binaries (before d7a6ec7). Read once (segments are finalized
/// frequently).
fn postings_write_version() -> u32 {
    static VERSION: OnceLock<u32> = OnceLock::new();
    *VERSION.get_or_init(|| {
        match std::env::var("KOSHA_POSTINGS_WRITE_VERSION")
            .ok()
            .as_deref()
        {
            Some("4") => SPLIT_INVERTED_VERSION,
            Some("5") => SKIP_SPLIT_INVERTED_VERSION,
            Some("6") | None => BITPACKED_SKIP_SPLIT_INVERTED_VERSION,
            Some("7") => PACKED_POSITIONS_INVERTED_VERSION,
            Some(other) => {
                eprintln!(
                    "WARN: KOSHA_POSTINGS_WRITE_VERSION={other} not supported \
                     (accepted: 4, 5, 6, 7) — writing v{BITPACKED_SKIP_SPLIT_INVERTED_VERSION}"
                );
                BITPACKED_SKIP_SPLIT_INVERTED_VERSION
            }
        }
    })
}

/// Default weight of a posting's radius in its probe-ranking score: raw
/// centroid distance (#458). On 10M MS MARCO at the 5% budget, `1.0` gave
/// tie-tolerant recall@10 0.833 and `0.0` gave 0.971 for the same
/// postings probed (bench run 45694987243).
pub const DEFAULT_KNN_PROBE_RADIUS_ALPHA: f32 = 0.0;

/// The score a kNN probe ranks and admits postings by (#384):
/// `(distance - alpha * radius).max(0.0)`, where `distance` is the query's
/// cosine distance to the posting's centroid and `radius` the selected
/// member-distance percentile. This is a ranking heuristic, not a bound
/// on member distance: cosine distance is not a metric.
///
/// - `alpha = 0.0` (default since #458): raw centroid distance, as SPANN
///   and plain IVF rank.
/// - `alpha = 1.0`: full radius weight, bit-identical to the ranking
///   before #384 when using the max radius. Outlier members inflate max
///   radii, so most scores clamp to 0 and tie at the cutoff.
/// - in between: partial credit for spread. At 1024 dimensions a
///   posting's radius is close to typical centroid distances, so the full
///   radius weight ranks many diffuse postings near zero; a smaller
///   alpha is the experiment.
///
/// The global cutoff (kosha-query `knn_plan`) and each segment's own
/// ranking both go through this function, so the two sides always compare
/// the same units.
pub fn centroid_probe_score(distance: f32, radius: f32, alpha: f32) -> f32 {
    (distance - alpha * radius).max(0.0)
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum KnnProbeRadius {
    #[default]
    Max,
    P50,
    P90,
}

impl KnnProbeRadius {
    fn parse(raw: Option<&str>) -> Self {
        match raw {
            None | Some("max") => Self::Max,
            Some("p50") => Self::P50,
            Some("p90") => Self::P90,
            Some(other) => {
                eprintln!("WARN: KOSHA_KNN_PROBE_RADIUS={other} not supported (accepted: max, p50, p90) — using max");
                Self::Max
            }
        }
    }

    fn from_env() -> Self {
        static RADIUS: OnceLock<KnnProbeRadius> = OnceLock::new();
        *RADIUS.get_or_init(|| Self::parse(std::env::var("KOSHA_KNN_PROBE_RADIUS").ok().as_deref()))
    }
}

/// Whether `KOSHA_KNN_PROBE_RADIUS` ranks postings by a radius quantile
/// (`p50`/`p90`) rather than the maximum radius every planner stores.
pub fn knn_probe_radius_uses_quantiles() -> bool {
    KnnProbeRadius::from_env() != KnnProbeRadius::Max
}

/// `KOSHA_KNN_PROBE_RADIUS_ALPHA` (#384; default 0.0 since #458, raw
/// centroid distance; 1.0 restores the pre-#458 ranking): the radius
/// weight in [`centroid_probe_score`].
/// Accepts a finite value `>= 0`; anything else keeps the default with a
/// warning. Read once per process.
pub fn knn_probe_radius_alpha() -> f32 {
    static ALPHA: OnceLock<f32> = OnceLock::new();
    *ALPHA.get_or_init(|| {
        let raw = std::env::var("KOSHA_KNN_PROBE_RADIUS_ALPHA").ok();
        let alpha = parse_probe_radius_alpha(raw.as_deref());
        if let Some(raw) = raw.as_deref() {
            eprintln!(
                "INFO: KOSHA_KNN_PROBE_RADIUS_ALPHA={raw}: kNN postings ranked by \
                 max(0, d(q,c) - {alpha} * radius) (#384)"
            );
        }
        alpha
    })
}

fn parse_probe_radius_alpha(raw: Option<&str>) -> f32 {
    match raw.map(str::trim) {
        None | Some("") => DEFAULT_KNN_PROBE_RADIUS_ALPHA,
        Some(v) => match v.parse::<f32>() {
            Ok(a) if a.is_finite() && a >= 0.0 => a,
            _ => {
                eprintln!(
                    "WARN: KOSHA_KNN_PROBE_RADIUS_ALPHA={v} is not a finite number >= 0; \
                     using {DEFAULT_KNN_PROBE_RADIUS_ALPHA}"
                );
                DEFAULT_KNN_PROBE_RADIUS_ALPHA
            }
        },
    }
}

/// `KOSHA_KNN_BOUND_STOP_ALPHA` (#384, experimental; unset = off): a
/// segment's budgeted kNN probe skips every posting where [`bound_stop`]
/// holds, instead of always probing every budgeted posting. Accepts a
/// finite value `> 0`; unset, empty or anything else is off (with a
/// warning for a bad value). Read once per process.
pub fn knn_bound_stop_alpha() -> Option<f32> {
    #[cfg(test)]
    if let Some(alpha) = BOUND_STOP_ALPHA_OVERRIDE.with(std::cell::Cell::get) {
        return alpha;
    }
    static ALPHA: OnceLock<Option<f32>> = OnceLock::new();
    *ALPHA.get_or_init(|| {
        let raw = std::env::var("KOSHA_KNN_BOUND_STOP_ALPHA").ok();
        let alpha = parse_bound_stop_alpha(raw.as_deref());
        match (raw.as_deref().map(str::trim), alpha) {
            (_, Some(alpha)) => eprintln!(
                "INFO: KOSHA_KNN_BOUND_STOP_ALPHA={alpha}: a segment's kNN probe skips \
                 postings once its k-th guaranteed similarity reaches {alpha} x \
                 their similarity ceiling (#384, experimental)"
            ),
            (Some(raw), None) if !raw.is_empty() => {
                eprintln!("WARN: KOSHA_KNN_BOUND_STOP_ALPHA={raw} is not a finite number > 0; off")
            }
            _ => {}
        }
        alpha
    })
}

#[cfg(test)]
thread_local! {
    /// Test-only stand-in for `KOSHA_KNN_BOUND_STOP_ALPHA` on this thread:
    /// `Some(setting)` replaces the process's value.
    static BOUND_STOP_ALPHA_OVERRIDE: std::cell::Cell<Option<Option<f32>>> =
        const { std::cell::Cell::new(None) };
}

/// Run `f` with [`knn_bound_stop_alpha`] reading `alpha` on this thread.
#[cfg(test)]
fn with_bound_stop_alpha<T>(alpha: Option<f32>, f: impl FnOnce() -> T) -> T {
    let previous = BOUND_STOP_ALPHA_OVERRIDE.with(|o| o.replace(Some(alpha)));
    let out = f();
    BOUND_STOP_ALPHA_OVERRIDE.with(|o| o.set(previous));
    out
}

/// Rounding allowance for the f32 cosine distances [`bound_stop`] reads.
const BOUND_STOP_DISTANCE_SLACK: f64 = 1e-5;

fn parse_bound_stop_alpha(raw: Option<&str>) -> Option<f32> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|s| s.parse::<f32>().ok())
        .filter(|a| a.is_finite() && *a > 0.0)
}

/// Whether a posting can be skipped: the `k` candidates found so far
/// already score at least `alpha` times the best cosine similarity any
/// member of the posting can have.
///
/// That ceiling comes from angles, which obey the triangle inequality
/// (cosine distance does not): a member is at most `radius` (a cosine
/// distance) from the centroid, so its angle to the query is at least
/// `acos(1 - distance) - acos(1 - radius)`.
///
/// For an f32 column `theta` is the exact `k`-th score; for a RaBitQ one
/// it is the `k`-th largest `estimate - error` (the posting's best case is
/// below the `k`-th candidate's worst). `alpha = 1` skips only postings
/// that cannot change the top `k` on an f32 column; on a RaBitQ one the
/// error bound is probabilistic (`RABITQ_EPSILON0`), so a rare miss is
/// possible. `alpha < 1` trades recall for postings.
///
/// Both distances are f32, and a radius near 0 can round to 0 while members
/// still sit off the centroid, so they are widened by
/// [`BOUND_STOP_DISTANCE_SLACK`] before the angles are taken.
fn bound_stop(theta: f64, distance: f32, radius: f32, alpha: f32) -> bool {
    let angle = |d: f64| (1.0 - d).clamp(-1.0, 1.0).acos();
    let slack = BOUND_STOP_DISTANCE_SLACK;
    let ceiling = (angle(distance as f64 - slack) - angle(radius as f64 + slack))
        .max(0.0)
        .cos();
    theta >= alpha as f64 * ceiling
}

/// Metric-aware posting early-stop check for [`SegmentReader::probe_within_lazy`]:
/// returns `true` when no member of the posting can beat the running `k`-th
/// best lower bound `theta` (in internal rank-score units).
fn bound_stop_for(
    metric: DistanceMetric,
    theta: f64,
    centroid: &[f32],
    unit: Option<&[f32]>,
    query: &[f32],
    radius: f32,
    alpha: f32,
) -> bool {
    match metric {
        DistanceMetric::Cosine => {
            let distance = match unit {
                Some(unit) => 1.0 - kosha_vector_spfresh::dot(unit, centroid).clamp(-1.0, 1.0),
                None => kosha_vector_spfresh::cosine_distance(query, centroid),
            };
            bound_stop(theta, distance, radius, alpha)
        }
        DistanceMetric::EuclideanSquared => {
            let d_c = f64::from(kosha_vector_spfresh::l2_distance(query, centroid));
            let r = f64::from(radius);
            let slack = BOUND_STOP_DISTANCE_SLACK * (1.0 + d_c + r);
            let d_min = (d_c - f64::from(alpha) * (r + slack) - slack).max(0.0);
            theta >= -(d_min * d_min)
        }
        DistanceMetric::DotProduct => {
            let q_dot_c = f64::from(kosha_vector_spfresh::dot(query, centroid));
            let q_norm = f64::from(kosha_vector_spfresh::dot(query, query).sqrt());
            let r = f64::from(radius);
            let slack = BOUND_STOP_DISTANCE_SLACK * (1.0 + q_dot_c.abs() + q_norm * r);
            let ceiling = q_dot_c + f64::from(alpha) * q_norm * r + slack;
            theta >= ceiling
        }
    }
}

/// Whether `SegmentWriter` leaves `postings-*.bin` shards raw —
/// `KOSHA_POSTINGS_RAW_BLOBS`, `1`/`true` (default) or `0`/`false`.
///
/// Raw shards let a cold query fetch only its terms' posting spans with
/// ranged GETs (#245) instead of whole shards, at the cost of skipping the
/// whole-file zstd wrapper (`maybe_compress_inverted_file`). The postings
/// are already varint/delta coded, so that wrapper saved little. No reader
/// change is needed: the wrapper was always optional and every reader
/// passes raw bytes through, so a rollback still reads raw segments. Set
/// `0` to keep compressing shards; such segments are fetched whole as
/// before. Compaction writes through `SegmentWriter`, so its output
/// follows the same setting. Read once.
fn posting_blobs_raw() -> bool {
    static RAW: OnceLock<bool> = OnceLock::new();
    *RAW.get_or_init(|| {
        match std::env::var("KOSHA_POSTINGS_RAW_BLOBS")
            .ok()
            .map(|v| v.trim().to_ascii_lowercase())
            .as_deref()
        {
            None | Some("") | Some("1") | Some("true") => true,
            Some("0") | Some("false") => false,
            Some(other) => {
                eprintln!(
                    "WARN: KOSHA_POSTINGS_RAW_BLOBS={other} not 0|1 — writing raw posting shards"
                );
                true
            }
        }
    })
}

/// Default for [`text_filter_ignore_above`]: Elasticsearch's dynamic-mapping
/// `keyword` subfield cap, so data backfilled from ES keeps exactly the
/// exact-match filterability it had there.
pub const DEFAULT_TEXT_FILTER_IGNORE_ABOVE: u32 = 256;

/// Max length, in chars, of a `Text` value `SegmentWriter` copies into
/// `filters.bin` / `filter_blooms` — `KOSHA_TEXT_FILTER_IGNORE_ABOVE`, a
/// positive integer, or `off` to copy every value (pre-#243 behavior).
/// Default [`DEFAULT_TEXT_FILTER_IGNORE_ABOVE`]. Longer values remain fully
/// searchable via BM25 and are still returned in hits; they just cannot be
/// matched by `term`/`terms`/`range` filters, sorted on, or aggregated.
/// Keyword/Boolean/Date values are never capped. Read once.
pub fn text_filter_ignore_above() -> Option<u32> {
    static CAP: OnceLock<Option<u32>> = OnceLock::new();
    *CAP.get_or_init(|| {
        parse_text_filter_ignore_above(
            std::env::var("KOSHA_TEXT_FILTER_IGNORE_ABOVE")
                .ok()
                .as_deref(),
        )
    })
}

fn parse_text_filter_ignore_above(raw: Option<&str>) -> Option<u32> {
    match raw.map(str::trim) {
        None | Some("") => Some(DEFAULT_TEXT_FILTER_IGNORE_ABOVE),
        Some(v) if v.eq_ignore_ascii_case("off") => None,
        Some(v) => match v.parse::<u32>() {
            Ok(n) if n > 0 => Some(n),
            _ => {
                eprintln!(
                    "WARN: KOSHA_TEXT_FILTER_IGNORE_ABOVE={v} not supported \
                     (accepted: positive integer, off) — using \
                     {DEFAULT_TEXT_FILTER_IGNORE_ABOVE}"
                );
                Some(DEFAULT_TEXT_FILTER_IGNORE_ABOVE)
            }
        },
    }
}

/// Whether a `Text` value is short enough to copy into the filter columns.
/// Counted in chars (not bytes) to match ES `ignore_above`; the byte-length
/// check short-circuits the common case without walking the string.
fn text_value_within_cap(value: &str, cap: Option<u32>) -> bool {
    let Some(cap) = cap else { return true };
    let cap = cap as usize;
    value.len() <= cap || value.chars().count() <= cap
}

// ─── Bounded-memory segment build (#242) ────────────────────────────────────
//
// A writer used to hold everything until `finalize`: every document's full
// field content, the whole positional inverted index, and every posting
// blob. Compaction feeds every live document of its inputs through one
// writer, so a merge's peak memory grew with the merged segment (the
// 22 GiB staging namespace could not be merged on the ingest pod).
//
// Now:
// - Stored records stream to `.build/doc_store.bin` as they are added;
//   per document the writer keeps only its field length and offsets entry.
// - Once the in-memory postings pass `KOSHA_SEGMENT_BUILD_MEMORY_BYTES`,
//   they are written to a sorted run file and freed. `finalize` k-way
//   merges the runs and what's left in memory by term. A term's postings
//   stream from the runs, posting by posting, into a `TermEncoder` that
//   writes the encoded span to its shard file; the encoder's sections
//   spill to scratch files past `term_spill_limit`, so even a term in
//   every document is never resident in full.
// - Each posting shard is compressed file-to-file.
//
// Output bytes are unchanged; `.build/` is removed before `finalize`
// returns, or by `Drop` if the build is abandoned.

/// Scratch directory inside a segment's output directory.
const BUILD_DIR: &str = ".build";
/// Approximate heap cost of a new term in the in-memory index (hash-map
/// slot, `String` and `Vec` headers, allocator slack), on top of its bytes.
const TERM_ENTRY_OVERHEAD: usize = 80;
/// Approximate heap cost of one `Posting` (struct plus its positions `Vec`
/// allocation), on top of 4 bytes per position.
const POSTING_OVERHEAD: usize = 48;
/// Default for `KOSHA_SEGMENT_BUILD_MEMORY_BYTES`.
pub const DEFAULT_SEGMENT_BUILD_MEMORY_BYTES: usize = 256 * 1024 * 1024;

/// In-memory postings budget per segment writer before a sorted run is
/// spilled to disk (`KOSHA_SEGMENT_BUILD_MEMORY_BYTES`, default 256 MiB).
/// Bounds the positional index part of a flush or merge; see the section
/// comment above for what else a writer holds.
pub fn segment_build_memory_bytes() -> usize {
    static BYTES: OnceLock<usize> = OnceLock::new();
    *BYTES.get_or_init(|| {
        parse_segment_build_memory_bytes(
            std::env::var("KOSHA_SEGMENT_BUILD_MEMORY_BYTES")
                .ok()
                .as_deref(),
        )
    })
}

fn parse_segment_build_memory_bytes(raw: Option<&str>) -> usize {
    match raw.map(str::trim) {
        None | Some("") => DEFAULT_SEGMENT_BUILD_MEMORY_BYTES,
        Some(v) => match v.parse::<usize>() {
            Ok(n) if n > 0 => n,
            _ => {
                eprintln!(
                    "WARN: KOSHA_SEGMENT_BUILD_MEMORY_BYTES={v} must be a positive byte count — \
                     using {DEFAULT_SEGMENT_BUILD_MEMORY_BYTES}"
                );
                DEFAULT_SEGMENT_BUILD_MEMORY_BYTES
            }
        },
    }
}

/// `doc_store.bin` being written record by record, plus its offsets table.
struct DocStoreSink {
    path: PathBuf,
    out: std::io::BufWriter<fs::File>,
    written: u64,
    offsets: Vec<u8>,
    scratch: Vec<u8>,
}

impl DocStoreSink {
    fn create(path: PathBuf) -> Result<Self, KoshaError> {
        let mut out = std::io::BufWriter::new(fs::File::create(&path)?);
        // Doc count placeholder, patched by `finish`.
        std::io::Write::write_all(&mut out, &0u32.to_le_bytes())?;
        Ok(Self {
            path,
            out,
            written: 4,
            offsets: 0u32.to_le_bytes().to_vec(),
            scratch: Vec::new(),
        })
    }

    /// Same record encoding `doc_store.bin` has always used.
    fn append(&mut self, rec: &DocRecord) -> Result<(), KoshaError> {
        let buf = &mut self.scratch;
        buf.clear();
        let id_bytes = rec.doc_id.0.as_bytes();
        buf.extend_from_slice(&(id_bytes.len() as u32).to_le_bytes());
        buf.extend_from_slice(id_bytes);
        buf.extend_from_slice(&rec.field_length.to_le_bytes());
        buf.extend_from_slice(&(rec.fields.len() as u32).to_le_bytes());
        for field in &rec.fields {
            let name_bytes = field.name.as_bytes();
            buf.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(name_bytes);
            buf.push(field.field_type as u8);
            let val_bytes = field.value.as_bytes();
            buf.extend_from_slice(&(val_bytes.len() as u64).to_le_bytes());
            buf.extend_from_slice(val_bytes);
        }
        std::io::Write::write_all(&mut self.out, buf)?;
        self.offsets
            .extend_from_slice(&(id_bytes.len() as u32).to_le_bytes());
        self.offsets.extend_from_slice(id_bytes);
        self.offsets
            .extend_from_slice(&rec.field_length.to_le_bytes());
        self.offsets.extend_from_slice(&self.written.to_le_bytes());
        self.offsets
            .extend_from_slice(&(buf.len() as u32).to_le_bytes());
        self.written += buf.len() as u64;
        Ok(())
    }

    /// Patch the doc count into both files; returns the finished file's
    /// path and the offsets bytes.
    fn finish(mut self, doc_count: u32) -> Result<(PathBuf, Vec<u8>), KoshaError> {
        let mut file = self
            .out
            .into_inner()
            .map_err(|e| KoshaError::Io(e.into_error()))?;
        file.seek(SeekFrom::Start(0))?;
        std::io::Write::write_all(&mut file, &doc_count.to_le_bytes())?;
        self.offsets[0..4].copy_from_slice(&doc_count.to_le_bytes());
        Ok((self.path, self.offsets))
    }
}

/// Run entry: `[term_len:u32][term][count:u32]` then per posting
/// `[doc_id:u32][tf:u32][n_positions:u32][positions:u32 x n]`.
fn write_run_entry(
    out: &mut impl std::io::Write,
    term: &str,
    postings: &[Posting],
) -> Result<(), KoshaError> {
    out.write_all(&(term.len() as u32).to_le_bytes())?;
    out.write_all(term.as_bytes())?;
    out.write_all(&(postings.len() as u32).to_le_bytes())?;
    for p in postings {
        out.write_all(&p.doc_id.to_le_bytes())?;
        out.write_all(&p.term_frequency.to_le_bytes())?;
        out.write_all(&(p.positions.len() as u32).to_le_bytes())?;
        for pos in &p.positions {
            out.write_all(&pos.to_le_bytes())?;
        }
    }
    Ok(())
}

/// Reads a run file entry by entry. A term's postings are read one posting
/// at a time ([`RunReader::read_posting`]) straight into the encoder, so a
/// stopword's run slice is never materialized as a `Vec<Posting>`.
struct RunReader {
    input: std::io::BufReader<fs::File>,
}

impl RunReader {
    fn open(path: &Path) -> Result<Self, KoshaError> {
        Ok(Self {
            input: std::io::BufReader::new(fs::File::open(path)?),
        })
    }

    fn read_u32(&mut self) -> Result<u32, KoshaError> {
        let mut b = [0u8; 4];
        self.input.read_exact(&mut b)?;
        Ok(u32::from_le_bytes(b))
    }

    /// The next entry's term and posting count, or `None` at end of run.
    /// The caller must read exactly `count` postings before asking again.
    fn next_header(&mut self) -> Result<Option<(String, u32)>, KoshaError> {
        let mut b = [0u8; 4];
        match self.input.read_exact(&mut b) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        let mut term = vec![0u8; u32::from_le_bytes(b) as usize];
        self.input.read_exact(&mut term)?;
        let term = String::from_utf8(term)
            .map_err(|_| KoshaError::CorruptSegment("posting run: non-UTF-8 term".into()))?;
        let count = self.read_u32()?;
        Ok(Some((term, count)))
    }

    /// One posting of the current entry: `(doc_id, tf)`, with its
    /// positions written into `positions` (cleared first).
    fn read_posting(&mut self, positions: &mut Vec<u32>) -> Result<(u32, u32), KoshaError> {
        let doc_id = self.read_u32()?;
        let term_frequency = self.read_u32()?;
        let n = self.read_u32()? as usize;
        positions.clear();
        for _ in 0..n {
            positions.push(self.read_u32()?);
        }
        Ok((doc_id, term_frequency))
    }
}

enum PostingSource {
    Run(RunReader),
    /// What was still in memory at `finalize` (at most the build budget).
    /// `current` holds the postings of the entry last returned by
    /// `next_header` until they are drained.
    Memory {
        entries: std::vec::IntoIter<(String, Vec<Posting>)>,
        current: Vec<Posting>,
    },
}

impl PostingSource {
    fn memory(entries: Vec<(String, Vec<Posting>)>) -> Self {
        Self::Memory {
            entries: entries.into_iter(),
            current: Vec::new(),
        }
    }

    fn next_header(&mut self) -> Result<Option<(String, u32)>, KoshaError> {
        match self {
            Self::Run(run) => run.next_header(),
            Self::Memory { entries, current } => Ok(entries.next().map(|(term, postings)| {
                let count = postings.len() as u32;
                *current = postings;
                (term, count)
            })),
        }
    }

    /// Feed the current entry's `count` postings to `encoder`.
    fn drain_into(
        &mut self,
        count: u32,
        encoder: &mut TermEncoder,
        field_lengths: &[u32],
        positions: &mut Vec<u32>,
    ) -> Result<(), KoshaError> {
        match self {
            Self::Run(run) => {
                for _ in 0..count {
                    let (doc_id, tf) = run.read_posting(positions)?;
                    encoder.push(doc_id, tf, positions, field_lengths)?;
                }
            }
            Self::Memory { current, .. } => {
                for p in std::mem::take(current) {
                    encoder.push(p.doc_id, p.term_frequency, &p.positions, field_lengths)?;
                }
            }
        }
        Ok(())
    }
}

/// K-way merge of term-sorted sources. Sources are given in doc_seq order
/// (each covers a later doc range than the one before), so one term's
/// postings are the concatenation of its sources' postings in source order.
///
/// Only each source's head *term* and posting count are resident; the
/// postings themselves stream from the sources into a [`TermEncoder`]
/// (#242), so a term in every document costs no more memory than a rare
/// one.
struct TermMerger {
    sources: Vec<PostingSource>,
    /// Posting count of each source's head entry.
    head_counts: Vec<u32>,
    heap: std::collections::BinaryHeap<std::cmp::Reverse<(String, usize)>>,
    positions: Vec<u32>,
}

impl TermMerger {
    fn new(mut sources: Vec<PostingSource>) -> Result<Self, KoshaError> {
        let mut head_counts = vec![0; sources.len()];
        let mut heap = std::collections::BinaryHeap::new();
        for (i, source) in sources.iter_mut().enumerate() {
            if let Some((term, count)) = source.next_header()? {
                heap.push(std::cmp::Reverse((term, i)));
                head_counts[i] = count;
            }
        }
        Ok(Self {
            sources,
            head_counts,
            heap,
            positions: Vec::new(),
        })
    }

    /// Stream source `i`'s head postings into `encoder`, then move it on.
    fn drain_and_advance(
        &mut self,
        i: usize,
        encoder: &mut TermEncoder,
        field_lengths: &[u32],
    ) -> Result<(), KoshaError> {
        self.sources[i].drain_into(
            self.head_counts[i],
            encoder,
            field_lengths,
            &mut self.positions,
        )?;
        if let Some((term, count)) = self.sources[i].next_header()? {
            self.heap.push(std::cmp::Reverse((term, i)));
            self.head_counts[i] = count;
        }
        Ok(())
    }

    /// Encode the next term's postings, from every source that has it, into
    /// `encoder`. Returns the term, or `None` when every source is done.
    fn next_term(
        &mut self,
        encoder: &mut TermEncoder,
        field_lengths: &[u32],
    ) -> Result<Option<String>, KoshaError> {
        let Some(std::cmp::Reverse((term, i))) = self.heap.pop() else {
            return Ok(None);
        };
        encoder.start_term(&term);
        // Per-field postings (#249) carry no per-field length in their
        // block summaries: `min_field_length` 0 is a valid, if loose,
        // ceiling. Only the combined index is scored on the block-max WAND
        // paths. Same rule as the in-memory encoder.
        let field_lengths = if kosha_core::fields::is_field_key(&term) {
            &[][..]
        } else {
            field_lengths
        };
        self.drain_and_advance(i, encoder, field_lengths)?;
        // Equal terms pop in ascending source index: doc_seq order. A
        // source's next term is strictly greater (runs hold each term
        // once), so advancing never re-queues `term`.
        while self
            .heap
            .peek()
            .is_some_and(|std::cmp::Reverse((t, _))| *t == term)
        {
            let std::cmp::Reverse((_, j)) = self.heap.pop().unwrap();
            self.drain_and_advance(j, encoder, field_lengths)?;
        }
        Ok(Some(term))
    }
}

/// An append-only byte buffer that moves to a scratch file once it holds
/// `limit` bytes, so one term's encoded section never needs to be resident
/// in full. Reused across terms.
struct SpillBuf {
    mem: Vec<u8>,
    path: PathBuf,
    file: Option<fs::File>,
    /// Bytes already written to `file` for the current term.
    spilled: u64,
    limit: usize,
    /// Total bytes ever moved to `file` (tests and diagnostics).
    spilled_total: u64,
}

impl SpillBuf {
    fn new(path: PathBuf, limit: usize) -> Self {
        Self {
            mem: Vec::new(),
            path,
            file: None,
            spilled: 0,
            limit: limit.max(1),
            spilled_total: 0,
        }
    }

    fn len(&self) -> u64 {
        self.spilled + self.mem.len() as u64
    }

    fn maybe_spill(&mut self) -> Result<(), KoshaError> {
        if self.mem.len() < self.limit {
            return Ok(());
        }
        let file = match &mut self.file {
            Some(file) => file,
            slot => slot.insert(
                fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&self.path)?,
            ),
        };
        std::io::Write::write_all(file, &self.mem)?;
        self.spilled += self.mem.len() as u64;
        self.spilled_total += self.mem.len() as u64;
        self.mem.clear();
        Ok(())
    }

    /// Append everything buffered for this term to `out`, in order, and
    /// reset for the next term.
    fn drain_to(&mut self, out: &mut impl std::io::Write) -> Result<(), KoshaError> {
        if self.spilled > 0 {
            let file = self.file.as_mut().expect("spilled bytes have a file");
            file.seek(SeekFrom::Start(0))?;
            let copied = std::io::copy(&mut Read::by_ref(file).take(self.spilled), out)?;
            if copied != self.spilled {
                return Err(KoshaError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "term spill file shorter than written",
                )));
            }
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            self.spilled = 0;
        }
        out.write_all(&self.mem)?;
        self.mem.clear();
        Ok(())
    }
}

/// Encodes one term's postings incrementally, as they arrive in doc_seq
/// order, into exactly the bytes [`write_postings_skip_split`] (v5) or
/// [`write_postings_varint_delta`] (v4) would produce from the whole list
/// (#242). Memory per term: the v5 skip table (a few bytes per 128
/// postings) plus two [`SpillBuf`]s capped at their limit; everything past
/// that goes to scratch files and is copied to the shard on `finish`.
///
/// Both layouts put the posting count (and for v5 the skip table) before
/// the posting bytes, which is why the bytes are buffered rather than
/// written straight to the shard.
struct TermEncoder {
    version: u32,
    count: u32,
    /// v5 skip-table entries so far.
    skip: Vec<u8>,
    /// v5: scoring section. v4: the whole body.
    scoring: SpillBuf,
    /// v5 positions section (unused by v4).
    positions: SpillBuf,
    prev_doc: u32,
    // Current v5 block.
    in_block: usize,
    block_start: u64,
    block_max_tf: u32,
    block_min_fl: u32,
    block_last: u32,
    prev_block_last: u32,
    /// v6: the current block's doc ids / tfs, packed when it fills (a
    /// partial last block is written as v5 varints on `finish`).
    bp_docs: Box<[u32; SCORING_BLOCK_LEN]>,
    bp_tfs: Box<[u32; SCORING_BLOCK_LEN]>,
    /// v7 only: fixed-size delta buffer, reset at each scoring block.
    position_deltas: [u32; bitpack::BP_BLOCK],
    buffered_deltas: usize,
    has_positions: Option<bool>,
    explicit_position_counts: bool,
}

impl TermEncoder {
    fn new(version: u32, scratch_dir: &Path, spill_limit: usize) -> Self {
        Self {
            version,
            count: 0,
            skip: Vec::new(),
            scoring: SpillBuf::new(scratch_dir.join("term-scoring"), spill_limit),
            positions: SpillBuf::new(scratch_dir.join("term-positions"), spill_limit),
            prev_doc: 0,
            in_block: 0,
            block_start: 0,
            block_max_tf: 0,
            block_min_fl: u32::MAX,
            block_last: 0,
            prev_block_last: 0,
            bp_docs: Box::new([0; SCORING_BLOCK_LEN]),
            bp_tfs: Box::new([0; SCORING_BLOCK_LEN]),
            position_deltas: [0; bitpack::BP_BLOCK],
            buffered_deltas: 0,
            has_positions: None,
            explicit_position_counts: false,
        }
    }

    fn start_term(&mut self, term: &str) {
        // Norms and NUL-containing analyzer tokens can share a key, so
        // tf is not a position count for every posting on these keys.
        self.explicit_position_counts =
            self.version == PACKED_POSITIONS_INVERTED_VERSION && is_field_norms_key(term);
        if self.explicit_position_counts {
            self.positions.mem.push(EXPLICIT_POSITION_COUNTS_MARKER);
        }
    }

    /// Emit packed scoring bytes when full, otherwise use varints
    /// (except v7 singletons, which only need their skip entry).
    fn flush_bp_block(&mut self) {
        let n = self.in_block;
        self.block_start = self.scoring.len();
        // `skip` is empty exactly while the term's first block is open.
        let first = self.skip.is_empty();
        if n == SCORING_BLOCK_LEN {
            let next_min = if first {
                0
            } else {
                self.prev_block_last.wrapping_add(1)
            };
            bitpack::encode_bp_block(&self.bp_docs, &self.bp_tfs, next_min, &mut self.scoring.mem);
        } else if n != 1 || self.version != PACKED_POSITIONS_INVERTED_VERSION {
            let mut prev = if first { 0 } else { self.prev_block_last };
            for i in 0..n {
                put_var_u32(&mut self.scoring.mem, self.bp_docs[i].wrapping_sub(prev));
                prev = self.bp_docs[i];
                put_var_u32(&mut self.scoring.mem, self.bp_tfs[i]);
            }
        }
        self.close_block();
    }

    fn flush_position_group(&mut self) {
        if self.buffered_deltas > 0 {
            bitpack::encode_position_group(
                &self.position_deltas,
                self.buffered_deltas,
                &mut self.positions.mem,
            );
            self.buffered_deltas = 0;
        }
    }

    fn push_packed_positions(&mut self, tf: u32, positions: &[u32]) -> Result<(), KoshaError> {
        if tf != 0 || !positions.is_empty() {
            let has_positions = !positions.is_empty();
            if (has_positions && positions.len() != tf as usize)
                || *self.has_positions.get_or_insert(has_positions) != has_positions
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "v7 terms must have either tf positions per posting or no positions",
                )
                .into());
            }
        }
        let mut prev_pos = 0u32;
        for &pos in positions {
            self.position_deltas[self.buffered_deltas] = pos.wrapping_sub(prev_pos);
            prev_pos = pos;
            self.buffered_deltas += 1;
            if self.buffered_deltas == bitpack::BP_BLOCK {
                self.flush_position_group();
                self.positions.maybe_spill()?;
            }
        }
        Ok(())
    }

    fn push(
        &mut self,
        doc_id: u32,
        term_frequency: u32,
        positions: &[u32],
        field_lengths: &[u32],
    ) -> Result<(), KoshaError> {
        self.count += 1;
        if self.version == SPLIT_INVERTED_VERSION {
            // v4: [doc delta][tf][n_positions][position deltas] per posting.
            let out = &mut self.scoring.mem;
            put_var_u32(out, doc_id.wrapping_sub(self.prev_doc));
            self.prev_doc = doc_id;
            put_var_u32(out, term_frequency);
            put_var_u32(out, positions.len() as u32);
            let mut prev_pos = 0u32;
            for &pos in positions {
                put_var_u32(out, pos.wrapping_sub(prev_pos));
                prev_pos = pos;
            }
            return self.scoring.maybe_spill();
        }

        let bitpacked = self.version >= BITPACKED_SKIP_SPLIT_INVERTED_VERSION;
        if self.in_block == 0 {
            self.block_start = self.scoring.len();
            self.block_max_tf = 0;
            self.block_min_fl = u32::MAX;
        }
        if bitpacked {
            self.bp_docs[self.in_block] = doc_id;
            self.bp_tfs[self.in_block] = term_frequency;
        } else {
            put_var_u32(&mut self.scoring.mem, doc_id.wrapping_sub(self.prev_doc));
            put_var_u32(&mut self.scoring.mem, term_frequency);
        }
        self.prev_doc = doc_id;
        self.block_max_tf = self.block_max_tf.max(term_frequency);
        if let Some(&field_length) = field_lengths.get(doc_id as usize) {
            self.block_min_fl = self.block_min_fl.min(field_length);
        }
        self.block_last = doc_id;
        self.in_block += 1;
        if self.version == PACKED_POSITIONS_INVERTED_VERSION && !self.explicit_position_counts {
            self.push_packed_positions(term_frequency, positions)?;
            if self.in_block == SCORING_BLOCK_LEN {
                self.flush_position_group();
            }
        } else {
            let out = &mut self.positions.mem;
            put_var_u32(out, positions.len() as u32);
            let mut prev_pos = 0u32;
            for &pos in positions {
                put_var_u32(out, pos.wrapping_sub(prev_pos));
                prev_pos = pos;
            }
        }
        if self.in_block == SCORING_BLOCK_LEN {
            if bitpacked {
                self.flush_bp_block();
            } else {
                self.close_block();
            }
        }

        self.scoring.maybe_spill()?;
        self.positions.maybe_spill()
    }

    /// Append the current block's skip entry (same fields and order as
    /// `write_postings_skip_split`).
    fn close_block(&mut self) {
        put_var_u32(
            &mut self.skip,
            self.block_last.wrapping_sub(self.prev_block_last),
        );
        self.prev_block_last = self.block_last;
        put_var_u32(
            &mut self.skip,
            (self.scoring.len() - self.block_start) as u32,
        );
        put_var_u32(&mut self.skip, self.block_max_tf);
        put_var_u32(
            &mut self.skip,
            if self.block_min_fl == u32::MAX {
                0
            } else {
                self.block_min_fl
            },
        );
        self.in_block = 0;
    }

    /// Write the finished term span to `out` and reset for the next term.
    /// Returns the span's length.
    fn finish(&mut self, out: &mut impl std::io::Write) -> Result<u64, KoshaError> {
        if self.in_block > 0 {
            if self.version >= BITPACKED_SKIP_SPLIT_INVERTED_VERSION {
                self.flush_bp_block();
            } else {
                self.close_block();
            }
        }
        self.flush_position_group();
        if self.has_positions == Some(false) {
            self.positions.mem.push(NO_POSITIONS_MARKER);
        }
        let mut header = Vec::with_capacity(5);
        put_var_u32(&mut header, self.count);
        let len = header.len() as u64
            + self.skip.len() as u64
            + self.scoring.len()
            + self.positions.len();
        out.write_all(&header)?;
        out.write_all(&self.skip)?;
        self.scoring.drain_to(out)?;
        self.positions.drain_to(out)?;
        self.count = 0;
        self.skip.clear();
        self.prev_doc = 0;
        self.prev_block_last = 0;
        self.has_positions = None;
        self.explicit_position_counts = false;
        Ok(len)
    }

    #[cfg(test)]
    fn spilled_total(&self) -> u64 {
        self.scoring.spilled_total + self.positions.spilled_total
    }
}

/// Per-buffer cap of a [`TermEncoder`]'s in-memory bytes: a sixteenth of
/// the build budget, between 4 KiB and 8 MiB.
fn term_spill_limit(build_memory_bytes: usize) -> usize {
    (build_memory_bytes / 16).clamp(4 * 1024, 8 * 1024 * 1024)
}

/// File-to-file version of [`maybe_compress_inverted`]: the same output
/// bytes rules (small files and incompressible ones stay raw), streamed so
/// a multi-GB posting shard is never held in memory. Moves the result to
/// `dest` and removes `raw`.
fn maybe_compress_inverted_file(raw: &Path, dest: &Path, raw_len: u64) -> Result<(), KoshaError> {
    if raw_len < 4096 {
        fs::rename(raw, dest)?;
        return Ok(());
    }
    let compressed_path = raw.with_extension("zst");
    {
        let mut out = std::io::BufWriter::new(fs::File::create(&compressed_path)?);
        std::io::Write::write_all(&mut out, &COMPRESSED_INVERTED_MAGIC.to_le_bytes())?;
        std::io::Write::write_all(&mut out, &COMPRESSED_INVERTED_VERSION.to_le_bytes())?;
        std::io::Write::write_all(&mut out, &raw_len.to_le_bytes())?;
        let mut encoder = zstd::stream::Encoder::new(out, INVERTED_COMPRESSION_LEVEL)?;
        // Record the size in the frame header, as `zstd::bulk` does.
        encoder.set_pledged_src_size(Some(raw_len))?;
        let mut input = std::io::BufReader::new(fs::File::open(raw)?);
        std::io::copy(&mut input, &mut encoder)?;
        let mut out = encoder.finish()?;
        std::io::Write::flush(&mut out)?;
    }
    let compressed_len = fs::metadata(&compressed_path)?.len();
    if compressed_len < raw_len {
        fs::rename(&compressed_path, dest)?;
        fs::remove_file(raw)?;
    } else {
        fs::remove_file(&compressed_path)?;
        fs::rename(raw, dest)?;
    }
    Ok(())
}

impl Drop for SegmentWriter {
    /// An abandoned build (an error mid-compaction, a writer dropped
    /// without `finalize`) leaves no partial files behind, and removes the
    /// output directory too if nothing else is in it.
    fn drop(&mut self) {
        if self.finalized {
            return;
        }
        self.doc_store = None;
        let _ = fs::remove_dir_all(self.build_dir());
        let _ = fs::remove_dir(&self.output_dir);
    }
}

// ─── Doc vectors sidecar (#243) ─────────────────────────────────────────────
//
// `doc_vectors.bin` holds every parsed `Vector` field value as raw f32 LE,
// so `doc_store.bin` no longer carries each embedding as JSON text (~14 KB
// for 1024 dims, vs 4 KB binary). `vector.idx` can't serve as the stored
// copy: from format v3 it holds unit-normalized vectors only, so the
// original magnitudes would be lost.
//
// Layout:
//   [magic "KDV1"][field_count:u32] then per field [len:u32][utf8 name]
//   [entry_count:u32] then per entry [doc_seq:u32][field_idx:u32][dim:u32]
//   then every entry's vector, f32 LE x dim, in entry order.
// Entries are sorted by doc_seq (ties keep the doc's field order), so one
// document's vectors are a binary-searchable run and one contiguous span.
// The header is 12 bytes/entry and stays resident; vectors are read with
// one seek+read per document, the way doc-store records are.

/// File name of the doc-vectors sidecar.
pub const DOC_VECTORS_FILE: &str = "doc_vectors.bin";
/// File name of the document store.
pub const DOC_STORE_FILE: &str = "doc_store.bin";

/// Whether a local file is present, non-empty and at least `complete_len`
/// bytes long — the "whole file, not a torn write" check.
fn file_is_complete(path: &Path, complete_len: u64) -> bool {
    fs::metadata(path).is_ok_and(|m| m.len() > 0 && m.len() >= complete_len)
}
/// Magic prefix of `doc_vectors.bin` ("KDV1", little-endian u32).
pub const DOC_VECTORS_MAGIC: u32 = u32::from_le_bytes(*b"KDV1");

/// Where a writer stores parsed `Vector` field values (#243).
/// `KOSHA_VECTOR_STORE=sidecar` (the default) moves them to
/// `doc_vectors.bin`; `inline` keeps the pre-#243 JSON in `doc_store.bin`.
///
/// Rollout note: binaries older than #243 don't know the sidecar. They
/// would read a sidecar segment's vector fields as empty strings, and an
/// old binary *compacting* one would drop those vectors from its output.
/// Set `inline` before rolling back past #243.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorStoreMode {
    Sidecar,
    Inline,
}

impl VectorStoreMode {
    fn from_env() -> Self {
        static MODE: OnceLock<VectorStoreMode> = OnceLock::new();
        *MODE.get_or_init(|| Self::parse(std::env::var("KOSHA_VECTOR_STORE").ok().as_deref()))
    }

    fn parse(raw: Option<&str>) -> Self {
        match raw.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
            None | Some("") | Some("sidecar") => Self::Sidecar,
            Some("inline") => Self::Inline,
            Some(other) => {
                eprintln!("WARN: KOSHA_VECTOR_STORE={other} not sidecar|inline — using sidecar");
                Self::Sidecar
            }
        }
    }
}

/// How many bytes of `doc_vectors.bin` a header read asks for first. The
/// header is 12 bytes per entry plus the field names; one probe of this
/// size covers ~5k entries, and a larger header costs one more read of
/// exactly the missing bytes (see [`doc_vectors_header_len`]).
pub const DOC_VECTORS_HEADER_PROBE: u64 = 64 * 1024;

/// Header of `doc_vectors.bin` parsed from a prefix of the file.
struct DocVectorsHeader {
    fields: Vec<String>,
    entries: Vec<(u32, u32, u32)>,
    offsets: Vec<u64>,
    /// File length the header implies (end of the last vector).
    file_len: u64,
}

/// Outcome of parsing a `doc_vectors.bin` prefix.
enum HeaderParse {
    /// The prefix ends inside the header; at least this many bytes are
    /// needed.
    Need(u64),
    Done(DocVectorsHeader),
}

fn parse_doc_vectors_header(prefix: &[u8], what: &Path) -> Result<HeaderParse, KoshaError> {
    let corrupt = |why: &str| KoshaError::CorruptSegment(format!("{}: {why}", what.display()));
    let u32_at = |at: u64| -> Option<u32> {
        let at = at as usize;
        prefix
            .get(at..at + 4)
            .map(|b| u32::from_le_bytes(b.try_into().unwrap()))
    };
    let Some(magic) = u32_at(0) else {
        return Ok(HeaderParse::Need(8));
    };
    if magic != DOC_VECTORS_MAGIC {
        return Err(corrupt("bad magic"));
    }
    let Some(field_count) = u32_at(4) else {
        return Ok(HeaderParse::Need(8));
    };
    let mut at: u64 = 8;
    let mut fields = Vec::with_capacity((field_count as usize).min(1024));
    for _ in 0..field_count {
        let Some(len) = u32_at(at) else {
            return Ok(HeaderParse::Need(at + 4));
        };
        let start = at + 4;
        let end = start + len as u64;
        let Some(name) = prefix.get(start as usize..end as usize) else {
            return Ok(HeaderParse::Need(end));
        };
        fields.push(String::from_utf8_lossy(name).into_owned());
        at = end;
    }
    let Some(entry_count) = u32_at(at) else {
        return Ok(HeaderParse::Need(at + 4));
    };
    at += 4;
    let header_len = at + entry_count as u64 * 12;
    if (prefix.len() as u64) < header_len {
        return Ok(HeaderParse::Need(header_len));
    }
    let mut entries = Vec::with_capacity(entry_count as usize);
    let mut offsets = Vec::with_capacity(entry_count as usize);
    let mut next = header_len;
    let mut last_seq = 0u32;
    for i in 0..entry_count as u64 {
        let base = at + i * 12;
        let (doc_seq, field_idx, dim) = (
            u32_at(base).unwrap(),
            u32_at(base + 4).unwrap(),
            u32_at(base + 8).unwrap(),
        );
        if field_idx as usize >= fields.len() {
            return Err(corrupt("entry names an unknown field"));
        }
        if doc_seq < last_seq {
            return Err(corrupt("entries not sorted by doc_seq"));
        }
        last_seq = doc_seq;
        entries.push((doc_seq, field_idx, dim));
        offsets.push(next);
        next += dim as u64 * 4;
    }
    Ok(HeaderParse::Done(DocVectorsHeader {
        fields,
        entries,
        offsets,
        file_len: next,
    }))
}

/// How many leading bytes of `doc_vectors.bin` hold its header, given a
/// prefix of the file: `Ok(Ok(len))` once the prefix contains the whole
/// header (`len` may be shorter than the prefix), `Ok(Err(need))` when at
/// least `need` bytes are required to find out. A remote reader fetches
/// [`DOC_VECTORS_HEADER_PROBE`] bytes, then the rest if asked to.
pub fn doc_vectors_header_len(prefix: &[u8]) -> Result<Result<u64, u64>, KoshaError> {
    match parse_doc_vectors_header(prefix, Path::new(DOC_VECTORS_FILE))? {
        HeaderParse::Need(n) => Ok(Err(n)),
        HeaderParse::Done(h) => Ok(Ok(h.offsets.first().copied().unwrap_or(h.file_len))),
    }
}

/// How a [`SegmentWriter`] stores each vector column's ANN posting entries
/// (#210): a default for every field plus per-field overrides.
///
/// Production writers read it once from the environment:
/// `KOSHA_VECTOR_QUANTIZATION=f32|i8|rabitq|f16` (default `f32`) sets the default and
/// `KOSHA_VECTOR_QUANTIZATION_FIELDS=body_emb:i8,title_emb:f32` overrides
/// it per field. The namespace schema (#220) carries only analyzers so
/// far; declaring quantization per field there is follow-up work.
///
/// `i8` writes vector index version [`I8_VECTOR_INDEX_VERSION`] and
/// `rabitq` writes [`RABITQ_VECTOR_INDEX_VERSION`]; a reader built before
/// either cannot read it (it fails the kNN on that column). `f16` writes
/// [`F16_VECTOR_INDEX_VERSION`] (or [`F16_QUANTILE_VECTOR_INDEX_VERSION`]
/// at write version 5) and records `"quantization": "f16"` in the footer,
/// which a reader built before it cannot parse at all: such a reader fails
/// every search of the segment, not just its kNN.
/// Turn it on only once every query pod runs a build that reads it, and
/// turn it off and compact before rolling back past one. With it off (the default) segments are byte-identical to those
/// written before #210. `doc_vectors.bin` keeps full-precision vectors
/// either way: it is the document's own value, rescoring reads it, and
/// compaction re-encodes every index from it (#253).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VectorQuantizationConfig {
    pub default: VectorQuantization,
    pub fields: HashMap<String, VectorQuantization>,
}

impl VectorQuantizationConfig {
    /// Every field stored as `quantization`.
    pub fn all(quantization: VectorQuantization) -> Self {
        Self {
            default: quantization,
            fields: HashMap::new(),
        }
    }

    /// `self` with `field` stored as `quantization`.
    pub fn with_field(
        mut self,
        field: impl Into<String>,
        quantization: VectorQuantization,
    ) -> Self {
        self.fields.insert(field.into(), quantization);
        self
    }

    /// How `field`'s postings are stored.
    pub fn for_field(&self, field: &str) -> VectorQuantization {
        self.fields.get(field).copied().unwrap_or(self.default)
    }

    fn from_env() -> &'static Self {
        static CONFIG: OnceLock<VectorQuantizationConfig> = OnceLock::new();
        CONFIG.get_or_init(|| {
            Self::parse(
                std::env::var("KOSHA_VECTOR_QUANTIZATION").ok().as_deref(),
                std::env::var("KOSHA_VECTOR_QUANTIZATION_FIELDS")
                    .ok()
                    .as_deref(),
            )
        })
    }

    /// Parses the two env values. Anything unrecognised is warned about
    /// and ignored — falling back to `f32`, which every reader reads.
    pub fn parse(default: Option<&str>, fields: Option<&str>) -> Self {
        let default = match default.map(str::trim) {
            None | Some("") => VectorQuantization::F32,
            Some(raw) => VectorQuantization::parse(raw).unwrap_or_else(|| {
                eprintln!(
                    "WARN: KOSHA_VECTOR_QUANTIZATION={raw} not f32|i8|rabitq|f16 — using f32"
                );
                VectorQuantization::F32
            }),
        };
        let mut config = Self::all(default);
        for entry in fields.unwrap_or("").split(',').map(str::trim) {
            if entry.is_empty() {
                continue;
            }
            match entry
                .rsplit_once(':')
                .and_then(|(name, q)| Some((name.trim(), VectorQuantization::parse(q)?)))
            {
                Some((name, q)) if !name.is_empty() => {
                    config.fields.insert(name.to_string(), q);
                }
                _ => eprintln!(
                    "WARN: KOSHA_VECTOR_QUANTIZATION_FIELDS entry {entry:?} not <field>:f32|i8|rabitq|f16 — ignored"
                ),
            }
        }
        config
    }
}

/// Logged once: i8, RaBitQ or f16 was asked for but `KOSHA_VECTOR_WRITE_VERSION` pins an
/// older index version, so the writer keeps writing f32.
fn warn_quantization_needs_v4() {
    static WARNED: OnceLock<()> = OnceLock::new();
    WARNED.get_or_init(|| {
        eprintln!(
            "WARN: i8/rabitq/f16 vector quantization needs KOSHA_VECTOR_WRITE_VERSION=4 (the default) or 5 — writing f32 vectors"
        );
    });
}

/// The contradiction a server must refuse to start with (F42):
/// `KOSHA_VECTOR_STORE=inline` together with an i8 or RaBitQ setting in
/// `KOSHA_VECTOR_QUANTIZATION` / `KOSHA_VECTOR_QUANTIZATION_FIELDS`. A
/// quantized column must be rescored from `doc_vectors.bin`, which inline
/// vectors do not write. `None` when the settings agree. (A library writer
/// configured this way keeps the column f32 instead, see
/// [`warn_quantization_needs_sidecar`].)
pub fn vector_store_quantization_conflict() -> Option<String> {
    vector_store_quantization_conflict_of(
        VectorStoreMode::from_env(),
        VectorQuantizationConfig::from_env(),
    )
}

fn vector_store_quantization_conflict_of(
    mode: VectorStoreMode,
    config: &VectorQuantizationConfig,
) -> Option<String> {
    if mode != VectorStoreMode::Inline {
        return None;
    }
    let mut quantized: Vec<String> = config
        .fields
        .iter()
        .filter(|(_, q)| q.rescores())
        .map(|(field, q)| format!("{field}:{}", q.as_str()))
        .collect();
    if config.default.rescores() {
        quantized.push(format!("default {}", config.default.as_str()));
    }
    quantized.sort();
    (!quantized.is_empty()).then(|| {
        format!(
            "KOSHA_VECTOR_STORE=inline cannot be combined with vector quantization ({}): \
             a quantized column is rescored from doc_vectors.bin, which inline vectors do \
             not write; use KOSHA_VECTOR_STORE=sidecar or KOSHA_VECTOR_QUANTIZATION=f32",
            quantized.join(", ")
        )
    })
}

/// Logged once: i8 or RaBitQ was asked for with `KOSHA_VECTOR_STORE=inline`,
/// so the writer keeps writing f32 (a quantized column must be rescored
/// from `doc_vectors.bin`, which inline vectors do not write).
fn warn_quantization_needs_sidecar() {
    static WARNED: OnceLock<()> = OnceLock::new();
    WARNED.get_or_init(|| {
        eprintln!(
            "WARN: i8/rabitq vector quantization needs KOSHA_VECTOR_STORE=sidecar (the default): \
             inline vectors leave nothing to rescore from — writing f32 vectors"
        );
    });
}

/// Parsed `doc_vectors.bin` header: field names, entries and where each
/// entry's vector starts in the file. Vectors themselves are read on
/// demand, from the local file when it is whole, otherwise from the sparse
/// span cache (#245, see [`span_cache`]).
#[derive(Debug)]
pub struct DocVectors {
    segment_dir: PathBuf,
    fields: Vec<String>,
    /// `(doc_seq, field_idx, dim)`, sorted by doc_seq.
    entries: Vec<(u32, u32, u32)>,
    /// Absolute byte offset of each entry's vector.
    offsets: Vec<u64>,
    /// Length of the complete file.
    file_len: u64,
}

/// Span-cache listings of one segment, kept across the documents of one
/// result page ([`SegmentReader::page_doc_is_local`],
/// [`SegmentReader::page_doc_record`]): a listing is a `read_dir` plus a
/// stat of every cached span, so taking one per document cost a page
/// `documents x spans` stats.
#[derive(Default)]
pub struct PageSpans {
    doc_store: Option<span_cache::SpanIndex>,
    doc_vectors: Option<span_cache::SpanIndex>,
}

/// Which sidecar vectors a visit reads, in which runs: see
/// [`DocVectors::visit_field_vectors`].
#[derive(Default)]
struct VectorRuns {
    /// Entry indices of the wanted vectors, ascending.
    wanted: Vec<usize>,
    /// `[start, end)` into `wanted`, one per run.
    runs: Vec<(usize, usize)>,
    /// The `[start, end)` file bytes of each run.
    ranges: Vec<(u64, u64)>,
}

impl DocVectors {
    /// Open a whole local `doc_vectors.bin`, checking its length against
    /// the header.
    pub fn open(path: PathBuf) -> Result<Self, KoshaError> {
        let corrupt = |why: &str| KoshaError::CorruptSegment(format!("{}: {why}", path.display()));
        let file_len = fs::metadata(&path)?.len();
        let mut file = fs::File::open(&path)?;
        let mut prefix = Vec::new();
        let mut want = DOC_VECTORS_HEADER_PROBE.min(file_len);
        let header = loop {
            if want > prefix.len() as u64 {
                let mut more = vec![0u8; (want - prefix.len() as u64) as usize];
                file.read_exact(&mut more)
                    .map_err(|e| KoshaError::CorruptSegment(format!("truncated header: {e}")))?;
                prefix.extend_from_slice(&more);
            }
            match parse_doc_vectors_header(&prefix, &path)? {
                HeaderParse::Done(header) => break header,
                HeaderParse::Need(n) if n > file_len || n <= prefix.len() as u64 => {
                    return Err(corrupt("truncated header"));
                }
                HeaderParse::Need(n) => want = n,
            }
        };
        if header.file_len != file_len {
            let header_len = header.offsets.first().copied().unwrap_or(header.file_len);
            return Err(corrupt(&format!(
                "vector data is {} bytes, header says {}",
                file_len.saturating_sub(header_len),
                header.file_len - header_len
            )));
        }
        let segment_dir = path.parent().map(Path::to_path_buf).unwrap_or_default();
        Ok(Self::from_header(segment_dir, header))
    }

    /// Build from a cached prefix of the file (the sparse span cache's
    /// header span). `Ok(None)` when the prefix ends inside the header.
    pub fn from_prefix(segment_dir: PathBuf, prefix: &[u8]) -> Result<Option<Self>, KoshaError> {
        match parse_doc_vectors_header(prefix, &segment_dir.join(DOC_VECTORS_FILE))? {
            HeaderParse::Need(_) => Ok(None),
            HeaderParse::Done(header) => Ok(Some(Self::from_header(segment_dir, header))),
        }
    }

    fn from_header(segment_dir: PathBuf, header: DocVectorsHeader) -> Self {
        Self {
            segment_dir,
            fields: header.fields,
            entries: header.entries,
            offsets: header.offsets,
            file_len: header.file_len,
        }
    }

    /// Length of the complete file, as the header describes it.
    pub fn file_len(&self) -> u64 {
        self.file_len
    }

    fn entry_range(&self, doc_seq: u32) -> (usize, usize) {
        let start = self.entries.partition_point(|e| e.0 < doc_seq);
        let end = self.entries.partition_point(|e| e.0 <= doc_seq);
        (start, end)
    }

    /// The `[start, end)` byte range of `doc_seq`'s vectors in the file;
    /// `None` when the document has none.
    pub fn doc_span(&self, doc_seq: u32) -> Option<(u64, u64)> {
        let (start, end) = self.entry_range(doc_seq);
        (start < end).then(|| {
            (
                self.offsets[start],
                self.offsets[end - 1] + self.entries[end - 1].2 as u64 * 4,
            )
        })
    }

    /// The sidecar's field-name table, in first-seen order.
    pub fn field_names(&self) -> &[String] {
        &self.fields
    }

    /// `(field name, vector)` for every vector stored for `doc_seq`, in the
    /// document's field order. One local read.
    pub fn vectors_for(&self, doc_seq: u32) -> Result<Vec<(&str, Vec<f32>)>, KoshaError> {
        self.vectors_for_reusing(doc_seq, &mut None)
    }

    /// [`Self::vectors_for`] keeping the span listing in `spans` across
    /// calls (see [`span_cache::read_local_range_reusing`]).
    pub fn vectors_for_reusing(
        &self,
        doc_seq: u32,
        spans: &mut Option<span_cache::SpanIndex>,
    ) -> Result<Vec<(&str, Vec<f32>)>, KoshaError> {
        let (start, end) = self.entry_range(doc_seq);
        let Some((span_start, span_end)) = self.doc_span(doc_seq) else {
            return Ok(Vec::new());
        };
        let buf = span_cache::read_local_range_reusing(
            &self.segment_dir,
            DOC_VECTORS_FILE,
            self.file_len,
            span_start,
            span_end - span_start,
            spans,
        )
        .ok_or_else(|| {
            KoshaError::NotFound(format!(
                "{DOC_VECTORS_FILE} bytes {span_start}..{span_end} for doc_seq {doc_seq} are not \
                 local in segment {:?}",
                self.segment_dir
            ))
        })?;
        let mut out = Vec::with_capacity(end - start);
        for i in start..end {
            let (_, field_idx, dim) = self.entries[i];
            let at = (self.offsets[i] - span_start) as usize;
            let vector = buf[at..at + dim as usize * 4]
                .as_chunks::<4>()
                .0
                .iter()
                .map(|b| f32::from_le_bytes(*b))
                .collect();
            out.push((self.fields[field_idx as usize].as_str(), vector));
        }
        Ok(out)
    }

    /// Whether the sidecar holds any vector of `field`.
    pub fn has_field(&self, field: &str) -> bool {
        self.fields.iter().any(|name| name == field)
    }

    /// Calls `visit(doc_seq, vector)` for `field`'s vector of every
    /// document in `doc_seqs` (ascending) that has one, in `doc_seq` order,
    /// and returns how many were visited. Reads the whole local file.
    ///
    /// Built for exact kNN over a filtered set (#252): vectors that sit
    /// close together in the file (gaps up to [`Self::COALESCE_GAP`]) are
    /// read with one read, so a dense set costs a few large sequential
    /// reads and a sparse one a seek per document, never a file open per
    /// document as [`Self::vectors_for`] does.
    pub fn visit_field_vectors(
        &self,
        field: &str,
        doc_seqs: &[u32],
        visit: impl FnMut(u32, &[f32]),
    ) -> Result<usize, KoshaError> {
        let plan = self.field_vector_runs(field, doc_seqs);
        if plan.wanted.is_empty() {
            return Ok(0);
        }
        let mut file = fs::File::open(self.segment_dir.join(DOC_VECTORS_FILE))?;
        self.visit_runs(&plan, visit, |start, end, buf| {
            buf.resize((end - start) as usize, 0);
            file.seek(SeekFrom::Start(start))?;
            file.read_exact(buf)?;
            Ok(())
        })
    }

    /// The byte ranges [`Self::visit_field_vectors`] reads for `field`'s
    /// vectors of `doc_seqs` (ascending), in file order: the ranges a
    /// reader without the whole file fetches into the span cache first.
    pub fn field_vector_ranges(&self, field: &str, doc_seqs: &[u32]) -> Vec<(u64, u64)> {
        self.field_vector_runs(field, doc_seqs).ranges
    }

    /// [`Self::visit_field_vectors`] reading each of
    /// [`Self::field_vector_ranges`] from the sparse span cache instead of
    /// the whole file (#245). Same vectors, same order, same arithmetic for
    /// the caller. `Err` when a range is not cached (never fetched, or
    /// evicted since).
    pub fn visit_field_vectors_cached(
        &self,
        spans: &span_cache::SpanIndex,
        field: &str,
        doc_seqs: &[u32],
        visit: impl FnMut(u32, &[f32]),
    ) -> Result<usize, KoshaError> {
        let plan = self.field_vector_runs(field, doc_seqs);
        self.visit_runs(&plan, visit, |start, end, buf| {
            *buf = spans.read(start, end).ok_or_else(|| {
                KoshaError::NotFound(format!(
                    "{DOC_VECTORS_FILE} bytes {start}..{end} are not cached in segment {:?}",
                    self.segment_dir
                ))
            })?;
            Ok(())
        })
    }

    /// Entry indices of `field`'s vectors of `doc_seqs` (ascending), and
    /// the runs they are read in (for remote/span-cached reads).
    fn field_vector_runs(&self, field: &str, doc_seqs: &[u32]) -> VectorRuns {
        self.field_vector_runs_with(field, doc_seqs, Self::COALESCE_GAP, Self::MAX_RUN_BYTES)
    }

    fn field_vector_runs_with(
        &self,
        field: &str,
        doc_seqs: &[u32],
        coalesce_gap: u64,
        max_run_bytes: u64,
    ) -> VectorRuns {
        let mut plan = VectorRuns::default();
        let Some(field_idx) = self.fields.iter().position(|name| name == field) else {
            return plan;
        };
        let field_idx = field_idx as u32;
        // Entries are sorted by doc_seq, and so is `doc_seqs`.
        let mut from = 0usize;
        for &doc_seq in doc_seqs {
            let start = from + self.entries[from..].partition_point(|e| e.0 < doc_seq);
            let mut i = start;
            while i < self.entries.len() && self.entries[i].0 == doc_seq {
                if self.entries[i].1 == field_idx {
                    plan.wanted.push(i);
                }
                i += 1;
            }
            from = i;
        }
        let end_of = |i: usize| self.offsets[i] + self.entries[i].2 as u64 * 4;
        let mut run_start = 0usize;
        while run_start < plan.wanted.len() {
            let first = self.offsets[plan.wanted[run_start]];
            let mut run_end = run_start + 1;
            while run_end < plan.wanted.len()
                && self.offsets[plan.wanted[run_end]]
                    <= end_of(plan.wanted[run_end - 1]) + coalesce_gap
                && end_of(plan.wanted[run_end]) - first <= max_run_bytes
            {
                run_end += 1;
            }
            plan.runs.push((run_start, run_end));
            plan.ranges.push((first, end_of(plan.wanted[run_end - 1])));
            run_start = run_end;
        }
        plan
    }

    /// Score `field`'s vectors for `doc_seqs` (ascending) against `query`
    /// directly from a whole local `doc_vectors.bin`, returning `(top_k,
    /// vectors_scored)` (#986).
    ///
    /// Uses a tighter local coalesce gap ([`Self::LOCAL_COALESCE_GAP`]),
    /// aligned zero-copy reads into `Vec<f32>` via `bytemuck`, a fused
    /// single-pass unit-query cosine kernel, and `rayon` parallelism across
    /// runs on Unix (`FileExt::read_exact_at`).
    pub fn score_field_vectors_topk(
        &self,
        field: &str,
        doc_seqs: &[u32],
        query: &[f32],
        k: usize,
    ) -> Result<(Vec<(u32, f64)>, usize), KoshaError> {
        self.score_field_vectors_topk_with_metric(field, doc_seqs, query, k, DistanceMetric::Cosine)
    }

    pub fn score_field_vectors_topk_with_metric(
        &self,
        field: &str,
        doc_seqs: &[u32],
        query: &[f32],
        k: usize,
        metric: DistanceMetric,
    ) -> Result<(Vec<(u32, f64)>, usize), KoshaError> {
        let plan = self.field_vector_runs_with(
            field,
            doc_seqs,
            Self::LOCAL_COALESCE_GAP,
            Self::LOCAL_MAX_RUN_BYTES,
        );
        if plan.wanted.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let unit_q = (metric == DistanceMetric::Cosine)
            .then(|| unit_query_vector(query))
            .flatten();
        let q_dim = query.len();
        let file = fs::File::open(self.segment_dir.join(DOC_VECTORS_FILE))?;

        let eval = |v: &[f32]| -> f64 {
            match metric {
                DistanceMetric::Cosine => match unit_q.as_deref() {
                    Some(uq) => cosine_against_unit_query(uq, v),
                    None => 0.0,
                },
                DistanceMetric::EuclideanSquared => {
                    -(kosha_vector_spfresh::l2_squared(query, v) as f64)
                }
                DistanceMetric::DotProduct => kosha_vector_spfresh::dot(query, v) as f64,
            }
        };

        let score_buf = |run_start: usize,
                         run_end: usize,
                         span_start: u64,
                         buf_f32: &[f32],
                         scratch: &mut Vec<f32>,
                         out: &mut Vec<(u32, f64)>|
         -> usize {
            let bytes = bytemuck::cast_slice::<f32, u8>(buf_f32);
            let mut count = 0usize;
            for &i in &plan.wanted[run_start..run_end] {
                let dim = self.entries[i].2 as usize;
                if dim != q_dim {
                    continue;
                }
                count += 1;
                let doc_seq = self.entries[i].0;
                let at = (self.offsets[i] - span_start) as usize;
                let sim = if cfg!(target_endian = "little") && at.is_multiple_of(4) {
                    let f32_at = at / 4;
                    eval(&buf_f32[f32_at..f32_at + dim])
                } else {
                    scratch.clear();
                    scratch.extend(
                        bytes[at..at + dim * 4]
                            .as_chunks::<4>()
                            .0
                            .iter()
                            .map(|b| f32::from_le_bytes(*b)),
                    );
                    eval(scratch)
                };
                out.push((doc_seq, sim));
            }
            count
        };

        #[cfg(unix)]
        {
            use rayon::prelude::*;
            use std::os::unix::fs::FileExt;

            if plan.runs.len() >= 2 && plan.wanted.len() >= 64 {
                type RunTopK = (Vec<(u32, f64)>, usize);
                let per_run: Result<Vec<RunTopK>, KoshaError> = plan
                    .runs
                    .par_iter()
                    .zip(plan.ranges.par_iter())
                    .map(|(&(run_start, run_end), &(span_start, span_end))| {
                        let span_len = (span_end - span_start) as usize;
                        let mut buf_f32 = vec![0.0f32; span_len.div_ceil(4)];
                        let byte_buf =
                            &mut bytemuck::cast_slice_mut::<f32, u8>(&mut buf_f32)[..span_len];
                        file.read_exact_at(byte_buf, span_start)?;
                        let mut scratch = Vec::new();
                        let mut local = Vec::with_capacity(run_end - run_start);
                        let count = score_buf(
                            run_start,
                            run_end,
                            span_start,
                            &buf_f32,
                            &mut scratch,
                            &mut local,
                        );
                        Ok((top_k_by_score_then_id(local, k), count))
                    })
                    .collect();
                let per_run = per_run?;
                let mut total_scored = 0usize;
                let mut merged = Vec::with_capacity(per_run.len().saturating_mul(k.min(256)));
                for (hits, count) in per_run {
                    total_scored += count;
                    merged.extend(hits);
                }
                return Ok((top_k_by_score_then_id(merged, k), total_scored));
            }

            let mut buf_f32: Vec<f32> = Vec::new();
            let mut scratch: Vec<f32> = Vec::new();
            let mut scored: Vec<(u32, f64)> = Vec::with_capacity(plan.wanted.len());
            let mut total_scored = 0usize;
            for (&(run_start, run_end), &(span_start, span_end)) in
                plan.runs.iter().zip(&plan.ranges)
            {
                let span_len = (span_end - span_start) as usize;
                let needed_f32 = span_len.div_ceil(4);
                if buf_f32.len() < needed_f32 {
                    buf_f32.resize(needed_f32, 0.0);
                }
                let byte_buf = &mut bytemuck::cast_slice_mut::<f32, u8>(&mut buf_f32[..needed_f32])
                    [..span_len];
                file.read_exact_at(byte_buf, span_start)?;
                total_scored += score_buf(
                    run_start,
                    run_end,
                    span_start,
                    &buf_f32[..needed_f32],
                    &mut scratch,
                    &mut scored,
                );
            }
            Ok((top_k_by_score_then_id(scored, k), total_scored))
        }

        #[cfg(not(unix))]
        {
            let mut file = file;
            let mut buf_f32: Vec<f32> = Vec::new();
            let mut scratch: Vec<f32> = Vec::new();
            let mut scored: Vec<(u32, f64)> = Vec::with_capacity(plan.wanted.len());
            let mut total_scored = 0usize;
            for (&(run_start, run_end), &(span_start, span_end)) in
                plan.runs.iter().zip(&plan.ranges)
            {
                let span_len = (span_end - span_start) as usize;
                let needed_f32 = span_len.div_ceil(4);
                if buf_f32.len() < needed_f32 {
                    buf_f32.resize(needed_f32, 0.0);
                }
                file.seek(SeekFrom::Start(span_start))?;
                let byte_buf = &mut bytemuck::cast_slice_mut::<f32, u8>(&mut buf_f32[..needed_f32])
                    [..span_len];
                file.read_exact(byte_buf)?;
                total_scored += score_buf(
                    run_start,
                    run_end,
                    span_start,
                    &buf_f32[..needed_f32],
                    &mut scratch,
                    &mut scored,
                );
            }
            Ok((top_k_by_score_then_id(scored, k), total_scored))
        }
    }

    /// Decode every run of `plan`, reading its bytes into the buffer with
    /// `read(start, end, buf)`, and visit its vectors in `doc_seq` order.
    fn visit_runs(
        &self,
        plan: &VectorRuns,
        mut visit: impl FnMut(u32, &[f32]),
        mut read: impl FnMut(u64, u64, &mut Vec<u8>) -> Result<(), KoshaError>,
    ) -> Result<usize, KoshaError> {
        let mut buf: Vec<u8> = Vec::new();
        let mut vector: Vec<f32> = Vec::new();
        for (&(run_start, run_end), &(span_start, span_end)) in plan.runs.iter().zip(&plan.ranges) {
            read(span_start, span_end, &mut buf)?;
            for &i in &plan.wanted[run_start..run_end] {
                let at = (self.offsets[i] - span_start) as usize;
                let dim = self.entries[i].2 as usize;
                vector.clear();
                vector.extend(
                    buf[at..at + dim * 4]
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|b| f32::from_le_bytes(*b)),
                );
                visit(self.entries[i].0, &vector);
            }
        }
        Ok(plan.wanted.len())
    }

    /// Largest gap between two wanted vectors that
    /// [`Self::visit_field_vectors`] reads through rather than seeking
    /// over: reading 64 KiB costs about what one more seek does.
    pub const COALESCE_GAP: u64 = 64 * 1024;

    /// Tighter gap cap for whole local-file exact kNN (#986): at 1,536-d
    /// (6 KiB/vector) and 20% selectivity the average gap is 24 KiB, so a
    /// 64 KiB gap reads 100% of `doc_vectors.bin`. On local NVMe/page cache,
    /// skipping gaps over 8 KiB with `pread` avoids reading rejected vectors.
    pub const LOCAL_COALESCE_GAP: u64 = 8 * 1024;

    /// Most bytes one run reads at once. Without a cap a dense candidate
    /// set (every document of a one-matter segment) is a single run the
    /// size of the whole file — a 2 GB buffer for one segment's exact kNN.
    /// 8 MiB is ~2,700 768-dim vectors per read: still a few large
    /// sequential reads, at a bounded heap cost per scoring thread.
    pub const MAX_RUN_BYTES: u64 = 8 * 1024 * 1024;

    /// Per-run ceiling for parallel local-file exact kNN (#986), keeping
    /// chunks fine-grained enough for rayon work-stealing across cores.
    pub const LOCAL_MAX_RUN_BYTES: u64 = 512 * 1024;

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Whether `segment_dir`'s footer says vectors live in `doc_vectors.bin`.
/// Reads the local `footer.json`; `false` if it can't be read.
pub fn segment_uses_doc_vectors(segment_dir: &Path) -> bool {
    SegmentReader::read_footer(segment_dir).is_ok_and(|footer| footer.doc_vectors)
}

/// Pre-normalize a query vector once for repeated cosine comparisons (#986).
/// Returns `None` for zero-norm or non-finite queries (which have similarity `0.0`).
fn unit_query_vector(query: &[f32]) -> Option<Vec<f32>> {
    let n = kosha_vector_spfresh::dot(query, query).sqrt();
    if n == 0.0 || !n.is_finite() {
        return None;
    }
    let inv = 1.0 / n;
    Some(query.iter().map(|&x| x * inv).collect())
}

/// Fused single-pass 8-lane cosine similarity between a pre-normalized query
/// vector and a raw document vector (#986).
fn cosine_against_unit_query(unit_q: &[f32], v: &[f32]) -> f64 {
    debug_assert_eq!(unit_q.len(), v.len());
    let mut dot_acc = [0.0f32; 8];
    let mut norm_acc = [0.0f32; 8];
    let (cq, rq) = unit_q.as_chunks::<8>();
    let (cv, rv) = v.as_chunks::<8>();
    for (xq, xv) in cq.iter().zip(cv.iter()) {
        for l in 0..8 {
            dot_acc[l] += xq[l] * xv[l];
            norm_acc[l] += xv[l] * xv[l];
        }
    }
    let mut d = ((dot_acc[0] + dot_acc[1]) + (dot_acc[2] + dot_acc[3]))
        + ((dot_acc[4] + dot_acc[5]) + (dot_acc[6] + dot_acc[7]));
    let mut nv2 = ((norm_acc[0] + norm_acc[1]) + (norm_acc[2] + norm_acc[3]))
        + ((norm_acc[4] + norm_acc[5]) + (norm_acc[6] + norm_acc[7]));
    for (&x, &y) in rq.iter().zip(rv.iter()) {
        d += x * y;
        nv2 += y * y;
    }
    let nv = nv2.sqrt();
    if nv == 0.0 {
        return 0.0;
    }
    (d / nv).clamp(-1.0, 1.0) as f64
}

/// The clustering config every vector column's index is built with.
fn vector_cluster_config_with(
    dim: usize,
    reassign_radius: Option<usize>,
) -> kosha_vector_spfresh::ClusterIndexConfig {
    let mut config = kosha_vector_spfresh::ClusterIndexConfig::new(dim);
    if !vector_build_refine() {
        config.build_refine_rounds = 0;
    }
    if let Some(radius) = reassign_radius.or_else(vector_reassign_radius) {
        config.reassign_radius = radius;
    }
    config
}

/// `KOSHA_VECTOR_REASSIGN_RADIUS` (#459, experimental), read once: how
/// many nearest postings a split's LIRE reassignment considers, in every
/// build and compaction. Unset keeps `ClusterIndexConfig`'s default (8);
/// SPFresh uses 64. On the #459 sweep (50k × 128-d) 64 scanned 4-17×
/// fewer vectors at recall@10 = 0.95 for ~27% more build time. Same
/// on-disk format either way.
fn vector_reassign_radius() -> Option<usize> {
    static RADIUS: OnceLock<Option<usize>> = OnceLock::new();
    *RADIUS.get_or_init(|| {
        parse_vector_reassign_radius(
            std::env::var("KOSHA_VECTOR_REASSIGN_RADIUS")
                .ok()
                .as_deref(),
        )
    })
}

fn parse_vector_reassign_radius(raw: Option<&str>) -> Option<usize> {
    let raw = raw.map(str::trim).filter(|v| !v.is_empty())?;
    match raw.parse::<usize>() {
        Ok(radius) if (1..=1024).contains(&radius) => Some(radius),
        _ => {
            eprintln!(
                "WARN: KOSHA_VECTOR_REASSIGN_RADIUS={raw} is not an integer in 1..=1024 — using the default"
            );
            None
        }
    }
}

/// `KOSHA_VECTOR_BUILD_REFINE`, read once: whether a from-scratch vector
/// index build (every flush, and compaction when it does not seed from
/// postings) refines bisection's postings by nearest-centroid reassignment
/// and rebalances them (#253). `off` builds exactly as before. The on-disk
/// format is the same either way.
fn vector_build_refine() -> bool {
    static REFINE: OnceLock<bool> = OnceLock::new();
    *REFINE.get_or_init(|| {
        parse_vector_build_refine(std::env::var("KOSHA_VECTOR_BUILD_REFINE").ok().as_deref())
    })
}

fn parse_vector_build_refine(raw: Option<&str>) -> bool {
    match raw.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
        None | Some("") | Some("on") | Some("true") | Some("1") => true,
        Some("off") | Some("false") | Some("0") => false,
        Some(other) => {
            eprintln!("WARN: KOSHA_VECTOR_BUILD_REFINE={other} not on|off — using on");
            true
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Overrides [`vector_write_version`] on this thread, so one test
    /// process can check every version.
    static TEST_VECTOR_WRITE_VERSION: std::cell::Cell<Option<u32>> =
        const { std::cell::Cell::new(None) };
}

/// The vector-index version `finalize` writes — `KOSHA_VECTOR_WRITE_VERSION`,
/// accepted values `1` (legacy flat, no magic — full parse + `build_hnsw` on
/// every open), `2` (posting-based, raw magnitudes), `3` (posting-based,
/// unit-norm vectors + centroids → dot-only scoring; on-disk header
/// [`UNIT_NORM_VECTOR_INDEX_VERSION`]), and `4` (posting-based, unit-norm,
/// plus a per-posting max radius; on-disk header
/// [`RADIUS_AWARE_VECTOR_INDEX_VERSION`]) and `5` (also adds p50 and p90
/// radii; on-disk versions 6–8); default `4`. Same
/// mixed-fleet rollout/rollback purpose as `postings_write_version`: during
/// a rolling deploy (writer upgraded before every query replica understands
/// the newest version) or ahead of a possible rollback, pin an older tier
/// until the whole fleet reads it. Read once (segments are finalized
/// frequently).
fn vector_write_version() -> u32 {
    #[cfg(test)]
    if let Some(version) = TEST_VECTOR_WRITE_VERSION.with(std::cell::Cell::get) {
        return version;
    }
    static VERSION: OnceLock<u32> = OnceLock::new();
    *VERSION.get_or_init(|| match std::env::var("KOSHA_VECTOR_WRITE_VERSION").ok().as_deref() {
        Some("1") => 1,
        Some("2") => 2,
        Some("3") => 3,
        Some("4") | None => 4,
        Some("5") => 5,
        Some(other) => {
            eprintln!("WARN: KOSHA_VECTOR_WRITE_VERSION={other} not supported (accepted: 1, 2, 3, 4, 5) — writing v4");
            4
        }
    })
}
/// Wrapper magic for a zstd-compressed inverted artifact — applied
/// independently to the TOC (`inverted.idx`) and to each posting blob
/// shard, so lazy per-shard fetch/decode is unchanged. The wrapped bytes
/// are the regular uncompressed layout; one decompression at read
/// restores them and every downstream code path is oblivious.
pub const COMPRESSED_INVERTED_MAGIC: u32 = u32::from_le_bytes(*b"KIZC");
const COMPRESSED_INVERTED_VERSION: u32 = 1;
const COMPRESSED_INVERTED_HEADER_LEN: usize = 16;
const INVERTED_COMPRESSION_LEVEL: i32 = 1;
/// magic + version + term_count + reserved, 4 bytes each.
const INVERTED_HEADER_LEN: usize = 16;
/// term_off u64 + term_len u32 + postings_off u64 + postings_len u32.
const INVERTED_TABLE_ENTRY_LEN: usize = 24;
/// term_off u64 + term_len u32 + blob_id u32 + postings_off u64 +
/// postings_len u32 + reserved u32.
const SPLIT_INVERTED_TABLE_ENTRY_LEN: usize = 32;
/// The most `postings-*.bin` shards a segment has, and the count every
/// segment had before sized shards: a term's shard id in this space is its
/// hash mod 256 ([`posting_blob_file_for_term`]). A segment with `n`
/// shards (a power of two, so `n` divides 256) keeps that term in shard
/// `id % n`; see [`posting_blob_shards_for`].
pub const POSTING_BLOB_SHARDS: usize = 256;

/// Logical postings bytes a sized writer puts in one shard, at most, on
/// average (`KOSHA_POSTING_SHARD_LAYOUT=sized`).
///
/// Derived from object-store request economics, not from a benchmark: a GET
/// costs about 30 ms before its first byte plus 20 ms per MiB transferred
/// (Durner et al., VLDB 2023, §2.3; ~43 MB/s per GET measured on staging,
/// research K5). Below `30 / 20 = 1.5 MiB` an object's fixed request cost
/// exceeds its transfer time, so splitting postings further saves less read
/// time than the extra request (and PUT) costs; above it, a whole-shard read
/// starts paying more for bytes the query does not need than for the
/// request. Shards are therefore at most this big on average (a whole-shard
/// read costs at most twice a minimal GET) and, when a segment has more
/// than one, at least half of it.
pub const POSTING_SHARD_TARGET_BYTES: u64 = 3 * 1024 * 1024 / 2;

/// Number of posting shards for a segment whose postings total
/// `postings_bytes` (logical): the smallest power of two that keeps the
/// average shard at or under [`POSTING_SHARD_TARGET_BYTES`], capped at
/// [`POSTING_BLOB_SHARDS`]. Monotone in `postings_bytes`; a power of two so
/// that it divides 256 and a term's shard follows from its 256-space id
/// alone. Segments with over `256 × 1.5 MiB = 384 MiB` of postings keep the
/// fixed 256-shard layout byte for byte.
pub fn posting_blob_shards_for(postings_bytes: u64) -> usize {
    shards_for_target(postings_bytes, POSTING_SHARD_TARGET_BYTES)
}

fn shards_for_target(postings_bytes: u64, target: u64) -> usize {
    let wanted = postings_bytes.div_ceil(target.max(1));
    usize::try_from(wanted)
        .unwrap_or(POSTING_BLOB_SHARDS)
        .clamp(1, POSTING_BLOB_SHARDS)
        .next_power_of_two()
}

/// Whether a split TOC's shard count is one a writer can produce: a power
/// of two from 1 to [`POSTING_BLOB_SHARDS`].
fn valid_posting_blob_shards(shards: usize) -> bool {
    shards.is_power_of_two() && shards <= POSTING_BLOB_SHARDS
}

/// The files of a segment with `shards` posting shards that hold the terms
/// whose 256-space shard files are `files` (from
/// [`posting_blob_file_for_term`] / [`all_posting_blob_files`]): each
/// `postings-{id}.bin` becomes `postings-{id % shards}.bin`, deduplicated,
/// in `files` order. Borrowed unchanged for a 256-shard segment. A name
/// that is not a posting shard is kept as is.
pub fn segment_posting_blob_files(
    files: &[String],
    shards: usize,
) -> std::borrow::Cow<'_, [String]> {
    if shards >= POSTING_BLOB_SHARDS || !valid_posting_blob_shards(shards) {
        return std::borrow::Cow::Borrowed(files);
    }
    let mut seen = HashSet::new();
    std::borrow::Cow::Owned(
        files
            .iter()
            .map(|file| {
                posting_blob_id_of_file(file)
                    .map_or_else(|| file.clone(), |id| posting_blob_file_for_id(id % shards))
            })
            .filter(|file| seen.insert(file.clone()))
            .collect(),
    )
}

/// The shard id in a `postings-{id:02x}.bin` name.
fn posting_blob_id_of_file(file: &str) -> Option<usize> {
    let hex = file.strip_prefix("postings-")?.strip_suffix(".bin")?;
    (hex.len() == 2)
        .then(|| usize::from_str_radix(hex, 16).ok())
        .flatten()
}

/// `KOSHA_POSTING_SHARD_LAYOUT`: `sized` makes every `SegmentWriter`
/// (flush, compaction, `kosha-build-segments`) choose its posting shard
/// count with [`posting_blob_shards_for`]; `fixed` (default) writes 256
/// shards as every release before it. Readers of this release read both.
/// Readers before it reject a sized segment's TOC (`unsupported shard
/// count`: every search that reads the segment fails), so turn `sized`
/// on only once every pod reads it. One-way for the server version:
/// `fixed` stops new sized segments but nothing rewrites the existing ones
/// (`scripts/sized_posting_segments.py` lists them). Read once.
fn posting_shards_sized() -> bool {
    static SIZED: OnceLock<bool> = OnceLock::new();
    *SIZED.get_or_init(|| {
        match std::env::var("KOSHA_POSTING_SHARD_LAYOUT")
            .ok()
            .map(|v| v.trim().to_ascii_lowercase())
            .as_deref()
        {
            None | Some("") | Some("fixed") => false,
            Some("sized") => true,
            Some(other) => {
                eprintln!(
                    "WARN: KOSHA_POSTING_SHARD_LAYOUT={other} not supported (accepted: fixed, \
                     sized) — writing fixed 256-shard postings"
                );
                false
            }
        }
    })
}

/// Experimental split TOC with separate head and tail spans using v5 encoding.
pub const TIERED_SPLIT_INVERTED_VERSION: u32 = 8;
pub const TIER_TAIL_FILE: &str = "tail-00.bin";
const TIER_TERM_HEADER_LEN: usize = 20;

/// Strictly increasing (field length, term frequency) points not dominated
/// by any shorter document with the same or higher frequency.
pub fn tail_frontier(tail: &mut [(u32, u32)]) -> Vec<(u32, u32)> {
    tail.sort_unstable_by(|a, b| a.1.cmp(&b.1).then(b.0.cmp(&a.0)));
    let mut steps: Vec<(u32, u32)> = Vec::new();
    for &(tf, dl) in tail.iter() {
        if steps.last().is_none_or(|&(_, best)| tf > best) {
            steps.push((dl, tf));
        }
    }
    steps
}

fn posting_blob_id_for_term(term: &str) -> usize {
    let mut hash: u32 = 2_166_136_261;
    for byte in term.as_bytes() {
        hash ^= *byte as u32;
        hash = hash.wrapping_mul(16_777_619);
    }
    (hash as usize) % POSTING_BLOB_SHARDS
}

fn posting_blob_file_for_id(blob_id: usize) -> String {
    format!("postings-{blob_id:02x}.bin")
}

pub fn posting_blob_file_for_term(term: &str) -> String {
    posting_blob_file_for_id(posting_blob_id_for_term(term))
}

pub fn all_posting_blob_files() -> Vec<String> {
    (0..POSTING_BLOB_SHARDS)
        .map(posting_blob_file_for_id)
        .collect()
}

/// Whether a segment has the complete tiered postings needed for publication.
/// Query hydration deliberately does not require the tail to be local.
pub fn tier_files_present(segment_dir: &Path) -> bool {
    let path = segment_dir.join("inverted.idx");
    let mut header = [0; 8];
    if fs::File::open(&path)
        .and_then(|mut toc| toc.read_exact(&mut header))
        .is_err()
    {
        return false;
    }
    if header[..4] != INVERTED_MAGIC.to_le_bytes()
        || header[4..] != TIERED_SPLIT_INVERTED_VERSION.to_le_bytes()
    {
        return true;
    }
    let Ok(index) = fs::read(path)
        .map_err(KoshaError::Io)
        .and_then(|data| SplitInvertedIndex::from_bytes(data, segment_dir.to_path_buf(), None))
    else {
        return false;
    };
    let tail_len = index
        .monolithic_tier_terms()
        .and_then(|terms| terms.last())
        .map_or(0, |term| term.tail_end);
    (tail_len == 0
        || fs::metadata(segment_dir.join(TIER_TAIL_FILE)).is_ok_and(|m| m.len() == tail_len))
        && (0..index.term_count)
            .map(|i| index.monolithic_raw_entry(i).2)
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .all(|blob| segment_dir.join(posting_blob_file_for_id(blob)).is_file())
}

/// Resident tier metadata in addition to the raw TOC bytes. Reads only
/// the TOC header and its first entry, not the frontier points.
pub fn tier_metadata_heap_bytes(segment_dir: &Path) -> u64 {
    fn measure(mut toc: fs::File) -> Option<u64> {
        let mut header = [0; INVERTED_HEADER_LEN];
        toc.read_exact(&mut header).ok()?;
        if header[..4] != INVERTED_MAGIC.to_le_bytes()
            || header[4..8] != TIERED_SPLIT_INVERTED_VERSION.to_le_bytes()
        {
            return None;
        }
        let terms = u64::from(u32::from_le_bytes(header[8..12].try_into().ok()?));
        if terms == 0 {
            return Some(0);
        }
        let mut entry = [0; SPLIT_INVERTED_TABLE_ENTRY_LEN];
        toc.read_exact(&mut entry).ok()?;
        let start = u64::from(u32::from_le_bytes(entry[28..32].try_into().ok()?));
        let table_end = INVERTED_HEADER_LEN as u64 + terms * SPLIT_INVERTED_TABLE_ENTRY_LEN as u64;
        if start < table_end {
            return None;
        }
        let metadata_bytes = toc.metadata().ok()?.len().checked_sub(start)?;
        let frontier_bytes = metadata_bytes.checked_sub(terms * TIER_TERM_HEADER_LEN as u64)?;
        Some(terms * std::mem::size_of::<TierTerm>() as u64 + frontier_bytes)
    }

    fs::File::open(segment_dir.join("inverted.idx"))
        .ok()
        .and_then(measure)
        .unwrap_or(0)
}

/// Shards actually referenced by a split index's TOC. Empty shard files
/// are not written, so hydration must not request them merely because a
/// query term hashes to that shard. Does not read posting payloads.
pub fn posting_blob_inventory(
    segment_dir: &Path,
) -> Result<std::collections::HashSet<String>, KoshaError> {
    if is_blocked_inverted_local(segment_dir) {
        let prefix = read_local_inverted_prefix(segment_dir)?;
        let toc = inverted_prefix::BlockedToc::new(prefix, segment_dir.to_path_buf(), None);
        return toc.shard_inventory();
    }
    let data = read_inverted_payload(fs::read(segment_dir.join("inverted.idx"))?)?;
    let index = SplitInvertedIndex::from_bytes(data, segment_dir.to_path_buf(), None)?;
    Ok((0..index.term_count)
        .map(|i| posting_blob_file_for_id(index.monolithic_raw_entry(i).2))
        .collect())
}

/// One query term's postings span in a split segment: bytes
/// `[start, start + len)` of shard `file`, from the `inverted.idx` TOC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TermSpan {
    pub term: String,
    pub file: String,
    pub start: u64,
    pub len: u64,
}

/// The TOC spans of each of `terms` this split segment contains, in
/// `terms` order (terms it does not contain are left out, duplicates
/// once). Reads only the local `inverted.idx`, never a shard. The spans
/// index the shard's logical bytes, which are the stored bytes only when
/// the segment's footer says `posting_blobs_raw` — a caller range-reading
/// the stored file must check that first (#245).
pub fn posting_term_spans(
    segment_dir: &Path,
    terms: &[String],
) -> Result<Vec<TermSpan>, KoshaError> {
    if is_blocked_inverted_local(segment_dir) {
        let prefix = read_local_inverted_prefix(segment_dir)?;
        let toc = inverted_prefix::BlockedToc::new(prefix, segment_dir.to_path_buf(), None);
        return toc.term_spans(terms);
    }
    let data = read_inverted_payload(fs::read(segment_dir.join("inverted.idx"))?)?;
    let index = SplitInvertedIndex::from_bytes(data, segment_dir.to_path_buf(), None)?;
    index.term_spans(terms)
}

/// Byte breakdown of one skip-split (v5–v7) segment's postings, for the
/// #386 bit-packing experiment. Diagnostics only: nothing on the query or
/// write path calls it.
#[doc(hidden)]
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PostingsSectionStats {
    /// The `inverted.idx` TOC version (5 or 6).
    pub inverted_version: u32,
    pub terms: u64,
    pub postings: u64,
    /// Postings in full [`SCORING_BLOCK_LEN`] blocks: the only ones v6
    /// bit-packs.
    pub postings_in_full_blocks: u64,
    /// Per-term doc count + skip table, as stored.
    pub skip_bytes: u64,
    /// Scoring `(doc, tf)` sections, as stored.
    pub scoring_bytes: u64,
    /// Positions sections, as stored (the same codec in v5 and v6).
    pub positions_bytes: u64,
    /// The same scoring blocks re-encoded as v5 varints and as v6
    /// (full blocks bit-packed, tails varint): a codec-only comparison on
    /// identical postings, whatever the segment layout.
    pub scoring_bytes_as_v5: u64,
    pub scoring_bytes_as_v6: u64,
    /// Total logical (decompressed) bytes of the `postings-*.bin` shards
    /// the TOC references.
    pub shard_logical_bytes: u64,
}

/// [`PostingsSectionStats`] for a split segment whose shards are all local
/// (whole files, not span-cache fragments). Errors on v3/v4 segments, on a
/// missing shard and on any span or block that does not decode.
#[doc(hidden)]
pub fn postings_section_stats(segment_dir: &Path) -> Result<PostingsSectionStats, KoshaError> {
    let corrupt =
        |msg: String| KoshaError::CorruptSegment(format!("{}: {msg}", segment_dir.display()));
    let data = read_inverted_payload(fs::read(segment_dir.join("inverted.idx"))?)?;
    let index = SplitInvertedIndex::from_bytes(data, segment_dir.to_path_buf(), None)?;
    if index.is_tiered() {
        return Err(corrupt("postings are already tiered".into()));
    }
    let inverted_version = u32::from_le_bytes(index.monolithic_data()[4..8].try_into().unwrap());
    let Some(version) = index.encoding.skip_split() else {
        return Err(corrupt(format!(
            "inverted version {inverted_version} is not skip-split (v5/v6/v7)"
        )));
    };
    let mut by_blob: BTreeMap<usize, Vec<(usize, usize)>> = BTreeMap::new();
    for i in 0..index.term_count {
        let (_, _, blob_id, off, len) = index.monolithic_raw_entry(i);
        by_blob.entry(blob_id).or_default().push((off, len));
    }
    let mut stats = PostingsSectionStats {
        inverted_version,
        terms: index.term_count as u64,
        ..Default::default()
    };
    let mut block = Vec::with_capacity(SCORING_BLOCK_LEN);
    let mut scratch = Vec::new();
    for (blob_id, spans) in by_blob {
        let blob = index
            .read_posting_blob(blob_id)
            .ok_or_else(|| corrupt(format!("shard {blob_id} missing or unreadable")))?;
        stats.shard_logical_bytes += blob.len() as u64;
        for (off, len) in spans {
            let bytes = off
                .checked_add(len)
                .and_then(|end| blob.get(off..end))
                .ok_or_else(|| corrupt(format!("span out of shard {blob_id} bounds")))?;
            let parsed = BlockedTermPostings::parse(bytes, version)
                .ok_or_else(|| corrupt(format!("span in shard {blob_id} does not parse")))?;
            stats.postings += parsed.doc_count() as u64;
            stats.skip_bytes += u64::from(parsed.scoring_base);
            stats.scoring_bytes += u64::from(parsed.positions_base - parsed.scoring_base);
            stats.positions_bytes += (bytes.len() - parsed.positions_base as usize) as u64;
            for b in 0..parsed.block_count() {
                if !parsed.read_block(b, &mut block) {
                    return Err(corrupt(format!("block {b} in shard {blob_id} corrupt")));
                }
                let prev_doc = if b == 0 {
                    0
                } else {
                    parsed.summary(b - 1).last_doc_id
                };
                scratch.clear();
                bitpack::encode_varint_block(&block, prev_doc, &mut scratch);
                stats.scoring_bytes_as_v5 += scratch.len() as u64;
                if block.len() == SCORING_BLOCK_LEN {
                    stats.postings_in_full_blocks += SCORING_BLOCK_LEN as u64;
                    let docs: [u32; SCORING_BLOCK_LEN] = std::array::from_fn(|i| block[i].doc_id);
                    let tfs: [u32; SCORING_BLOCK_LEN] =
                        std::array::from_fn(|i| block[i].term_frequency);
                    let next_min = if b == 0 { 0 } else { prev_doc.wrapping_add(1) };
                    scratch.clear();
                    bitpack::encode_bp_block(&docs, &tfs, next_min, &mut scratch);
                }
                stats.scoring_bytes_as_v6 += scratch.len() as u64;
            }
        }
    }
    Ok(stats)
}

pub fn inverted_uses_posting_blobs(segment_dir: &Path) -> bool {
    is_blocked_inverted_local(segment_dir) || split_inverted_header(segment_dir).is_some()
}

/// The local `inverted.idx` header when it is a split TOC.
fn split_inverted_header(segment_dir: &Path) -> Option<[u8; INVERTED_HEADER_LEN]> {
    let header = read_inverted_header(&segment_dir.join("inverted.idx"))?;
    if header[0..4] != INVERTED_MAGIC.to_le_bytes() {
        return None;
    }
    let version = u32::from_le_bytes(header[4..8].try_into().unwrap());
    // Delegates to the one canonical predicate — a version list that
    // drifts between this hydration gate and the reader is exactly the
    // PR #83 silent-zero-hits bug (cold reads skip posting-blob hydration
    // and score nothing).
    is_split_inverted_version(version).then_some(header)
}

/// The posting shard count in a local split segment's `inverted.idx`
/// header (the count its reader validates every term's shard against), or
/// `None` when the segment has no shards (not split, no local TOC). Reads
/// only the header, like [`inverted_uses_posting_blobs`]. A count no writer
/// produces reads as 256, so the reader, not hydration, reports the
/// corruption.
pub fn posting_blob_shard_count(segment_dir: &Path) -> Option<usize> {
    if is_blocked_inverted_local(segment_dir) {
        return read_local_inverted_prefix(segment_dir)
            .ok()
            .map(|p| p.shard_count());
    }
    let header = split_inverted_header(segment_dir)?;
    let shards = u32::from_le_bytes(header[12..16].try_into().unwrap()) as usize;
    Some(if valid_posting_blob_shards(shards) {
        shards
    } else {
        POSTING_BLOB_SHARDS
    })
}

/// First [`INVERTED_HEADER_LEN`] bytes of the *logical* (uncompressed)
/// inverted TOC. Raw files are read directly; KIZC-wrapped files
/// stream-decode only enough of the zstd frame to fill the header. The
/// hydration path calls this per segment per search to decide whether
/// `postings-*.bin` shards must be fetched, so it must never pay a
/// whole-file read or decompress — treating the wrapper as "not a split
/// index" here is what silently skipped posting-blob hydration and scored
/// compressed cold segments to zero hits.
fn read_inverted_header(path: &Path) -> Option<[u8; INVERTED_HEADER_LEN]> {
    use std::io::Read;

    let mut file = fs::File::open(path).ok()?;
    let mut outer = [0u8; COMPRESSED_INVERTED_HEADER_LEN];
    file.read_exact(&mut outer).ok()?;
    if outer[0..4] != COMPRESSED_INVERTED_MAGIC.to_le_bytes() {
        let mut header = [0u8; INVERTED_HEADER_LEN];
        header.copy_from_slice(&outer[..INVERTED_HEADER_LEN]);
        return Some(header);
    }
    if u32::from_le_bytes(outer[4..8].try_into().unwrap()) != COMPRESSED_INVERTED_VERSION {
        return None;
    }
    let mut header = [0u8; INVERTED_HEADER_LEN];
    let mut decoder = zstd::stream::read::Decoder::new(file).ok()?;
    decoder.read_exact(&mut header).ok()?;
    Some(header)
}

/// v2 `inverted.idx` layout — a table of contents instead of a stream:
///
/// ```text
/// header   magic:u32  version:u32  term_count:u32  reserved:u32
/// table    term_count × { term_off:u64  term_len:u32
///                          postings_off:u64  postings_len:u32 }
/// pool     all term strings back to back, in sorted term order
/// postings per term: count:u32, then count × { doc_id:u32  tf:u32
///                          npos:u32  npos × pos:u32 }
/// ```
///
/// All offsets are absolute within the file; the table is sorted by term
/// (byte order — the writer sorts), so lookup is a binary search comparing
/// pool slices, with zero parsing at open.
///
/// Why: the legacy stream layout forced `SegmentReader` to materialize the
/// *entire* vocabulary at open — a `String` per term plus a `Vec<Posting>`
/// per term plus a heap `Vec<u32>` per posting — even though a BM25 query
/// touches only its handful of query terms. For a prose corpus that eager
/// parse was the dominant resident cost of an open segment (bigger than the
/// file itself, from per-allocation overhead) and the dominant open-time
/// CPU. Here the whole file stays as one contiguous buffer (resident cost
/// == on-disk cost, which also makes `approx_segment_bytes`' on-disk proxy
/// exact for this file), and postings decode on demand, per queried term,
/// as a transient per-query cost.
///
/// All reads are bounds-checked; the table (spans + term UTF-8) is
/// validated once at open so per-query decode can't walk off the buffer.
pub struct LazyInvertedIndex {
    data: Vec<u8>,
    term_count: usize,
    /// Decoded-postings LRU — see [`PostingsCache`].
    cache: PostingsCache<usize, Arc<Vec<Posting>>>,
}

enum SplitToc {
    Monolithic {
        data: Vec<u8>,
        tier_terms: Option<Vec<TierTerm>>,
    },
    Blocked(Box<inverted_prefix::BlockedToc>),
}

pub struct SplitInvertedIndex {
    toc: SplitToc,
    segment_dir: PathBuf,
    pub(crate) term_count: usize,
    encoding: SplitPostingsEncoding,
    cache: PostingsCache<usize, Arc<Vec<Posting>>>,
    /// v5 (skip-split) only: per-term scoring views (skip table + raw
    /// scoring/positions bytes, block-decoded on demand) — cached
    /// separately from full decodes because the WAND read path never
    /// materializes `Vec<Posting>` at all. Same admission/LRU policy.
    scoring_cache: PostingsCache<usize, Arc<BlockedTermPostings>>,
    /// Set when a term the TOC *contains* could not be served because its
    /// posting-blob shard or dictionary block failed to read or decode (evicted
    /// from the disk cache, truncated, corrupt). Distinguishes "term absent"
    /// (a normal non-match) from "term unreadable" — without the distinction,
    /// a blob or dictionary block evicted after a presence check silently
    /// scores as zero hits (the PR #83 failure class). Readers drain it via
    /// [`SegmentReader::take_blob_read_failure`] and must surface an error
    /// instead of returning results that silently omit the term.
    blob_read_failure: std::sync::atomic::AtomicBool,
    /// Shards are raw (`Footer::posting_blobs_raw`), so a term whose shard
    /// is not local may be served from the sparse span cache
    /// (`postings-XX.bin.spans/`, see [`span_cache`]) that a query node
    /// fills with ranged GETs of just the query terms' spans (#245).
    posting_spans: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct TierTerm {
    pub(crate) df: u32,
    pub(crate) tail_start: u64,
    pub(crate) tail_end: u64,
    pub(crate) frontier: Vec<(u32, u32)>,
}

/// Where one shard's term spans are read from for a batch of terms.
enum BlobSource {
    /// The whole shard (logical, decompressed bytes).
    Whole(Vec<u8>),
    /// The whole local file of a raw shard, read one span at a time with
    /// positional reads. `len` is the file length when it was opened.
    File { file: fs::File, len: u64 },
    /// Only fetched spans of a raw shard are local.
    Spans(span_cache::SpanIndex),
}

impl BlobSource {
    /// The `[off, off + len)` bytes of the shard's logical layout. `None`
    /// when they are not local: out of bounds for the whole shard (corrupt
    /// TOC/shard) or not covered by any span (never fetched, or evicted).
    fn term_bytes(&self, off: usize, len: usize) -> Option<std::borrow::Cow<'_, [u8]>> {
        let end = off.checked_add(len)?;
        match self {
            Self::Whole(blob) => blob.get(off..end).map(std::borrow::Cow::Borrowed),
            Self::File {
                file,
                len: file_len,
            } => {
                // Bounds first, as `Whole` does: a corrupt span must not
                // size an allocation.
                if *file_len < end as u64 {
                    return None;
                }
                let mut bytes = vec![0; len];
                span_cache::read_exact_at(file, &mut bytes, off as u64)
                    .then_some(std::borrow::Cow::Owned(bytes))
            }
            Self::Spans(index) => index
                .read(off as u64, end as u64)
                .map(std::borrow::Cow::Owned),
        }
    }
}

#[derive(Clone, Copy)]
enum SplitPostingsEncoding {
    Fixed32,
    VarintDelta,
    /// v5–v7: `[skip table][scoring (doc,tf)][positions]` per term span — see
    /// [`BlockedTermPostings`] and [`write_postings_skip_split`].
    SkipSplit(u32),
}

impl SplitPostingsEncoding {
    /// The version when term spans are skip-split (v5–v7) and so
    /// parse into a [`BlockedTermPostings`]; `None` for v3/v4.
    fn skip_split(self) -> Option<u32> {
        match self {
            Self::SkipSplit(version) => Some(version),
            Self::Fixed32 | Self::VarintDelta => None,
        }
    }
}

/// Checked little-endian u32 read that advances the cursor.
fn take_u32(buf: &mut &[u8]) -> Option<u32> {
    let (head, rest) = buf.split_first_chunk::<4>()?;
    *buf = rest;
    Some(u32::from_le_bytes(*head))
}

fn put_var_u32(out: &mut Vec<u8>, mut value: u32) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn take_var_u32(buf: &mut &[u8]) -> Option<u32> {
    let mut value = 0u32;
    let mut shift = 0u32;
    for _ in 0..5 {
        let (&byte, rest) = buf.split_first()?;
        *buf = rest;
        value |= u32::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
        shift += 7;
    }
    None
}

fn maybe_compress_inverted(raw: &[u8]) -> Vec<u8> {
    // Small test/admin segments are not worth wrapping; this also keeps
    // tiny fixtures readable as plain `KINV` in tests and diagnostics.
    if raw.len() < 4096 {
        return raw.to_vec();
    }
    match zstd::bulk::compress(raw, INVERTED_COMPRESSION_LEVEL) {
        Ok(compressed) if compressed.len() + COMPRESSED_INVERTED_HEADER_LEN < raw.len() => {
            wrap_compressed_inverted(raw.len(), &compressed)
        }
        _ => raw.to_vec(),
    }
}

fn wrap_compressed_inverted(uncompressed_len: usize, compressed: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(COMPRESSED_INVERTED_HEADER_LEN + compressed.len());
    out.extend_from_slice(&COMPRESSED_INVERTED_MAGIC.to_le_bytes());
    out.extend_from_slice(&COMPRESSED_INVERTED_VERSION.to_le_bytes());
    out.extend_from_slice(&(uncompressed_len as u64).to_le_bytes());
    out.extend_from_slice(compressed);
    out
}

fn read_inverted_payload(data: Vec<u8>) -> Result<Vec<u8>, KoshaError> {
    if data.len() < COMPRESSED_INVERTED_HEADER_LEN
        || data[0..4] != COMPRESSED_INVERTED_MAGIC.to_le_bytes()
    {
        return Ok(data);
    }

    let corrupt = |msg: &str| KoshaError::CorruptSegment(format!("compressed inverted.idx: {msg}"));
    let version = u32::from_le_bytes(data[4..8].try_into().unwrap());
    if version != COMPRESSED_INVERTED_VERSION {
        return Err(corrupt(&format!("unsupported version {version}")));
    }
    let uncompressed_len = u64::from_le_bytes(data[8..16].try_into().unwrap());
    let max_len: usize = uncompressed_len
        .try_into()
        .map_err(|_| corrupt("uncompressed length overflows usize"))?;
    let decoded = zstd::bulk::decompress(&data[COMPRESSED_INVERTED_HEADER_LEN..], max_len)
        .map_err(|e| corrupt(&format!("decompress failed: {e}")))?;
    if decoded.len() != max_len {
        return Err(corrupt("decompressed length mismatch"));
    }
    Ok(decoded)
}

/// Per-segment byte budget for [`PostingsCache`]
/// (`KOSHA_POSTINGS_CACHE_MAX_BYTES`, default 4 MiB, `0` disables). Read
/// once — segments are opened frequently and this must not cost an env
/// lookup per open.
fn postings_cache_max_bytes() -> usize {
    static BUDGET: OnceLock<usize> = OnceLock::new();
    *BUDGET.get_or_init(|| {
        std::env::var("KOSHA_POSTINGS_CACHE_MAX_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(4 * 1024 * 1024)
    })
}

/// Process-wide byte budget for decoded *vector* postings
/// (`KOSHA_VECTOR_POSTINGS_CACHE_MAX_BYTES`, default 512 MiB, `0` disables).
///
/// One budget for every open segment, not one per segment: a kNN query's
/// working set is hundreds of whole postings of `dim`-wide vectors (a
/// compacted segment's postings decode to over a GB), so a per-segment cap
/// large enough to help multiplied by the number of open vector segments
/// had no bound at all. [`shared_vector_cache`] holds every segment's
/// entries in one LRU under this budget, so the hottest postings across all
/// segments stay and resident decoded vector postings never exceed it.
/// Entries also report to the segment's [`PostingsMemoryAccount`], so they
/// count toward the query pod's live-bytes watermark.
fn vector_postings_cache_max_bytes() -> usize {
    static BUDGET: OnceLock<usize> = OnceLock::new();
    *BUDGET.get_or_init(|| {
        std::env::var("KOSHA_VECTOR_POSTINGS_CACHE_MAX_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(512 * 1024 * 1024)
    })
}

/// Per-segment byte budget for the decoded late-interaction (`.ivf`)
/// postings LRU (`KOSHA_LATE_INTERACTION_POSTINGS_CACHE_MAX_BYTES`, default
/// 32 MiB, `0` disables) — #205. Separate from the single-vector budget so
/// a token-index working set (query tokens x `nprobe` postings per query)
/// does not evict the single-vector one. Entries report to the same
/// live-bytes account as every other postings cache.
fn late_interaction_postings_cache_max_bytes() -> usize {
    static BUDGET: OnceLock<usize> = OnceLock::new();
    *BUDGET.get_or_init(|| {
        std::env::var("KOSHA_LATE_INTERACTION_POSTINGS_CACHE_MAX_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(32 * 1024 * 1024)
    })
}

/// Optional live-memory account the segment's per-segment postings LRU
/// reports its resident bytes to (Tier 1 O6). The decoded form of postings
/// lives outside the on-disk format (the per-query `PostingsCache`), so
/// `MemoryLedger`'s `approx_segment_bytes` never saw it — and a hot-term or
/// wildcard workload can grow aggregate decoded bytes across many open
/// segments without any admission signal. Wiring insert/evict deltas in
/// here closes that gap: aggregate postings memory now counts toward the
/// query pod's live-bytes watermark.
///
/// Methods are `u64` deltas (`add` for a positive insertion, `release` for
/// a negative eviction/drop); the implementor is expected to fold them into
/// its own accounting atomically. `Send + Sync` so an `Arc<dyn …>` can
/// thread through `InvertedAccess` and into rayon-scored segments.
pub trait PostingsMemoryAccount: Send + Sync {
    fn add_postings(&self, bytes: u64);
    fn release_postings(&self, bytes: u64);
}

type SharedAccount = Arc<dyn PostingsMemoryAccount + Send + Sync>;

/// Process-wide figures of one kind of decoded-postings cache, summed over
/// every cache of that kind (the text caches are per segment), for
/// `kosha_cache_*` on `GET /metrics`.
struct PostingsCacheCounters {
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    bytes: AtomicU64,
}

impl PostingsCacheCounters {
    const fn new() -> Self {
        Self {
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }

    fn snapshot(&self) -> PostingsCacheStats {
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        PostingsCacheStats {
            hits: load(&self.hits),
            misses: load(&self.misses),
            evictions: load(&self.evictions),
            bytes: load(&self.bytes),
        }
    }

    fn release_bytes(&self, bytes: usize) {
        if bytes > 0 {
            self.bytes.fetch_sub(bytes as u64, Ordering::Relaxed);
        }
    }
}

static TEXT_POSTINGS_COUNTERS: PostingsCacheCounters = PostingsCacheCounters::new();
static VECTOR_POSTINGS_COUNTERS: PostingsCacheCounters = PostingsCacheCounters::new();
/// Kept apart from the text and vector figures; not exported yet.
static LATE_INTERACTION_POSTINGS_COUNTERS: PostingsCacheCounters = PostingsCacheCounters::new();

/// Lookups, budget evictions and resident bytes of one kind of decoded
/// postings cache since the process started. A hit is a lookup that found
/// its entry; a miss is one that went on to read and decode the posting.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PostingsCacheStats {
    pub hits: u64,
    pub misses: u64,
    /// Entries evicted to stay within the cache's byte budget.
    pub evictions: u64,
    pub bytes: u64,
}

/// [`PostingsCacheStats`] of the per-segment text postings caches, summed.
pub fn text_postings_cache_stats() -> PostingsCacheStats {
    TEXT_POSTINGS_COUNTERS.snapshot()
}

/// [`PostingsCacheStats`] of the process-wide vector postings cache.
pub fn vector_postings_cache_stats() -> PostingsCacheStats {
    VECTOR_POSTINGS_COUNTERS.snapshot()
}

/// Small LRU of decoded postings.
///
/// The lazy v2 format trades resident memory for a per-query decode — the
/// right trade for the vocabulary at large, but a hot query term ("the")
/// then re-decodes its (large) postings on every query, and a wildcard
/// expanding to thousands of terms re-decodes a big slice of the index per
/// query. Caching the *decoded form of recently-queried terms only* keeps
/// the v1 warm-path amortization for exactly the hot subset, while the
/// cold/open/resident wins of the lazy format stand: the text budget is a
/// few MiB per segment (see [`postings_cache_max_bytes`]), not the whole
/// vocabulary. Text caches are per segment, keyed by term-table index; the
/// vector cache is one per process (see [`shared_vector_cache`]).
///
/// Entries are `Arc`s, so a hit is a pointer clone and eviction never
/// invalidates postings an in-flight query still holds. Approximate entry
/// cost: `count × size_of::<Posting>()` + 4 bytes per position.
///
/// Every operation is O(1) amortized under the one lock: a hit re-stamps
/// the entry and appends to [`StampedFifo`] instead of searching the
/// recency order, so a warm kNN query that hits thousands of postings does
/// not pay a scan of the cache per hit.
///
/// Resident bytes are reported to each entry's [`PostingsMemoryAccount`]
/// (insert adds, evict and drop release), so aggregate decoded postings
/// count toward the query pod's live-bytes watermark.
struct PostingsCache<K, V> {
    max_bytes: usize,
    /// Boxed: a segment embeds three text caches, and inline state would
    /// make `InvertedAccess`'s variants lopsided.
    state: Box<RwLock<PostingsCacheState<K, V>>>,
    /// Account for [`Self::insert`]; the shared vector cache has none and
    /// takes each segment's account per entry ([`Self::insert_for`]).
    account: Option<SharedAccount>,
    /// Where this cache's hits, misses, evictions and bytes are summed.
    counters: &'static PostingsCacheCounters,
}

struct CacheEntry<V> {
    value: V,
    bytes: usize,
    /// This entry's latest stamp in [`PostingsCacheState::recency`].
    stamp: u64,
    account: Option<SharedAccount>,
}

struct PostingsCacheState<K, V> {
    entries: HashMap<K, CacheEntry<V>>,
    recency: StampedFifo<K>,
    total_bytes: usize,
    /// Keys missed recently and not yet admitted, with their stamp in
    /// `miss_order` — the second-touch history ("ghost list"), see
    /// [`PostingsCache::admit_on_miss_within`].
    misses: HashMap<K, u64>,
    miss_order: StampedFifo<K>,
}

/// Keys in the order they were last stamped. Re-stamping a key appends it
/// again instead of moving it, and the older position is skipped when it
/// reaches the front (its stamp no longer matches the owner's), so a touch
/// is O(1) and the order is exact LRU. Stale positions are dropped in one
/// pass once they outnumber the live ones, which keeps the queue under
/// `2 × live + 64` and the compaction cost amortized O(1) per touch.
struct StampedFifo<K> {
    queue: VecDeque<(K, u64)>,
    next: u64,
}

impl<K: Copy> StampedFifo<K> {
    fn new() -> Self {
        Self {
            queue: VecDeque::new(),
            next: 0,
        }
    }

    /// Append `key` as the most recent; returns its new stamp.
    fn stamp(&mut self, key: K) -> u64 {
        let stamp = self.next;
        self.next += 1;
        self.queue.push_back((key, stamp));
        stamp
    }

    /// Remove and return the least recently stamped key that is still
    /// current (`current(key)` is its latest stamp, `None` once gone).
    fn pop_oldest(&mut self, current: impl Fn(&K) -> Option<u64>) -> Option<K> {
        while let Some((key, stamp)) = self.queue.pop_front() {
            if current(&key) == Some(stamp) {
                return Some(key);
            }
        }
        None
    }

    /// Drop stale positions once they outnumber the `live` current ones.
    fn compact(&mut self, live: usize, current: impl Fn(&K) -> Option<u64>) {
        if self.queue.len() > 2 * live + 64 {
            self.queue
                .retain(|(key, stamp)| current(key) == Some(*stamp));
        }
    }
}

/// Capacity of the text caches' second-touch history. Big enough to
/// remember a realistic hot working set between queries; small enough that
/// a wildcard blast writing thousands of one-shot entries through it costs
/// nothing.
const POSTINGS_CACHE_MISS_RING: usize = 256;

/// Upper bound on the vector cache's second-touch history (see
/// [`PostingsCache::vector_miss_window`]): 2^18 keys, ~20 MiB of map and
/// queue at the worst case of tiny postings and a large budget.
const VECTOR_MISS_WINDOW_MAX: usize = 1 << 18;

impl<K: Copy + Eq + std::hash::Hash, V: Clone> PostingsCache<K, V> {
    fn new(
        max_bytes: usize,
        account: Option<SharedAccount>,
        counters: &'static PostingsCacheCounters,
    ) -> Self {
        Self {
            max_bytes,
            state: Box::new(RwLock::new(PostingsCacheState {
                entries: HashMap::new(),
                recency: StampedFifo::new(),
                total_bytes: 0,
                misses: HashMap::new(),
                miss_order: StampedFifo::new(),
            })),
            account,
            counters,
        }
    }

    /// The cached value for `key`, marking it most recently used.
    fn get(&self, key: K) -> Option<V> {
        if self.max_bytes == 0 {
            return None;
        }
        let mut guard = self.state.write().unwrap();
        let st = &mut *guard;
        let entry = st.entries.get_mut(&key)?;
        self.counters.hits.fetch_add(1, Ordering::Relaxed);
        entry.stamp = st.recency.stamp(key);
        let hit = entry.value.clone();
        let entries = &st.entries;
        st.recency
            .compact(entries.len(), |k| entries.get(k).map(|e| e.stamp));
        Some(hit)
    }

    /// Whether `key` is cached, without touching its recency. Keeps
    /// nothing alive: a caller that skips reading `key` elsewhere because
    /// it is cached must pin it with [`Self::get`] instead (finding 31).
    #[cfg_attr(not(test), allow(dead_code))]
    fn contains(&self, key: K) -> bool {
        self.max_bytes != 0 && self.state.read().unwrap().entries.contains_key(&key)
    }

    /// Second-touch admission for the text caches: see
    /// [`Self::admit_on_miss_within`], with a history of
    /// [`POSTINGS_CACHE_MISS_RING`] keys.
    fn admit_on_miss(&self, key: K) -> bool {
        self.admit_on_miss_within(key, POSTINGS_CACHE_MISS_RING)
    }

    /// Second-touch admission, recorded on a cache miss: returns whether
    /// `key` was *already* missed within the last `window` distinct missed
    /// keys (→ the caller should cache the decode), and remembers the miss
    /// either way. O(1) amortized.
    ///
    /// Why not cache every decode: a wildcard query expanding to thousands
    /// of terms, or a kNN probe of a namespace scanned once, would write
    /// its entire one-shot working set through the cache each time —
    /// evicting the genuinely hot entries and paying insert/evict churn
    /// for entries that are never reused. Requiring a second miss within
    /// the window filters exactly that traffic: recurring keys get
    /// admitted on their second lookup; one-shot ones age out of the
    /// history without disturbing anything.
    fn admit_on_miss_within(&self, key: K, window: usize) -> bool {
        self.counters.misses.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.state.write().unwrap();
        let st = &mut *guard;
        if st.misses.remove(&key).is_some() {
            return true;
        }
        let stamp = st.miss_order.stamp(key);
        st.misses.insert(key, stamp);
        while st.misses.len() > window {
            let misses = &st.misses;
            match st.miss_order.pop_oldest(|k| misses.get(k).copied()) {
                Some(oldest) => {
                    st.misses.remove(&oldest);
                }
                None => break,
            }
        }
        let misses = &st.misses;
        st.miss_order
            .compact(misses.len(), |k| misses.get(k).copied());
        false
    }

    /// The vector cache's second-touch window: as many keys as the budget
    /// holds entries of the current mean size (`estimate` bytes while the
    /// cache is empty), between [`POSTINGS_CACHE_MISS_RING`] and
    /// [`VECTOR_MISS_WINDOW_MAX`].
    ///
    /// This is a 2Q-style ghost list sized to the cache's own reach. A
    /// posting missed again before that many other postings were missed
    /// would also have stayed resident had it been cached, so it is
    /// admitted — however many postings one query probes, and however
    /// many segments share the cache. A posting that recurs only after
    /// more misses than the cache can hold would be evicted before its
    /// reuse anyway (one query probing more than the budget holds, run
    /// again: the LRU loop), so it is not admitted and does not churn.
    /// A fixed 256-key window admitted nothing once one query probed more
    /// than 256 postings (1,610 per segment on staging), and every warm
    /// query re-read and re-decoded ~700 MB.
    fn vector_miss_window(&self, estimate: usize) -> usize {
        let mean = {
            let st = self.state.read().unwrap();
            if st.entries.is_empty() {
                estimate
            } else {
                st.total_bytes / st.entries.len()
            }
        };
        (self.max_bytes / mean.max(1)).clamp(POSTINGS_CACHE_MISS_RING, VECTOR_MISS_WINDOW_MAX)
    }

    /// Whether [`Self::insert`] would keep an entry of `bytes` at all.
    fn accepts(&self, bytes: usize) -> bool {
        self.max_bytes != 0 && bytes <= self.max_bytes
    }

    fn insert(&self, key: K, value: V, bytes: usize) {
        self.insert_for(key, value, bytes, self.account.as_ref());
    }

    /// [`Self::insert`] charging `account` for the entry's bytes.
    fn insert_for(&self, key: K, value: V, bytes: usize, account: Option<&SharedAccount>) {
        // An entry bigger than the whole budget would evict everything and
        // then itself churn on every query — don't cache it at all.
        if !self.accepts(bytes) {
            return;
        }
        // Capture what changed in resident bytes while holding the cache
        // lock, then report add/release deltas to the live-bytes account
        // *after* releasing it — the account (kosha-query's `MemoryLedger`)
        // takes its own lock, and the established lock-order invariant is
        // "cache locks may be held while taking the ledger lock, never the
        // reverse." Reporting outside the cache lock keeps that direction
        // clean and avoids any reentrancy if `add_postings` ever touches
        // the same cache. Evicted entries are freed out there too: one
        // insert can evict many postings, and every kNN worker of every
        // segment waits on this lock.
        let mut gone: Vec<CacheEntry<V>> = Vec::new();
        let mut evictions = 0u64;
        {
            let mut guard = self.state.write().unwrap();
            let st = &mut *guard;
            let stamp = st.recency.stamp(key);
            let entry = CacheEntry {
                value,
                bytes,
                stamp,
                account: account.cloned(),
            };
            if let Some(old) = st.entries.insert(key, entry) {
                // Replacing an entry: release its bytes, add the new ones.
                st.total_bytes -= old.bytes;
                gone.push(old);
            }
            st.total_bytes += bytes;
            while st.total_bytes > self.max_bytes {
                let entries = &st.entries;
                let Some(oldest) = st.recency.pop_oldest(|k| entries.get(k).map(|e| e.stamp))
                else {
                    break;
                };
                if let Some(evicted) = st.entries.remove(&oldest) {
                    st.total_bytes -= evicted.bytes;
                    gone.push(evicted);
                    evictions += 1;
                }
            }
            let entries = &st.entries;
            st.recency
                .compact(entries.len(), |k| entries.get(k).map(|e| e.stamp));
        }
        self.counters
            .bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.counters
            .release_bytes(gone.iter().map(|entry| entry.bytes).sum());
        if evictions > 0 {
            self.counters
                .evictions
                .fetch_add(evictions, Ordering::Relaxed);
        }
        release_and_free(gone);
        if let Some(account) = account {
            account.add_postings(bytes as u64);
        }
    }

    /// Remove every entry whose key `doomed` selects, releasing its bytes
    /// to its account. O(entries) under the lock; the entries are freed
    /// after it is released (a segment's postings can be thousands of
    /// allocations, and this runs from `SegmentReader::drop`). Remembered misses are left to age out
    /// of their bounded window: purging them would cost a pass over up to
    /// [`VECTOR_MISS_WINDOW_MAX`] keys under the lock every kNN shares.
    fn remove_where(&self, doomed: impl Fn(&K) -> bool) {
        let removed = {
            // Reachable from `Drop`: a poisoned lock must not panic there.
            let mut guard = self.state.write().unwrap_or_else(|e| e.into_inner());
            let st = &mut *guard;
            let removed: Vec<CacheEntry<V>> = st
                .entries
                .extract_if(|key, _| doomed(key))
                .map(|(_, entry)| entry)
                .collect();
            st.total_bytes -= removed.iter().map(|entry| entry.bytes).sum::<usize>();
            let entries = &st.entries;
            st.recency
                .compact(entries.len(), |k| entries.get(k).map(|e| e.stamp));
            removed
        };
        self.counters
            .release_bytes(removed.iter().map(|entry| entry.bytes).sum());
        release_and_free(removed);
    }

    /// Bytes held by the entries `selected` picks. O(entries).
    fn resident_bytes_where(&self, selected: impl Fn(&K) -> bool) -> usize {
        let st = self.state.read().unwrap();
        st.entries
            .iter()
            .filter(|(key, _)| selected(key))
            .map(|(_, entry)| entry.bytes)
            .sum()
    }
}

/// Free entries taken out of a cache, then release their bytes with one
/// call per distinct account (dropping thousands of entries notifies the
/// ledger once). Call with the cache lock released.
fn release_and_free<V>(gone: Vec<CacheEntry<V>>) {
    let mut totals: Vec<(SharedAccount, u64)> = Vec::new();
    for entry in gone {
        let Some(account) = entry.account else {
            continue;
        };
        match totals.iter_mut().find(|(a, _)| Arc::ptr_eq(a, &account)) {
            Some((_, total)) => *total += entry.bytes as u64,
            None => totals.push((account, entry.bytes as u64)),
        }
    }
    for (account, total) in totals {
        if total > 0 {
            account.release_postings(total);
        }
    }
}

impl<K, V> Drop for PostingsCache<K, V> {
    fn drop(&mut self) {
        // Release whatever this cache still holds to the live-bytes
        // accounts, so `MemoryLedger::live` stays truthful as the owning
        // `SegmentReader` (and its caches) go away — see the trait doc.
        // Taken under the lock, reported outside it (same lock-order
        // discipline as `insert_for`).
        let gone: Vec<CacheEntry<V>> = {
            let mut st = self.state.write().unwrap_or_else(|e| e.into_inner());
            st.entries.drain().map(|(_, entry)| entry).collect()
        };
        self.counters
            .release_bytes(gone.iter().map(|entry| entry.bytes).sum());
        release_and_free(gone);
    }
}

/// Postings handle returned by [`SegmentReader::postings`]. Derefs to
/// `[Posting]`, so call sites treat it as a slice regardless of the
/// underlying storage: legacy (v1) segments lend a borrow into their parsed
/// map; v2 segments hand out a shared `Arc` of the on-demand decode (a
/// pointer clone on a [`PostingsCache`] hit).
pub enum PostingsRef<'a> {
    Borrowed(&'a [Posting]),
    Shared(Arc<Vec<Posting>>),
}

/// Scoring-side postings handle returned by
/// [`SegmentReader::scoring_postings_for_terms`]: v5 segments hand out the
/// block-lazy skip-table view; older formats fall back to the classic full
/// decode (shared with the phrase path and the postings cache), which the
/// caller walks exactly as before.
pub enum ScoringPostingsRef<'a> {
    Blocked(Arc<BlockedTermPostings>),
    Decoded(PostingsRef<'a>),
}

impl ScoringPostingsRef<'_> {
    /// The term's document frequency in this segment (number of postings,
    /// deleted documents included — the same `df` BM25 scores with).
    pub fn doc_count(&self) -> usize {
        match self {
            Self::Blocked(b) => b.doc_count(),
            Self::Decoded(p) => p.len(),
        }
    }
}

impl std::ops::Deref for PostingsRef<'_> {
    type Target = [Posting];
    fn deref(&self) -> &[Posting] {
        match self {
            Self::Borrowed(s) => s,
            Self::Shared(a) => a.as_slice(),
        }
    }
}

impl PostingsRef<'_> {
    /// Owned copy of the postings — clones unless this is the sole
    /// reference to a shared decode.
    pub fn into_owned(self) -> Vec<Posting> {
        match self {
            Self::Borrowed(s) => s.to_vec(),
            Self::Shared(a) => Arc::try_unwrap(a).unwrap_or_else(|a| (*a).clone()),
        }
    }
}

impl LazyInvertedIndex {
    /// Does this buffer carry the v2 magic? (`false` → legacy v1 stream.)
    fn detect(data: &[u8]) -> bool {
        data.len() >= INVERTED_HEADER_LEN && data[0..4] == INVERTED_MAGIC.to_le_bytes()
    }

    /// Validate the header and the full term table (span bounds and term
    /// UTF-8) once, so every later accessor can trust the table. One cheap
    /// pass over fixed-width entries — no postings are touched.
    fn from_bytes(
        data: Vec<u8>,
        account: Option<Arc<dyn PostingsMemoryAccount + Send + Sync>>,
    ) -> Result<Self, KoshaError> {
        let corrupt = |msg: &str| KoshaError::CorruptSegment(format!("inverted.idx: {msg}"));
        if !Self::detect(&data) {
            return Err(corrupt("missing v2 magic"));
        }
        let version = u32::from_le_bytes(data[4..8].try_into().unwrap());
        if version != INLINE_INVERTED_VERSION {
            return Err(corrupt(&format!("unsupported version {version}")));
        }
        let term_count = u32::from_le_bytes(data[8..12].try_into().unwrap()) as usize;
        let table_end = INVERTED_HEADER_LEN
            .checked_add(
                term_count
                    .checked_mul(INVERTED_TABLE_ENTRY_LEN)
                    .ok_or_else(|| corrupt("term table length overflows"))?,
            )
            .ok_or_else(|| corrupt("term table length overflows"))?;
        if table_end > data.len() {
            return Err(corrupt("term table extends past end of file"));
        }
        let index = Self {
            data,
            term_count,
            cache: PostingsCache::new(postings_cache_max_bytes(), account, &TEXT_POSTINGS_COUNTERS),
        };
        for i in 0..term_count {
            let (term_off, term_len, p_off, p_len) = index.raw_entry(i);
            let term_end = term_off
                .checked_add(term_len)
                .filter(|&e| e <= index.data.len());
            let postings_end = p_off.checked_add(p_len).filter(|&e| e <= index.data.len());
            if term_end.is_none() || postings_end.is_none() {
                return Err(corrupt(&format!("table entry {i} out of bounds")));
            }
            if std::str::from_utf8(&index.data[term_off..term_off + term_len]).is_err() {
                return Err(corrupt(&format!("table entry {i} term is not UTF-8")));
            }
        }
        Ok(index)
    }

    /// Raw table entry `i` as `(term_off, term_len, postings_off,
    /// postings_len)` in file-absolute byte offsets. Caller must have
    /// `i < term_count`; spans are validated by `from_bytes`.
    fn raw_entry(&self, i: usize) -> (usize, usize, usize, usize) {
        let base = INVERTED_HEADER_LEN + i * INVERTED_TABLE_ENTRY_LEN;
        let e = &self.data[base..base + INVERTED_TABLE_ENTRY_LEN];
        (
            u64::from_le_bytes(e[0..8].try_into().unwrap()) as usize,
            u32::from_le_bytes(e[8..12].try_into().unwrap()) as usize,
            u64::from_le_bytes(e[12..20].try_into().unwrap()) as usize,
            u32::from_le_bytes(e[20..24].try_into().unwrap()) as usize,
        )
    }

    /// Term `i`'s string, zero-copy from the pool. UTF-8 validated at open.
    fn term_at(&self, i: usize) -> &str {
        let (off, len, _, _) = self.raw_entry(i);
        std::str::from_utf8(&self.data[off..off + len]).unwrap_or_default()
    }

    /// Binary search over the (sorted) term table.
    fn find(&self, term: &str) -> Option<usize> {
        let mut lo = 0usize;
        let mut hi = self.term_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.term_at(mid).cmp(term) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }

    fn contains_term(&self, term: &str) -> bool {
        self.find(term).is_some()
    }

    /// All terms in sorted order (the table's physical order), zero-copy.
    fn all_terms(&self) -> Vec<&str> {
        (0..self.term_count).map(|i| self.term_at(i)).collect()
    }

    /// Postings for one term: a shared handle to the decoded form, served
    /// from the per-segment LRU when the term was queried recently (a
    /// pointer clone), decoded on demand otherwise. `None` for absent
    /// terms.
    fn postings(&self, term: &str) -> Option<Arc<Vec<Posting>>> {
        let i = self.find(term)?;
        if let Some(hit) = self.cache.get(i) {
            return Some(hit);
        }
        let admit = self.cache.admit_on_miss(i);
        let (postings, approx_bytes) = self.decode_postings(i)?;
        let arc = Arc::new(postings);
        if admit {
            self.cache.insert(i, Arc::clone(&arc), approx_bytes);
        }
        Some(arc)
    }

    /// Decode term `i`'s postings, returning them with their approximate
    /// in-memory cost (for the cache's byte budget). Decoding is fully
    /// bounds-checked: a corrupt postings region (which open-time
    /// validation deliberately doesn't scan — that would be the eager parse
    /// this format exists to avoid) yields `None` rather than a panic in a
    /// scoring thread.
    fn decode_postings(&self, i: usize) -> Option<(Vec<Posting>, usize)> {
        let (_, _, p_off, p_len) = self.raw_entry(i);
        decode_postings_bytes(&self.data[p_off..p_off + p_len])
    }
}

fn decode_postings_bytes(mut buf: &[u8]) -> Option<(Vec<Posting>, usize)> {
    let count = take_u32(&mut buf)? as usize;
    // Guard Vec::with_capacity against a corrupt count: a posting is at
    // least 12 bytes, so cap by what the span could physically hold.
    let mut postings = Vec::with_capacity(count.min(buf.len() / 12 + 1));
    let mut position_count = 0usize;
    for _ in 0..count {
        let doc_id = take_u32(&mut buf)?;
        let term_frequency = take_u32(&mut buf)?;
        let npos = take_u32(&mut buf)? as usize;
        let mut positions = Vec::with_capacity(npos.min(buf.len() / 4 + 1));
        for _ in 0..npos {
            positions.push(take_u32(&mut buf)?);
        }
        position_count += positions.len();
        postings.push(Posting {
            doc_id,
            term_frequency,
            positions,
        });
    }
    let approx_bytes = postings.len() * std::mem::size_of::<Posting>() + position_count * 4;
    Some((postings, approx_bytes))
}

/// Cache-miss postings reads pending against one blob: (entry index, term,
/// offset within the blob, span length, admit-to-cache).
/// `(term_table_index, output_slot, term, postings_off, postings_len, admit)`
/// for terms whose postings must be decoded from a blob shard —
/// `output_slot` carries the term's position in the caller's requested
/// order so the batched decode can emit deterministically.
type PendingBlobReads<'a> = Vec<(usize, usize, &'a str, usize, usize, bool)>;

/// v4 span codec, retained for fixtures/tests and as the byte-identity
/// reference for [`TermEncoder`]'s v4 mode (`KOSHA_POSTINGS_WRITE_VERSION=4`).
#[cfg_attr(not(test), allow(dead_code))]
fn write_postings_varint_delta(out: &mut Vec<u8>, postings: &[Posting]) {
    put_var_u32(out, postings.len() as u32);
    let mut prev_doc_id = 0u32;
    for posting in postings {
        put_var_u32(out, posting.doc_id.wrapping_sub(prev_doc_id));
        prev_doc_id = posting.doc_id;
        put_var_u32(out, posting.term_frequency);
        put_var_u32(out, posting.positions.len() as u32);
        let mut prev_pos = 0u32;
        for &pos in &posting.positions {
            put_var_u32(out, pos.wrapping_sub(prev_pos));
            prev_pos = pos;
        }
    }
}

fn decode_postings_varint_delta_bytes(mut buf: &[u8]) -> Option<(Vec<Posting>, usize)> {
    let count = take_var_u32(&mut buf)? as usize;
    let mut postings = Vec::with_capacity(count);
    let mut position_count = 0usize;
    let mut prev_doc_id = 0u32;
    for _ in 0..count {
        let doc_delta = take_var_u32(&mut buf)?;
        let doc_id = prev_doc_id.wrapping_add(doc_delta);
        prev_doc_id = doc_id;
        let term_frequency = take_var_u32(&mut buf)?;
        let npos = take_var_u32(&mut buf)? as usize;
        let mut positions = Vec::with_capacity(npos);
        let mut prev_pos = 0u32;
        for _ in 0..npos {
            let pos_delta = take_var_u32(&mut buf)?;
            let pos = prev_pos.wrapping_add(pos_delta);
            prev_pos = pos;
            positions.push(pos);
        }
        position_count += positions.len();
        postings.push(Posting {
            doc_id,
            term_frequency,
            positions,
        });
    }
    let approx_bytes = postings.len() * std::mem::size_of::<Posting>() + position_count * 4;
    Some((postings, approx_bytes))
}

/// Posting-block granularity of the v5 skip-split encoding. One skip entry
/// summarizes each block; scoring decode happens a block at a time.
pub const SCORING_BLOCK_LEN: usize = 128;

/// The scoring-side view of one posting: everything BM25/WAND needs, and
/// nothing else. `Copy` and 8 bytes flat — a decoded block is a small,
/// cache-friendly array instead of `Vec<Posting>`'s per-posting heap
/// positions vector.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScoringPosting {
    pub doc_id: u32,
    pub term_frequency: u32,
}

/// One skip-table entry: the write-time summary of a 128-posting block.
/// `max_tf`/`min_field_length` feed the BM25 block upper bound without
/// touching posting bytes or the doc store; `last_doc_id` drives the
/// leapfrog gallop; the byte range delimits the block's scoring bytes so a
/// block decodes standalone (delta base = previous entry's `last_doc_id`).
#[derive(Clone, Copy, Debug)]
pub struct ScoringBlockSummary {
    pub last_doc_id: u32,
    pub max_tf: u32,
    pub min_field_length: u32,
    scoring_start: u32,
    scoring_end: u32,
}

/// Serialize one term's postings in the v5 skip-split span layout:
///
/// ```text
/// n_postings: varint
/// per block (ceil(n/128)): last_doc_id delta from previous block's last
///                          scoring byte length of the block
///                          max_tf
///                          min_field_length          (all varints)
/// scoring bytes: per posting, doc_id delta from previous posting + tf
///                (the delta chain runs across blocks; the skip table
///                provides each block's decode base)
/// positions bytes: per posting (same ordinal order), n_positions +
///                  position deltas — read only by the full-postings path
/// ```
///
/// The production writer encodes the same bytes incrementally with
/// [`TermEncoder`] (#242); this whole-list version is the reference the
/// byte-identity tests compare against.
#[cfg_attr(not(test), allow(dead_code))]
fn write_postings_skip_split(out: &mut Vec<u8>, postings: &[Posting], field_lengths: &[u32]) {
    write_postings_skip_split_inner(out, postings, field_lengths, false);
}

/// v6 ([`BITPACKED_SKIP_SPLIT_INVERTED_VERSION`]) reference writer: the v5
/// span with every full 128-posting scoring block bit-packed (see
/// [`bitpack`]); the byte-identity reference for [`TermEncoder`]'s v6 mode.
#[cfg_attr(not(test), allow(dead_code))]
fn write_postings_skip_split_v6(out: &mut Vec<u8>, postings: &[Posting], field_lengths: &[u32]) {
    write_postings_skip_split_inner(out, postings, field_lengths, true);
}

#[cfg_attr(not(test), allow(dead_code))]
fn write_postings_skip_split_inner(
    out: &mut Vec<u8>,
    postings: &[Posting],
    field_lengths: &[u32],
    bitpacked: bool,
) {
    put_var_u32(out, postings.len() as u32);

    let mut scoring: Vec<u8> = Vec::new();
    let mut prev_doc = 0u32;
    let mut prev_last = 0u32;
    for (b, block) in postings.chunks(SCORING_BLOCK_LEN).enumerate() {
        let start = scoring.len();
        let mut max_tf = 0u32;
        let mut min_fl = u32::MAX;
        let pack = bitpacked && block.len() == SCORING_BLOCK_LEN;
        if pack {
            let docs: [u32; SCORING_BLOCK_LEN] = std::array::from_fn(|i| block[i].doc_id);
            let tfs: [u32; SCORING_BLOCK_LEN] = std::array::from_fn(|i| block[i].term_frequency);
            let next_min = if b == 0 { 0 } else { prev_doc.wrapping_add(1) };
            bitpack::encode_bp_block(&docs, &tfs, next_min, &mut scoring);
            prev_doc = block[SCORING_BLOCK_LEN - 1].doc_id;
        }
        for posting in block {
            if !pack {
                put_var_u32(&mut scoring, posting.doc_id.wrapping_sub(prev_doc));
                prev_doc = posting.doc_id;
                put_var_u32(&mut scoring, posting.term_frequency);
            }
            max_tf = max_tf.max(posting.term_frequency);
            if let Some(&field_length) = field_lengths.get(posting.doc_id as usize) {
                min_fl = min_fl.min(field_length);
            }
        }
        let last = block.last().expect("chunks yields non-empty blocks").doc_id;
        put_var_u32(out, last.wrapping_sub(prev_last));
        prev_last = last;
        put_var_u32(out, (scoring.len() - start) as u32);
        put_var_u32(out, max_tf);
        // An unresolvable field length can only mean a doc_seq outside the
        // writer's own records (impossible in practice); 0 keeps the upper
        // bound conservative-valid rather than poisoning it.
        put_var_u32(out, if min_fl == u32::MAX { 0 } else { min_fl });
    }
    out.extend_from_slice(&scoring);

    for posting in postings {
        put_var_u32(out, posting.positions.len() as u32);
        let mut prev_pos = 0u32;
        for &pos in &posting.positions {
            put_var_u32(out, pos.wrapping_sub(prev_pos));
            prev_pos = pos;
        }
    }
}

/// Scoring blocks varint-decoded by [`BlockedTermPostings::read_block`]
/// since process start, across every segment and query (#385). Read with
/// [`scoring_blocks_decoded`]; a bench diffs it around a run and divides by
/// the request count to get blocks decoded per query. One relaxed atomic
/// add per decoded block (each decodes up to `SCORING_BLOCK_LEN` postings).
static SCORING_BLOCKS_DECODED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// See [`SCORING_BLOCKS_DECODED`].
pub fn scoring_blocks_decoded() -> u64 {
    SCORING_BLOCKS_DECODED.load(std::sync::atomic::Ordering::Relaxed)
}

/// One term's parsed skip-split span: skip table in memory, scoring/position bytes
/// shared, blocks decoded strictly on demand — a block the WAND pruning or
/// the leapfrog gallop steps over is never varint-decoded at all.
pub struct BlockedTermPostings<S = Arc<Vec<u8>>> {
    doc_count: u32,
    blocks: Vec<ScoringBlockSummary>,
    /// The whole term span (skip table + scoring + positions): shared when
    /// cached, borrowed for a one-off full decode.
    span: S,
    scoring_base: u32,
    positions_base: u32,
    version: u32,
}

impl<S> BlockedTermPostings<S>
where
    S: std::ops::Deref,
    S::Target: AsRef<[u8]>,
{
    /// Parse a skip-split term span. Validates the skip table against the span
    /// bounds once, so per-block decode can't walk off the buffer.
    fn parse(span: S, version: u32) -> Option<Self> {
        let bytes = (*span).as_ref();
        let mut buf: &[u8] = bytes;
        let doc_count = take_var_u32(&mut buf)?;
        let n_blocks = (doc_count as usize).div_ceil(SCORING_BLOCK_LEN);
        let mut blocks = Vec::with_capacity(n_blocks);
        let mut prev_last = 0u32;
        let mut scoring_off = 0u64;
        for _ in 0..n_blocks {
            let last_delta = take_var_u32(&mut buf)?;
            let len = take_var_u32(&mut buf)?;
            let max_tf = take_var_u32(&mut buf)?;
            let min_field_length = take_var_u32(&mut buf)?;
            let last_doc_id = prev_last.wrapping_add(last_delta);
            prev_last = last_doc_id;
            let scoring_start = u32::try_from(scoring_off).ok()?;
            scoring_off += len as u64;
            blocks.push(ScoringBlockSummary {
                last_doc_id,
                max_tf,
                min_field_length,
                scoring_start,
                scoring_end: u32::try_from(scoring_off).ok()?,
            });
        }
        let scoring_base = bytes.len() - buf.len();
        let positions_base = scoring_base as u64 + scoring_off;
        if positions_base > bytes.len() as u64 {
            return None; // scoring section extends past the span
        }
        Some(Self {
            doc_count,
            blocks,
            scoring_base: u32::try_from(scoring_base).ok()?,
            positions_base: u32::try_from(positions_base).ok()?,
            span,
            version,
        })
    }

    fn span_bytes(&self) -> &[u8] {
        (*self.span).as_ref()
    }

    /// The term's document frequency (number of postings).
    pub fn doc_count(&self) -> usize {
        self.doc_count as usize
    }

    pub fn block_count(&self) -> usize {
        self.blocks.len()
    }

    pub fn summary(&self, block: usize) -> &ScoringBlockSummary {
        &self.blocks[block]
    }

    /// First block at or after `from_block` whose `last_doc_id >= target`
    /// — the only block that can contain `target`. `None` = exhausted.
    pub fn find_block(&self, target: u32, from_block: usize) -> Option<usize> {
        if from_block >= self.blocks.len() {
            return None;
        }
        let rel = self.blocks[from_block..].partition_point(|b| b.last_doc_id < target);
        let idx = from_block + rel;
        (idx < self.blocks.len()).then_some(idx)
    }

    /// Decode block `block`'s `(doc_id, tf)` pairs into `out` (cleared
    /// first). Returns false on corrupt bytes — callers treat that block
    /// as contributing nothing, mirroring the lenient `Option` decode of
    /// the other formats.
    pub fn read_block(&self, block: usize, out: &mut Vec<ScoringPosting>) -> bool {
        out.clear();
        SCORING_BLOCKS_DECODED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let Some(summary) = self.blocks.get(block) else {
            return false;
        };
        let start = self.scoring_base as usize + summary.scoring_start as usize;
        let end = self.scoring_base as usize + summary.scoring_end as usize;
        let Some(buf) = self.span_bytes().get(start..end) else {
            return false;
        };
        let in_block = block_posting_count(self.doc_count as usize, block);
        let prev_doc = if block == 0 {
            0
        } else {
            self.blocks[block - 1].last_doc_id
        };
        if self.version == PACKED_POSITIONS_INVERTED_VERSION && in_block == 1 {
            if !buf.is_empty() {
                return false;
            }
            out.push(ScoringPosting {
                doc_id: summary.last_doc_id,
                term_frequency: summary.max_tf,
            });
            return true;
        }
        let decoded = if self.version >= BITPACKED_SKIP_SPLIT_INVERTED_VERSION
            && in_block == SCORING_BLOCK_LEN
        {
            let next_min = if block == 0 {
                0
            } else {
                prev_doc.wrapping_add(1)
            };
            bitpack::decode_bp_block(buf, next_min, out)
        } else {
            bitpack::decode_varint_block(buf, in_block, prev_doc, out)
        };
        let Some(prev_doc) = decoded else {
            out.clear();
            return false;
        };
        // The delta chain must land exactly on the skip entry's
        // last_doc_id. Without this check a flipped bit in any doc-delta
        // varint still "decodes" — every doc_id after it is shifted, BM25
        // resolves doc_meta for the wrong documents, and the page returns
        // wrong results with confident scores and no error anywhere.
        if prev_doc != summary.last_doc_id {
            out.clear();
            return false;
        }
        true
    }

    /// Full decode — scoring and positions sections zipped by ordinal into
    /// the classic `Vec<Posting>`. This is the phrase-query / compat path;
    /// scoring never calls it.
    fn decode_full(&self, term: &str) -> Option<(Vec<Posting>, usize)> {
        let mut postings: Vec<Posting> = Vec::with_capacity(self.doc_count as usize);
        let mut block_buf: Vec<ScoringPosting> = Vec::with_capacity(SCORING_BLOCK_LEN);
        let mut positions_buf = self.span_bytes().get(self.positions_base as usize..)?;
        let v7 = self.version == PACKED_POSITIONS_INVERTED_VERSION;
        let allow_position_markers = v7 && is_field_norms_key(term);
        let mut packed = v7;
        if allow_position_markers {
            if let Some(rest) = positions_buf.strip_prefix(&[EXPLICIT_POSITION_COUNTS_MARKER]) {
                positions_buf = rest;
                packed = false;
            }
        }
        let positionless =
            packed && allow_position_markers && positions_buf == [NO_POSITIONS_MARKER];
        if positionless {
            positions_buf = &[];
        }
        let mut deltas = [0u32; bitpack::BP_BLOCK];
        let mut position_capacity = 0usize;
        for block in 0..self.blocks.len() {
            if !self.read_block(block, &mut block_buf) {
                return None;
            }
            let mut deltas_left = if packed && !positionless {
                block_buf.iter().map(|p| u64::from(p.term_frequency)).sum()
            } else {
                0
            };
            let mut group = [].iter();
            for sp in &block_buf {
                if packed {
                    let mut positions = Vec::new();
                    if !positionless {
                        let mut prev_pos = 0u32;
                        for _ in 0..sp.term_frequency {
                            if group.len() == 0 {
                                let n = deltas_left.min(bitpack::BP_BLOCK as u64) as usize;
                                bitpack::decode_position_group(&mut positions_buf, n, &mut deltas)?;
                                deltas_left -= n as u64;
                                group = deltas[..n].iter();
                            }
                            prev_pos = prev_pos.wrapping_add(*group.next()?);
                            positions.push(prev_pos);
                        }
                    }
                    position_capacity += positions.capacity();
                    postings.push(Posting {
                        doc_id: sp.doc_id,
                        term_frequency: sp.term_frequency,
                        positions,
                    });
                    continue;
                }
                let npos = take_var_u32(&mut positions_buf)? as usize;
                // Untrusted count: every position takes at least one byte,
                // so a valid `npos` can never exceed the remaining buffer.
                // Without this bound a single corrupt varint (up to
                // u32::MAX) turns into a multi-gigabyte `with_capacity`
                // request that aborts the process instead of failing the
                // decode closed.
                if npos > positions_buf.len() {
                    return None;
                }
                let mut positions = Vec::with_capacity(npos);
                let mut prev_pos = 0u32;
                for _ in 0..npos {
                    let pos = prev_pos.wrapping_add(take_var_u32(&mut positions_buf)?);
                    prev_pos = pos;
                    positions.push(pos);
                }
                position_capacity += positions.capacity();
                postings.push(Posting {
                    doc_id: sp.doc_id,
                    term_frequency: sp.term_frequency,
                    positions,
                });
            }
        }
        if v7 && !positions_buf.is_empty() {
            return None;
        }
        let approx_bytes = postings.len() * std::mem::size_of::<Posting>()
            + position_capacity * std::mem::size_of::<u32>();
        Some((postings, approx_bytes))
    }

    /// Resident-byte estimate for the cache: the shared span plus the
    /// parsed skip table.
    fn approx_bytes(&self) -> usize {
        self.span_bytes().len() + self.blocks.len() * std::mem::size_of::<ScoringBlockSummary>()
    }
}

/// Number of postings in `block` for a term with `doc_count` postings.
fn block_posting_count(doc_count: usize, block: usize) -> usize {
    let start = block * SCORING_BLOCK_LEN;
    doc_count.saturating_sub(start).min(SCORING_BLOCK_LEN)
}

impl SplitInvertedIndex {
    pub(crate) fn detect(data: &[u8]) -> bool {
        if data.len() < INVERTED_HEADER_LEN || data[0..4] != INVERTED_MAGIC.to_le_bytes() {
            return false;
        }
        let version = u32::from_le_bytes(data[4..8].try_into().unwrap());
        // Same canonical predicate as the hydration gate — see
        // `is_split_inverted_version` for why these must never diverge.
        is_split_inverted_version(version)
    }

    pub(crate) fn from_prefix(
        prefix: InvertedPrefixIndex,
        segment_dir: PathBuf,
        account: Option<Arc<dyn PostingsMemoryAccount + Send + Sync>>,
    ) -> Result<Self, KoshaError> {
        let encoding = prefix.encoding().ok_or_else(|| {
            KoshaError::CorruptSegment(format!(
                "inverted.prefix: unsupported postings encoding version {}",
                prefix.postings_encoding_version()
            ))
        })?;
        let term_count = prefix.term_count();
        let toc = inverted_prefix::BlockedToc::new(prefix, segment_dir.clone(), account.clone());
        Ok(Self {
            toc: SplitToc::Blocked(Box::new(toc)),
            segment_dir,
            term_count,
            encoding,
            cache: PostingsCache::new(
                postings_cache_max_bytes(),
                account.clone(),
                &TEXT_POSTINGS_COUNTERS,
            ),
            scoring_cache: PostingsCache::new(
                postings_cache_max_bytes(),
                account,
                &TEXT_POSTINGS_COUNTERS,
            ),
            blob_read_failure: std::sync::atomic::AtomicBool::new(false),
            posting_spans: false,
        })
    }

    pub(crate) fn from_bytes(
        data: Vec<u8>,
        segment_dir: PathBuf,
        account: Option<Arc<dyn PostingsMemoryAccount + Send + Sync>>,
    ) -> Result<Self, KoshaError> {
        let corrupt = |msg: &str| KoshaError::CorruptSegment(format!("split inverted.idx: {msg}"));
        if !Self::detect(&data) {
            return Err(corrupt("missing split v3 header"));
        }
        let toc_version = u32::from_le_bytes(data[4..8].try_into().unwrap());
        if toc_version == BLOCKED_SPLIT_INVERTED_VERSION {
            let prefix = inverted_prefix::read_prefix_from_blocked_inverted(
                &segment_dir.join("inverted.idx"),
            )?;
            return Self::from_prefix(prefix, segment_dir, account);
        }
        let version = if toc_version == TIERED_SPLIT_INVERTED_VERSION {
            SKIP_SPLIT_INVERTED_VERSION
        } else {
            toc_version
        };
        let encoding = match version {
            FIXED_SPLIT_INVERTED_VERSION => SplitPostingsEncoding::Fixed32,
            SPLIT_INVERTED_VERSION => SplitPostingsEncoding::VarintDelta,
            SKIP_SPLIT_INVERTED_VERSION
            | BITPACKED_SKIP_SPLIT_INVERTED_VERSION
            | PACKED_POSITIONS_INVERTED_VERSION => SplitPostingsEncoding::SkipSplit(version),
            _ => return Err(corrupt(&format!("unsupported version {version}"))),
        };
        let term_count = u32::from_le_bytes(data[8..12].try_into().unwrap()) as usize;
        // 256 (fixed layout) or a sized power of two below it; every entry's
        // blob id is checked against it below.
        let shard_count = u32::from_le_bytes(data[12..16].try_into().unwrap()) as usize;
        if !valid_posting_blob_shards(shard_count) {
            return Err(corrupt(&format!("unsupported shard count {shard_count}")));
        }
        let table_end = INVERTED_HEADER_LEN
            .checked_add(
                term_count
                    .checked_mul(SPLIT_INVERTED_TABLE_ENTRY_LEN)
                    .ok_or_else(|| corrupt("term table length overflows"))?,
            )
            .ok_or_else(|| corrupt("term table length overflows"))?;
        if table_end > data.len() {
            return Err(corrupt("term table extends past end of file"));
        }
        let mut expected_off = table_end;
        let mut contiguous = true;
        let raw_entry_in = |buf: &[u8], i: usize| -> (usize, usize, usize, usize, usize) {
            let base = INVERTED_HEADER_LEN + i * SPLIT_INVERTED_TABLE_ENTRY_LEN;
            let e = &buf[base..base + SPLIT_INVERTED_TABLE_ENTRY_LEN];
            (
                u64::from_le_bytes(e[0..8].try_into().unwrap()) as usize,
                u32::from_le_bytes(e[8..12].try_into().unwrap()) as usize,
                u32::from_le_bytes(e[12..16].try_into().unwrap()) as usize,
                u64::from_le_bytes(e[16..24].try_into().unwrap()) as usize,
                u32::from_le_bytes(e[24..28].try_into().unwrap()) as usize,
            )
        };
        for i in 0..term_count {
            let (term_off, term_len, blob_id, _, _) = raw_entry_in(&data, i);
            if blob_id >= shard_count {
                return Err(corrupt(&format!("table entry {i} has invalid blob id")));
            }
            let Some(term_end) = term_off.checked_add(term_len).filter(|&e| e <= data.len()) else {
                return Err(corrupt(&format!("table entry {i} term out of bounds")));
            };
            if contiguous {
                // Every term in a writer-emitted TOC is contiguous starting at
                // `table_end`. Checking that each non-empty term starts on a
                // non-continuation byte lets one SIMD `from_utf8` over the
                // whole pool validate every term instead of millions of tiny
                // slice calls.
                if term_off == expected_off && (term_len == 0 || (data[term_off] & 0xC0) != 0x80) {
                    expected_off = term_end;
                } else {
                    contiguous = false;
                }
            }
        }
        if !contiguous || std::str::from_utf8(&data[table_end..expected_off]).is_err() {
            for i in 0..term_count {
                let (term_off, term_len, _, _, _) = raw_entry_in(&data, i);
                if std::str::from_utf8(&data[term_off..term_off + term_len]).is_err() {
                    return Err(corrupt(&format!("table entry {i} term is not UTF-8")));
                }
            }
        }
        let tier_terms = if toc_version == TIERED_SPLIT_INVERTED_VERSION {
            let mut terms = Vec::with_capacity(term_count);
            let mut offset = (0..term_count)
                .map(|i| {
                    let (start, len, ..) = raw_entry_in(&data, i);
                    start + len
                })
                .max()
                .unwrap_or(table_end);
            let mut tail_end = 0u64;
            for i in 0..term_count {
                let slot = INVERTED_HEADER_LEN + i * SPLIT_INVERTED_TABLE_ENTRY_LEN + 28;
                if u32::from_le_bytes(data[slot..slot + 4].try_into().unwrap()) as usize != offset {
                    return Err(corrupt("invalid tier metadata offset"));
                }
                let metadata = data
                    .get(offset..)
                    .ok_or_else(|| corrupt("invalid tier metadata"))?;
                let mut cursor = Checked::new(metadata, "tier metadata");
                let df = cursor.u32()?;
                let start = cursor.array().map(u64::from_le_bytes)?;
                let len = cursor.u32()?;
                let count = cursor.u32()? as usize;
                let record_len = count
                    .checked_mul(8)
                    .and_then(|n| n.checked_add(TIER_TERM_HEADER_LEN))
                    .filter(|&n| n <= metadata.len())
                    .ok_or_else(|| corrupt("truncated tier metadata"))?;
                if start != tail_end || df == 0 || (len == 0) != (count == 0) {
                    return Err(corrupt("invalid tier span"));
                }
                tail_end = start
                    .checked_add(u64::from(len))
                    .ok_or_else(|| corrupt("tier span overflow"))?;
                let mut frontier = Vec::with_capacity(count);
                for _ in 0..count {
                    let dl = cursor.u32()?;
                    let tf = cursor.u32()?;
                    if tf == 0 || frontier.last().is_some_and(|&(d, t)| d >= dl || t >= tf) {
                        return Err(corrupt("invalid tier frontier"));
                    }
                    frontier.push((dl, tf));
                }
                terms.push(TierTerm {
                    df,
                    tail_start: start,
                    tail_end,
                    frontier,
                });
                offset += record_len;
            }
            if offset != data.len() {
                return Err(corrupt("trailing tier metadata"));
            }
            Some(terms)
        } else {
            None
        };
        Ok(Self {
            toc: SplitToc::Monolithic { data, tier_terms },
            segment_dir,
            term_count,
            encoding,
            cache: PostingsCache::new(
                postings_cache_max_bytes(),
                account.clone(),
                &TEXT_POSTINGS_COUNTERS,
            ),
            scoring_cache: PostingsCache::new(
                postings_cache_max_bytes(),
                account,
                &TEXT_POSTINGS_COUNTERS,
            ),
            blob_read_failure: std::sync::atomic::AtomicBool::new(false),
            posting_spans: false,
        })
    }

    pub(crate) fn is_blocked(&self) -> bool {
        matches!(self.toc, SplitToc::Blocked(_))
    }

    pub(crate) fn is_tiered(&self) -> bool {
        match &self.toc {
            SplitToc::Monolithic { tier_terms, .. } => tier_terms.is_some(),
            SplitToc::Blocked(toc) => toc.is_tiered(),
        }
    }

    pub(crate) fn monolithic_data(&self) -> &[u8] {
        match &self.toc {
            SplitToc::Monolithic { data, .. } => data,
            SplitToc::Blocked(_) => unreachable!("called monolithic_data on blocked TOC"),
        }
    }

    pub(crate) fn monolithic_tier_terms(&self) -> Option<&[TierTerm]> {
        match &self.toc {
            SplitToc::Monolithic { tier_terms, .. } => tier_terms.as_deref(),
            SplitToc::Blocked(_) => None,
        }
    }

    pub(crate) fn monolithic_raw_entry(&self, i: usize) -> (usize, usize, usize, usize, usize) {
        let data = self.monolithic_data();
        let base = INVERTED_HEADER_LEN + i * SPLIT_INVERTED_TABLE_ENTRY_LEN;
        let e = &data[base..base + SPLIT_INVERTED_TABLE_ENTRY_LEN];
        (
            u64::from_le_bytes(e[0..8].try_into().unwrap()) as usize,
            u32::from_le_bytes(e[8..12].try_into().unwrap()) as usize,
            u32::from_le_bytes(e[12..16].try_into().unwrap()) as usize,
            u64::from_le_bytes(e[16..24].try_into().unwrap()) as usize,
            u32::from_le_bytes(e[24..28].try_into().unwrap()) as usize,
        )
    }

    pub(crate) fn monolithic_term_at(&self, i: usize) -> &str {
        let data = self.monolithic_data();
        let (off, len, _, _, _) = self.monolithic_raw_entry(i);
        std::str::from_utf8(&data[off..off + len]).unwrap_or_default()
    }

    fn monolithic_find(&self, term: &str) -> Option<usize> {
        let mut lo = 0usize;
        let mut hi = self.term_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.monolithic_term_at(mid).cmp(term) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }

    fn lookup_term(&self, term: &str) -> inverted_prefix::BlockLookup {
        match &self.toc {
            SplitToc::Monolithic { tier_terms, .. } => match self.monolithic_find(term) {
                Some(i) => {
                    let (_, _, blob_id, postings_off, postings_len) = self.monolithic_raw_entry(i);
                    inverted_prefix::BlockLookup::Found(inverted_prefix::ResolvedTermEntry {
                        term_idx: i,
                        blob_id,
                        postings_off,
                        postings_len,
                        tier: tier_terms.as_ref().map(|ts| ts[i].clone()),
                    })
                }
                None => inverted_prefix::BlockLookup::Absent,
            },
            SplitToc::Blocked(toc) => toc.lookup(term),
        }
    }

    fn contains_term(&self, term: &str) -> bool {
        match self.lookup_term(term) {
            inverted_prefix::BlockLookup::Found(_) => true,
            inverted_prefix::BlockLookup::Absent => false,
            inverted_prefix::BlockLookup::Unavailable => {
                self.note_blob_read_failure();
                false
            }
        }
    }

    pub(crate) fn shard_count(&self) -> usize {
        match &self.toc {
            SplitToc::Monolithic { data, .. } => {
                let shards = u32::from_le_bytes(data[12..16].try_into().unwrap()) as usize;
                if valid_posting_blob_shards(shards) {
                    shards
                } else {
                    POSTING_BLOB_SHARDS
                }
            }
            SplitToc::Blocked(toc) => toc.shard_count(),
        }
    }

    fn dict_block_spans(&self, terms: &[String]) -> Option<Vec<DictBlockSpan>> {
        match &self.toc {
            SplitToc::Monolithic { .. } => None,
            SplitToc::Blocked(toc) => Some(toc.dict_block_spans(terms)),
        }
    }

    fn term_spans(&self, terms: &[String]) -> Result<Vec<TermSpan>, KoshaError> {
        match &self.toc {
            SplitToc::Monolithic { .. } => {
                let mut seen = std::collections::HashSet::new();
                Ok(terms
                    .iter()
                    .filter(|t| seen.insert(t.as_str()))
                    .filter_map(|term| {
                        let i = self.monolithic_find(term)?;
                        let (_, _, blob_id, off, len) = self.monolithic_raw_entry(i);
                        Some(TermSpan {
                            term: term.clone(),
                            file: posting_blob_file_for_id(blob_id),
                            start: off as u64,
                            len: len as u64,
                        })
                    })
                    .collect())
            }
            SplitToc::Blocked(toc) => toc.term_spans(terms),
        }
    }

    /// Stream `(doc_id, tf)` pairs for one term on a non-tiered skip-split
    /// segment without allocating `Vec<Posting>`, decoding positions, or
    /// polluting `PostingsCache`. Returns `false` when the segment is tiered
    /// or predates v5 so the caller falls back to full decode.
    fn for_each_scoring_posting(&self, term: &str, mut f: impl FnMut(u32, u32)) -> bool {
        if self.is_tiered() {
            return false;
        }
        let Some(version) = self.encoding.skip_split() else {
            return false;
        };
        let entry = match self.lookup_term(term) {
            inverted_prefix::BlockLookup::Found(e) => e,
            inverted_prefix::BlockLookup::Absent => return true,
            inverted_prefix::BlockLookup::Unavailable => {
                self.note_blob_read_failure();
                return true;
            }
        };
        let blocked = if let Some(hit) = self.scoring_cache.get(entry.term_idx) {
            hit
        } else {
            let Some(blob) = self.open_posting_blob(entry.blob_id) else {
                self.note_blob_read_failure();
                return true;
            };
            let Some(bytes) =
                self.term_bytes(&blob, entry.blob_id, entry.postings_off, entry.postings_len)
            else {
                self.note_blob_read_failure();
                return true;
            };
            let Some(parsed) = BlockedTermPostings::parse(Arc::new(bytes.into_owned()), version)
            else {
                self.note_blob_read_failure();
                return true;
            };
            Arc::new(parsed)
        };
        let mut block = Vec::with_capacity(SCORING_BLOCK_LEN);
        for b in 0..blocked.block_count() {
            if !blocked.read_block(b, &mut block) {
                self.note_blob_read_failure();
                return true;
            }
            for sp in &block {
                f(sp.doc_id, sp.term_frequency);
            }
        }
        true
    }

    fn all_terms(&self) -> Vec<&str> {
        match &self.toc {
            SplitToc::Monolithic { .. } => (0..self.term_count)
                .map(|i| self.monolithic_term_at(i))
                .collect(),
            SplitToc::Blocked(toc) => match toc.full_term_arena() {
                Some(arena) => arena.all_terms(),
                None => {
                    if self.term_count > 0 {
                        self.note_blob_read_failure();
                    }
                    Vec::new()
                }
            },
        }
    }

    fn postings(&self, term: &str) -> Option<Arc<Vec<Posting>>> {
        let entry = match self.lookup_term(term) {
            inverted_prefix::BlockLookup::Found(e) => e,
            inverted_prefix::BlockLookup::Absent => return None,
            inverted_prefix::BlockLookup::Unavailable => {
                self.note_blob_read_failure();
                return None;
            }
        };
        let postings = self.postings_for_entry(term, &entry);
        if postings.is_none() {
            self.note_blob_read_failure();
        }
        postings
    }

    fn postings_for_entry(
        &self,
        term: &str,
        entry: &inverted_prefix::ResolvedTermEntry,
    ) -> Option<Arc<Vec<Posting>>> {
        if let Some(hit) = self.cache.get(entry.term_idx) {
            return Some(hit);
        }
        let admit = self.cache.admit_on_miss(entry.term_idx);
        let (postings, approx_bytes) = self.decode_postings_entry(term, entry)?;
        let arc = Arc::new(postings);
        if admit {
            self.cache
                .insert(entry.term_idx, Arc::clone(&arc), approx_bytes);
        }
        Some(arc)
    }

    fn postings_for_terms<'a>(
        &'a self,
        terms: &'a [String],
        may_exist: impl Fn(&str) -> bool,
    ) -> Vec<(&'a str, Arc<Vec<Posting>>)> {
        if self.is_tiered() {
            return terms
                .iter()
                .filter(|term| may_exist(term))
                .filter_map(|term| self.postings(term).map(|p| (term.as_str(), p)))
                .collect();
        }
        // The output is emitted strictly in the requested `terms` order.
        // That order is load-bearing: both the general scoring path and the
        // WAND join sum per-term float scores in whatever order this returns,
        // and callers document identical page order across paths — when cache
        // hits came first and blob-miss groups followed in HashMap iteration
        // order, two runs of the same query could sum in different orders and
        // swap docs tied at a page boundary.
        type Slot<'a> = Option<(&'a str, Arc<Vec<Posting>>)>;
        let mut slots: Vec<Slot<'a>> = Vec::new();
        slots.resize_with(terms.len(), || None);
        let mut by_blob: HashMap<usize, PendingBlobReads<'a>> = HashMap::new();

        for (slot, term) in terms.iter().enumerate() {
            if !may_exist(term) {
                continue;
            }
            let entry = match self.lookup_term(term) {
                inverted_prefix::BlockLookup::Found(e) => e,
                inverted_prefix::BlockLookup::Absent => continue,
                inverted_prefix::BlockLookup::Unavailable => {
                    self.note_blob_read_failure();
                    continue;
                }
            };
            if let Some(hit) = self.cache.get(entry.term_idx) {
                slots[slot] = Some((term.as_str(), hit));
                continue;
            }
            let admit = self.cache.admit_on_miss(entry.term_idx);
            by_blob.entry(entry.blob_id).or_default().push((
                entry.term_idx,
                slot,
                term.as_str(),
                entry.postings_off,
                entry.postings_len,
                admit,
            ));
        }

        for (blob_id, spans) in by_blob {
            let Some(blob) = self.open_posting_blob(blob_id) else {
                // Every term queued on this shard was TOC-present; the
                // shard itself is unreadable (evicted/corrupt).
                self.note_blob_read_failure();
                continue;
            };
            for (i, slot, term, p_off, p_len, admit) in spans {
                let Some(bytes) = self.term_bytes(&blob, blob_id, p_off, p_len) else {
                    self.note_blob_read_failure();
                    continue;
                };
                let Some((postings, approx_bytes)) = self.decode_term(term, &bytes) else {
                    self.note_blob_read_failure();
                    continue;
                };
                let arc = Arc::new(postings);
                if admit {
                    self.cache.insert(i, Arc::clone(&arc), approx_bytes);
                }
                slots[slot] = Some((term, arc));
            }
        }

        slots.into_iter().flatten().collect()
    }

    fn decode_postings_entry(
        &self,
        term: &str,
        entry: &inverted_prefix::ResolvedTermEntry,
    ) -> Option<(Vec<Posting>, usize)> {
        let (mut head, mut bytes) =
            self.decode_head_span(term, entry.blob_id, entry.postings_off, entry.postings_len)?;
        if let Some(tier) = &entry.tier {
            if tier.tail_start != tier.tail_end {
                let tail = span_cache::read_local_range(
                    &self.segment_dir,
                    TIER_TAIL_FILE,
                    tier.tail_end,
                    tier.tail_start,
                    tier.tail_end - tier.tail_start,
                )?;
                let (tail, tail_bytes) = self.decode_term(term, &tail)?;
                head.extend(tail);
                bytes += tail_bytes;
                head.sort_unstable_by_key(|p| p.doc_id);
                if head.windows(2).any(|w| w[0].doc_id == w[1].doc_id) {
                    return None;
                }
            }
            if head.len() != tier.df as usize {
                return None;
            }
        }
        Some((head, bytes))
    }

    fn decode_head_span(
        &self,
        term: &str,
        blob_id: usize,
        p_off: usize,
        p_len: usize,
    ) -> Option<(Vec<Posting>, usize)> {
        let blob = self.open_posting_blob(blob_id)?;
        let bytes = self.term_bytes(&blob, blob_id, p_off, p_len)?;
        self.decode_term(term, &bytes)
    }

    fn decode_head(&self, i: usize) -> Option<(Vec<Posting>, usize)> {
        let (_, _, blob_id, p_off, p_len) = self.monolithic_raw_entry(i);
        self.decode_head_span(self.monolithic_term_at(i), blob_id, p_off, p_len)
    }

    /// Full decode of one term's span, in this index's encoding.
    fn decode_term(&self, term: &str, bytes: &[u8]) -> Option<(Vec<Posting>, usize)> {
        match self.encoding {
            SplitPostingsEncoding::Fixed32 => decode_postings_bytes(bytes),
            SplitPostingsEncoding::VarintDelta => decode_postings_varint_delta_bytes(bytes),
            SplitPostingsEncoding::SkipSplit(version) => {
                BlockedTermPostings::parse(bytes, version).and_then(|b| b.decode_full(term))
            }
        }
    }

    fn note_blob_read_failure(&self) {
        self.blob_read_failure
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Drain the "a TOC-present term's blob shard failed to read" flag —
    /// see the field doc. Cleared on read so one surfaced error doesn't
    /// echo forever.
    fn take_blob_read_failure(&self) -> bool {
        self.blob_read_failure
            .swap(false, std::sync::atomic::Ordering::Relaxed)
    }

    fn has_blob_read_failure(&self) -> bool {
        self.blob_read_failure
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Scoring-side batch fetch for the v5 skip-split encoding: per term, a
    /// shared [`BlockedTermPostings`] (skip table + raw bytes) instead of a
    /// fully decoded `Vec<Posting>` — positions are never touched, blocks
    /// decode on demand. Returns `None` when this segment predates v5 so
    /// the caller can fall back to the full decode path.
    fn scoring_postings_for_terms<'a>(
        &'a self,
        terms: &'a [String],
        may_exist: impl Fn(&str) -> bool,
    ) -> Option<Vec<(&'a str, Arc<BlockedTermPostings>)>> {
        let version = self.encoding.skip_split()?;
        // Slot-assembled in requested-term order — same load-bearing
        // reason as `postings_for_terms`: the WAND leapfrog join sums
        // per-term float scores in whatever order this returns, and a
        // cache-hits-first / HashMap-iteration-order result would let two
        // runs of the same query sum in different orders and swap docs
        // tied at a page boundary.
        type Slot<'a> = Option<(&'a str, Arc<BlockedTermPostings>)>;
        let mut slots: Vec<Slot<'a>> = Vec::new();
        slots.resize_with(terms.len(), || None);
        let mut by_blob: HashMap<usize, PendingBlobReads<'a>> = HashMap::new();

        for (slot, term) in terms.iter().enumerate() {
            if !may_exist(term) {
                continue;
            }
            let entry = match self.lookup_term(term) {
                inverted_prefix::BlockLookup::Found(e) => e,
                inverted_prefix::BlockLookup::Absent => continue,
                inverted_prefix::BlockLookup::Unavailable => {
                    self.note_blob_read_failure();
                    continue;
                }
            };
            if let Some(hit) = self.scoring_cache.get(entry.term_idx) {
                slots[slot] = Some((term.as_str(), hit));
                continue;
            }
            let admit = self.scoring_cache.admit_on_miss(entry.term_idx);
            by_blob.entry(entry.blob_id).or_default().push((
                entry.term_idx,
                slot,
                term.as_str(),
                entry.postings_off,
                entry.postings_len,
                admit,
            ));
        }

        for (blob_id, spans) in by_blob {
            let Some(blob) = self.open_posting_blob(blob_id) else {
                // Every term queued on this shard was TOC-present; the
                // shard itself is unreadable (evicted/corrupt).
                self.note_blob_read_failure();
                continue;
            };
            for (i, slot, term, p_off, p_len, admit) in spans {
                let Some(bytes) = self.term_bytes(&blob, blob_id, p_off, p_len) else {
                    self.note_blob_read_failure();
                    continue;
                };
                let Some(parsed) =
                    BlockedTermPostings::parse(Arc::new(bytes.into_owned()), version)
                else {
                    self.note_blob_read_failure();
                    continue;
                };
                let arc = Arc::new(parsed);
                if admit {
                    let bytes = arc.approx_bytes();
                    self.scoring_cache.insert(i, Arc::clone(&arc), bytes);
                }
                slots[slot] = Some((term, arc));
            }
        }

        Some(slots.into_iter().flatten().collect())
    }

    fn read_posting_blob(&self, blob_id: usize) -> Option<Vec<u8>> {
        // Spans in the TOC refer to the uncompressed shard layout.
        let raw = fs::read(self.segment_dir.join(posting_blob_file_for_id(blob_id))).ok()?;
        read_inverted_payload(raw).ok()
    }

    /// The whole local shard file, when there is one. A raw shard
    /// (`posting_spans`) is opened, not read: its stored bytes are the
    /// logical layout, so each term is a positioned read of its own span and
    /// a query never copies a whole shard to read a few terms, however big
    /// a sized shard is. A possibly compressed shard is read and decoded
    /// whole, as before.
    fn whole_posting_blob(&self, blob_id: usize) -> Option<BlobSource> {
        if self.posting_spans {
            let mut file =
                fs::File::open(self.segment_dir.join(posting_blob_file_for_id(blob_id))).ok()?;
            // Readers have always unwrapped a KIZC-wrapped shard whatever
            // the footer says; such a file still goes the whole-read way.
            let mut magic = [0u8; 4];
            let wrapped = file.read_exact(&mut magic).is_ok()
                && magic == COMPRESSED_INVERTED_MAGIC.to_le_bytes();
            if !wrapped {
                let len = file.metadata().ok()?.len();
                return Some(BlobSource::File { file, len });
            }
        }
        self.read_posting_blob(blob_id).map(BlobSource::Whole)
    }

    /// The shard as a [`BlobSource`]: the whole local file when there is
    /// one (it always wins), otherwise — raw-shard segments only — the
    /// spans cached for it. `None` when neither exists.
    fn open_posting_blob(&self, blob_id: usize) -> Option<BlobSource> {
        if let Some(blob) = self.whole_posting_blob(blob_id) {
            return Some(blob);
        }
        if !self.posting_spans {
            return None;
        }
        let spans =
            span_cache::SpanIndex::load(&self.segment_dir, &posting_blob_file_for_id(blob_id));
        if spans.is_empty() {
            // A promotion may have landed the whole shard and dropped the
            // spans between the two looks.
            return self.whole_posting_blob(blob_id);
        }
        Some(BlobSource::Spans(spans))
    }

    /// One term's bytes from `blob`. On a span miss, looks for the whole
    /// shard once more: a background promotion lands the whole file before
    /// it drops the spans, so a span that vanished meanwhile is there.
    fn term_bytes<'b>(
        &self,
        blob: &'b BlobSource,
        blob_id: usize,
        off: usize,
        len: usize,
    ) -> Option<std::borrow::Cow<'b, [u8]>> {
        if let Some(bytes) = blob.term_bytes(off, len) {
            return Some(bytes);
        }
        if !matches!(blob, BlobSource::Spans(_)) {
            return None;
        }
        self.whole_posting_blob(blob_id)?
            .term_bytes(off, len)
            .map(|bytes| std::borrow::Cow::Owned(bytes.into_owned()))
    }
}

/// How `SegmentReader` accesses the inverted index. `Lazy` is the steady
/// state for any segment written by the current `SegmentWriter` (v2 layout,
/// see [`LazyInvertedIndex`]); `Eager` is the fallback for legacy v1
/// segments already on disk/S3 — identical behavior and cost to what every
/// segment paid before this change. Mirrors [`DocStoreAccess`].
enum InvertedAccess {
    Lazy(LazyInvertedIndex),
    Split(SplitInvertedIndex),
    Eager(HashMap<String, Vec<Posting>>),
}

impl InvertedAccess {
    fn postings(&self, term: &str) -> Option<PostingsRef<'_>> {
        match self {
            Self::Eager(map) => map.get(term).map(|v| PostingsRef::Borrowed(v.as_slice())),
            Self::Lazy(lazy) => lazy.postings(term).map(PostingsRef::Shared),
            Self::Split(split) => split.postings(term).map(PostingsRef::Shared),
        }
    }

    fn postings_for_terms<'a>(
        &'a self,
        terms: &'a [String],
        may_exist: impl Fn(&str) -> bool,
    ) -> Vec<(&'a str, PostingsRef<'a>)> {
        match self {
            Self::Eager(map) => terms
                .iter()
                .filter(|term| may_exist(term))
                .filter_map(|term| {
                    map.get(term)
                        .map(|v| (term.as_str(), PostingsRef::Borrowed(v.as_slice())))
                })
                .collect(),
            Self::Lazy(lazy) => terms
                .iter()
                .filter(|term| may_exist(term))
                .filter_map(|term| {
                    lazy.postings(term)
                        .map(|p| (term.as_str(), PostingsRef::Shared(p)))
                })
                .collect(),
            Self::Split(split) => split
                .postings_for_terms(terms, may_exist)
                .into_iter()
                .map(|(term, p)| (term, PostingsRef::Shared(p)))
                .collect(),
        }
    }

    fn contains_term(&self, term: &str) -> bool {
        match self {
            Self::Eager(map) => map.contains_key(term),
            Self::Lazy(lazy) => lazy.contains_term(term),
            Self::Split(split) => split.contains_term(term),
        }
    }

    fn all_terms(&self) -> Vec<&str> {
        match self {
            Self::Eager(map) => {
                let mut terms: Vec<&String> = map.keys().collect();
                terms.sort();
                terms.into_iter().map(|s| s.as_str()).collect()
            }
            // The v2 table is written in sorted order — no sort needed.
            Self::Lazy(lazy) => lazy.all_terms(),
            Self::Split(split) => split.all_terms(),
        }
    }
}

/// A segment's term table, read in place in sorted (bytewise) order: the
/// dictionary a fuzzy query (#201) walks. Combined-index terms and
/// per-field keys alike; per-field keys sort first.
pub struct TermDictionary<'a>(TermDictionaryInner<'a>);

enum TermDictionaryInner<'a> {
    Lazy(&'a LazyInvertedIndex),
    Split(&'a SplitInvertedIndex),
    Blocked(&'a inverted_prefix::FullTermArena),
    /// Legacy eager segments: their map is unordered, so sort a view once.
    Sorted(Vec<&'a str>),
}

impl TermDictionary<'_> {
    /// Encoded posting-span byte length of term `i` (zero-I/O frequency proxy
    /// for ranking capped prefix expansions, #945).
    pub fn postings_len(&self, i: usize) -> u32 {
        match &self.0 {
            TermDictionaryInner::Lazy(lazy) => lazy.raw_entry(i).3 as u32,
            TermDictionaryInner::Split(split) => split.monolithic_raw_entry(i).4 as u32,
            TermDictionaryInner::Blocked(arena) => arena.postings_len(i),
            TermDictionaryInner::Sorted(_) => 0,
        }
    }
}

impl kosha_core::fuzzy::SortedTerms for TermDictionary<'_> {
    fn term_count(&self) -> usize {
        match &self.0 {
            TermDictionaryInner::Lazy(lazy) => lazy.term_count,
            TermDictionaryInner::Split(split) => split.term_count,
            TermDictionaryInner::Blocked(arena) => arena.len(),
            TermDictionaryInner::Sorted(terms) => terms.len(),
        }
    }

    fn term(&self, i: usize) -> &str {
        match &self.0 {
            TermDictionaryInner::Lazy(lazy) => lazy.term_at(i),
            TermDictionaryInner::Split(split) => split.monolithic_term_at(i),
            TermDictionaryInner::Blocked(arena) => arena.term(i),
            TermDictionaryInner::Sorted(terms) => terms[i],
        }
    }
}

// ─── Segment reader ─────────────────────────────────────────────────────────

/// A document's location within `doc_store.bin`, plus the small scalar
/// fields (`doc_id`, `field_length`) that scoring needs constantly. Read
/// from the `doc_store.offsets` sidecar — proportional to document *count*,
/// never document *content* size.
///
/// Doc ids live in [`DocIndex::ids_pool`], one contiguous allocation for
/// the whole segment, not a heap `String` per document: a 1M-doc namespace
/// used to pay ~1M small allocations (plus per-`String` header overhead)
/// just to open its offsets sidecars — measured as a first-class share of
/// cold `open_total_ms` on staging.
struct DocIndexEntry {
    id_off: u32,
    id_len: u32,
    field_length: u32,
    offset: u64,
    length: u32,
}

/// Arena-backed per-document index parsed from `doc_store.offsets`.
struct DocIndex {
    /// Every document's id, concatenated. Entries slice into this by
    /// `(id_off, id_len)` — see [`DocIndex::id`].
    ids_pool: String,
    entries: Vec<DocIndexEntry>,
}

impl DocIndex {
    /// The length `doc_store.bin` has when complete: the last record's end.
    fn complete_len(&self) -> u64 {
        self.entries
            .last()
            .map(|e| e.offset + e.length as u64)
            .unwrap_or(0)
    }

    fn id(&self, doc_seq: usize) -> Option<&str> {
        let e = self.entries.get(doc_seq)?;
        self.ids_pool
            .get(e.id_off as usize..(e.id_off + e.id_len) as usize)
    }
}

/// How `SegmentReader` accesses document content. `Lazy` is the steady
/// state for any segment written by the current `SegmentWriter`: only the
/// small per-doc index is resident, and full field content is read from
/// disk on demand (`doc_record_full`) only for documents actually
/// materialized into a response. `Eager` is the fallback for segments
/// written before `doc_store.offsets` existed (see `Footer::format_version`)
/// — identical behavior/cost to what every segment paid before this change.
enum DocStoreAccess {
    Lazy {
        doc_store_path: PathBuf,
        index: DocIndex,
        /// `Some` for a compressed doc store (research #388): stored
        /// records are decoded through it before parsing.
        decoder: Option<Arc<DocStoreDecoder>>,
    },
    Eager(Vec<DocRecord>),
}

/// Zero-I/O metadata for one document — the `doc_id`/`field_length` that
/// BM25 scoring and default/`_id` sorting need, without ever touching the
/// document's full field content on disk.
pub struct DocMetaRef<'a> {
    /// Borrowed from the segment's contiguous id pool (Lazy) or the eager
    /// doc record (legacy) — `&str` rather than `&DocumentId` so the Lazy
    /// path never materializes a `DocumentId` per document.
    pub doc_id: &'a str,
    pub doc_seq: u32,
    pub field_length: u32,
}

/// `filters.bin` held raw, parsed on first use. Filter columns are only
/// touched by queries that actually filter, aggregate, or sort by field
/// values — a broad lexical query never does — yet the eager parse at open
/// was a first-class share of cold open time (staging: 50MB filters.bin
/// per segment on the worst namespace ≈ 529ms/segment opens). The raw
/// buffer's size is what `approx_segment_bytes` already budgets (on-disk
/// size of filters.bin), so the memory ledger's accounting is unchanged;
/// the parsed form is an additional cost paid only by segments whose
/// filters are actually exercised.
///
/// `state` is only ever written *after* a read has confirmed the file is
/// actually present — see `get()`. A `OnceLock` cannot express that: its
/// init closure runs at most once, so a `get()` that raced a not-yet-local
/// `filters.bin` would freeze an empty parse in permanently, even after a
/// later hydration landed the real file (see `get()`'s doc comment for the
/// incident this caused in production: a cached reader silently matched
/// zero documents forever, on a file later confirmed byte-correct on disk).
///
/// Columnar segments (#244, `Footer::filter_columns` is `Some`) follow the
/// same rule per file: `filters.toc` and each `filters-NNN.col` is cached
/// only once a read found it present. A query node hydrates only the
/// columns its queries touch, so columns are decoded and cached one at a
/// time as they land; the row-shaped [`FilterStore`] is built per call
/// and never kept (see [`Self::store_for`]).
///
/// A filter file the footer says exists but that is not on local disk
/// (never hydrated, or evicted from the disk cache) is an error, never "no
/// values": read as empty, a `matterId` filter matched nothing in the
/// segment, and the searcher's per-segment filter-set cache then kept that
/// empty answer after the file came back. The error is not cached either,
/// so the next call reads the disk again.
struct LazyFilters {
    segment_dir: PathBuf,
    doc_count: u32,
    /// `Footer::filter_columns.is_some()`: the format comes from the
    /// footer, never from which files are on disk.
    columnar: bool,
    state: Mutex<FilterState>,
}

#[derive(Default)]
struct FilterState {
    /// Legacy: parsed `filters.bin`, once seen present.
    legacy: Option<Arc<FilterStore>>,
    /// Columnar: parsed `filters.toc`, once seen present.
    toc: Option<Arc<filter_columns::FiltersToc>>,
    /// Columnar: how many times [`LazyFilters::store_for`] built a row
    /// store. No query path should (OS5); see
    /// [`SegmentReader::columnar_row_store_builds`].
    columnar_row_store_builds: u64,
    /// `filter_column` cache, by column id (columnar) or `(name, kind)`
    /// position in the legacy store.
    columns: HashMap<(String, kosha_core::FilterColumnKind), Arc<filter_columns::FilterColumn>>,
}

impl LazyFilters {
    /// Read + parse `filters.bin` on first use — from disk *at use time*,
    /// not from bytes captured at open. This matters under filters-skipping
    /// hydration: a broad query can open (and cache) a segment while
    /// `filters.bin` isn't local yet; a later filtered query hydrates the
    /// file and then hits the *cached* reader — snapshotting raw bytes at
    /// open would have frozen that reader's filters as empty forever,
    /// silently matching nothing. Reading at use time sees the
    /// now-hydrated file. (It also means broad queries keep zero filter
    /// bytes resident.)
    ///
    /// Only a read that finds the file *present* is cached. A read that
    /// finds it missing/empty is an error for that one call and leaves the
    /// cache unset, so the *next* call re-reads from disk — self-healing
    /// once hydration actually lands. The writer always emits filters.bin
    /// (even with zero fields, the header is present), so an empty raw
    /// read is unambiguously "file isn't local," never "this segment has
    /// no filterable fields" — a genuinely field-less segment's file is
    /// non-empty (just a zero-entry header) and caches normally on first
    /// read.
    fn legacy(&self, state: &mut FilterState) -> Result<Arc<FilterStore>, KoshaError> {
        if let Some(store) = state.legacy.as_ref() {
            return Ok(Arc::clone(store));
        }
        let raw = SegmentReader::read_filters_raw(&self.segment_dir);
        if raw.is_empty() {
            // Not cached: `state.legacy` stays `None`, so the next call
            // re-reads once hydration lands the file.
            return Err(self.not_local(kosha_core::FILTERS_BIN_FILE));
        }
        let store = Arc::new(SegmentReader::parse_filters(&raw)?);
        state.legacy = Some(Arc::clone(&store));
        Ok(store)
    }

    /// The error for a filter file the footer lists but that is not on
    /// local disk. See the type's doc comment.
    fn not_local(&self, file: &str) -> KoshaError {
        KoshaError::NotFound(format!(
            "{}/{file}: filter file not local (not hydrated, or evicted from the disk cache); \
             the filter cannot be evaluated",
            self.segment_dir.display()
        ))
    }

    /// `filters.toc`; an error while it is not local (not cached).
    fn toc(&self, state: &mut FilterState) -> Result<Arc<filter_columns::FiltersToc>, KoshaError> {
        if let Some(toc) = state.toc.as_ref() {
            return Ok(Arc::clone(toc));
        }
        let path = self.segment_dir.join(kosha_core::FILTERS_TOC_FILE);
        let Some(bytes) = filter_columns::read_present(&path)? else {
            return Err(self.not_local(kosha_core::FILTERS_TOC_FILE));
        };
        let toc = filter_columns::FiltersToc::decode(&bytes).map_err(|e| {
            KoshaError::CorruptSegment(format!("{}: {e}", self.segment_dir.display()))
        })?;
        if toc.doc_count != self.doc_count {
            return Err(KoshaError::CorruptSegment(format!(
                "{}: filters.toc is for {} documents, footer says {}",
                self.segment_dir.display(),
                toc.doc_count,
                self.doc_count
            )));
        }
        let toc = Arc::new(toc);
        state.toc = Some(Arc::clone(&toc));
        Ok(toc)
    }

    /// Read and decode one column file (or byte slice inside `filters.pack`).
    /// Not local, or present but damaged, is an error: it fails the query
    /// rather than quietly matching nothing.
    fn read_column(
        &self,
        meta: &kosha_core::FilterColumnMeta,
    ) -> Result<filter_columns::FilterColumn, KoshaError> {
        let file = meta.file_name();
        let what = format!("{}/{file} ({:?})", self.segment_dir.display(), meta.name);
        let bytes = if let Some(offset) = meta.pack_offset {
            let Some(bytes) = filter_columns::read_present_range(
                &self.segment_dir.join(&file),
                offset,
                meta.bytes,
                &what,
            )?
            else {
                return Err(self.not_local(&file));
            };
            bytes
        } else {
            let Some(bytes) = filter_columns::read_present(&self.segment_dir.join(&file))? else {
                return Err(self.not_local(&file));
            };
            bytes
        };
        filter_columns::decode_column(&bytes, meta.kind, self.doc_count, &what)
    }

    /// The compatibility [`FilterStore`] holding every column named in
    /// `fields` (all columns for `None`); an error when one of them is not
    /// local. Legacy segments ignore `fields`: `filters.bin` holds every
    /// column, parsed once and shared.
    ///
    /// A columnar segment builds the store per call and keeps nothing: row
    /// form holds a `(u32, String)` per entry, ~35-50 B against about a
    /// byte on disk, and the segment cache's ledger does not charge it
    /// (OS5). A column already decoded for filter evaluation
    /// ([`Self::column`]) is reused; any other is decoded for this call
    /// only and dropped once appended, so building the store adds nothing
    /// to the reader's cache. No query path reads this on a columnar
    /// segment (`rank_by` reads the candidates' rows of the cached columns,
    /// sorts and aggregations read the columns); admin rewrites and tests do.
    fn store_for(
        &self,
        fields: Option<&std::collections::BTreeSet<String>>,
    ) -> Result<Arc<FilterStore>, KoshaError> {
        let toc = {
            let mut state = self.state.lock().unwrap();
            if !self.columnar {
                return self.legacy(&mut state);
            }
            let toc = self.toc(&mut state)?;
            state.columnar_row_store_builds += 1;
            toc
        };
        let mut store = FilterStore::default();
        let mut pack_handle: Option<(fs::File, u64)> = None;
        for meta in toc
            .columns
            .iter()
            .filter(|c| fields.is_none_or(|f| f.contains(&c.name)))
        {
            self.column_uncached(meta, &mut pack_handle)?
                .append_to(&meta.name, &mut store);
        }
        Ok(Arc::new(store))
    }

    /// `meta`'s column for a one-off read: the decode cache's copy when
    /// filter evaluation already holds it, otherwise decoded now and *not*
    /// cached, so the caller's drop frees it. `pack_handle` keeps one open
    /// `filters.pack` handle across the calls of one pass.
    fn column_uncached(
        &self,
        meta: &kosha_core::FilterColumnMeta,
        pack_handle: &mut Option<(fs::File, u64)>,
    ) -> Result<Arc<filter_columns::FilterColumn>, KoshaError> {
        let cached = self
            .state
            .lock()
            .unwrap()
            .columns
            .get(&(meta.name.clone(), meta.kind))
            .cloned();
        if let Some(column) = cached {
            return Ok(column);
        }
        let Some(offset) = meta.pack_offset else {
            return Ok(Arc::new(self.read_column(meta)?));
        };
        let what = format!(
            "{}/{} ({:?})",
            self.segment_dir.display(),
            kosha_core::FILTERS_PACK_FILE,
            meta.name
        );
        if pack_handle.is_none() {
            let path = self.segment_dir.join(kosha_core::FILTERS_PACK_FILE);
            let file = match fs::File::open(&path) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    return Err(self.not_local(kosha_core::FILTERS_PACK_FILE));
                }
                Err(e) => return Err(e.into()),
            };
            let len = file.metadata()?.len();
            if len == 0 {
                return Err(self.not_local(kosha_core::FILTERS_PACK_FILE));
            }
            *pack_handle = Some((file, len));
        }
        let (file, file_len) = pack_handle.as_mut().unwrap();
        let bytes =
            filter_columns::read_range_from_file(file, *file_len, offset, meta.bytes, &what)?;
        Ok(Arc::new(filter_columns::decode_column(
            &bytes,
            meta.kind,
            self.doc_count,
            &what,
        )?))
    }

    /// Columnar only: every string column's filter bloom, read straight
    /// from the columns one at a time. The bloom is a function of the set
    /// of values ([`kosha_core::build_filter_bloom`]), which is the column's
    /// dictionary terms that some entry uses, so no row is materialised:
    /// the peak is one decoded column plus its distinct terms, where the
    /// row store this replaces held every column's `(u32, String)` per
    /// entry at once (~34 B/entry; ~100 MB for 10 columns x 284K docs).
    /// Numeric columns are not read (they have no bloom). A string column
    /// that is not local is an error, as with the row store: a rebuilt
    /// bloom must not silently drop a field.
    fn string_column_blooms(&self) -> Result<HashMap<String, kosha_core::BloomFilter>, KoshaError> {
        let toc = {
            let mut state = self.state.lock().unwrap();
            self.toc(&mut state)?
        };
        let mut out = HashMap::new();
        let mut pack_handle: Option<(fs::File, u64)> = None;
        for meta in toc
            .columns
            .iter()
            .filter(|c| c.kind == kosha_core::FilterColumnKind::String)
        {
            let column = self.column_uncached(meta, &mut pack_handle)?;
            let filter_columns::FilterColumn::String(c) = &*column else {
                continue;
            };
            // Only terms some entry uses: the row store held exactly those.
            let mut used = vec![false; c.term_count()];
            for &ord in c.ords() {
                used[ord as usize] = true;
            }
            let terms = used
                .iter()
                .enumerate()
                .filter(|(_, &u)| u)
                .map(|(ord, _)| c.term(ord as u32));
            if let Some(bloom) = kosha_core::build_filter_bloom(terms) {
                out.insert(meta.name.clone(), bloom);
            }
        }
        Ok(out)
    }

    /// One column, decoded and cached. `Ok(None)` when the segment has no
    /// such column; an error (not cached) when its file is not local.
    fn column(
        &self,
        name: &str,
        kind: kosha_core::FilterColumnKind,
    ) -> Result<Option<Arc<filter_columns::FilterColumn>>, KoshaError> {
        use filter_columns::{FilterColumn, NumericColumn, StringColumn};
        let key = (name.to_string(), kind);
        let mut state = self.state.lock().unwrap();
        if let Some(column) = state.columns.get(&key) {
            return Ok(Some(Arc::clone(column)));
        }
        let column = if self.columnar {
            let toc = self.toc(&mut state)?;
            let Some(meta) = toc.find(name, kind) else {
                return Ok(None);
            };
            self.read_column(meta)?
        } else {
            let store = self.legacy(&mut state)?;
            let column = match kind {
                kosha_core::FilterColumnKind::String => store
                    .string_fields
                    .get(name)
                    .map(|e| StringColumn::from_entries(e).map(FilterColumn::String))
                    .transpose()?,
                kosha_core::FilterColumnKind::Integer => store
                    .integer_fields
                    .get(name)
                    .map(|e| FilterColumn::Integer(NumericColumn::from_entries(e))),
                kosha_core::FilterColumnKind::Float => store
                    .float_fields
                    .get(name)
                    .map(|e| FilterColumn::Float(NumericColumn::from_entries(e))),
            };
            match column {
                Some(column) => column,
                None => return Ok(None),
            }
        };
        let column = Arc::new(column);
        state.columns.insert(key, Arc::clone(&column));
        Ok(Some(column))
    }
}

/// A vector posting's decoded live entries, shared between the per-segment
/// cache and in-flight queries (a cache hit is a pointer clone).
type SharedVectorPosting = Arc<VectorPosting>;

/// Resident state for a v2 (posting-based) vector column: centroids are
/// always in memory (small — a segment's posting count tops out in the
/// hundreds), posting entries are loaded on demand from the column's
/// `vector[.<slot>].idx` by `SegmentReader::scan_posting`. Mutually
/// exclusive with [`VectorFieldIndex::flat`] being populated — see
/// `load_vector_index`'s doc comment for the four-way dispatch.
struct LazyVectorIndex {
    vector_idx_path: PathBuf,
    /// Basename of `vector_idx_path` (`vector.idx` or `vector.<n>.idx`):
    /// the file the span cache and [`VectorSpanFetch`] name (#245).
    idx_file: String,
    /// The column's file slot — part of every posting-cache key, so two
    /// columns' postings never alias in the segment's shared cache.
    slot: u32,
    dim: usize,
    /// Every posting's centroid in one row-major matrix (#436): row `i`,
    /// `dim` floats, is posting `i`'s centroid — see [`Self::centroid`].
    /// One allocation, so the per-query scan over all of them reads memory
    /// sequentially instead of chasing a pointer per centroid.
    centroids: Vec<f32>,
    /// i8 codes of the same centroids, for the first stage of kNN planning
    /// (see [`CentroidCodes`]). Built here, in memory, when the column is
    /// loaded; nothing on disk changes. `None` for a column that is not
    /// unit-norm, with `KOSHA_KNN_PLAN_I8=0`, or when a centroid is not a
    /// sane unit-scale vector: planning then scores the f32 centroids.
    centroid_codes: Option<CentroidCodes>,
    /// A spherical cap holding every centroid, for a floor on the column's
    /// rank scores (see [`CentroidCap`]). Built at load like the codes;
    /// `None` for a column that is not unit-norm or has no sane centroids.
    centroid_cap: Option<CentroidCap>,
    /// `(offset, length)` into `vector.idx`, one per posting.
    ranges: Vec<(u64, u32)>,
    /// Parallel to `ranges` — max cosine distance from each posting's
    /// centroid to any of its live members. `0.0` for every posting when
    /// read from a pre-radius-aware sidecar (version 1 or 2), which
    /// degrades ranking exactly to raw centroid distance — see
    /// `RADIUS_AWARE_VECTOR_INDEX_VERSION`.
    radii: Vec<f32>,
    radius_quantiles: Option<[Vec<f32>; 2]>,
    probe_radius: KnnProbeRadius,
    /// Radius weight of the per-segment quantile probe: the process's
    /// [`knn_probe_radius_alpha`], held here like `probe_radius` so a test
    /// can pin it.
    probe_alpha: f32,
    /// Stored vectors and centroids are unit-L2 (on-disk header version is
    /// [`UNIT_NORM_VECTOR_INDEX_VERSION`]) — scoring uses the dot-only fast
    /// path: normalize the query once, then `1 - dot` *is* cosine distance.
    unit_norm: bool,
    /// The idx header's version — decides how posting entries decode.
    version: u32,
    /// Entries are quantized (i8, [`I8_VECTOR_INDEX_VERSION`], or RaBitQ,
    /// [`RABITQ_VECTOR_INDEX_VERSION`]): scores are approximate, and the
    /// probe rescores its best candidates from `doc_vectors.bin` (see
    /// [`SegmentReader::with_vector_rescore_factor`]).
    quantized: bool,
    /// Entries are RaBitQ codes ([`RABITQ_VECTOR_INDEX_VERSION`]).
    rabitq: bool,
    /// The column's field name, from the footer (`None` for a legacy
    /// segment's unnamed index) — what `doc_vectors.bin` is keyed by.
    field: Option<String>,
    /// Distance metric this column was clustered and encoded under (#815).
    metric: DistanceMetric,
}

impl LazyVectorIndex {
    fn from_parsed(
        idx_path: &Path,
        slot: u32,
        dim: u32,
        version: u32,
        parsed: Vec<VectorPostingIndex>,
        field: Option<String>,
    ) -> Self {
        Self::from_parsed_with_metric(
            idx_path,
            slot,
            dim,
            version,
            parsed,
            field,
            DistanceMetric::Cosine,
        )
    }

    fn from_parsed_with_metric(
        idx_path: &Path,
        slot: u32,
        dim: u32,
        version: u32,
        parsed: Vec<VectorPostingIndex>,
        field: Option<String>,
        metric: DistanceMetric,
    ) -> Self {
        let dim = dim as usize;
        let mut centroids = Vec::with_capacity(parsed.len() * dim);
        let mut ranges = Vec::with_capacity(parsed.len());
        let mut radii = Vec::with_capacity(parsed.len());
        let mut radius_quantiles = has_radius_quantiles(version).then(|| {
            [
                Vec::with_capacity(parsed.len()),
                Vec::with_capacity(parsed.len()),
            ]
        });
        for p in parsed {
            // `parse_vector_offsets` reads exactly `dim` floats per
            // posting; anything else would shift every later row.
            assert_eq!(p.centroid.len(), dim, "centroid of the wrong dimension");
            centroids.extend_from_slice(&p.centroid);
            ranges.push((p.offset, p.length));
            radii.push(p.radius);
            if let (Some([p50s, p90s]), Some([p50, p90])) =
                (&mut radius_quantiles, p.radius_quantiles)
            {
                p50s.push(p50);
                p90s.push(p90);
            }
        }
        let unit_norm =
            metric == DistanceMetric::Cosine && is_unit_norm_vector_index_version(version);
        let centroid_codes = (unit_norm && knn_plan_i8_from_env())
            .then(|| CentroidCodes::build(&centroids, dim))
            .flatten();
        let centroid_cap = unit_norm
            .then(|| CentroidCap::build(&centroids, dim, &radii))
            .flatten();
        LazyVectorIndex {
            vector_idx_path: idx_path.to_path_buf(),
            idx_file: idx_path.file_name().map_or_else(
                || VECTOR_IDX_FILE.to_string(),
                |n| n.to_string_lossy().into_owned(),
            ),
            slot,
            dim,
            centroids,
            centroid_codes,
            centroid_cap,
            ranges,
            radii,
            radius_quantiles,
            probe_radius: KnnProbeRadius::from_env(),
            probe_alpha: knn_probe_radius_alpha(),
            unit_norm,
            version,
            quantized: is_quantized_vector_index_version(version),
            rabitq: is_rabitq_vector_index_version(version),
            field,
            metric,
        }
    }

    fn probe_radii(&self) -> &[f32] {
        self.selected_radius_quantiles().unwrap_or(&self.radii)
    }

    fn selected_radius_quantiles(&self) -> Option<&[f32]> {
        match (self.probe_radius, &self.radius_quantiles) {
            (KnnProbeRadius::P50, Some([p50, _])) => Some(p50),
            (KnnProbeRadius::P90, Some([_, p90])) => Some(p90),
            _ => None,
        }
    }

    /// Posting `i`'s centroid: row `i` of [`Self::centroids`].
    fn centroid(&self, i: usize) -> &[f32] {
        &self.centroids[i * self.dim..(i + 1) * self.dim]
    }

    /// Every centroid, in posting order.
    fn centroid_rows(&self) -> impl Iterator<Item = &[f32]> {
        (0..self.ranges.len()).map(|i| self.centroid(i))
    }
}

/// Bytes per centroid that [`CentroidCodes`] keeps resident beyond its
/// `dim` code bytes: the row's scale and its two error coefficients.
const CENTROID_CODE_ROW_OVERHEAD: usize = 3 * std::mem::size_of::<f32>();

/// Largest dimension [`CentroidCodes`] is built for. The rounding-error
/// term of its bound assumes `dim * 2^-24` is far below 1.
const CENTROID_CODES_MAX_DIM: usize = 1 << 16;

/// i8 codes of a unit-norm column's centroids: a quarter of the f32
/// matrix, so the per-query scan over every centroid of every segment
/// (`knn_plan`, which is memory-bandwidth-bound at 1024 dimensions) reads a
/// quarter of the bytes. The codes only decide which centroids are worth
/// an exact f32 score; nothing ranked, cut off or probed ever comes from
/// them (see `SegmentReader::centroid_score_bounds`).
///
/// Quantization is [`kosha_vector_spfresh::quantize_i8`], one scale per
/// centroid. A query is quantized too, to i16
/// ([`kosha_vector_spfresh::quantize_i16`]), and the estimate of
/// `<q, c>` is `s_q * s * <q_k, k>` with the sum taken in integers
/// ([`kosha_vector_spfresh::dot_i16_i8`]).
///
/// # Error coefficients
///
/// For row `c` with codes `k` and scale `s`, let `c^ = s * k` and
/// `r = c - c^`, the residual actually left by quantization (measured
/// here, in f64, not assumed to be `s / 2` per coordinate). Likewise
/// `q^ = s_q * q_k` and `r_q = q - q^` for the query. In real arithmetic
///
/// ```text
/// <q, c> - <q^, c^> = <q, r> + <r_q, c^>
/// |<q, r>|    <= min(||q||_2 * ||r||_2,  ||q||_1 * ||r||_inf)
/// |<r_q, c^>| <= ||r_q||_2 * ||c^||_2
/// ```
///
/// (Cauchy-Schwarz and Hoelder). The `||q||_1` form is the
/// `scale / 2 * ||q||_1` bound the i8 posting path uses
/// (`KOSHA_KNN_I8_BOUND=strict`); the `||q||_2` form is about a third
/// tighter for a dense query and is what usually decides. The query term
/// is small (a 1024-dimension query keeps 14 bits a coordinate) and is
/// added per query from [`Self::max_code_norm`].
///
/// The exact side is an f32 dot product and carries a rounding error: for
/// a sum of `n` products in any order at most `gamma_n * sum |x_i * y_i|`
/// with `gamma_n = n u / (1 - n u)`, `u = 2^-24` (Higham, Accuracy and
/// Stability of Numerical Algorithms, section 3.1), and
/// `sum |q_i * c_i| <= ||q||_2 * ||c||_2`. `fp` below is
/// `(n + 8) * 2u * (||c||_2 + ||c^||_2)`, more than twice that. The
/// integer sum is exact; turning it into an f32 estimate costs three
/// roundings, which the query term also covers.
///
/// `err_l2 = ||r||_2 + fp` and `err_linf = ||r||_inf + fp` (`fp` may ride
/// on the L1 term because `||q||_2 <= ||q||_1`), each rounded up, so for
/// the computed f32 values
///
/// ```text
/// |dot(q, c) - estimate| <= min(err_l2 * ||q||_2, err_linf * ||q||_1) + query term
/// ```
#[derive(Debug)]
struct CentroidCodes {
    /// Row-major, `dim` codes per centroid, parallel to
    /// [`LazyVectorIndex::centroids`].
    codes: Vec<i8>,
    /// One scale per centroid.
    scales: Vec<f32>,
    err_l2: Vec<f32>,
    err_linf: Vec<f32>,
    /// The largest `||s * k||_2` of any row, rounded up: what a query's
    /// own quantization error is multiplied by.
    max_code_norm: f32,
}

impl CentroidCodes {
    /// `None` when the codes could not carry a guaranteed bound: an empty
    /// or absurdly wide column, or a centroid that is not finite or not
    /// roughly unit length (the writer renormalizes them, so this means a
    /// damaged or foreign sidecar; the exact path makes no such
    /// assumption).
    fn build(centroids: &[f32], dim: usize) -> Option<Self> {
        if dim == 0 || dim > CENTROID_CODES_MAX_DIM || centroids.is_empty() {
            return None;
        }
        let rows = centroids.len() / dim;
        let mut out = CentroidCodes {
            codes: Vec::with_capacity(rows * dim),
            scales: Vec::with_capacity(rows),
            err_l2: Vec::with_capacity(rows),
            err_linf: Vec::with_capacity(rows),
            max_code_norm: 0.0,
        };
        let mut row_codes: Vec<i8> = Vec::with_capacity(dim);
        // Rounds a non-negative f64 up to an f32 with room to spare for
        // the f32 arithmetic the coefficient is later used in.
        let up = |x: f64| (x * (1.0 + 1e-5)) as f32;
        for row in centroids.chunks_exact(dim) {
            if row.iter().any(|x| !x.is_finite()) {
                return None;
            }
            let scale = kosha_vector_spfresh::quantize_i8(row, &mut row_codes);
            let (mut norm2, mut approx2, mut res2, mut res_inf) = (0f64, 0f64, 0f64, 0f64);
            for (&x, &k) in row.iter().zip(&row_codes) {
                let x = f64::from(x);
                let approx = f64::from(scale) * f64::from(k);
                let r = x - approx;
                norm2 += x * x;
                approx2 += approx * approx;
                res2 += r * r;
                res_inf = res_inf.max(r.abs());
            }
            if !scale.is_finite() || norm2.sqrt() > 2.0 {
                return None;
            }
            let fp = (dim + 8) as f64 * f64::from(f32::EPSILON) * (norm2.sqrt() + approx2.sqrt());
            out.codes.extend_from_slice(&row_codes);
            out.scales.push(scale);
            out.err_l2.push(up(res2.sqrt() + fp));
            out.err_linf.push(up(res_inf + fp));
            out.max_code_norm = out.max_code_norm.max(up(approx2.sqrt()));
        }
        Some(out)
    }

    /// Posting `i`'s codes.
    fn row(&self, i: usize, dim: usize) -> &[i8] {
        &self.codes[i * dim..(i + 1) * dim]
    }
}

/// The smallest-known spherical cap around a unit-norm column's
/// centroids: a centre direction `m` and an angle `theta` with
/// `angle(m, c) <= theta` for every centroid `c`, plus the largest centroid
/// norm and the largest radius. One per loaded column (`dim` f64s), built
/// from the resident centroids; nothing on disk changes.
///
/// It gives the kNN plan a floor on every posting's rank score from one
/// dot product per segment ([`SegmentReader::knn_centroid_score_floor`]),
/// so a segment whose centroids all lie far from the query can be left out
/// of the plan without scoring them (#253). Segments that each cover the
/// whole space (hash- or time-partitioned) get a floor of `0` and are
/// scored as before; the floor only pays off once segments are spatially
/// clustered.
#[derive(Debug)]
struct CentroidCap {
    /// Unit centre, in f64.
    center: Vec<f64>,
    /// Upper bound on the angle from `center` to any centroid, radians.
    theta: f64,
    /// Upper bound on any centroid's L2 norm.
    max_norm: f64,
    /// Lower bound on any centroid's L2 norm.
    min_norm: f64,
    /// The largest radius of any posting.
    max_radius: f32,
}

impl CentroidCap {
    /// Angular slack for f64 rounding in `acos` (ill-conditioned near 0).
    const ANGLE_PAD: f64 = 1e-6;

    /// `None` when there is nothing to bound or the bound's assumptions do
    /// not hold: no centroids, a centroid or radius that is not finite, a
    /// centroid far from unit length (a damaged or foreign sidecar), or
    /// centroids that cancel out so there is no meaningful centre.
    fn build(centroids: &[f32], dim: usize, radii: &[f32]) -> Option<Self> {
        if dim == 0 || centroids.is_empty() || centroids.len() != dim * radii.len() {
            return None;
        }
        if radii.iter().any(|r| !r.is_finite()) {
            return None;
        }
        let mut center = vec![0f64; dim];
        let mut max_norm = 0f64;
        let mut min_norm = f64::INFINITY;
        for row in centroids.chunks_exact(dim) {
            if row.iter().any(|x| !x.is_finite()) {
                return None;
            }
            let norm = row
                .iter()
                .map(|&x| f64::from(x).powi(2))
                .sum::<f64>()
                .sqrt();
            if !(0.5..=2.0).contains(&norm) {
                return None;
            }
            max_norm = max_norm.max(norm);
            min_norm = min_norm.min(norm);
            for (m, &x) in center.iter_mut().zip(row) {
                *m += f64::from(x) / norm;
            }
        }
        let rows = radii.len() as f64;
        let len = center.iter().map(|x| x * x).sum::<f64>().sqrt();
        if len.is_nan() || len <= 1e-6 * rows {
            return None;
        }
        for m in &mut center {
            *m /= len;
        }
        let mut theta = 0f64;
        for row in centroids.chunks_exact(dim) {
            let norm = row
                .iter()
                .map(|&x| f64::from(x).powi(2))
                .sum::<f64>()
                .sqrt();
            let cos = center
                .iter()
                .zip(row)
                .map(|(m, &x)| m * f64::from(x))
                .sum::<f64>()
                / norm;
            theta = theta.max(cos.clamp(-1.0, 1.0).acos());
        }
        Some(Self {
            center,
            theta: theta + Self::ANGLE_PAD,
            max_norm: max_norm * (1.0 + 1e-9),
            min_norm: min_norm * (1.0 - 1e-9),
            max_radius: radii.iter().copied().fold(f32::NEG_INFINITY, f32::max),
        })
    }

    /// A floor on [`SegmentReader::centroid_score`] for every posting of
    /// the column, given `unit`, the query as [`SegmentReader::unit_query`]
    /// scales it. `None` for a query that is not finite or a radius weight
    /// that is not finite and `>= 0`.
    ///
    /// Why it holds, for posting `i` with f32 centroid `c` and radius `r`:
    ///
    /// 1. Angles between directions are a metric on the sphere, so with
    ///    `phi = angle(unit, m)` and `angle(m, c) <= theta`,
    ///    `angle(unit, c) >= max(0, phi - theta)` and, in real arithmetic,
    ///    `dot(unit, c) <= |unit| * |c| * cos(max(0, phi - theta))`
    ///    (cos is decreasing on `[0, pi]`), and `|c|` is at most
    ///    `max_norm` when that cosine is positive, at least `min_norm`
    ///    when it is negative. `phi` gets `ANGLE_PAD` taken off for its own
    ///    `acos` rounding.
    /// 2. The f32 dot the score is computed from is within
    ///    `gamma_n * |unit| * |c|` of the real one (Higham, section 3.1);
    ///    `(dim + 8) * 2^-23 * |unit| * max_norm` is more than that.
    /// 3. `d = fl(1 - clamp(x))` is non-increasing in `x` (so the bound on
    ///    `x` is clamped the same way) and rounds a value
    ///    in `[0, 2]` by at most `2^-23`.
    /// 4. [`centroid_probe_score`] is `max(fl(d - fl(alpha * r)), 0)`,
    ///    non-decreasing in `d` and, for `alpha >= 0`, non-increasing in
    ///    `r`, so `max_radius` gives the smallest score; the last
    ///    subtraction rounds by at most a half ulp of a value under
    ///    `2 + alpha * max_radius`.
    ///
    /// The result is computed in f64 with that slack (and `PAD` more) and
    /// only then rounded to f32, so the floor is never above any score.
    fn score_floor(&self, unit: &[f32], alpha: f32) -> Option<f32> {
        const PAD: f64 = 4e-6;
        if !(alpha.is_finite() && alpha >= 0.0) || unit.len() != self.center.len() {
            return None;
        }
        if unit.iter().any(|x| !x.is_finite()) {
            return None;
        }
        let norm = unit
            .iter()
            .map(|&x| f64::from(x).powi(2))
            .sum::<f64>()
            .sqrt();
        let dim = unit.len() as f64;
        let rounding = (dim + 8.0) * f64::from(f32::EPSILON) * norm * self.max_norm;
        let real_max = if norm == 0.0 {
            0.0
        } else {
            let cos = self
                .center
                .iter()
                .zip(unit)
                .map(|(m, &x)| m * f64::from(x))
                .sum::<f64>()
                / norm;
            let phi = cos.clamp(-1.0, 1.0).acos() - Self::ANGLE_PAD;
            let gap = (phi - self.theta).max(0.0);
            // `gap` can exceed pi only through the pads' arithmetic; cos is
            // not monotone past pi, so cap it there.
            let cos = gap.min(std::f64::consts::PI).cos();
            let c_norm = if cos >= 0.0 {
                self.max_norm
            } else {
                self.min_norm
            };
            norm * c_norm * cos
        };
        let x = (real_max + rounding).clamp(-1.0, 1.0);
        let distance = 1.0 - x - f64::from(f32::EPSILON);
        let radius_term = f64::from(alpha * self.max_radius);
        let rounding = f64::from(f32::EPSILON) * (2.0 + radius_term.abs());
        let floor = distance - radius_term - rounding - PAD;
        if !floor.is_finite() {
            return None;
        }
        Some(if floor <= 0.0 { 0.0 } else { floor as f32 })
    }
}

/// Resident bytes of the centroid codes a segment open builds for the
/// vector column whose `vector.offsets` sidecar is at `offsets_path` (see
/// [`CentroidCodes`]): zero when the column gets none (not unit-norm,
/// `KOSHA_KNN_PLAN_I8=0`, or no readable sidecar header).
///
/// The codes are derived at load and have no file of their own, so the
/// on-disk sizes the query layer's `approx_segment_bytes` sums do not see
/// them; it adds this. Only the sidecar's 16-byte header is read.
pub fn vector_centroid_code_bytes(offsets_path: &Path) -> u64 {
    if !knn_plan_i8_from_env() {
        return 0;
    }
    unit_norm_offsets_shape(offsets_path).map_or(0, |(dim, postings)| {
        postings.saturating_mul(dim + CENTROID_CODE_ROW_OVERHEAD as u64)
    })
}

/// Resident bytes of the [`CentroidCap`] a segment open builds for the
/// vector column whose `vector.offsets` sidecar is at `offsets_path`: its
/// `f64` centre, or zero when the column is not unit-norm or has no
/// readable sidecar header. Derived at load like the centroid codes, so
/// `approx_segment_bytes` adds it too. A unit-norm column whose centroids
/// give no cap is still charged, the conservative direction.
pub fn vector_centroid_cap_bytes(offsets_path: &Path) -> u64 {
    unit_norm_offsets_shape(offsets_path).map_or(0, |(dim, _)| {
        dim.saturating_mul(std::mem::size_of::<f64>() as u64)
    })
}

/// `(dim, postings)` from the header of a unit-norm column's
/// `vector.offsets` sidecar; `None` for any other column or an unreadable
/// header. Only the 16-byte header is read.
fn unit_norm_offsets_shape(offsets_path: &Path) -> Option<(u64, u64)> {
    let mut header = [0u8; VECTOR_OFFSETS_HEADER_LEN];
    let read = fs::File::open(offsets_path).and_then(|mut f| f.read_exact(&mut header));
    if read.is_err() || header[0..4] != VECTOR_OFFSETS_MAGIC.to_le_bytes() {
        return None;
    }
    let mut cursor = &header[4..];
    let version = read_u32_le(&mut cursor);
    let dim = read_u32_le(&mut cursor) as u64;
    let postings = read_u32_le(&mut cursor) as u64;
    (is_known_vector_index_version(version) && is_unit_norm_vector_index_version(version))
        .then_some((dim, postings))
}

/// `KOSHA_KNN_PLAN_I8` (default on): `0`, `false` or `off` turns off the
/// i8 first stage of kNN planning. Unit-norm columns are then loaded
/// without centroid codes and the plan scores every f32 centroid, as it
/// did before the stage existed. Read once per process.
pub fn knn_plan_i8_from_env() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        !matches!(
            std::env::var("KOSHA_KNN_PLAN_I8")
                .ok()
                .as_deref()
                .map(str::trim),
            Some("0") | Some("false") | Some("off")
        )
    })
}

/// Guaranteed bounds on every posting's kNN rank score, from the i8
/// centroid codes: `lower[i] <= score <= upper[i]`, where `score` is the
/// f32 value [`SegmentReader::knn_centroid_distances`] computes for
/// posting `i`. See [`SegmentReader::knn_centroid_score_bounds`].
#[derive(Debug, Clone, PartialEq)]
pub struct KnnCentroidScoreBounds {
    pub lower: Vec<f32>,
    pub upper: Vec<f32>,
}

/// Centroids held in memory and scored exactly as a loaded unit-norm
/// column's are, with the same i8 codes: for timing and testing the kNN
/// planning pass at sizes no test corpus on disk reaches. Not a way to
/// search anything (it has no postings).
#[doc(hidden)]
pub struct KnnCentroidMatrix(LazyVectorIndex);

impl KnnCentroidMatrix {
    /// `centroids` is row-major, `dim` floats per row, one radius per row.
    pub fn new(dim: usize, centroids: &[f32], radii: &[f32]) -> Self {
        assert!(dim > 0 && centroids.len() == dim * radii.len());
        let parsed = centroids
            .chunks_exact(dim)
            .zip(radii)
            .map(|(centroid, &radius)| VectorPostingIndex {
                centroid: centroid.to_vec(),
                offset: 0,
                length: 0,
                radius,
                radius_quantiles: None,
            })
            .collect();
        Self(LazyVectorIndex::from_parsed(
            Path::new(VECTOR_IDX_FILE),
            0,
            dim as u32,
            RADIUS_AWARE_VECTOR_INDEX_VERSION,
            parsed,
            None,
        ))
    }

    pub fn postings(&self) -> usize {
        self.0.ranges.len()
    }

    /// See [`SegmentReader::knn_centroid_distances_with_alpha`].
    pub fn scores(&self, query: &[f32], alpha: f32) -> Vec<f32> {
        SegmentReader::centroid_scores(&self.0, query, alpha)
    }

    /// See [`SegmentReader::knn_centroid_scores_for`].
    pub fn scores_for(&self, query: &[f32], postings: &[u32], alpha: f32) -> Vec<f32> {
        SegmentReader::centroid_scores_at(&self.0, query, postings, alpha)
    }

    /// See [`SegmentReader::knn_centroid_score_bounds`].
    pub fn score_bounds(&self, query: &[f32], alpha: f32) -> Option<KnnCentroidScoreBounds> {
        SegmentReader::centroid_score_bounds(&self.0, query, alpha)
    }

    /// See [`SegmentReader::knn_centroid_score_floor`].
    pub fn score_floor(&self, query: &[f32], alpha: f32) -> Option<f32> {
        SegmentReader::centroid_score_floor(&self.0, query, alpha)
    }
}

/// One vector column of a segment, loaded (#204). Exactly one of `lazy` or
/// `flat` is populated, or neither when the column's vectors are absent or
/// unreadable (`degraded` tells those two apart).
pub struct VectorFieldIndex {
    lazy: Option<LazyVectorIndex>,
    flat: VectorStore,
    /// `true` when the column has a valid v2 `vector.idx` header but a
    /// corrupt/truncated body. `lazy` is then `None` and `flat` empty —
    /// identical, at the type level, to a column with no vectors at all.
    /// The query layer (`kosha-query`) checks this flag to tell the two
    /// apart: a genuinely vector-less segment contributes zero kNN hits
    /// legitimately, while a degraded one is silently missing real results
    /// and must be counted in `SearchResult::knn_degraded_segments`.
    degraded: bool,
    /// Distance metric this column was indexed under (#815).
    metric: DistanceMetric,
}

impl VectorFieldIndex {
    /// Served by the lazy v2 posting index (rather than [`Self::flat`]).
    pub fn has_lazy_index(&self) -> bool {
        self.lazy.is_some()
    }
    /// Distance metric recorded for this column (#815).
    pub fn distance_metric(&self) -> DistanceMetric {
        self.metric
    }
    /// The lazy index holds quantized codes (i8 or RaBitQ), whose probe
    /// scores are estimates until rescored from `doc_vectors.bin`.
    pub fn is_quantized(&self) -> bool {
        self.lazy.as_ref().is_some_and(|vi| vi.quantized)
    }
    /// Legacy / missing-sidecar vectors, served by exact flat scan. Empty
    /// when [`Self::has_lazy_index`].
    pub fn flat(&self) -> &VectorStore {
        &self.flat
    }
    /// See the field's doc comment.
    pub fn degraded(&self) -> bool {
        self.degraded
    }
    /// The column's dimension, when known from the index itself.
    pub fn dim(&self) -> Option<usize> {
        match &self.lazy {
            Some(vi) => Some(vi.dim),
            None if !self.flat.vectors.is_empty() => Some(self.flat.dimensions),
            None => None,
        }
    }
}

/// One vector column as a reader knows it before loading it (#204).
struct VectorFieldSlot {
    /// From the footer's `vector_fields`; `None` for the one unnamed index
    /// of a legacy segment.
    meta: Option<VectorFieldMeta>,
    idx_path: PathBuf,
    offsets_path: PathBuf,
    /// Loaded on the first kNN that targets this column, so a query on one
    /// column never reads (or needs hydrated) another column's files.
    loaded: Mutex<Option<Arc<VectorFieldIndex>>>,
}

/// How a segment relates to a `knn.field` (#204) — see
/// [`SegmentReader::vector_field_status`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VectorFieldStatus {
    /// The footer lists the field: its own index, of this dimension.
    Indexed { dim: usize },
    /// A segment written before vector columns existed, whose single
    /// unnamed index answers a kNN on any field name it is not known to
    /// be bound away from (migration rule). `dim` is `None` when the index
    /// could not be read.
    Legacy { dim: Option<usize> },
    /// The segment has no vectors for the field.
    Absent,
}

/// [`VectorFieldStatus`] of `field` from `footer` alone, when the footer
/// lists its vector columns; `None` for a legacy footer, whose segment must
/// be opened to tell (see [`SegmentReader::vector_field_status`]).
pub fn footer_vector_field_status(footer: &Footer, field: &str) -> Option<VectorFieldStatus> {
    let fields = footer.vector_fields.as_ref()?;
    Some(
        fields
            .iter()
            .find(|meta| meta.name == field)
            .map_or(VectorFieldStatus::Absent, |meta| {
                VectorFieldStatus::Indexed {
                    dim: meta.dim as usize,
                }
            }),
    )
}

/// `(top-k hits, postings hydrated)` for a budgeted kNN probe — see
/// [`SegmentReader::knn_search_within`]. `None` when the segment has no
/// lazy v2 vector index.
pub type BudgetedKnnResult = Option<Result<(Vec<(u32, f64)>, usize), KoshaError>>;

/// What a restricted, globally budgeted kNN probe does once its budget is
/// spent and it has found fewer than `k` accepted documents (see
/// [`SegmentReader::knn_search_within_filtered`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum KnnRefill {
    /// Keep probing outward until `k` are found or the segment is read in
    /// full, even in a segment the budget chose no posting from. For a
    /// filter: the budget was sized without knowing where the filter's
    /// documents are, so any segment may hold the only ones that pass.
    #[default]
    Always,
    /// Keep probing only in a segment the budget chose at least one posting
    /// from. For a restriction that is deleted documents alone: a segment
    /// outside the global cutoff is skipped exactly as it would be with no
    /// deletes, instead of being probed for `k` hits just because it holds
    /// a tombstone.
    BudgetedSegments,
}

/// How much of a column a kNN probe reads (#381, see
/// [`SegmentReader::knn_candidates_fetching`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum KnnProbeBudget<'a> {
    /// The global budget: postings whose centroid lower bound is within
    /// `max_distance`, at most `max_probes` of them (see
    /// [`SegmentReader::knn_search_within`]).
    Within {
        max_distance: f32,
        max_probes: usize,
        refill: KnnRefill,
    },
    /// [`Self::Within`] with this segment's postings already chosen and
    /// ranked by the query layer (#436): the segment neither scores its
    /// centroids nor sorts them again.
    Planned {
        ranking: &'a KnnSegmentRanking,
        refill: KnnRefill,
    },
    /// The per-segment fallback: the `nprobe` nearest centroids.
    Nprobe(usize),
}

/// One segment's share of a global kNN probe budget (#436): which of its
/// postings are inside the budget, nearest first.
///
/// The query layer already scores every centroid of every segment to pick
/// the global cutoff ([`SegmentReader::knn_centroid_distances`]). Built
/// from those same scores, this hands the segment its probe list, so the
/// probe does not score and sort the segment's centroids a second time.
/// The scores are kept: a restricted probe (a filter, deleted documents)
/// that runs past the budget ranks the rest from them, and only then.
///
/// The postings chosen, and their order, are exactly the ones
/// [`SegmentReader::knn_search_within_filtered_fetching`] picks from the
/// same `max_distance` and `max_probes`: ascending score, equal scores in
/// posting order, the first `max_probes` of those at or under
/// `max_distance`.
/// One vector column's read costs, from its resident `vector.offsets`:
/// see [`SegmentReader::knn_column_cost`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KnnColumnCost {
    /// Postings in the column.
    pub postings: usize,
    /// Live entries over all postings.
    pub entries: u64,
    /// Bytes of one `vector.idx` entry, id included: what a probe reads and
    /// scores per vector (f32, i8 or RaBitQ).
    pub entry_bytes: usize,
    /// Entries are quantized, so a probe also rescores a shortlist from
    /// `doc_vectors.bin`.
    pub quantized: bool,
    /// Entries are 1-bit RaBitQ codes (a subset of `quantized`).
    pub rabitq: bool,
    /// Bytes an exact scan reads per passing document from
    /// `doc_vectors.bin`; `None` without that file, when an exact scan reads
    /// every posting instead.
    pub exact_vector_bytes: Option<usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct KnnSegmentRanking {
    /// One rank score per posting, in posting order. `None` when the plan
    /// scored only the postings that could be inside the budget
    /// ([`Self::from_candidates`]): a restricted probe that runs past the
    /// budget then scores the segment's centroids itself.
    bounds: Option<Vec<f32>>,
    /// How many postings the segment's column has.
    postings: usize,
    /// The postings inside the budget, nearest first.
    budgeted: Vec<u32>,
    max_distance: f32,
    max_probes: usize,
}

impl KnnSegmentRanking {
    /// `bounds` is one segment's [`SegmentReader::knn_centroid_distances`]
    /// for the query; `max_distance` and `max_probes` are the global
    /// cutoff and cap, in the same units.
    pub fn new(bounds: Vec<f32>, max_distance: f32, max_probes: usize) -> Self {
        let budgeted = if bounds.iter().any(|d| d.is_nan()) {
            // A NaN score has no place in an order. Keep whatever the full
            // sort makes of it, as before #436, rather than define a
            // second behaviour for an input no real query produces.
            let ranked = Self::rank_all(&bounds);
            let within = ranked
                .iter()
                .take_while(|(_, d)| *d <= max_distance)
                .count()
                .min(max_probes);
            ranked[..within].iter().map(|&(i, _)| i).collect()
        } else {
            // Without NaN, "ascending score, ties in posting order" is a
            // total order on `(score, posting)`, so the first `max_probes`
            // under the cutoff can be selected without sorting the rest.
            let within: Vec<(f32, u32)> = bounds
                .iter()
                .enumerate()
                .filter(|(_, d)| **d <= max_distance)
                .map(|(i, &d)| (d, i as u32))
                .collect();
            Self::nearest(within, max_probes)
        };
        Self {
            postings: bounds.len(),
            bounds: Some(bounds),
            budgeted,
            max_distance,
            max_probes,
        }
    }

    /// [`Self::new`] for a segment of `postings` postings of which only
    /// `candidates` were scored: `(posting, score)` pairs, each score the
    /// value [`SegmentReader::knn_centroid_distances`] has for that
    /// posting.
    ///
    /// The budgeted postings are the ones [`Self::new`] picks from the
    /// segment's full scores provided `candidates` holds every posting
    /// whose score is at or under `max_distance`: postings over the cutoff
    /// are dropped by both, and among the rest both apply the same total
    /// order. A NaN score (which the score function never produces) is
    /// never at or under a cutoff, so it is dropped here rather than
    /// ordered; the caller plans from full scores if it ever sees one.
    pub fn from_candidates(
        postings: usize,
        candidates: &[(u32, f32)],
        max_distance: f32,
        max_probes: usize,
    ) -> Self {
        let within: Vec<(f32, u32)> = candidates
            .iter()
            .filter(|(_, d)| *d <= max_distance)
            .map(|&(i, d)| (d, i))
            .collect();
        Self {
            bounds: None,
            postings,
            budgeted: Self::nearest(within, max_probes),
            max_distance,
            max_probes,
        }
    }

    /// The first `max_probes` of `within` (`(score, posting)` pairs, no
    /// NaN) in ascending score, equal scores in posting order.
    fn nearest(mut within: Vec<(f32, u32)>, max_probes: usize) -> Vec<u32> {
        let by_rank = |a: &(f32, u32), b: &(f32, u32)| {
            a.0.partial_cmp(&b.0)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(a.1.cmp(&b.1))
        };
        if within.len() > max_probes {
            if max_probes > 0 {
                within.select_nth_unstable_by(max_probes - 1, by_rank);
            }
            within.truncate(max_probes);
        }
        within.sort_unstable_by(by_rank);
        within.into_iter().map(|(_, i)| i).collect()
    }

    /// The postings inside the budget, nearest first.
    pub fn budgeted(&self) -> &[u32] {
        &self.budgeted
    }

    /// The rank score of every posting, in posting order; `None` for a
    /// ranking built from candidates only ([`Self::from_candidates`]).
    pub fn bounds(&self) -> Option<&[f32]> {
        self.bounds.as_deref()
    }

    /// How many postings the ranked column has.
    pub fn postings(&self) -> usize {
        self.postings
    }

    /// The cutoff the ranking was built for.
    pub fn max_distance(&self) -> f32 {
        self.max_distance
    }

    /// The cap the ranking was built for.
    pub fn max_probes(&self) -> usize {
        self.max_probes
    }

    /// Every posting, nearest first: [`Self::budgeted`] is its prefix.
    /// Only a restricted probe that outruns its budget needs this.
    fn rank_all(bounds: &[f32]) -> Vec<(u32, f32)> {
        let mut ranked: Vec<(u32, f32)> = bounds
            .iter()
            .enumerate()
            .map(|(i, &d)| (i as u32, d))
            .collect();
        ranked.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        ranked
    }
}

/// One kNN candidate with its score estimate and error bound (#381): the
/// exact cosine similarity is (with the bound's confidence) within
/// `estimate +- error`. `error == 0` means the estimate is exact.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct KnnCandidate {
    pub doc_seq: u32,
    pub estimate: f64,
    pub error: f64,
}

impl KnnCandidate {
    /// Lowest score the candidate can have.
    pub fn lower(&self) -> f64 {
        self.estimate - self.error
    }

    /// Highest score the candidate can have.
    pub fn upper(&self) -> f64 {
        self.estimate + self.error
    }
}

/// The `k`-th largest lower bound of `candidates`; `None` when there are
/// fewer than `k` (nothing can be ruled out) or `k == 0`.
pub fn kth_lower_bound(candidates: &[KnnCandidate], k: usize) -> Option<f64> {
    if k == 0 || candidates.len() < k {
        return None;
    }
    let mut lower: Vec<f64> = candidates.iter().map(KnnCandidate::lower).collect();
    let (_, kth, _) = lower.select_nth_unstable_by(k - 1, |a, b| {
        b.partial_cmp(a).unwrap_or(std::cmp::Ordering::Equal)
    });
    Some(*kth)
}

/// [`SegmentReader::knn_candidates_fetching`]'s answer.
#[derive(Debug, Clone, Default)]
pub struct KnnCandidates {
    /// Best estimate first.
    pub candidates: Vec<KnnCandidate>,
    /// Postings hydrated and scored.
    pub postings: usize,
    /// The column is f32: every estimate is exact and needs no rescoring.
    pub exact: bool,
}

/// [`SegmentReader::knn_exact_scores_fetching`]'s answer.
#[derive(Debug, Clone, Default)]
pub struct ExactRescore {
    /// `(doc_seq, exact cosine similarity)` for each vector read, in no
    /// particular order.
    pub scores: Vec<(u32, f64)>,
    /// Requested documents whose exact vector could not be read.
    pub unavailable: usize,
    /// Why, when `unavailable > 0`.
    pub reason: Option<String>,
    /// The whole `doc_vectors.bin` was not local: vectors came from the
    /// span cache, after ranged reads where needed.
    pub ranged: bool,
    /// Spans handed to `fetch` (not already in the span cache).
    pub ranged_spans: usize,
}

/// `1 / (1 + d²)` for the squared Euclidean distance `d²` of `a` and `b`
/// (#815): 1 for identical vectors, falling toward 0 with distance.
pub fn euclidean_score(a: &[f32], b: &[f32]) -> f64 {
    let d2: f64 = a
        .iter()
        .zip(b)
        .map(|(x, y)| {
            let d = f64::from(*x) - f64::from(*y);
            d * d
        })
        .sum();
    1.0 / (1.0 + d2)
}

/// What a probe scored. A quantized column: every candidate, before any
/// cut, with `errors[i]` the error bound of `scored[i]`'s score. An f32
/// column (exact scores, nothing to rescore): its best `k` only, best
/// first, with `errors` empty — see [`CandidateSink`].
struct ProbedCandidates {
    scored: Vec<(u32, f64)>,
    errors: Vec<f32>,
    postings: usize,
}

/// kNN probe metrics collected inside one [`with_knn_scan_stats`] scope.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KnnScanStats {
    /// Reading posting bytes from local disk (idx file or span cache).
    pub read_nanos: u64,
    /// Decoding those bytes into ids and vectors (or codes). Zero for an
    /// f32 posting scored in place from the read buffer.
    pub decode_nanos: u64,
    /// Scoring entries against the query, candidate collection included.
    pub score_nanos: u64,
    /// Scoring and ranking the segment's own centroids for a budgeted
    /// probe (#436): zero when the query layer handed the probe its
    /// ranking and the probe never ran past its budget.
    pub rank_nanos: u64,
    /// Postings served from the segment's decoded-posting cache: no read,
    /// no decode.
    pub postings_cached: usize,
    /// Postings read and decoded into an owned posting (admitted to the
    /// cache, or a quantized column's).
    pub postings_decoded: usize,
    /// f32 postings read and scored from the probe's reused buffers
    /// (in place from the read buffer on little-endian targets), without
    /// building a posting.
    pub postings_scanned: usize,
    /// Budgeted postings `KOSHA_KNN_BOUND_STOP_ALPHA` skipped (#384).
    pub bound_skips: usize,
    /// Quantized candidates rescored exactly from `doc_vectors.bin`.
    pub rescored: usize,
    /// Quantized probes whose estimates were returned as final scores:
    /// only with `KOSHA_VECTOR_RESCORE_FACTOR=0`, which disables rescoring.
    pub unrescored: usize,
}

impl KnnScanStats {
    fn add(&mut self, other: &KnnScanStats) {
        self.read_nanos += other.read_nanos;
        self.decode_nanos += other.decode_nanos;
        self.score_nanos += other.score_nanos;
        self.rank_nanos += other.rank_nanos;
        self.postings_cached += other.postings_cached;
        self.postings_decoded += other.postings_decoded;
        self.postings_scanned += other.postings_scanned;
        self.bound_skips += other.bound_skips;
    }
}

thread_local! {
    /// The collector of the innermost [`with_knn_scan_stats`] scope on this
    /// thread; `None` outside one (nothing is timed then).
    static KNN_SCAN_STATS: std::cell::Cell<Option<KnnScanStats>> =
        const { std::cell::Cell::new(None) };
}

/// Runs `f` and returns, with its result, the [`KnnScanStats`] of every
/// vector posting a [`SegmentReader`] scanned on this thread meanwhile.
/// A probe is synchronous on its caller's thread, so wrapping one
/// `knn_*` call measures exactly that call. Scopes nest: an inner scope's
/// postings are not counted by the outer one.
///
/// Costs three clock reads per posting scanned; outside a scope the scan
/// reads no clock at all.
pub fn with_knn_scan_stats<R>(f: impl FnOnce() -> R) -> (R, KnnScanStats) {
    let outer = KNN_SCAN_STATS.replace(Some(KnnScanStats::default()));
    let result = f();
    let stats = KNN_SCAN_STATS.replace(outer).unwrap_or_default();
    (result, stats)
}

/// One probe's reusable state for scanning postings of one column of one
/// segment (#435): the idx file (or span files) opened once, one byte
/// buffer every posting is read into, and one decode scratch. Dropped
/// when the probe returns, so none of it outlives the segment visit.
struct PostingScan<'a> {
    vi: &'a LazyVectorIndex,
    probe: &'a ProbeQuery<'a>,
    accept: Option<KnnAccept<'a>>,
    reader: span_cache::LocalRangeReader,
    /// Decode scratch for an f32 posting that is not kept and cannot be
    /// scored in place (a big-endian target).
    ids: Vec<u32>,
    vectors: Vec<f32>,
    stats: KnnScanStats,
    /// Inside a [`with_knn_scan_stats`] scope: time the phases.
    timed: bool,
}

impl<'a> PostingScan<'a> {
    fn new(
        segment_dir: &Path,
        vi: &'a LazyVectorIndex,
        probe: &'a ProbeQuery<'a>,
        accept: Option<KnnAccept<'a>>,
    ) -> Self {
        let timed = KNN_SCAN_STATS.with(|stats| stats.get().is_some());
        Self::with_timing(segment_dir, vi, probe, accept, timed)
    }

    /// A scan of the same column for another thread (see
    /// [`SegmentReader::scan_budgeted_postings`]): its own reader and
    /// scratch, timed as the probe it belongs to is.
    fn with_timing(
        segment_dir: &Path,
        vi: &'a LazyVectorIndex,
        probe: &'a ProbeQuery<'a>,
        accept: Option<KnnAccept<'a>>,
        timed: bool,
    ) -> Self {
        Self {
            vi,
            probe,
            accept,
            reader: span_cache::LocalRangeReader::new(segment_dir, &vi.idx_file),
            ids: Vec::new(),
            vectors: Vec::new(),
            stats: KnnScanStats::default(),
            timed,
        }
    }

    fn clock(&self) -> Option<std::time::Instant> {
        self.timed.then(std::time::Instant::now)
    }
}

/// Nanoseconds since `since`, which moves to now; `0` when not timing.
fn lap_nanos(since: &mut Option<std::time::Instant>) -> u64 {
    let Some(start) = since else {
        return 0;
    };
    let now = std::time::Instant::now();
    let nanos = now.duration_since(*start).as_nanos() as u64;
    *start = now;
    nanos
}

impl Drop for PostingScan<'_> {
    fn drop(&mut self) {
        if !self.timed {
            return;
        }
        KNN_SCAN_STATS.with(|stats| {
            if let Some(mut total) = stats.get() {
                total.add(&self.stats);
                stats.set(Some(total));
            }
        });
    }
}

/// A running top-`k` entry. Ordered worst-first for a max-heap: a lower
/// score is worse, and of two equal scores the later-seen one is.
struct TopKEntry {
    score: f64,
    seq: u64,
    id: u32,
}

impl PartialEq for TopKEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for TopKEntry {}

impl PartialOrd for TopKEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TopKEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .score
            .partial_cmp(&self.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(self.seq.cmp(&other.seq))
    }
}

/// Collects a probe's candidates as they are scored.
///
/// A quantized column keeps every candidate with its error bound: the
/// rescoring shortlist is chosen from all of them. An f32 column's scores
/// are exact and every caller cuts them to the best `k`, so only a running
/// top-`k` is kept (#435) — a probe of 30 postings no longer builds and
/// sorts a few thousand `(id, score)` pairs to keep ten.
///
/// The running top-`k` is exactly what a stable descending sort of all
/// candidates followed by `truncate(k)` selects, in the same order: of two
/// equal scores the one scored first wins, and a candidate that ties the
/// current `k`-th does not displace it.
struct CandidateSink {
    k: usize,
    top: Option<std::collections::BinaryHeap<TopKEntry>>,
    /// A quantized column's `k` largest `estimate - error`, kept only for
    /// [`Self::kth_lower`] (the #384 bound stop).
    lower: Option<std::collections::BinaryHeap<LowerBound>>,
    scored: Vec<(u32, f64)>,
    errors: Vec<f32>,
    count: usize,
}

/// A candidate's lowest possible score, ordered so that a `BinaryHeap`
/// keeps the smallest on top.
#[derive(Debug, Clone, Copy)]
struct LowerBound(f64);

impl PartialEq for LowerBound {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for LowerBound {}

impl PartialOrd for LowerBound {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for LowerBound {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other.0.total_cmp(&self.0)
    }
}

impl CandidateSink {
    fn new(vi: &LazyVectorIndex, k: usize) -> Self {
        Self::with_running_top_k(k, !vi.quantized)
    }

    fn with_running_top_k(k: usize, running: bool) -> Self {
        Self {
            k,
            // Not `with_capacity(k)`: `k` is caller-supplied.
            top: running.then(std::collections::BinaryHeap::new),
            lower: None,
            scored: Vec::new(),
            errors: Vec::new(),
            count: 0,
        }
    }

    /// A sink of the same kind and `k`, with nothing in it.
    fn empty_like(&self) -> Self {
        Self::with_running_top_k(self.k, self.top.is_some())
    }

    fn push(&mut self, id: u32, similarity: f32, error: f32) {
        let score = similarity as f64;
        let seq = self.count as u64;
        self.count += 1;
        let Some(top) = self.top.as_mut() else {
            self.scored.push((id, score));
            self.errors.push(error);
            if let Some(lower) = self.lower.as_mut() {
                let bound = LowerBound(score - error as f64);
                if lower.len() < self.k {
                    lower.push(bound);
                } else if let Some(mut worst) = lower.peek_mut() {
                    if bound.0 > worst.0 {
                        *worst = bound;
                    }
                }
            }
            return;
        };
        Self::offer(top, self.k, TopKEntry { score, seq, id });
    }

    /// Keeps `entry` if it belongs in the running top `k`. Entries must
    /// arrive in increasing `seq`: a tie with the current `k`-th is then
    /// always the later-seen one, which does not displace it.
    fn offer(top: &mut std::collections::BinaryHeap<TopKEntry>, k: usize, entry: TopKEntry) {
        if top.len() < k {
            top.push(entry);
        } else if let Some(mut worst) = top.peek_mut() {
            if entry.score > worst.score {
                *worst = entry;
            }
        }
    }

    /// Also track what [`Self::kth_lower`] needs on a quantized column (an
    /// f32 column's running top-`k` already holds it).
    fn tracking_kth_lower(mut self) -> Self {
        if self.top.is_none() {
            self.lower = Some(std::collections::BinaryHeap::new());
        }
        self
    }

    /// The `k`-th largest score a candidate is guaranteed to have so far:
    /// the exact `k`-th score of an f32 column, the `k`-th largest
    /// `estimate - error` of a quantized one tracked by
    /// [`Self::tracking_kth_lower`]. `None` until `k` candidates are in,
    /// and for `k == 0`.
    fn kth_lower(&self) -> Option<f64> {
        if self.k == 0 {
            return None;
        }
        match (&self.top, &self.lower) {
            (Some(top), _) if top.len() >= self.k => top.peek().map(|e| e.score),
            (None, Some(lower)) if lower.len() >= self.k => lower.peek().map(|b| b.0),
            _ => None,
        }
    }

    /// Appends `part`, a sink (from [`Self::empty_like`]) of the candidates
    /// scored right after everything in `self`, as if they had been pushed
    /// here one by one.
    ///
    /// A quantized column's candidates are concatenated. For a running
    /// top `k`, `part` kept the best `k` of its own candidates by (score
    /// descending, position ascending); offering those, at their position
    /// offset by `self`'s count and in position order, keeps exactly what
    /// pushing every candidate would have: anything `part` dropped was
    /// beaten by `k` of its own, which also beat it here.
    fn absorb(&mut self, part: CandidateSink) {
        let base = self.count as u64;
        self.count += part.count;
        match (self.top.as_mut(), part.top) {
            (Some(top), Some(part_top)) => {
                let mut kept = part_top.into_vec();
                kept.sort_unstable_by_key(|entry| entry.seq);
                for entry in kept {
                    let seq = base + entry.seq;
                    Self::offer(top, self.k, TopKEntry { seq, ..entry });
                }
            }
            (None, None) => {
                self.scored.extend(part.scored);
                self.errors.extend(part.errors);
            }
            _ => unreachable!("absorb takes a sink from empty_like"),
        }
    }

    /// Candidates scored so far, whether or not they were kept.
    fn len(&self) -> usize {
        self.count
    }

    /// `(scored, errors)` as [`ProbedCandidates`] documents them.
    fn finish(self) -> (Vec<(u32, f64)>, Vec<f32>) {
        match self.top {
            Some(top) => (
                top.into_sorted_vec()
                    .into_iter()
                    .map(|entry| (entry.id, entry.score))
                    .collect(),
                Vec::new(),
            ),
            None => (self.scored, self.errors),
        }
    }
}

/// One stored document plus its sidecar vectors, as yielded by
/// [`SegmentReader::iter_doc_records_raw`]. `record`'s sidecar `Vector`
/// fields keep their empty placeholder value; `vectors` holds each one's
/// value as `(index into record.fields, vector)`.
#[derive(Debug, Clone)]
pub struct RawDocRecord {
    pub record: DocRecord,
    pub vectors: Vec<(usize, Vec<f32>)>,
}

/// Cap on a RaBitQ probe's bound-driven rescoring shortlist, as a multiple
/// of the `k * vector_rescore_factor` list every quantized column rescores.
/// Bounds widen on a posting with loose residuals; this keeps one such
/// segment from reading half its `doc_vectors.bin` for a single query.
const RABITQ_SHORTLIST_CAP: usize = 8;

/// How many of `scored` RaBitQ's error bounds cannot rule out of the top
/// `k`: candidates whose upper bound (`score + error`) reaches the `k`-th
/// largest lower bound (`score - error`). Everything when there are at
/// most `k` candidates.
fn rabitq_bound_shortlist_len(scored: &[(u32, f64)], errors: &[f32], k: usize) -> usize {
    if k == 0 || scored.len() <= k {
        return scored.len();
    }
    let mut lower: Vec<f64> = scored
        .iter()
        .zip(errors)
        .map(|(&(_, s), &e)| s - e as f64)
        .collect();
    let (_, kth, _) = lower.select_nth_unstable_by(k - 1, |a, b| {
        b.partial_cmp(a).unwrap_or(std::cmp::Ordering::Equal)
    });
    let threshold = *kth;
    scored
        .iter()
        .zip(errors)
        .filter(|(&(_, s), &e)| s + e as f64 >= threshold)
        .count()
}

/// The candidates a quantized probe rescores exactly, best estimate first:
/// the top [`exact_shortlist_len`] by estimate, except that on a RaBitQ
/// column candidates with the same estimate and error bound, bit for bit,
/// take one slot between them (at most `k` of them are kept: no more can
/// be hits).
///
/// Why: identical vectors in a posting have one code, so one estimate and
/// one estimate error, and the error bound covers each estimate, not the
/// block. A block over-estimated past its bound used to fill the shortlist
/// and push out the true neighbours below it (`knn-085`, exp-codes-rerank
/// §4); counted once, it takes one slot. Without duplicates this is the
/// old shortlist.
///
/// Returned as the slots, best first: each a group of candidates with one
/// estimate, its representative first. [`SegmentReader::rescore_probed_shortlist`]
/// reads every representative, and the other copies only of groups whose
/// representative lands in the top `k`: at most `slots + k * (k - 1)`
/// exact vectors per segment, whatever the duplication.
fn rescore_shortlist_groups(
    scored: Vec<(u32, f64)>,
    errors: &[f32],
    k: usize,
    factor_len: usize,
    rabitq: bool,
) -> Vec<Vec<(u32, f64)>> {
    let slots = exact_shortlist_len(&scored, errors, k, factor_len, rabitq);
    if !rabitq || errors.len() != scored.len() || slots == 0 || scored.len() <= slots {
        return top_k_by_score_then_id(scored, slots)
            .into_iter()
            .map(|c| vec![c])
            .collect();
    }
    let by_estimate = |a: &(u32, f64, f32), b: &(u32, f64, f32)| {
        b.1.total_cmp(&a.1)
            .then(a.2.total_cmp(&b.2))
            .then(a.0.cmp(&b.0))
    };
    let mut all: Vec<(u32, f64, f32)> = scored
        .iter()
        .zip(errors)
        .map(|(&(id, s), &e)| (id, s, e))
        .collect();
    // The best `pool` estimates, widened while duplicates leave fewer than
    // `slots` distinct ones among them (each pass is one select).
    let mut pool = slots.saturating_mul(2);
    loop {
        let pool_len = pool.min(all.len());
        if pool_len < all.len() {
            all.select_nth_unstable_by(pool_len - 1, by_estimate);
        }
        let mut best = all[..pool_len].to_vec();
        best.sort_unstable_by(by_estimate);
        let mut out: Vec<Vec<(u32, f64)>> = Vec::new();
        let mut last: Option<(u64, u32)> = None;
        let mut complete = pool_len == all.len();
        for &(id, s, e) in &best {
            let key = (s.to_bits(), e.to_bits());
            if last != Some(key) {
                if out.len() == slots {
                    // A new estimate past the last slot: every slot's run
                    // ended inside the pool.
                    complete = true;
                    break;
                }
                out.push(Vec::new());
                last = Some(key);
            }
            let group = out.last_mut().expect("pushed above");
            if group.len() < k {
                group.push((id, s));
            }
        }
        if complete {
            return out;
        }
        pool = pool.saturating_mul(4);
    }
}

/// [`rescore_shortlist_groups`] flattened, for tests of the slot rule.
#[cfg(test)]
fn rescore_shortlist(
    scored: Vec<(u32, f64)>,
    errors: &[f32],
    k: usize,
    factor_len: usize,
    rabitq: bool,
) -> Vec<(u32, f64)> {
    rescore_shortlist_groups(scored, errors, k, factor_len, rabitq)
        .into_iter()
        .flatten()
        .collect()
}

fn exact_shortlist_len(
    scored: &[(u32, f64)],
    errors: &[f32],
    k: usize,
    factor_len: usize,
    rabitq: bool,
) -> usize {
    if rabitq && errors.len() == scored.len() {
        factor_len
            .max(rabitq_bound_shortlist_len(scored, errors, k))
            .min(factor_len.saturating_mul(RABITQ_SHORTLIST_CAP))
    } else {
        factor_len
    }
}

/// The `k` highest-scoring of `scored`, best first. Which of several
/// candidates that tie at the `k`-th score are kept, and the order of equal
/// scores, is whatever the unstable select leaves.
///
/// Given an f32 column's [`CandidateSink`] output (at most `k` candidates,
/// already best first) it changes nothing, so on those paths ties are the
/// sink's: first scored wins. Before #435 those paths passed every score
/// through the select, so among exactly equal scores at the cut they could
/// return other ids — same scores, different duplicates.
fn top_k_by_score(mut scored: Vec<(u32, f64)>, k: usize) -> Vec<(u32, f64)> {
    let by_score_desc =
        |a: &(u32, f64), b: &(u32, f64)| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal);
    if k == 0 {
        return Vec::new();
    }
    if scored.len() > k {
        scored.select_nth_unstable_by(k - 1, by_score_desc);
        scored.truncate(k);
    }
    scored.sort_by(by_score_desc);
    scored
}

/// The `k` highest-scoring of `scored`, best first, equal scores in
/// ascending id: a total order, so which of several candidates tied at the
/// `k`-th score are kept does not depend on `scored`'s order. Used where
/// that order is not deterministic (exact scores collected from a hash
/// map, candidates gathered by parallel scans), and where exact ties are
/// common: a block of identical vectors has one exact score.
fn top_k_by_score_then_id(mut scored: Vec<(u32, f64)>, k: usize) -> Vec<(u32, f64)> {
    let order = |a: &(u32, f64), b: &(u32, f64)| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0));
    if k == 0 {
        return Vec::new();
    }
    if scored.len() > k {
        scored.select_nth_unstable_by(k - 1, order);
        scored.truncate(k);
    }
    scored.sort_unstable_by(order);
    scored
}

/// Where [`SegmentReader::knn_exact_filtered`] read the candidates'
/// vectors from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExactKnnSource {
    /// `doc_vectors.bin` (#243): one read per run of nearby candidates.
    Sidecar,
    /// Every posting of the column's `vector.idx`, because the segment has
    /// no local sidecar holding the field (inline-vector segments, a
    /// legacy index the sidecar does not bind, or a sidecar not hydrated
    /// locally).
    Postings,
}

/// Outcome of an exact, filtered kNN over one segment (#252).
#[derive(Debug, Clone)]
pub struct ExactKnnResult {
    /// The `k` nearest candidates, nearest first, scored by cosine
    /// similarity exactly as the posting probe scores them.
    pub hits: Vec<(u32, f64)>,
    /// Candidate vectors scored.
    pub vectors_scored: usize,
    /// Postings hydrated (zero when served from the sidecar).
    pub postings_hydrated: usize,
    pub source: ExactKnnSource,
}

pub struct TierHead<'a> {
    pub postings: Vec<Posting>,
    pub df: u32,
    pub frontier: &'a [(u32, u32)],
}

/// Lazy one-shot cache that only stores `Ok` initializations: unlike a bare
/// `OnceLock::get_or_init`, a failed open (e.g. a file not yet hydrated from
/// S3) is never frozen permanently, while steady-state warm reads hit a single
/// lock-free `OnceLock::get()` load.
struct LazyLoaded<T> {
    value: OnceLock<T>,
    init_lock: Mutex<()>,
}

impl<T> LazyLoaded<T> {
    fn new(v: T) -> Self {
        let value = OnceLock::new();
        let _ = value.set(v);
        Self {
            value,
            init_lock: Mutex::new(()),
        }
    }

    fn empty() -> Self {
        Self {
            value: OnceLock::new(),
            init_lock: Mutex::new(()),
        }
    }

    fn get(&self) -> Option<&T> {
        self.value.get()
    }

    fn get_or_try_init<E>(&self, f: impl FnOnce() -> Result<T, E>) -> Result<&T, E> {
        if let Some(v) = self.value.get() {
            return Ok(v);
        }
        let _guard = self.init_lock.lock().unwrap();
        if let Some(v) = self.value.get() {
            return Ok(v);
        }
        let v = f()?;
        Ok(self.value.get_or_init(|| v))
    }
}

pub struct SegmentReader {
    segment_dir: PathBuf,
    footer: Arc<Footer>,
    doc_store: LazyLoaded<DocStoreAccess>,
    inverted: LazyLoaded<InvertedAccess>,
    filters: LazyFilters,
    /// The segment's vector columns (#204), empty unless opened with
    /// `load_vectors`. Each is loaded on first use.
    vector_slots: Vec<VectorFieldSlot>,
    /// Decoded vector postings LRU: the process-wide
    /// [`shared_vector_cache`], keyed by `(vector_cache_owner, slot, range
    /// index)` — the vector twin of the text path's per-segment
    /// [`PostingsCache`]. Without it every kNN query re-reads and
    /// re-decodes its `nprobe` candidate postings from `vector.idx`, even
    /// when the segment itself is warm in the `SegmentCache` — hydration
    /// I/O + decode was the dominant warm-path cost. Entries are `Arc`s
    /// (hit = pointer clone) and resident bytes report to
    /// `postings_account`, the same live-bytes account as text postings.
    /// This segment's entries leave the cache when it drops.
    vector_cache: Arc<VectorPostingsCache>,
    /// This reader's part of the vector cache's key, unique per process.
    vector_cache_owner: u64,
    /// Live-bytes account this segment's vector cache entries report to.
    postings_account: Option<SharedAccount>,
    /// Parsed `doc_vectors.bin` header, loaded on first doc-record read of a
    /// segment whose footer sets `doc_vectors` (#243). Only success is
    /// cached: the file may be hydrated after the segment was opened.
    doc_vectors: Mutex<Option<Arc<DocVectors>>>,
    /// Per-field document lengths decoded from the norms lists (#249),
    /// dense by doc_seq, for the fields queries have asked about.
    field_lengths: Mutex<HashMap<String, Arc<Vec<u32>>>>,
    /// i8 columns rescore their best `k * vector_rescore_factor` probe
    /// candidates at full precision (#210); `0` disables. See
    /// [`vector_rescore_factor`].
    vector_rescore_factor: usize,
    /// Late-interaction fields (#205) opened so far, by footer index. Only
    /// success is cached, as for `doc_vectors`.
    multi_vectors: Mutex<HashMap<usize, Arc<multivec::MultiVectorIndex>>>,
    /// Decoded `.ivf` postings of every late-interaction field, keyed by
    /// `(field index, posting)` — the late-interaction twin of
    /// `vector_cache`, budgeted by
    /// `KOSHA_LATE_INTERACTION_POSTINGS_CACHE_MAX_BYTES`.
    multi_vector_cache: multivec::IvfPostingCache,
}

/// Default of [`SegmentReader::with_vector_rescore_factor`]:
/// `KOSHA_VECTOR_RESCORE_FACTOR`, default `4`, `0` disables rescoring.
/// Only i8-quantized vector columns (#210) are rescored — an f32 column's
/// probe scores are already exact.
pub fn vector_rescore_factor() -> usize {
    static FACTOR: OnceLock<usize> = OnceLock::new();
    *FACTOR.get_or_init(|| {
        let factor = match std::env::var("KOSHA_VECTOR_RESCORE_FACTOR")
            .ok()
            .as_deref()
            .map(str::trim)
        {
            None | Some("") => DEFAULT_VECTOR_RESCORE_FACTOR,
            Some(raw) => raw.parse().unwrap_or_else(|_| {
                eprintln!(
                    "WARN: KOSHA_VECTOR_RESCORE_FACTOR={raw} not a non-negative integer — using {DEFAULT_VECTOR_RESCORE_FACTOR}"
                );
                DEFAULT_VECTOR_RESCORE_FACTOR
            }),
        };
        if factor == 0 {
            eprintln!(
                "WARN: KOSHA_VECTOR_RESCORE_FACTOR=0: kNN over i8/RaBitQ columns returns \
                 quantized ESTIMATES as final scores (no exact rescore)"
            );
        }
        factor
    })
}

const DEFAULT_VECTOR_RESCORE_FACTOR: usize = 4;

/// Decoded vector postings of every open segment, under one budget (see
/// [`vector_postings_cache_max_bytes`]).
type VectorPostingsCache = PostingsCache<(u64, usize), SharedVectorPosting>;

/// The process-wide vector postings cache every [`SegmentReader`] uses.
fn shared_vector_cache() -> Arc<VectorPostingsCache> {
    static CACHE: OnceLock<Arc<VectorPostingsCache>> = OnceLock::new();
    Arc::clone(CACHE.get_or_init(|| {
        Arc::new(PostingsCache::new(
            vector_postings_cache_max_bytes(),
            None,
            &VECTOR_POSTINGS_COUNTERS,
        ))
    }))
}

/// A new [`SegmentReader::vector_cache_owner`].
fn next_vector_cache_owner() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

impl SegmentReader {
    /// Vector cache key for `range_idx` of the column at `slot`.
    fn vector_cache_key(&self, slot: u32, range_idx: usize) -> (u64, usize) {
        (
            self.vector_cache_owner,
            ((slot as u64) << 32 | range_idx as u64) as usize,
        )
    }
}

impl Drop for SegmentReader {
    fn drop(&mut self) {
        // The shared cache outlives this reader: take its entries (and
        // their live bytes) out with it. O(entries), so skipped for the
        // (many) readers opened without vectors, which never insert.
        if self.vector_slots.is_empty() {
            return;
        }
        let owner = self.vector_cache_owner;
        self.vector_cache.remove_where(|(o, _)| *o == owner);
    }
}

impl SegmentReader {
    /// Opens a segment with vector search enabled. Kept for callers that
    /// genuinely need the vectors regardless of query shape
    /// (merge/compaction, tests). Query-time lexical search should use
    /// `open_with_options` instead — see its doc comment.
    pub fn open(segment_dir: PathBuf) -> Result<Self, KoshaError> {
        Self::open_with_options(segment_dir, true)
    }

    /// Opens a segment, enabling vector search only when `load_vectors` is
    /// true.
    ///
    /// Vector files are the dominant cost of opening a segment, yet a pure
    /// lexical/BM25 query (no `query.knn`) never touches them. A segment
    /// opened without `load_vectors` reports no vector columns at all; one
    /// opened with it loads each column on the first kNN that targets it.
    pub fn open_with_options(segment_dir: PathBuf, load_vectors: bool) -> Result<Self, KoshaError> {
        Self::open_with_footer_options(segment_dir, load_vectors, None, None)
    }

    /// Opens a segment with an already-known footer. Search can source the
    /// footer from the manifest and avoid hydrating `footer.json` on cold
    /// S3 reads; non-search callers keep using `open_with_options`.
    ///
    /// `postings_account` is an optional live-bytes sink the segment's
    /// decoded-postings cache reports its resident bytes to (Tier 1 O6) —
    /// the query path passes a handle to its `MemoryLedger` so aggregate
    /// decoded-postings memory counts toward the admission watermark; admin
    /// paths (merge/compaction/tests) pass `None` and the per-segment cap
    /// alone bounds the cache.
    pub fn open_with_footer_options(
        segment_dir: PathBuf,
        load_vectors: bool,
        footer: Option<Footer>,
        postings_account: Option<Arc<dyn PostingsMemoryAccount + Send + Sync>>,
    ) -> Result<Self, KoshaError> {
        Self::open_with_arc_footer(
            segment_dir,
            load_vectors,
            footer.map(Arc::new),
            postings_account,
        )
    }

    /// Like [`Self::open_with_footer_options`] but shares an `Arc<Footer>`
    /// directly without cloning per-field blooms or column metadata (#704).
    pub fn open_with_arc_footer(
        segment_dir: PathBuf,
        load_vectors: bool,
        footer: Option<Arc<Footer>>,
        postings_account: Option<Arc<dyn PostingsMemoryAccount + Send + Sync>>,
    ) -> Result<Self, KoshaError> {
        Self::open_with_arc_footer_lazy(
            segment_dir,
            load_vectors,
            footer,
            postings_account,
            true,
            true,
        )
    }

    /// Like [`Self::open_with_arc_footer`], but lets filter-only / agg-only
    /// queries defer opening `inverted.idx` (`load_inverted = false`) and/or
    /// `doc_store.offsets` (`load_doc_store = false`) so cold searches never
    /// download or parse files they do not read (#701). Subsequent queries
    /// hitting the same cached reader load them on demand via
    /// [`Self::ensure_inverted_loaded`] / [`Self::ensure_doc_store_loaded`].
    pub fn open_with_arc_footer_lazy(
        segment_dir: PathBuf,
        load_vectors: bool,
        footer: Option<Arc<Footer>>,
        postings_account: Option<Arc<dyn PostingsMemoryAccount + Send + Sync>>,
        load_inverted: bool,
        load_doc_store: bool,
    ) -> Result<Self, KoshaError> {
        let footer = resolve_open_footer_arc(&segment_dir, footer)?;
        let posting_spans = footer.posting_blobs_raw;
        let filters = LazyFilters {
            segment_dir: segment_dir.clone(),
            doc_count: footer.doc_count,
            columnar: footer.filter_columns.is_some(),
            state: Mutex::new(FilterState::default()),
        };
        let vector_slots = if load_vectors {
            Self::vector_slots(&segment_dir, &footer)
        } else {
            Vec::new()
        };
        let doc_store = if load_doc_store {
            LazyLoaded::new(Self::open_doc_store_access(&segment_dir, &footer)?)
        } else {
            LazyLoaded::empty()
        };
        let inverted = if load_inverted {
            if let Some(analysis) = &footer.analysis {
                analysis.check_supported(None)?;
            }
            LazyLoaded::new(Self::read_inverted(
                &segment_dir,
                postings_account.clone(),
                posting_spans,
            )?)
        } else {
            LazyLoaded::empty()
        };
        Ok(Self {
            segment_dir: segment_dir.clone(),
            footer,
            doc_store,
            inverted,
            filters,
            vector_slots,
            vector_cache: shared_vector_cache(),
            vector_cache_owner: next_vector_cache_owner(),
            postings_account: postings_account.clone(),
            doc_vectors: Mutex::new(None),
            field_lengths: Mutex::new(HashMap::new()),
            vector_rescore_factor: vector_rescore_factor(),
            multi_vectors: Mutex::new(HashMap::new()),
            multi_vector_cache: PostingsCache::new(
                late_interaction_postings_cache_max_bytes(),
                postings_account,
                &LATE_INTERACTION_POSTINGS_COUNTERS,
            ),
        })
    }

    fn open_doc_store_access(
        segment_dir: &Path,
        footer: &Footer,
    ) -> Result<DocStoreAccess, KoshaError> {
        match &footer.doc_store_compression {
            None => match try_read_doc_index(segment_dir, footer.doc_count) {
                Some(index) => Ok(DocStoreAccess::Lazy {
                    doc_store_path: segment_dir.join("doc_store.bin"),
                    index,
                    decoder: None,
                }),
                None => Ok(DocStoreAccess::Eager(Self::read_doc_store_for_fallback(
                    segment_dir,
                )?)),
            },
            Some(compression) => Self::open_compressed_doc_store(segment_dir, footer, compression),
        }
    }

    fn doc_store_loaded(&self) -> Result<&DocStoreAccess, KoshaError> {
        self.doc_store
            .get_or_try_init(|| Self::open_doc_store_access(&self.segment_dir, &self.footer))
    }

    fn inverted_loaded(&self) -> Result<&InvertedAccess, KoshaError> {
        self.inverted.get_or_try_init(|| {
            Self::read_inverted(
                &self.segment_dir,
                self.postings_account.clone(),
                self.footer.posting_blobs_raw,
            )
        })
    }

    /// Ensure `inverted.idx` (or `inverted.prefix`) has been opened on this reader.
    pub fn ensure_inverted_loaded(&self) -> Result<(), KoshaError> {
        if let Some(analysis) = &self.footer.analysis {
            analysis.check_supported(None)?;
        }
        self.inverted_loaded().map(|_| ())
    }

    /// Ensure `doc_store.offsets` (or `doc_store.bin`) has been opened on this reader.
    pub fn ensure_doc_store_loaded(&self) -> Result<(), KoshaError> {
        self.doc_store_loaded().map(|_| ())
    }

    /// Whether `inverted.idx` (or `inverted.prefix`) is already loaded in memory
    /// on this reader (zero disk I/O).
    pub fn is_inverted_loaded(&self) -> bool {
        self.inverted.get().is_some()
    }

    /// Whether `doc_store.offsets` (or `doc_store.bin`) is already loaded in
    /// memory on this reader (zero disk I/O).
    pub fn is_doc_store_loaded(&self) -> bool {
        self.doc_store.get().is_some()
    }

    /// A compressed doc store (research #388) opens only lazily: the
    /// eager full parse cannot read frames. Its index and dictionary come
    /// from `doc_store.offsets`. When that sidecar is missing or broken
    /// (bad entries, bad dictionary trailer, or a dictionary length that
    /// disagrees with the footer) and `doc_store.bin` is local, the index
    /// is rebuilt in memory from `doc_store.bin` and its dictionary tail
    /// copy: slower, still correct, as the eager fallback is for a raw
    /// doc store. An unknown codec, or a broken sidecar with no local
    /// `doc_store.bin` (or a damaged one), is an error.
    fn open_compressed_doc_store(
        segment_dir: &Path,
        footer: &Footer,
        compression: &kosha_core::DocStoreCompression,
    ) -> Result<DocStoreAccess, KoshaError> {
        let corrupt = |why: &str| {
            KoshaError::CorruptSegment(format!(
                "{}: compressed doc store ({}): {why}",
                segment_dir.display(),
                compression.codec
            ))
        };
        if compression.codec != kosha_core::DocStoreCompression::ZSTD_DICT {
            return Err(corrupt(
                "unknown codec; this binary is too old for the segment",
            ));
        }
        let index_and_dict = |parts: Option<(DocIndex, Vec<u8>)>| {
            let (index, trailer) = parts?;
            let dict = parse_dict_trailer(&trailer)?;
            (dict.len() == compression.dict_bytes as usize).then_some((index, dict))
        };
        let from_sidecar = index_and_dict(try_read_doc_index_parts(segment_dir, footer.doc_count));
        let (index, dict) = match from_sidecar {
            Some(found) => found,
            None => {
                let store_path = segment_dir.join(DOC_STORE_FILE);
                if !store_path.is_file() {
                    return Err(corrupt(
                        "doc_store.offsets (or its dictionary trailer) is missing or malformed, \
                         and doc_store.bin is not local to rebuild it from",
                    ));
                }
                eprintln!(
                    "WARN: {}: doc_store.offsets of a compressed doc store is missing or \
                     malformed; rebuilding it in memory from doc_store.bin",
                    segment_dir.display()
                );
                let rebuilt = rebuild_offsets(
                    &fs::read(&store_path)?,
                    footer.doc_count,
                    compression.dict_bytes,
                )?;
                index_and_dict(parse_doc_index_bytes(
                    &rebuilt,
                    &store_path,
                    footer.doc_count,
                ))
                .ok_or_else(|| corrupt("offsets rebuilt from doc_store.bin do not parse"))?
            }
        };
        Ok(DocStoreAccess::Lazy {
            doc_store_path: segment_dir.join("doc_store.bin"),
            index,
            decoder: Some(Arc::new(DocStoreDecoder::new(dict))),
        })
    }

    /// Whether this segment's `doc_store.bin` is compressed (research
    /// #388; `Footer::doc_store_compression`).
    pub fn doc_store_compressed(&self) -> bool {
        self.footer.doc_store_compression.is_some()
    }

    /// Bytes of the compressed doc store's dictionary held resident (0 for
    /// a raw doc store).
    pub fn doc_store_dict_bytes(&self) -> usize {
        match self.doc_store.get() {
            Some(DocStoreAccess::Lazy {
                decoder: Some(d), ..
            }) => d.dict_len(),
            _ => 0,
        }
    }

    /// Override how many probe candidates per wanted hit an i8 vector
    /// column rescores at full precision (#210); `0` disables rescoring.
    /// Readers default to `KOSHA_VECTOR_RESCORE_FACTOR` (see
    /// [`vector_rescore_factor`]).
    pub fn with_vector_rescore_factor(mut self, factor: usize) -> Self {
        self.vector_rescore_factor = factor;
        self
    }

    /// Bytes the decoded vector-posting cache holds right now (#210
    /// measurement; also what it reports to the live-bytes account).
    pub fn vector_cache_resident_bytes(&self) -> usize {
        let owner = self.vector_cache_owner;
        self.vector_cache.resident_bytes_where(|(o, _)| *o == owner)
    }

    /// Override the byte budget of the decoded late-interaction posting
    /// cache (#205); `0` disables it. Readers default to
    /// `KOSHA_LATE_INTERACTION_POSTINGS_CACHE_MAX_BYTES`. Call before the
    /// first search: whatever the cache already holds is dropped.
    pub fn with_late_interaction_postings_cache_max_bytes(mut self, max_bytes: usize) -> Self {
        let account = self.multi_vector_cache.account.clone();
        self.multi_vector_cache =
            PostingsCache::new(max_bytes, account, &LATE_INTERACTION_POSTINGS_COUNTERS);
        self
    }

    /// Bytes the decoded late-interaction posting cache holds right now
    /// (#205; also what it reports to the live-bytes account).
    pub fn late_interaction_cache_resident_bytes(&self) -> usize {
        self.multi_vector_cache.state.read().unwrap().total_bytes
    }

    /// The vector columns `footer` declares, or the single unnamed legacy
    /// index of a segment written before columns existed. No I/O.
    fn vector_slots(segment_dir: &Path, footer: &Footer) -> Vec<VectorFieldSlot> {
        let slot = |meta: Option<VectorFieldMeta>, slot: u32| VectorFieldSlot {
            idx_path: segment_dir.join(kosha_core::vector_idx_file(slot)),
            offsets_path: segment_dir.join(kosha_core::vector_offsets_file(slot)),
            meta,
            loaded: Mutex::new(None),
        };
        match &footer.vector_fields {
            Some(fields) => fields
                .iter()
                .map(|meta| slot(Some(meta.clone()), meta.slot))
                .collect(),
            None => vec![slot(None, 0)],
        }
    }

    /// Whether this segment has late-interaction data for `field` (#205).
    pub fn has_multi_vector_field(&self, field: &str) -> bool {
        self.footer.multi_vectors.iter().any(|f| f.name == field)
    }

    /// Late-interaction (MaxSim) top `k` over `field` (#205). See
    /// [`multivec`] for the files and the algorithm. A segment without
    /// late-interaction data for `field` returns no hits; query tokens of a
    /// different dimension than the field's are an `InvalidQuery`.
    pub fn late_interaction_search(
        &self,
        field: &str,
        query: &[&[f32]],
        k: usize,
        params: LateInteractionParams,
        accept: Option<KnnAccept<'_>>,
    ) -> Result<LateInteractionHits, KoshaError> {
        let Some(i) = self
            .footer
            .multi_vectors
            .iter()
            .position(|f| f.name == field)
        else {
            return Ok(LateInteractionHits::default());
        };
        let index = {
            let mut cached = self.multi_vectors.lock().unwrap();
            match cached.get(&i) {
                Some(index) => Arc::clone(index),
                None => {
                    let index = Arc::new(multivec::MultiVectorIndex::open(
                        &self.segment_dir,
                        i,
                        &self.footer.multi_vectors[i],
                    )?);
                    cached.insert(i, Arc::clone(&index));
                    index
                }
            }
        };
        if let Some(bad) = query.iter().find(|q| q.len() != index.dim()) {
            return Err(KoshaError::InvalidQuery(format!(
                "knn field '{field}' holds {}-dimensional token vectors; a query vector has {}",
                index.dim(),
                bad.len()
            )));
        }
        let normalized: Vec<Vec<f32>> = query
            .iter()
            .map(|q| {
                let mut q = q.to_vec();
                kosha_vector_spfresh::normalize_in_place(&mut q);
                q
            })
            .collect();
        index.search(&normalized, k, params, accept, &self.multi_vector_cache)
    }

    fn doc_vectors(&self) -> Result<Arc<DocVectors>, KoshaError> {
        let mut cached = self.doc_vectors.lock().unwrap();
        if let Some(dv) = cached.as_ref() {
            return Ok(Arc::clone(dv));
        }
        let path = self.segment_dir.join(DOC_VECTORS_FILE);
        let missing = || {
            KoshaError::NotFound(format!(
                "{DOC_VECTORS_FILE} missing from segment {:?}, whose footer says vectors \
                 are stored there",
                self.segment_dir
            ))
        };
        let dv = match DocVectors::open(path) {
            Ok(dv) => dv,
            // No whole file: the header may be in the sparse span cache
            // (#245), fetched by a ranged read for page materialization.
            Err(KoshaError::Io(io)) if io.kind() == std::io::ErrorKind::NotFound => {
                let prefix = span_cache::SpanIndex::load(&self.segment_dir, DOC_VECTORS_FILE)
                    .read_prefix()
                    .ok_or_else(missing)?;
                DocVectors::from_prefix(self.segment_dir.clone(), &prefix)?.ok_or_else(missing)?
            }
            Err(other) => return Err(other),
        };
        let dv = Arc::new(dv);
        *cached = Some(Arc::clone(&dv));
        Ok(dv)
    }

    /// `doc_seq`'s stored `field` vector from the vector sidecar: a query
    /// vector for a recall check (#805). `None` when the segment stores
    /// vectors inline or the document has none for `field`.
    pub fn stored_vector(&self, field: &str, doc_seq: u32) -> Result<Option<Vec<f32>>, KoshaError> {
        if !self.footer.doc_vectors || doc_seq >= self.doc_count() {
            return Ok(None);
        }
        let dv = self.doc_vectors()?;
        Ok(dv
            .vectors_for(doc_seq)?
            .into_iter()
            .find(|(name, _)| *name == field)
            .map(|(_, vector)| vector))
    }

    /// The sidecar header if it is available locally (whole file or cached
    /// header span), without failing when it is not. `None` for segments
    /// that store vectors inline.
    fn local_doc_vectors(&self) -> Option<Arc<DocVectors>> {
        if !self.footer.doc_vectors {
            return None;
        }
        self.doc_vectors().ok()
    }

    /// Put sidecar vectors back into the placeholder (empty-valued)
    /// `Vector` fields of `record` (#243), as JSON. No-op for segments that
    /// store vectors inline.
    fn fill_doc_vectors(&self, record: &mut DocRecord) -> Result<(), KoshaError> {
        for (index, vector) in self.sidecar_vectors(record)? {
            record.fields[index].value = serde_json::to_string(&vector)?;
        }
        Ok(())
    }

    /// The sidecar vectors of `record`'s placeholder (empty-valued)
    /// `Vector` fields, as `(field index, vector)`; empty for segments that
    /// store vectors inline. A placeholder with no matching sidecar entry
    /// is corruption and fails loudly: returning the empty value would let
    /// a compaction write the document out without its vector.
    fn sidecar_vectors(&self, record: &DocRecord) -> Result<Vec<(usize, Vec<f32>)>, KoshaError> {
        self.sidecar_vectors_reusing(record, &mut None)
    }

    /// [`Self::sidecar_vectors`] keeping the span listing in `spans`.
    fn sidecar_vectors_reusing(
        &self,
        record: &DocRecord,
        spans: &mut Option<span_cache::SpanIndex>,
    ) -> Result<Vec<(usize, Vec<f32>)>, KoshaError> {
        let is_placeholder = |f: &Field| f.field_type == FieldType::Vector && f.value.is_empty();
        if !self.footer.doc_vectors || !record.fields.iter().any(is_placeholder) {
            return Ok(Vec::new());
        }
        let dv = self.doc_vectors()?;
        let mut stored = dv.vectors_for_reusing(record.doc_seq, spans)?.into_iter();
        let mut out = Vec::new();
        for (index, field) in record.fields.iter().enumerate() {
            if !is_placeholder(field) {
                continue;
            }
            match stored.next() {
                Some((name, vector)) if name == field.name => out.push((index, vector)),
                _ => {
                    return Err(KoshaError::CorruptSegment(format!(
                        "{DOC_VECTORS_FILE} in {:?} has no vector for doc_seq {} field '{}'",
                        self.segment_dir, record.doc_seq, field.name
                    )))
                }
            }
        }
        Ok(out)
    }

    /// The field a legacy segment's unnamed index belongs to, when that is
    /// knowable: its `doc_vectors.bin` (#243) names exactly one vector
    /// field. `None` — unbound — when the segment stores vectors inline,
    /// names several fields (their vectors share the one index), or the
    /// sidecar is not local.
    fn legacy_bound_field(&self) -> Option<String> {
        if !self.footer.doc_vectors {
            return None;
        }
        let dv = self.doc_vectors().ok()?;
        match dv.field_names() {
            [only] => Some(only.clone()),
            _ => None,
        }
    }

    /// The slot that serves a kNN on `field`, if any (#204): the footer's
    /// column of that name, or — migration rule — a legacy segment's
    /// unnamed index, unless its `doc_vectors.bin` binds it to a different
    /// field.
    fn vector_slot(&self, field: &str) -> Option<&VectorFieldSlot> {
        let slot = self.vector_slots.iter().find(|s| match &s.meta {
            Some(meta) => meta.name == field,
            None => true,
        })?;
        if slot.meta.is_none() {
            if let Some(bound) = self.legacy_bound_field() {
                if bound != field {
                    return None;
                }
            }
        }
        Some(slot)
    }

    /// How this segment relates to a kNN on `field` — see
    /// [`VectorFieldStatus`]. No I/O for a segment whose footer lists its
    /// vector columns; a legacy segment's unnamed index is loaded (once).
    /// A segment opened without `load_vectors` reports
    /// [`VectorFieldStatus::Absent`] for everything.
    pub fn vector_field_status(&self, field: &str) -> VectorFieldStatus {
        let Some(slot) = self.vector_slot(field) else {
            return VectorFieldStatus::Absent;
        };
        if let Some(meta) = &slot.meta {
            return VectorFieldStatus::Indexed {
                dim: meta.dim as usize,
            };
        }
        // Legacy: load the unnamed index (what the kNN itself will use
        // next, so this costs nothing extra) to learn whether it holds any
        // vectors and of what dimension. A segment that never had a vector
        // field has no `vector.idx` and loads empty.
        match self.load_slot(slot) {
            Ok(index) => match index.dim() {
                Some(dim) => VectorFieldStatus::Legacy { dim: Some(dim) },
                None if index.degraded() => VectorFieldStatus::Legacy { dim: None },
                None => VectorFieldStatus::Absent,
            },
            Err(_) => VectorFieldStatus::Legacy { dim: None },
        }
    }

    /// Names of the vector columns this segment's footer declares (empty
    /// for a legacy segment, or one opened without `load_vectors`).
    pub fn vector_field_names(&self) -> Vec<&str> {
        self.vector_slots
            .iter()
            .filter_map(|s| s.meta.as_ref().map(|m| m.name.as_str()))
            .collect()
    }

    /// The loaded index for `field` (#204), loading it on first use.
    /// `Ok(None)` when this segment has no vectors for `field` (see
    /// [`Self::vector_field_status`]).
    pub fn vector_field(&self, field: &str) -> Result<Option<Arc<VectorFieldIndex>>, KoshaError> {
        match self.vector_slot(field) {
            Some(slot) => self.load_slot(slot).map(Some),
            None => Ok(None),
        }
    }

    /// Distance metric recorded in this segment's footer for `field` (#815).
    /// `None` when the segment has no slot for `field`; legacy segments without
    /// `vector_fields` return `Some(DistanceMetric::Cosine)`.
    pub fn vector_field_metric(&self, field: &str) -> Option<DistanceMetric> {
        let slot = self.vector_slot(field)?;
        Some(
            slot.meta
                .as_ref()
                .map_or(DistanceMetric::Cosine, |m| m.distance_metric),
        )
    }

    /// Number of indexed vectors recorded in `footer.json` for `field`, when
    /// available (non-legacy segments). Used by filtered kNN selectivity
    /// estimation so sparse vector columns (where most docs have no vector)
    /// are not widened against total `doc_count`.
    pub fn vector_field_count(&self, field: &str) -> Option<u32> {
        self.vector_slot(field)?.meta.as_ref().map(|m| m.count)
    }

    /// The segment's first vector column — what the field-less kNN methods
    /// below search. Single-column segments (and every legacy segment)
    /// have only that one.
    fn default_vector_field(&self) -> Option<Arc<VectorFieldIndex>> {
        let slot = self.vector_slots.first()?;
        match self.load_slot(slot) {
            Ok(loaded) => Some(loaded),
            Err(e) => {
                eprintln!(
                    "WARN: failed to load the vector index of {}: {e}",
                    self.segment_dir.display()
                );
                None
            }
        }
    }

    fn load_slot(&self, slot: &VectorFieldSlot) -> Result<Arc<VectorFieldIndex>, KoshaError> {
        let mut loaded = slot.loaded.lock().unwrap();
        if let Some(loaded) = loaded.as_ref() {
            return Ok(Arc::clone(loaded));
        }
        let index = Arc::new(Self::load_vector_index(
            &slot.idx_path,
            &slot.offsets_path,
            slot.meta.as_ref().map_or(0, |m| m.slot),
            slot.meta.as_ref().map(|m| m.name.clone()),
            slot.meta
                .as_ref()
                .map_or(DistanceMetric::Cosine, |m| m.distance_metric),
        )?);
        // A declared column that is neither local nor servable from its
        // offsets sidecar alone (S3 hydration fetches only the queried
        // column, and a ranged query node only its `vector[.<n>].offsets`)
        // is not cached as empty: it may be hydrated after this segment was
        // opened.
        if !index.has_lazy_index() && !slot.idx_path.exists() {
            if slot.meta.is_some() {
                return Err(KoshaError::NotFound(format!(
                    "{} missing from segment {:?}, whose footer lists it",
                    slot.idx_path.display(),
                    self.segment_dir
                )));
            }
            // A legacy (unnamed) slot with neither file local is served as
            // empty but not cached either: a segment that never had vectors
            // costs two failed stats per load, while one whose vector files
            // simply were not hydrated yet sees them once they are.
            return Ok(index);
        }
        *loaded = Some(Arc::clone(&index));
        Ok(index)
    }

    /// Loads one vector column, dispatching on its idx file's format — see
    /// the "Vector index format" section's four-way breakdown above
    /// `VECTOR_MAGIC`. At most one of `lazy` or `flat` is populated (both
    /// empty for "no vectors").
    fn load_vector_index(
        idx_path: &Path,
        offsets_path: &Path,
        slot: u32,
        field: Option<String>,
        metric: DistanceMetric,
    ) -> Result<VectorFieldIndex, KoshaError> {
        let empty = |degraded| VectorFieldIndex {
            lazy: None,
            flat: VectorStore::default(),
            degraded,
            metric,
        };
        // Read only the header first — `vector.idx` is hundreds of MB to
        // GBs per segment at embedding scale, and the common case below
        // (valid v2 header + a good `vector.offsets` sidecar) never needs a
        // byte past this. `.take(HEADER_LEN).read_to_end(..)` rather than
        // `read_exact`: a genuinely short file must yield fewer than
        // HEADER_LEN bytes without erroring, so `parse_vector_idx_header`'s
        // own `data.len() < VECTOR_IDX_HEADER_LEN` check still routes it to
        // the legacy fallback exactly as it did when this read the whole
        // file. A missing file (open error) is not an error either — matches
        // `read_vectors`'s existing missing-file handling.
        let Some(header_buf) = read_vector_idx_header(idx_path) else {
            // No local idx file. A query node reading postings by range
            // (#245) only holds the column's offsets sidecar, whose header
            // repeats the index's dim and version, plus whichever postings
            // it fetched into the span cache.
            return Ok(
                match Self::load_vector_index_from_offsets(
                    idx_path,
                    offsets_path,
                    slot,
                    field,
                    metric,
                ) {
                    Some(vi) => VectorFieldIndex {
                        lazy: Some(vi),
                        flat: VectorStore::default(),
                        degraded: false,
                        metric,
                    },
                    None => empty(false),
                },
            );
        };

        // A v2 magic with a version this build does not know (written by a
        // newer build) must not be parsed as the magic-less legacy format,
        // which would read the magic as a dimension. Fail the column
        // loudly instead; the query layer counts it as degraded.
        if header_buf.len() >= 8 && header_buf[0..4] == VECTOR_MAGIC.to_le_bytes() {
            let version = u32::from_le_bytes(header_buf[4..8].try_into().unwrap());
            if !is_known_vector_index_version(version) {
                return Err(KoshaError::CorruptSegment(format!(
                    "{} has vector index version {version}, which this build cannot read",
                    idx_path.display()
                )));
            }
        }
        let Some((dim, _total_count, version)) = parse_vector_idx_header(&header_buf) else {
            // Short (<HEADER_LEN) file, or no magic/an unrecognized version
            // — legacy v1 flat format. Serve it with exact flat_knn: ANN
            // structures are built at WRITE time only. Constructing HNSW
            // here put a rayon all-core, minutes-long build on the open
            // path (issue #126: >10min for one query at 1M docs, and
            // admission control turned the stall into 100% 429s), while
            // exact scan of a flush-sized segment is milliseconds — and
            // strictly better recall.
            return Ok(VectorFieldIndex {
                lazy: None,
                flat: Self::read_vectors(idx_path)?,
                degraded: false,
                metric,
            });
        };

        // Valid v2 header. Prefer the lazy path — built entirely from the
        // small `vector.offsets` sidecar, `vector.idx`'s body is never read
        // on this branch. Fall back to a full eager parse of the (already
        // self-describing) blob if the sidecar is missing or fails its own
        // sanity checks — search still works, just without the
        // lazy-hydration benefit, rather than losing vector search for the
        // column entirely.
        if let Ok(offsets_data) = fs::read(offsets_path) {
            if let Some(parsed) = parse_vector_offsets(&offsets_data, dim, version) {
                return Ok(VectorFieldIndex {
                    lazy: Some(LazyVectorIndex::from_parsed_with_metric(
                        idx_path, slot, dim, version, parsed, field, metric,
                    )),
                    flat: VectorStore::default(),
                    degraded: false,
                    metric,
                });
            }
            eprintln!(
                "WARN: {} present but failed validation — falling back to eager {} parse \
                 (no lazy hydration for this column)",
                offsets_path.display(),
                idx_path.display()
            );
        }

        eprintln!(
            "WARN: no usable {} — exact scan of the whole {}",
            offsets_path.display(),
            idx_path.display()
        );
        // Sidecar missing or invalid — this is the one path that genuinely
        // needs the whole body, so read it now. A read error here (e.g. a
        // TOCTOU race — the file vanished between the header read above and
        // now) degrades the same way a missing file always has, rather than
        // becoming a hard error.
        let Ok(data) = fs::read(idx_path) else {
            return Ok(empty(false));
        };
        match parse_vector_idx_eager(&data) {
            // Same rule as the legacy branch above: no query/open-path ANN
            // builds — exact flat_knn serves this column.
            Some(vs) => Ok(VectorFieldIndex {
                lazy: None,
                flat: vs,
                degraded: false,
                metric,
            }),
            None => {
                // Valid header but the body itself is truncated/corrupt —
                // genuinely unrecoverable for this column's vectors. Marked
                // `degraded` (not just empty) so the query layer counts this
                // segment in `SearchResult::knn_degraded_segments` rather
                // than treating it as a legitimate vector-less segment.
                eprintln!(
                    "WARN: {} has a valid v2 header but corrupt body \
                     — this column will return no vector search results until rewritten",
                    idx_path.display()
                );
                Ok(empty(true))
            }
        }
    }

    /// The lazy posting index from a column's offsets sidecar alone, for a
    /// segment whose idx file is not local: postings are then read from
    /// the sparse span cache (`vector[.<n>].idx.spans/`) once fetched by
    /// range (#245). `None` without a valid sidecar.
    fn load_vector_index_from_offsets(
        idx_path: &Path,
        offsets_path: &Path,
        slot: u32,
        field: Option<String>,
        metric: DistanceMetric,
    ) -> Option<LazyVectorIndex> {
        let data = fs::read(offsets_path).ok()?;
        if data.len() < VECTOR_OFFSETS_HEADER_LEN {
            return None;
        }
        let version = u32::from_le_bytes(data[4..8].try_into().ok()?);
        let dim = u32::from_le_bytes(data[8..12].try_into().ok()?);
        let parsed = parse_vector_offsets(&data, dim, version)?;
        Some(LazyVectorIndex::from_parsed_with_metric(
            idx_path, slot, dim, version, parsed, field, metric,
        ))
    }

    /// `true` when this segment's (first) vector column is served via the
    /// lazy v2 posting index rather than an exact flat scan.
    pub fn has_lazy_vector_index(&self) -> bool {
        self.default_vector_field()
            .is_some_and(|f| f.has_lazy_index())
    }

    /// `true` when this segment's (first) vector column exists but is
    /// currently unreadable (corrupt/truncated `vector.idx` body behind a
    /// valid v2 header) — see [`VectorFieldIndex::degraded`].
    pub fn vector_index_degraded(&self) -> bool {
        self.default_vector_field().is_some_and(|f| f.degraded())
    }

    /// `field`'s posting structure — each posting's centroid and member
    /// doc_seqs — for compaction to seed its output's index from (#253).
    /// Reads `vector.idx` once, sequentially, keeping only ids (not
    /// vectors). `Ok(None)` when the column is not served by a clustered
    /// index: absent, the legacy flat format, a missing or invalid
    /// `vector.offsets`, or a degraded body.
    pub fn vector_posting_layout(
        &self,
        field: &str,
    ) -> Result<Option<VectorPostingLayout>, KoshaError> {
        let Some(index) = self.vector_field(field)? else {
            return Ok(None);
        };
        let Some(vi) = index.lazy.as_ref() else {
            return Ok(None);
        };
        let entry_size = vector_entry_size(vi.dim as u32, vi.version);
        let mut file = std::io::BufReader::new(fs::File::open(&vi.vector_idx_path)?);
        let mut buf = Vec::new();
        let mut postings = Vec::with_capacity(vi.ranges.len());
        for (centroid, &(offset, length)) in vi.centroid_rows().zip(&vi.ranges) {
            if !(length as usize).is_multiple_of(entry_size) {
                return Err(KoshaError::CorruptSegment(format!(
                    "{}: posting at {offset} is {length} bytes, not a multiple of {entry_size}",
                    vi.vector_idx_path.display()
                )));
            }
            file.seek(SeekFrom::Start(offset))?;
            buf.resize(length as usize, 0);
            file.read_exact(&mut buf)?;
            let doc_seqs = buf
                .chunks_exact(entry_size)
                .map(|entry| u32::from_le_bytes(entry[..4].try_into().unwrap()))
                .collect();
            postings.push(VectorPostingMembers {
                centroid: centroid.to_vec(),
                doc_seqs,
            });
        }
        Ok(Some(VectorPostingLayout {
            dim: vi.dim,
            version: vi.version,
            postings,
        }))
    }

    /// Reads namespace routing metadata from existing offsets sidecars,
    /// without opening lexical files or hydrating any posting body.
    pub fn namespace_centroids(
        dir: &Path,
    ) -> Result<Vec<kosha_vector_spfresh::namespace_centroids::Column>, KoshaError> {
        Self::namespace_centroids_from(|name| Ok(fs::read(dir.join(name))?))
    }

    pub fn namespace_centroids_from(
        read: impl Fn(&str) -> Result<Vec<u8>, KoshaError>,
    ) -> Result<Vec<kosha_vector_spfresh::namespace_centroids::Column>, KoshaError> {
        use kosha_vector_spfresh::namespace_centroids::{Centroid, Column};
        let footer: Footer = serde_json::from_slice(&read("footer.json")?)?;
        let Some(fields) = footer.vector_fields else {
            return Ok(Vec::new()); // the planner falls back for legacy vector columns
        };
        fields
            .into_iter()
            .filter(|meta| meta.offsets && meta.distance_metric == DistanceMetric::Cosine)
            .map(|meta| {
                let file = meta.offsets_file();
                let data = read(&file)?;
                let invalid =
                    || KoshaError::CorruptSegment(format!("{file}: invalid centroid offsets"));
                let version =
                    u32::from_le_bytes(data.get(4..8).ok_or_else(invalid)?.try_into().unwrap());
                let postings = parse_vector_offsets(&data, meta.dim, version)
                    .filter(|postings| {
                        postings.iter().all(|p| {
                            p.radius.is_finite() && p.centroid.iter().all(|x| x.is_finite())
                        })
                    })
                    .ok_or_else(invalid)?;
                let unit_norm = is_unit_norm_vector_index_version(version);
                Ok(Column {
                    field: meta.name,
                    dim: meta.dim as usize,
                    centroids: postings
                        .into_iter()
                        .map(|p| Centroid {
                            vector: p.centroid,
                            radius: p.radius,
                            unit_norm,
                        })
                        .collect(),
                })
            })
            .collect()
    }

    /// The flat (legacy / missing-sidecar) vectors of this segment's first
    /// vector column — empty when it is served lazily or has none.
    pub fn vector_store(&self) -> VectorStore {
        self.default_vector_field()
            .map(|f| f.flat.clone())
            .unwrap_or_default()
    }

    /// Scores one posting of `scan`'s column: `emit(id, similarity,
    /// error_bound)` for every live entry `scan.accept` lets through (see
    /// [`VectorPosting::for_each_similarity`] for the scores).
    ///
    /// A posting in the segment's decoded cache is scored from there.
    /// Otherwise its bytes are read from the column's idx file — the whole
    /// local file when present, else the span cache a ranged cold query
    /// filled (#245) — through `scan`'s reader, which keeps the file open
    /// and reuses one buffer for the whole probe (#435). Then:
    ///
    /// * second touch (see below) of a posting the cache has room for, or
    ///   any quantized posting: decoded into an owned posting, as before;
    /// * any other f32 posting: scored in place from the read buffer, which
    ///   is 4-byte aligned (on a big-endian target, decoded into `scan`'s
    ///   reused flat scratch and scored from it). No posting is built,
    ///   nothing is allocated and nothing is copied after the read.
    ///
    /// Every path reads the same bytes as the same floats and scores them
    /// with the same kernel in the same order, so the scores are
    /// bit-identical.
    fn scan_posting(
        &self,
        scan: &mut PostingScan<'_>,
        held: &PrefetchHolds<'_>,
        range_idx: usize,
        f32_similarity: impl Fn(&[f32]) -> f32,
        emit: impl FnMut(u32, f32, f32),
    ) -> Result<(), KoshaError> {
        self.scan_posting_with(scan, held, range_idx, None, f32_similarity, emit)
    }

    /// [`Self::scan_posting`], with the second-touch decision for a miss
    /// already taken by the caller when `admission` is `Some` (see
    /// [`Self::second_touch_admissions`]); `None` takes it here.
    fn scan_posting_with(
        &self,
        scan: &mut PostingScan<'_>,
        held: &PrefetchHolds<'_>,
        range_idx: usize,
        admission: Option<bool>,
        f32_similarity: impl Fn(&[f32]) -> f32,
        emit: impl FnMut(u32, f32, f32),
    ) -> Result<(), KoshaError> {
        let vi = scan.vi;
        let centroid = vi.centroid(range_idx);
        let key = self.vector_cache_key(vi.slot, range_idx);
        let mut clock = scan.clock();
        // The prefetch's pin first: the cache may have evicted it since.
        let hit = match held.pinned(range_idx) {
            Some(pinned) => Some(Arc::clone(pinned)),
            None => self.vector_cache.get(key),
        };
        if let Some(hit) = hit {
            hit.for_each_similarity(scan.accept, f32_similarity, scan.probe, centroid, emit);
            scan.stats.postings_cached += 1;
            scan.stats.score_nanos += lap_nanos(&mut clock);
            return Ok(());
        }
        let (offset, length) = vi.ranges[range_idx];
        let end = offset + length as u64;
        // Not local although the prefetch covered it (a span evicted from
        // disk, a failed queued write): one bounded refetch, held until
        // the bytes below are decoded. Still nothing: an IO error, which
        // the query layer reports as a degraded segment, never as no
        // matches.
        let refetched;
        let bytes = match scan.reader.read(end, offset, length as u64) {
            Some(bytes) => bytes,
            None => {
                refetched = held.refetch(&self.segment_dir, &vi.idx_file, offset, end);
                let tried = refetched.is_some();
                let read = match tried {
                    true => scan.reader.read(end, offset, length as u64),
                    false => None,
                };
                read.ok_or_else(|| {
                    KoshaError::Io(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        format!(
                            "vector posting [{offset}, +{length}) of {} is not local{}",
                            vi.vector_idx_path.display(),
                            if tried { " (refetched once)" } else { "" }
                        ),
                    ))
                })?
            }
        };
        scan.stats.read_nanos += lap_nanos(&mut clock);
        // Second-touch admission, as for text postings, over a history as
        // long as the cache's reach (see `vector_miss_window`): one-shot
        // probes (a cold namespace scanned once) pass through without
        // evicting a hot working set; probes that recur across queries get
        // cached on their second hydration, however many one query makes.
        let admit = match admission {
            Some(admit) => admit,
            None => self.admit_vector_miss(key, bytes.len()),
        };
        if !vi.quantized {
            let count = bytes.len() / vector_entry_size(vi.dim as u32, vi.version);
            let keep = admit
                && self
                    .vector_cache
                    .accepts(f32_posting_resident_bytes(count, vi.dim));
            if !keep {
                // f16 entries are never f32 words: decoded below.
                let in_place = (!is_f16_vector_index_version(vi.version))
                    .then(|| f32_entries_in_place(bytes, vi.dim))
                    .flatten();
                if let Some(words) = in_place {
                    for_each_f32_similarity_in_place(
                        words,
                        vi.dim,
                        scan.accept,
                        f32_similarity,
                        emit,
                    );
                    scan.stats.postings_scanned += 1;
                    scan.stats.score_nanos += lap_nanos(&mut clock);
                    return Ok(());
                }
                if is_f16_vector_index_version(vi.version) {
                    decode_f16_entries_into(bytes, vi.dim, &mut scan.ids, &mut scan.vectors);
                } else {
                    decode_f32_entries_into(bytes, vi.dim, &mut scan.ids, &mut scan.vectors);
                }
                scan.stats.decode_nanos += lap_nanos(&mut clock);
                for_each_f32_similarity(
                    &scan.ids,
                    &scan.vectors,
                    vi.dim,
                    scan.accept,
                    f32_similarity,
                    emit,
                );
                scan.stats.postings_scanned += 1;
                scan.stats.score_nanos += lap_nanos(&mut clock);
                return Ok(());
            }
        }
        let decoded = Arc::new(decode_posting_entries(bytes, vi.dim as u32, vi.version));
        if admit {
            let bytes = decoded.resident_bytes();
            self.vector_cache.insert_for(
                key,
                Arc::clone(&decoded),
                bytes,
                self.postings_account.as_ref(),
            );
        }
        scan.stats.decode_nanos += lap_nanos(&mut clock);
        decoded.for_each_similarity(scan.accept, f32_similarity, scan.probe, centroid, emit);
        scan.stats.postings_decoded += 1;
        scan.stats.score_nanos += lap_nanos(&mut clock);
        Ok(())
    }

    /// Second-touch admission of a missed vector posting of `length`
    /// bytes (see [`PostingsCache::vector_miss_window`]).
    fn admit_vector_miss(&self, key: (u64, usize), length: usize) -> bool {
        let window = self.vector_cache.vector_miss_window(length);
        self.vector_cache.admit_on_miss_within(key, window)
    }

    /// The second-touch decision for each of `postings`, taken in their
    /// order, as a serial scan takes it: `None` for a posting cached now
    /// or pinned by the prefetch in `held` (decided at scan time, should a
    /// cached one be evicted before then).
    ///
    /// The miss history is ordered by when misses are recorded. Recorded
    /// from several threads, that order would change from one run of a
    /// probe to the next, so a posting at the end of one run's list could
    /// be missed again within the window by the next run, and a probe
    /// larger than the cache's reach would admit postings it can only
    /// churn (`a_probe_larger_than_the_cache_reach_passes_through`).
    fn second_touch_admissions(
        &self,
        vi: &LazyVectorIndex,
        held: &PrefetchHolds<'_>,
        postings: &[u32],
    ) -> Vec<Option<bool>> {
        postings
            .iter()
            .map(|&range_idx| {
                let range_idx = range_idx as usize;
                let key = self.vector_cache_key(vi.slot, range_idx);
                (held.pinned(range_idx).is_none() && !self.vector_cache.contains(key))
                    .then(|| self.admit_vector_miss(key, vi.ranges[range_idx].1 as usize))
            })
            .collect()
    }

    /// Scores `postings` (a budgeted probe's, nearest first) into `sink`,
    /// exactly as calling [`Self::scan_posting`] on each in order would.
    ///
    /// A large probe of one segment is split into contiguous runs of at
    /// least [`KNN_PARALLEL_MIN_POSTINGS`] postings scored on the current
    /// rayon pool, so a query whose matter is one big segment uses more
    /// than one core. It joins the pool the caller runs on (the query
    /// layer's per-segment `par_iter`), never a pool of its own: an idle
    /// worker steals a run, a busy pool scans the runs back to back on the
    /// caller's thread, and no thread is added.
    ///
    /// The result does not depend on the split. Each run collects into a
    /// sink of its own, and runs are merged in posting order with their
    /// candidates' positions offset by the candidates scored before them
    /// (see [`CandidateSink::absorb`]). An error is the one the serial
    /// scan would have returned: the first failing posting in order. The
    /// cache's second-touch decisions are taken in posting order before
    /// the split (see [`Self::second_touch_admissions`]); only the order
    /// in which admitted postings are inserted, and so their relative
    /// recency, can differ from a serial scan.
    fn scan_budgeted_postings(
        &self,
        scan: &mut PostingScan<'_>,
        held: &PrefetchHolds<'_>,
        sink: &mut CandidateSink,
        postings: &[u32],
        similarity: &(dyn Fn(&[f32]) -> f32 + Sync),
    ) -> Result<(), KoshaError> {
        if postings.len() < 2 * KNN_PARALLEL_MIN_POSTINGS || rayon::current_num_threads() < 2 {
            for &range_idx in postings {
                self.scan_posting(
                    scan,
                    held,
                    range_idx as usize,
                    similarity,
                    |id, sim, err| sink.push(id, sim, err),
                )?;
            }
            return Ok(());
        }
        use rayon::iter::{IndexedParallelIterator, IntoParallelRefIterator, ParallelIterator};
        let (vi, probe, accept, timed) = (scan.vi, scan.probe, scan.accept, scan.timed);
        let empty = sink.empty_like();
        let admissions = self.second_touch_admissions(vi, held, postings);
        // While this thread waits for the runs it may run other rayon jobs
        // (a run of this probe, another segment, another query). Those
        // must not count into this thread's stats scope: the runs report
        // their stats here explicitly, and anything else opens its own.
        let scope = KNN_SCAN_STATS.take();
        let runs: Vec<(CandidateSink, KnnScanStats, Option<KoshaError>)> = postings
            .par_iter()
            .zip(admissions.par_iter())
            .with_min_len(KNN_PARALLEL_MIN_POSTINGS)
            .fold(
                || {
                    let scan =
                        PostingScan::with_timing(&self.segment_dir, vi, probe, accept, timed);
                    (scan, empty.empty_like(), None::<KoshaError>)
                },
                |(mut scan, mut sink, mut failed), (&range_idx, &admission)| {
                    if failed.is_none() {
                        failed = self
                            .scan_posting_with(
                                &mut scan,
                                held,
                                range_idx as usize,
                                admission,
                                similarity,
                                |id, s, e| sink.push(id, s, e),
                            )
                            .err();
                    }
                    (scan, sink, failed)
                },
            )
            .map(|(mut scan, sink, failed)| (sink, std::mem::take(&mut scan.stats), failed))
            .collect();
        KNN_SCAN_STATS.set(scope);
        for (part, stats, failed) in runs {
            scan.stats.add(&stats);
            if let Some(e) = failed {
                return Err(e);
            }
            sink.absorb(part);
        }
        Ok(())
    }

    /// kNN search over the lazy v2 posting index of the segment's first
    /// vector column: probe `nprobe` top-ranked centroids (all resident, no
    /// I/O), hydrate just those candidate postings from disk, score by
    /// cosine similarity, return the top `k`. `None` if that column has no
    /// lazy vector index — the caller (see `kosha-query`'s KNN block) falls
    /// back to an exact flat scan.
    pub fn knn_search(
        &self,
        query: &[f32],
        k: usize,
        nprobe: usize,
    ) -> Option<Result<Vec<(u32, f64)>, KoshaError>> {
        let field = self.default_vector_field()?;
        let vi = field.lazy.as_ref()?;
        Some(self.knn_search_lazy(vi, query, k, nprobe, None, None))
    }

    /// [`Self::knn_search`] over `field`'s column (#204), restricted to the
    /// documents `accept` lets through. See
    /// [`Self::knn_search_within_filtered`] for how the restriction is
    /// applied. `None` when the column has no lazy index here.
    pub fn knn_search_filtered(
        &self,
        field: &str,
        query: &[f32],
        k: usize,
        nprobe: usize,
        accept: Option<KnnAccept<'_>>,
    ) -> Option<Result<Vec<(u32, f64)>, KoshaError>> {
        self.knn_search_filtered_fetching(field, query, k, nprobe, accept, None)
    }

    /// [`Self::knn_search_filtered`] that first hands the postings it will
    /// probe and does not hold locally to `fetch` (#245, ranged reads).
    pub fn knn_search_filtered_fetching(
        &self,
        field: &str,
        query: &[f32],
        k: usize,
        nprobe: usize,
        accept: Option<KnnAccept<'_>>,
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> Option<Result<Vec<(u32, f64)>, KoshaError>> {
        let index = match self.vector_field(field) {
            Ok(index) => index?,
            Err(e) => return Some(Err(e)),
        };
        let vi = index.lazy.as_ref()?;
        if let Err(e) = Self::check_query_dim(vi, field, query) {
            return Some(Err(e));
        }
        Some(self.knn_search_lazy(vi, query, k, nprobe, accept, fetch))
    }

    /// Hand `fetch` the ranges of the column's idx file for the postings in
    /// `range_idxs` that are neither decoded in memory nor readable
    /// locally, in one call. The caller keeps the returned holds until it
    /// has scanned those postings, and scans them with
    /// [`Self::scan_posting`] through those holds.
    ///
    /// A posting skipped because the vector cache holds it is pinned in
    /// the holds (`get`, not `contains`): the cache may evict it before the
    /// scan, and since #481 a dropped span write can leave the decoded
    /// entry as its only local copy (finding 31). Skipped always means
    /// held until scanned.
    fn prefetch_vector_postings<'f>(
        &self,
        vi: &LazyVectorIndex,
        range_idxs: impl IntoIterator<Item = usize>,
        fetch: Option<VectorSpanFetch<'f>>,
    ) -> PrefetchHolds<'f> {
        let mut holds = PrefetchHolds::new(fetch);
        let Some(fetch) = fetch else {
            return holds;
        };
        let whole_len = fs::metadata(&vi.vector_idx_path)
            .ok()
            .filter(|m| m.is_file())
            .map_or(0, |m| m.len());
        let mut spans: Option<span_cache::SpanIndex> = None;
        let mut missing = Vec::new();
        for i in range_idxs {
            let Some(&(offset, length)) = vi.ranges.get(i) else {
                continue;
            };
            let end = offset + length as u64;
            if length == 0 || whole_len >= end {
                continue;
            }
            if let Some(hit) = self.vector_cache.get(self.vector_cache_key(vi.slot, i)) {
                holds.decoded.insert(i, hit);
                continue;
            }
            let spans = spans.get_or_insert_with(|| {
                span_cache::SpanIndex::load(&self.segment_dir, &vi.idx_file)
            });
            if !spans.covers(offset, end) {
                missing.push((offset, end));
            }
        }
        if !missing.is_empty() {
            holds.spans = fetch(&self.segment_dir, &vi.idx_file, &missing);
        }
        holds
    }

    /// A query vector must have its column's dimension: scoring vectors of
    /// different lengths is meaningless (and asserts in the distance
    /// kernels).
    fn check_query_dim(vi: &LazyVectorIndex, field: &str, query: &[f32]) -> Result<(), KoshaError> {
        if vi.dim == query.len() {
            return Ok(());
        }
        Err(KoshaError::InvalidQuery(format!(
            "knn.vector has {} dimensions but vector field '{field}' is indexed with {}",
            query.len(),
            vi.dim
        )))
    }

    /// Rank score for each posting using the selected radius and
    /// `KOSHA_KNN_PROBE_RADIUS_ALPHA` (see [`centroid_probe_score`]).
    /// Missing quantiles fall back to max radius; pre-radius segments use
    /// radius zero, yielding raw centroid distance.
    ///
    /// One score per posting of `vi`, in posting order. On a unit-norm
    /// column the centroids are unit vectors too (the writer renormalizes
    /// them), so the query is normalized once and each distance is a single
    /// dot product instead of `cosine_distance`'s three. Both the global
    /// cutoff and each segment's own ranking come from this function, so
    /// they stay in the same units.
    fn centroid_lower_bounds(vi: &LazyVectorIndex, query: &[f32]) -> Vec<f32> {
        Self::centroid_scores(vi, query, knn_probe_radius_alpha())
    }

    /// [`Self::centroid_lower_bounds`] at an explicit radius weight.
    fn centroid_scores(vi: &LazyVectorIndex, query: &[f32], alpha: f32) -> Vec<f32> {
        let unit = Self::unit_query(vi, query);
        vi.probe_radii()
            .iter()
            .enumerate()
            .map(|(i, &radius)| {
                Self::centroid_score(
                    vi.metric,
                    vi.centroid(i),
                    unit.as_deref(),
                    query,
                    radius,
                    alpha,
                )
            })
            .collect()
    }

    /// Posting `i`'s rank score: the one expression every exact centroid
    /// score comes from, whether the whole column is scored or a few of
    /// its postings, so the two are the same f32 bit for bit.
    fn centroid_score(
        metric: DistanceMetric,
        centroid: &[f32],
        unit: Option<&[f32]>,
        query: &[f32],
        radius: f32,
        alpha: f32,
    ) -> f32 {
        match metric {
            DistanceMetric::Cosine => {
                let distance = match unit {
                    Some(unit) => 1.0 - kosha_vector_spfresh::dot(unit, centroid).clamp(-1.0, 1.0),
                    None => kosha_vector_spfresh::cosine_distance(query, centroid),
                };
                centroid_probe_score(distance, radius, alpha)
            }
            DistanceMetric::EuclideanSquared => {
                let distance = kosha_vector_spfresh::l2_distance(query, centroid);
                centroid_probe_score(distance, radius, alpha)
            }
            DistanceMetric::DotProduct => {
                // Lower is nearer: `-dot(q, c) - alpha * ||q|| * radius`. Do NOT
                // clamp at 0 because inner products can be arbitrarily positive.
                let q_norm = if alpha > 0.0 && radius > 0.0 {
                    kosha_vector_spfresh::dot(query, query).sqrt()
                } else {
                    0.0
                };
                -kosha_vector_spfresh::dot(query, centroid) - alpha * q_norm * radius
            }
        }
    }

    /// [`Self::centroid_score`] of each of `postings` (all in range), in
    /// the order given.
    fn centroid_scores_at(
        vi: &LazyVectorIndex,
        query: &[f32],
        postings: &[u32],
        alpha: f32,
    ) -> Vec<f32> {
        let unit = Self::unit_query(vi, query);
        let radii = vi.probe_radii();
        postings
            .iter()
            .map(|&i| {
                let i = i as usize;
                Self::centroid_score(
                    vi.metric,
                    vi.centroid(i),
                    unit.as_deref(),
                    query,
                    radii[i],
                    alpha,
                )
            })
            .collect()
    }

    /// Guaranteed bounds on every posting's [`Self::centroid_score`] from
    /// the column's i8 centroid codes, without reading an f32 centroid.
    /// `None` when there are no codes (see
    /// [`LazyVectorIndex::centroid_codes`]) or the bound's assumptions do
    /// not hold for this query; the caller then uses exact scores.
    ///
    /// Why the bounds hold, for posting `i` with f32 centroid `c`:
    ///
    /// 1. `x = dot(unit, c)` is what the exact score is computed from and
    ///    `x'` is the estimate from the codes. By [`CentroidCodes`],
    ///    `|x - x'| <= e0`, with `e0 = min(err_l2 * ||unit||_2,
    ///    err_linf * ||unit||_1) + query_err`, where `query_err` is the
    ///    query's own quantization residual times the largest code norm,
    ///    plus the rounding of the estimate.
    /// 2. The exact distance is `d = fl(1 - clamp(x))` and the estimate
    ///    `d' = fl(1 - clamp(x'))`. `clamp` to `[-1, 1]` never increases a
    ///    difference and each subtraction rounds a value in `[0, 2]`, by at
    ///    most `2^-24`, so `|d - d'| <= e0 + 2^-23`. `e = e0 + PAD` covers
    ///    that and the rounding of `d' - e` and `d' + e` themselves (each
    ///    under `2.4e-7`): `fl(d' - e) <= d <= fl(d' + e)`.
    /// 3. [`centroid_probe_score`] is `max(fl(d - fl(alpha * r)), 0)`. For
    ///    a fixed radius and alpha it is a non-decreasing function of `d`
    ///    *as computed in f32*: `fl(alpha * r)` is the same number in every
    ///    call, rounding to nearest is monotone, and so is `max`. That
    ///    needs nothing of alpha or the radius (no Lipschitz constant, no
    ///    sign), so it holds for every `KOSHA_KNN_PROBE_RADIUS_ALPHA`.
    ///    Hence `score(fl(d' - e)) <= score(d) <= score(fl(d' + e))`.
    ///
    /// A NaN would break step 3 silently (`max` turns it into `0`), so a
    /// query or an estimate that is not finite yields `None` instead.
    fn centroid_score_bounds(
        vi: &LazyVectorIndex,
        query: &[f32],
        alpha: f32,
    ) -> Option<KnnCentroidScoreBounds> {
        /// Absolute slack for the handful of f32 roundings in step 2.
        const PAD: f32 = 2e-6;
        let codes = vi.centroid_codes.as_ref()?;
        if !(alpha.is_finite() && alpha >= 0.0) {
            return None;
        }
        let unit = Self::unit_query(vi, query)?;
        if unit.iter().any(|x| !x.is_finite()) {
            return None;
        }
        // The query's norms, rounded up. A unit query's L2 norm is 1 to
        // within rounding; it is measured rather than assumed (a zero
        // query stays zero).
        let (l1, l2sq) = unit.iter().fold((0f64, 0f64), |(l1, l2sq), &x| {
            let x = f64::from(x);
            (l1 + x.abs(), l2sq + x * x)
        });
        let up = |x: f64| (x * (1.0 + 1e-5)) as f32;
        let (l1, l2) = (up(l1), up(l2sq.sqrt()));
        // The query's codes, and what quantizing it can cost against any
        // row: `||r_q||_2 * max ||c^||_2`, plus three f32 roundings of an
        // estimate no larger than `||q^||_2 * max ||c^||_2`.
        let (query_codes, query_scale) = kosha_vector_spfresh::quantize_i16(
            &unit,
            kosha_vector_spfresh::max_i16_query_code(vi.dim),
        );
        let query_residual = unit
            .iter()
            .zip(&query_codes)
            .map(|(&x, &k)| {
                let r = f64::from(x) - f64::from(query_scale) * f64::from(k);
                r * r
            })
            .sum::<f64>()
            .sqrt();
        let query_err = codes.max_code_norm
            * up(query_residual + 4.0 * f64::from(f32::EPSILON) * (l2sq.sqrt() + query_residual));
        let n = vi.ranges.len();
        let mut bounds = KnnCentroidScoreBounds {
            lower: Vec::with_capacity(n),
            upper: Vec::with_capacity(n),
        };
        let mut finite = true;
        for (i, &r) in vi.probe_radii().iter().enumerate() {
            let sum = kosha_vector_spfresh::dot_i16_i8(&query_codes, codes.row(i, vi.dim));
            let estimate = sum as f32 * (query_scale * codes.scales[i]);
            let e = (codes.err_l2[i] * l2).min(codes.err_linf[i] * l1) + query_err + PAD;
            finite &= estimate.is_finite() && e.is_finite();
            let distance = 1.0 - estimate.clamp(-1.0, 1.0);
            bounds
                .lower
                .push(centroid_probe_score(distance - e, r, alpha));
            bounds
                .upper
                .push(centroid_probe_score(distance + e, r, alpha));
        }
        finite.then_some(bounds)
    }

    /// See [`CentroidCap::score_floor`].
    fn centroid_score_floor(vi: &LazyVectorIndex, query: &[f32], alpha: f32) -> Option<f32> {
        let cap = vi.centroid_cap.as_ref()?;
        cap.score_floor(&Self::unit_query(vi, query)?, alpha)
    }

    /// `query` scaled to unit length when `vi` stores unit vectors, so a
    /// stored f32 vector's cosine similarity is a bare dot product; `None`
    /// for a column that stores raw magnitudes. A zero query stays zero and
    /// scores `0` against everything, as `cosine_similarity` has it.
    fn unit_query(vi: &LazyVectorIndex, query: &[f32]) -> Option<Vec<f32>> {
        vi.unit_norm.then(|| {
            let mut unit = query.to_vec();
            kosha_vector_spfresh::normalize_in_place(&mut unit);
            unit
        })
    }

    /// Higher-is-better rank score of `query` against one stored f32 vector of
    /// `vi` under `metric`: cosine similarity for `Cosine`, `-‖q - v‖²` for
    /// `EuclideanSquared`, and `dot(q, v)` for `DotProduct`.
    fn f32_similarity(
        metric: DistanceMetric,
        lanes: DotLanes,
        unit: Option<&[f32]>,
        query: &[f32],
        v: &[f32],
    ) -> f32 {
        match metric {
            DistanceMetric::Cosine => match unit {
                Some(unit) => lanes.dot(unit, v).clamp(-1.0, 1.0),
                None => lanes.cosine_similarity(query, v),
            },
            DistanceMetric::EuclideanSquared => -lanes.l2_squared(query, v),
            DistanceMetric::DotProduct => lanes.dot(query, v),
        }
    }

    /// Rank score from `query` for every posting of `field`'s
    /// column (#204; see [`Self::centroid_lower_bounds`]) — **pure CPU,
    /// zero posting I/O**: centroids and radii are resident in
    /// [`LazyVectorIndex`], loaded from the column's offsets sidecar.
    ///
    /// This is the cheap half of a global probe budget. `num_candidates` is
    /// a *whole-query* budget, but a segment can only ever rank its own
    /// postings, so the query layer collects these bounds across all
    /// segments, picks a global cutoff, and only then pays for hydration —
    /// see [`Self::knn_search_within`]. Without that split, `num_candidates`
    /// is applied per segment and total probe depth scales with segment
    /// count (200 segments x 100 = 20,000 posting reads for one top-10).
    /// Ranking by the radius-adjusted score rather than raw centroid distance is what
    /// lets a "diffuse" posting (mediocre centroid pull, but a genuinely
    /// close member buried inside it) still qualify — see
    /// `RADIUS_AWARE_VECTOR_INDEX_VERSION`. Only `field`'s centroids count:
    /// another column's postings are never probed for this query, so they
    /// must not take a share of its budget.
    ///
    /// `None` when this segment has no lazy v2 index for `field` (no
    /// vectors for it, or legacy flat vectors), which the caller treats as
    /// "cannot participate in global budgeting".
    pub fn knn_centroid_distances(&self, field: &str, query: &[f32]) -> Option<Vec<f32>> {
        let index = self.vector_field(field).ok()??;
        let vi = index.lazy.as_ref()?;
        if vi.dim != query.len() {
            return None;
        }
        Some(Self::centroid_lower_bounds(vi, query))
    }

    /// The lazy index [`Self::knn_centroid_distances`] scores for `field`
    /// and a query of `dim` dimensions, under the same conditions.
    fn with_knn_plan_index<R>(
        &self,
        field: &str,
        dim: usize,
        f: impl FnOnce(&LazyVectorIndex) -> Option<R>,
    ) -> Option<R> {
        let index = self.vector_field(field).ok()??;
        f(index.lazy.as_ref().filter(|vi| vi.dim == dim)?)
    }

    /// How many scores [`Self::knn_centroid_distances`] returns for
    /// `field` and a query of `dim` dimensions (one per posting), without
    /// computing them; `None` exactly when it returns `None`.
    pub fn knn_centroid_count(&self, field: &str, dim: usize) -> Option<usize> {
        self.with_knn_plan_index(field, dim, |vi| Some(vi.ranges.len()))
    }

    /// What a probe and an exact scan of `field`'s column read, for the
    /// filtered-kNN cost model (#465); `None` exactly when
    /// [`Self::knn_centroid_count`] is `None`.
    pub fn knn_column_cost(&self, field: &str, dim: usize) -> Option<KnnColumnCost> {
        let doc_vectors = self.footer.doc_vectors;
        self.with_knn_plan_index(field, dim, |vi| {
            let entry_bytes = vector_entry_size(vi.dim as u32, vi.version);
            let bytes: u64 = vi.ranges.iter().map(|&(_, length)| length as u64).sum();
            Some(KnnColumnCost {
                postings: vi.ranges.len(),
                entries: bytes / entry_bytes as u64,
                entry_bytes,
                quantized: vi.quantized,
                rabitq: vi.rabitq,
                exact_vector_bytes: doc_vectors.then_some(4 * vi.dim),
            })
        })
    }

    /// Bytes of `field`'s `vector.idx` a probe of `postings` (indexes into
    /// the column, as [`KnnSegmentRanking::budgeted`] lists them) reads;
    /// `None` exactly when [`Self::knn_centroid_count`] is `None`. An index
    /// past the column counts nothing.
    pub fn knn_postings_bytes(&self, field: &str, dim: usize, postings: &[u32]) -> Option<u64> {
        self.with_knn_plan_index(field, dim, |vi| {
            Some(
                postings
                    .iter()
                    .filter_map(|&i| vi.ranges.get(i as usize))
                    .map(|&(_, length)| length as u64)
                    .sum(),
            )
        })
    }

    /// [`Self::knn_centroid_distances`] at an explicit radius weight
    /// instead of the process's `KOSHA_KNN_PROBE_RADIUS_ALPHA` (which is
    /// what a segment's own probe uses: pass anything else only to compare
    /// plans, never to plan a real query).
    pub fn knn_centroid_distances_with_alpha(
        &self,
        field: &str,
        query: &[f32],
        alpha: f32,
    ) -> Option<Vec<f32>> {
        self.with_knn_plan_index(field, query.len(), |vi| {
            Some(Self::centroid_scores(vi, query, alpha))
        })
    }

    /// The scores [`Self::knn_centroid_distances_with_alpha`] has for
    /// `postings` only, in the order given: the same f32 values, computed
    /// by the same expression, reading only those centroids. `None` under
    /// the same conditions, or when a posting is out of range.
    pub fn knn_centroid_scores_for(
        &self,
        field: &str,
        query: &[f32],
        postings: &[u32],
        alpha: f32,
    ) -> Option<Vec<f32>> {
        self.with_knn_plan_index(field, query.len(), |vi| {
            if postings.iter().any(|&i| i as usize >= vi.ranges.len()) {
                return None;
            }
            Some(Self::centroid_scores_at(vi, query, postings, alpha))
        })
    }

    /// Stage one of two-stage kNN planning: guaranteed lower and upper
    /// bounds on every score [`Self::knn_centroid_distances_with_alpha`]
    /// would return, computed from i8 codes of the centroids (a quarter of
    /// the memory the exact scan reads). The query layer uses them to
    /// decide which postings need an exact score
    /// ([`Self::knn_centroid_scores_for`]); the bounds themselves never
    /// rank or admit anything.
    ///
    /// `None` when the column has no codes (not unit-norm,
    /// `KOSHA_KNN_PLAN_I8=0`, no lazy index, a dimension mismatch) or the
    /// query is not finite: the caller scores the column exactly.
    pub fn knn_centroid_score_bounds(
        &self,
        field: &str,
        query: &[f32],
        alpha: f32,
    ) -> Option<KnnCentroidScoreBounds> {
        self.with_knn_plan_index(field, query.len(), |vi| {
            Self::centroid_score_bounds(vi, query, alpha)
        })
    }

    /// A floor on every score [`Self::knn_centroid_distances_with_alpha`]
    /// would return, from one comparison against a cap around the
    /// column's centroids (see [`CentroidCap`]): the kNN plan leaves a
    /// segment out without scoring its centroids when this is above the
    /// probe cutoff. `None` when the column has no cap (not unit-norm, no
    /// lazy index, a dimension mismatch) or the query is not finite.
    pub fn knn_centroid_score_floor(&self, field: &str, query: &[f32], alpha: f32) -> Option<f32> {
        self.with_knn_plan_index(field, query.len(), |vi| {
            Self::centroid_score_floor(vi, query, alpha)
        })
    }

    /// Score only the postings of the segment's first vector column whose
    /// centroid distance is `<= max_distance`, capped at `max_probes`
    /// regardless (a tie at the cutoff, or a degenerate all-zero-distance
    /// segment, must not reopen the fan-out this exists to bound). Returns
    /// the segment's top `k`.
    ///
    /// The companion to [`Self::knn_centroid_distances`]: the query layer
    /// derives `max_distance` from the global budget, so the union of work
    /// across segments is ~`num_candidates` postings for the whole query
    /// instead of `num_candidates` per segment.
    /// Returns `(top_k, postings_hydrated)` — the probe count is reported
    /// so the query layer can surface it in `SearchPhaseStats`; it is the
    /// number that makes runaway probe depth visible.
    pub fn knn_search_within(
        &self,
        query: &[f32],
        k: usize,
        max_distance: f32,
        max_probes: usize,
    ) -> BudgetedKnnResult {
        let field = self.default_vector_field()?;
        let vi = field.lazy.as_ref()?;
        Some(self.knn_search_within_lazy(
            vi,
            query,
            k,
            max_distance,
            max_probes,
            None,
            KnnRefill::Always,
            None,
        ))
    }

    /// [`Self::knn_search_within`] over `field`'s column (#204), restricted
    /// to the documents `accept` lets through (a filter, deleted documents,
    /// or both).
    ///
    /// The restriction is applied while postings are scored, not to the
    /// finished top `k`: a vector whose document is not accepted is never a
    /// candidate, so the `k` returned are the nearest *accepted* documents
    /// among the postings probed.
    ///
    /// The probe budget (`max_distance`, `max_probes`) was sized without
    /// knowing how selective `accept` is. When it has been spent and fewer
    /// than `k` accepted documents were found, probing continues outward,
    /// nearest posting first, until `k` are found or the segment has been
    /// read in full. A selective filter therefore costs more I/O in the
    /// segments that hold its documents, and always returns them: the
    /// alternative is an empty or short page for a filter that does match.
    /// This is [`KnnRefill::Always`]; a caller whose restriction is deleted
    /// documents alone passes [`KnnRefill::BudgetedSegments`] to
    /// [`Self::knn_search_within_filtered_fetching`] instead.
    pub fn knn_search_within_filtered(
        &self,
        field: &str,
        query: &[f32],
        k: usize,
        max_distance: f32,
        max_probes: usize,
        accept: Option<KnnAccept<'_>>,
    ) -> BudgetedKnnResult {
        self.knn_search_within_filtered_fetching(
            field,
            query,
            k,
            max_distance,
            max_probes,
            accept,
            KnnRefill::Always,
            None,
        )
    }

    /// [`Self::knn_search_within_filtered`] that first hands the postings
    /// inside the budget it does not hold locally to `fetch`, in one call,
    /// and fetches further postings in chunks of
    /// [`VECTOR_PREFETCH_CHUNK`] if a restriction makes the probe run past
    /// its budget (#245, ranged reads).
    #[allow(clippy::too_many_arguments)]
    pub fn knn_search_within_filtered_fetching(
        &self,
        field: &str,
        query: &[f32],
        k: usize,
        max_distance: f32,
        max_probes: usize,
        accept: Option<KnnAccept<'_>>,
        refill: KnnRefill,
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> BudgetedKnnResult {
        let index = match self.vector_field(field) {
            Ok(index) => index?,
            Err(e) => return Some(Err(e)),
        };
        let vi = index.lazy.as_ref()?;
        if let Err(e) = Self::check_query_dim(vi, field, query) {
            return Some(Err(e));
        }
        Some(self.knn_search_within_lazy(
            vi,
            query,
            k,
            max_distance,
            max_probes,
            accept,
            refill,
            fetch,
        ))
    }

    /// [`Self::knn_search_within_filtered_fetching`] for a segment whose
    /// postings the query layer has already chosen and ranked (#436):
    /// `ranking` must have been built from this segment's
    /// [`Self::knn_centroid_distances`] for the same `field` and `query`.
    /// Same hits, same scores and same posting count as the unplanned
    /// call with `ranking`'s cutoff and cap, without scoring or sorting
    /// the segment's centroids again. A ranking that does not have one
    /// score per posting of this column is ignored and the segment ranks
    /// its own postings.
    #[allow(clippy::too_many_arguments)]
    pub fn knn_search_planned_fetching(
        &self,
        field: &str,
        query: &[f32],
        k: usize,
        ranking: &KnnSegmentRanking,
        accept: Option<KnnAccept<'_>>,
        refill: KnnRefill,
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> BudgetedKnnResult {
        let index = match self.vector_field(field) {
            Ok(index) => index?,
            Err(e) => return Some(Err(e)),
        };
        let vi = index.lazy.as_ref()?;
        if let Err(e) = Self::check_query_dim(vi, field, query) {
            return Some(Err(e));
        }
        let probed = match self.probe_within_lazy(
            vi,
            query,
            k,
            ranking.max_distance,
            ranking.max_probes,
            accept,
            refill,
            fetch,
            Some(ranking),
        ) {
            Ok(probed) => probed,
            Err(e) => return Some(Err(e)),
        };
        let postings = probed.postings;
        Some(
            self.finish_probe(vi, query, probed, k, fetch)
                .map(|hits| (hits, postings)),
        )
    }

    /// The candidates half of a kNN probe over `field`'s column, for
    /// global bound-driven rescoring (#381, `KOSHA_KNN_GLOBAL_RESCORE`).
    ///
    /// Probes exactly as [`Self::knn_search_within_filtered_fetching`]
    /// (or [`Self::knn_search_filtered_fetching`] for
    /// [`KnnProbeBudget::Nprobe`]) does, but neither cuts to a fixed
    /// shortlist nor rescores. Instead:
    ///
    /// * an f32 column's scores are exact: its best `k`, each with error
    ///   `0`, and [`KnnCandidates::exact`] set;
    /// * a quantized column returns every candidate whose upper bound
    ///   (`estimate + error`) reaches this segment's `k`-th largest lower
    ///   bound (`estimate - error`). The query layer's global `k`-th lower
    ///   bound is at least as high, so nothing dropped here could survive
    ///   the global cut either.
    ///
    /// Candidates come back best estimate first. `None` when the column has
    /// no lazy index here.
    pub fn knn_candidates_fetching(
        &self,
        field: &str,
        query: &[f32],
        k: usize,
        budget: KnnProbeBudget<'_>,
        accept: Option<KnnAccept<'_>>,
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> Option<Result<KnnCandidates, KoshaError>> {
        let index = match self.vector_field(field) {
            Ok(index) => index?,
            Err(e) => return Some(Err(e)),
        };
        let vi = index.lazy.as_ref()?;
        if let Err(e) = Self::check_query_dim(vi, field, query) {
            return Some(Err(e));
        }
        let probed = match self.probe_candidates(vi, query, k, budget, accept, fetch) {
            Ok(probed) => probed,
            Err(e) => return Some(Err(e)),
        };
        let postings = probed.postings;
        if !vi.quantized {
            let candidates = top_k_by_score(probed.scored, k)
                .into_iter()
                .map(|(doc_seq, estimate)| KnnCandidate {
                    doc_seq,
                    estimate,
                    error: 0.0,
                })
                .collect();
            return Some(Ok(KnnCandidates {
                candidates,
                postings,
                exact: true,
            }));
        }
        let mut candidates: Vec<KnnCandidate> = probed
            .scored
            .iter()
            .zip(probed.errors.iter().chain(std::iter::repeat(&0.0)))
            .map(|(&(doc_seq, estimate), &error)| KnnCandidate {
                doc_seq,
                estimate,
                error: error as f64,
            })
            .collect();
        if let Some(threshold) = kth_lower_bound(&candidates, k) {
            candidates.retain(|c| c.upper() >= threshold);
        }
        candidates.sort_by(|a, b| {
            b.estimate
                .partial_cmp(&a.estimate)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        Some(Ok(KnnCandidates {
            candidates,
            postings,
            exact: false,
        }))
    }

    fn probe_candidates(
        &self,
        vi: &LazyVectorIndex,
        query: &[f32],
        k: usize,
        budget: KnnProbeBudget<'_>,
        accept: Option<KnnAccept<'_>>,
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> Result<ProbedCandidates, KoshaError> {
        match budget {
            KnnProbeBudget::Within {
                max_distance,
                max_probes,
                refill,
            } => self.probe_within_lazy(
                vi,
                query,
                k,
                max_distance,
                max_probes,
                accept,
                refill,
                fetch,
                None,
            ),
            KnnProbeBudget::Planned { ranking, refill } => self.probe_within_lazy(
                vi,
                query,
                k,
                ranking.max_distance,
                ranking.max_probes,
                accept,
                refill,
                fetch,
                Some(ranking),
            ),
            KnnProbeBudget::Nprobe(nprobe) => {
                let mut unit = query.to_vec();
                if vi.unit_norm {
                    kosha_vector_spfresh::normalize_in_place(&mut unit);
                }
                self.probe_nprobe_lazy(vi, &unit, k, nprobe, accept, fetch)
            }
        }
    }

    /// Rescore a bounded quantized shortlist before returning a ranked list.
    /// A missing exact score fails the probe rather than mixing estimates
    /// into an order that can change when the sidecar becomes warm.
    #[allow(clippy::too_many_arguments)]
    pub fn knn_rescore_shortlist_fetching(
        &self,
        field: &str,
        query: &[f32],
        k: usize,
        budget: KnnProbeBudget<'_>,
        accept: Option<KnnAccept<'_>>,
        fetch: Option<VectorSpanFetch<'_>>,
        hydration_limit: ShortlistHydrationLimit,
    ) -> BudgetedKnnResult {
        let index = match self.vector_field(field) {
            Ok(index) => index?,
            Err(e) => return Some(Err(e)),
        };
        let vi = index.lazy.as_ref()?;
        Some((|| {
            Self::check_query_dim(vi, field, query)?;
            let probed = self.probe_candidates(vi, query, k, budget, accept, fetch)?;
            self.rescore_probed_shortlist(
                field,
                query,
                k,
                vi.rabitq,
                probed,
                fetch,
                hydration_limit,
            )
        })())
    }

    /// The exact scores of a quantized probe's shortlist, the one
    /// rescoring path of every kNN over an i8 or RaBitQ column (the default
    /// per-segment probe through [`Self::finish_probe`], and an RRF leg).
    ///
    /// Vectors come from `doc_vectors.bin` through
    /// [`Self::knn_exact_scores_fetching`]: the local file when it is
    /// whole, otherwise its header plus ranged reads of just the
    /// shortlisted vectors via `fetch`. That is how a query node reads them
    /// (it never holds the file whole, #454). Every representative of the
    /// shortlist ([`rescore_shortlist_groups`]) is read, then the other
    /// copies of groups whose representative is in the top `k`: at most
    /// `slots + k * (k - 1)` vectors.
    ///
    /// A shortlisted vector that cannot be read fails the probe
    /// ("exact kNN shortlist unavailable"): the caller reports the segment
    /// as failed (503, or 429 when the request was shed) instead of
    /// returning estimates as if exact (F42). Only
    /// `KOSHA_VECTOR_RESCORE_FACTOR=0` returns estimates, by design.
    ///
    /// `hydration_limit` is this segment's share of the request's byte
    /// ceiling: a shortlist past the factor-sized list is cut back to it
    /// when its upper-bound bytes would not fit.
    #[allow(clippy::too_many_arguments)]
    fn rescore_probed_shortlist(
        &self,
        field: &str,
        query: &[f32],
        k: usize,
        rabitq: bool,
        probed: ProbedCandidates,
        fetch: Option<VectorSpanFetch<'_>>,
        hydration_limit: ShortlistHydrationLimit,
    ) -> Result<(Vec<(u32, f64)>, usize), KoshaError> {
        if self.vector_rescore_factor == 0 {
            if !probed.scored.is_empty() {
                KNN_SCAN_STATS.with(|stats| {
                    if let Some(mut total) = stats.get() {
                        total.unrescored += 1;
                        stats.set(Some(total));
                    }
                });
            }
            return Ok((top_k_by_score_then_id(probed.scored, k), probed.postings));
        }
        let factor_len = k.saturating_mul(self.vector_rescore_factor);
        let mut groups =
            rescore_shortlist_groups(probed.scored, &probed.errors, k, factor_len, rabitq);
        if groups.is_empty() {
            return Ok((Vec::new(), probed.postings));
        }
        if groups.len() > factor_len && hydration_limit.max_bytes != u64::MAX {
            let mut sorted: Vec<u32> = groups.iter().map(|group| group[0].0).collect();
            sorted.sort_unstable();
            let fits = self.local_doc_vectors().is_some_and(|dv| {
                let ranges = dv.field_vector_ranges(field, &sorted);
                // With no cache hits and no per-GET cap, coalescing gives
                // an upper bound on what ranged hydration will charge.
                span_cache::coalesce(ranges, hydration_limit.coalesce_gap)
                    .into_iter()
                    .fold(0u64, |bytes, (start, end)| {
                        bytes.saturating_add(end - start)
                    })
                    <= hydration_limit.max_bytes
            });
            if !fits {
                groups.truncate(factor_len);
            }
        }
        let representatives: Vec<u32> = groups.iter().map(|group| group[0].0).collect();
        let mut exact = self.exact_scores_or_fail(field, query, &representatives, fetch)?;
        // The representatives' order by exact score; copies of the top `k`.
        let mut ranked: Vec<(usize, f64)> = groups
            .iter()
            .enumerate()
            .map(|(i, group)| (i, exact[&group[0].0]))
            .collect();
        ranked.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        let copies: Vec<u32> = ranked
            .iter()
            .take(k)
            .flat_map(|&(i, _)| groups[i][1..].iter().map(|&(id, _)| id))
            .collect();
        if !copies.is_empty() {
            exact.extend(self.exact_scores_or_fail(field, query, &copies, fetch)?);
        }
        let rescored = exact.len();
        KNN_SCAN_STATS.with(|stats| {
            if let Some(mut total) = stats.get() {
                total.rescored += rescored;
                stats.set(Some(total));
            }
        });
        // `exact` is a hash map: its iteration order varies by process, so
        // ties at the `k`-th exact score (duplicate blocks) are broken by id.
        Ok((
            top_k_by_score_then_id(exact.into_iter().collect(), k),
            probed.postings,
        ))
    }

    /// [`Self::knn_exact_scores_fetching`] for `doc_seqs`, all or nothing:
    /// any vector it could not read fails with "exact kNN shortlist
    /// unavailable" and its reason (a fetch that failed or was shed, a span
    /// evicted, a header not hydrated, or a sidecar without the field).
    fn exact_scores_or_fail(
        &self,
        field: &str,
        query: &[f32],
        doc_seqs: &[u32],
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> Result<HashMap<u32, f64>, KoshaError> {
        let read = self.knn_exact_scores_fetching(field, query, doc_seqs, fetch);
        if read.unavailable > 0 {
            return Err(KoshaError::NotFound(format!(
                "{}: exact kNN shortlist unavailable: {} of {} vectors not read ({})",
                self.segment_dir.display(),
                read.unavailable,
                doc_seqs.len(),
                read.reason.as_deref().unwrap_or("unknown"),
            )));
        }
        Ok(read.scores.into_iter().collect())
    }

    /// Why this segment can never rescore `field`'s quantized column
    /// exactly, whatever is fetched: it stores vectors inline (no
    /// `doc_vectors.bin`), or its sidecar holds no `field` vectors (known
    /// once the header is local). `None` when rescoring is possible or
    /// disabled (`KOSHA_VECTOR_RESCORE_FACTOR=0`), and for an f32 column.
    /// A structural fault, not a transient one: a retry cannot fix it.
    pub fn quantized_rescore_unsupported(&self, field: &str) -> Option<String> {
        if self.vector_rescore_factor == 0 {
            return None;
        }
        let quantized = self
            .vector_field(field)
            .ok()
            .flatten()
            .is_some_and(|index| index.is_quantized());
        if !quantized {
            return None;
        }
        if !self.footer.doc_vectors {
            return Some(format!(
                "{}: '{field}' is quantized but its exact vectors are stored inline \
                 (no {DOC_VECTORS_FILE}): kNN cannot rescore its estimates",
                self.segment_dir.display()
            ));
        }
        match self.local_doc_vectors() {
            Some(dv) if !dv.has_field(field) => Some(format!(
                "{}: {DOC_VECTORS_FILE} holds no '{field}' vectors: kNN cannot rescore \
                 its quantized estimates",
                self.segment_dir.display()
            )),
            _ => None,
        }
    }

    /// Exact cosine similarity of `query` with `field`'s full-precision
    /// vector of each of `doc_seqs` (#381), read from `doc_vectors.bin`:
    /// the local file when it is whole, otherwise by ranged reads through
    /// `fetch` into the span cache (one call for every missing span). The
    /// sidecar's header must be local for the ranged path (whole file or
    /// cached header span); it is not fetched here.
    ///
    /// Never fails: a document whose vector cannot be read is counted in
    /// [`ExactRescore::unavailable`] and left out of `scores`, so the caller
    /// can surface that its estimate stands, instead of silently returning
    /// it as final.
    pub fn knn_exact_scores_fetching(
        &self,
        field: &str,
        query: &[f32],
        doc_seqs: &[u32],
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> ExactRescore {
        let metric = self
            .vector_field_metric(field)
            .unwrap_or(DistanceMetric::Cosine);
        self.knn_exact_scores_fetching_for_metric(field, query, doc_seqs, fetch, metric)
    }

    /// [`Self::knn_exact_scores_fetching`] scoring under `metric` (higher is
    /// better: cosine similarity for `Cosine`, `-‖q - v‖²` for
    /// `EuclideanSquared`, and `dot(q, v)` for `DotProduct`, #815).
    pub fn knn_exact_scores_fetching_for_metric(
        &self,
        field: &str,
        query: &[f32],
        doc_seqs: &[u32],
        fetch: Option<VectorSpanFetch<'_>>,
        metric: DistanceMetric,
    ) -> ExactRescore {
        self.knn_exact_scores_fetching_by(field, query, doc_seqs, fetch, |q, v| match metric {
            DistanceMetric::Cosine => kosha_vector_spfresh::cosine_similarity(q, v) as f64,
            DistanceMetric::EuclideanSquared => -(kosha_vector_spfresh::l2_squared(q, v) as f64),
            DistanceMetric::DotProduct => kosha_vector_spfresh::dot(q, v) as f64,
        })
    }

    /// [`Self::knn_exact_scores_fetching`] scoring by squared Euclidean
    /// distance on the raw vectors instead when `euclidean` (#815), as
    /// [`euclidean_score`].
    pub fn knn_exact_scores_fetching_with(
        &self,
        field: &str,
        query: &[f32],
        doc_seqs: &[u32],
        fetch: Option<VectorSpanFetch<'_>>,
        euclidean: bool,
    ) -> ExactRescore {
        self.knn_exact_scores_fetching_by(field, query, doc_seqs, fetch, |q, v| {
            if euclidean {
                euclidean_score(q, v)
            } else {
                kosha_vector_spfresh::cosine_similarity(q, v) as f64
            }
        })
    }

    fn knn_exact_scores_fetching_by(
        &self,
        field: &str,
        query: &[f32],
        doc_seqs: &[u32],
        fetch: Option<VectorSpanFetch<'_>>,
        score: impl Fn(&[f32], &[f32]) -> f64,
    ) -> ExactRescore {
        let mut wanted: Vec<u32> = doc_seqs.to_vec();
        wanted.sort_unstable();
        wanted.dedup();
        let mut out = ExactRescore::default();
        if wanted.is_empty() {
            return out;
        }
        let unavailable = |mut out: ExactRescore, why: String| {
            out.unavailable = wanted.len();
            out.reason = Some(why);
            out
        };
        if !self.footer.doc_vectors {
            return unavailable(
                out,
                format!("segment stores vectors inline, no {DOC_VECTORS_FILE}"),
            );
        }
        let dv = match self.doc_vectors() {
            Ok(dv) => dv,
            Err(e) => return unavailable(out, format!("{DOC_VECTORS_FILE} header: {e}")),
        };
        if !dv.has_field(field) {
            return unavailable(
                out,
                format!("{DOC_VECTORS_FILE} holds no '{field}' vectors"),
            );
        }
        let whole = self.segment_dir.join(DOC_VECTORS_FILE);
        let whole_local =
            fs::metadata(&whole).is_ok_and(|m| m.is_file() && m.len() == dv.file_len());
        let mut exact: HashMap<u32, f64> = HashMap::with_capacity(wanted.len());
        if whole_local {
            let visited = dv.visit_field_vectors(field, &wanted, |doc_seq, v| {
                if v.len() == query.len() {
                    exact.insert(doc_seq, score(query, v));
                }
            });
            if let Err(e) = visited {
                return unavailable(out, format!("{DOC_VECTORS_FILE} read: {e}"));
            }
        } else {
            out.ranged = true;
            // Only `field`'s bytes of each document, fetched as the merged
            // runs of adjacent ones (as exact filtered kNN and the RRF
            // shortlist always fetched them), read back per document.
            let spans: Vec<(u32, (u64, u64))> = wanted
                .iter()
                .filter_map(|&doc_seq| {
                    let range = dv.field_vector_ranges(field, &[doc_seq]).first().copied()?;
                    Some((doc_seq, range))
                })
                .collect();
            // The span cache is listed once before the fetch and once after
            // it, never per candidate: a listing is a `read_dir` plus a stat
            // of every cached span, and the directory grows as rescoring
            // caches spans.
            let mut local = span_cache::SpanIndex::load(&self.segment_dir, DOC_VECTORS_FILE);
            // The reloaded index holds whatever the fetch left only in
            // memory, for as long as the reads below need it.
            let mut _held = None;
            if let Some(fetch) = fetch {
                let missing: Vec<(u64, u64)> = dv
                    .field_vector_ranges(field, &wanted)
                    .into_iter()
                    .filter(|&(start, end)| !local.covers(start, end))
                    .collect();
                if !missing.is_empty() {
                    out.ranged_spans = missing.len();
                    _held = Some(fetch(&self.segment_dir, DOC_VECTORS_FILE, &missing));
                    local = span_cache::SpanIndex::load(&self.segment_dir, DOC_VECTORS_FILE);
                }
            }
            let ranges: Vec<(u64, u64)> = spans.iter().map(|&(_, span)| span).collect();
            let bytes = local.read_many(&ranges);
            for ((doc_seq, (start, end)), buf) in spans.into_iter().zip(bytes) {
                // A span evicted between the listing and the read (its
                // whole file may have been promoted meanwhile): the
                // per-document read checks both. A span never cached is
                // just unavailable, with no further listing.
                let buf = buf.or_else(|| {
                    if !local.covers(start, end) {
                        return None;
                    }
                    span_cache::read_local_range(
                        &self.segment_dir,
                        DOC_VECTORS_FILE,
                        dv.file_len(),
                        start,
                        end - start,
                    )
                });
                let Some(buf) = buf else {
                    continue;
                };
                let v: Vec<f32> = buf
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|b| f32::from_le_bytes(*b))
                    .collect();
                if v.len() == query.len() {
                    exact.insert(doc_seq, score(query, &v));
                }
            }
        }
        out.unavailable = wanted.len() - exact.len();
        if out.unavailable > 0 {
            out.reason = Some(format!(
                "{} of {} vectors not readable from {DOC_VECTORS_FILE}",
                out.unavailable,
                wanted.len()
            ));
        }
        out.scores = exact.into_iter().collect();
        out
    }

    /// Exact kNN over `field`'s column (#204), restricted to `candidates`:
    /// the ascending `doc_seq`s a filter lets through, with deleted
    /// documents already removed (#252).
    ///
    /// Every candidate's vector is scored, so the result is the true top
    /// `k` of the filtered set — no centroid is consulted. Worth it when
    /// the filter passes few documents: probing would otherwise hydrate
    /// postings full of documents the filter throws away, and keep going
    /// outward until it has found `k` that pass.
    ///
    /// Vectors are read from `doc_vectors.bin` (#243) when it holds
    /// `field` and is local — the whole file, or its header with the
    /// candidates' ranges fetched through `fetch` (see
    /// [`Self::knn_exact_from_sidecar`]); otherwise every posting of the
    /// column is hydrated and filtered (the only way to see every vector
    /// of a segment that stores them inline). Scores are the posting
    /// probe's: cosine similarity, which on the sidecar's raw vectors is
    /// the same number the index's unit-normalized copies give.
    ///
    /// `None` when the column has no lazy index here (a legacy flat index
    /// is already scanned exactly by the caller).
    pub fn knn_exact_filtered(
        &self,
        field: &str,
        query: &[f32],
        k: usize,
        candidates: &[u32],
    ) -> Option<Result<ExactKnnResult, KoshaError>> {
        self.knn_exact_filtered_fetching(field, query, k, candidates, None)
    }

    /// [`Self::knn_exact_filtered`] that, when it has to score from the
    /// vector postings, first hands every posting it does not hold
    /// locally to `fetch` in one call (#245, ranged reads).
    pub fn knn_exact_filtered_fetching(
        &self,
        field: &str,
        query: &[f32],
        k: usize,
        candidates: &[u32],
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> Option<Result<ExactKnnResult, KoshaError>> {
        let index = match self.vector_field(field) {
            Ok(index) => index?,
            Err(e) => return Some(Err(e)),
        };
        let vi = index.lazy.as_ref()?;
        if let Err(e) = Self::check_query_dim(vi, field, query) {
            return Some(Err(e));
        }
        if candidates.is_empty() || k == 0 {
            return Some(Ok(ExactKnnResult {
                hits: Vec::new(),
                vectors_scored: 0,
                postings_hydrated: 0,
                source: ExactKnnSource::Sidecar,
            }));
        }
        if let Some(result) = self.knn_exact_from_sidecar(field, query, k, candidates, fetch) {
            return Some(Ok(result));
        }
        // No usable sidecar: every posting, filtered while it is scored.
        let held = self.prefetch_vector_postings(vi, 0..vi.ranges.len(), fetch);
        // A quantized column scores approximately here (it has no exact
        // vectors without the sidecar).
        let mut sink = CandidateSink::new(vi, k);
        let is_candidate = |id: u32| candidates.binary_search(&id).is_ok();
        let lanes = DotLanes::from_env();
        let unit = Self::unit_query(vi, query);
        let probe = Self::probe_query(vi, query);
        let mut scan = PostingScan::new(&self.segment_dir, vi, &probe, Some(&is_candidate));
        for range_idx in 0..vi.ranges.len() {
            let scanned = self.scan_posting(
                &mut scan,
                &held,
                range_idx,
                |v| Self::f32_similarity(vi.metric, lanes, unit.as_deref(), query, v),
                |id, sim, err| sink.push(id, sim, err),
            );
            if let Err(e) = scanned {
                return Some(Err(e));
            }
        }
        let vectors_scored = sink.len();
        let (scored, _) = sink.finish();
        Some(Ok(ExactKnnResult {
            hits: top_k_by_score(scored, k),
            vectors_scored,
            postings_hydrated: vi.ranges.len(),
            source: ExactKnnSource::Postings,
        }))
    }

    /// [`Self::knn_exact_filtered_fetching`]'s sidecar path: every
    /// candidate's `field` vector from `doc_vectors.bin`, scored exactly.
    ///
    /// Read from the whole local file when it is there, otherwise — header
    /// local (whole file or cached header span) — from the candidates'
    /// ranges in the span cache, fetching the missing ones through `fetch`
    /// first. Both read the same bytes and score them with the same
    /// function in the same order, so the hits are identical either way: a
    /// query node need not hold the whole file (as large as the f32 vector
    /// index) to answer exactly.
    ///
    /// `None` sends the caller to the postings: the segment stores vectors
    /// inline, the sidecar holds no `field`, its header is not local, or a
    /// read failed (logged).
    fn knn_exact_from_sidecar(
        &self,
        field: &str,
        query: &[f32],
        k: usize,
        candidates: &[u32],
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> Option<ExactKnnResult> {
        if !self.footer.doc_vectors {
            return None;
        }
        let whole = self.segment_dir.join(DOC_VECTORS_FILE).exists();
        let dv = if whole {
            match self.doc_vectors() {
                Ok(dv) => dv,
                Err(e) => {
                    eprintln!(
                        "WARN: exact kNN could not open {DOC_VECTORS_FILE} of {}: {e} — scoring from vector postings instead",
                        self.segment_dir.display()
                    );
                    return None;
                }
            }
        } else {
            match self.local_doc_vectors() {
                Some(dv) => dv,
                None => {
                    // Rare: the scoring hydration fetches the header for a
                    // filtered kNN (best-effort), so this is a shed or
                    // failed fetch, or a caller without hydration.
                    eprintln!(
                        "WARN: exact kNN on '{field}' in {}: {DOC_VECTORS_FILE} header not local \
                         (not hydrated, or its fetch failed) — scoring all {} vector postings \
                         instead of {} candidate vectors",
                        self.segment_dir.display(),
                        self.vector_field(field)
                            .ok()
                            .flatten()
                            .and_then(|index| index.lazy.as_ref().map(|vi| vi.ranges.len()))
                            .unwrap_or(0),
                        candidates.len()
                    );
                    return None;
                }
            }
        };
        if !dv.has_field(field) {
            return None;
        }
        let metric = self
            .vector_field_metric(field)
            .unwrap_or(DistanceMetric::Cosine);
        if whole {
            return match dv
                .score_field_vectors_topk_with_metric(field, candidates, query, k, metric)
            {
                Ok((hits, vectors_scored)) => Some(ExactKnnResult {
                    hits,
                    vectors_scored,
                    postings_hydrated: 0,
                    source: ExactKnnSource::Sidecar,
                }),
                Err(e) => {
                    eprintln!(
                        "WARN: exact kNN could not read {DOC_VECTORS_FILE} of {} (whole file): {e} — scoring from vector postings instead",
                        self.segment_dir.display(),
                    );
                    None
                }
            };
        }
        let unit_q = (metric == DistanceMetric::Cosine)
            .then(|| unit_query_vector(query))
            .flatten();
        let mut scored: Vec<(u32, f64)> = Vec::with_capacity(candidates.len());
        // A stray vector of another dimension was never indexed (see
        // `SegmentWriter::unindexed_vectors`), so it is not a candidate on
        // the probe path either.
        let score = |doc_seq: u32, v: &[f32]| {
            if v.len() == query.len() {
                let s = match metric {
                    DistanceMetric::Cosine => match unit_q.as_deref() {
                        Some(uq) => cosine_against_unit_query(uq, v),
                        None => 0.0,
                    },
                    DistanceMetric::EuclideanSquared => {
                        -(kosha_vector_spfresh::l2_squared(query, v) as f64)
                    }
                    DistanceMetric::DotProduct => kosha_vector_spfresh::dot(query, v) as f64,
                };
                scored.push((doc_seq, s));
            }
        };
        let ranges = dv.field_vector_ranges(field, candidates);
        let mut spans = span_cache::SpanIndex::load(&self.segment_dir, DOC_VECTORS_FILE);
        let _held = if let Some(fetch) = fetch {
            let missing: Vec<(u64, u64)> = ranges
                .iter()
                .copied()
                .filter(|&(start, end)| !spans.covers(start, end))
                .collect();
            if !missing.is_empty() {
                // Held until the vectors below are read: the reloaded
                // index sees what the fetch left only in memory.
                let _held = fetch(&self.segment_dir, DOC_VECTORS_FILE, &missing);
                spans = span_cache::SpanIndex::load(&self.segment_dir, DOC_VECTORS_FILE);
                Some(_held)
            } else {
                None
            }
        } else {
            None
        };
        let visited = dv.visit_field_vectors_cached(&spans, field, candidates, score);
        match visited {
            Ok(_) => {
                let vectors_scored = scored.len();
                Some(ExactKnnResult {
                    hits: top_k_by_score_then_id(scored, k),
                    vectors_scored,
                    postings_hydrated: 0,
                    source: ExactKnnSource::Sidecar,
                })
            }
            Err(e) => {
                eprintln!(
                    "WARN: exact kNN could not read {DOC_VECTORS_FILE} of {} (cached ranges): {e} — scoring from vector postings instead",
                    self.segment_dir.display(),
                );
                None
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn knn_search_within_lazy(
        &self,
        vi: &LazyVectorIndex,
        query: &[f32],
        k: usize,
        max_distance: f32,
        max_probes: usize,
        accept: Option<KnnAccept<'_>>,
        refill: KnnRefill,
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> Result<(Vec<(u32, f64)>, usize), KoshaError> {
        let probed = self.probe_within_lazy(
            vi,
            query,
            k,
            max_distance,
            max_probes,
            accept,
            refill,
            fetch,
            None,
        )?;
        let postings = probed.postings;
        Ok((self.finish_probe(vi, query, probed, k, fetch)?, postings))
    }

    /// The probe half of [`Self::knn_search_within_lazy`]: every candidate
    /// scored, with its error bound, before any cut or rescoring.
    ///
    /// `planned` is the query layer's ranking of this segment's postings
    /// for the same cutoff and cap (#436). With it the budgeted postings
    /// are read straight off the plan; without it (a direct caller, or a
    /// plan that does not fit this column) they are ranked here, from the
    /// same scores by the same rule.
    #[allow(clippy::too_many_arguments)]
    fn probe_within_lazy(
        &self,
        vi: &LazyVectorIndex,
        query: &[f32],
        k: usize,
        max_distance: f32,
        max_probes: usize,
        accept: Option<KnnAccept<'_>>,
        refill: KnnRefill,
        fetch: Option<VectorSpanFetch<'_>>,
        planned: Option<&KnnSegmentRanking>,
    ) -> Result<ProbedCandidates, KoshaError> {
        // This segment's postings inside the budget, nearest-first (by
        // rank score, not raw centroid distance — see
        // `centroid_lower_bounds`), so the `max_probes` cap keeps the
        // *best* candidates when it bites. `max_distance` is itself a
        // rank cutoff (computed from the same scores across all
        // segments — see `Searcher::knn_plan`), so both sides of the
        // comparison are in the same units.
        let own;
        // Timed only when the segment ranks for itself, so a probe handed
        // its ranking reports exactly zero rather than a timer's overhead.
        let mut rank_nanos = 0;
        let ranking = match planned.filter(|r| r.postings == vi.ranges.len()) {
            Some(planned) => planned,
            None => {
                let mut rank_clock = KNN_SCAN_STATS
                    .with(|stats| stats.get().is_some())
                    .then(std::time::Instant::now);
                own = KnnSegmentRanking::new(
                    Self::centroid_lower_bounds(vi, query),
                    max_distance,
                    max_probes,
                );
                rank_nanos = lap_nanos(&mut rank_clock);
                &own
            }
        };
        let budgeted = ranking.budgeted.len();
        let mut held =
            self.prefetch_vector_postings(vi, ranking.budgeted.iter().map(|&i| i as usize), fetch);

        // Only where the posting ceiling and `theta` are sound: stored radii
        // (older sidecars read them as 0), and a quantized column only when
        // it has error bounds and its shortlist is rescored exactly (every
        // probe rescores it, or fails, unless the factor is `0`).
        let stop_alpha = knn_bound_stop_alpha().filter(|_| {
            vi.version >= RADIUS_AWARE_VECTOR_INDEX_VERSION
                && (!vi.quantized || (vi.rabitq && self.vector_rescore_factor > 0))
        });
        let mut sink = CandidateSink::new(vi, k);
        if stop_alpha.is_some() {
            sink = sink.tracking_kth_lower();
        }
        let lanes = DotLanes::from_env();
        let unit = Self::unit_query(vi, query);
        let similarity =
            |v: &[f32]| Self::f32_similarity(vi.metric, lanes, unit.as_deref(), query, v);
        let probe = Self::probe_query(vi, query);
        let mut scan = PostingScan::new(&self.segment_dir, vi, &probe, accept);
        scan.stats.rank_nanos += rank_nanos;
        // The bound stop needs the running k-th score after every posting,
        // so it scans in order; otherwise the budget may run in parallel.
        let mut probes = if let Some(alpha) = stop_alpha {
            let mut probes = 0usize;
            for &range_idx in &ranking.budgeted {
                if let Some(theta) = sink.kth_lower() {
                    let i = range_idx as usize;
                    if bound_stop_for(
                        vi.metric,
                        theta,
                        vi.centroid(i),
                        unit.as_deref(),
                        query,
                        vi.radii[i],
                        alpha,
                    ) {
                        scan.stats.bound_skips += 1;
                        continue;
                    }
                }
                probes += 1;
                self.scan_posting(
                    &mut scan,
                    &held,
                    range_idx as usize,
                    similarity,
                    |id, sim, err| sink.push(id, sim, err),
                )?;
            }
            probes
        } else {
            self.scan_budgeted_postings(
                &mut scan,
                &held,
                &mut sink,
                &ranking.budgeted,
                &similarity,
            )?;
            budgeted
        };
        // Past the budget. Without a restriction this is where the probe
        // ends. With one, keep going only while the page is still short
        // (see the doc comment on the public wrapper), and, when the
        // restriction is deletes alone, only in a segment the budget
        // reached at all (see `KnnRefill`). Only here is the rest of the
        // segment ranked: most probes never get this far.
        let refills = accept.is_some()
            && sink.len() < k
            && !(refill == KnnRefill::BudgetedSegments && budgeted == 0)
            && budgeted < vi.ranges.len();
        if refills {
            let mut rank_clock = scan.clock();
            // A plan that scored only its candidates (`from_candidates`)
            // left the rest of this segment unscored: score it now, with
            // the function the plan's own scores came from.
            let scored;
            let bounds = match &ranking.bounds {
                Some(bounds) => bounds,
                None => {
                    scored = Self::centroid_lower_bounds(vi, query);
                    &scored
                }
            };
            let ranked = KnnSegmentRanking::rank_all(bounds);
            scan.stats.rank_nanos += lap_nanos(&mut rank_clock);
            for position in budgeted..ranked.len() {
                if sink.len() >= k {
                    break;
                }
                if (position - budgeted) % VECTOR_PREFETCH_CHUNK == 0 {
                    let chunk =
                        &ranked[position..(position + VECTOR_PREFETCH_CHUNK).min(ranked.len())];
                    // Every posting held so far has been scanned.
                    held = self.prefetch_vector_postings(
                        vi,
                        chunk.iter().map(|&(i, _)| i as usize),
                        fetch,
                    );
                }
                probes += 1;
                self.scan_posting(
                    &mut scan,
                    &held,
                    ranked[position].0 as usize,
                    similarity,
                    |id, sim, err| sink.push(id, sim, err),
                )?;
            }
        }
        drop(held);
        let (scored, errors) = sink.finish();
        Ok(ProbedCandidates {
            scored,
            errors,
            postings: probes,
        })
    }

    fn knn_search_lazy(
        &self,
        vi: &LazyVectorIndex,
        query: &[f32],
        k: usize,
        nprobe: usize,
        accept: Option<KnnAccept<'_>>,
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> Result<Vec<(u32, f64)>, KoshaError> {
        // Unit-norm segments: normalize the query once, then every stored
        // comparison is a bare dot product — same cosine scores (clamped
        // identically), none of the per-comparison norms + sqrts.
        let normalized_query: Vec<f32>;
        let query: &[f32] = if vi.unit_norm {
            let mut q = query.to_vec();
            kosha_vector_spfresh::normalize_in_place(&mut q);
            normalized_query = q;
            &normalized_query
        } else {
            query
        };
        let probed = self.probe_nprobe_lazy(vi, query, k, nprobe, accept, fetch)?;
        self.finish_probe(vi, query, probed, k, fetch)
    }

    /// The probe half of [`Self::knn_search_lazy`]. `postings` counts the
    /// postings actually scored. A unit-norm column expects `query`
    /// already unit-normalized (scores are bare dot products).
    fn probe_nprobe_lazy(
        &self,
        vi: &LazyVectorIndex,
        query: &[f32],
        k: usize,
        nprobe: usize,
        accept: Option<KnnAccept<'_>>,
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> Result<ProbedCandidates, KoshaError> {
        // With a restriction, rank every posting so the probe can continue
        // past `nprobe` while the page is still short, as the budgeted
        // variant does.
        let rank = if accept.is_some() {
            vi.ranges.len()
        } else {
            nprobe
        };
        let candidates = if let Some(radii) = vi.selected_radius_quantiles() {
            let alpha = vi.probe_alpha;
            let unit = vi.unit_norm.then_some(query);
            let scores = radii
                .iter()
                .enumerate()
                .map(|(i, &radius)| {
                    Self::centroid_score(vi.metric, vi.centroid(i), unit, query, radius, alpha)
                })
                .collect();
            KnnSegmentRanking::new(scores, f32::INFINITY, rank)
                .budgeted
                .into_iter()
                .map(|i| i as usize)
                .collect()
        } else if vi.dim == 0 {
            // A zero-dimension column (no writer produces one, but the
            // parsers accept it) has a centroid per posting and nothing in
            // the matrix to tell them apart by: rank the empty rows.
            let rows = vec![Vec::new(); vi.ranges.len()];
            match vi.metric {
                DistanceMetric::EuclideanSquared => {
                    kosha_vector_spfresh::nearest_centroids_l2(&rows, query, rank)
                }
                DistanceMetric::DotProduct => {
                    kosha_vector_spfresh::nearest_centroids_dot(&rows, query, rank)
                }
                DistanceMetric::Cosine if vi.unit_norm => {
                    kosha_vector_spfresh::nearest_centroids_dot(&rows, query, rank)
                }
                DistanceMetric::Cosine => {
                    kosha_vector_spfresh::nearest_centroids(&rows, query, rank)
                }
            }
        } else {
            match vi.metric {
                DistanceMetric::EuclideanSquared => {
                    kosha_vector_spfresh::nearest_centroids_l2_rows(
                        &vi.centroids,
                        vi.dim,
                        query,
                        rank,
                    )
                }
                DistanceMetric::DotProduct => kosha_vector_spfresh::nearest_centroids_dot_rows(
                    &vi.centroids,
                    vi.dim,
                    query,
                    rank,
                ),
                DistanceMetric::Cosine if vi.unit_norm => {
                    kosha_vector_spfresh::nearest_centroids_dot_rows(
                        &vi.centroids,
                        vi.dim,
                        query,
                        rank,
                    )
                }
                DistanceMetric::Cosine => {
                    kosha_vector_spfresh::nearest_centroids_rows(&vi.centroids, vi.dim, query, rank)
                }
            }
        };
        let budgeted = nprobe.min(candidates.len());
        let mut held =
            self.prefetch_vector_postings(vi, candidates[..budgeted].iter().copied(), fetch);
        let mut sink = CandidateSink::new(vi, k);
        // `query` is already unit-normalized for every unit-norm cosine column
        // and raw for non-cosine columns.
        let probe = Self::probe_query(vi, query);
        let mut scan = PostingScan::new(&self.segment_dir, vi, &probe, accept);
        let mut postings = 0usize;
        let lanes = DotLanes::from_env();
        let unit = vi.unit_norm.then_some(query);
        for (position, &range_idx) in candidates.iter().enumerate() {
            if position >= nprobe && sink.len() >= k {
                break;
            }
            if position >= budgeted && (position - budgeted) % VECTOR_PREFETCH_CHUNK == 0 {
                let chunk =
                    &candidates[position..(position + VECTOR_PREFETCH_CHUNK).min(candidates.len())];
                // Every posting held so far has been scanned.
                held = self.prefetch_vector_postings(vi, chunk.iter().copied(), fetch);
            }
            postings += 1;
            self.scan_posting(
                &mut scan,
                &held,
                range_idx,
                |v| Self::f32_similarity(vi.metric, lanes, unit, query, v),
                |id, sim, err| sink.push(id, sim, err),
            )?;
        }
        drop(held);
        let (scored, errors) = sink.finish();
        Ok(ProbedCandidates {
            scored,
            errors,
            postings,
        })
    }

    /// `query` prepared for scoring `vi`'s postings: unit-normalized when
    /// `vi` is a unit-norm cosine quantized column, raw for non-cosine
    /// quantized columns (`euclidean_squared`, `dot_product`), plus the
    /// rotated lookup table for a RaBitQ column (see [`rabitq_query_for`]).
    fn probe_query<'q>(vi: &LazyVectorIndex, query: &'q [f32]) -> ProbeQuery<'q> {
        let unit = if vi.quantized && vi.unit_norm {
            let mut q = query.to_vec();
            kosha_vector_spfresh::normalize_in_place(&mut q);
            std::borrow::Cow::Owned(q)
        } else {
            std::borrow::Cow::Borrowed(query)
        };
        let query_norm_sq = if vi.quantized && vi.metric == DistanceMetric::EuclideanSquared {
            kosha_vector_spfresh::dot(&unit, &unit)
        } else {
            0.0
        };
        // A query of another dimension scores nothing here, as the f32
        // paths' dimension checks would have it.
        let rabitq =
            (vi.rabitq && unit.len() == vi.dim).then(|| rabitq_query_for(&unit, vi.unit_norm));
        let i8_error_per_scale = if vi.quantized && !vi.rabitq {
            i8_error_per_scale(&unit)
        } else {
            0.0
        };
        ProbeQuery {
            metric: vi.metric,
            unit,
            query_norm_sq,
            rabitq,
            i8_error_per_scale,
        }
    }

    /// The probe's top `k` of `scored`, best first.
    ///
    /// An f32 column's scores are exact: sort and cut, as always. An i8 or
    /// RaBitQ column's are approximate, so its shortlist is rescored with
    /// full-precision vectors from `doc_vectors.bin` before the cut, by
    /// [`Self::rescore_probed_shortlist`] (whole local file, or ranged
    /// reads via `fetch`), and fails if any of them cannot be read. Only
    /// a factor of `0` keeps the quantized scores.
    ///
    /// A RaBitQ column's shortlist grows to as many candidates as its error
    /// bounds (`errors[i]`, parallel to `scored`) cannot rule out of the
    /// top `k` — upper bound at or above the `k`-th best lower bound —
    /// taken best-estimate first and capped at [`RABITQ_SHORTLIST_CAP`]
    /// times the factor-sized list.
    fn finish_probe(
        &self,
        vi: &LazyVectorIndex,
        query: &[f32],
        probed: ProbedCandidates,
        k: usize,
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> Result<Vec<(u32, f64)>, KoshaError> {
        let (Some(field), true) = (vi.field.as_deref(), vi.quantized) else {
            let mut scored = probed.scored;
            scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
            scored.truncate(k);
            return Ok(scored);
        };
        self.rescore_probed_shortlist(
            field,
            query,
            k,
            vi.rabitq,
            probed,
            fetch,
            ShortlistHydrationLimit::UNLIMITED,
        )
        .map(|(hits, _)| hits)
    }

    /// The segment's filter columns, parsed on first use (see
    /// [`LazyFilters`]); an unreadable store logs and reads as empty, so
    /// only tests use it. Search and admin paths use the fallible
    /// [`Self::filter_store_for`] / [`Self::try_filter_store`].
    #[cfg(test)]
    fn filter_store(&self) -> Arc<FilterStore> {
        self.try_filter_store().unwrap_or_else(|e| {
            eprintln!(
                "ERROR: filter columns of {} unreadable: {e}",
                self.segment_dir.display()
            );
            Arc::new(FilterStore::default())
        })
    }

    /// Every filter column of the segment. A damaged (#244) or not-local
    /// filter file is an error, never an empty store, so the request fails
    /// closed.
    pub fn try_filter_store(&self) -> Result<Arc<FilterStore>, KoshaError> {
        self.filters.store_for(None)
    }

    /// The compatibility store with at least the columns named in
    /// `fields` (#244) — see `SearchQuery::filter_column_fields`. On a
    /// columnar segment this reads only those columns, which is all a
    /// query node hydrated for the query, and builds a store the reader
    /// does not keep; a legacy segment returns all of `filters.bin`.
    pub fn filter_store_for(
        &self,
        fields: &std::collections::BTreeSet<String>,
    ) -> Result<Arc<FilterStore>, KoshaError> {
        self.filters.store_for(Some(fields))
    }

    /// How many times a row-shaped [`FilterStore`] was built from this
    /// columnar segment's columns ([`Self::filter_store_for`] /
    /// [`Self::try_filter_store`]); `0` for a legacy segment. No query path
    /// builds one (OS5): each costs ~35-50 B per entry of every column it
    /// names. Diagnostics and tests, so a new caller is visible.
    pub fn columnar_row_store_builds(&self) -> u64 {
        self.filters.state.lock().unwrap().columnar_row_store_builds
    }

    /// One filter column, decoded on first use and cached (#244). Works on
    /// both formats: a legacy segment builds it from `filters.bin`.
    /// `Ok(None)` when the segment has no such column. `Err` when its file
    /// is not local (never cached, so a later call sees it once hydrated)
    /// or is present but damaged.
    pub fn filter_column(
        &self,
        field: &str,
        kind: kosha_core::FilterColumnKind,
    ) -> Result<Option<Arc<filter_columns::FilterColumn>>, KoshaError> {
        self.filters.column(field, kind)
    }

    /// Fast columnar lookup of a single condition field across a batch of
    /// `doc_seq`s without decompressing `doc_store.bin` or `doc_vectors.bin`.
    ///
    /// Returns `Ok(Some(values))` (aligned with `doc_seqs`) when this segment
    /// has columnar filters and `field` can be answered authoritatively from
    /// one column:
    /// - an `Integer` or `Float` column (when `field` has no other filter column
    ///   kind in this segment), or
    /// - a `String` column when `field` has no other filter column kind and
    ///   is not a truncated `Text` field (either `text_filter_ignore_above` is
    ///   unset, or the segment's per-field inverted index proves `field` is
    ///   not a `Text` field).
    ///
    /// Returns `Ok(None)` when callers should fall back to `page_doc_record`
    /// (legacy segment, mixed field types, or a potentially truncated text
    /// field).
    pub fn condition_field_values(
        &self,
        field: &str,
        doc_seqs: &[u32],
    ) -> Result<Option<Vec<Option<Field>>>, KoshaError> {
        let Some(cols) = self.footer.filter_columns.as_ref() else {
            return Ok(None);
        };
        let mut matching = cols.iter().filter(|c| c.name == field);
        let Some(first) = matching.next() else {
            // No filter column for `field`: could be a store-only, vector,
            // or unindexed text field — fall back to doc_store.
            return Ok(None);
        };
        if matching.next().is_some() {
            // Mixed types across documents in this segment — fall back so
            // last-field ordering in the document is preserved verbatim.
            return Ok(None);
        }
        if first.kind == kosha_core::FilterColumnKind::String
            && self.footer.text_filter_ignore_above.is_some()
        {
            // A `Text` field longer than `ignore_above` is omitted from its
            // string filter column. If `field_index` is present and does not
            // list `field` as a text field, the column is authoritative;
            // otherwise fall back for docs missing from the column.
            let is_known_non_text = self
                .footer
                .field_index
                .as_ref()
                .is_some_and(|fi| !fi.fields.contains_key(field));
            if !is_known_non_text {
                let Some(col) = self.filter_column(field, first.kind)? else {
                    return Ok(None);
                };
                if let filter_columns::FilterColumn::String(sc) = col.as_ref() {
                    let mut out = Vec::with_capacity(doc_seqs.len());
                    for &seq in doc_seqs {
                        let Some(v) = sc.value_for_doc(seq) else {
                            // Could be truncated text rather than truly missing.
                            return Ok(None);
                        };
                        out.push(Some(Field::keyword(field, v)));
                    }
                    return Ok(Some(out));
                }
                return Ok(None);
            }
        }
        let Some(col) = self.filter_column(field, first.kind)? else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(doc_seqs.len());
        match col.as_ref() {
            filter_columns::FilterColumn::String(sc) => {
                for &seq in doc_seqs {
                    out.push(sc.value_for_doc(seq).map(|v| Field::keyword(field, v)));
                }
            }
            filter_columns::FilterColumn::Integer(ic) => {
                for &seq in doc_seqs {
                    out.push(ic.value_for_doc(seq).map(|v| Field::integer(field, v)));
                }
            }
            filter_columns::FilterColumn::Float(fc) => {
                for &seq in doc_seqs {
                    out.push(fc.value_for_doc(seq).map(|v| Field::float_val(field, v)));
                }
            }
        }
        Ok(Some(out))
    }

    /// The documents of this segment that pass `clause` (#244).
    ///
    /// The one entry point for search and delete-by-query. A columnar
    /// segment answers from its columns — dictionary lookups and term
    /// bitmaps, zone-map-pruned numeric scans, presence bitmaps (see
    /// [`filter_eval`]) — reading only the columns the clause names. A
    /// legacy `filters.bin` segment keeps the row scan of
    /// [`kosha_core::evaluate_filter`]. Both return the same set; a damaged
    /// column fails the call instead of matching nothing.
    ///
    /// A clause holding `contains_tokens` / `contains_token_sequence` is
    /// answered from this segment's postings instead (see
    /// [`token_filter`]); the clauses around it still read the columns.
    pub fn evaluate_filter(&self, clause: &FilterClause) -> Result<DocSet, KoshaError> {
        if clause.has_token_clause() {
            return self.evaluate_token_filter(clause);
        }
        self.evaluate_plain_filter(clause)
    }

    /// [`Self::evaluate_filter`] for a clause with no token clause in it.
    fn evaluate_plain_filter(&self, clause: &FilterClause) -> Result<DocSet, KoshaError> {
        if self.has_filter_columns() {
            filter_eval::check_filter_columns(clause, self)?;
            return filter_eval::evaluate_filter_columns(clause, self, self.doc_count());
        }
        let mut fields = std::collections::BTreeSet::new();
        clause.for_each_field(&mut |f| {
            fields.insert(f.to_string());
            fields.insert(kosha_core::base_field_name(f).to_string());
        });
        let store = self.filter_store_for(&fields)?;
        kosha_core::check_filter(clause, &store).map_err(KoshaError::InvalidQuery)?;
        Ok(kosha_core::evaluate_filter(
            clause,
            &store,
            self.doc_count(),
        ))
    }

    /// Whether this segment stores filter values in the columnar format.
    pub fn has_filter_columns(&self) -> bool {
        self.footer.filter_columns.is_some()
    }

    pub fn footer(&self) -> &Footer {
        &self.footer
    }
    /// The segment's on-disk directory (`{data_dir}/{namespace}/{segment_id}`).
    /// Used by the query path to identify which segments hold the materialize
    /// page hits, so `doc_store.bin` can be fetched on demand for just those
    /// segments instead of being hydrated for the whole manifest up front —
    /// see `Searcher::search_with_doc_store_hydrator`.
    pub fn segment_dir(&self) -> &Path {
        &self.segment_dir
    }
    pub fn doc_count(&self) -> u32 {
        self.footer.doc_count
    }
    /// Whether this segment's per-term postings lists are guaranteed to be
    /// sorted by ascending `doc_id` (doc_seq). True for every format the
    /// current `SegmentWriter` emits (inline-lazy v2 and split v3/v4 —
    /// postings are written in insertion order, and varint-delta encoding
    /// *requires* ascending ids). False for legacy v1 `Eager` segments,
    /// whose postings are parsed from an external stream with no ordering
    /// validation — order-sensitive algorithms (the WAND leapfrog join)
    /// must fall back to order-agnostic paths for those.
    pub fn has_ordered_postings(&self) -> bool {
        !matches!(self.inverted_loaded().ok(), Some(InvertedAccess::Eager(_)))
    }
    pub fn avg_field_length(&self) -> f64 {
        self.footer.avg_field_length
    }
    pub fn bm25_params(&self) -> &Bm25Params {
        &self.footer.bm25_params
    }

    /// Whether `term` (combined term, per-field term, or per-field norms key)
    /// can exist in this segment according to its immutable footer.
    ///
    /// Hydration (`ensure_query_dict_and_postings`) skips fetching dictionary
    /// blocks and posting spans for terms rejected here; short-circuiting on
    /// the same predicate before touching `SplitToc::Blocked` guarantees a
    /// bloom- or field-index-pruned term on a multi-term OR query never probes
    /// an unfetched dictionary block and trips `blob_read_failure`.
    #[inline]
    fn term_may_exist(&self, term: &str) -> bool {
        kosha_core::fields::term_may_exist_in_footer(term, &self.footer)
    }

    /// Postings for one term, as a slice-deref handle (see [`PostingsRef`]):
    /// legacy (v1) segments lend a borrow into their parsed map; v2 segments
    /// hand out a shared `Arc` of the on-demand decode, served from a small
    /// per-segment LRU when the term was queried recently (see
    /// [`PostingsCache`]). Call once per term per query and hold the
    /// result — don't re-fetch per document.
    pub fn postings(&self, term: &str) -> Option<PostingsRef<'_>> {
        if !self.term_may_exist(term) {
            return None;
        }
        self.inverted_loaded().ok()?.postings(term)
    }

    /// Read a term without reporting a v8 read failure on the shared reader.
    pub fn read_postings(&self, term: &str) -> Result<Option<PostingsRef<'_>>, KoshaError> {
        if !self.term_may_exist(term) {
            return Ok(None);
        }
        let inverted = self.inverted_loaded()?;
        if let InvertedAccess::Split(index) = inverted {
            if index.is_tiered() {
                return match index.lookup_term(term) {
                    inverted_prefix::BlockLookup::Found(entry) => index
                        .postings_for_entry(term, &entry)
                        .map(PostingsRef::Shared)
                        .ok_or_else(|| {
                            KoshaError::CorruptSegment(format!(
                                "segment {:?}: posting blob unreadable for {term:?} (evicted or corrupt) — retry after rehydration",
                                self.segment_dir
                            ))
                        })
                        .map(Some),
                    inverted_prefix::BlockLookup::Absent => Ok(None),
                    inverted_prefix::BlockLookup::Unavailable => Err(KoshaError::CorruptSegment(format!(
                        "segment {:?}: dictionary block unreadable for {term:?} (evicted or corrupt) — retry after rehydration",
                        self.segment_dir
                    ))),
                };
            }
        }
        Ok(inverted.postings(term))
    }

    /// Batch read with the same per-call v8 failure semantics as `read_postings`.
    pub fn read_postings_for_terms<'a>(
        &'a self,
        terms: &'a [String],
    ) -> Result<Vec<(&'a str, PostingsRef<'a>)>, KoshaError> {
        if !self.is_tiered() {
            return Ok(self.postings_for_terms(terms));
        }
        terms
            .iter()
            .filter_map(|term| {
                self.read_postings(term)
                    .transpose()
                    .map(|p| p.map(|p| (term.as_str(), p)))
            })
            .collect()
    }

    /// Fetch postings for a batch of terms. Split-postings segments group
    /// the batch by posting shard so wildcard expansions read/decompress
    /// each shard once instead of once per matching term.
    pub fn postings_for_terms<'a>(
        &'a self,
        terms: &'a [String],
    ) -> Vec<(&'a str, PostingsRef<'a>)> {
        match self.inverted_loaded() {
            Ok(inv) => inv.postings_for_terms(terms, |term| self.term_may_exist(term)),
            Err(_) => Vec::new(),
        }
    }

    /// Postings for the BM25/WAND scoring pass: `(doc_id, tf)` only. On v5
    /// (skip-split) segments this never decodes positions and hands the
    /// scorer per-block skip summaries (upper-bound inputs + last doc ids)
    /// so pruned or galloped-over blocks are never varint-decoded at all;
    /// on older formats it degrades to the classic full decode.
    /// Drain the split index's "a TOC-present term's posting blob failed to
    /// read" flag. Queries must check this after fetching postings and
    /// surface an error: silently omitting an unreadable term returns
    /// wrong results that look like normal non-matches (the PR #83
    /// failure class — this is what makes presence caching safe against
    /// disk-cache eviction races). Inline formats never flag.
    pub fn take_blob_read_failure(&self) -> bool {
        match self.inverted.get() {
            Some(InvertedAccess::Split(split)) => split.take_blob_read_failure(),
            _ => false,
        }
    }

    /// Peek at whether a blob or blocked-dictionary read failure is pending
    /// without clearing the flag (so a subsequent scoring pass still drains it).
    pub fn has_blob_read_failure(&self) -> bool {
        match self.inverted.get() {
            Some(InvertedAccess::Split(split)) => split.has_blob_read_failure(),
            _ => false,
        }
    }

    /// Whether this segment's inverted index uses split posting-blob shards
    /// (v3+), answered from the already-open TOC without re-reading disk.
    pub fn is_split_inverted(&self) -> bool {
        matches!(self.inverted_loaded().ok(), Some(InvertedAccess::Split(_)))
    }

    /// Posting-blob shard count from the already-open split TOC, or `None`
    /// for non-split segments.
    pub fn posting_blob_shard_count(&self) -> Option<usize> {
        match self.inverted_loaded().ok()? {
            InvertedAccess::Split(split) => Some(split.shard_count()),
            _ => None,
        }
    }

    /// Whether this segment's inverted index uses the v9 blocked dictionary
    /// + sparse prefix index.
    pub fn is_blocked_inverted(&self) -> bool {
        matches!(
            self.inverted_loaded().ok(),
            Some(InvertedAccess::Split(split)) if split.is_blocked()
        )
    }

    /// Dictionary block byte ranges in `inverted.idx` covering `terms` from
    /// the already-open sparse prefix index (zero disk I/O), or `None` for
    /// non-blocked segments. Terms proven absent by this segment's footer
    /// (`term_bloom` / `field_index`) are skipped.
    pub fn dict_block_spans(&self, terms: &[String]) -> Option<Vec<DictBlockSpan>> {
        match self.inverted_loaded().ok()? {
            InvertedAccess::Split(split) => {
                if terms.iter().all(|t| self.term_may_exist(t)) {
                    split.dict_block_spans(terms)
                } else {
                    let filtered: Vec<String> = terms
                        .iter()
                        .filter(|t| self.term_may_exist(t))
                        .cloned()
                        .collect();
                    split.dict_block_spans(&filtered)
                }
            }
            _ => None,
        }
    }

    /// TOC spans of `terms` from the already-open split inverted index,
    /// avoiding a disk read and zstd decompress of `inverted.idx`. `None` for
    /// non-split segments; `Some(Err(..))` if a blocked segment's covering
    /// dictionary block is not local yet. Terms proven absent by this segment's
    /// footer (`term_bloom` / `field_index`) are skipped.
    pub fn posting_term_spans(
        &self,
        terms: &[String],
    ) -> Option<Result<Vec<TermSpan>, KoshaError>> {
        match self.inverted_loaded().ok()? {
            InvertedAccess::Split(split) => {
                if terms.iter().all(|t| self.term_may_exist(t)) {
                    Some(split.term_spans(terms))
                } else {
                    let filtered: Vec<String> = terms
                        .iter()
                        .filter(|t| self.term_may_exist(t))
                        .cloned()
                        .collect();
                    Some(split.term_spans(&filtered))
                }
            }
            _ => None,
        }
    }

    /// On-disk span length of `term`'s postings, from the TOC this reader
    /// already holds: split (v3+) segments only, `None` otherwise or when
    /// the term is absent. Read-only metadata for offline analysis tools
    /// (research #387); the query path does not use it.
    pub fn posting_span_len(&self, term: &str) -> Option<u64> {
        if !self.term_may_exist(term) {
            return None;
        }
        match self.inverted_loaded().ok()? {
            InvertedAccess::Split(split) => match split.lookup_term(term) {
                inverted_prefix::BlockLookup::Found(e) => Some(e.postings_len as u64),
                _ => None,
            },
            _ => None,
        }
    }

    pub fn scoring_postings_for_terms<'a>(
        &'a self,
        terms: &'a [String],
    ) -> Vec<(&'a str, ScoringPostingsRef<'a>)> {
        let blocked = match self.inverted_loaded().ok() {
            Some(InvertedAccess::Split(split)) if !split.is_tiered() => {
                split.scoring_postings_for_terms(terms, |term| self.term_may_exist(term))
            }
            _ => None,
        };
        if let Some(blocked) = blocked {
            return blocked
                .into_iter()
                .map(|(t, b)| (t, ScoringPostingsRef::Blocked(b)))
                .collect();
        }
        self.postings_for_terms(terms)
            .into_iter()
            .map(|(t, p)| (t, ScoringPostingsRef::Decoded(p)))
            .collect()
    }

    pub fn read_scoring_postings_for_terms<'a>(
        &'a self,
        terms: &'a [String],
    ) -> Result<Vec<(&'a str, ScoringPostingsRef<'a>)>, KoshaError> {
        if !self.is_tiered() {
            return Ok(self.scoring_postings_for_terms(terms));
        }
        Ok(self
            .read_postings_for_terms(terms)?
            .into_iter()
            .map(|(term, postings)| (term, ScoringPostingsRef::Decoded(postings)))
            .collect())
    }

    pub fn is_tiered(&self) -> bool {
        matches!(
            self.inverted.get(),
            Some(InvertedAccess::Split(index)) if index.is_tiered()
        )
    }

    /// The head plus full document frequency and the tail's (dl, tf) frontier.
    pub fn tier_head(&self, term: &str) -> Result<Option<TierHead<'_>>, KoshaError> {
        let InvertedAccess::Split(index) = self.inverted_loaded()? else {
            return Ok(None);
        };
        let (Some(terms), Some(i)) = (index.monolithic_tier_terms(), index.monolithic_find(term))
        else {
            return Ok(None);
        };
        let tier = &terms[i];
        let (postings, _) = index.decode_head(i).ok_or_else(|| {
            KoshaError::CorruptSegment(format!(
                "{}: unreadable head for {term:?}",
                self.segment_dir.display()
            ))
        })?;
        let count = postings.len();
        if count == 0
            || count > tier.df as usize
            || (count == tier.df as usize) != tier.frontier.is_empty()
            || postings.iter().any(|p| p.doc_id >= self.doc_count())
            || postings.windows(2).any(|p| p[0].doc_id >= p[1].doc_id)
        {
            return Err(KoshaError::CorruptSegment(format!(
                "invalid tier head for {term:?}"
            )));
        }
        Ok(Some(TierHead {
            postings,
            df: tier.df,
            frontier: &tier.frontier,
        }))
    }

    /// Hold missing tail spans for a full-postings read. The callback is the
    /// same ranged cache used by vector postings; full files already local
    /// to the segment need no callback.
    pub fn fetch_tier_tails<'a>(
        &self,
        terms: impl IntoIterator<Item = &'a str>,
        fetch: Option<VectorSpanFetch<'_>>,
    ) -> span_cache::SpanHolds {
        let (Ok(InvertedAccess::Split(index)), Some(fetch)) = (self.inverted_loaded(), fetch)
        else {
            return span_cache::SpanHolds::new();
        };
        let Some(metadata) = index.monolithic_tier_terms() else {
            return span_cache::SpanHolds::new();
        };
        let local_len = fs::metadata(self.segment_dir.join(TIER_TAIL_FILE)).map_or(0, |m| m.len());
        let mut ranges: Vec<_> = terms
            .into_iter()
            .filter_map(|term| {
                let entry = &metadata[index.monolithic_find(term)?];
                (entry.tail_end > entry.tail_start && entry.tail_end > local_len)
                    .then_some((entry.tail_start, entry.tail_end))
            })
            .collect();
        ranges.sort_unstable();
        ranges.dedup();
        if ranges.is_empty() {
            span_cache::SpanHolds::new()
        } else {
            fetch(&self.segment_dir, TIER_TAIL_FILE, &ranges)
        }
    }

    /// Document frequency of each of `terms` that this segment contains,
    /// for namespace-level BM25 statistics (issue #246). Goes through the
    /// same scoring-postings fetch the scoring pass uses, so on v5 segments
    /// only the term's span header is decoded and on older formats the
    /// decode lands in the postings cache the scoring pass then hits.
    /// `None` when a TOC-present term's posting blob could not be read —
    /// a partial answer would silently understate `df`.
    pub fn doc_frequencies(&self, terms: &[String]) -> Option<Vec<(String, u32)>> {
        if let Ok(InvertedAccess::Split(index)) = self.inverted_loaded() {
            if let Some(tier) = index.monolithic_tier_terms() {
                return Some(
                    terms
                        .iter()
                        .filter_map(|term| {
                            Some((term.clone(), tier[index.monolithic_find(term)?].df))
                        })
                        .collect(),
                );
            }
        }
        let dfs: Vec<(String, u32)> = self
            .scoring_postings_for_terms(terms)
            .into_iter()
            .map(|(term, postings)| {
                (
                    term.to_string(),
                    u32::try_from(postings.doc_count()).unwrap_or(u32::MAX),
                )
            })
            .collect();
        if self.take_blob_read_failure() {
            return None;
        }
        Some(dfs)
    }

    /// Zero-I/O: `doc_id` + `field_length` for one document, without
    /// touching its full field content on disk. This is all BM25 scoring
    /// and default/`_id` sorting ever need — see `DocMetaRef`.
    pub fn doc_meta(&self, doc_seq: u32) -> Option<DocMetaRef<'_>> {
        match self.doc_store_loaded().ok()? {
            DocStoreAccess::Eager(records) => records.get(doc_seq as usize).map(|r| DocMetaRef {
                doc_id: &r.doc_id.0,
                doc_seq: r.doc_seq,
                field_length: r.field_length,
            }),
            DocStoreAccess::Lazy { index, .. } => {
                let entry = index.entries.get(doc_seq as usize)?;
                Some(DocMetaRef {
                    doc_id: index.id(doc_seq as usize)?,
                    doc_seq,
                    field_length: entry.field_length,
                })
            }
        }
    }

    /// On-demand: the document's full field content (`content` text + all
    /// metadata). Reads and parses only this one document's byte span from
    /// disk for `Lazy` segments — use only for documents actually being
    /// materialized into a response, not during scoring.
    pub fn doc_record_full(&self, doc_seq: u32) -> Result<Option<DocRecord>, KoshaError> {
        self.page_doc_record(doc_seq, true, &mut PageSpans::default())
    }

    /// [`Self::doc_record_full`] for one document of a result page:
    /// span-cache listings are kept in `spans` across the page's documents
    /// of this segment (one listing per file per page, not per document),
    /// and with `vectors` false the sidecar vectors are not read at all —
    /// their `Vector` fields stay empty placeholders, for a page whose
    /// `_source` returns none of them (see [`Self::page_reads_doc_vectors`]).
    pub fn page_doc_record(
        &self,
        doc_seq: u32,
        vectors: bool,
        spans: &mut PageSpans,
    ) -> Result<Option<DocRecord>, KoshaError> {
        let mut record = self.doc_record_stored_reusing(doc_seq, &mut spans.doc_store)?;
        if let Some(record) = record.as_mut().filter(|_| vectors) {
            for (index, vector) in self.sidecar_vectors_reusing(record, &mut spans.doc_vectors)? {
                record.fields[index].value = serde_json::to_string(&vector)?;
            }
        }
        Ok(record)
    }

    /// Whether a result page returning the fields `returns` keeps needs this
    /// segment's sidecar vectors: some `Vector` field it stores in
    /// `doc_vectors.bin` is returned. Only single-vector fields go there,
    /// each with a column in the footer (a bag stays inline), so the
    /// footer's column names cover the sidecar's; a legacy footer that
    /// lists none cannot say, so it reads them. `false` without a sidecar.
    pub fn page_reads_doc_vectors(&self, returns: impl Fn(&str) -> bool) -> bool {
        self.footer.doc_vectors
            && self
                .footer
                .vector_fields
                .as_ref()
                .is_none_or(|cols| cols.iter().any(|c| returns(&c.name)))
    }

    /// The record as stored in `doc_store.bin`, vector placeholders and all.
    fn doc_record_stored(&self, doc_seq: u32) -> Result<Option<DocRecord>, KoshaError> {
        self.doc_record_stored_reusing(doc_seq, &mut None)
    }

    /// [`Self::doc_record_stored`] keeping the span listing in `spans`.
    fn doc_record_stored_reusing(
        &self,
        doc_seq: u32,
        spans: &mut Option<span_cache::SpanIndex>,
    ) -> Result<Option<DocRecord>, KoshaError> {
        match self.doc_store_loaded()? {
            DocStoreAccess::Eager(records) => Ok(records.get(doc_seq as usize).cloned()),
            DocStoreAccess::Lazy {
                doc_store_path,
                index,
                decoder,
            } => {
                let Some(entry) = index.entries.get(doc_seq as usize) else {
                    return Ok(None);
                };
                // The whole file when it is complete, else the sparse span
                // cache (#245). Neither → the plain read below, which fails
                // with the same IO error as before spans existed.
                let buf = match span_cache::read_local_range_reusing(
                    &self.segment_dir,
                    DOC_STORE_FILE,
                    index.complete_len(),
                    entry.offset,
                    entry.length as u64,
                    spans,
                ) {
                    Some(buf) => buf,
                    None => {
                        let mut file = fs::File::open(doc_store_path)?;
                        file.seek(SeekFrom::Start(entry.offset))?;
                        let mut buf = vec![0u8; entry.length as usize];
                        file.read_exact(&mut buf)?;
                        buf
                    }
                };
                parse_stored_doc_record(decoder.as_deref(), &buf, doc_seq).map(Some)
            }
        }
    }

    /// The document's exact byte span within `doc_store.bin`, from the
    /// offsets sidecar — `None` for out-of-range `doc_seq` or `Eager`
    /// (legacy) segments, whose records are already fully resident. This is
    /// what lets a remote store serve one document with a ranged read of
    /// `length` bytes instead of shipping the whole doc store.
    pub fn doc_span(&self, doc_seq: u32) -> Option<(u64, u32)> {
        match self.doc_store_loaded().ok()? {
            DocStoreAccess::Eager(_) => None,
            DocStoreAccess::Lazy { index, .. } => {
                let entry = index.entries.get(doc_seq as usize)?;
                Some((entry.offset, entry.length))
            }
        }
    }

    /// Whether `doc_record_full` can be served without any remote fetch:
    /// `Eager` segments hold every record in memory; `Lazy` segments need
    /// `doc_store.bin` present on local disk.
    pub fn has_local_doc_store(&self) -> bool {
        // A sidecar segment also needs `doc_vectors.bin` to produce complete
        // records (#243).
        if self.footer.doc_vectors
            && !std::fs::metadata(self.segment_dir.join(DOC_VECTORS_FILE))
                .is_ok_and(|m| m.len() > 0)
        {
            return false;
        }
        match self.doc_store_loaded().ok() {
            Some(DocStoreAccess::Eager(_)) => true,
            Some(DocStoreAccess::Lazy {
                doc_store_path,
                index,
                ..
            }) => {
                // Existence alone is not enough: an interrupted hydration
                // write can leave a zero-byte or truncated `doc_store.bin`
                // on disk, and treating it as present makes every
                // materialize of a doc past the truncation point fail
                // ("failed to fill whole buffer") forever. The offsets
                // sidecar knows the exact expected file size — the last
                // record's end — so validate against it.
                let expected = index.complete_len();
                std::fs::metadata(doc_store_path)
                    .map(|m| m.len() >= expected && m.len() > 0)
                    .unwrap_or(false)
            }
            None => false,
        }
    }

    /// Whether `doc_record_full(doc_seq)` can be served from local disk —
    /// the whole doc store (see [`Self::has_local_doc_store`]), or this
    /// document's spans in the sparse span cache (#245): its record bytes
    /// and, for a sidecar segment, the vectors header plus its vector
    /// bytes. Out-of-range `doc_seq`s are "local" (there is nothing to
    /// fetch; `doc_record_full` returns `None`).
    pub fn doc_is_local(&self, doc_seq: u32) -> bool {
        self.page_doc_is_local(doc_seq, true, &mut PageSpans::default())
    }

    /// [`Self::doc_is_local`] for one document of a result page, keeping
    /// span listings in `spans` across the page's documents of this
    /// segment. With `vectors` false (the page returns no sidecar field,
    /// see [`Self::page_reads_doc_vectors`]) only the record must be local.
    pub fn page_doc_is_local(&self, doc_seq: u32, vectors: bool, spans: &mut PageSpans) -> bool {
        let vectors = vectors && self.footer.doc_vectors;
        let Ok(doc_store) = self.doc_store_loaded() else {
            return false;
        };
        let DocStoreAccess::Lazy { index, .. } = doc_store else {
            // Eager record: local; its vectors only with the whole sidecar.
            return !vectors || self.has_local_doc_store();
        };
        let Some(entry) = index.entries.get(doc_seq as usize) else {
            return true;
        };
        let record_local =
            file_is_complete(&self.segment_dir.join(DOC_STORE_FILE), index.complete_len())
                || spans
                    .doc_store
                    .get_or_insert_with(|| {
                        span_cache::SpanIndex::load(&self.segment_dir, DOC_STORE_FILE)
                    })
                    .covers(entry.offset, entry.offset + entry.length as u64);
        if !record_local {
            return false;
        }
        if !vectors {
            return true;
        }
        let Some(dv) = self.local_doc_vectors() else {
            return false;
        };
        match dv.doc_span(doc_seq) {
            None => true,
            Some((start, end)) => {
                file_is_complete(&self.segment_dir.join(DOC_VECTORS_FILE), dv.file_len())
                    || spans
                        .doc_vectors
                        .get_or_insert_with(|| {
                            span_cache::SpanIndex::load(&self.segment_dir, DOC_VECTORS_FILE)
                        })
                        .covers(start, end)
            }
        }
    }

    /// Length `doc_store.bin` has when complete, from the offsets sidecar;
    /// `None` for `Eager` (legacy) segments.
    pub fn doc_store_len(&self) -> Option<u64> {
        match self.doc_store_loaded().ok()? {
            DocStoreAccess::Eager(_) => None,
            DocStoreAccess::Lazy { index, .. } => Some(index.complete_len()),
        }
    }

    /// Whether this segment keeps vectors in `doc_vectors.bin` (#243).
    pub fn uses_doc_vectors(&self) -> bool {
        self.footer.doc_vectors
    }

    /// The sidecar vectors' `[start, end)` byte range for `doc_seq` in
    /// `doc_vectors.bin`, read from a locally available header (whole file
    /// or cached header span). `Ok(None)`: the document has no sidecar
    /// vectors. `Err`: the header is not local (fetch
    /// `[0, doc_vectors_header_len)` first) or is corrupt.
    pub fn doc_vectors_span(&self, doc_seq: u32) -> Result<Option<(u64, u64)>, KoshaError> {
        if !self.footer.doc_vectors {
            return Ok(None);
        }
        Ok(self.doc_vectors()?.doc_span(doc_seq))
    }

    /// Whether the sidecar header is readable locally. Always `true` for
    /// segments without a sidecar.
    pub fn has_local_doc_vectors_header(&self) -> bool {
        !self.footer.doc_vectors || self.local_doc_vectors().is_some()
    }

    /// Parse one document's full record from bytes fetched elsewhere — the
    /// remote-ranged-read counterpart of `doc_record_full`. `bytes` must be
    /// exactly the span [`Self::doc_span`] reported for this `doc_seq`
    /// (checked: a wrong-length buffer means the caller fetched the wrong
    /// range, and a "successful" parse of it would be garbage).
    pub fn doc_record_from_bytes(
        &self,
        doc_seq: u32,
        bytes: &[u8],
    ) -> Result<Option<DocRecord>, KoshaError> {
        let Some((_, length)) = self.doc_span(doc_seq) else {
            return Ok(None);
        };
        if bytes.len() != length as usize {
            return Err(KoshaError::NotFound(format!(
                "doc_seq {doc_seq} span is {length} bytes but caller supplied {} in segment {:?}",
                bytes.len(),
                self.segment_dir
            )));
        }
        let decoder = match self.doc_store_loaded()? {
            DocStoreAccess::Lazy { decoder, .. } => decoder.as_deref(),
            DocStoreAccess::Eager(_) => None,
        };
        let mut record = parse_stored_doc_record(decoder, bytes, doc_seq)?;
        self.fill_doc_vectors(&mut record)?;
        Ok(Some(record))
    }

    /// Iterate every document's zero-I/O metadata (`doc_id`/`field_length`)
    /// in doc_seq order.
    pub fn iter_doc_meta(&self) -> impl Iterator<Item = DocMetaRef<'_>> + '_ {
        (0..self.doc_count()).filter_map(move |seq| self.doc_meta(seq))
    }

    /// Iterate every document's full field content in doc_seq order.
    /// Streams one document at a time (bounded memory) for `Lazy` segments,
    /// rather than requiring the whole segment materialized up front — use
    /// this instead of collecting into a `Vec<DocRecord>` when processing
    /// every document in a segment (e.g. compaction).
    ///
    /// Yields `Err` for any `doc_seq` in `0..doc_count()` that fails to
    /// produce a record — a read/parse error, or (shouldn't happen, but
    /// checked rather than assumed) `doc_count` disagreeing with the actual
    /// number of stored records.
    ///
    /// Bug history: this used to be `impl Iterator<Item = DocRecord>` that
    /// silently `filter_map`'d any such failure away. Compaction
    /// (`kosha-write::compact_namespace_with_options`) and `/replace`
    /// (`rewrite_documents`) both drive this to rebuild a segment from every
    /// document in their inputs — silently dropping a doc here meant it
    /// just didn't exist in the merge/rewrite output, with no error and no
    /// log line. That's the mechanism behind a real production incident:
    /// ~0.24% of a 10M-doc benchmark corpus vanished across several tiered
    /// compaction rounds, with every round reporting success. Every caller
    /// must now propagate `Err` (e.g. via `?`) instead of continuing past
    /// it, so a read failure aborts the operation loudly rather than
    /// quietly shrinking the corpus.
    pub fn iter_doc_records(&self) -> impl Iterator<Item = Result<DocRecord, KoshaError>> + '_ {
        (0..self.doc_count()).map(move |seq| match self.doc_record_full(seq) {
            Ok(Some(rec)) => Ok(rec),
            Ok(None) => Err(KoshaError::NotFound(format!(
                "doc_seq {seq} missing from doc_store in segment {:?} (doc_count={})",
                self.segment_dir,
                self.doc_count()
            ))),
            Err(e) => Err(e),
        })
    }

    /// [`Self::iter_doc_records`] for merges: each record as stored, with
    /// its sidecar vectors returned as f32 next to it instead of printed
    /// into the placeholder fields as JSON (#242). Feed the result to
    /// [`SegmentWriter::add_document_with_vectors`]. Inline-stored vectors
    /// (`KOSHA_VECTOR_STORE=inline`, pre-#243 segments) stay in their
    /// fields as JSON, as before. Same error contract as
    /// `iter_doc_records`: callers must propagate every `Err`.
    pub fn iter_doc_records_raw(
        &self,
    ) -> impl Iterator<Item = Result<RawDocRecord, KoshaError>> + '_ {
        (0..self.doc_count()).map(move |seq| {
            let record = self.doc_record_stored(seq)?.ok_or_else(|| {
                KoshaError::NotFound(format!(
                    "doc_seq {seq} missing from doc_store in segment {:?} (doc_count={})",
                    self.segment_dir,
                    self.doc_count()
                ))
            })?;
            let vectors = self.sidecar_vectors(&record)?;
            Ok(RawDocRecord { record, vectors })
        })
    }

    pub fn contains_term(&self, term: &str) -> bool {
        if !self.term_may_exist(term) {
            return false;
        }
        self.inverted_loaded()
            .is_ok_and(|inv| inv.contains_term(term))
    }

    /// The whole term table, sorted, read in place (no copy for v2+
    /// segments). See [`TermDictionary`].
    pub fn term_dictionary(&self) -> TermDictionary<'_> {
        let Ok(inv) = self.inverted_loaded() else {
            return TermDictionary(TermDictionaryInner::Sorted(Vec::new()));
        };
        TermDictionary(match inv {
            InvertedAccess::Lazy(lazy) => TermDictionaryInner::Lazy(lazy),
            InvertedAccess::Split(split) => match &split.toc {
                SplitToc::Monolithic { .. } => TermDictionaryInner::Split(split),
                SplitToc::Blocked(toc) => match toc.full_term_arena() {
                    Some(arena) => TermDictionaryInner::Blocked(arena),
                    None => {
                        if split.term_count > 0 {
                            split.note_blob_read_failure();
                        }
                        TermDictionaryInner::Sorted(Vec::new())
                    }
                },
            },
            InvertedAccess::Eager(_) => TermDictionaryInner::Sorted(inv.all_terms()),
        })
    }

    /// Expand exact `key_prefix` against this segment's term dictionary,
    /// capped at `max_expansions` (preferring exact match then largest
    /// posting spans, #945). On v9 blocked segments this decodes only the
    /// blocks overlapping `key_prefix`.
    pub fn expand_prefix(
        &self,
        key_prefix: &str,
        max_expansions: usize,
    ) -> Result<kosha_core::PrefixExpandResult, KoshaError> {
        if key_prefix.is_empty() {
            return Ok(kosha_core::PrefixExpandResult::default());
        }
        if let InvertedAccess::Split(split) = self.inverted_loaded()? {
            if let SplitToc::Blocked(ref toc) = split.toc {
                return toc.expand_prefix_ranked(key_prefix, max_expansions);
            }
        }
        let dict = self.term_dictionary();
        Ok(kosha_core::prefix::expand_prefix_sorted(
            &dict,
            key_prefix,
            max_expansions,
            |i| dict.postings_len(i),
        ))
    }

    /// Expand `token` under `key_prefix` as an exact or fuzzy prefix (#945).
    /// When `params.max_edits == 0`, delegates to [`Self::expand_prefix`] so
    /// v9 blocked segments avoid full-dictionary materialization.
    pub fn expand_fuzzy_prefix(
        &self,
        key_prefix: &str,
        token: &str,
        params: &kosha_core::fuzzy::ExpandParams,
    ) -> Result<kosha_core::PrefixExpandResult, KoshaError> {
        if token.is_empty() {
            return Ok(kosha_core::PrefixExpandResult::default());
        }
        if params.max_edits == 0 {
            let mut full = String::with_capacity(key_prefix.len() + token.len());
            full.push_str(key_prefix);
            full.push_str(token);
            return self.expand_prefix(&full, params.max_expansions);
        }
        let dict = self.term_dictionary();
        if !self.is_tiered() && self.take_blob_read_failure() {
            return Err(KoshaError::CorruptSegment(format!(
                "segment {:?}: dictionary unreadable for prefix query \
                 (evicted or corrupt) — retry after rehydration",
                self.segment_dir
            )));
        }
        Ok(kosha_core::prefix::expand_fuzzy_prefix(
            &dict,
            key_prefix,
            token,
            params,
            |i| dict.postings_len(i),
        ))
    }

    /// All combined-index terms in sorted order (per-field keys, #249,
    /// are left out). Zero-copy for v2 segments (borrows the term pool);
    /// allocates only the pointer Vec.
    pub fn all_terms(&self) -> Vec<&str> {
        let Ok(inv) = self.inverted_loaded() else {
            return Vec::new();
        };
        let mut terms = inv.all_terms();
        terms.retain(|t| !kosha_core::fields::is_field_key(t));
        terms
    }

    /// This segment's per-field index (#249), or `None` for a segment
    /// with only the combined index.
    pub fn field_index(&self) -> Option<&kosha_core::FieldIndex> {
        self.footer.field_index.as_ref()
    }

    /// Every document's length in `field`, indexed by doc_seq (0 for a
    /// document without the field), decoded from the field's norms list
    /// once and kept for later queries. `Ok(None)` when the segment has
    /// no per-field index. An error when the norms' posting blob can't be
    /// read: scoring without lengths would silently skew every score.
    pub fn field_lengths(&self, field: &str) -> Result<Option<Arc<Vec<u32>>>, KoshaError> {
        let Some(ref field_index) = self.footer.field_index else {
            return Ok(None);
        };
        if let Some(found) = self.field_lengths.lock().unwrap().get(field) {
            return Ok(Some(Arc::clone(found)));
        }
        let mut lengths = vec![0u32; self.doc_count() as usize];
        if !field_index.fields.contains_key(field) {
            // The footer's per-field index proves this segment has zero tokens
            // in `field` (hydration skips its norms key on the same check).
            let lengths = Arc::new(lengths);
            self.field_lengths
                .lock()
                .unwrap()
                .insert(field.to_string(), Arc::clone(&lengths));
            return Ok(Some(lengths));
        }
        let norms_key = kosha_core::fields::field_norms_key(field);
        let used_blocked = match self.inverted_loaded()? {
            InvertedAccess::Split(split) => {
                split.for_each_scoring_posting(&norms_key, |doc_id, tf| {
                    if let Some(slot) = lengths.get_mut(doc_id as usize) {
                        *slot = tf;
                    }
                })
            }
            _ => false,
        };
        if !used_blocked {
            if let Some(postings) = self.read_postings(&norms_key)? {
                for posting in postings.iter() {
                    if let Some(slot) = lengths.get_mut(posting.doc_id as usize) {
                        *slot = posting.term_frequency;
                    }
                }
            }
        }
        if !self.is_tiered() && self.take_blob_read_failure() {
            return Err(KoshaError::CorruptSegment(format!(
                "segment {:?}: norms of field {field:?} unreadable (evicted or corrupt) — \
                 retry after rehydration",
                self.segment_dir
            )));
        }
        let lengths = Arc::new(lengths);
        self.field_lengths
            .lock()
            .unwrap()
            .insert(field.to_string(), Arc::clone(&lengths));
        Ok(Some(lengths))
    }

    /// Read `footer.json` without opening the rest of the segment.
    pub fn read_footer(segment_dir: &Path) -> Result<Footer, KoshaError> {
        let json = fs::read_to_string(segment_dir.join("footer.json"))?;
        Ok(serde_json::from_str(&json)?)
    }

    /// Rewrite a legacy row-oriented `filters.bin` segment in place to v2
    /// columnar filter files (`filters-NNN.col` + `filters.toc` + updated
    /// `footer.json`). Idempotent: returns `Ok(None)` when `footer.filter_columns`
    /// is already populated.
    ///
    /// Returns the written filenames in safe reader upload order (`filters-*.col`,
    /// then `filters.toc`, then `footer.json`). Leaves `filters.bin` untouched so
    /// concurrent readers pinned to an older manifest version stay unaffected.
    pub fn rewrite_filters_to_columnar(
        segment_dir: &Path,
    ) -> Result<Option<Vec<String>>, KoshaError> {
        let mut footer = Self::read_footer(segment_dir)?;
        if footer.filter_columns.is_some() {
            return Ok(None);
        }
        let store = Self::read_filters_any(segment_dir, &footer)?;
        let doc_count = footer.doc_count;
        let mut written_files: Vec<String> = Vec::new();
        let metas = filter_columns::build_columns(
            doc_count,
            &store.string_fields,
            &store.integer_fields,
            &store.float_fields,
            |meta, bytes| {
                let name = meta.file_name();
                atomic_write(&segment_dir.join(&name), bytes)?;
                written_files.push(name);
                Ok(())
            },
        )?;
        let toc = filter_columns::FiltersToc {
            doc_count,
            columns: metas,
        };
        atomic_write(
            &segment_dir.join(kosha_core::FILTERS_TOC_FILE),
            &toc.encode(),
        )?;
        written_files.push(kosha_core::FILTERS_TOC_FILE.to_string());
        footer.filter_columns = Some(toc.columns);
        let json = serde_json::to_string_pretty(&footer)?;
        atomic_write(&segment_dir.join("footer.json"), json.as_bytes())?;
        written_files.push("footer.json".to_string());
        Ok(Some(written_files))
    }

    /// Inspects `<offsets_file>` (without downloading `vector.idx`) to plan
    /// online removal of `e1 = [1.0, 0.0, ...]` placeholder vectors from
    /// `field`'s clustered f32 vector column.
    ///
    /// Pure placeholder postings (`is_e1_placeholder(&p.centroid) && p.radius <= 1e-6`)
    /// are dropped without reading a single byte of `vector.idx`. Only the
    /// remaining candidate postings' byte spans are returned in
    /// `candidate_ranges` so the server can fetch them via ranged GETs.
    ///
    /// Returns `Ok(None)` when the column is absent, non-f32, lacks an offsets
    /// sidecar, or has zero pure-placeholder postings (unless `force` is true).
    pub fn plan_prune_placeholder_vectors(
        segment_dir: &Path,
        field: &str,
        force: bool,
    ) -> Result<Option<PlaceholderPrunePlan>, KoshaError> {
        let footer = Self::read_footer(segment_dir)?;
        let Some(meta) = footer
            .vector_fields
            .iter()
            .flatten()
            .find(|m| m.name == field)
        else {
            return Ok(None);
        };
        if meta.quantization != VectorQuantization::F32 || !meta.offsets {
            return Ok(None);
        }
        let offsets_file = meta.offsets_file();
        let offsets_path = segment_dir.join(&offsets_file);
        let data = fs::read(&offsets_path)?;
        if data.len() < VECTOR_OFFSETS_HEADER_LEN
            || data[0..4] != VECTOR_OFFSETS_MAGIC.to_le_bytes()
        {
            return Err(KoshaError::CorruptSegment(format!(
                "{}: unreadable vector offsets header",
                offsets_path.display()
            )));
        }
        let mut cursor = &data[4..];
        let version = read_u32_le(&mut cursor);
        let dim = read_u32_le(&mut cursor);
        let postings = parse_vector_offsets(&data, dim, version).ok_or_else(|| {
            KoshaError::CorruptSegment(format!(
                "{}: unreadable vector offsets body",
                offsets_path.display()
            ))
        })?;

        let mut pure_placeholder_postings = 0usize;
        let mut candidates = Vec::new();
        for p in postings {
            if is_e1_placeholder(&p.centroid) && p.radius <= 1e-6 {
                pure_placeholder_postings += 1;
            } else {
                candidates.push(p);
            }
        }
        if pure_placeholder_postings == 0 && !force {
            return Ok(None);
        }
        let candidate_ranges: Vec<(u64, u64)> = candidates
            .iter()
            .filter(|p| p.length > 0)
            .map(|p| (p.offset, p.offset + u64::from(p.length)))
            .collect();
        let max_slot = footer
            .vector_fields
            .iter()
            .flatten()
            .map(|m| m.slot)
            .max()
            .unwrap_or(meta.slot);
        let new_slot = max_slot
            .checked_add(1)
            .ok_or_else(|| KoshaError::InvalidQuery("vector slot overflow".into()))?;
        let total_postings = pure_placeholder_postings + candidates.len();
        Ok(Some(PlaceholderPrunePlan {
            field: field.to_string(),
            old_slot: meta.slot,
            new_slot,
            idx_file: meta.idx_file(),
            offsets_file,
            version,
            dim,
            metric: meta.distance_metric,
            total_postings,
            pure_placeholder_postings,
            candidate_ranges,
            candidates,
        }))
    }

    /// Executes a [`PlaceholderPrunePlan`] by filtering any remaining `e1`
    /// placeholder vectors out of each candidate posting, then writing the
    /// pruned column to **immutable slot `plan.new_slot`** (`vector.<slot>.idx`
    /// and `vector.<slot>.offsets`) so old slot files are never modified in
    /// place under concurrent readers. When zero real vectors remain, `field`
    /// is removed from `footer.vector_fields` (keeping `Some(remaining)`).
    ///
    /// Returns the files written in safe S3 upload order (data files before
    /// `footer.json`).
    pub fn apply_prune_placeholder_vectors<F>(
        segment_dir: &Path,
        plan: &PlaceholderPrunePlan,
        fetch_range: F,
    ) -> Result<PrunePlaceholderResult, KoshaError>
    where
        F: Fn(u64, u64) -> Result<Vec<u8>, KoshaError>,
    {
        let mut footer = Self::read_footer(segment_dir)?;
        let Some(old_count) = footer
            .vector_fields
            .iter()
            .flatten()
            .find(|m| m.name == plan.field && m.slot == plan.old_slot)
            .map(|m| m.count)
        else {
            return Err(KoshaError::InvalidQuery(format!(
                "{}: vector field '{}' slot {} changed concurrently",
                segment_dir.display(),
                plan.field,
                plan.old_slot
            )));
        };

        let dim = plan.dim as usize;
        let mut kept_snapshots: Vec<kosha_vector_spfresh::PostingSnapshot> = Vec::new();
        let mut kept_vectors: u64 = 0;

        for p in &plan.candidates {
            if p.length == 0 {
                continue;
            }
            let raw = fetch_range(p.offset, p.offset + u64::from(p.length))?;
            if raw.len() != p.length as usize {
                return Err(KoshaError::CorruptSegment(format!(
                    "{}/{}: short posting range at {}: got {} bytes, expected {}",
                    segment_dir.display(),
                    plan.idx_file,
                    p.offset,
                    raw.len(),
                    p.length
                )));
            }
            let VectorPosting::F32 { ids, vectors, .. } =
                decode_posting_entries(&raw, plan.dim, plan.version)
            else {
                return Err(KoshaError::CorruptSegment(format!(
                    "{}/{}: expected f32 posting entries",
                    segment_dir.display(),
                    plan.idx_file
                )));
            };
            let orig_len = ids.len();
            let entries: Vec<(u32, Vec<f32>)> = ids
                .into_iter()
                .zip(vectors.chunks_exact(dim))
                .filter(|(_, v)| !is_e1_placeholder(v))
                .map(|(id, v)| (id, v.to_vec()))
                .collect();
            if entries.is_empty() {
                continue;
            }
            kept_vectors += entries.len() as u64;
            let (centroid, radius) = if entries.len() == orig_len {
                (p.centroid.clone(), p.radius)
            } else {
                // Recompute centroid & radius for a mixed posting whose e1
                // entries were removed.
                let mut centroid = vec![0.0f32; dim];
                for (_, v) in &entries {
                    for (c, &x) in centroid.iter_mut().zip(v.iter()) {
                        *c += x;
                    }
                }
                let inv = 1.0 / entries.len() as f32;
                for c in &mut centroid {
                    *c *= inv;
                }
                if plan.metric == DistanceMetric::Cosine {
                    let norm: f32 = centroid.iter().map(|&x| x * x).sum::<f32>().sqrt();
                    if norm > 0.0 {
                        for c in &mut centroid {
                            *c /= norm;
                        }
                    }
                }
                let m = spfresh_metric(plan.metric);
                let radius = entries
                    .iter()
                    .map(|(_, v)| kosha_vector_spfresh::metric_radius_distance(m, &centroid, v))
                    .fold(0.0f32, f32::max);
                (centroid, radius)
            };
            kept_snapshots.push(kosha_vector_spfresh::PostingSnapshot {
                centroid,
                entries,
                radius,
            });
        }

        let kept_vectors_u32 = u32::try_from(kept_vectors)
            .map_err(|_| KoshaError::InvalidQuery("kept vector count exceeds u32".into()))?;
        let kept_postings = kept_snapshots.len();
        let mut written_files = Vec::new();

        if kept_vectors_u32 == 0 {
            if let Some(fields) = footer.vector_fields.as_mut() {
                fields.retain(|m| m.name != plan.field);
            }
        } else {
            let new_idx_file = kosha_core::vector_idx_file(plan.new_slot);
            let new_offsets_file = kosha_core::vector_offsets_file(plan.new_slot);
            let new_idx_path = segment_dir.join(&new_idx_file);
            let new_offsets_path = segment_dir.join(&new_offsets_file);

            let mut offsets = vector_file_header(
                VECTOR_OFFSETS_MAGIC,
                plan.version,
                plan.dim,
                kept_postings as u32,
            );
            kosha_core::atomic_write_with(&new_idx_path, |tmp| {
                let mut out = std::io::BufWriter::new(fs::File::create(tmp)?);
                let idx_header =
                    vector_file_header(VECTOR_MAGIC, plan.version, plan.dim, kept_vectors_u32);
                out.write_all(&idx_header)?;
                let mut encoder = VectorPostingEncoder::new(plan.dim, plan.version, plan.metric);
                let mut written = idx_header.len() as u64;
                let mut body = Vec::new();
                for snapshot in &kept_snapshots {
                    body.clear();
                    encoder.encode(snapshot, written, &mut body, &mut offsets);
                    out.write_all(&body)?;
                    written += body.len() as u64;
                }
                out.into_inner().map_err(|e| e.into_error())?.sync_all()
            })?;
            atomic_write(&new_offsets_path, &offsets)?;

            let new_ref = radius_profile(&kept_snapshots, kept_vectors_u32 as usize);
            if let Some(meta) = footer
                .vector_fields
                .iter_mut()
                .flatten()
                .find(|m| m.name == plan.field)
            {
                meta.slot = plan.new_slot;
                meta.count = kept_vectors_u32;
                meta.radius_reference = Some(new_ref);
            }
            written_files.push(new_idx_file);
            written_files.push(new_offsets_file);
        }

        let json = serde_json::to_string_pretty(&footer)?;
        atomic_write(&segment_dir.join("footer.json"), json.as_bytes())?;
        written_files.push("footer.json".to_string());

        Ok(PrunePlaceholderResult {
            old_vectors: old_count,
            kept_vectors: kept_vectors_u32,
            old_postings: plan.total_postings,
            kept_postings,
            new_slot: (kept_vectors_u32 > 0).then_some(plan.new_slot),
            written_files,
        })
    }

    /// Rebuild `filter_blooms` from `filters.bin` and rewrite `footer.json` only.
    ///
    /// Used to unlock segment pruning on segments written before blooms existed.
    pub fn rewrite_filter_blooms(segment_dir: &Path) -> Result<Footer, KoshaError> {
        let mut footer = Self::read_footer(segment_dir)?;
        footer.filter_blooms = Some(if footer.filter_columns.is_some() {
            Self::lazy_filters(segment_dir, &footer).string_column_blooms()?
        } else {
            build_filter_blooms(&Self::read_filters_any(segment_dir, &footer)?.string_fields)
        });
        let json = serde_json::to_string_pretty(&footer)?;
        atomic_write(&segment_dir.join("footer.json"), json.as_bytes())?;
        Ok(footer)
    }

    /// Re-encode `field`'s f32 posting column as 1-bit RaBitQ codes, in
    /// place: the idx header version goes 3 → 5 or 6 → 8, and every
    /// posting keeps its members, centroid and radius, so the column is the
    /// one [`SegmentWriter`] writes from the same postings with
    /// `VectorQuantization::RaBitQ`. Rewrites the column's idx and offsets
    /// files and `footer.json` only. For building an offline copy of a
    /// namespace to compare the two encodings on the same layout
    /// (`kosha-reencode-rabitq`); never run it on a segment a server has
    /// open. Streams one posting at a time: the resident cost is one
    /// posting plus the column's old and new `vector.offsets` (each ~6 KB
    /// per posting at 1536-d: ~2 x 23 MB for a 3.7K-posting segment).
    ///
    /// Refused (nothing written) when the segment has no `doc_vectors.bin`
    /// (a RaBitQ probe rescores its shortlist from it), or the column is
    /// missing, already quantized, or of a version without radii.
    pub fn rewrite_vector_column_rabitq(
        segment_dir: &Path,
        field: &str,
    ) -> Result<Footer, KoshaError> {
        let refuse = |why: &str| {
            Err(KoshaError::InvalidQuery(format!(
                "{}: cannot re-encode '{field}' as RaBitQ: {why}",
                segment_dir.display()
            )))
        };
        let mut footer = Self::read_footer(segment_dir)?;
        if !footer.doc_vectors {
            return refuse("no doc_vectors.bin to rescore from");
        }
        let Some(meta) = footer
            .vector_fields
            .iter_mut()
            .flatten()
            .find(|meta| meta.name == field)
        else {
            return refuse("no such vector column");
        };
        if meta.quantization != VectorQuantization::F32 || !meta.offsets {
            return refuse("not a clustered f32 column");
        }
        let idx_path = segment_dir.join(meta.idx_file());
        let offsets_path = segment_dir.join(meta.offsets_file());
        let mut idx = fs::File::open(&idx_path)?;
        let mut header = [0u8; VECTOR_IDX_HEADER_LEN];
        idx.read_exact(&mut header)?;
        let corrupt = || {
            KoshaError::CorruptSegment(format!("{}: unreadable vector column", idx_path.display()))
        };
        let (dim, total_count, version) = parse_vector_idx_header(&header).ok_or_else(corrupt)?;
        let target = match version {
            RADIUS_AWARE_VECTOR_INDEX_VERSION => RABITQ_VECTOR_INDEX_VERSION,
            QUANTILE_VECTOR_INDEX_VERSION => RABITQ_QUANTILE_VECTOR_INDEX_VERSION,
            RAW_F32_QUANTILE_VECTOR_INDEX_VERSION => RAW_RABITQ_QUANTILE_VECTOR_INDEX_VERSION,
            _ => return refuse(&format!("idx version {version} is not 3, 6, or 11")),
        };
        let metric = meta.distance_metric;
        let postings =
            parse_vector_offsets(&fs::read(&offsets_path)?, dim, version).ok_or_else(corrupt)?;

        let mut offsets =
            vector_file_header(VECTOR_OFFSETS_MAGIC, target, dim, postings.len() as u32);
        // The new idx is filled into a temp file renamed over the old one,
        // so a hard-linked copy of the source keeps its f32 column.
        kosha_core::atomic_write_with(&idx_path, |tmp| {
            let mut out = std::io::BufWriter::new(fs::File::create(tmp)?);
            let idx_header = vector_file_header(VECTOR_MAGIC, target, dim, total_count);
            out.write_all(&idx_header)?;
            let mut encoder = VectorPostingEncoder::new(dim, target, metric);
            let mut written = idx_header.len() as u64;
            let (mut raw, mut body) = (Vec::new(), Vec::new());
            for p in &postings {
                raw.resize(p.length as usize, 0);
                idx.seek(SeekFrom::Start(p.offset))?;
                idx.read_exact(&mut raw)?;
                let VectorPosting::F32 { ids, vectors, .. } =
                    decode_posting_entries(&raw, dim, version)
                else {
                    return Err(std::io::Error::other("f32 column decoded as quantized"));
                };
                let snapshot = kosha_vector_spfresh::PostingSnapshot {
                    centroid: p.centroid.clone(),
                    entries: ids
                        .into_iter()
                        .zip(vectors.chunks_exact(dim as usize).map(<[f32]>::to_vec))
                        .collect(),
                    radius: p.radius,
                };
                body.clear();
                encoder.encode(&snapshot, written, &mut body, &mut offsets);
                out.write_all(&body)?;
                written += body.len() as u64;
            }
            out.into_inner().map_err(|e| e.into_error())?.sync_all()
        })?;
        atomic_write(&offsets_path, &offsets)?;
        meta.quantization = VectorQuantization::RaBitQ;
        let json = serde_json::to_string_pretty(&footer)?;
        atomic_write(&segment_dir.join("footer.json"), json.as_bytes())?;
        Ok(footer)
    }

    /// Rebuild `term_bloom` from `inverted.idx` and rewrite `footer.json` only.
    ///
    /// Used to unlock lexical segment pruning on segments written before term
    /// blooms existed.
    pub fn rewrite_term_bloom(segment_dir: &Path) -> Result<Footer, KoshaError> {
        let mut footer = Self::read_footer(segment_dir)?;
        let inverted = Self::read_inverted(segment_dir, None, false)?;
        let combined: Vec<&str> = inverted
            .all_terms()
            .into_iter()
            .filter(|term| !kosha_core::fields::is_field_key(term))
            .collect();
        footer.term_bloom = Some(build_term_bloom(combined.iter().copied()));
        // Segments written before #201 gain fuzzy pruning here too.
        footer.fuzzy_bloom = kosha_core::fuzzy::build_fuzzy_bloom(combined.iter().copied());
        let json = serde_json::to_string_pretty(&footer)?;
        atomic_write(&segment_dir.join("footer.json"), json.as_bytes())?;
        Ok(footer)
    }

    /// Rebuild both filter and term blooms into `footer.json`.
    pub fn rewrite_footer_blooms(segment_dir: &Path) -> Result<Footer, KoshaError> {
        Self::rewrite_filter_blooms(segment_dir)?;
        Self::rewrite_term_bloom(segment_dir)
    }

    /// Backfill `doc_store.offsets` for a segment written before lazy doc
    /// loading existed, and bump `footer.json`'s `format_version` so future
    /// opens use the `Lazy` path. Reads `doc_store.bin` once — the same
    /// single sequential scan `read_doc_store` already does — capturing each
    /// record's byte span as it goes, so this costs one full parse (same as
    /// today's every-open cost) rather than two. `doc_store.bin` itself is
    /// never rewritten.
    ///
    /// Directly analogous to `rewrite_filter_blooms`/`rewrite_term_bloom`: an
    /// in-place upgrade for segments that already exist on disk, so already-
    /// large namespaces don't have to wait for their next compaction cycle
    /// to stop paying the full-materialization cost on every query.
    ///
    /// A compressed doc store (research #388) is rebuilt from its frames
    /// and the dictionary copy at the end of `doc_store.bin` (see
    /// [`doc_store_zstd`]'s Recovery section), trailer included; its
    /// footer is left as it is.
    pub fn backfill_offset_tables(segment_dir: &Path) -> Result<Footer, KoshaError> {
        if let Ok(footer) = Self::read_footer(segment_dir) {
            if let Some(compression) = &footer.doc_store_compression {
                if compression.codec != kosha_core::DocStoreCompression::ZSTD_DICT {
                    return Err(KoshaError::CorruptSegment(format!(
                        "{}: unknown doc store codec {}; this binary is too old for the segment",
                        segment_dir.display(),
                        compression.codec
                    )));
                }
                let store = fs::read(segment_dir.join(DOC_STORE_FILE))?;
                let offsets = rebuild_offsets(&store, footer.doc_count, compression.dict_bytes)?;
                atomic_write(&segment_dir.join("doc_store.offsets"), &offsets)?;
                return Ok(footer);
            }
        }
        let data = fs::read(segment_dir.join("doc_store.bin"))?;
        let mut cursor = &data[..];
        let doc_count = if cursor.len() < 4 {
            0
        } else {
            read_u32_le(&mut cursor)
        };

        let mut offsets_buf = Vec::new();
        offsets_buf.extend_from_slice(&doc_count.to_le_bytes());
        for doc_seq in 0..doc_count {
            let record_start = (data.len() - cursor.len()) as u64;
            let rec = parse_one_doc_record(&mut cursor, doc_seq)?;
            let record_len = (data.len() - cursor.len()) as u64 - record_start;
            let id_bytes = rec.doc_id.0.as_bytes();
            offsets_buf.extend_from_slice(&(id_bytes.len() as u32).to_le_bytes());
            offsets_buf.extend_from_slice(id_bytes);
            offsets_buf.extend_from_slice(&rec.field_length.to_le_bytes());
            offsets_buf.extend_from_slice(&record_start.to_le_bytes());
            offsets_buf.extend_from_slice(&(record_len as u32).to_le_bytes());
        }
        atomic_write(&segment_dir.join("doc_store.offsets"), &offsets_buf)?;

        let mut footer = Self::read_footer(segment_dir)?;
        footer.format_version = kosha_core::SEGMENT_FORMAT_VERSION;
        let json = serde_json::to_string_pretty(&footer)?;
        atomic_write(&segment_dir.join("footer.json"), json.as_bytes())?;
        Ok(footer)
    }

    /// [`SegmentReader::read_doc_store`] for the open path's eager
    /// fallback, with an error that says what actually went wrong when the
    /// bulk file is not local. Hydration fetches only `doc_store.offsets`
    /// for a Lazy segment, so a sidecar that is then rejected used to
    /// surface as a bare "I/O error: No such file or directory" 500 with no
    /// hint which file or why (#184). The server's hydration planner now
    /// validates the sidecar and fetches `doc_store.bin` before this can
    /// happen; this keeps the failure legible if some other caller doesn't.
    fn read_doc_store_for_fallback(segment_dir: &Path) -> Result<Vec<DocRecord>, KoshaError> {
        match Self::read_doc_store(segment_dir) {
            Err(KoshaError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                Err(KoshaError::Io(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!(
                        "{}: doc_store.offsets is missing or failed its sanity check, and the \
                         eager fallback needs doc_store.bin, which is not present locally",
                        segment_dir.display()
                    ),
                )))
            }
            other => other,
        }
    }

    /// Legacy full-parse path (`DocStoreAccess::Eager`) — reads the whole
    /// `doc_store.bin` at once. Used only when the `doc_store.offsets`
    /// sidecar is missing or fails its sanity check (see
    /// `try_read_doc_index`); the resulting `Vec<DocRecord>` costs exactly
    /// what every segment cost before lazy loading existed.
    fn read_doc_store(segment_dir: &Path) -> Result<Vec<DocRecord>, KoshaError> {
        refuse_compressed_full_parse(segment_dir)?;
        let data = fs::read(segment_dir.join("doc_store.bin"))?;
        let mut cursor = &data[..];
        let mut records = Vec::new();
        if cursor.len() < 4 {
            return Ok(records);
        }
        let doc_count = read_u32_le(&mut cursor);
        for doc_seq in 0..doc_count {
            records.push(parse_one_doc_record(&mut cursor, doc_seq)?);
        }
        Ok(records)
    }

    /// Read `inverted.idx` in whichever format it's in: v2 (magic-prefixed
    /// table of contents) opens lazily with zero parsing; anything else is
    /// parsed eagerly via the legacy v1 stream layout — the exact cost every
    /// segment paid before v2 existed.
    ///
    /// `posting_spans` (the footer's `posting_blobs_raw`): a split index may
    /// serve a term from the sparse span cache when its whole shard is not
    /// local (#245). Off for segments whose shards may be compressed, where
    /// a byte range of the stored file means nothing.
    fn read_inverted(
        segment_dir: &Path,
        account: Option<Arc<dyn PostingsMemoryAccount + Send + Sync>>,
        posting_spans: bool,
    ) -> Result<InvertedAccess, KoshaError> {
        if is_blocked_inverted_local(segment_dir) {
            let prefix = read_local_inverted_prefix(segment_dir)?;
            let mut split =
                SplitInvertedIndex::from_prefix(prefix, segment_dir.to_path_buf(), account)?;
            split.posting_spans = posting_spans;
            return Ok(InvertedAccess::Split(split));
        }
        let data = read_inverted_payload(fs::read(segment_dir.join("inverted.idx"))?)?;
        if SplitInvertedIndex::detect(&data) {
            let mut split =
                SplitInvertedIndex::from_bytes(data, segment_dir.to_path_buf(), account)?;
            split.posting_spans = posting_spans;
            return Ok(InvertedAccess::Split(split));
        }
        if LazyInvertedIndex::detect(&data) {
            return Ok(InvertedAccess::Lazy(LazyInvertedIndex::from_bytes(
                data, account,
            )?));
        }
        if data.starts_with(&INVERTED_MAGIC.to_le_bytes()) {
            return Err(KoshaError::CorruptSegment(
                "unsupported inverted.idx version".into(),
            ));
        }
        Ok(InvertedAccess::Eager(Self::parse_legacy_inverted(&data)?))
    }

    /// Legacy (v1) `inverted.idx` stream parse: term count, then per term
    /// `len/bytes/df/postings_count` + inline postings. Fully materializes
    /// the vocabulary — kept only for segments written before v2.
    fn parse_legacy_inverted(data: &[u8]) -> Result<HashMap<String, Vec<Posting>>, KoshaError> {
        let mut index = HashMap::new();
        if data.len() < 4 {
            return Ok(index);
        }
        let mut cursor = Checked::new(data, "legacy inverted.idx");
        let term_count = cursor.u32()?;
        for _ in 0..term_count {
            let term_len = cursor.u32()? as usize;
            let term = cursor.text(term_len)?;
            let _df = cursor.u32()?;
            let postings_len = cursor.u32()? as usize;
            let mut postings = Vec::with_capacity(cursor.capacity(postings_len, 12));
            for _ in 0..postings_len {
                let doc_id = cursor.u32()?;
                let term_frequency = cursor.u32()?;
                let positions_len = cursor.u32()? as usize;
                let mut positions = Vec::with_capacity(cursor.capacity(positions_len, 4));
                for _ in 0..positions_len {
                    positions.push(cursor.u32()?);
                }
                postings.push(Posting {
                    doc_id,
                    term_frequency,
                    positions,
                });
            }
            index.insert(term, postings);
        }
        Ok(index)
    }

    fn read_vectors(path: &Path) -> Result<VectorStore, KoshaError> {
        if !path.exists() {
            return Ok(VectorStore::default());
        }
        let data = fs::read(path)?;
        if data.len() < 8 {
            return Ok(VectorStore::default());
        }
        let mut cursor = Checked::new(&data, "legacy vector.idx");
        let dim = cursor.u32()? as usize;
        let count = cursor.u32()? as usize;
        let mut vectors = Vec::with_capacity(cursor.capacity(count, 4));
        for _ in 0..count {
            let doc_seq = cursor.u32()?;
            let mut v = Vec::with_capacity(cursor.capacity(dim, 4));
            for _ in 0..dim {
                v.push(cursor.f32()?);
            }
            vectors.push((doc_seq, v));
        }
        Ok(VectorStore {
            vectors,
            dimensions: dim,
        })
    }

    /// Raw bytes of `filters.bin` — empty when the file is not local (the
    /// writer always emits at least its 4-byte header). Parsing is
    /// deferred to first use; see [`LazyFilters`].
    fn read_filters_raw(segment_dir: &Path) -> Vec<u8> {
        fs::read(segment_dir.join("filters.bin")).unwrap_or_default()
    }

    /// Eagerly read every filter column, in whichever format `footer`
    /// says the segment uses, as one row store. Its admin callers (bloom
    /// rewrite, columnar conversion) call it on legacy segments only: a
    /// columnar bloom rewrite reads the columns directly
    /// ([`LazyFilters::string_column_blooms`]). Every filter file must be local; a
    /// missing one is an error here (a rebuilt bloom must not silently
    /// drop a field, or prune the segment from every filtered query).
    fn read_filters_any(segment_dir: &Path, footer: &Footer) -> Result<FilterStore, KoshaError> {
        let filters = Self::lazy_filters(segment_dir, footer);
        let store = filters.store_for(None)?;
        drop(filters);
        Ok(Arc::unwrap_or_clone(store))
    }

    /// A throwaway [`LazyFilters`] for an admin pass over `segment_dir`.
    fn lazy_filters(segment_dir: &Path, footer: &Footer) -> LazyFilters {
        LazyFilters {
            segment_dir: segment_dir.to_path_buf(),
            doc_count: footer.doc_count,
            columnar: footer.filter_columns.is_some(),
            state: Mutex::new(FilterState::default()),
        }
    }

    /// Parse filter columns from raw `filters.bin` bytes. Empty/short input
    /// (absent file) yields an empty store.
    fn parse_filters(data: &[u8]) -> Result<FilterStore, KoshaError> {
        let mut store = FilterStore::default();
        if data.len() < 4 {
            return Ok(store);
        }
        let mut cursor = Checked::new(data, "filters.bin");
        let field_count = cursor.u32()?;
        for _ in 0..field_count {
            let name_len = cursor.u32()? as usize;
            let name = cursor.text(name_len)?;
            let field_type = cursor.u8()?;
            let entry_count = cursor.u32()? as usize;
            match field_type {
                0 => {
                    let mut entries = Vec::with_capacity(cursor.capacity(entry_count, 8));
                    for _ in 0..entry_count {
                        let doc_seq = cursor.u32()?;
                        let val_len = cursor.u32()? as usize;
                        entries.push((doc_seq, cursor.text(val_len)?));
                    }
                    store.string_fields.insert(name, entries);
                }
                1 => {
                    let mut entries = Vec::with_capacity(cursor.capacity(entry_count, 12));
                    for _ in 0..entry_count {
                        entries.push((cursor.u32()?, cursor.i64()?));
                    }
                    store.integer_fields.insert(name, entries);
                }
                2 => {
                    let mut entries = Vec::with_capacity(cursor.capacity(entry_count, 12));
                    for _ in 0..entry_count {
                        entries.push((cursor.u32()?, cursor.f64()?));
                    }
                    store.float_fields.insert(name, entries);
                }
                _ => {}
            }
        }
        // The writer appends entries as documents arrive, so they are in
        // doc_seq order already; a file that is not (none is known) is put
        // back in that order rather than trusted, because sorts look values
        // up by doc_seq (see `FilterStore`). Stable, so one document's
        // values keep their order. One pass per field, once per segment.
        fn in_doc_order<V>(field: &str, entries: &mut [(u32, V)]) {
            if !entries.is_sorted_by_key(|e| e.0) {
                eprintln!(
                    "WARN: filters.bin field {field:?}: entries out of doc_seq order; sorting"
                );
                entries.sort_by_key(|e| e.0);
            }
        }
        for (field, entries) in &mut store.string_fields {
            in_doc_order(field, entries);
        }
        for (field, entries) in &mut store.integer_fields {
            in_doc_order(field, entries);
        }
        for (field, entries) in &mut store.float_fields {
            in_doc_order(field, entries);
        }
        Ok(store)
    }
}

impl filter_eval::ColumnSource for SegmentReader {
    fn column(
        &self,
        name: &str,
        kind: kosha_core::FilterColumnKind,
    ) -> Result<Option<Arc<filter_columns::FilterColumn>>, KoshaError> {
        self.filter_column(name, kind)
    }
}

// ─── Aggregation helper ─────────────────────────────────────────────────────

pub fn compute_aggregations(
    store: &FilterStore,
    _doc_count: u32,
    field: &str,
) -> AggregationResults {
    let mut results = AggregationResults {
        per_document: None,
        total_documents: None,
        matched_docs: None,
        extra: HashMap::new(),
    };

    if let Some(entries) = store.string_fields.get(field) {
        let mut counts: HashMap<&str, usize> = HashMap::new();
        for (_, val) in entries {
            *counts.entry(val.as_str()).or_default() += 1;
        }
        let mut buckets: Vec<AggBucket> = counts
            .into_iter()
            .map(|(k, c)| AggBucket {
                key: k.to_string(),
                doc_count: c,
                ..Default::default()
            })
            .collect();
        buckets.sort_by_key(|b| std::cmp::Reverse(b.doc_count));
        let cardinality = buckets.len();
        results.per_document = Some(AggBucketResult { buckets });
        results.total_documents = Some(AggMetricResult { value: cardinality });
    }

    results
}

/// Parse one document's record from a cursor already positioned at the
/// start of its span in `doc_store.bin`, advancing the cursor past it.
/// Shared by the legacy full-parse path (`read_doc_store`) and the lazy
/// single-record path (`SegmentReader::doc_record_full`) so the two can
/// never silently diverge in how they interpret the wire format.
/// Parse one `doc_store.bin` record. Every length is checked against the
/// bytes left: a damaged record is `CorruptSegment`, never a panic or an
/// unbounded allocation (#257 found the unchecked slicing by fuzzing).
/// One stored record's bytes (exactly its `doc_store.offsets` span) to a
/// record: decoded first when the doc store is compressed (research #388).
fn parse_stored_doc_record(
    decoder: Option<&DocStoreDecoder>,
    stored: &[u8],
    doc_seq: u32,
) -> Result<DocRecord, KoshaError> {
    match decoder {
        None => {
            let mut cursor = stored;
            parse_one_doc_record(&mut cursor, doc_seq)
        }
        Some(decoder) => {
            let raw = decoder.decode(stored, doc_seq)?;
            let mut cursor = &raw[..];
            parse_one_doc_record(&mut cursor, doc_seq)
        }
    }
}

/// The sequential full parse of `doc_store.bin` only understands the raw
/// layout; a compressed one (research #388) is readable only through its
/// offsets. Errors (instead of parsing frames as garbage) when the local
/// `footer.json` says the doc store is compressed.
fn refuse_compressed_full_parse(segment_dir: &Path) -> Result<(), KoshaError> {
    match SegmentReader::read_footer(segment_dir) {
        Ok(footer) if footer.doc_store_compression.is_some() => {
            Err(KoshaError::CorruptSegment(format!(
                "{}: doc_store.bin is compressed and can only be read through a valid \
                 doc_store.offsets",
                segment_dir.display()
            )))
        }
        _ => Ok(()),
    }
}

fn parse_one_doc_record(cursor: &mut &[u8], doc_seq: u32) -> Result<DocRecord, KoshaError> {
    fn take<'a>(cursor: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
        if cursor.len() < n {
            return None;
        }
        let (head, rest) = cursor.split_at(n);
        *cursor = rest;
        Some(head)
    }
    fn u32_of(cursor: &mut &[u8]) -> Option<u32> {
        take(cursor, 4).map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn u64_of(cursor: &mut &[u8]) -> Option<u64> {
        take(cursor, 8).map(|b| u64::from_le_bytes(b.try_into().unwrap_or_default()))
    }
    fn text(cursor: &mut &[u8], len: Option<u64>) -> Option<String> {
        let len = usize::try_from(len?).ok()?;
        take(cursor, len).map(|b| String::from_utf8_lossy(b).into_owned())
    }
    let corrupt = || {
        KoshaError::CorruptSegment(format!(
            "doc_store.bin: record {doc_seq} is truncated or malformed"
        ))
    };
    let id_len = u32_of(cursor).map(u64::from);
    let doc_id = DocumentId(text(cursor, id_len).ok_or_else(corrupt)?);
    let field_length = u32_of(cursor).ok_or_else(corrupt)?;
    let field_count = u32_of(cursor).ok_or_else(corrupt)?;
    // A field takes at least 13 bytes (name length, type, value length).
    let mut fields = Vec::with_capacity((field_count as usize).min(cursor.len() / 13));
    for _ in 0..field_count {
        let name_len = u32_of(cursor).map(u64::from);
        let name = text(cursor, name_len).ok_or_else(corrupt)?;
        let field_type = match take(cursor, 1).ok_or_else(corrupt)?[0] {
            0 => FieldType::Text,
            1 => FieldType::Keyword,
            2 => FieldType::Integer,
            3 => FieldType::Float,
            4 => FieldType::Date,
            5 => FieldType::Boolean,
            6 => FieldType::Vector,
            7 => FieldType::GeoPoint,
            8 => FieldType::SparseVector,
            9 => FieldType::Uuid,
            10 => FieldType::Uint,
            11 => FieldType::Bytes,
            _ => FieldType::Text,
        };
        let val_len = u64_of(cursor);
        let value = text(cursor, val_len).ok_or_else(corrupt)?;
        fields.push(Field {
            name,
            field_type,
            value,
        });
    }
    Ok(DocRecord {
        doc_id,
        doc_seq,
        field_length,
        fields,
    })
}

/// The footer a segment is opened with. With no caller-supplied footer,
/// that is the segment's own `footer.json`.
///
/// A caller-supplied footer (search passes the manifest's cached copy so a
/// cold open needn't fetch `footer.json`) is trusted unless the
/// `doc_store.offsets` header disagrees with its `doc_count`. Then the
/// segment's own `footer.json`, when it is on local disk, decides: if it
/// disagrees with the supplied copy, the supplied copy is the stale one and
/// is replaced. Issue #184 found manifest footers claiming 6, 25 and 36 docs
/// for segments whose `footer.json` and `doc_store.offsets` both said 1 or 2;
/// trusting the manifest made the sanity check reject a correct sidecar and
/// fall back to a `doc_store.bin` that was never hydrated.
fn resolve_open_footer_arc(
    segment_dir: &Path,
    supplied: Option<Arc<Footer>>,
) -> Result<Arc<Footer>, KoshaError> {
    let Some(supplied) = supplied else {
        return SegmentReader::read_footer(segment_dir).map(Arc::new);
    };
    match doc_store_offsets_header_count(segment_dir) {
        Some(declared) if declared != supplied.doc_count => {}
        _ => return Ok(supplied),
    }
    match SegmentReader::read_footer(segment_dir) {
        Ok(own) if own.segment_id == supplied.segment_id && own.doc_count != supplied.doc_count => {
            eprintln!(
                "WARN: {}: the manifest's cached footer says {} doc(s) but the segment's own \
                 footer.json says {}; using footer.json",
                segment_dir.display(),
                supplied.doc_count,
                own.doc_count
            );
            Ok(Arc::new(own))
        }
        _ => Ok(supplied),
    }
}

fn resolve_open_footer(segment_dir: &Path, supplied: Option<Footer>) -> Result<Footer, KoshaError> {
    let Some(supplied) = supplied else {
        return SegmentReader::read_footer(segment_dir);
    };
    match doc_store_offsets_header_count(segment_dir) {
        Some(declared) if declared != supplied.doc_count => {}
        _ => return Ok(supplied),
    }
    match SegmentReader::read_footer(segment_dir) {
        Ok(own) if own.segment_id == supplied.segment_id && own.doc_count != supplied.doc_count => {
            eprintln!(
                "WARN: {}: the manifest's cached footer says {} doc(s) but the segment's own \
                 footer.json says {}; using footer.json",
                segment_dir.display(),
                supplied.doc_count,
                own.doc_count
            );
            Ok(own)
        }
        _ => Ok(supplied),
    }
}

/// The doc count `doc_store.offsets` declares in its 4-byte header, or
/// `None` when the sidecar is absent or shorter than a header. Reads only
/// the header, never the entries.
fn doc_store_offsets_header_count(segment_dir: &Path) -> Option<u32> {
    let mut header = [0u8; 4];
    fs::File::open(segment_dir.join("doc_store.offsets"))
        .and_then(|mut f| f.read_exact(&mut header))
        .ok()?;
    Some(u32::from_le_bytes(header))
}

/// Whether [`SegmentReader::open_with_footer_options`], given the same
/// `footer`, would open this segment's doc store lazily from
/// `doc_store.offsets`. `false` means the open would take the eager path
/// and read `doc_store.bin`, so a caller that hydrates files before opening
/// (the server's search path) must make sure that file is local.
///
/// Runs the reader's own sanity check (same footer resolution, same full
/// parse of the sidecar), so the two cannot disagree. Costs one read of
/// the sidecar, which is small next to the S3 fetch that just landed it.
pub fn doc_store_opens_lazily(segment_dir: &Path, footer: Option<&Footer>) -> bool {
    let Ok(footer) = resolve_open_footer(segment_dir, footer.cloned()) else {
        return false;
    };
    let parts = try_read_doc_index_parts(segment_dir, footer.doc_count);
    match (&footer.doc_store_compression, parts) {
        (_, None) => false,
        (None, Some(_)) => true,
        // A compressed doc store also needs its dictionary trailer; without
        // it the reader rebuilds the index from doc_store.bin (#388), so
        // that file must be local.
        (Some(compression), Some((_, trailer))) => parse_dict_trailer(&trailer)
            .is_some_and(|dict| dict.len() == compression.dict_bytes as usize),
    }
}

/// The files [`segment_doc_ids`] reads when the segment has a valid
/// `doc_store.offsets`: the footer (for the doc count the sidecar is
/// checked against) and the sidecar itself, which holds every document id
/// in `doc_seq` order. Together they are a small fraction of a segment: no
/// doc store, postings or vector files.
pub const DOC_ID_FILES: [&str; 2] = ["footer.json", "doc_store.offsets"];

/// Every document id of the segment at `segment_dir`, with its `doc_seq`,
/// in `doc_seq` order: what a writer's id index needs from a segment.
///
/// Reads only [`DOC_ID_FILES`] when `doc_store.offsets` passes the same
/// sanity check [`SegmentReader`] applies (declared doc count equal to the
/// footer's). Otherwise (a legacy segment without the sidecar, or a broken
/// one) it falls back to opening the segment, which needs `doc_store.bin`
/// (and the inverted index files) local; [`doc_ids_readable`] tells a
/// caller that fetches files first which case it is in.
pub fn segment_doc_ids(segment_dir: &Path) -> Result<Vec<(Box<str>, u32)>, KoshaError> {
    let footer = SegmentReader::read_footer(segment_dir)?;
    if let Some(index) = try_read_doc_index(segment_dir, footer.doc_count) {
        return Ok((0..index.entries.len())
            .filter_map(|seq| Some((Box::<str>::from(index.id(seq)?), seq as u32)))
            .collect());
    }
    let reader = SegmentReader::open_with_footer_options(
        segment_dir.to_path_buf(),
        false,
        Some(footer),
        None,
    )?;
    Ok(reader
        .iter_doc_meta()
        .map(|meta| (Box::<str>::from(meta.doc_id), meta.doc_seq))
        .collect())
}

/// Whether [`segment_doc_ids`] can read `segment_dir` from the local
/// [`DOC_ID_FILES`] alone (header check only; a sidecar truncated
/// mid-record still passes, and then the read falls back to the open).
pub fn doc_ids_readable(segment_dir: &Path) -> bool {
    let Ok(footer) = SegmentReader::read_footer(segment_dir) else {
        return false;
    };
    doc_store_offsets_header_count(segment_dir) == Some(footer.doc_count)
}

/// Cheap, header-only version of [`doc_store_opens_lazily`] for checks that
/// run on every search: the sidecar exists and its declared doc count
/// matches the footer the reader would use. It does not parse the entries,
/// so a sidecar truncated mid-record still passes; the hydration planner's
/// full check catches that when the file is first fetched.
pub fn doc_store_offsets_plausible(segment_dir: &Path, footer: Option<&Footer>) -> bool {
    let Some(declared) = doc_store_offsets_header_count(segment_dir) else {
        return false;
    };
    match footer {
        Some(f) if f.doc_count == declared => true,
        // Mismatch with the supplied footer (or none supplied): resolve the
        // way the reader would. Reads footer.json only on this slow path.
        _ => resolve_open_footer(segment_dir, footer.cloned())
            .is_ok_and(|resolved| resolved.doc_count == declared),
    }
}

/// Try to read `doc_store.offsets`. Returns `None` if it's missing, or if
/// present but fails a sanity check (bad/truncated header, declared
/// `doc_count` not matching the segment's actual footer) — either way,
/// callers fall back to the legacy full-parse path for `doc_store.bin`
/// rather than trusting a stale or corrupt sidecar. Never returns `Err`:
/// a broken sidecar degrades to "slower, still correct," not a failed
/// segment open.
fn try_read_doc_index(segment_dir: &Path, expected_doc_count: u32) -> Option<DocIndex> {
    try_read_doc_index_parts(segment_dir, expected_doc_count).map(|(index, _)| index)
}

/// [`try_read_doc_index`] plus the bytes after the entries: empty for a
/// raw doc store, the dictionary trailer for a compressed one (#388).
fn try_read_doc_index_parts(
    segment_dir: &Path,
    expected_doc_count: u32,
) -> Option<(DocIndex, Vec<u8>)> {
    let path = segment_dir.join("doc_store.offsets");
    let data = match fs::read(&path) {
        Ok(data) => data,
        Err(_) => return None, // missing sidecar: legacy segment, not an error
    };
    parse_doc_index_bytes(&data, &path, expected_doc_count)
}

/// The parse behind [`try_read_doc_index_parts`], over `doc_store.offsets`
/// bytes already in memory (`path` names them in warnings).
fn parse_doc_index_bytes(
    data: &[u8],
    path: &Path,
    expected_doc_count: u32,
) -> Option<(DocIndex, Vec<u8>)> {
    let mut cursor = data;
    if cursor.len() < 4 {
        eprintln!(
            "WARN: {} is truncated (missing header); falling back to full parse",
            path.display()
        );
        return None;
    }
    let doc_count = read_u32_le(&mut cursor);
    if doc_count != expected_doc_count {
        eprintln!(
            "WARN: {} declares {doc_count} doc(s) but footer.json says {expected_doc_count}; \
             falling back to full parse",
            path.display()
        );
        return None;
    }
    let mut entries = Vec::with_capacity(doc_count as usize);
    let mut ids_pool = String::new();
    for _ in 0..doc_count {
        // Fixed minimum per entry beyond the variable-length id: field_length
        // (4) + offset (8) + length (4) = 16, plus the 4-byte id_len prefix.
        if cursor.len() < 4 {
            eprintln!(
                "WARN: {} truncated mid-record; falling back to full parse",
                path.display()
            );
            return None;
        }
        let id_len = read_u32_le(&mut cursor) as usize;
        if cursor.len() < id_len + 16 {
            eprintln!(
                "WARN: {} truncated mid-record; falling back to full parse",
                path.display()
            );
            return None;
        }
        let id_bytes = read_bytes(&mut cursor, id_len);
        let id_off = ids_pool.len() as u32;
        ids_pool.push_str(&String::from_utf8_lossy(id_bytes));
        let id_len = ids_pool.len() as u32 - id_off;
        let field_length = read_u32_le(&mut cursor);
        let offset = read_u64_le(&mut cursor);
        let length = read_u32_le(&mut cursor);
        entries.push(DocIndexEntry {
            id_off,
            id_len,
            field_length,
            offset,
            length,
        });
    }
    ids_pool.shrink_to_fit();
    Some((DocIndex { ids_pool, entries }, cursor.to_vec()))
}

// ─── Atomic file rewrite ────────────────────────────────────────────────────

// Footer and offsets rewrites on a published segment go through
// `kosha_core::atomic_write` (temp file + rename): a search reading the
// segment concurrently sees the old or the new file, never a short one.
use kosha_core::atomic_write;

// ─── Binary read helpers ────────────────────────────────────────────────────

fn read_u32_le(cursor: &mut &[u8]) -> u32 {
    let mut buf = [0u8; 4];
    buf.copy_from_slice(&cursor[..4]);
    *cursor = &cursor[4..];
    u32::from_le_bytes(buf)
}
fn read_u64_le(cursor: &mut &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&cursor[..8]);
    *cursor = &cursor[8..];
    u64::from_le_bytes(buf)
}
fn read_f32_le(cursor: &mut &[u8]) -> f32 {
    let mut buf = [0u8; 4];
    buf.copy_from_slice(&cursor[..4]);
    *cursor = &cursor[4..];
    f32::from_le_bytes(buf)
}
/// Bounds-checked little-endian reads for the legacy (pre-v2) stream
/// formats, which used to slice unchecked and panic on a damaged file
/// (#257). Every read past the end is `CorruptSegment`.
struct Checked<'a> {
    data: &'a [u8],
    what: &'static str,
}

impl<'a> Checked<'a> {
    fn new(data: &'a [u8], what: &'static str) -> Self {
        Self { data, what }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], KoshaError> {
        if self.data.len() < n {
            return Err(KoshaError::CorruptSegment(format!(
                "{}: truncated ({n} bytes wanted, {} left)",
                self.what,
                self.data.len()
            )));
        }
        let (head, rest) = self.data.split_at(n);
        self.data = rest;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], KoshaError> {
        let mut out = [0u8; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, KoshaError> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, KoshaError> {
        self.array().map(u32::from_le_bytes)
    }
    fn i64(&mut self) -> Result<i64, KoshaError> {
        self.array().map(i64::from_le_bytes)
    }
    fn f32(&mut self) -> Result<f32, KoshaError> {
        self.array().map(f32::from_le_bytes)
    }
    fn f64(&mut self) -> Result<f64, KoshaError> {
        self.array().map(f64::from_le_bytes)
    }
    fn text(&mut self, len: usize) -> Result<String, KoshaError> {
        Ok(String::from_utf8_lossy(self.take(len)?).into_owned())
    }

    /// A capacity for `count` items of at least `min_bytes` each that the
    /// remaining bytes can actually hold, so a corrupt count cannot
    /// trigger a huge allocation.
    fn capacity(&self, count: usize, min_bytes: usize) -> usize {
        count.min(self.data.len() / min_bytes.max(1))
    }
}

fn read_bytes<'a>(cursor: &mut &'a [u8], len: usize) -> &'a [u8] {
    let result = &cursor[..len];
    *cursor = &cursor[len..];
    result
}

// ─── Tokenizer ──────────────────────────────────────────────────────────────

/// The legacy `standard@1` chain — what every segment without a footer
/// `analysis` was written with. Prefer [`Analyzer`] (or
/// [`analyze_query_for_segment`]) for anything that must match a specific
/// segment's terms.
pub fn tokenize(text: &str) -> Vec<String> {
    text.split_whitespace()
        .flat_map(|word| {
            let w = word.trim_matches(|c: char| c.is_ascii_punctuation());
            if w.is_empty() {
                None
            } else {
                Some(w.to_lowercase())
            }
        })
        .collect()
}

pub fn tokenize_with_positions(text: &str) -> Vec<(String, u32)> {
    text.split_whitespace()
        .scan(0u32, |pos, word| {
            let w = word.trim_matches(|c: char| c.is_ascii_punctuation());
            if w.is_empty() {
                Some(None)
            } else {
                let p = *pos;
                *pos += 1;
                Some(Some((w.to_lowercase(), p)))
            }
        })
        .flatten()
        .collect()
}

fn chrono_like_now() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = dur.as_secs();
    let (year, month, day) = days_to_date((secs / 86400) as i64);
    let h = (secs % 86400) / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        year, month, day, h, m, s
    )
}

fn days_to_date(mut days: i64) -> (i64, i64, i64) {
    days += 719468;
    let era = if days >= 0 { days } else { days - 146096 } / 146097;
    let doe = days - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn probe_score_default_alpha_is_raw_distance_and_one_is_the_pre_384_bound() {
        // Default (#458): raw centroid distance. alpha=1 stays
        // bit-identical to the pre-#384 `(d - r).max(0.0)` lower bound.
        for &(d, r) in &[(0.7f32, 0.3f32), (0.2, 0.5), (1.3, 0.0), (0.41, 0.41)] {
            assert_eq!(
                centroid_probe_score(d, r, DEFAULT_KNN_PROBE_RADIUS_ALPHA).to_bits(),
                d.to_bits()
            );
            assert_eq!(
                centroid_probe_score(d, r, 1.0).to_bits(),
                (d - r).max(0.0).to_bits()
            );
        }
        assert_eq!(parse_probe_radius_alpha(None), 0.0);
        assert_eq!(parse_probe_radius_alpha(Some("")), 0.0);
    }

    #[test]
    fn probe_score_alpha_zero_is_raw_distance_and_reorders_postings() {
        assert_eq!(centroid_probe_score(0.7, 0.3, 0.0), 0.7);
        assert!((centroid_probe_score(0.7, 0.4, 0.5) - 0.5).abs() < 1e-6);
        // A diffuse posting (far centroid, big radius) outranks a tight
        // near one under the full bound, and loses to it under raw
        // distance: the reordering the #384 experiment measures.
        let (near_tight, far_diffuse) = ((0.30f32, 0.05f32), (0.60f32, 0.45f32));
        let score = |(d, r): (f32, f32), a| centroid_probe_score(d, r, a);
        assert!(score(far_diffuse, 1.0) < score(near_tight, 1.0));
        assert!(score(far_diffuse, 0.0) > score(near_tight, 0.0));
    }

    #[test]
    fn probe_radius_alpha_parse_rejects_bad_values() {
        assert_eq!(parse_probe_radius_alpha(Some("1")), 1.0);
        assert_eq!(parse_probe_radius_alpha(Some(" 0.5 ")), 0.5);
        for bad in ["-0.1", "NaN", "inf", "abc"] {
            assert_eq!(
                parse_probe_radius_alpha(Some(bad)),
                DEFAULT_KNN_PROBE_RADIUS_ALPHA,
                "{bad}"
            );
        }
    }

    // `cap`'s `total_allocated()` (bytes ever requested, including
    // already-freed — requires its `stats` feature) rather than
    // `allocated()` (net/current-live, what `kosha-query`'s benches use for
    // a different purpose): a large transient buffer that's read and
    // dropped *within* `load_vector_index` before it returns would net to
    // ~0 on a live-bytes counter, making that idiom blind to exactly the
    // bug this test exists to catch.
    #[global_allocator]
    static ALLOC: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

    #[test]
    fn vector_reassign_radius_parses_a_bounded_integer() {
        assert_eq!(parse_vector_reassign_radius(None), None);
        assert_eq!(parse_vector_reassign_radius(Some("")), None);
        assert_eq!(parse_vector_reassign_radius(Some(" 64 ")), Some(64));
        assert_eq!(parse_vector_reassign_radius(Some("0")), None);
        assert_eq!(parse_vector_reassign_radius(Some("5000")), None);
        assert_eq!(parse_vector_reassign_radius(Some("lots")), None);
    }

    #[test]
    fn vector_build_refine_parses_on_off_and_defaults_on() {
        for raw in [
            None,
            Some(""),
            Some("on"),
            Some(" ON "),
            Some("true"),
            Some("1"),
        ] {
            assert!(parse_vector_build_refine(raw), "{raw:?}");
        }
        for raw in [Some("off"), Some("Off"), Some("false"), Some("0")] {
            assert!(!parse_vector_build_refine(raw), "{raw:?}");
        }
        assert!(parse_vector_build_refine(Some("bogus")));
    }

    #[test]
    fn dot_lanes_default_to_eight_and_agree_up_to_rounding() {
        for raw in [None, Some(""), Some("8"), Some(" 8 "), Some("12")] {
            assert_eq!(DotLanes::parse(raw), DotLanes::Eight, "{raw:?}");
        }
        assert_eq!(DotLanes::parse(Some("16")), DotLanes::Sixteen);
        assert_eq!(DotLanes::parse(Some("32")), DotLanes::ThirtyTwo);
        assert_eq!(DotLanes::parse(Some("64")), DotLanes::SixtyFour);
        let a: Vec<f32> = (0..1027)
            .map(|i| ((i * 37 % 101) as f32 - 50.0) / 50.0)
            .collect();
        let b: Vec<f32> = (0..1027)
            .map(|i| ((i * 53 % 97) as f32 - 48.0) / 48.0)
            .collect();
        // The default is the existing kernels, bit for bit.
        assert_eq!(
            DotLanes::Eight.dot(&a, &b),
            kosha_vector_spfresh::dot(&a, &b)
        );
        assert_eq!(
            DotLanes::Eight.cosine_similarity(&a, &b),
            kosha_vector_spfresh::cosine_similarity(&a, &b)
        );
        let zero = vec![0.0f32; 1027];
        for lanes in [
            DotLanes::Eight,
            DotLanes::Sixteen,
            DotLanes::ThirtyTwo,
            DotLanes::SixtyFour,
        ] {
            let d = lanes.dot(&a, &b);
            assert!(
                (d - kosha_vector_spfresh::dot(&a, &b)).abs() < 1e-3,
                "{lanes:?}"
            );
            let c = lanes.cosine_similarity(&a, &b);
            let expected = kosha_vector_spfresh::cosine_similarity(&a, &b);
            assert!((c - expected).abs() < 1e-5, "{lanes:?}: {c} vs {expected}");
            assert_eq!(lanes.cosine_similarity(&a, &zero), 0.0, "{lanes:?}");
        }
    }

    #[test]
    fn vector_kernels_summary_names_the_effective_settings() {
        use kosha_vector_spfresh::RaBitQEstimator;
        assert_eq!(
            format_vector_kernels_summary(DotLanes::Eight, RaBitQEstimator::Lut, &[]),
            "vector kernels (#382, experimental): dot_lanes=8 rabitq_estimator=lut \
             x86_features=baseline"
        );
        assert_eq!(
            format_vector_kernels_summary(
                DotLanes::ThirtyTwo,
                RaBitQEstimator::Popcount4,
                &["popcnt", "avx2", "fma", "bmi2"]
            ),
            "vector kernels (#382, experimental): dot_lanes=32 rabitq_estimator=popcount \
             x86_features=popcnt,avx2,fma,bmi2"
        );
    }

    #[test]
    fn rabitq_estimator_defaults_to_lut() {
        use kosha_vector_spfresh::RaBitQEstimator;
        for raw in [None, Some(""), Some(" "), Some("lut"), Some("bogus")] {
            assert_eq!(parse_rabitq_estimator(raw), RaBitQEstimator::Lut, "{raw:?}");
        }
        for raw in [Some("popcount"), Some(" Popcount4 ")] {
            assert_eq!(
                parse_rabitq_estimator(raw),
                RaBitQEstimator::Popcount4,
                "{raw:?}"
            );
        }
    }

    /// Serialize an inverted index in the legacy v1 stream layout — the
    /// exact bytes `write_inverted_index` produced before v2 — so the
    /// fallback path can be tested against segments that predate the
    /// format change.
    fn serialize_legacy_inverted(index: &HashMap<String, Vec<Posting>>) -> Vec<u8> {
        let mut terms: Vec<&String> = index.keys().collect();
        terms.sort();
        let mut buf = Vec::new();
        buf.extend_from_slice(&(terms.len() as u32).to_le_bytes());
        for term_str in terms {
            let postings = &index[term_str];
            let term_bytes = term_str.as_bytes();
            buf.extend_from_slice(&(term_bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(term_bytes);
            // v1 wrote the postings count twice (df + count).
            buf.extend_from_slice(&(postings.len() as u32).to_le_bytes());
            buf.extend_from_slice(&(postings.len() as u32).to_le_bytes());
            for posting in postings {
                buf.extend_from_slice(&posting.doc_id.to_le_bytes());
                buf.extend_from_slice(&posting.term_frequency.to_le_bytes());
                buf.extend_from_slice(&(posting.positions.len() as u32).to_le_bytes());
                for &pos in &posting.positions {
                    buf.extend_from_slice(&pos.to_le_bytes());
                }
            }
        }
        buf
    }

    fn serialize_inline_v2_inverted(index: &HashMap<String, Vec<Posting>>) -> Vec<u8> {
        let mut terms: Vec<&String> = index.keys().collect();
        terms.sort();

        let mut pool: Vec<u8> = Vec::new();
        let mut postings_buf: Vec<u8> = Vec::new();
        let mut entries: Vec<(u64, u32, u64, u32)> = Vec::with_capacity(terms.len());
        for term_str in &terms {
            let postings = &index[*term_str];
            let term_off = pool.len() as u64;
            pool.extend_from_slice(term_str.as_bytes());
            let p_off = postings_buf.len() as u64;
            postings_buf.extend_from_slice(&(postings.len() as u32).to_le_bytes());
            for posting in postings {
                postings_buf.extend_from_slice(&posting.doc_id.to_le_bytes());
                postings_buf.extend_from_slice(&posting.term_frequency.to_le_bytes());
                postings_buf.extend_from_slice(&(posting.positions.len() as u32).to_le_bytes());
                for &pos in &posting.positions {
                    postings_buf.extend_from_slice(&pos.to_le_bytes());
                }
            }
            let p_len = (postings_buf.len() as u64 - p_off) as u32;
            entries.push((term_off, term_str.len() as u32, p_off, p_len));
        }

        let table_len = entries.len() as u64 * INVERTED_TABLE_ENTRY_LEN as u64;
        let pool_base = INVERTED_HEADER_LEN as u64 + table_len;
        let postings_base = pool_base + pool.len() as u64;
        let mut buf = Vec::with_capacity(postings_base as usize + postings_buf.len());
        buf.extend_from_slice(&INVERTED_MAGIC.to_le_bytes());
        buf.extend_from_slice(&INLINE_INVERTED_VERSION.to_le_bytes());
        buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        buf.extend_from_slice(&0u32.to_le_bytes());
        for (term_off, term_len, p_off, p_len) in entries {
            buf.extend_from_slice(&(pool_base + term_off).to_le_bytes());
            buf.extend_from_slice(&term_len.to_le_bytes());
            buf.extend_from_slice(&(postings_base + p_off).to_le_bytes());
            buf.extend_from_slice(&p_len.to_le_bytes());
        }
        buf.extend_from_slice(&pool);
        buf.extend_from_slice(&postings_buf);
        buf
    }

    fn write_fixed_split_inverted(dir: &Path, index: &HashMap<String, Vec<Posting>>) {
        let mut terms: Vec<&String> = index.keys().collect();
        terms.sort();

        let mut pool: Vec<u8> = Vec::new();
        let mut posting_blobs: Vec<Vec<u8>> =
            (0..POSTING_BLOB_SHARDS).map(|_| Vec::new()).collect();
        let mut entries: Vec<(u64, u32, u32, u64, u32)> = Vec::with_capacity(terms.len());
        for term_str in &terms {
            let postings = &index[*term_str];
            let term_off = pool.len() as u64;
            pool.extend_from_slice(term_str.as_bytes());
            let blob_id = posting_blob_id_for_term(term_str) as u32;
            let blob = &mut posting_blobs[blob_id as usize];
            let p_off = blob.len() as u64;
            blob.extend_from_slice(&(postings.len() as u32).to_le_bytes());
            for posting in postings {
                blob.extend_from_slice(&posting.doc_id.to_le_bytes());
                blob.extend_from_slice(&posting.term_frequency.to_le_bytes());
                blob.extend_from_slice(&(posting.positions.len() as u32).to_le_bytes());
                for &pos in &posting.positions {
                    blob.extend_from_slice(&pos.to_le_bytes());
                }
            }
            let p_len = (blob.len() as u64 - p_off) as u32;
            entries.push((term_off, term_str.len() as u32, blob_id, p_off, p_len));
        }

        let table_len = entries.len() as u64 * SPLIT_INVERTED_TABLE_ENTRY_LEN as u64;
        let pool_base = INVERTED_HEADER_LEN as u64 + table_len;
        let mut buf = Vec::with_capacity(pool_base as usize + pool.len());
        buf.extend_from_slice(&INVERTED_MAGIC.to_le_bytes());
        buf.extend_from_slice(&FIXED_SPLIT_INVERTED_VERSION.to_le_bytes());
        buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        buf.extend_from_slice(&(POSTING_BLOB_SHARDS as u32).to_le_bytes());
        for (term_off, term_len, blob_id, p_off, p_len) in entries {
            buf.extend_from_slice(&(pool_base + term_off).to_le_bytes());
            buf.extend_from_slice(&term_len.to_le_bytes());
            buf.extend_from_slice(&blob_id.to_le_bytes());
            buf.extend_from_slice(&p_off.to_le_bytes());
            buf.extend_from_slice(&p_len.to_le_bytes());
            buf.extend_from_slice(&0u32.to_le_bytes());
        }
        buf.extend_from_slice(&pool);
        fs::write(dir.join("inverted.idx"), maybe_compress_inverted(&buf)).unwrap();
        for (blob_id, blob) in posting_blobs.into_iter().enumerate() {
            if !blob.is_empty() {
                fs::write(
                    dir.join(posting_blob_file_for_id(blob_id)),
                    maybe_compress_inverted(&blob),
                )
                .unwrap();
            }
        }
    }

    /// Build a two-doc segment and return (dir, the writer's in-memory
    /// inverted index captured before finalize) for fidelity comparisons.
    fn write_inverted_fixture(dir: &Path) -> HashMap<String, Vec<Posting>> {
        let _ = fs::remove_dir_all(dir);
        let mut w = SegmentWriter::new(SegmentId("test".into()), dir.to_path_buf());
        w.add_document(
            DocumentId("d1".into()),
            vec![Field::text("t", "quick brown fox jumps")],
        );
        w.add_document(
            DocumentId("d2".into()),
            vec![Field::text("t", "quick fox is quick indeed")],
        );
        let expected = w.inverted_index.clone();
        w.finalize(Bm25Params::default()).unwrap();
        expected
    }

    #[test]
    fn split_inverted_roundtrips_identically_to_writer_state() {
        // The lazy on-demand decode must return byte-for-byte the same
        // postings (doc ids, tfs, positions, order) the writer held in
        // memory — for every term, plus sorted all_terms and negative
        // lookups.
        let dir = std::env::temp_dir().join("kosha-test-inverted-v2-roundtrip");
        let expected = write_inverted_fixture(&dir);

        // Sanity: the file on disk really is the split layout, at the
        // writer's version (v6 by default since #386).
        let raw = fs::read(dir.join("inverted.idx")).unwrap();
        assert!(
            SplitInvertedIndex::detect(&raw),
            "writer should emit the split magic-prefixed layout"
        );
        assert_eq!(
            u32::from_le_bytes(raw[4..8].try_into().unwrap()),
            postings_write_version(),
            "writer should emit the configured skip-split version"
        );

        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(
            matches!(r.inverted.get(), Some(InvertedAccess::Split(_))),
            "split v4 file must open on the split lazy path"
        );
        for (term, postings) in &expected {
            let got = r
                .postings(term)
                .unwrap_or_else(|| panic!("missing term {term}"));
            assert_eq!(&*got, postings.as_slice(), "postings mismatch for {term}");
            assert!(r.contains_term(term));
        }
        // `all_terms` lists the combined index only (#249).
        let mut expected_terms: Vec<&str> = expected
            .keys()
            .map(|s| s.as_str())
            .filter(|t| !kosha_core::fields::is_field_key(t))
            .collect();
        expected_terms.sort();
        assert_eq!(r.all_terms(), expected_terms);
        assert!(r.postings("absent-term").is_none());
        assert!(!r.contains_term("absent-term"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn fixed_split_v3_inverted_still_opens() {
        let dir = std::env::temp_dir().join("kosha-test-inverted-v3-fallback");
        let expected = write_inverted_fixture(&dir);
        write_fixed_split_inverted(&dir, &expected);

        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(
            matches!(r.inverted.get(), Some(InvertedAccess::Split(_))),
            "v3 split file must still open on the split path"
        );
        for (term, postings) in &expected {
            let got = r
                .postings(term)
                .unwrap_or_else(|| panic!("missing term {term}"));
            assert_eq!(&*got, postings.as_slice(), "postings mismatch for {term}");
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn varint_delta_postings_roundtrip() {
        let postings = vec![
            Posting {
                doc_id: 7,
                term_frequency: 2,
                positions: vec![3, 9],
            },
            Posting {
                doc_id: 31,
                term_frequency: 3,
                positions: vec![1, 4, 12],
            },
        ];
        let mut encoded = Vec::new();
        write_postings_varint_delta(&mut encoded, &postings);
        let (decoded, _) = decode_postings_varint_delta_bytes(&encoded).unwrap();
        assert_eq!(decoded, postings);
    }

    #[test]
    fn inline_v2_inverted_still_opens_via_lazy_fallback() {
        let dir = std::env::temp_dir().join("kosha-test-inverted-v2-fallback");
        let expected = write_inverted_fixture(&dir);

        fs::write(
            dir.join("inverted.idx"),
            serialize_inline_v2_inverted(&expected),
        )
        .unwrap();

        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(
            matches!(r.inverted.get(), Some(InvertedAccess::Lazy(_))),
            "inline v2 file must still open on the lazy fallback path"
        );
        for (term, postings) in &expected {
            let got = r
                .postings(term)
                .unwrap_or_else(|| panic!("missing term {term}"));
            assert_eq!(&*got, postings.as_slice(), "postings mismatch for {term}");
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn compressed_toc_and_blobs_roundtrip_through_split_reader() {
        // The zstd wrapper applies independently to the TOC and to each
        // posting blob shard; the reader must unwrap both transparently
        // and serve identical postings.
        let dir = std::env::temp_dir().join("kosha-test-inverted-compressed");
        let expected = write_inverted_fixture(&dir);

        // Force-wrap every artifact, bypassing maybe_compress_inverted's
        // small-file threshold so tiny fixtures still exercise the path.
        let mut wrapped = 0;
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if name == "inverted.idx" || name.starts_with("postings-") {
                let raw = fs::read(&path).unwrap();
                let compressed = zstd::bulk::compress(&raw, INVERTED_COMPRESSION_LEVEL).unwrap();
                fs::write(&path, wrap_compressed_inverted(raw.len(), &compressed)).unwrap();
                wrapped += 1;
            }
        }
        assert!(
            wrapped >= 2,
            "fixture must have a TOC and at least one blob"
        );

        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(
            matches!(r.inverted.get(), Some(InvertedAccess::Split(_))),
            "compressed TOC must unwrap onto the split path"
        );
        for (term, postings) in &expected {
            let got = r
                .postings(term)
                .unwrap_or_else(|| panic!("missing term {term}"));
            assert_eq!(&*got, postings.as_slice(), "postings mismatch for {term}");
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn posting_blob_gate_detects_compressed_toc() {
        // Regression: the server's hydration path asks
        // `inverted_uses_posting_blobs` before fetching `postings-*.bin`
        // from object storage, and filters its missing-file guard on the
        // same answer. A KIZC-wrapped TOC must still read as a split
        // index — returning false made hydration skip every posting blob
        // and cold searches silently scored zero hits.
        let dir = std::env::temp_dir().join("kosha-test-posting-blob-gate");
        write_inverted_fixture(&dir);
        assert!(
            inverted_uses_posting_blobs(&dir),
            "raw split TOC must be detected"
        );

        let path = dir.join("inverted.idx");
        let raw = fs::read(&path).unwrap();
        let compressed = zstd::bulk::compress(&raw, INVERTED_COMPRESSION_LEVEL).unwrap();
        fs::write(&path, wrap_compressed_inverted(raw.len(), &compressed)).unwrap();
        assert!(
            inverted_uses_posting_blobs(&dir),
            "KIZC-wrapped split TOC must be detected"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn postings_for_terms_preserves_requested_order() {
        // The output order is load-bearing: scoring paths sum per-term
        // float scores in this order and promise deterministic pages.
        // Request terms in a chosen order twice — once fully cache-cold
        // (batched blob decode used to emit in HashMap iteration order)
        // and once fully cache-warm (hits used to jump the queue) — and
        // both must come back exactly as requested.
        let dir = std::env::temp_dir().join("kosha-test-postings-order");
        let expected = write_inverted_fixture(&dir);
        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(
            r.has_ordered_postings(),
            "current writer output must advertise ordered postings"
        );

        let mut terms: Vec<String> = expected.keys().cloned().collect();
        terms.sort();
        terms.reverse(); // deliberately not the TOC's sorted order
        for pass in ["cold", "warm"] {
            let got: Vec<&str> = r
                .postings_for_terms(&terms)
                .iter()
                .map(|(t, _)| *t)
                .collect();
            let want: Vec<&str> = terms.iter().map(|s| s.as_str()).collect();
            assert_eq!(got, want, "{pass} pass must preserve requested order");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_block_rejects_corrupted_doc_delta() {
        // One flipped bit in a scoring doc-delta varint used to "decode"
        // fine — every doc_id after it silently shifted, and BM25 scored
        // the wrong documents with no error anywhere. The block's decoded
        // end must land exactly on the skip entry's last_doc_id.
        let postings: Vec<Posting> = (0..300)
            .map(|i| Posting {
                doc_id: i * 3, // gaps so deltas are multi-valued
                term_frequency: (i % 7) + 1,
                positions: vec![i],
            })
            .collect();
        let doc_records: Vec<DocRecord> = (0..=897)
            .map(|i| DocRecord {
                doc_id: DocumentId(format!("d{i}")),
                doc_seq: i,
                field_length: 10,
                fields: Vec::new(),
            })
            .collect();
        let mut span = Vec::new();
        write_postings_skip_split(
            &mut span,
            &postings,
            &doc_records
                .iter()
                .map(|r| r.field_length)
                .collect::<Vec<_>>(),
        );

        let clean = BlockedTermPostings::parse(Arc::new(span.clone()), SKIP_SPLIT_INVERTED_VERSION)
            .unwrap();
        let mut buf = Vec::new();
        assert!(clean.read_block(0, &mut buf), "clean block must decode");
        assert!(
            clean.decode_full("term").is_some(),
            "clean span must full-decode"
        );

        // Corrupt one byte in the middle of block 0's scoring bytes. The
        // skip table still parses; only the decoded doc chain breaks.
        let scoring_mid = span.len() / 2;
        let mut corrupted = span.clone();
        corrupted[scoring_mid] ^= 0x01;
        if let Some(parsed) =
            BlockedTermPostings::parse(Arc::new(corrupted), SKIP_SPLIT_INVERTED_VERSION)
        {
            let mut any_block_failed = false;
            let mut buf = Vec::new();
            for b in 0..parsed.block_count() {
                if !parsed.read_block(b, &mut buf) {
                    any_block_failed = true;
                }
            }
            assert!(
                any_block_failed || parsed.decode_full("term").is_none(),
                "a corrupted span must fail some decode closed, never \
                 return shifted doc_ids as success"
            );
        }
    }

    #[test]
    fn decode_full_rejects_oversized_position_count() {
        // A corrupt positions-count varint used to drive
        // Vec::with_capacity(up to u32::MAX) — a multi-gigabyte allocation
        // request that aborts the process. Every position needs at least
        // one byte, so a valid count can never exceed the remaining
        // buffer; the decode must fail closed instead.
        let postings: Vec<Posting> = (0..4)
            .map(|i| Posting {
                doc_id: i,
                term_frequency: 1,
                positions: vec![1, 2],
            })
            .collect();
        let doc_records: Vec<DocRecord> = (0..4)
            .map(|i| DocRecord {
                doc_id: DocumentId(format!("d{i}")),
                doc_seq: i,
                field_length: 10,
                fields: Vec::new(),
            })
            .collect();
        let mut span = Vec::new();
        write_postings_skip_split(
            &mut span,
            &postings,
            &doc_records
                .iter()
                .map(|r| r.field_length)
                .collect::<Vec<_>>(),
        );

        let clean = BlockedTermPostings::parse(Arc::new(span.clone()), SKIP_SPLIT_INVERTED_VERSION)
            .unwrap();
        let (decoded, _) = clean.decode_full("term").unwrap();
        assert_eq!(decoded.len(), 4);

        // The positions section trails the span; overwrite its first
        // varint (the first posting's n_positions) with a 5-byte varint
        // encoding ~u32::MAX.
        let scoring_bytes: usize = (0..clean.block_count())
            .map(|b| {
                let s = clean.summary(b);
                (s.scoring_end - s.scoring_start) as usize
            })
            .sum();
        let positions_start = clean.scoring_base as usize + scoring_bytes;
        let mut corrupted = span.clone();
        corrupted.truncate(positions_start);
        corrupted.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
        let parsed = BlockedTermPostings::parse(Arc::new(corrupted), SKIP_SPLIT_INVERTED_VERSION)
            .expect("skip table untouched — parse must still succeed");
        assert!(
            parsed.decode_full("term").is_none(),
            "oversized position count must fail closed, not allocate"
        );
    }

    #[test]
    fn scoring_postings_for_terms_preserves_requested_order() {
        // Same load-bearing property as `postings_for_terms_preserves_
        // requested_order`, but for the v5 block-lazy scoring path
        // (`SegmentReader::scoring_postings_for_terms` /
        // `SplitInvertedIndex::scoring_postings_for_terms`): the WAND
        // leapfrog join sums per-term float scores in whatever order this
        // returns, so cache-hits-first / HashMap-iteration-order output
        // would let two runs of the same query swap docs tied at a page
        // boundary. Request terms out of TOC order, cold then warm.
        let dir = std::env::temp_dir().join("kosha-test-scoring-postings-order");
        let expected = write_inverted_fixture(&dir);
        let r = SegmentReader::open(dir.clone()).unwrap();

        let mut terms: Vec<String> = expected.keys().cloned().collect();
        terms.sort();
        terms.reverse(); // deliberately not the TOC's sorted order
        for pass in ["cold", "warm"] {
            let got: Vec<&str> = r
                .scoring_postings_for_terms(&terms)
                .iter()
                .map(|(t, _)| *t)
                .collect();
            let want: Vec<&str> = terms.iter().map(|s| s.as_str()).collect();
            assert_eq!(
                got, want,
                "{pass} pass must preserve requested order on the scoring path"
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn postings_for_terms_matches_individual_lookup() {
        let dir = std::env::temp_dir().join("kosha-test-postings-batch");
        let expected = write_inverted_fixture(&dir);
        let r = SegmentReader::open(dir.clone()).unwrap();

        let terms = vec![
            "quick".to_string(),
            "brown".to_string(),
            "missing".to_string(),
        ];
        let batch = r.postings_for_terms(&terms);
        let got: HashMap<&str, Vec<Posting>> = batch
            .into_iter()
            .map(|(term, postings)| (term, postings.into_owned()))
            .collect();

        assert_eq!(got.get("quick"), expected.get("quick"));
        assert_eq!(got.get("brown"), expected.get("brown"));
        assert!(!got.contains_key("missing"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_v1_inverted_still_opens_via_eager_fallback() {
        // Segments already on disk/S3 keep the v1 stream layout — the
        // reader must detect the missing magic and fall back to the eager
        // parse with identical query results.
        let dir = std::env::temp_dir().join("kosha-test-inverted-v1-fallback");
        let expected = write_inverted_fixture(&dir);

        // Overwrite the v2 file with the same index serialized as v1.
        fs::write(
            dir.join("inverted.idx"),
            serialize_legacy_inverted(&expected),
        )
        .unwrap();

        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(
            matches!(r.inverted.get(), Some(InvertedAccess::Eager(_))),
            "v1 file must open on the eager fallback path"
        );
        assert!(
            !r.has_ordered_postings(),
            "eager v1 postings carry no ordering guarantee — order-sensitive \
             query paths (WAND leapfrog) must not run on them"
        );
        for (term, postings) in &expected {
            let got = r
                .postings(term)
                .unwrap_or_else(|| panic!("missing term {term}"));
            assert_eq!(&*got, postings.as_slice(), "postings mismatch for {term}");
        }
        // `all_terms` lists the combined index only (#249).
        let mut expected_terms: Vec<&str> = expected
            .keys()
            .map(|s| s.as_str())
            .filter(|t| !kosha_core::fields::is_field_key(t))
            .collect();
        expected_terms.sort();
        assert_eq!(r.all_terms(), expected_terms);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn v2_inverted_with_truncated_table_is_a_clean_corrupt_error() {
        // A v2 header whose term table extends past EOF must fail open
        // with CorruptSegment — never a panic, never silent garbage.
        let dir = std::env::temp_dir().join("kosha-test-inverted-v2-truncated");
        write_inverted_fixture(&dir);

        let raw = fs::read(dir.join("inverted.idx")).unwrap();
        // Keep the header (claiming the full term count) but cut the file
        // off in the middle of the term table.
        fs::write(dir.join("inverted.idx"), &raw[..INVERTED_HEADER_LEN + 3]).unwrap();

        match SegmentReader::open(dir.clone()) {
            Err(KoshaError::CorruptSegment(msg)) => {
                assert!(msg.contains("inverted.idx"), "unexpected message: {msg}")
            }
            Err(other) => panic!("expected CorruptSegment, got {other}"),
            Ok(_) => panic!("expected CorruptSegment, got a successful open"),
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn v2_postings_cache_serves_shared_decode_and_respects_budget() {
        // Repeated lookups of the same term must return the same shared
        // decode (pointer-equal Arc — the warm-path amortization the cache
        // exists for), and the byte budget must actually evict.
        let dir = std::env::temp_dir().join("kosha-test-postings-cache");
        write_inverted_fixture(&dir);
        let r = SegmentReader::open(dir.clone()).unwrap();

        // Second-touch admission: lookup 1 records the miss (no insert),
        // lookup 2 misses again → admitted and cached, lookup 3 hits.
        let first = r.postings("quick").unwrap();
        let second = r.postings("quick").unwrap();
        if let (PostingsRef::Shared(a), PostingsRef::Shared(b)) = (&first, &second) {
            assert!(
                !Arc::ptr_eq(a, b),
                "first two lookups are both misses under second-touch admission"
            );
        } else {
            panic!("v2 segment must return shared postings handles");
        }
        let third = r.postings("quick").unwrap();
        match (&second, &third) {
            (PostingsRef::Shared(a), PostingsRef::Shared(b)) => {
                assert!(
                    Arc::ptr_eq(a, b),
                    "third lookup must be a cache hit sharing the admitted decode"
                );
            }
            _ => panic!("v2 segment must return shared postings handles"),
        }

        // Budget-eviction behavior on the cache itself: two entries whose
        // combined size exceeds the budget can't both stay resident.
        static COUNTERS: PostingsCacheCounters = PostingsCacheCounters::new();
        let cache = PostingsCache::new(100, None, &COUNTERS);
        let big = Arc::new(vec![Posting {
            doc_id: 1,
            term_frequency: 1,
            positions: vec![0],
        }]);
        cache.insert(0, Arc::clone(&big), 60);
        cache.insert(1, Arc::clone(&big), 60);
        assert!(
            cache.get(0).is_none(),
            "oldest entry must be evicted once the byte budget is exceeded"
        );
        assert!(cache.get(1).is_some());
        // An entry larger than the whole budget is never cached (it would
        // evict everything and still churn).
        cache.insert(2, big, 1000);
        assert!(cache.get(2).is_none());
        assert!(!cache.admit_on_miss(3));
        assert_eq!(
            COUNTERS.snapshot(),
            PostingsCacheStats {
                hits: 1,
                misses: 1,
                evictions: 1,
                bytes: 60,
            }
        );
        drop(cache);
        assert_eq!(COUNTERS.snapshot().bytes, 0);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn v2_inverted_corrupt_postings_region_degrades_to_missing_term() {
        // Open-time validation deliberately covers only the table (scanning
        // the postings region would be the eager parse v2 exists to avoid).
        // A corrupt postings span must therefore surface at decode time as
        // a bounds-checked None — not a panic inside a scoring thread.
        let dir = std::env::temp_dir().join("kosha-test-inverted-v2-bad-postings");
        let expected = write_inverted_fixture(&dir);

        fs::write(
            dir.join("inverted.idx"),
            serialize_inline_v2_inverted(&expected),
        )
        .unwrap();
        let mut raw = fs::read(dir.join("inverted.idx")).unwrap();
        // Corrupt the first postings blob's count field to a huge value the
        // span can't physically hold. The first table entry's postings_off
        // is at header + 12, as a u64.
        let p_off_pos = INVERTED_HEADER_LEN + 12;
        let p_off = u64::from_le_bytes(raw[p_off_pos..p_off_pos + 8].try_into().unwrap()) as usize;
        raw[p_off..p_off + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        fs::write(dir.join("inverted.idx"), &raw).unwrap();

        let r = SegmentReader::open(dir.clone()).unwrap();
        // The first table entry: per-field keys (#249) sort first.
        let first_term = expected.keys().min().unwrap().to_string();
        assert!(
            r.postings(&first_term).is_none(),
            "corrupt postings must decode to None, not panic or garbage"
        );
        // Other terms' postings are untouched and must still decode.
        let last_term = r.all_terms().last().unwrap().to_string();
        assert_eq!(
            &*r.postings(&last_term).unwrap(),
            expected[&last_term].as_slice()
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn filters_parse_lazily_on_first_use() {
        // Opening a segment must not parse filters.bin — only a query that
        // actually filters/aggregates/sorts-by-value pays that cost (the
        // eager parse was ~529ms/segment on the worst staging namespace).
        let dir = std::env::temp_dir().join("kosha-test-lazy-filters");
        let _ = fs::remove_dir_all(&dir);
        // The legacy `filters.bin` path; columnar segments have their own
        // tests in `filter_column_format_tests`.
        let mut w =
            SegmentWriter::new(SegmentId("s1".into()), dir.clone()).with_filters_write_version(1);
        w.add_document(
            DocumentId("d1".into()),
            vec![
                Field::text("t", "hello world"),
                Field::keyword("tag", "alpha"),
            ],
        );
        w.finalize(Bm25Params::default()).unwrap();

        let r = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        assert!(
            r.filters.state.lock().unwrap().legacy.is_none(),
            "open must not have parsed filters.bin"
        );
        let store = r.filter_store();
        assert!(store.string_fields.contains_key("tag"));
        assert!(
            r.filters.state.lock().unwrap().legacy.is_some(),
            "first filter_store() call materializes the parse"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cached_reader_sees_filters_hydrated_after_open() {
        // Regression for the filters-skipping-hydration composition bug: a
        // broad query opens (and caches) a segment while filters.bin isn't
        // local; a later filtered query hydrates the file and reuses the
        // cached reader. Snapshotting filters.bin's bytes at open would
        // freeze that reader's filters as empty forever — silently matching
        // nothing. The reader must read the file at first *use* instead.
        let dir = std::env::temp_dir().join("kosha-test-filters-hydrated-late");
        let _ = fs::remove_dir_all(&dir);
        // The legacy `filters.bin` path; columnar segments have their own
        // tests in `filter_column_format_tests`.
        let mut w =
            SegmentWriter::new(SegmentId("s1".into()), dir.clone()).with_filters_write_version(1);
        w.add_document(
            DocumentId("d1".into()),
            vec![
                Field::text("t", "hello world"),
                Field::keyword("tag", "alpha"),
            ],
        );
        w.finalize(Bm25Params::default()).unwrap();

        // Simulate scoring-only hydration: filters.bin not local at open.
        let stash = dir.join("filters.bin.stash");
        fs::rename(dir.join("filters.bin"), &stash).unwrap();
        let r = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        assert!(r.filters.state.lock().unwrap().legacy.is_none());

        // "Hydrate" the file, then use the SAME (cached) reader.
        fs::rename(&stash, dir.join("filters.bin")).unwrap();
        let store = r.filter_store();
        assert!(
            store.string_fields.contains_key("tag"),
            "cached reader must see filters.bin hydrated after it was opened"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cached_reader_recovers_after_first_use_races_hydration() {
        // Regression for the live-production bug this composition-only test
        // above didn't cover: `cached_reader_sees_filters_hydrated_after_open`
        // only exercises "opened before hydration, first *use* after
        // hydration" — but in production the race was "*first use* itself
        // lands before hydration" (a broad/filter-only query touches
        // `filter_store()` while `filters.bin` is still mid-fetch). A
        // `OnceLock`-backed cache would permanently freeze that premature
        // empty parse; every later query against the same cached reader —
        // even long after the file was correctly hydrated — would keep
        // silently matching zero documents. Confirmed live on staging:
        // `filters.bin` byte-verified correct on disk, yet the cached
        // reader's query still returned zero hits.
        let dir = std::env::temp_dir().join("kosha-test-filters-first-use-races-hydration");
        let _ = fs::remove_dir_all(&dir);
        // The legacy `filters.bin` path; columnar segments have their own
        // tests in `filter_column_format_tests`.
        let mut w =
            SegmentWriter::new(SegmentId("s1".into()), dir.clone()).with_filters_write_version(1);
        w.add_document(
            DocumentId("d1".into()),
            vec![
                Field::text("t", "hello world"),
                Field::keyword("tag", "alpha"),
            ],
        );
        w.finalize(Bm25Params::default()).unwrap();

        let stash = dir.join("filters.bin.stash");
        fs::rename(dir.join("filters.bin"), &stash).unwrap();
        let r = SegmentReader::open_with_options(dir.clone(), false).unwrap();

        // First use races hydration: filters.bin isn't local yet.
        let store = r.filter_store();
        assert!(
            !store.string_fields.contains_key("tag"),
            "first use before hydration sees an empty store, as expected"
        );
        assert!(
            r.filters.state.lock().unwrap().legacy.is_none(),
            "an empty read caused by a missing file must not be cached — \
             only a confirmed-present read commits to the cache"
        );

        // Hydration lands; the SAME cached reader is used again.
        fs::rename(&stash, dir.join("filters.bin")).unwrap();
        let store = r.filter_store();
        assert!(
            store.string_fields.contains_key("tag"),
            "second use after hydration must recover — a premature empty \
             first read must not be permanent"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn doc_meta_ids_come_from_the_arena_correctly() {
        // The offsets sidecar's per-doc ids live in one contiguous pool —
        // every doc's id must slice back out exactly, in order.
        let dir = std::env::temp_dir().join("kosha-test-docid-arena");
        let _ = fs::remove_dir_all(&dir);
        let mut w = SegmentWriter::new(SegmentId("s1".into()), dir.clone());
        for i in 0..50 {
            w.add_document(
                DocumentId(format!("doc-{i}-{}", "x".repeat(i % 7))),
                vec![Field::text("t", "hello")],
            );
        }
        w.finalize(Bm25Params::default()).unwrap();

        let r = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        assert!(matches!(
            r.doc_store.get(),
            Some(DocStoreAccess::Lazy { .. })
        ));
        for i in 0..50u32 {
            let meta = r.doc_meta(i).unwrap();
            assert_eq!(
                meta.doc_id,
                format!("doc-{i}-{}", "x".repeat(i as usize % 7))
            );
            assert_eq!(meta.doc_seq, i);
        }
        assert!(r.doc_meta(50).is_none());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn has_local_doc_store_rejects_truncated_and_empty_files() {
        // Regression: an interrupted hydration write can leave a zero-byte
        // or truncated `doc_store.bin` on disk. Existence-as-presence made
        // the searcher skip the hydrator and fail every materialize of a
        // doc past the truncation point ("failed to fill whole buffer"),
        // permanently. The offsets sidecar knows the expected file size —
        // presence must be validated against it.
        let dir = std::env::temp_dir().join("kosha-test-doc-store-truncation");
        write_inverted_fixture(&dir);
        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(r.has_local_doc_store(), "intact file must read as present");

        let bin = dir.join("doc_store.bin");
        let full = fs::read(&bin).unwrap();

        fs::write(&bin, &full[..full.len() / 2]).unwrap();
        assert!(
            !r.has_local_doc_store(),
            "truncated doc_store.bin must read as absent"
        );

        fs::write(&bin, b"").unwrap();
        assert!(
            !r.has_local_doc_store(),
            "zero-byte doc_store.bin must read as absent"
        );

        fs::write(&bin, &full).unwrap();
        assert!(
            r.has_local_doc_store(),
            "restored file must read as present again"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn doc_span_bytes_parse_identically_to_local_reads() {
        // The ranged-read contract: for every doc, slicing exactly
        // `doc_span` out of `doc_store.bin` and parsing it via
        // `doc_record_from_bytes` must equal `doc_record_full`'s local
        // read — this is what page materialization fetches over a ranged
        // S3 GET instead of the whole doc store.
        let dir = std::env::temp_dir().join("kosha-test-doc-span-ranged");
        let _ = fs::remove_dir_all(&dir);
        let mut w = SegmentWriter::new(SegmentId("s1".into()), dir.clone());
        for i in 0..20 {
            w.add_document(
                DocumentId(format!("d{i}")),
                vec![
                    Field::text("content", format!("hello world {}", "pad ".repeat(i * 3))),
                    Field::keyword("tag", if i % 2 == 0 { "even" } else { "odd" }),
                ],
            );
        }
        w.finalize(Bm25Params::default()).unwrap();

        let r = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        assert!(matches!(
            r.doc_store.get(),
            Some(DocStoreAccess::Lazy { .. })
        ));
        assert!(r.has_local_doc_store());

        let store = fs::read(dir.join("doc_store.bin")).unwrap();
        let mut spans = Vec::new();
        for i in 0..20u32 {
            let (offset, length) = r.doc_span(i).unwrap();
            let bytes = &store[offset as usize..(offset + length as u64) as usize];
            spans.push((i, bytes.to_vec()));
            let from_bytes = r.doc_record_from_bytes(i, bytes).unwrap().unwrap();
            let from_disk = r.doc_record_full(i).unwrap().unwrap();
            assert_eq!(from_bytes.doc_id, from_disk.doc_id);
            assert_eq!(from_bytes.field_length, from_disk.field_length);
            assert_eq!(from_bytes.fields.len(), from_disk.fields.len());
            for (a, b) in from_bytes.fields.iter().zip(from_disk.fields.iter()) {
                assert_eq!(a.name, b.name);
                assert_eq!(a.value, b.value);
                assert_eq!(a.field_type, b.field_type);
            }
        }
        assert!(r.doc_span(20).is_none(), "out-of-range doc_seq");

        // Wrong-length buffer = wrong range fetched — must error, not parse
        // garbage.
        let (_, len0) = r.doc_span(0).unwrap();
        assert!(r
            .doc_record_from_bytes(0, &store[..len0 as usize + 1])
            .is_err());

        // With doc_store.bin gone (scoring-set-only hydration), the reader
        // knows it can't serve locally, but remotely-fetched span bytes
        // still materialize every doc.
        fs::remove_file(dir.join("doc_store.bin")).unwrap();
        assert!(!r.has_local_doc_store());
        for (i, bytes) in &spans {
            let rec = r.doc_record_from_bytes(*i, bytes).unwrap().unwrap();
            assert_eq!(rec.doc_id.0, format!("d{i}"));
        }

        // Legacy Eager open (no offsets sidecar): spans don't exist, but
        // records are fully resident so no remote fetch is ever needed.
        fs::write(dir.join("doc_store.bin"), &store).unwrap();
        fs::remove_file(dir.join("doc_store.offsets")).unwrap();
        let legacy = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        assert!(matches!(
            legacy.doc_store.get(),
            Some(DocStoreAccess::Eager(_))
        ));
        assert!(legacy.doc_span(0).is_none());
        assert!(legacy.has_local_doc_store());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn tokenize_with_positions_works() {
        let r = tokenize_with_positions("quick brown fox");
        assert_eq!(
            r,
            vec![
                ("quick".to_string(), 0),
                ("brown".to_string(), 1),
                ("fox".to_string(), 2),
            ]
        );
    }

    #[test]
    fn write_and_read_segment_with_positions() {
        let dir = std::env::temp_dir().join("kosha-test-seg-positions");
        let _ = fs::remove_dir_all(&dir);
        let seg_id = SegmentId("test".into());
        let mut w = SegmentWriter::new(seg_id.clone(), dir.clone());
        w.add_document(
            DocumentId("d1".into()),
            vec![Field::text("t", "quick brown fox")],
        );
        w.add_document(
            DocumentId("d2".into()),
            vec![Field::text("t", "quick fox is quick")],
        );
        w.finalize(Bm25Params::default()).unwrap();

        let r = SegmentReader::open(dir.clone()).unwrap();
        // "quick" appears at positions 0 in d1 and positions 0,3 in d2
        let p = r.postings("quick").unwrap();
        assert_eq!(p.len(), 2);
        assert_eq!(p[0].positions, vec![0]);
        assert_eq!(p[1].positions, vec![0, 3]);

        let _ = fs::remove_dir_all(&dir);
    }

    /// Regression for the bug this fixes: `iter_doc_records` used to
    /// silently drop any `doc_seq` whose read failed instead of surfacing
    /// it — see that method's doc comment for the incident this caused
    /// (compaction quietly losing ~0.24% of a 10M-doc corpus, no crash, no
    /// error). Truncating `doc_store.bin` out from under an intact
    /// `doc_store.offsets` reproduces a read failure for the last document
    /// without touching anything else.
    #[test]
    fn iter_doc_records_surfaces_read_failures_instead_of_dropping_them() {
        let dir = std::env::temp_dir().join("kosha-test-iter-doc-records-error");
        let _ = fs::remove_dir_all(&dir);
        let seg_id = SegmentId("test".into());
        let mut w = SegmentWriter::new(seg_id.clone(), dir.clone());
        for i in 0..5 {
            w.add_document(
                DocumentId(format!("d{i}")),
                vec![Field::text("t", format!("doc number {i}"))],
            );
        }
        w.finalize(Bm25Params::default()).unwrap();

        // doc_store.offsets (built alongside doc_store.bin, still intact)
        // still claims a byte range for the last document that no longer
        // exists once doc_store.bin is truncated — doc_record_full's
        // read_exact for that doc_seq must now fail.
        let doc_store_path = dir.join("doc_store.bin");
        let full = fs::read(&doc_store_path).unwrap();
        fs::write(&doc_store_path, &full[..full.len() - 5]).unwrap();

        let r = SegmentReader::open(dir.clone()).unwrap();
        assert_eq!(
            r.doc_count(),
            5,
            "footer/offsets are untouched by the truncation"
        );

        let results: Vec<_> = r.iter_doc_records().collect();
        assert_eq!(
            results.len(),
            5,
            "the iterator must still produce one item per doc_seq — Err, not a gap"
        );
        assert!(
            results.iter().any(|res| res.is_err()),
            "the doc whose bytes were truncated away must surface as Err"
        );
        assert_eq!(
            results.iter().filter(|res| res.is_ok()).count(),
            4,
            "every doc_seq unaffected by the truncation must still read fine"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn open_with_options_skips_vectors_when_not_requested() {
        // Rewritten for the v2 writer default (`vector_write_version`):
        // segments finalized today carry a lazy posting index, not
        // `vector_store`/`hnsw_map` — see `v2_vector_index_opens_lazily_and_knn_search_finds_nearest`
        // for the v2-specific assertions this test used to make inline.
        // What's still true, and still worth its own test, is the
        // `load_vectors=false` contract: a lexical-only open must skip
        // *all* vector work — neither the legacy fields nor the lazy index
        // get populated — while lexical data stays fully readable.
        let dir = std::env::temp_dir().join("kosha-test-seg-lazy-vectors");
        let _ = fs::remove_dir_all(&dir);
        let seg_id = SegmentId("test".into());
        let mut w = SegmentWriter::new(seg_id.clone(), dir.clone());
        w.add_document(
            DocumentId("d1".into()),
            vec![
                Field::text("t", "quick brown fox"),
                Field::vector("contentEmbedding", vec![0.1, 0.2, 0.3]),
            ],
        );
        w.finalize(Bm25Params::default()).unwrap();

        // Lexical path: no vectors read, no lazy index built either.
        let lexical = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        assert!(lexical.vector_store().vectors.is_empty());
        assert!(!lexical.has_lazy_vector_index());
        // Lexical data is unaffected — still fully readable.
        assert!(lexical.postings("quick").is_some());

        // KNN path (and open(), its default): the v2 lazy index is present
        // and can actually find the vector.
        let knn = SegmentReader::open_with_options(dir.clone(), true).unwrap();
        assert!(knn.has_lazy_vector_index());
        let results = knn
            .knn_search(&[0.1, 0.2, 0.3], 1, 16)
            .expect("lazy index present")
            .unwrap();
        assert_eq!(results.first().map(|(id, _)| *id), Some(0));

        let default_open = SegmentReader::open(dir.clone()).unwrap();
        assert!(default_open.has_lazy_vector_index());

        let _ = fs::remove_dir_all(&dir);
    }

    /// Writes a segment the same way `finalize` does, except with
    /// `write_vectors_v2` in place of the legacy `write_vectors` — mirrors
    /// `finalize`'s body since `write_vectors_v2` isn't wired into it yet
    /// (that's the writer-cutover step, done only after this reader/query
    /// path is proven). Collapses back into a single `finalize` call once
    /// that cutover lands.
    fn write_v2_fixture(dir: &Path, vectors: &[(&str, Vec<f32>)]) -> SegmentId {
        let _ = fs::remove_dir_all(dir);
        let seg_id = SegmentId("test".into());
        let mut w = SegmentWriter::new(seg_id.clone(), dir.to_path_buf());
        for (doc_id, v) in vectors {
            w.add_document(
                DocumentId(doc_id.to_string()),
                vec![Field::vector("embedding", v.clone())],
            );
        }
        w.backend.create_dir_all("").unwrap();
        w.write_doc_store().unwrap();
        w.write_inverted_index().unwrap();
        w.write_filters().unwrap();
        let vector_fields = w.write_vectors_v2().unwrap();
        w.write_footer(Bm25Params::default(), vector_fields, Vec::new())
            .unwrap();
        seg_id
    }

    #[test]
    fn warm_knn_serves_postings_from_cache_without_touching_vector_idx() {
        let dir = std::env::temp_dir().join("kosha-test-vector-v2-posting-cache");
        write_v2_fixture(
            &dir,
            &[
                ("d0", vec![1.0, 0.0, 0.0, 0.0]),
                ("d1", vec![0.0, 1.0, 0.0, 0.0]),
                ("d2", vec![0.0, 0.0, 1.0, 0.0]),
                ("d3", vec![0.9, 0.1, 0.0, 0.0]),
            ],
        );

        let r = SegmentReader::open(dir.clone()).unwrap();
        let q = [1.0, 0.0, 0.0, 0.0];
        // Two identical searches: the first records every probed posting in
        // the second-touch admission ring, the second hydrates them again
        // and caches the decodes.
        let first = r.knn_search(&q, 2, 16).expect("lazy index").unwrap();
        let second = r.knn_search(&q, 2, 16).expect("lazy index").unwrap();
        assert_eq!(first, second);
        assert_eq!(first.first().map(|(id, _)| *id), Some(0));

        // Delete the backing file: a warm search must be served entirely
        // from the decoded-postings cache and never reopen `vector.idx`.
        fs::remove_file(dir.join("vector.idx")).unwrap();
        let third = r
            .knn_search(&q, 2, 16)
            .expect("lazy index")
            .expect("warm search must not read vector.idx");
        assert_eq!(first, third);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn v2_vector_index_opens_lazily_and_knn_search_finds_nearest() {
        let dir = std::env::temp_dir().join("kosha-test-vector-v2-lazy");
        write_v2_fixture(
            &dir,
            &[
                ("d0", vec![1.0, 0.0, 0.0, 0.0]),
                ("d1", vec![0.0, 1.0, 0.0, 0.0]),
                ("d2", vec![0.0, 0.0, 1.0, 0.0]),
                ("d3", vec![0.9, 0.1, 0.0, 0.0]),
            ],
        );

        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(
            r.has_lazy_vector_index(),
            "v2 segment should open on the lazy path"
        );
        assert!(
            r.vector_store().vectors.is_empty(),
            "legacy fields stay empty on the lazy path"
        );

        let results = r
            .knn_search(&[1.0, 0.0, 0.0, 0.0], 2, 16)
            .expect("lazy path present")
            .unwrap();
        assert_eq!(results.len(), 2);
        let top_ids: Vec<u32> = results.iter().map(|(id, _)| *id).collect();
        // doc_seq 0 ("d0", exact match) and 3 ("d3", nearest neighbor) should
        // be the two closest to the query, in either score order between
        // themselves but both ahead of docs 1/2.
        assert!(
            top_ids.contains(&0),
            "exact match must be in the top-2: {top_ids:?}"
        );
        assert!(
            top_ids.contains(&3),
            "near neighbor must be in the top-2: {top_ids:?}"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_vector_index_lazy_path_never_reads_the_full_vector_idx_body() {
        // The bug this proves fixed: `load_vector_index` used to
        // `fs::read` the *entire* `vector.idx` file just to check its
        // 16-byte header, even on this — the common — path, where the
        // real `LazyVectorIndex` is built from the small `vector.offsets`
        // sidecar and the rest of `vector.idx`'s body is never consulted.
        let dir = std::env::temp_dir().join("kosha-test-vecidx-header-only-read");
        write_v2_fixture(&dir, &[("d0", vec![1.0, 0.0]), ("d1", vec![0.0, 1.0])]);

        // Balloon vector.idx well past anything a header-only read would
        // ever touch, while leaving vector.offsets (what the lazy path
        // actually relies on) untouched and small. Real segments are
        // documented elsewhere in this file as "hundreds of MB to GBs" —
        // 64 MiB is representative and safely allocatable in a test.
        let idx_path = dir.join("vector.idx");
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&idx_path)
            .unwrap();
        f.write_all(&vec![0u8; 64 * 1024 * 1024]).unwrap();
        drop(f);

        let before = ALLOC.total_allocated();
        let r = SegmentReader::open(dir.clone()).unwrap();
        let allocated = ALLOC.total_allocated().saturating_sub(before);

        assert!(
            r.has_lazy_vector_index(),
            "a valid v2 header + good sidecar must still take the lazy path \
             after padding — the padding is appended past the parsed body, \
             not corrupting it"
        );
        // `ALLOC` is process-wide, so tests running on other threads add
        // to the count while this one opens the segment (enough to cross
        // 1 MiB under a loaded full-workspace run). Reading the body would
        // allocate at least 64 MiB, so 16 MiB still separates the two.
        assert!(
            allocated < 16 * 1024 * 1024,
            "opening a segment with a 64MiB-padded vector.idx allocated \
             {allocated} bytes — the lazy path must only read the small \
             vector.offsets sidecar, not the full vector.idx body"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_vector_index_short_file_falls_back_to_legacy_path_not_an_error() {
        // Fewer than VECTOR_IDX_HEADER_LEN (16) bytes: the header-only read
        // must yield a short buffer without erroring, and
        // `parse_vector_idx_header` must see exactly what it saw when this
        // read the whole file — `data.len() < VECTOR_IDX_HEADER_LEN` — and
        // fall through to the legacy path, not treat this as a hard error.
        let dir = std::env::temp_dir().join("kosha-test-vecidx-short-file");
        // Build a full, valid segment scaffold (footer/inverted/doc_store/
        // offsets) via the shared fixture, then overwrite just vector.idx —
        // `open_with_options` needs the rest of the segment to exist.
        write_v2_fixture(&dir, &[("d0", vec![1.0, 0.0])]);
        // 4 bytes: `read_vectors` reads this as dim=<garbage>, count
        // unreadable (needs 8), so it must degrade to `VectorStore::default()`
        // rather than panicking or erroring — matches its own short-file
        // handling (`cursor.len() < 8`).
        fs::write(dir.join("vector.idx"), [1u8, 0, 0, 0]).unwrap();

        let r = SegmentReader::open_with_options(dir.clone(), true).unwrap();
        assert!(
            !r.has_lazy_vector_index(),
            "a file shorter than the header must never take the lazy path"
        );
        assert!(r.vector_store().vectors.is_empty());
        assert!(!r.vector_index_degraded());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_vector_index_legacy_v1_format_still_parses_via_read_vectors() {
        // No magic prefix at all — the pre-v2 flat format `dim(4) +
        // count(4) + records`. The header-only read must not mistake this
        // for a valid-but-truncated v2 header (it has no magic to match in
        // the first place) and must route to `Self::read_vectors`, which
        // re-reads the file independently — unaffected by how much of it
        // the header check above already consumed.
        let dir = std::env::temp_dir().join("kosha-test-vecidx-legacy-v1");
        // Same reasoning as the short-file test above: need a full, valid
        // segment scaffold before overwriting vector.idx.
        write_v2_fixture(&dir, &[("d0", vec![1.0, 0.0])]);
        let dim: u32 = 2;
        let count: u32 = 1;
        let mut buf = Vec::new();
        buf.extend_from_slice(&dim.to_le_bytes());
        buf.extend_from_slice(&count.to_le_bytes());
        buf.extend_from_slice(&0u32.to_le_bytes()); // doc_seq
        buf.extend_from_slice(&1.0f32.to_le_bytes());
        buf.extend_from_slice(&0.0f32.to_le_bytes());
        fs::write(dir.join("vector.idx"), &buf).unwrap();

        let r = SegmentReader::open_with_options(dir.clone(), true).unwrap();
        assert!(
            !r.has_lazy_vector_index(),
            "legacy v1 has no lazy index — served by exact flat_knn"
        );
        assert_eq!(
            r.vector_store().vectors.len(),
            1,
            "must recover the one legacy vector"
        );
        assert_eq!(r.vector_store().dimensions, 2);
        assert!(!r.vector_index_degraded());
        assert!(!vector_index_needs_offsets(&dir), "legacy flat format");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_vector_index_corrupt_body_with_no_sidecar_marks_degraded() {
        // Valid v2 header, no sidecar at all, and a body too short for the
        // header's own `total_count` — genuinely unrecoverable. This is the
        // one case that legitimately needs the second, fallback full-file
        // `fs::read` this fix adds; must still mark `degraded`, not silently
        // report "no vectors" the way a segment that never had any would.
        let dir = std::env::temp_dir().join("kosha-test-vecidx-corrupt-body");
        write_v2_fixture(&dir, &[("d0", vec![1.0, 0.0]), ("d1", vec![0.0, 1.0])]);
        fs::remove_file(dir.join("vector.offsets")).unwrap();
        assert!(vector_index_needs_offsets(&dir), "clustered format");
        // Truncate the real (valid-header) blob down to just past the
        // header — declares more records than the body actually has.
        let real = fs::read(dir.join("vector.idx")).unwrap();
        fs::write(dir.join("vector.idx"), &real[..VECTOR_IDX_HEADER_LEN + 4]).unwrap();

        let r = SegmentReader::open_with_options(dir.clone(), true).unwrap();
        assert!(!r.has_lazy_vector_index());
        assert!(r.vector_store().vectors.is_empty());
        assert!(
            r.vector_index_degraded(),
            "a valid header with an unparseable body must be marked degraded, \
             not treated as a legitimate vector-less segment"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn v2_vector_index_falls_back_to_eager_parse_when_sidecar_missing() {
        let dir = std::env::temp_dir().join("kosha-test-vector-v2-eager-fallback");
        write_v2_fixture(&dir, &[("d0", vec![1.0, 0.0]), ("d1", vec![0.0, 1.0])]);

        // Simulate a lost/corrupt sidecar — the writer always emits both,
        // but a partial hydration or disk issue could leave vector.idx
        // present without vector.offsets.
        fs::remove_file(dir.join("vector.offsets")).unwrap();

        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(
            !r.has_lazy_vector_index(),
            "missing sidecar must fall back to the eager path, not silently drop vectors"
        );
        assert_eq!(
            r.vector_store().vectors.len(),
            2,
            "eager fallback must recover every vector"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn segment_with_no_vector_fields_has_no_vector_index_at_all() {
        let dir = std::env::temp_dir().join("kosha-test-vector-v2-no-vectors");
        let _ = fs::remove_dir_all(&dir);
        let mut w = SegmentWriter::new(SegmentId("test".into()), dir.clone());
        w.add_document(
            DocumentId("d1".into()),
            vec![Field::text("t", "no embeddings here")],
        );
        w.finalize(Bm25Params::default()).unwrap();
        assert!(
            !dir.join("vector.idx").exists(),
            "no vector fields must mean no vector.idx at all"
        );

        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(!r.has_lazy_vector_index());
        assert!(r.vector_store().vectors.is_empty());
        assert!(
            r.knn_search(&[0.0], 5, 16).is_none(),
            "no lazy index means knn_search returns None, not an error"
        );
        assert!(
            !r.vector_index_degraded(),
            "a segment with no vector field at all is not degraded — it \
             legitimately has nothing to search"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_vector_idx_body_is_marked_degraded_not_silently_emptied() {
        // `vector_index` and `vector_store` end up empty here exactly as in
        // `segment_with_no_vector_fields_has_no_vector_index_at_all` above —
        // same shape, different reality: this segment's vectors exist but
        // are unreadable. `vector_index_degraded()` is the only thing that
        // tells the two apart, and it's what the query layer checks before
        // deciding whether to count the segment in `knn_degraded_segments`.
        let dir = std::env::temp_dir().join("kosha-test-vector-v2-corrupt-body");
        write_v2_fixture(
            &dir,
            &[
                ("d0", vec![1.0, 0.0, 0.0, 0.0]),
                ("d1", vec![0.0, 1.0, 0.0, 0.0]),
            ],
        );

        // Force the eager-parse fallback (drop the sidecar), then truncate
        // vector.idx's body so even the eager parse fails too — a valid v2
        // header with an unrecoverable body, the one branch of
        // `load_vector_index` that can't serve the segment any other way.
        fs::remove_file(dir.join("vector.offsets")).unwrap();
        let idx_path = dir.join("vector.idx");
        let mut bytes = fs::read(&idx_path).unwrap();
        bytes.truncate(bytes.len() - 3);
        fs::write(&idx_path, &bytes).unwrap();

        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(
            r.vector_index_degraded(),
            "corrupt body behind a valid v2 header must be marked degraded, \
             not indistinguishable from a legitimately vector-less segment"
        );
        assert!(!r.has_lazy_vector_index());
        assert!(
            r.vector_store().vectors.is_empty(),
            "a corrupt body has no recoverable vectors — degraded, not \
             silently repopulated from somewhere else"
        );
        assert!(
            r.knn_search(&[1.0, 0.0, 0.0, 0.0], 2, 16).is_none(),
            "knn_search still reports None (same as vector-less) — callers \
             must check vector_index_degraded() to tell the two apart"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn finalize_writes_filter_blooms() {
        let dir = std::env::temp_dir().join("kosha-test-seg-blooms");
        let _ = fs::remove_dir_all(&dir);
        let mut w = SegmentWriter::new(SegmentId("test".into()), dir.clone());
        w.add_document(
            DocumentId("d1".into()),
            vec![
                Field::text("content", "hello"),
                Field::text("matterId", "m1"),
            ],
        );
        w.finalize(Bm25Params::default()).unwrap();

        let footer = SegmentReader::read_footer(&dir).unwrap();
        let blooms = footer.filter_blooms.expect("blooms written");
        let matter = blooms.get("matterId").expect("matterId bloom");
        assert!(matter.may_contain("m1"));
        assert!(!matter.may_contain("m-absent"));

        let term_bloom = footer.term_bloom.expect("term bloom written");
        assert!(term_bloom.may_contain("hello"));
        assert!(!term_bloom.may_contain("absent-term-xyz"));

        let _ = fs::remove_dir_all(&dir);
    }

    /// #243: long `Text` values (prose bodies) stay out of `filters.bin` and
    /// the footer blooms, while short ones (ids, statuses — what clients
    /// actually filter on, since every JSON string arrives as `Text`) stay
    /// filterable. The long value must remain BM25-searchable and returned
    /// verbatim from the doc store.
    #[test]
    fn long_text_values_skip_filter_columns() {
        let dir = std::env::temp_dir().join("kosha-test-seg-text-ignore-above");
        let _ = fs::remove_dir_all(&dir);
        let body = "contract dispute ".repeat(40); // 680 chars
        let mut w = SegmentWriter::new(SegmentId("test".into()), dir.clone())
            .with_text_filter_ignore_above(Some(256));
        w.add_document(
            DocumentId("d1".into()),
            vec![
                Field::text("content", body.clone()),
                Field::text("matterId", "m1"),
                Field::keyword("tag", "x".repeat(1000)),
            ],
        );
        w.add_document(
            DocumentId("d2".into()),
            vec![Field::text("content", "short body")],
        );
        let footer = w.finalize(Bm25Params::default()).unwrap();
        assert_eq!(footer.text_filter_ignore_above, Some(256));

        let r = SegmentReader::open(dir.clone()).unwrap();
        let store = r.filter_store();
        assert_eq!(
            store.string_fields["matterId"],
            vec![(0, "m1".to_string())],
            "short Text stays filterable"
        );
        assert_eq!(
            store.string_fields["content"],
            vec![(1, "short body".to_string())],
            "only the over-cap Text value is dropped, per value not per field"
        );
        assert_eq!(
            store.string_fields["tag"].len(),
            1,
            "Keyword is never capped — it is the explicit exact-match type"
        );

        let blooms = SegmentReader::read_footer(&dir)
            .unwrap()
            .filter_blooms
            .expect("blooms written");
        assert!(blooms["content"].may_contain("short body"));
        assert!(blooms["matterId"].may_contain("m1"));

        assert!(
            !r.postings("dispute").unwrap().is_empty(),
            "over-cap Text is still tokenized into the inverted index"
        );
        let doc = r.doc_record_full(0).unwrap().expect("doc 0");
        let stored = doc
            .fields
            .iter()
            .find(|f| f.name == "content")
            .expect("content stored");
        assert_eq!(stored.value, body, "doc store keeps the full value");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn text_filter_cap_off_copies_every_value() {
        let dir = std::env::temp_dir().join("kosha-test-seg-text-ignore-above-off");
        let _ = fs::remove_dir_all(&dir);
        let body = "y".repeat(5000);
        let mut w = SegmentWriter::new(SegmentId("test".into()), dir.clone())
            .with_text_filter_ignore_above(None);
        w.add_document(
            DocumentId("d1".into()),
            vec![Field::text("content", body.clone())],
        );
        let footer = w.finalize(Bm25Params::default()).unwrap();
        assert_eq!(footer.text_filter_ignore_above, None);
        let r = SegmentReader::open(dir.clone()).unwrap();
        assert_eq!(r.filter_store().string_fields["content"], vec![(0, body)]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn text_filter_cap_counts_chars_not_bytes() {
        // 4 chars, 12 bytes: under a 4-char cap despite exceeding it in bytes,
        // matching ES `ignore_above` (a char count).
        assert!(text_value_within_cap("日本語文", Some(4)));
        assert!(!text_value_within_cap("日本語文字", Some(4)));
        assert!(text_value_within_cap("abcd", Some(4)));
        assert!(!text_value_within_cap("abcde", Some(4)));
        assert!(text_value_within_cap(&"z".repeat(100_000), None));
    }

    #[test]
    fn parse_text_filter_ignore_above_values() {
        let d = Some(DEFAULT_TEXT_FILTER_IGNORE_ABOVE);
        assert_eq!(parse_text_filter_ignore_above(None), d);
        assert_eq!(parse_text_filter_ignore_above(Some("")), d);
        assert_eq!(parse_text_filter_ignore_above(Some("1024")), Some(1024));
        assert_eq!(parse_text_filter_ignore_above(Some(" OFF ")), None);
        assert_eq!(parse_text_filter_ignore_above(Some("0")), d);
        assert_eq!(parse_text_filter_ignore_above(Some("lots")), d);
    }

    #[test]
    fn footer_without_text_cap_field_deserializes_as_uncapped() {
        // Footers written before #243 (and every manifest row carrying one)
        // have no `text_filter_ignore_above` key.
        let dir = std::env::temp_dir().join("kosha-test-seg-text-cap-legacy-footer");
        let _ = fs::remove_dir_all(&dir);
        let mut w = SegmentWriter::new(SegmentId("test".into()), dir.clone());
        w.add_document(DocumentId("d1".into()), vec![Field::text("t", "a")]);
        w.finalize(Bm25Params::default()).unwrap();
        let mut json: serde_json::Value =
            serde_json::from_slice(&fs::read(dir.join("footer.json")).unwrap()).unwrap();
        json.as_object_mut()
            .unwrap()
            .remove("text_filter_ignore_above");
        let footer: Footer = serde_json::from_value(json).unwrap();
        assert_eq!(footer.text_filter_ignore_above, None);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rewrite_term_bloom_updates_legacy_footer() {
        let dir = std::env::temp_dir().join("kosha-test-seg-rewrite-term-bloom");
        let _ = fs::remove_dir_all(&dir);
        let mut w = SegmentWriter::new(SegmentId("test".into()), dir.clone());
        w.add_document(
            DocumentId("d1".into()),
            vec![Field::text("content", "contract dispute")],
        );
        w.finalize(Bm25Params::default()).unwrap();

        let mut footer = SegmentReader::read_footer(&dir).unwrap();
        footer.term_bloom = None;
        fs::write(
            dir.join("footer.json"),
            serde_json::to_string_pretty(&footer).unwrap(),
        )
        .unwrap();
        assert!(SegmentReader::read_footer(&dir)
            .unwrap()
            .term_bloom
            .is_none());

        let rewritten = SegmentReader::rewrite_term_bloom(&dir).unwrap();
        let bloom = rewritten.term_bloom.expect("term bloom rebuilt");
        assert!(bloom.may_contain("contract"));
        assert!(bloom.may_contain("dispute"));
        assert!(!bloom.may_contain("absent-term-xyz"));

        let _ = fs::remove_dir_all(&dir);
    }

    fn three_doc_segment(tag: &str) -> (PathBuf, Footer) {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-seg-footer-reconcile-{tag}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let mut w = SegmentWriter::new(SegmentId("seg".into()), dir.clone());
        for i in 0..3 {
            w.add_document(
                DocumentId(format!("d{i}")),
                vec![Field::text("content", "hello")],
            );
        }
        let footer = w.finalize(Bm25Params::default()).unwrap();
        (dir, footer)
    }

    /// #184: a manifest-supplied footer with a stale doc count must not make
    /// the reader reject a correct sidecar when the segment's own
    /// footer.json is there to settle it.
    #[test]
    fn stale_supplied_footer_is_reconciled_against_footer_json() {
        let (dir, footer) = three_doc_segment("stale");
        let mut stale = footer.clone();
        stale.doc_count = 6;
        fs::remove_file(dir.join("doc_store.bin")).unwrap();

        assert!(doc_store_opens_lazily(&dir, Some(&footer)));
        assert!(doc_store_offsets_plausible(&dir, Some(&footer)));
        assert!(
            doc_store_opens_lazily(&dir, Some(&stale)),
            "footer.json agrees with the sidecar, so the stale copy is replaced"
        );
        assert!(doc_store_offsets_plausible(&dir, Some(&stale)));
        let reader =
            SegmentReader::open_with_footer_options(dir.clone(), false, Some(stale.clone()), None)
                .expect("opens lazily without doc_store.bin");
        assert_eq!(
            reader.footer().doc_count,
            3,
            "uses the segment's own footer"
        );
        assert!(matches!(
            reader.doc_store.get(),
            Some(DocStoreAccess::Lazy { .. })
        ));

        // Without footer.json there is nothing to reconcile against: the
        // sidecar is rejected, and the eager fallback names what is missing
        // instead of a bare "No such file or directory".
        fs::remove_file(dir.join("footer.json")).unwrap();
        assert!(!doc_store_opens_lazily(&dir, Some(&stale)));
        assert!(!doc_store_offsets_plausible(&dir, Some(&stale)));
        let err = SegmentReader::open_with_footer_options(dir.clone(), false, Some(stale), None)
            .err()
            .expect("cannot open: sidecar rejected and doc_store.bin absent")
            .to_string();
        assert!(err.contains("doc_store.bin"), "{err}");
        assert!(err.contains("not present locally"), "{err}");
        let _ = fs::remove_dir_all(&dir);
    }

    /// A sidecar that really is wrong stays rejected even when footer.json
    /// agrees with the supplied footer, and a header-only check cannot see
    /// a mid-record truncation (the full check can).
    #[test]
    fn genuinely_bad_sidecar_is_rejected() {
        let (dir, footer) = three_doc_segment("bad");
        let offsets = fs::read(dir.join("doc_store.offsets")).unwrap();

        let mut wrong_count = offsets.clone();
        wrong_count[..4].copy_from_slice(&9u32.to_le_bytes());
        fs::write(dir.join("doc_store.offsets"), &wrong_count).unwrap();
        assert!(!doc_store_opens_lazily(&dir, Some(&footer)));
        assert!(!doc_store_offsets_plausible(&dir, Some(&footer)));
        assert!(!doc_store_offsets_plausible(&dir, None));
        let reader =
            SegmentReader::open_with_footer_options(dir.clone(), false, Some(footer.clone()), None)
                .unwrap();
        assert!(
            matches!(reader.doc_store.get(), Some(DocStoreAccess::Eager(_))),
            "doc_store.bin is local, so the eager fallback works"
        );

        let mut truncated = offsets.clone();
        truncated.truncate(offsets.len() - 3);
        fs::write(dir.join("doc_store.offsets"), &truncated).unwrap();
        assert!(!doc_store_opens_lazily(&dir, Some(&footer)));
        assert!(doc_store_offsets_plausible(&dir, Some(&footer)));

        fs::remove_file(dir.join("doc_store.offsets")).unwrap();
        assert!(!doc_store_opens_lazily(&dir, Some(&footer)));
        assert!(!doc_store_offsets_plausible(&dir, Some(&footer)));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rewrite_filter_blooms_updates_legacy_footer() {
        let dir = std::env::temp_dir().join("kosha-test-seg-rewrite-blooms");
        let _ = fs::remove_dir_all(&dir);
        let mut w = SegmentWriter::new(SegmentId("test".into()), dir.clone());
        w.add_document(
            DocumentId("d1".into()),
            vec![
                Field::text("content", "hello"),
                Field::text("matterId", "m42"),
            ],
        );
        w.finalize(Bm25Params::default()).unwrap();

        // Simulate a legacy footer without blooms.
        let mut footer = SegmentReader::read_footer(&dir).unwrap();
        footer.filter_blooms = None;
        fs::write(
            dir.join("footer.json"),
            serde_json::to_string_pretty(&footer).unwrap(),
        )
        .unwrap();
        assert!(SegmentReader::read_footer(&dir)
            .unwrap()
            .filter_blooms
            .is_none());

        let rewritten = SegmentReader::rewrite_filter_blooms(&dir).unwrap();
        let blooms = rewritten.filter_blooms.expect("blooms rebuilt");
        assert!(blooms.get("matterId").unwrap().may_contain("m42"));

        let _ = fs::remove_dir_all(&dir);
    }

    /// A columnar bloom rewrite reads the string columns directly instead of
    /// a row store; the blooms must be exactly those the row-store path
    /// (`build_filter_blooms` over every entry) and the writer produce, for
    /// per-file (v2) and packed (v3) columns.
    #[test]
    fn rewrite_filter_blooms_on_columnar_matches_row_store_blooms() {
        for version in [2u32, 3] {
            let dir = std::env::temp_dir().join(format!(
                "kosha-test-seg-rewrite-blooms-columnar-v{version}-{}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&dir);
            let mut w = SegmentWriter::new(SegmentId("test".into()), dir.clone())
                .with_filters_write_version(version);
            for d in 0..300u32 {
                let mut fields = vec![
                    Field::text("content", "hello"),
                    Field::keyword("matterId", format!("m{}", d % 7)),
                    Field::integer("votes", d as i64),
                    Field::float_val("score", d as f64 / 3.0),
                ];
                // List values: elements go into the bloom as well.
                fields.push(Field::keyword(
                    "tags",
                    format!("[\"t{}\", \"t{}\", 5]", d % 4, d % 9),
                ));
                // Sparse, multi-valued, and one name in two kinds.
                if d % 5 == 0 {
                    fields.push(Field::keyword("custodian", format!("c{}", d % 3)));
                    fields.push(Field::keyword("custodian", "shared"));
                }
                if d % 11 == 0 {
                    fields.push(Field::keyword("votes", format!("v{d}")));
                }
                w.add_document(DocumentId(format!("d{d}")), fields);
            }
            w.finalize(Bm25Params::default()).unwrap();
            let written = SegmentReader::read_footer(&dir).unwrap();
            assert!(written.filter_columns.is_some());
            let row_store_blooms = {
                let reader = SegmentReader::open(dir.clone()).unwrap();
                build_filter_blooms(&reader.try_filter_store().unwrap().string_fields)
            };
            let mut names: Vec<&str> = row_store_blooms.keys().map(String::as_str).collect();
            names.sort_unstable();
            // Text fields get a string column too.
            assert_eq!(names, ["content", "custodian", "matterId", "tags", "votes"]);

            let mut footer = written.clone();
            footer.filter_blooms = None;
            fs::write(
                dir.join("footer.json"),
                serde_json::to_string_pretty(&footer).unwrap(),
            )
            .unwrap();
            let rewritten = SegmentReader::rewrite_filter_blooms(&dir).unwrap();
            let blooms = rewritten.filter_blooms.clone().expect("blooms rebuilt");
            assert_eq!(blooms, row_store_blooms, "v{version}");
            assert_eq!(Some(&blooms), written.filter_blooms.as_ref(), "v{version}");
            assert!(blooms["tags"].may_contain("t8") && blooms["tags"].may_contain("5"));
            assert_eq!(
                SegmentReader::read_footer(&dir).unwrap().filter_blooms,
                Some(blooms.clone())
            );

            // A string column that is not local fails the rewrite rather
            // than dropping the field's bloom. Numeric columns are not read.
            if version == 2 {
                let toc = filter_columns::FiltersToc::decode(
                    &fs::read(dir.join(kosha_core::FILTERS_TOC_FILE)).unwrap(),
                )
                .unwrap();
                let numeric = toc
                    .find("score", kosha_core::FilterColumnKind::Float)
                    .unwrap();
                fs::remove_file(dir.join(numeric.file_name())).unwrap();
                SegmentReader::rewrite_filter_blooms(&dir).unwrap();
                let string = toc
                    .find("matterId", kosha_core::FilterColumnKind::String)
                    .unwrap();
                fs::remove_file(dir.join(string.file_name())).unwrap();
                let err = SegmentReader::rewrite_filter_blooms(&dir).unwrap_err();
                assert!(matches!(err, KoshaError::NotFound(_)), "{err:?}");
            }
            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn backfill_offset_tables_upgrades_legacy_segment() {
        let dir = std::env::temp_dir().join("kosha-test-seg-backfill-offsets");
        let _ = fs::remove_dir_all(&dir);
        let mut w = SegmentWriter::new(SegmentId("test".into()), dir.clone());
        w.add_document(
            DocumentId("d1".into()),
            vec![Field::text("content", "hello world")],
        );
        w.add_document(
            DocumentId("d2".into()),
            vec![Field::text("content", "hello moon and stars")],
        );
        w.finalize(Bm25Params::default()).unwrap();

        // Simulate a pre-lazy-loading segment: no sidecar, format_version 0.
        fs::remove_file(dir.join("doc_store.offsets")).unwrap();
        let mut footer = SegmentReader::read_footer(&dir).unwrap();
        footer.format_version = 0;
        fs::write(
            dir.join("footer.json"),
            serde_json::to_string_pretty(&footer).unwrap(),
        )
        .unwrap();

        let updated = SegmentReader::backfill_offset_tables(&dir).unwrap();
        assert_eq!(updated.format_version, kosha_core::SEGMENT_FORMAT_VERSION);
        assert!(dir.join("doc_store.offsets").exists());

        // Reopening now takes the Lazy path, and doc_meta/doc_record_full
        // return the same data as before the backfill.
        let r = SegmentReader::open(dir.clone()).unwrap();
        let d1 = r.doc_meta(0).unwrap();
        assert_eq!(d1.doc_id, "d1");
        let d2_full = r.doc_record_full(1).unwrap().unwrap();
        assert_eq!(d2_full.doc_id.0, "d2");
        assert_eq!(d2_full.fields[0].value, "hello moon and stars");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn compute_aggregations_works() {
        let mut store = FilterStore::default();
        store.string_fields.insert(
            "documentId".to_string(),
            vec![
                (0, "d1".into()),
                (1, "d2".into()),
                (2, "d1".into()),
                (3, "d3".into()),
                (4, "d1".into()),
            ],
        );
        let result = compute_aggregations(&store, 5, "documentId");
        let per_doc = result.per_document.unwrap();
        assert_eq!(per_doc.buckets.len(), 3);
        // d1 appears 3 times, d2 once, d3 once
        assert_eq!(per_doc.buckets[0].key, "d1");
        assert_eq!(per_doc.buckets[0].doc_count, 3);
    }

    /// Regression test for the staging bug: a search thread calling
    /// `read_footer` while `rewrite_term_bloom` is mid-rewrite of the same
    /// `footer.json` must never observe a truncated file. Before the
    /// `atomic_write` fix (plain `fs::write`, which truncates then fills),
    /// this reproduced `serde_json` failing with "EOF while parsing a
    /// value" under load. With rename-based atomic replace, every read sees
    /// either the fully-old or fully-new file — asserted here by requiring
    /// every single read across many racing iterations to succeed.
    #[test]
    fn concurrent_footer_rewrite_never_yields_truncated_read() {
        let dir = std::env::temp_dir().join("kosha-test-seg-atomic-footer-race");
        let _ = fs::remove_dir_all(&dir);
        let seg_id = SegmentId("test".into());
        let mut w = SegmentWriter::new(seg_id, dir.clone());
        w.add_document(
            DocumentId("d1".into()),
            vec![Field::text("t", "quick brown fox")],
        );
        w.finalize(Bm25Params::default()).unwrap();

        let writer_dir = dir.clone();
        let writer = std::thread::spawn(move || {
            for _ in 0..200 {
                SegmentReader::rewrite_term_bloom(&writer_dir).unwrap();
            }
        });

        let reader_dir = dir.clone();
        let reader = std::thread::spawn(move || {
            let mut reads = 0usize;
            while reads < 200 {
                // A racing read must always parse cleanly — either the
                // pre-rewrite or post-rewrite footer, never a partial one.
                SegmentReader::read_footer(&reader_dir)
                    .expect("footer read raced a rewrite and saw a truncated file");
                reads += 1;
            }
        });

        writer.join().unwrap();
        reader.join().unwrap();

        // atomic_write's temp files must never linger after a successful run.
        let leftover_tmp: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .collect();
        assert!(
            leftover_tmp.is_empty(),
            "leftover temp files after atomic_write: {leftover_tmp:?}"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// Integration-level regression test for the staging incident:
    /// `SegmentWriter::finalize()` writes `doc_store.bin`/`inverted.idx`/
    /// `filters.bin`/`footer.json` through `LocalStorage::write`
    /// (`kosha-core`). If a second `finalize()` targets the same segment
    /// directory concurrently with a reader — the scenario staging hit via
    /// a segment-id collision under rapid small flushes — a non-atomic
    /// write there is exactly how `paragraph_index_hnsw` ended up with
    /// permanently 0-byte `doc_store.bin`/`footer.json` in already-published
    /// segments (that corruption then got faithfully copied to S3 by
    /// whatever synced the segment afterward). This exercises the real
    /// multi-file `finalize()` write sequence end to end, not just a single
    /// file, complementing the lower-level `kosha-core` write/read test.
    #[test]
    fn concurrent_segment_finalize_never_yields_truncated_read() {
        let dir = std::env::temp_dir().join("kosha-test-seg-finalize-race");
        let _ = fs::remove_dir_all(&dir);

        // Publish an initial, fully-valid segment at this path so the
        // reader thread always has something parseable from the start.
        let seg_id = SegmentId("test".into());
        let mut w = SegmentWriter::new(seg_id, dir.clone());
        w.add_document(
            DocumentId("d1".into()),
            vec![Field::text("t", "quick brown fox")],
        );
        w.finalize(Bm25Params::default()).unwrap();

        let writer_dir = dir.clone();
        let writer = std::thread::spawn(move || {
            for i in 0..50 {
                let mut w = SegmentWriter::new(SegmentId("test".into()), writer_dir.clone());
                w.add_document(
                    DocumentId(format!("d{i}")),
                    vec![Field::text("t", "lazy dog jumps over the fence")],
                );
                w.finalize(Bm25Params::default()).unwrap();
            }
        });
        let reader_dir = dir.clone();
        let reader = std::thread::spawn(move || {
            for _ in 0..50 {
                // A concurrent finalize() rewriting this same directory's
                // files must never leave open() looking at a torn file.
                SegmentReader::open(reader_dir.clone())
                    .expect("segment open raced a concurrent finalize() and saw a torn file");
            }
        });
        writer.join().unwrap();
        reader.join().unwrap();

        let _ = fs::remove_dir_all(&dir);
    }

    /// Write a v4 (varint-delta, no skip table) split index for `index` —
    /// the format the production writer emitted before v5 — so fallback
    /// behavior stays covered now that fresh segments are always v5.
    fn write_varint_split_inverted(dir: &Path, index: &HashMap<String, Vec<Posting>>) {
        let mut terms: Vec<&String> = index.keys().collect();
        terms.sort();

        let mut pool: Vec<u8> = Vec::new();
        let mut posting_blobs: Vec<Vec<u8>> =
            (0..POSTING_BLOB_SHARDS).map(|_| Vec::new()).collect();
        let mut entries: Vec<(u64, u32, u32, u64, u32)> = Vec::with_capacity(terms.len());
        for term_str in &terms {
            let postings = &index[*term_str];
            let term_off = pool.len() as u64;
            pool.extend_from_slice(term_str.as_bytes());
            let blob_id = posting_blob_id_for_term(term_str) as u32;
            let blob = &mut posting_blobs[blob_id as usize];
            let p_off = blob.len() as u64;
            write_postings_varint_delta(blob, postings);
            let p_len = (blob.len() as u64 - p_off) as u32;
            entries.push((term_off, term_str.len() as u32, blob_id, p_off, p_len));
        }

        let table_len = entries.len() as u64 * SPLIT_INVERTED_TABLE_ENTRY_LEN as u64;
        let pool_base = INVERTED_HEADER_LEN as u64 + table_len;
        let mut buf = Vec::with_capacity(pool_base as usize + pool.len());
        buf.extend_from_slice(&INVERTED_MAGIC.to_le_bytes());
        buf.extend_from_slice(&SPLIT_INVERTED_VERSION.to_le_bytes());
        buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        buf.extend_from_slice(&(POSTING_BLOB_SHARDS as u32).to_le_bytes());
        for (term_off, term_len, blob_id, p_off, p_len) in entries {
            buf.extend_from_slice(&(pool_base + term_off).to_le_bytes());
            buf.extend_from_slice(&term_len.to_le_bytes());
            buf.extend_from_slice(&blob_id.to_le_bytes());
            buf.extend_from_slice(&p_off.to_le_bytes());
            buf.extend_from_slice(&p_len.to_le_bytes());
            buf.extend_from_slice(&0u32.to_le_bytes());
        }
        buf.extend_from_slice(&pool);
        fs::write(dir.join("inverted.idx"), maybe_compress_inverted(&buf)).unwrap();
        for (blob_id, blob) in posting_blobs.into_iter().enumerate() {
            if !blob.is_empty() {
                fs::write(
                    dir.join(posting_blob_file_for_id(blob_id)),
                    maybe_compress_inverted(&blob),
                )
                .unwrap();
            }
        }
    }

    /// Multi-block postings fixture: `n` postings with irregular doc_id
    /// gaps, varied tfs, and a mix of empty and non-empty position lists.
    fn mk_blocked_postings(n: usize) -> Vec<Posting> {
        (0..n)
            .map(|i| Posting {
                doc_id: (i * 3 + (i % 7)) as u32,
                term_frequency: (i % 13 + 1) as u32,
                positions: if i % 4 == 0 {
                    Vec::new()
                } else {
                    (0..(i % 5)).map(|j| (j * 2 + i % 3) as u32).collect()
                },
            })
            .collect()
    }

    #[test]
    fn skip_split_span_round_trips_scoring_blocks_and_positions() {
        // 300 postings → 3 blocks (128/128/44). The span must reproduce,
        // per block: the exact (doc_id, tf) pairs, write-time skip
        // summaries matching a brute-force pass, and a full decode
        // identical to the input (positions included).
        let postings = mk_blocked_postings(300);
        let doc_records: Vec<DocRecord> = (0..1000)
            .map(|i| DocRecord {
                doc_id: DocumentId(format!("d{i}")),
                doc_seq: i as u32,
                field_length: (i % 97 + 5) as u32,
                fields: Vec::new(),
            })
            .collect();
        let mut span = Vec::new();
        write_postings_skip_split(
            &mut span,
            &postings,
            &doc_records
                .iter()
                .map(|r| r.field_length)
                .collect::<Vec<_>>(),
        );
        let parsed = BlockedTermPostings::parse(Arc::new(span), SKIP_SPLIT_INVERTED_VERSION)
            .expect("span must parse");

        assert_eq!(parsed.doc_count(), 300);
        assert_eq!(parsed.block_count(), 3);

        let mut buf = Vec::new();
        for (b, chunk) in postings.chunks(SCORING_BLOCK_LEN).enumerate() {
            let summary = *parsed.summary(b);
            assert_eq!(summary.last_doc_id, chunk.last().unwrap().doc_id);
            assert_eq!(
                summary.max_tf,
                chunk.iter().map(|p| p.term_frequency).max().unwrap()
            );
            assert_eq!(
                summary.min_field_length,
                chunk
                    .iter()
                    .map(|p| doc_records[p.doc_id as usize].field_length)
                    .min()
                    .unwrap()
            );
            assert!(parsed.read_block(b, &mut buf), "block {b} must decode");
            let expected: Vec<ScoringPosting> = chunk
                .iter()
                .map(|p| ScoringPosting {
                    doc_id: p.doc_id,
                    term_frequency: p.term_frequency,
                })
                .collect();
            assert_eq!(buf, expected, "block {b} scoring mismatch");
        }

        let (full, _) = parsed.decode_full("term").expect("full decode");
        assert_eq!(full, postings, "positions must survive the round trip");

        // find_block: exact hits, between-blocks targets, and past-the-end.
        assert_eq!(parsed.find_block(0, 0), Some(0));
        let b1_first = postings[SCORING_BLOCK_LEN].doc_id;
        assert_eq!(parsed.find_block(b1_first, 0), Some(1));
        assert_eq!(parsed.find_block(b1_first, 2), Some(2));
        let last = postings.last().unwrap().doc_id;
        assert_eq!(parsed.find_block(last, 0), Some(2));
        assert_eq!(parsed.find_block(last + 1, 0), None);
    }

    #[test]
    fn skip_split_truncated_span_fails_closed() {
        // Every truncation point must yield a clean parse failure or a
        // clean block/full decode failure — never a panic, never data from
        // past the span.
        let postings = mk_blocked_postings(200);
        let doc_records: Vec<DocRecord> = (0..700)
            .map(|i| DocRecord {
                doc_id: DocumentId(format!("d{i}")),
                doc_seq: i as u32,
                field_length: 10,
                fields: Vec::new(),
            })
            .collect();
        let mut span = Vec::new();
        write_postings_skip_split(
            &mut span,
            &postings,
            &doc_records
                .iter()
                .map(|r| r.field_length)
                .collect::<Vec<_>>(),
        );

        for cut in 0..span.len() {
            let Some(parsed) = BlockedTermPostings::parse(
                Arc::new(span[..cut].to_vec()),
                SKIP_SPLIT_INVERTED_VERSION,
            ) else {
                continue; // clean parse rejection
            };
            // Parse can succeed on a truncated scoring/positions section —
            // block reads and full decode must then fail closed.
            let mut buf = Vec::new();
            for b in 0..parsed.block_count() {
                let _ = parsed.read_block(b, &mut buf); // must not panic
            }
            let _ = parsed.decode_full("term"); // must not panic
        }
    }

    #[test]
    fn varint_split_v4_still_opens_and_falls_back_to_decoded_scoring() {
        // Segments written by the previous (v4) writer: full postings
        // still decode, and the scoring API degrades to the Decoded
        // variant instead of pretending there's a skip table.
        let dir = std::env::temp_dir().join("kosha-test-inverted-v4-fallback");
        let expected = write_inverted_fixture(&dir);
        write_varint_split_inverted(&dir, &expected);

        let r = SegmentReader::open(dir.clone()).unwrap();
        for (term, postings) in &expected {
            let got = r
                .postings(term)
                .unwrap_or_else(|| panic!("missing term {term}"));
            assert_eq!(&*got, postings.as_slice(), "postings mismatch for {term}");
        }
        let terms: Vec<String> = expected.keys().cloned().collect();
        let scoring = r.scoring_postings_for_terms(&terms);
        assert_eq!(scoring.len(), terms.len());
        for (term, s) in scoring {
            match s {
                ScoringPostingsRef::Decoded(p) => {
                    assert_eq!(&*p, expected[term].as_slice());
                }
                ScoringPostingsRef::Blocked(_) => {
                    panic!("v4 segment must not hand out skip-table views")
                }
            }
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn skip_split_v5_scoring_is_blocked_and_matches_full_decode() {
        let dir = std::env::temp_dir().join("kosha-test-inverted-v5-scoring");
        let expected = write_inverted_fixture(&dir);

        // The freshly-written segment is v5 — and it must pass the posting
        // -blob hydration gate (the PR #83 silent-zero-hits regression
        // class: a split version missing from the gate never hydrates its
        // blobs on cold reads).
        assert!(
            inverted_uses_posting_blobs(&dir),
            "v5 must be recognized by the hydration gate"
        );

        let r = SegmentReader::open(dir.clone()).unwrap();
        let terms: Vec<String> = expected.keys().cloned().collect();
        let mut buf = Vec::new();
        for (term, s) in r.scoring_postings_for_terms(&terms) {
            let ScoringPostingsRef::Blocked(blocked) = s else {
                panic!("v5 segment must hand out skip-table views")
            };
            let full = &expected[term];
            assert_eq!(blocked.doc_count(), full.len());
            let mut flat: Vec<ScoringPosting> = Vec::new();
            for b in 0..blocked.block_count() {
                assert!(blocked.read_block(b, &mut buf));
                flat.extend_from_slice(&buf);
            }
            let expected_flat: Vec<ScoringPosting> = full
                .iter()
                .map(|p| ScoringPosting {
                    doc_id: p.doc_id,
                    term_frequency: p.term_frequency,
                })
                .collect();
            assert_eq!(flat, expected_flat, "scoring stream mismatch for {term}");
        }
        let _ = fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod doc_vectors_tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "kosha-docvec-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn vector_field(name: &str, values: &[f32]) -> Field {
        Field {
            name: name.into(),
            field_type: FieldType::Vector,
            value: serde_json::to_string(values).unwrap(),
        }
    }

    fn write(dir: &Path, mode: VectorStoreMode, docs: Vec<(&str, Vec<Field>)>) -> Footer {
        let mut writer = SegmentWriter::new(SegmentId("s".into()), dir.to_path_buf())
            .with_vector_store_mode(mode);
        for (id, fields) in docs {
            writer.add_document(DocumentId(id.into()), fields);
        }
        writer.finalize(Bm25Params::default()).unwrap()
    }

    fn parsed(value: &str) -> Vec<f32> {
        serde_json::from_str(value).unwrap()
    }

    #[test]
    fn sidecar_round_trips_vectors_and_keeps_field_order() {
        let dir = scratch("roundtrip");
        // Not representable exactly in decimal: the f32 must survive.
        let a = vec![0.1f32, -1.25, 3.0e-7, f32::MAX];
        let b = vec![2.5f32, 0.0, -0.333_333_34, 1.0];
        let footer = write(
            &dir,
            VectorStoreMode::Sidecar,
            vec![
                // One vector field per doc: several per doc don't build a
                // vector.idx today in either mode (#204).
                (
                    "d0",
                    vec![
                        Field::text("title", "first doc"),
                        vector_field("emb", &a),
                        Field::keyword("tag", "x"),
                    ],
                ),
                ("d1", vec![Field::text("title", "no vectors here")]),
                (
                    "d2",
                    vec![vector_field("emb", &b), Field::text("title", "third")],
                ),
            ],
        );
        assert!(footer.doc_vectors);
        assert!(dir.join(DOC_VECTORS_FILE).exists());
        let stored = fs::read_to_string(dir.join("footer.json")).unwrap();
        assert!(stored.contains("\"doc_vectors\": true"), "{stored}");

        let reader = SegmentReader::open(dir.clone()).unwrap();
        let d0 = reader.doc_record_full(0).unwrap().unwrap();
        let names: Vec<&str> = d0.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["title", "emb", "tag"], "field order preserved");
        assert_eq!(parsed(&d0.fields[1].value), a);
        assert_eq!(d0.fields[1].field_type, FieldType::Vector);

        let d1 = reader.doc_record_full(1).unwrap().unwrap();
        assert_eq!(d1.fields.len(), 1);
        let d2 = reader.doc_record_full(2).unwrap().unwrap();
        assert_eq!(parsed(&d2.fields[0].value), b);

        // Every path that reads records sees full vectors, compaction's
        // `iter_doc_records` included.
        let all: Vec<DocRecord> = reader.iter_doc_records().map(|r| r.unwrap()).collect();
        assert_eq!(parsed(&all[2].fields[0].value), b);

        // The ranged-read path parses raw doc-store bytes.
        let (offset, len) = reader.doc_span(0).unwrap();
        let raw = fs::read(dir.join("doc_store.bin")).unwrap();
        let from_bytes = reader
            .doc_record_from_bytes(0, &raw[offset as usize..offset as usize + len as usize])
            .unwrap()
            .unwrap();
        assert_eq!(parsed(&from_bytes.fields[1].value), a);

        // And kNN still works: vector.idx is built from the same vectors.
        let hits = reader
            .knn_search(&b, 3, 8)
            .expect("segment has vectors")
            .unwrap();
        assert!(hits.iter().any(|&(seq, _)| seq == 2), "{hits:?}");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn score_field_vectors_topk_matches_brute_force_across_parallel_runs() {
        let dir = scratch("score-topk");
        // 300 docs × 512-d (2 KiB/vec = 600 KiB total); taking every 5th doc
        // creates 8 KiB gaps and multiple local runs exercising the parallel path.
        let dim = 512usize;
        let docs_count = 300usize;
        let mut raw_vecs = Vec::with_capacity(docs_count);
        let mut docs = Vec::with_capacity(docs_count);
        for i in 0..docs_count {
            let v: Vec<f32> = (0..dim)
                .map(|j| (((i * 31 + j * 17 + (i % 7) * 13) % 1009) as f32 - 504.0) / 504.0)
                .collect();
            raw_vecs.push(v.clone());
            docs.push((format!("d{i}"), vec![vector_field("emb", &v)]));
        }
        let doc_refs: Vec<(&str, Vec<Field>)> = docs
            .iter()
            .map(|(id, f)| (id.as_str(), f.clone()))
            .collect();
        write(&dir, VectorStoreMode::Sidecar, doc_refs);

        let dv = DocVectors::open(dir.join(DOC_VECTORS_FILE)).unwrap();
        let query: Vec<f32> = (0..dim).map(|j| ((j % 19) as f32 - 9.0) / 9.0).collect();
        let candidates: Vec<u32> = (0..docs_count as u32).filter(|i| i % 5 == 0).collect();
        assert!(candidates.len() >= 60);

        let (got, scored) = dv
            .score_field_vectors_topk("emb", &candidates, &query, 10)
            .unwrap();
        assert_eq!(scored, candidates.len());
        assert_eq!(got.len(), 10);

        let expected: Vec<(u32, f64)> = candidates
            .iter()
            .map(|&i| {
                (
                    i,
                    kosha_vector_spfresh::cosine_similarity(&query, &raw_vecs[i as usize]) as f64,
                )
            })
            .collect();
        let expected = top_k_by_score_then_id(expected, 10);
        for ((g_id, g_s), (e_id, e_s)) in got.iter().zip(&expected) {
            assert_eq!(g_id, e_id);
            assert!((g_s - e_s).abs() < 1e-5, "got {g_s} vs expected {e_s}");
        }

        // Dense subset (all 300 docs -> >512 KiB -> >=2 runs -> rayon par_iter path).
        let all_candidates: Vec<u32> = (0..docs_count as u32).collect();
        let (got_all, scored_all) = dv
            .score_field_vectors_topk("emb", &all_candidates, &query, 10)
            .unwrap();
        assert_eq!(scored_all, docs_count);
        let expected_all = top_k_by_score_then_id(
            all_candidates
                .iter()
                .map(|&i| {
                    (
                        i,
                        kosha_vector_spfresh::cosine_similarity(&query, &raw_vecs[i as usize])
                            as f64,
                    )
                })
                .collect(),
            10,
        );
        for ((g_id, g_s), (e_id, e_s)) in got_all.iter().zip(&expected_all) {
            assert_eq!(g_id, e_id);
            assert!((g_s - e_s).abs() < 1e-5, "got {g_s} vs expected {e_s}");
        }

        // Zero-norm query yields 0.0 similarity without NaN.
        let zero = vec![0.0f32; dim];
        let (got_zero, scored_zero) = dv
            .score_field_vectors_topk("emb", &candidates, &zero, 5)
            .unwrap();
        assert_eq!(scored_zero, candidates.len());
        assert_eq!(got_zero.len(), 5);
        assert!(got_zero.iter().all(|(_, s)| *s == 0.0));

        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn doc_store_holds_placeholders_not_vector_json() {
        let dir = scratch("placeholder");
        write(
            &dir,
            VectorStoreMode::Sidecar,
            vec![("d0", vec![vector_field("emb", &[0.123_456_79, 9.5])])],
        );
        let raw = fs::read(dir.join("doc_store.bin")).unwrap();
        let text = String::from_utf8_lossy(&raw);
        assert!(
            !text.contains("0.12345679"),
            "vector JSON left in doc store"
        );
        let mut cursor = &raw[4..];
        let rec = parse_one_doc_record(&mut cursor, 0).unwrap();
        assert_eq!(rec.fields[0].name, "emb");
        assert_eq!(rec.fields[0].value, "", "placeholder");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn inline_mode_keeps_pre_243_layout() {
        let dir = scratch("inline");
        let json = "[0.5,1.5]";
        let footer = write(
            &dir,
            VectorStoreMode::Inline,
            vec![(
                "d0",
                vec![Field {
                    name: "emb".into(),
                    field_type: FieldType::Vector,
                    value: json.into(),
                }],
            )],
        );
        assert!(!footer.doc_vectors);
        assert!(!dir.join(DOC_VECTORS_FILE).exists());
        assert!(!fs::read_to_string(dir.join("footer.json"))
            .unwrap()
            .contains("doc_vectors"));
        let reader = SegmentReader::open(dir.clone()).unwrap();
        assert_eq!(
            reader.doc_record_full(0).unwrap().unwrap().fields[0].value,
            json
        );
        fs::remove_dir_all(dir).unwrap();
    }

    /// Unparseable vector JSON is never indexed, but stays inline verbatim
    /// so the stored document is lossless, next to moved vectors.
    #[test]
    fn unparseable_vectors_stay_inline() {
        let dir = scratch("odd");
        let bad = Field {
            name: "emb".into(),
            field_type: FieldType::Vector,
            value: "not a vector".into(),
        };
        let footer = write(
            &dir,
            VectorStoreMode::Sidecar,
            vec![
                ("bad", vec![bad]),
                ("good", vec![vector_field("emb", &[1.0, 2.0])]),
            ],
        );
        assert!(footer.doc_vectors);
        let reader = SegmentReader::open(dir.clone()).unwrap();
        assert_eq!(
            reader.doc_record_full(0).unwrap().unwrap().fields[0].value,
            "not a vector"
        );
        assert_eq!(
            parsed(&reader.doc_record_full(1).unwrap().unwrap().fields[0].value),
            vec![1.0, 2.0]
        );
        fs::remove_dir_all(dir).unwrap();
    }

    /// A sidecar segment without its sidecar must fail loudly, never hand
    /// out empty vector values a compaction would then write back out.
    #[test]
    fn missing_sidecar_is_an_error_and_not_local() {
        let dir = scratch("missing");
        write(
            &dir,
            VectorStoreMode::Sidecar,
            vec![("d0", vec![vector_field("emb", &[1.0, 2.0])])],
        );
        let sidecar = fs::read(dir.join(DOC_VECTORS_FILE)).unwrap();
        fs::remove_file(dir.join(DOC_VECTORS_FILE)).unwrap();
        let reader = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        assert!(!reader.has_local_doc_store());
        let err = reader.doc_record_full(0).unwrap_err().to_string();
        assert!(err.contains(DOC_VECTORS_FILE), "{err}");
        assert!(reader.iter_doc_records().next().unwrap().is_err());

        // Hydrated later (the server fetches it on demand): now it works,
        // with no reopen.
        fs::write(dir.join(DOC_VECTORS_FILE), &sidecar).unwrap();
        assert!(reader.has_local_doc_store());
        let rec = reader.doc_record_full(0).unwrap().unwrap();
        assert_eq!(parsed(&rec.fields[0].value), vec![1.0, 2.0]);
        fs::remove_dir_all(dir).unwrap();
    }

    /// #245: with neither whole file local, a reader serves documents from
    /// the sparse span cache — records from `doc_store.bin.spans`, vectors
    /// via a header span plus the doc's vector span — and `doc_is_local`
    /// reports exactly which documents are covered.
    #[test]
    fn documents_are_served_from_the_span_cache() {
        let dir = scratch("spans");
        write(
            &dir,
            VectorStoreMode::Sidecar,
            (0..5)
                .map(|i| {
                    (
                        ["d0", "d1", "d2", "d3", "d4"][i],
                        vec![
                            Field::text("t", format!("text {i}")),
                            vector_field("emb", &[i as f32, 0.5]),
                        ],
                    )
                })
                .collect(),
        );
        let ds = fs::read(dir.join(DOC_STORE_FILE)).unwrap();
        let dv = fs::read(dir.join(DOC_VECTORS_FILE)).unwrap();
        fs::remove_file(dir.join(DOC_STORE_FILE)).unwrap();
        fs::remove_file(dir.join(DOC_VECTORS_FILE)).unwrap();
        let reader = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        assert!(!reader.has_local_doc_store());
        assert!(!reader.doc_is_local(2));
        assert!(!reader.has_local_doc_vectors_header());
        assert!(reader.doc_vectors_span(2).is_err());
        assert!(reader.doc_record_full(2).is_err());

        let put = |file: &str, s: u64, e: u64, src: &[u8]| {
            let d = span_cache::spans_dir(&dir, file);
            fs::create_dir_all(&d).unwrap();
            fs::write(
                d.join(span_cache::span_file_name(s, e)),
                &src[s as usize..e as usize],
            )
            .unwrap();
        };
        // The header length is discoverable from a short prefix.
        let header_len = match doc_vectors_header_len(&dv[..10]).unwrap() {
            Err(need) => {
                assert!(need > 10);
                doc_vectors_header_len(&dv).unwrap().unwrap()
            }
            Ok(len) => len,
        };
        assert_eq!(header_len, 8 + 4 + 3 + 4 + 5 * 12);
        put(DOC_VECTORS_FILE, 0, header_len, &dv);
        assert!(reader.has_local_doc_vectors_header());
        let (vs, ve) = reader.doc_vectors_span(2).unwrap().unwrap();
        assert_eq!(ve - vs, 8);
        let (off, len) = reader.doc_span(2).unwrap();
        put(DOC_STORE_FILE, off, off + len as u64, &ds);
        assert!(!reader.doc_is_local(2), "vector span still missing");
        put(DOC_VECTORS_FILE, vs, ve, &dv);
        assert!(reader.doc_is_local(2));
        assert!(!reader.doc_is_local(3));

        let rec = reader.doc_record_full(2).unwrap().unwrap();
        assert_eq!(rec.fields[0].value, "text 2");
        let v: Vec<f32> = serde_json::from_str(&rec.fields[1].value).unwrap();
        assert_eq!(v, vec![2.0, 0.5]);
        assert!(reader.doc_record_full(3).is_err());

        // Whole files win once they land, spans or not.
        fs::write(dir.join(DOC_STORE_FILE), &ds).unwrap();
        fs::write(dir.join(DOC_VECTORS_FILE), &dv).unwrap();
        assert!(reader.doc_is_local(3));
        let rec = reader.doc_record_full(3).unwrap().unwrap();
        assert_eq!(rec.fields[0].value, "text 3");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn header_parse_from_prefix_matches_open() {
        let dir = scratch("prefix");
        write(
            &dir,
            VectorStoreMode::Sidecar,
            vec![("d0", vec![vector_field("emb", &[1.0, 2.0, 3.0])])],
        );
        let bytes = fs::read(dir.join(DOC_VECTORS_FILE)).unwrap();
        let whole = DocVectors::open(dir.join(DOC_VECTORS_FILE)).unwrap();
        let from_prefix = DocVectors::from_prefix(dir.clone(), &bytes[..32])
            .unwrap()
            .unwrap();
        assert_eq!(whole.doc_span(0), from_prefix.doc_span(0));
        assert_eq!(whole.file_len(), bytes.len() as u64);
        assert_eq!(from_prefix.file_len(), bytes.len() as u64);
        assert!(DocVectors::from_prefix(dir.clone(), &bytes[..9])
            .unwrap()
            .is_none());
        assert!(DocVectors::from_prefix(dir.clone(), b"XXXXXXXXXXXX").is_err());
        fs::remove_dir_all(dir).unwrap();
    }

    /// The batch reader behind exact filtered kNN (#252): only the named
    /// field, only the asked-for documents, in order — across both
    /// coalesced runs and gaps wide enough to seek over.
    #[test]
    fn visit_field_vectors_reads_one_field_of_the_wanted_documents() {
        let dir = scratch("visit");
        // 3000 docs x 2 fields x 8 dims x 4 B = 192 KB: a gap of 100
        // documents is 6.4 KB (read through), one of 2000 is 128 KB (seek).
        let docs: Vec<(String, Vec<Field>)> = (0..3000)
            .map(|i| {
                let a: Vec<f32> = (0..8).map(|d| (i * 8 + d) as f32).collect();
                let b: Vec<f32> = a.iter().map(|x| -x).collect();
                (
                    format!("d{i}"),
                    vec![vector_field("a", &a), vector_field("b", &b)],
                )
            })
            .collect();
        write(
            &dir,
            VectorStoreMode::Sidecar,
            docs.iter()
                .map(|(id, f)| (id.as_str(), f.clone()))
                .collect(),
        );
        let dv = DocVectors::open(dir.join(DOC_VECTORS_FILE)).unwrap();
        assert!(dv.has_field("b"));
        assert!(!dv.has_field("c"));
        let wanted = [0u32, 1, 100, 200, 2200, 2999, 5000];
        let mut seen = Vec::new();
        let n = dv
            .visit_field_vectors("b", &wanted, |doc_seq, v| seen.push((doc_seq, v.to_vec())))
            .unwrap();
        assert_eq!(n, 6, "doc_seq 5000 has no vector");
        let expected: Vec<(u32, Vec<f32>)> = wanted[..6]
            .iter()
            .map(|&i| (i, (0..8).map(|d| -((i * 8 + d) as f32)).collect()))
            .collect();
        assert_eq!(seen, expected);
        assert_eq!(dv.visit_field_vectors("c", &wanted, |_, _| {}).unwrap(), 0);
        assert_eq!(dv.visit_field_vectors("a", &[], |_, _| {}).unwrap(), 0);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn truncated_or_garbled_sidecar_is_rejected() {
        let dir = scratch("corrupt");
        write(
            &dir,
            VectorStoreMode::Sidecar,
            vec![("d0", vec![vector_field("emb", &[1.0, 2.0, 3.0])])],
        );
        let path = dir.join(DOC_VECTORS_FILE);
        let good = fs::read(&path).unwrap();
        for bad in [
            good[..good.len() - 1].to_vec(),
            good[..6].to_vec(),
            [b"XXXX".as_slice(), &good[4..]].concat(),
        ] {
            fs::write(&path, &bad).unwrap();
            assert!(DocVectors::open(path.clone()).is_err());
            let reader = SegmentReader::open_with_options(dir.clone(), false).unwrap();
            assert!(reader.doc_record_full(0).is_err());
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn parse_vector_store_mode() {
        assert_eq!(VectorStoreMode::parse(None), VectorStoreMode::Sidecar);
        assert_eq!(VectorStoreMode::parse(Some("")), VectorStoreMode::Sidecar);
        assert_eq!(
            VectorStoreMode::parse(Some("INLINE")),
            VectorStoreMode::Inline
        );
        assert_eq!(
            VectorStoreMode::parse(Some(" sidecar ")),
            VectorStoreMode::Sidecar
        );
        assert_eq!(
            VectorStoreMode::parse(Some("bogus")),
            VectorStoreMode::Sidecar
        );
    }

    /// Acceptance criterion from #243: the doc store shrinks by the vector
    /// JSON share. 1024-dim embeddings plus a short text field.
    #[test]
    fn sidecar_removes_the_vector_json_share_of_the_doc_store() {
        let docs = |n: usize| -> Vec<(String, Vec<Field>)> {
            (0..n)
                .map(|i| {
                    let v: Vec<f32> = (0..1024)
                        .map(|d| ((i * 1024 + d) as f32 * 0.618_034).sin() * 0.05)
                        .collect();
                    (
                        format!("doc{i}"),
                        vec![
                            Field::text("title", format!("paragraph {i} about something")),
                            vector_field("embedding", &v),
                        ],
                    )
                })
                .collect()
        };
        let size = |mode: VectorStoreMode| -> (u64, u64) {
            let dir = scratch("size");
            let d = docs(200);
            write(
                &dir,
                mode,
                d.iter().map(|(id, f)| (id.as_str(), f.clone())).collect(),
            );
            let ds = fs::metadata(dir.join("doc_store.bin")).unwrap().len();
            let dv = fs::metadata(dir.join(DOC_VECTORS_FILE)).map_or(0, |m| m.len());
            fs::remove_dir_all(dir).unwrap();
            (ds, dv)
        };
        let (inline_ds, _) = size(VectorStoreMode::Inline);
        let (sidecar_ds, sidecar_dv) = size(VectorStoreMode::Sidecar);
        eprintln!(
            "doc_store.bin inline={inline_ds} sidecar={sidecar_ds} doc_vectors.bin={sidecar_dv}"
        );
        assert!(
            sidecar_ds * 20 < inline_ds,
            "doc store should drop by >95%: {inline_ds} -> {sidecar_ds}"
        );
        assert!(
            sidecar_ds + sidecar_dv < inline_ds / 2,
            "binary vectors are smaller than their JSON: {inline_ds} -> {}",
            sidecar_ds + sidecar_dv
        );
    }
}

#[cfg(test)]
mod bounded_build_tests {
    use super::*;

    #[test]
    fn pre_v8_inverted_dispatch_rejects_a_tiered_toc() {
        let dir = std::env::temp_dir().join(format!("kosha-tiered-toc-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut writer = SegmentWriter::new(SegmentId("test".into()), dir.clone())
            .with_two_tier_head_fraction(0.25);
        writer.add_document(DocumentId("d".into()), vec![Field::text("t", "test")]);
        writer.finalize(Bm25Params::default()).unwrap();
        let toc = fs::read(dir.join("inverted.idx")).unwrap();
        let version = u32::from_le_bytes(toc[4..8].try_into().unwrap());
        assert_eq!(version, TIERED_SPLIT_INVERTED_VERSION);
        assert!(!(3..=7).contains(&version));
        // A reader through v7 skips its split parser and instead sees the
        // shared magic in the inline-format detector, then rejects v8.
        assert!(LazyInvertedIndex::detect(&toc));
        assert!(matches!(
            LazyInvertedIndex::from_bytes(toc, None),
            Err(KoshaError::CorruptSegment(message)) if message.contains("unsupported version 8")
        ));
        let reader = SegmentReader::open(dir.clone()).unwrap();
        assert_eq!(reader.postings("test").unwrap().len(), 1);
        let Some(InvertedAccess::Split(index)) = reader.inverted.get() else {
            panic!("expected a split reader");
        };
        let terms = index.monolithic_tier_terms().unwrap();
        assert_eq!(
            tier_metadata_heap_bytes(&dir),
            std::mem::size_of_val(terms) as u64,
        );
        assert!(!dir.join(TIER_TAIL_FILE).exists());
        fs::remove_dir_all(dir).unwrap();
    }

    fn scratch(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "kosha-bounded-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    /// A few thousand docs with a Zipf-ish vocabulary: shared stopwords
    /// (long posting lists across every run), mid-frequency words and
    /// per-doc unique terms, plus filters and a vector. `stop` is the
    /// very-high-df term: in every doc, 1 to 9 times, so its encoded
    /// postings are far bigger than a small build's per-term spill limit.
    fn corpus(n: usize) -> Vec<(DocumentId, Vec<Field>)> {
        (0..n)
            .map(|i| {
                let text = format!(
                    "the quick brown fox number {i} jumps over the lazy dog topic{} \
                     unique{i}term the end word{}{}",
                    i % 37,
                    (i * 7919) % 1013,
                    " stop".repeat(1 + i % 9)
                );
                (
                    DocumentId(format!("doc-{i:05}")),
                    vec![
                        Field::text("body", text),
                        Field::keyword("bucket", format!("b{}", i % 11)),
                        Field {
                            name: "rank".into(),
                            field_type: FieldType::Integer,
                            value: (i % 97).to_string(),
                        },
                        Field {
                            name: "emb".into(),
                            field_type: FieldType::Vector,
                            value: serde_json::to_string(&[
                                (i % 13) as f32,
                                1.0,
                                (i % 5) as f32 * 0.5,
                            ])
                            .unwrap(),
                        },
                    ],
                )
            })
            .collect()
    }

    fn build(
        dir: &Path,
        budget: usize,
        docs: &[(DocumentId, Vec<Field>)],
    ) -> (Footer, usize, usize) {
        build_version(dir, budget, docs, SKIP_SPLIT_INVERTED_VERSION)
    }

    fn build_version(
        dir: &Path,
        budget: usize,
        docs: &[(DocumentId, Vec<Field>)],
        version: u32,
    ) -> (Footer, usize, usize) {
        let mut w = SegmentWriter::new(SegmentId("seg".into()), dir.to_path_buf())
            .with_build_memory_bytes(budget)
            .with_postings_write_version(version);
        for (id, fields) in docs {
            w.add_document(id.clone(), fields.clone());
        }
        let runs = w.spilled_runs();
        let peak = w.peak_inverted_bytes();
        (w.finalize(Bm25Params::default()).unwrap(), runs, peak)
    }

    fn files(dir: &Path) -> Vec<(String, Vec<u8>)> {
        let mut out: Vec<(String, Vec<u8>)> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap())
            .filter(|e| e.file_type().unwrap().is_file())
            .map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                (name, fs::read(e.path()).unwrap())
            })
            .collect();
        out.sort();
        out
    }

    /// The spill path must be invisible in the output: a segment built with
    /// a tiny budget (dozens of runs, and a 4 KiB per-term encoder limit
    /// that the very-high-df `stop` spills past) is byte-for-byte the
    /// segment built fully in memory, footer aside from its timestamp.
    #[test]
    fn spilled_build_is_byte_identical_to_in_memory_build() {
        let docs = corpus(3_000);
        let (a_dir, b_dir) = (scratch("mem"), scratch("spill"));
        let (fa, runs_a, _) = build(&a_dir, usize::MAX, &docs);
        let (fb, runs_b, _) = build(&b_dir, 64 * 1024, &docs);
        assert_eq!(runs_a, 0);
        assert!(runs_b >= 10, "expected many runs, got {runs_b}");
        assert_eq!(term_spill_limit(64 * 1024), 4 * 1024);

        assert_same_files(&a_dir, &b_dir, &fa, &fb);
        assert!(!b_dir.join(BUILD_DIR).exists(), "scratch removed");

        // And it reads back: postings, blooms and stored docs.
        let r = SegmentReader::open(b_dir.clone()).unwrap();
        assert_eq!(r.doc_count(), 3_000);
        let the = r.postings("the").unwrap();
        assert_eq!(the.len(), 3_000);
        assert!(the.windows(2).all(|w| w[0].doc_id < w[1].doc_id));
        assert_eq!(the[42].positions, vec![0, 8, 13]);
        assert_eq!(r.postings("unique1234term").unwrap()[0].doc_id, 1234);
        // The high-df term: every doc, right tf and positions, and its
        // bytes are what the whole-list reference encoder produces.
        let stop = r.postings("stop").unwrap().into_owned();
        assert_eq!(stop.len(), 3_000);
        for (i, p) in stop.iter().enumerate() {
            assert_eq!(p.doc_id, i as u32);
            assert_eq!(p.term_frequency as usize, 1 + i % 9);
            assert_eq!(
                p.positions,
                (16..16 + (1 + i as u32 % 9)).collect::<Vec<_>>()
            );
        }
        let field_lengths: Vec<u32> = r.iter_doc_meta().map(|m| m.field_length).collect();
        let mut reference = Vec::new();
        write_postings_skip_split(&mut reference, &stop, &field_lengths);
        assert!(reference.len() > 3 * term_spill_limit(64 * 1024));
        let blob = read_inverted_payload(
            fs::read(b_dir.join(posting_blob_file_for_term("stop"))).unwrap(),
        )
        .unwrap();
        assert!(
            blob.windows(reference.len()).any(|w| w == reference),
            "streamed `stop` span equals the reference encoding"
        );
        assert!(fb
            .term_bloom
            .as_ref()
            .unwrap()
            .may_contain("unique2999term"));
        let rec = r.doc_record_full(2_999).unwrap().unwrap();
        assert_eq!(rec.doc_id.0, "doc-02999");
        fs::remove_dir_all(a_dir).unwrap();
        fs::remove_dir_all(b_dir).unwrap();
    }

    /// `KOSHA_POSTINGS_WRITE_VERSION=4` streams through the same encoder:
    /// spilled and in-memory v4 builds are identical and read back.
    #[test]
    fn spilled_v4_build_is_byte_identical_to_in_memory_build() {
        let docs = corpus(2_000);
        let (a_dir, b_dir) = (scratch("mem4"), scratch("spill4"));
        let (fa, _, _) = build_version(&a_dir, usize::MAX, &docs, SPLIT_INVERTED_VERSION);
        let (fb, runs_b, _) = build_version(&b_dir, 64 * 1024, &docs, SPLIT_INVERTED_VERSION);
        assert!(runs_b >= 5, "expected several runs, got {runs_b}");
        assert_same_files(&a_dir, &b_dir, &fa, &fb);
        let toc = read_inverted_payload(fs::read(b_dir.join("inverted.idx")).unwrap()).unwrap();
        assert_eq!(toc[4..8], SPLIT_INVERTED_VERSION.to_le_bytes());
        let r = SegmentReader::open(b_dir.clone()).unwrap();
        let stop = r.postings("stop").unwrap().into_owned();
        assert_eq!(stop.len(), 2_000);
        let mut reference = Vec::new();
        write_postings_varint_delta(&mut reference, &stop);
        let blob = read_inverted_payload(
            fs::read(b_dir.join(posting_blob_file_for_term("stop"))).unwrap(),
        )
        .unwrap();
        assert!(blob.windows(reference.len()).any(|w| w == reference));
        fs::remove_dir_all(a_dir).unwrap();
        fs::remove_dir_all(b_dir).unwrap();
    }

    /// The streaming encoder emits exactly the whole-list encoders' bytes,
    /// for both versions, across block boundaries, spills and reuse.
    #[test]
    fn term_encoder_matches_whole_list_encoders() {
        let dir = scratch("encoder");
        fs::create_dir_all(&dir).unwrap();
        let field_lengths: Vec<u32> = (0..5_000u32).map(|i| 3 + (i * 31) % 200).collect();
        let mut x = 7u64;
        let mut rand = move |m: u32| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((x >> 33) as u32) % m
        };
        // Lengths around the block size, and one in every doc.
        let mut terms: Vec<Vec<Posting>> = Vec::new();
        for n in [1usize, 2, 127, 128, 129, 255, 256, 257, 1_000, 5_000] {
            let mut doc = 0u32;
            let postings = (0..n)
                .map(|k| {
                    doc = if n == 5_000 {
                        k as u32
                    } else {
                        doc + 1 + rand(3)
                    };
                    let tf = 1 + rand(6);
                    let mut pos = 0;
                    let positions = (0..tf)
                        .map(|_| {
                            pos += rand(400);
                            pos
                        })
                        .collect();
                    Posting {
                        doc_id: doc,
                        term_frequency: tf,
                        positions,
                    }
                })
                .collect();
            terms.push(postings);
        }
        for version in [
            SKIP_SPLIT_INVERTED_VERSION,
            SPLIT_INVERTED_VERSION,
            BITPACKED_SKIP_SPLIT_INVERTED_VERSION,
        ] {
            // A 64-byte limit spills nearly every posting.
            let mut encoder = TermEncoder::new(version, &dir, 64);
            for postings in &terms {
                let mut expected = Vec::new();
                if version == SPLIT_INVERTED_VERSION {
                    write_postings_varint_delta(&mut expected, postings);
                } else if version == BITPACKED_SKIP_SPLIT_INVERTED_VERSION {
                    write_postings_skip_split_v6(&mut expected, postings, &field_lengths);
                } else {
                    write_postings_skip_split(&mut expected, postings, &field_lengths);
                }
                for p in postings {
                    encoder
                        .push(p.doc_id, p.term_frequency, &p.positions, &field_lengths)
                        .unwrap();
                }
                let mut got = Vec::new();
                let len = encoder.finish(&mut got).unwrap();
                assert_eq!(len as usize, got.len());
                assert!(
                    got == expected,
                    "v{version}, {} postings: streamed bytes differ",
                    postings.len()
                );
            }
            assert!(encoder.spilled_total() > 0, "the spill files were used");
        }
        fs::remove_dir_all(dir).unwrap();
    }

    /// Sum of all `postings-*.bin` shard bytes in a segment directory.
    fn postings_bytes(dir: &Path) -> u64 {
        files(dir)
            .iter()
            .filter(|(n, _)| n.starts_with("postings"))
            .map(|(_, b)| b.len() as u64)
            .sum()
    }

    #[test]
    fn v7_review_preserves_tokens_colliding_with_field_norms() {
        let key = kosha_core::fields::field_norms_key("body");
        let analysis = AnalysisConfig {
            default: kosha_core::analysis::AnalyzerSpec::legacy(),
            ..AnalysisConfig::default()
        };
        let mut expected = None;
        for (i, version) in [
            SKIP_SPLIT_INVERTED_VERSION,
            BITPACKED_SKIP_SPLIT_INVERTED_VERSION,
            PACKED_POSITIONS_INVERTED_VERSION,
        ]
        .into_iter()
        .enumerate()
        {
            let dir = scratch(&format!("colliding-norms-{version}"));
            let mut writer = SegmentWriter::new(SegmentId("collision".into()), dir.clone())
                .with_field_index(true)
                .with_analysis(&analysis)
                .with_postings_write_version(version);
            writer.add_document(DocumentId("0".into()), vec![Field::text("body", &key)]);
            writer.add_document(DocumentId("1".into()), vec![Field::text("body", "foo bar")]);
            writer.finalize(Bm25Params::default()).unwrap();
            let reader = SegmentReader::open(dir.clone()).unwrap();
            let postings = reader.postings(&key).unwrap().to_vec();
            if i == 0 {
                assert!(postings.iter().any(|p| !p.positions.is_empty()));
                assert!(postings.iter().any(|p| p.positions.is_empty()));
                expected = Some(postings);
            } else {
                assert_eq!(Some(postings), expected);
            }
            fs::remove_dir_all(dir).unwrap();
        }
    }

    /// #727: a store-only field (`indexed: false`) reaches the doc store
    /// and nothing else: no postings (combined or per-field), no norms, no
    /// field statistics, no filter column and no bloom.
    #[test]
    fn store_only_fields_are_stored_but_not_indexed() {
        let analysis = AnalysisConfig {
            unindexed: ["secret".to_string(), "rank".to_string(), "meta".to_string()].into(),
            ..AnalysisConfig::default()
        };
        let dir = scratch("store-only");
        let mut writer = SegmentWriter::new(SegmentId("store-only".into()), dir.clone())
            .with_field_index(true)
            .with_analysis(&analysis);
        writer.add_document(
            DocumentId("0".into()),
            vec![
                Field::text("body", "visible words"),
                Field::text("secret", "hidden"),
                Field::integer("rank", 7),
                Field::keyword("tag", "t1"),
                Field::text("meta.note", "nested"),
            ],
        );
        writer.finalize(Bm25Params::default()).unwrap();
        let reader = SegmentReader::open(dir.clone()).unwrap();
        assert!(reader.contains_term("visible"));
        assert!(!reader.contains_term("hidden"));
        assert!(!reader.contains_term("nested"));
        assert!(reader.postings("hidden").is_none_or(|p| p.is_empty()));
        let field_key = kosha_core::fields::field_term_key("secret", "hidden");
        assert!(reader.postings(&field_key).is_none_or(|p| p.is_empty()));
        let footer = reader.footer();
        let index = footer.field_index.as_ref().unwrap();
        assert!(index.fields.contains_key("body"));
        assert!(!index.fields.contains_key("secret"));
        let blooms = footer.filter_blooms.as_ref().unwrap();
        assert!(blooms.contains_key("tag"));
        assert!(!blooms.contains_key("secret") && !blooms.contains_key("rank"));
        if let Some(columns) = footer.filter_columns.as_ref() {
            assert!(columns.iter().any(|c| c.name == "tag"));
            assert!(!columns
                .iter()
                .any(|c| c.name == "secret" || c.name == "rank"));
        }
        let record = reader.doc_record_full(0).unwrap().unwrap();
        let value = |name: &str| {
            record
                .fields
                .iter()
                .find(|f| f.name == name)
                .map(|f| f.value.clone())
        };
        assert_eq!(value("secret").as_deref(), Some("hidden"));
        assert_eq!(value("rank").as_deref(), Some("7"));
        fs::remove_dir_all(dir).unwrap();
    }

    /// Compaction hands vectors over apart from their blanked values; a
    /// store-only vector field keeps its value inline instead of losing it.
    #[test]
    fn store_only_vector_supplied_apart_is_kept_inline() {
        let analysis = AnalysisConfig {
            unindexed: ["emb".to_string()].into(),
            ..AnalysisConfig::default()
        };
        let dir = scratch("store-only-vector");
        let mut writer = SegmentWriter::new(SegmentId("store-only-vector".into()), dir.clone())
            .with_field_index(true)
            .with_analysis(&analysis);
        let mut blank = Field::vector("emb", Vec::new());
        blank.value.clear();
        writer.add_document_with_vectors(
            DocumentId("0".into()),
            vec![Field::text("body", "words"), blank],
            vec![(1, vec![0.5, 0.25])],
        );
        writer.finalize(Bm25Params::default()).unwrap();
        let reader = SegmentReader::open(dir.clone()).unwrap();
        let record = reader.doc_record_full(0).unwrap().unwrap();
        let emb = record.fields.iter().find(|f| f.name == "emb").unwrap();
        assert_eq!(
            serde_json::from_str::<Vec<f32>>(&emb.value).unwrap(),
            vec![0.5, 0.25]
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn v7_review_cache_charge_counts_allocated_positions() {
        let dir = scratch("positions-cache-charge");
        for version in [
            SKIP_SPLIT_INVERTED_VERSION,
            BITPACKED_SKIP_SPLIT_INVERTED_VERSION,
            PACKED_POSITIONS_INVERTED_VERSION,
        ] {
            let mut encoder = TermEncoder::new(version, &dir, 4096);
            encoder.push(0, 3, &[1, 2, 3], &[]).unwrap();
            let mut bytes = Vec::new();
            encoder.finish(&mut bytes).unwrap();
            let parsed = BlockedTermPostings::parse(Arc::new(bytes), version).unwrap();
            let (postings, charged) = parsed.decode_full("term").unwrap();
            assert_eq!(
                charged,
                std::mem::size_of::<Posting>()
                    + postings[0].positions.capacity() * std::mem::size_of::<u32>(),
                "v{version}",
            );
        }
    }

    #[test]
    fn v7_position_groups_round_trip_and_reject_truncation() {
        let dir = scratch("v7groups");
        fs::create_dir_all(&dir).unwrap();
        let mut encoder = TermEncoder::new(PACKED_POSITIONS_INVERTED_VERSION, &dir, 64);
        let mut postings = Vec::new();
        // A singleton term, then full scoring blocks plus a singleton tail.
        // Include zero-width, wide, and wrapping deltas, and a posting
        // spanning multiple groups with very different widths.
        for n in [1, SCORING_BLOCK_LEN * 2 + 1] {
            postings.clear();
            for i in 0..n as u32 {
                let positions = match i {
                    0 => vec![0; 256],
                    1 => (0..260).map(|j| j * 31).collect(),
                    2 => vec![u32::MAX, 42, 1],
                    _ => vec![i * 5, i * 5 + 1],
                };
                postings.push(Posting {
                    doc_id: 600 + i * 2,
                    term_frequency: positions.len() as u32,
                    positions,
                });
            }
            for p in &postings {
                encoder
                    .push(p.doc_id, p.term_frequency, &p.positions, &[])
                    .unwrap();
            }
            let mut bytes = Vec::new();
            encoder.finish(&mut bytes).unwrap();
            let parsed = BlockedTermPostings::parse(
                Arc::new(bytes.clone()),
                PACKED_POSITIONS_INVERTED_VERSION,
            )
            .unwrap();
            assert_eq!(parsed.decode_full("term").unwrap().0, postings);
            assert_eq!(
                parsed.blocks.last().unwrap().scoring_start,
                parsed.blocks.last().unwrap().scoring_end
            );
            for cut in [parsed.positions_base as usize, bytes.len() - 1] {
                let corrupt = BlockedTermPostings::parse(
                    Arc::new(bytes[..cut].to_vec()),
                    PACKED_POSITIONS_INVERTED_VERSION,
                )
                .unwrap();
                assert!(corrupt.decode_full("term").is_none());
            }
        }
        assert!(encoder.spilled_total() > 0);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn v7_rejects_explicit_position_marker_on_ordinary_term() {
        let dir = scratch("v7corrupt-position-mode");
        let version = PACKED_POSITIONS_INVERTED_VERSION;
        let mut encoder = TermEncoder::new(version, &dir, 4096);
        let positions = [3, 4, 5, 2053];
        encoder.push(0, 4, &positions, &[]).unwrap();
        let mut bytes = Vec::new();
        encoder.finish(&mut bytes).unwrap();
        let clean = BlockedTermPostings::parse(Arc::new(bytes.clone()), version).unwrap();
        assert_eq!(clean.decode_full("term").unwrap().0[0].positions, positions);
        let marker = &mut bytes[clean.positions_base as usize];
        assert_eq!(*marker, 33);
        *marker = EXPLICIT_POSITION_COUNTS_MARKER;
        let corrupt = BlockedTermPostings::parse(Arc::new(bytes), version).unwrap();
        assert!(corrupt.decode_full("term").is_none());
    }

    #[test]
    fn v7_compaction_preserves_positions_and_field_norms_across_versions() {
        let docs = corpus(257);
        let (v6, v7, v5) = (scratch("v7cmp6"), scratch("v7cmp7"), scratch("v7cmp5"));
        let writer = |dir: &Path, version| {
            SegmentWriter::new(SegmentId("v7compact".into()), dir.to_path_buf())
                .with_field_index(true)
                .with_build_memory_bytes(64 * 1024)
                .with_postings_write_version(version)
        };
        let mut w = writer(&v6, BITPACKED_SKIP_SPLIT_INVERTED_VERSION);
        for (id, fields) in docs {
            w.add_document(id, fields);
        }
        w.finalize(Bm25Params::default()).unwrap();
        for (src, dst, version) in [
            (&v6, &v7, PACKED_POSITIONS_INVERTED_VERSION),
            (&v7, &v5, SKIP_SPLIT_INVERTED_VERSION),
        ] {
            let reader = SegmentReader::open(src.clone()).unwrap();
            let mut w = writer(dst, version);
            for raw in reader.iter_doc_records_raw() {
                let raw = raw.unwrap();
                w.add_document_with_vectors(raw.record.doc_id, raw.record.fields, raw.vectors);
            }
            w.finalize(Bm25Params::default()).unwrap();
            let stats = postings_section_stats(dst).unwrap();
            assert_eq!(stats.inverted_version, version);
            assert!(inverted_uses_posting_blobs(dst));
            assert_eq!(
                stats.skip_bytes + stats.scoring_bytes + stats.positions_bytes,
                stats.shard_logical_bytes
            );
            let merged = SegmentReader::open(dst.clone()).unwrap();
            let terms = reader.inverted_loaded().unwrap().all_terms();
            assert_eq!(terms, merged.inverted_loaded().unwrap().all_terms());
            let norms = kosha_core::fields::field_norms_key("body");
            assert!(terms.contains(&norms.as_str()));
            assert!(merged
                .postings(&norms)
                .unwrap()
                .iter()
                .all(|p| p.positions.is_empty()));
            for term in terms {
                assert_eq!(
                    &*reader.postings(term).unwrap(),
                    &*merged.postings(term).unwrap(),
                    "{term}"
                );
            }
        }
        assert!(postings_bytes(&v7) < postings_bytes(&v6));
        for dir in [v6, v7, v5] {
            fs::remove_dir_all(dir).unwrap();
        }
    }

    /// v6 (#386): spilled and in-memory builds are byte-identical, the TOC
    /// says v6, and every term reads back exactly as from a v5 build of the
    /// same documents — full postings, skip table and every scoring block.
    #[test]
    fn v6_build_reads_back_identically_to_v5() {
        let docs = corpus(3_000);
        let (v5_dir, mem_dir, spill_dir) =
            (scratch("v6ref5"), scratch("v6mem"), scratch("v6spill"));
        build_version(&v5_dir, usize::MAX, &docs, SKIP_SPLIT_INVERTED_VERSION);
        let (fa, _, _) = build_version(
            &mem_dir,
            usize::MAX,
            &docs,
            BITPACKED_SKIP_SPLIT_INVERTED_VERSION,
        );
        let (fb, runs, _) = build_version(
            &spill_dir,
            64 * 1024,
            &docs,
            BITPACKED_SKIP_SPLIT_INVERTED_VERSION,
        );
        assert!(runs >= 5, "expected several runs, got {runs}");
        assert_same_files(&mem_dir, &spill_dir, &fa, &fb);
        let toc = read_inverted_payload(fs::read(mem_dir.join("inverted.idx")).unwrap()).unwrap();
        assert_eq!(
            toc[4..8],
            BITPACKED_SKIP_SPLIT_INVERTED_VERSION.to_le_bytes()
        );

        let r5 = SegmentReader::open(v5_dir.clone()).unwrap();
        let r6 = SegmentReader::open(mem_dir.clone()).unwrap();
        let terms: Vec<String> = r5.all_terms().iter().map(|t| t.to_string()).collect();
        assert_eq!(
            r6.all_terms(),
            terms.iter().map(|t| t.as_str()).collect::<Vec<_>>()
        );
        assert!(r5.postings("stop").unwrap().len() >= 2 * SCORING_BLOCK_LEN);
        for term in &terms {
            assert_eq!(
                &*r5.postings(term).unwrap(),
                &*r6.postings(term).unwrap(),
                "{term}"
            );
        }
        let s5 = r5.scoring_postings_for_terms(&terms);
        let s6 = r6.scoring_postings_for_terms(&terms);
        assert_eq!(s5.len(), terms.len());
        assert_eq!(s6.len(), terms.len());
        let (mut a, mut b) = (Vec::new(), Vec::new());
        let mut full_blocks = 0;
        for ((t5, p5), (t6, p6)) in s5.iter().zip(&s6) {
            assert_eq!(t5, t6);
            let (ScoringPostingsRef::Blocked(p5), ScoringPostingsRef::Blocked(p6)) = (p5, p6)
            else {
                panic!("v5 and v6 must both take the blocked scoring path");
            };
            assert_eq!(p5.version, SKIP_SPLIT_INVERTED_VERSION);
            assert_eq!(p6.version, BITPACKED_SKIP_SPLIT_INVERTED_VERSION);
            assert_eq!(p5.doc_count(), p6.doc_count());
            assert_eq!(p5.block_count(), p6.block_count());
            for blk in 0..p5.block_count() {
                let (x, y) = (p5.summary(blk), p6.summary(blk));
                assert_eq!(
                    (x.last_doc_id, x.max_tf, x.min_field_length),
                    (y.last_doc_id, y.max_tf, y.min_field_length)
                );
                assert!(p5.read_block(blk, &mut a));
                assert!(p6.read_block(blk, &mut b));
                assert_eq!(a, b, "{t5} block {blk}");
                full_blocks += usize::from(a.len() == SCORING_BLOCK_LEN);
            }
        }
        assert!(full_blocks > 10, "corpus must exercise bit-packed blocks");
        let (b5, b6) = (postings_bytes(&v5_dir), postings_bytes(&mem_dir));
        assert!(
            b6 < b5,
            "v6 postings {b6} B should be smaller than v5 {b5} B"
        );
        for d in [v5_dir, mem_dir, spill_dir] {
            fs::remove_dir_all(d).unwrap();
        }
    }

    /// Compaction across versions (#386): re-merging a v6 segment's raw
    /// records with a v5 writer (rollback) and back to v6 (roll forward)
    /// yields the same postings for every term.
    #[test]
    fn v6_segments_compact_to_v5_and_back() {
        let docs = corpus(600);
        let (v6_dir, v5_dir, back_dir) = (scratch("cmp6"), scratch("cmp5"), scratch("cmp6b"));
        build_version(
            &v6_dir,
            usize::MAX,
            &docs,
            BITPACKED_SKIP_SPLIT_INVERTED_VERSION,
        );
        let remerge_to = |src: &Path, dst: &Path, version: u32| {
            let r = SegmentReader::open(src.to_path_buf()).unwrap();
            let mut w = SegmentWriter::new(SegmentId("c".into()), dst.to_path_buf())
                .with_postings_write_version(version);
            for raw in r.iter_doc_records_raw() {
                let raw = raw.unwrap();
                w.add_document_with_vectors(raw.record.doc_id, raw.record.fields, raw.vectors);
            }
            w.finalize(Bm25Params::default()).unwrap();
        };
        remerge_to(&v6_dir, &v5_dir, SKIP_SPLIT_INVERTED_VERSION);
        remerge_to(&v5_dir, &back_dir, BITPACKED_SKIP_SPLIT_INVERTED_VERSION);
        let toc = read_inverted_payload(fs::read(v5_dir.join("inverted.idx")).unwrap()).unwrap();
        assert_eq!(toc[4..8], SKIP_SPLIT_INVERTED_VERSION.to_le_bytes());
        let (r6, r5, rb) = (
            SegmentReader::open(v6_dir.clone()).unwrap(),
            SegmentReader::open(v5_dir.clone()).unwrap(),
            SegmentReader::open(back_dir.clone()).unwrap(),
        );
        let terms = r6.all_terms();
        assert_eq!(terms, r5.all_terms());
        for term in terms {
            let p = r6.postings(term).unwrap();
            assert_eq!(&*p, &*r5.postings(term).unwrap(), "{term}");
            assert_eq!(&*p, &*rb.postings(term).unwrap(), "{term}");
        }
        assert_eq!(postings_bytes(&v6_dir), postings_bytes(&back_dir));
        for d in [v6_dir, v5_dir, back_dir] {
            fs::remove_dir_all(d).unwrap();
        }
    }

    /// `postings_section_stats` (#386 diagnostics): on v5 and v6 builds of
    /// the same documents, the stored scoring bytes equal the re-encoded
    /// size in the segment's own codec, the re-encoded sizes agree across
    /// the two builds, positions are byte-identical in size, and the
    /// sections tile the shards exactly.
    #[test]
    fn postings_section_stats_match_both_codecs() {
        let docs = corpus(1_500);
        let (d5, d6) = (scratch("stats5"), scratch("stats6"));
        build_version(&d5, usize::MAX, &docs, SKIP_SPLIT_INVERTED_VERSION);
        build_version(
            &d6,
            usize::MAX,
            &docs,
            BITPACKED_SKIP_SPLIT_INVERTED_VERSION,
        );
        let s5 = postings_section_stats(&d5).unwrap();
        let s6 = postings_section_stats(&d6).unwrap();
        assert_eq!(s5.inverted_version, SKIP_SPLIT_INVERTED_VERSION);
        assert_eq!(s6.inverted_version, BITPACKED_SKIP_SPLIT_INVERTED_VERSION);
        assert_eq!(s5.scoring_bytes, s5.scoring_bytes_as_v5);
        assert_eq!(s6.scoring_bytes, s6.scoring_bytes_as_v6);
        assert_eq!(s5.scoring_bytes_as_v5, s6.scoring_bytes_as_v5);
        assert_eq!(s5.scoring_bytes_as_v6, s6.scoring_bytes_as_v6);
        assert!(s6.scoring_bytes < s5.scoring_bytes);
        assert_eq!(
            (s5.terms, s5.postings, s5.postings_in_full_blocks),
            (s6.terms, s6.postings, s6.postings_in_full_blocks)
        );
        assert!(s5.postings_in_full_blocks > 0);
        assert_eq!(s5.positions_bytes, s6.positions_bytes);
        for s in [&s5, &s6] {
            assert_eq!(
                s.skip_bytes + s.scoring_bytes + s.positions_bytes,
                s.shard_logical_bytes
            );
        }
        for d in [d5, d6] {
            fs::remove_dir_all(d).unwrap();
        }
    }

    /// Default writer emits v6 (#386); v5 and v7 are opt-in.
    #[test]
    fn default_writer_emits_v6() {
        // The env gate is process-global; only assert when unset.
        if std::env::var_os("KOSHA_POSTINGS_WRITE_VERSION").is_none() {
            assert_eq!(
                postings_write_version(),
                BITPACKED_SKIP_SPLIT_INVERTED_VERSION
            );
        }
        let dir = scratch("v6default");
        let docs = corpus(50);
        let mut w = SegmentWriter::new(SegmentId("seg".into()), dir.clone());
        for (id, fields) in &docs {
            w.add_document(id.clone(), fields.clone());
        }
        w.finalize(Bm25Params::default()).unwrap();
        let toc = read_inverted_payload(fs::read(dir.join("inverted.idx")).unwrap()).unwrap();
        assert_eq!(
            toc[4..8],
            postings_write_version().to_le_bytes(),
            "writer follows the env gate"
        );
        fs::remove_dir_all(dir).unwrap();
    }

    /// Corrupting any byte of a v6 span's bit-packed scoring section must
    /// never yield a block whose decode succeeds with different doc ids.
    #[test]
    fn v6_corrupt_scoring_bytes_fail_closed() {
        let postings: Vec<Posting> = (0..300u32)
            .map(|i| Posting {
                doc_id: i * 5 + (i % 3),
                term_frequency: 1 + i % 4,
                positions: vec![i % 7],
            })
            .collect();
        let field_lengths = vec![10u32; 2_000];
        let mut span = Vec::new();
        write_postings_skip_split_v6(&mut span, &postings, &field_lengths);
        let clean = BlockedTermPostings::parse(
            Arc::new(span.clone()),
            BITPACKED_SKIP_SPLIT_INVERTED_VERSION,
        )
        .unwrap();
        let mut reference = Vec::new();
        let mut expect = Vec::new();
        for blk in 0..clean.block_count() {
            assert!(clean.read_block(blk, &mut reference));
            expect.push(reference.clone());
        }
        let scoring = clean.scoring_base as usize..clean.positions_base as usize;
        let mut out = Vec::new();
        for i in scoring {
            for bit in [0u8, 3, 7] {
                let mut bad = span.clone();
                bad[i] ^= 1 << bit;
                let Some(parsed) = BlockedTermPostings::parse(
                    Arc::new(bad),
                    BITPACKED_SKIP_SPLIT_INVERTED_VERSION,
                ) else {
                    continue;
                };
                for (blk, want) in expect.iter().enumerate() {
                    if parsed.read_block(blk, &mut out) {
                        // A flipped tf bit is undetectable (as in v5) and
                        // only changes a score; doc ids must never move.
                        let got: Vec<u32> = out.iter().map(|p| p.doc_id).collect();
                        let w: Vec<u32> = want.iter().map(|p| p.doc_id).collect();
                        assert_eq!(got, w, "byte {i} bit {bit} block {blk}");
                    }
                }
            }
        }
    }

    fn assert_same_files(a_dir: &Path, b_dir: &Path, fa: &Footer, fb: &Footer) {
        let (a, b) = (files(a_dir), files(b_dir));
        let names: Vec<&str> = a.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, b.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>());
        assert!(names.iter().any(|n| n.starts_with("postings")), "{names:?}");
        for ((name, x), (_, y)) in a.iter().zip(&b) {
            if name == "footer.json" {
                continue;
            }
            assert!(
                x == y,
                "{name} differs between in-memory and spilled builds"
            );
        }
        let mut fa_json = serde_json::to_value(fa).unwrap();
        let mut fb_json = serde_json::to_value(fb).unwrap();
        fa_json["created_at"] = serde_json::Value::Null;
        fb_json["created_at"] = serde_json::Value::Null;
        assert_eq!(fa_json, fb_json);
    }

    /// Tricky f32s: their JSON round trip is exact too, but the raw path
    /// must not depend on that.
    fn vector_docs(n: usize) -> Vec<(DocumentId, Vec<Field>)> {
        (0..n)
            .map(|i| {
                let v = [
                    1.0f32 / 3.0 + i as f32,
                    -0.0,
                    f32::MIN_POSITIVE / 7.0,
                    f32::MAX,
                    std::f32::consts::PI * i as f32,
                ];
                let mut fields = vec![
                    Field::text("body", format!("doc {i} text")),
                    Field::keyword("tag", format!("t{}", i % 3)),
                    Field {
                        name: "emb".into(),
                        field_type: FieldType::Vector,
                        value: serde_json::to_string(&v).unwrap(),
                    },
                ];
                if i % 2 == 0 {
                    fields.push(Field::text("notes", "after the vector"));
                }
                (DocumentId(format!("v{i}")), fields)
            })
            .collect()
    }

    fn write_segment(dir: &Path, mode: VectorStoreMode, docs: &[(DocumentId, Vec<Field>)]) {
        let mut w = SegmentWriter::new(SegmentId("v".into()), dir.to_path_buf())
            .with_vector_store_mode(mode);
        for (id, fields) in docs {
            w.add_document(id.clone(), fields.clone());
        }
        w.finalize(Bm25Params::default()).unwrap();
    }

    /// Re-write `src` through the merge path (`iter_doc_records_raw` +
    /// `add_document_with_vectors`).
    fn remerge(src: &Path, dst: &Path, mode: VectorStoreMode) {
        let r = SegmentReader::open(src.to_path_buf()).unwrap();
        let mut w = SegmentWriter::new(SegmentId("v".into()), dst.to_path_buf())
            .with_vector_store_mode(mode);
        for raw in r.iter_doc_records_raw() {
            let raw = raw.unwrap();
            w.add_document_with_vectors(raw.record.doc_id, raw.record.fields, raw.vectors);
        }
        w.finalize(Bm25Params::default()).unwrap();
    }

    fn vector_bits(dir: &Path) -> Vec<(String, String, Vec<u32>)> {
        let r = SegmentReader::open(dir.to_path_buf()).unwrap();
        let mut out = Vec::new();
        for rec in r.iter_doc_records() {
            let rec = rec.unwrap();
            for f in rec
                .fields
                .iter()
                .filter(|f| f.field_type == FieldType::Vector)
            {
                let v: Vec<f32> = serde_json::from_str(&f.value).unwrap();
                out.push((
                    rec.doc_id.0.clone(),
                    f.name.clone(),
                    v.iter().map(|x| x.to_bits()).collect(),
                ));
            }
        }
        out
    }

    /// The merge path hands sidecar vectors over as f32: a sidecar →
    /// sidecar re-merge reproduces every file, and sidecar ↔ inline
    /// conversions keep the vectors bit-identical.
    #[test]
    fn raw_records_pass_vectors_through_bit_identically() {
        let docs = vector_docs(300);
        let sidecar = scratch("vec-sidecar");
        let inline = scratch("vec-inline");
        write_segment(&sidecar, VectorStoreMode::Sidecar, &docs);
        write_segment(&inline, VectorStoreMode::Inline, &docs);
        let expected = vector_bits(&sidecar);
        assert_eq!(expected.len(), 300);
        assert_eq!(vector_bits(&inline), expected);

        let raw = SegmentReader::open(sidecar.clone()).unwrap();
        let first = raw.iter_doc_records_raw().next().unwrap().unwrap();
        assert!(first.record.fields[2].value.is_empty(), "placeholder kept");
        assert_eq!(first.vectors.len(), 1);
        assert_eq!(first.vectors[0].0, 2, "index into the record's fields");
        let want: Vec<f32> = serde_json::from_str(&docs[0].1[2].value).unwrap();
        assert_eq!(
            first.vectors[0]
                .1
                .iter()
                .map(|x| x.to_bits())
                .collect::<Vec<_>>(),
            want.iter().map(|x| x.to_bits()).collect::<Vec<_>>()
        );

        // sidecar → sidecar: same bytes, file for file.
        let again = scratch("vec-sidecar2");
        remerge(&sidecar, &again, VectorStoreMode::Sidecar);
        let (fa, fb) = (
            SegmentReader::read_footer(&sidecar).unwrap(),
            SegmentReader::read_footer(&again).unwrap(),
        );
        assert_same_files(&sidecar, &again, &fa, &fb);

        // sidecar → inline: the writer fills in the JSON, exactly as
        // `doc_record_full` does, so the doc store matches an inline build.
        let to_inline = scratch("vec-to-inline");
        remerge(&sidecar, &to_inline, VectorStoreMode::Inline);
        assert!(!SegmentReader::read_footer(&to_inline).unwrap().doc_vectors);
        assert_eq!(
            fs::read(to_inline.join("doc_store.bin")).unwrap(),
            fs::read(inline.join("doc_store.bin")).unwrap()
        );
        assert_eq!(vector_bits(&to_inline), expected);

        // inline → sidecar: nothing supplied, parsed from the JSON.
        let to_sidecar = scratch("vec-to-sidecar");
        remerge(&inline, &to_sidecar, VectorStoreMode::Sidecar);
        assert_eq!(
            fs::read(to_sidecar.join(DOC_VECTORS_FILE)).unwrap(),
            fs::read(sidecar.join(DOC_VECTORS_FILE)).unwrap()
        );
        assert_eq!(vector_bits(&to_sidecar), expected);

        for d in [sidecar, inline, again, to_inline, to_sidecar] {
            fs::remove_dir_all(d).unwrap();
        }
    }

    /// A placeholder with no sidecar entry fails the raw read too.
    #[test]
    fn raw_records_reject_a_missing_sidecar_vector() {
        let dir = scratch("vec-missing");
        write_segment(&dir, VectorStoreMode::Sidecar, &vector_docs(3));
        // Rewrite the sidecar with doc 1's entries dropped.
        let mut w = SegmentWriter::new(SegmentId("x".into()), scratch("vec-missing-src"))
            .with_vector_store_mode(VectorStoreMode::Sidecar);
        let docs = vector_docs(3);
        w.add_document(docs[0].0.clone(), docs[0].1.clone());
        w.add_document(docs[2].0.clone(), docs[2].1.clone());
        let other = w.output_dir.clone();
        w.finalize(Bm25Params::default()).unwrap();
        fs::copy(other.join(DOC_VECTORS_FILE), dir.join(DOC_VECTORS_FILE)).unwrap();
        let r = SegmentReader::open(dir.clone()).unwrap();
        let results: Vec<_> = r.iter_doc_records_raw().collect();
        assert!(results
            .iter()
            .any(|r| matches!(r, Err(KoshaError::CorruptSegment(_)))));
        fs::remove_dir_all(dir).unwrap();
        fs::remove_dir_all(other).unwrap();
    }

    /// The in-memory postings never exceed the budget by more than one
    /// document's worth before a spill.
    #[test]
    fn in_memory_postings_stay_within_budget() {
        let docs = corpus(2_000);
        let dir = scratch("budget");
        let budget = 32 * 1024;
        let (_, runs, peak) = build(&dir, budget, &docs);
        assert!(runs > 0);
        assert!(peak <= budget + 4 * 1024, "peak {peak} vs budget {budget}");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn abandoned_build_leaves_nothing_behind() {
        let dir = scratch("abandon");
        {
            let mut w = SegmentWriter::new(SegmentId("seg".into()), dir.clone())
                .with_build_memory_bytes(1024);
            for (id, fields) in corpus(200) {
                w.add_document(id, fields);
            }
            assert!(w.spilled_runs() > 0);
            assert!(dir.join(BUILD_DIR).join("doc_store.bin").exists());
        }
        assert!(!dir.exists(), "partial build removed on drop");
    }

    #[test]
    fn empty_segment_still_writes_empty_doc_store() {
        let dir = scratch("empty");
        let w = SegmentWriter::new(SegmentId("seg".into()), dir.clone());
        let footer = w.finalize(Bm25Params::default()).unwrap();
        assert_eq!(footer.doc_count, 0);
        assert_eq!(
            fs::read(dir.join("doc_store.bin")).unwrap(),
            0u32.to_le_bytes()
        );
        assert!(!dir.join(BUILD_DIR).exists());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn parse_build_memory_bytes() {
        assert_eq!(
            parse_segment_build_memory_bytes(None),
            DEFAULT_SEGMENT_BUILD_MEMORY_BYTES
        );
        assert_eq!(parse_segment_build_memory_bytes(Some("1048576")), 1_048_576);
        assert_eq!(
            parse_segment_build_memory_bytes(Some("0")),
            DEFAULT_SEGMENT_BUILD_MEMORY_BYTES
        );
        assert_eq!(
            parse_segment_build_memory_bytes(Some("lots")),
            DEFAULT_SEGMENT_BUILD_MEMORY_BYTES
        );
    }
}

#[cfg(test)]
mod posting_span_tests {
    //! Raw posting shards and ranged term reads (#245, part 2).
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "kosha-postspan-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    /// 3,000 docs over a 400-word vocabulary: every shard a query term
    /// lands in is well over the 4 KiB compression threshold.
    fn build(dir: &Path, raw: bool) -> Footer {
        let mut w = SegmentWriter::new(SegmentId("s".into()), dir.to_path_buf())
            .with_raw_posting_blobs(raw);
        for i in 0..3000u32 {
            let words: Vec<String> = (0..12)
                .map(|j| format!("w{}", (i * 7 + j * 13) % 400))
                .collect();
            let text = format!("alpha beta {} gamma", words.join(" "));
            w.add_document(
                kosha_core::DocumentId(format!("d{i}")),
                vec![Field::text("t", text)],
            );
        }
        w.finalize(Bm25Params::default()).unwrap()
    }

    fn shard_files(dir: &Path) -> Vec<PathBuf> {
        let mut v: Vec<PathBuf> = fs::read_dir(dir)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.is_file()
                    && p.file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with("postings-")
            })
            .collect();
        v.sort();
        v
    }

    fn is_wrapped(bytes: &[u8]) -> bool {
        bytes.len() >= 4 && bytes[0..4] == COMPRESSED_INVERTED_MAGIC.to_le_bytes()
    }

    #[test]
    fn raw_writer_leaves_shards_unwrapped_and_flags_the_footer() {
        let raw_dir = scratch("raw");
        let zst_dir = scratch("zst");
        assert!(build(&raw_dir, true).posting_blobs_raw);
        assert!(!build(&zst_dir, false).posting_blobs_raw);
        assert!(shard_files(&raw_dir)
            .iter()
            .all(|p| !is_wrapped(&fs::read(p).unwrap())));
        assert!(shard_files(&zst_dir)
            .iter()
            .any(|p| is_wrapped(&fs::read(p).unwrap())));
        // The flag round-trips through footer.json, and a footer without it
        // (every pre-#245 segment) reads as `false`.
        let footer = SegmentReader::read_footer(&raw_dir).unwrap();
        assert!(footer.posting_blobs_raw);
        let mut json: serde_json::Value =
            serde_json::from_slice(&fs::read(zst_dir.join("footer.json")).unwrap()).unwrap();
        assert!(
            json.get("posting_blobs_raw").is_none(),
            "omitted when false"
        );
        json.as_object_mut().unwrap().remove("posting_blobs_raw");
        let old: Footer = serde_json::from_value(json).unwrap();
        assert!(!old.posting_blobs_raw);

        // Both read identically when whole (a raw shard is what any reader,
        // old or new, already accepts: the wrapper was always optional).
        let a = SegmentReader::open_with_options(raw_dir.clone(), false).unwrap();
        let b = SegmentReader::open_with_options(zst_dir.clone(), false).unwrap();
        for term in ["alpha", "w7", "w399", "gamma"] {
            let pa: Vec<_> = a.postings(term).unwrap().to_vec();
            let pb: Vec<_> = b.postings(term).unwrap().to_vec();
            assert_eq!(pa, pb, "{term}");
        }
        let raw_size: u64 = shard_files(&raw_dir)
            .iter()
            .map(|p| fs::metadata(p).unwrap().len())
            .sum();
        let zst_size: u64 = shard_files(&zst_dir)
            .iter()
            .map(|p| fs::metadata(p).unwrap().len())
            .sum();
        println!("posting shards: raw {raw_size} bytes, zstd {zst_size} bytes");
        let _ = fs::remove_dir_all(&raw_dir);
        let _ = fs::remove_dir_all(&zst_dir);
    }

    /// Copy just `terms`' spans of every shard into the span cache and
    /// remove the whole shards — the state a ranged cold query leaves.
    fn keep_only_spans(dir: &Path, terms: &[String]) -> u64 {
        let spans = posting_term_spans(dir, terms).unwrap();
        let mut total = 0;
        for s in &spans {
            let shard = fs::read(dir.join(&s.file)).unwrap();
            let d = span_cache::spans_dir(dir, &s.file);
            fs::create_dir_all(&d).unwrap();
            let (a, b) = (s.start as usize, (s.start + s.len) as usize);
            fs::write(
                d.join(span_cache::span_file_name(s.start, s.start + s.len)),
                &shard[a..b],
            )
            .unwrap();
            total += s.len;
        }
        for p in shard_files(dir) {
            fs::remove_file(p).unwrap();
        }
        total
    }

    #[test]
    fn term_spans_serve_postings_when_the_shard_is_absent() {
        let dir = scratch("spans");
        build(&dir, true);
        let whole = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        let terms: Vec<String> = ["alpha", "w7", "gamma"].map(String::from).to_vec();
        let expected: Vec<Vec<Posting>> = terms
            .iter()
            .map(|t| whole.postings(t).unwrap().to_vec())
            .collect();
        drop(whole);

        let spans =
            posting_term_spans(&dir, &[terms.clone(), vec!["absent".into()]].concat()).unwrap();
        assert_eq!(spans.len(), 3, "terms the TOC lacks are left out");
        let shard_bytes: u64 = shard_files(&dir)
            .iter()
            .map(|p| fs::metadata(p).unwrap().len())
            .sum();
        let span_bytes = keep_only_spans(&dir, &terms);
        assert!(
            span_bytes * 4 < shard_bytes,
            "{span_bytes} of {shard_bytes}"
        );

        let reader = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        for (t, want) in terms.iter().zip(&expected) {
            assert_eq!(&reader.postings(t).unwrap().to_vec(), want, "{t}");
        }
        let batch = reader.postings_for_terms(&terms);
        assert_eq!(batch.len(), 3);
        let scoring = reader.scoring_postings_for_terms(&terms);
        assert_eq!(scoring.len(), 3);
        assert!(!reader.take_blob_read_failure());

        // A TOC-present term with neither shard nor span is an error, not a
        // silent non-match (PR #83 class).
        assert!(reader.postings("w8").is_none());
        assert!(reader.take_blob_read_failure());
        let more = vec!["w8".to_string()];
        assert!(reader.scoring_postings_for_terms(&more).is_empty());
        assert!(reader.take_blob_read_failure());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn spans_are_ignored_for_segments_without_raw_shards() {
        let dir = scratch("noraw");
        build(&dir, true);
        let terms = vec!["alpha".to_string()];
        keep_only_spans(&dir, &terms);
        // Same bytes, but the footer no longer vouches that shards are raw.
        let mut footer = SegmentReader::read_footer(&dir).unwrap();
        footer.posting_blobs_raw = false;
        fs::write(
            dir.join("footer.json"),
            serde_json::to_vec(&footer).unwrap(),
        )
        .unwrap();
        let reader = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        assert!(reader.postings("alpha").is_none());
        assert!(reader.take_blob_read_failure());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn whole_shard_wins_over_spans() {
        let dir = scratch("wins");
        build(&dir, true);
        let terms = vec!["alpha".to_string()];
        let saved: Vec<(PathBuf, Vec<u8>)> = shard_files(&dir)
            .into_iter()
            .map(|p| {
                let b = fs::read(&p).unwrap();
                (p, b)
            })
            .collect();
        keep_only_spans(&dir, &terms);
        // Corrupt the span: if the reader used it, decoding would differ.
        let span = posting_term_spans(&dir, &terms).unwrap().remove(0);
        let d = span_cache::spans_dir(&dir, &span.file);
        let name = span_cache::span_file_name(span.start, span.start + span.len);
        fs::write(d.join(name), vec![0xffu8; span.len as usize]).unwrap();
        for (p, b) in &saved {
            fs::write(p, b).unwrap();
        }
        let reader = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        assert_eq!(reader.postings("alpha").unwrap().len(), 3000);
        assert!(!reader.take_blob_read_failure());
        let _ = fs::remove_dir_all(&dir);
    }
}

/// #244: the columnar filter format (`filters.toc` + `filters-NNN.col`).
#[cfg(test)]
mod filter_column_format_tests {
    use super::*;
    use kosha_core::{FilterColumnKind, FILTERS_TOC_FILE};
    use std::collections::BTreeSet;

    fn temp_dir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("kosha-test-fcol-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    /// Documents covering every filterable field type, a field holding two
    /// kinds, a multi-valued field, a field only some documents have, a
    /// long Text value over the cap and a Vector (never a filter column).
    fn docs() -> Vec<(DocumentId, Vec<Field>)> {
        let long = "prose ".repeat(100);
        let mut out = Vec::new();
        for i in 0..20u32 {
            let mut fields = vec![
                Field::text("body", format!("hello world {i}")),
                Field::text(
                    "content",
                    if i == 3 {
                        long.clone()
                    } else {
                        format!("short {i}")
                    },
                ),
                Field::keyword("matterId", format!("m{}", i % 3)),
                Field::boolean("inScope", i % 2 == 0),
                Field::date_val("createdAt", format!("2024-01-{:02}", i + 1)),
                Field::integer("pages", i as i64 * 10 - 50),
                Field::float_val("score", i as f64 / 4.0),
                Field::vector("emb", vec![i as f32, 1.0]),
            ];
            if i % 5 == 0 {
                fields.push(Field::keyword("sparse", "rare"));
                fields.push(Field::keyword("matterId", "extra"));
            }
            if i == 7 {
                fields.push(Field::integer("mixed", 7));
            } else {
                fields.push(Field::keyword("mixed", format!("k{i}")));
            }
            out.push((DocumentId(format!("d{i}")), fields));
        }
        out
    }

    fn write(dir: &Path, version: u32, docs: &[(DocumentId, Vec<Field>)]) -> Footer {
        let mut w = SegmentWriter::new(SegmentId("s".into()), dir.to_path_buf())
            .with_filters_write_version(version)
            .with_text_filter_ignore_above(Some(256));
        for (id, fields) in docs {
            w.add_document(id.clone(), fields.clone());
        }
        w.finalize(Bm25Params::default()).unwrap()
    }

    fn sorted(store: &FilterStore) -> String {
        let mut s: Vec<String> = store
            .string_fields
            .iter()
            .map(|(k, v)| format!("s {k} {v:?}"))
            .chain(
                store
                    .integer_fields
                    .iter()
                    .map(|(k, v)| format!("i {k} {v:?}")),
            )
            .chain(
                store
                    .float_fields
                    .iter()
                    .map(|(k, v)| format!("f {k} {v:?}")),
            )
            .collect();
        s.sort();
        s.join("\n")
    }

    fn blooms(footer: &Footer) -> String {
        let sorted: std::collections::BTreeMap<_, _> =
            footer.filter_blooms.as_ref().unwrap().iter().collect();
        serde_json::to_string(&sorted).unwrap()
    }

    fn fields(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn columnar_round_trip_matches_filters_bin_for_every_field_type() {
        let docs = docs();
        let v1 = temp_dir("v1");
        let v2 = temp_dir("v2");
        let f1 = write(&v1, 1, &docs);
        let f2 = write(&v2, 2, &docs);

        assert!(f1.filter_columns.is_none());
        assert!(v1.join("filters.bin").is_file());
        assert!(!v1.join(FILTERS_TOC_FILE).exists());
        let metas = f2.filter_columns.clone().expect("v2 footer lists columns");
        assert!(!v2.join("filters.bin").exists(), "v2 writes no filters.bin");
        assert!(v2.join(FILTERS_TOC_FILE).is_file());
        for m in &metas {
            assert_eq!(fs::metadata(v2.join(m.file_name())).unwrap().len(), m.bytes);
        }
        // Same blooms either way: pruning does not depend on the format.
        assert_eq!(blooms(&f1), blooms(&f2));

        let r1 = SegmentReader::open(v1.clone()).unwrap();
        let r2 = SegmentReader::open(v2.clone()).unwrap();
        assert!(r2.has_filter_columns() && !r1.has_filter_columns());
        let s1 = r1.try_filter_store().unwrap();
        let s2 = r2.try_filter_store().unwrap();
        assert_eq!(
            sorted(&s1),
            sorted(&s2),
            "adapter rebuilds filters.bin's store exactly"
        );

        // Every kind is present, the two-kind field is two columns, the
        // long Text value is capped out (#243) and vectors never appear.
        assert!(s2.string_fields.contains_key("inScope"));
        assert!(s2.string_fields.contains_key("createdAt"));
        assert_eq!(s2.integer_fields["pages"].len(), 20);
        assert_eq!(s2.float_fields["score"].len(), 20);
        assert_eq!(s2.integer_fields["mixed"], vec![(7, 7)]);
        assert_eq!(s2.string_fields["mixed"].len(), 19);
        assert_eq!(s2.string_fields["sparse"].len(), 4);
        assert_eq!(s2.string_fields["content"].len(), 19);
        assert!(!s2.string_fields["content"].iter().any(|(d, _)| *d == 3));
        assert!(!s2.string_fields.contains_key("emb"));
        assert_eq!(
            metas.iter().filter(|m| m.name == "mixed").count(),
            2,
            "a field holding two kinds is two columns"
        );

        // Per-column API, both formats, same answer.
        for r in [&r1, &r2] {
            let col = r
                .filter_column("matterId", FilterColumnKind::String)
                .unwrap()
                .unwrap();
            let filter_columns::FilterColumn::String(s) = &*col else {
                panic!()
            };
            assert_eq!(s.term_count(), 4);
            assert_eq!(
                s.term_bitmap("extra").unwrap().iter().collect::<Vec<_>>(),
                vec![0, 5, 10, 15]
            );
            let col = r
                .filter_column("pages", FilterColumnKind::Integer)
                .unwrap()
                .unwrap();
            assert_eq!(col.len(), 20);
            assert!(r
                .filter_column("pages", FilterColumnKind::Float)
                .unwrap()
                .is_none());
            assert!(r
                .filter_column("nope", FilterColumnKind::String)
                .unwrap()
                .is_none());
        }

        // Stats in the footer and TOC.
        let pages = metas.iter().find(|m| m.name == "pages").unwrap();
        assert_eq!(
            pages.stats.min,
            Some(kosha_core::FilterStatValue::Integer(-50))
        );
        assert_eq!(
            pages.stats.max,
            Some(kosha_core::FilterStatValue::Integer(140))
        );
        assert_eq!(
            (pages.stats.values, pages.stats.docs, pages.stats.distinct),
            (20, 20, 20)
        );
        let matter = metas.iter().find(|m| m.name == "matterId").unwrap();
        assert_eq!(
            (
                matter.stats.values,
                matter.stats.docs,
                matter.stats.distinct
            ),
            (24, 20, 4)
        );
        let toc = filter_columns::FiltersToc::decode(&fs::read(v2.join(FILTERS_TOC_FILE)).unwrap())
            .unwrap();
        assert_eq!(toc.columns, metas);

        let _ = fs::remove_dir_all(&v1);
        let _ = fs::remove_dir_all(&v2);
    }

    #[test]
    fn segment_with_no_filter_fields_and_empty_segment() {
        for (name, docs) in [
            (
                "nofields",
                vec![(
                    DocumentId("a".into()),
                    vec![Field::text("body", "x ".repeat(300))],
                )],
            ),
            ("nodocs", Vec::new()),
        ] {
            let dir = temp_dir(name);
            let footer = write(&dir, 2, &docs);
            assert_eq!(footer.filter_columns, Some(Vec::new()));
            assert!(
                dir.join(FILTERS_TOC_FILE).is_file(),
                "the TOC is always written"
            );
            let r = SegmentReader::open(dir.clone()).unwrap();
            let store = r.try_filter_store().unwrap();
            assert!(store.string_fields.is_empty() && store.integer_fields.is_empty());
            assert!(
                r.filters.state.lock().unwrap().toc.is_some(),
                "a present TOC is cached"
            );
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// Sorts gallop through a field's entries by doc_seq, so a `filters.bin`
    /// whose entries are out of that order (the writer never produces one)
    /// is parsed back into it, one document's values kept in their order.
    #[test]
    fn parsed_filters_are_in_doc_order() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&2u32.to_le_bytes());
        buf.extend_from_slice(&3u32.to_le_bytes());
        buf.extend_from_slice(b"tag");
        buf.push(0);
        buf.extend_from_slice(&4u32.to_le_bytes());
        for (doc, value) in [(2u32, "c"), (0, "a"), (2, "b"), (1, "x")] {
            buf.extend_from_slice(&doc.to_le_bytes());
            buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
            buf.extend_from_slice(value.as_bytes());
        }
        buf.extend_from_slice(&1u32.to_le_bytes());
        buf.extend_from_slice(b"n");
        buf.push(1);
        buf.extend_from_slice(&2u32.to_le_bytes());
        for (doc, value) in [(5u32, 50i64), (4, 40)] {
            buf.extend_from_slice(&doc.to_le_bytes());
            buf.extend_from_slice(&value.to_le_bytes());
        }
        let store = SegmentReader::parse_filters(&buf).unwrap();
        let tag: Vec<(u32, &str)> = store.string_fields["tag"]
            .iter()
            .map(|(d, v)| (*d, v.as_str()))
            .collect();
        assert_eq!(tag, vec![(0, "a"), (1, "x"), (2, "c"), (2, "b")]);
        assert_eq!(store.integer_fields["n"], vec![(4, 40), (5, 50)]);
    }

    /// #825: a `Bytes` field is stored with its type and value but gets no
    /// filter column in any format, and a `Uint` handed to the writer
    /// directly lands in the integer column, as the normalized `Integer`
    /// it becomes on the write path would.
    #[test]
    fn bytes_are_stored_only_and_uints_are_integer_columns() {
        let docs = vec![
            (
                DocumentId("a".into()),
                vec![
                    Field::keyword("tag", "x"),
                    Field {
                        name: "blob".into(),
                        field_type: FieldType::Bytes,
                        value: "AAEC/w==".into(),
                    },
                    Field {
                        name: "n".into(),
                        field_type: FieldType::Uint,
                        value: i64::MAX.to_string(),
                    },
                ],
            ),
            (DocumentId("b".into()), vec![Field::integer("n", 7)]),
        ];
        for version in [1, 2, 3] {
            let dir = temp_dir(&format!("bytes-uint-{version}"));
            let footer = write(&dir, version, &docs);
            if let Some(columns) = &footer.filter_columns {
                assert!(
                    columns.iter().all(|c| c.name != "blob"),
                    "v{version}: {columns:?}"
                );
            }
            let r = SegmentReader::open(dir.clone()).unwrap();
            let store = r.try_filter_store().unwrap();
            assert!(
                !store.string_fields.contains_key("blob")
                    && !store.integer_fields.contains_key("blob")
                    && !store.float_fields.contains_key("blob"),
                "v{version}"
            );
            assert_eq!(
                store.integer_fields["n"],
                vec![(0, i64::MAX), (1, 7)],
                "v{version}"
            );
            let record = r.doc_record_full(0).unwrap().unwrap();
            let blob = record.fields.iter().find(|f| f.name == "blob").unwrap();
            assert_eq!(blob.field_type, FieldType::Bytes, "v{version}");
            assert_eq!(blob.value, "AAEC/w==", "v{version}");
            let n = record.fields.iter().find(|f| f.name == "n").unwrap();
            assert_eq!(n.field_type, FieldType::Uint, "v{version}");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn filter_store_for_reads_only_the_named_columns() {
        let dir = temp_dir("subset");
        let footer = write(&dir, 2, &docs());
        let metas = footer.filter_columns.unwrap();
        let matter = metas.iter().find(|m| m.name == "matterId").unwrap();
        // A query node hydrated only the TOC and the matterId column.
        for m in &metas {
            if m.id != matter.id {
                fs::remove_file(dir.join(m.file_name())).unwrap();
            }
        }
        let r = SegmentReader::open(dir.clone()).unwrap();
        let store = r.filter_store_for(&fields(&["matterId"])).unwrap();
        assert_eq!(store.string_fields["matterId"].len(), 24);
        assert_eq!(store.string_fields.len(), 1);
        assert!(store.integer_fields.is_empty());

        // A later query touches `pages`, whose column lands afterwards: the
        // read while it is not local is an error (never "no values"), is
        // not cached, and reads once it is local.
        assert!(matches!(
            r.filter_store_for(&fields(&["matterId", "pages"])),
            Err(KoshaError::NotFound(_))
        ));
        assert!(matches!(
            r.filter_column("pages", FilterColumnKind::Integer),
            Err(KoshaError::NotFound(_))
        ));
        // A column the segment does not have is still "no values".
        assert!(r
            .filter_column("nope", FilterColumnKind::String)
            .unwrap()
            .is_none());
        let v2 = temp_dir("subset-src");
        write(&v2, 2, &docs());
        let pages = metas.iter().find(|m| m.name == "pages").unwrap();
        fs::copy(v2.join(pages.file_name()), dir.join(pages.file_name())).unwrap();
        let grown = r.filter_store_for(&fields(&["pages"])).unwrap();
        assert_eq!(grown.integer_fields["pages"].len(), 20);
        // The row store is built per call, never accumulated (OS5).
        assert!(grown.string_fields.is_empty());
        let both = r.filter_store_for(&fields(&["matterId", "pages"])).unwrap();
        assert_eq!(both.string_fields["matterId"].len(), 24);
        assert_eq!(both.integer_fields["pages"].len(), 20);
        assert!(r
            .filter_column("pages", FilterColumnKind::Integer)
            .unwrap()
            .is_some());

        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&v2);
    }

    #[test]
    fn missing_toc_is_retried_not_cached() {
        let dir = temp_dir("late-toc");
        write(&dir, 2, &docs());
        let stash = dir.join("toc.stash");
        fs::rename(dir.join(FILTERS_TOC_FILE), &stash).unwrap();
        let r = SegmentReader::open_with_options(dir.clone(), false).unwrap();
        assert!(matches!(r.try_filter_store(), Err(KoshaError::NotFound(_))));
        assert!(r
            .filter_column("matterId", FilterColumnKind::String)
            .is_err());
        assert!(r.filters.state.lock().unwrap().toc.is_none());
        fs::rename(&stash, dir.join(FILTERS_TOC_FILE)).unwrap();
        let store = r.try_filter_store().unwrap();
        assert!(store.string_fields.contains_key("matterId"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_or_truncated_column_fails_closed() {
        let dir = temp_dir("corrupt");
        let footer = write(&dir, 2, &docs());
        let metas = footer.filter_columns.unwrap();
        let matter = metas.iter().find(|m| m.name == "matterId").unwrap();
        let path = dir.join(matter.file_name());
        let good = fs::read(&path).unwrap();

        // Truncated.
        fs::write(&path, &good[..good.len() / 2]).unwrap();
        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(matches!(
            r.try_filter_store(),
            Err(KoshaError::CorruptSegment(_))
        ));
        assert!(r.filter_store_for(&fields(&["matterId"])).is_err());
        assert!(r
            .filter_column("matterId", FilterColumnKind::String)
            .is_err());
        // Columns the query does not touch still load.
        assert!(r.filter_store_for(&fields(&["pages"])).is_ok());

        // A flipped byte in the body.
        let mut bad = good.clone();
        let mid = bad.len() - 3;
        bad[mid] ^= 0xFF;
        fs::write(&path, &bad).unwrap();
        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(r.filter_store_for(&fields(&["matterId"])).is_err());

        // Corrupt TOC.
        fs::write(&path, &good).unwrap();
        let toc_path = dir.join(FILTERS_TOC_FILE);
        let mut toc = fs::read(&toc_path).unwrap();
        toc.truncate(toc.len() - 1);
        fs::write(&toc_path, &toc).unwrap();
        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(r.try_filter_store().is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn bloom_rewrite_reads_columnar_segments() {
        let dir = temp_dir("bloom-rewrite");
        let footer = write(&dir, 2, &docs());
        let mut stripped = footer.clone();
        stripped.filter_blooms = None;
        fs::write(
            dir.join("footer.json"),
            serde_json::to_string(&stripped).unwrap(),
        )
        .unwrap();
        let rebuilt = SegmentReader::rewrite_filter_blooms(&dir).unwrap();
        assert_eq!(blooms(&rebuilt), blooms(&footer));
        assert_eq!(rebuilt.filter_columns, footer.filter_columns);
        // A column that is not local fails the rebuild instead of dropping
        // that field's bloom.
        let any = &footer.filter_columns.as_ref().unwrap()[0];
        fs::remove_file(dir.join(any.file_name())).unwrap();
        assert!(SegmentReader::rewrite_filter_blooms(&dir).is_err());
        let _ = fs::remove_dir_all(&dir);

        // Same for a legacy segment's `filters.bin`: rebuilt from nothing,
        // its blooms would prune the segment from every filtered query.
        let dir = temp_dir("bloom-rewrite-v1");
        write(&dir, 1, &docs());
        fs::remove_file(dir.join(kosha_core::FILTERS_BIN_FILE)).unwrap();
        assert!(matches!(
            SegmentReader::rewrite_filter_blooms(&dir),
            Err(KoshaError::NotFound(_))
        ));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rewrite_filters_to_columnar_converts_v1_segment_in_place() {
        let dir = temp_dir("rewrite-filters-columnar");
        let v1_footer = write(&dir, 1, &docs());
        assert!(v1_footer.filter_columns.is_none());
        let expected = sorted(
            &SegmentReader::open(dir.clone())
                .unwrap()
                .try_filter_store()
                .unwrap(),
        );

        let written = SegmentReader::rewrite_filters_to_columnar(&dir)
            .unwrap()
            .expect("v1 segment converts to columnar");
        assert_eq!(written.last().map(String::as_str), Some("footer.json"));
        assert!(written.iter().any(|f| f == FILTERS_TOC_FILE));
        assert!(written
            .iter()
            .any(|f| f.starts_with("filters-") && f.ends_with(".col")));
        assert!(
            dir.join(kosha_core::FILTERS_BIN_FILE).is_file(),
            "legacy filters.bin stays intact for concurrent readers"
        );

        let v2_footer = SegmentReader::read_footer(&dir).unwrap();
        assert!(v2_footer.filter_columns.is_some());
        let reader = SegmentReader::open(dir.clone()).unwrap();
        assert!(reader.has_filter_columns());
        assert_eq!(sorted(&reader.try_filter_store().unwrap()), expected);

        // Idempotent when already columnar.
        assert!(SegmentReader::rewrite_filters_to_columnar(&dir)
            .unwrap()
            .is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn prune_placeholder_vectors_drops_placeholders_into_next_slot_and_removes_empty() {
        let dim = 8usize;
        let mut e1 = vec![0.0f32; dim];
        e1[0] = 1.0;
        let e1_json = serde_json::to_string(&e1).unwrap();
        let real_vec = |i: usize| -> Vec<f32> {
            let mut v = vec![0.0f32; dim];
            v[1 + (i % (dim - 1))] = 0.8;
            v[1 + ((i + 1) % (dim - 1))] = 0.6;
            v
        };

        // 1. Mixed segment: 300 e1 placeholder vectors + 30 real vectors.
        let dir = temp_dir("prune-placeholders-mixed");
        let mut writer = SegmentWriter::new(SegmentId("seg-mixed".into()), dir.clone());
        for i in 0..330usize {
            let vec_val = if i < 30 {
                serde_json::to_string(&real_vec(i)).unwrap()
            } else {
                e1_json.clone()
            };
            writer.add_document(
                DocumentId(format!("d{i}")),
                vec![Field {
                    name: "vector".into(),
                    field_type: FieldType::Vector,
                    value: vec_val,
                }],
            );
        }
        let before = writer.finalize(Bm25Params::default()).unwrap();
        assert_eq!(before.vector_fields.as_ref().unwrap()[0].count, 330);
        assert_eq!(before.vector_fields.as_ref().unwrap()[0].slot, 0);

        let plan = SegmentReader::plan_prune_placeholder_vectors(&dir, "vector", false)
            .unwrap()
            .expect("mixed segment has pure placeholder postings to prune");
        assert!(plan.pure_placeholder_postings > 0);
        assert!(plan.candidate_ranges.len() < plan.total_postings);

        let idx_bytes = fs::read(dir.join(&plan.idx_file)).unwrap();
        let res = SegmentReader::apply_prune_placeholder_vectors(&dir, &plan, |s, e| {
            Ok(idx_bytes[s as usize..e as usize].to_vec())
        })
        .unwrap();
        assert_eq!(res.old_vectors, 330);
        assert_eq!(res.kept_vectors, 30);
        assert_eq!(res.new_slot, Some(1));
        assert_eq!(
            res.written_files,
            vec!["vector.1.idx", "vector.1.offsets", "footer.json"]
        );
        // Old slot 0 files untouched for concurrent readers.
        assert!(dir.join("vector.idx").is_file());
        assert!(dir.join("vector.offsets").is_file());
        assert!(dir.join("vector.1.idx").is_file());
        assert!(dir.join("vector.1.offsets").is_file());

        let after = SegmentReader::read_footer(&dir).unwrap();
        let meta = &after.vector_fields.as_ref().unwrap()[0];
        assert_eq!(meta.slot, 1);
        assert_eq!(meta.count, 30);

        // Reader opens new slot 1 and finds real vectors cleanly; no placeholders remain.
        let reader = SegmentReader::open(dir.clone()).unwrap();
        assert_eq!(reader.vector_field_count("vector"), Some(30));
        let hits = reader.knn_search(&real_vec(0), 5, 100).unwrap().unwrap();
        assert!(!hits.is_empty());
        assert!(
            hits.iter().all(|&(doc_seq, _)| doc_seq < 30),
            "only real vectors must remain in pruned kNN index"
        );
        // Idempotent on second run.
        assert!(
            SegmentReader::plan_prune_placeholder_vectors(&dir, "vector", false)
                .unwrap()
                .is_none()
        );
        let _ = fs::remove_dir_all(&dir);

        // 2. All-placeholder segment: removes the empty column from footer.vector_fields.
        let dir_all = temp_dir("prune-placeholders-all");
        let mut writer = SegmentWriter::new(SegmentId("seg-all".into()), dir_all.clone());
        for i in 0..200usize {
            writer.add_document(
                DocumentId(format!("p{i}")),
                vec![Field {
                    name: "vector".into(),
                    field_type: FieldType::Vector,
                    value: e1_json.clone(),
                }],
            );
        }
        writer.finalize(Bm25Params::default()).unwrap();
        let plan = SegmentReader::plan_prune_placeholder_vectors(&dir_all, "vector", false)
            .unwrap()
            .expect("all-placeholder segment must plan prune");
        assert!(
            plan.candidate_ranges.is_empty(),
            "zero bytes of vector.idx need to be read when all postings are pure e1"
        );
        let res = SegmentReader::apply_prune_placeholder_vectors(&dir_all, &plan, |_, _| {
            panic!("must not fetch any ranges for all-placeholder segment")
        })
        .unwrap();
        assert_eq!(res.kept_vectors, 0);
        assert_eq!(res.new_slot, None);
        assert_eq!(res.written_files, vec!["footer.json"]);
        let after = SegmentReader::read_footer(&dir_all).unwrap();
        assert_eq!(after.vector_fields, Some(Vec::new()));
        let _ = fs::remove_dir_all(&dir_all);
    }

    /// Compaction re-adds every stored document to a fresh writer, so
    /// its output format is whatever the writer gate says, whatever the
    /// inputs were: v1 inputs become columnar under `=2`, and columnar
    /// inputs go back to `filters.bin` on a rollback to `=1`.
    #[test]
    fn rewriting_a_segment_follows_the_writer_gate_both_ways() {
        let src_v1 = temp_dir("merge-src-v1");
        let src_v2 = temp_dir("merge-src-v2");
        write(&src_v1, 1, &docs());
        write(&src_v2, 2, &docs());
        let expected = sorted(
            &SegmentReader::open(src_v1.clone())
                .unwrap()
                .try_filter_store()
                .unwrap(),
        );
        for (src, target) in [(&src_v1, 2u32), (&src_v2, 1u32)] {
            let out = temp_dir(&format!("merge-out-{target}"));
            let reader = SegmentReader::open(src.clone()).unwrap();
            let mut w = SegmentWriter::new(SegmentId("m".into()), out.clone())
                .with_filters_write_version(target)
                .with_text_filter_ignore_above(Some(256));
            for raw in reader.iter_doc_records_raw() {
                let raw = raw.unwrap();
                w.add_document_with_vectors(raw.record.doc_id, raw.record.fields, raw.vectors);
            }
            let footer = w.finalize(Bm25Params::default()).unwrap();
            assert_eq!(footer.filter_columns.is_some(), target == 2);
            assert_eq!(out.join("filters.bin").exists(), target == 1);
            let merged = SegmentReader::open(out.clone()).unwrap();
            assert_eq!(sorted(&merged.try_filter_store().unwrap()), expected);
            let _ = fs::remove_dir_all(&out);
        }
        let _ = fs::remove_dir_all(&src_v1);
        let _ = fs::remove_dir_all(&src_v2);
    }

    #[test]
    fn footer_without_filter_columns_parses_as_legacy() {
        // A footer.json from before #244 has no `filter_columns` key.
        let dir = temp_dir("legacy-footer");
        let footer = write(&dir, 1, &docs());
        let json = serde_json::to_string(&footer).unwrap();
        assert!(!json.contains("filter_columns"));
        let back: Footer = serde_json::from_str(&json).unwrap();
        assert!(back.filter_columns.is_none());
        assert_eq!(back.filter_files_for(None), vec!["filters.bin".to_string()]);
        let _ = fs::remove_dir_all(&dir);
    }
}

/// Global bound-driven rescoring (#381): the segment half — candidates
/// with error bounds, and exact scores from `doc_vectors.bin` (local or
/// ranged) with unavailability reported rather than hidden.
#[cfg(test)]
mod global_rescore_tests {
    use super::*;
    use std::collections::HashSet;

    const DIM: usize = 32;
    const DOCS: u64 = 600;

    fn scratch(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "kosha-global-rescore-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn vector(seed: u64) -> Vec<f32> {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        (0..DIM)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 40) as f32 / (1u64 << 23) as f32 - 1.0
            })
            .collect()
    }

    fn cosine(a: &[f32], b: &[f32]) -> f64 {
        let dot: f64 = a.iter().zip(b).map(|(x, y)| *x as f64 * *y as f64).sum();
        let na: f64 = a.iter().map(|x| (*x as f64).powi(2)).sum::<f64>().sqrt();
        let nb: f64 = b.iter().map(|x| (*x as f64).powi(2)).sum::<f64>().sqrt();
        dot / (na * nb)
    }

    /// A segment of `DOCS` vectors in `quantization`, plus the vectors by
    /// doc_seq (documents are added in doc_seq order).
    fn segment(name: &str, quantization: VectorQuantization) -> (PathBuf, Vec<Vec<f32>>) {
        let dir = scratch(name);
        let mut w = SegmentWriter::new(SegmentId("s".into()), dir.clone())
            .with_vector_store_mode(VectorStoreMode::Sidecar)
            .with_vector_quantization(VectorQuantizationConfig::all(quantization));
        let mut vectors = Vec::new();
        for i in 0..DOCS {
            let v = vector(i + 1);
            vectors.push(v.clone());
            w.add_document(DocumentId(format!("d{i}")), vec![Field::vector("emb", v)]);
        }
        let footer = w.finalize(Bm25Params::default()).unwrap();
        assert!(footer.doc_vectors);
        (dir, vectors)
    }

    fn brute_force(vectors: &[Vec<f32>], query: &[f32], k: usize) -> Vec<(u32, f64)> {
        let scored: Vec<(u32, f64)> = vectors
            .iter()
            .enumerate()
            .map(|(i, v)| (i as u32, cosine(query, v)))
            .collect();
        top_k_by_score(scored, k)
    }

    /// Every posting: only the quantization, never the probe budget, can
    /// cost a neighbour here.
    const ALL: KnnProbeBudget = KnnProbeBudget::Nprobe(1_000_000);

    #[test]
    fn i8_bounds_hold_and_bound_driven_rescoring_is_exact() {
        let (dir, vectors) = segment("i8", VectorQuantization::I8);
        let reader = SegmentReader::open(dir.clone()).unwrap();
        let k = 10;
        for q in 0..20u64 {
            let query = vector(900_000 + q);
            let found = reader
                .knn_candidates_fetching("emb", &query, k, ALL, None, None)
                .unwrap()
                .unwrap();
            assert!(!found.exact);
            assert!(found.postings > 0);
            // The strict i8 bound is a guarantee, not a confidence.
            for c in &found.candidates {
                let exact = cosine(&query, &vectors[c.doc_seq as usize]);
                assert!(
                    (c.estimate - exact).abs() <= c.error,
                    "doc {} estimate {} exact {exact} error {}",
                    c.doc_seq,
                    c.estimate,
                    c.error
                );
            }
            // So the true top k always survives the segment's prune.
            let want = brute_force(&vectors, &query, k);
            let ids: HashSet<u32> = found.candidates.iter().map(|c| c.doc_seq).collect();
            for (doc_seq, _) in &want {
                assert!(ids.contains(doc_seq), "true neighbour {doc_seq} pruned");
            }
            // The prune keeps strictly fewer than every vector.
            assert!(found.candidates.len() < DOCS as usize);
            // Rescored exactly, the shortlist's top k is the brute force's.
            let seqs: Vec<u32> = found.candidates.iter().map(|c| c.doc_seq).collect();
            let rescored = reader.knn_exact_scores_fetching("emb", &query, &seqs, None);
            assert_eq!(rescored.unavailable, 0, "{:?}", rescored.reason);
            assert!(!rescored.ranged);
            let got = top_k_by_score(rescored.scores, k);
            let got_ids: Vec<u32> = got.iter().map(|h| h.0).collect();
            let want_ids: Vec<u32> = want.iter().map(|h| h.0).collect();
            assert_eq!(got_ids, want_ids);
            for ((_, g), (_, w)) in got.iter().zip(&want) {
                assert!((g - w).abs() < 1e-5);
            }
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn f32_candidates_are_the_exact_top_k() {
        let (dir, vectors) = segment("f32", VectorQuantization::F32);
        let reader = SegmentReader::open(dir.clone()).unwrap();
        let query = vector(4242);
        let found = reader
            .knn_candidates_fetching("emb", &query, 10, ALL, None, None)
            .unwrap()
            .unwrap();
        assert!(found.exact);
        assert_eq!(found.candidates.len(), 10);
        assert!(found.candidates.iter().all(|c| c.error == 0.0));
        let want: Vec<u32> = brute_force(&vectors, &query, 10)
            .into_iter()
            .map(|h| h.0)
            .collect();
        let got: Vec<u32> = found.candidates.iter().map(|c| c.doc_seq).collect();
        assert_eq!(got, want);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rabitq_bound_driven_rescoring_recalls_the_brute_force_top_k() {
        // RaBitQ's bound holds with a confidence (epsilon0 = 1.9 standard
        // deviations), not always: recall is high, not guaranteed.
        let (dir, vectors) = segment("rabitq", VectorQuantization::RaBitQ);
        let reader = SegmentReader::open(dir.clone()).unwrap();
        let k = 10;
        let (mut recall, mut held, mut total) = (0.0f64, 0usize, 0usize);
        let queries = 20u64;
        for q in 0..queries {
            let query = vector(700_000 + q);
            let found = reader
                .knn_candidates_fetching("emb", &query, k, ALL, None, None)
                .unwrap()
                .unwrap();
            assert!(!found.exact);
            for c in &found.candidates {
                total += 1;
                let exact = cosine(&query, &vectors[c.doc_seq as usize]);
                held += usize::from((c.estimate - exact).abs() <= c.error);
            }
            let seqs: Vec<u32> = found.candidates.iter().map(|c| c.doc_seq).collect();
            let rescored = reader.knn_exact_scores_fetching("emb", &query, &seqs, None);
            assert_eq!(rescored.unavailable, 0);
            let got: HashSet<u32> = top_k_by_score(rescored.scores, k)
                .into_iter()
                .map(|h| h.0)
                .collect();
            let want = brute_force(&vectors, &query, k);
            recall += want.iter().filter(|h| got.contains(&h.0)).count() as f64 / k as f64;
        }
        let recall = recall / queries as f64;
        assert!(recall >= 0.95, "recall@10 {recall}");
        assert!(
            held as f64 >= 0.9 * total as f64,
            "bounds held {held}/{total}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn ranged_shortlist_matches_local_rabitq_bound_expansion() {
        let (dir, _) = segment("rabitq-shortlist", VectorQuantization::RaBitQ);
        let reader = SegmentReader::open(dir.clone())
            .unwrap()
            .with_vector_rescore_factor(1);
        let k = 10;
        let mut used_expanded_candidates = false;
        for seed in 700_000..700_020 {
            let query = vector(seed);
            let expected = reader
                .knn_search_filtered_fetching("emb", &query, k, 1_000_000, None, None)
                .unwrap()
                .unwrap();
            let (actual, _) = reader
                .knn_rescore_shortlist_fetching(
                    "emb",
                    &query,
                    k,
                    ALL,
                    None,
                    None,
                    ShortlistHydrationLimit::UNLIMITED,
                )
                .unwrap()
                .unwrap();
            assert_eq!(actual.len(), expected.len());
            for (&(seq, score), &(expected_seq, expected_score)) in actual.iter().zip(&expected) {
                assert_eq!(seq, expected_seq);
                assert!((score - expected_score).abs() < 1e-6);
            }
            let estimated = reader
                .knn_candidates_fetching("emb", &query, k, ALL, None, None)
                .unwrap()
                .unwrap();
            let narrow: HashSet<_> = estimated
                .candidates
                .iter()
                .take(k)
                .map(|c| c.doc_seq)
                .collect();
            used_expanded_candidates |= actual.iter().any(|(seq, _)| !narrow.contains(seq));
        }
        assert!(used_expanded_candidates);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn ranged_shortlist_fetches_the_full_rescore_window() {
        let dir = scratch("bound-filter");
        let mut writer = SegmentWriter::new(SegmentId("s".into()), dir.clone())
            .with_vector_store_mode(VectorStoreMode::Sidecar)
            .with_vector_quantization(VectorQuantizationConfig::all(VectorQuantization::I8));
        let query = vector(1);
        for i in 0..8 {
            let v = if i == 0 {
                query.clone()
            } else {
                query.iter().map(|&x| -x).collect()
            };
            writer.add_document(DocumentId(format!("d{i}")), vec![Field::vector("emb", v)]);
        }
        writer.finalize(Bm25Params::default()).unwrap();
        let path = dir.join(DOC_VECTORS_FILE);
        let dv = DocVectors::open(path.clone()).unwrap();
        let wanted = dv.field_vector_ranges("emb", &[0, 1, 2, 3, 4, 5, 6, 7]);
        let bytes = fs::read(&path).unwrap();
        fs::remove_file(path).unwrap();
        let spans = span_cache::spans_dir(&dir, DOC_VECTORS_FILE);
        fs::create_dir_all(&spans).unwrap();
        let put = |start: u64, end: u64| {
            fs::write(
                spans.join(span_cache::span_file_name(start, end)),
                &bytes[start as usize..end as usize],
            )
            .unwrap();
        };
        put(0, doc_vectors_header_len(&bytes).unwrap().unwrap());
        let fetch = |_: &Path, file: &str, ranges: &[(u64, u64)]| {
            assert_eq!(file, DOC_VECTORS_FILE);
            assert_eq!(ranges, wanted);
            for &(start, end) in ranges {
                put(start, end);
            }
            span_cache::SpanHolds::new()
        };
        let reader = SegmentReader::open(dir.clone())
            .unwrap()
            .with_vector_rescore_factor(8);
        let (hits, _) = reader
            .knn_rescore_shortlist_fetching(
                "emb",
                &query,
                1,
                ALL,
                None,
                Some(&fetch),
                ShortlistHydrationLimit::UNLIMITED,
            )
            .unwrap()
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].0, 0);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn misleading_bounds_do_not_exclude_the_exact_winner_inside_the_window() {
        let (dir, vectors) = segment("misleading-bound", VectorQuantization::RaBitQ);
        let reader = SegmentReader::open(dir.clone())
            .unwrap()
            .with_vector_rescore_factor(2);
        let query = &vectors[1];
        let candidates = [
            KnnCandidate {
                doc_seq: 0,
                estimate: 0.8,
                error: 0.1,
            },
            KnnCandidate {
                doc_seq: 1,
                estimate: 0.5,
                error: 0.1,
            },
        ];
        assert!(candidates[1].upper() < kth_lower_bound(&candidates, 1).unwrap());
        for rabitq in [true, false] {
            let probed = ProbedCandidates {
                scored: candidates.iter().map(|c| (c.doc_seq, c.estimate)).collect(),
                errors: vec![0.1, 0.1],
                postings: 1,
            };
            let (hits, _) = reader
                .rescore_probed_shortlist(
                    "emb",
                    query,
                    1,
                    rabitq,
                    probed,
                    None,
                    ShortlistHydrationLimit::UNLIMITED,
                )
                .unwrap();
            assert_eq!(hits[0].0, 1);
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rabitq_expansion_over_the_cold_byte_limit_uses_the_baseline_on_both_cache_states() {
        let (dir, _) = segment("rabitq-ceiling", VectorQuantization::RaBitQ);
        let reader = SegmentReader::open(dir.clone())
            .unwrap()
            .with_vector_rescore_factor(1);
        let query = vector(700_000);
        let k = 10;
        let index = reader.vector_field("emb").unwrap().unwrap();
        let vi = index.lazy.as_ref().unwrap();
        let probed = reader
            .probe_candidates(vi, &query, k, ALL, None, None)
            .unwrap();
        let expanded_len = exact_shortlist_len(&probed.scored, &probed.errors, k, k, true);
        let mut expanded: Vec<_> = top_k_by_score(probed.scored, expanded_len)
            .into_iter()
            .map(|(seq, _)| seq)
            .collect();
        let mut baseline = expanded[..k].to_vec();
        baseline.sort_unstable();
        expanded.sort_unstable();
        let path = dir.join(DOC_VECTORS_FILE);
        let dv = DocVectors::open(path.clone()).unwrap();
        let cost = |ranges: &[(u64, u64)]| ranges.iter().map(|(s, e)| e - s).sum::<u64>();
        let ceiling = cost(&dv.field_vector_ranges("emb", &baseline));
        assert!(cost(&dv.field_vector_ranges("emb", &expanded)) > ceiling);
        let limit = ShortlistHydrationLimit {
            max_bytes: ceiling,
            coalesce_gap: 0,
        };
        let warm = reader
            .knn_rescore_shortlist_fetching("emb", &query, k, ALL, None, None, limit)
            .unwrap()
            .unwrap()
            .0;
        let bytes = fs::read(&path).unwrap();
        let header = doc_vectors_header_len(&bytes).unwrap().unwrap();
        let spans = span_cache::spans_dir(&dir, DOC_VECTORS_FILE);
        fs::create_dir_all(&spans).unwrap();
        let put = |start: u64, end: u64| {
            fs::write(
                spans.join(span_cache::span_file_name(start, end)),
                &bytes[start as usize..end as usize],
            )
            .unwrap();
        };
        put(0, header);
        fs::remove_file(path).unwrap();
        let cold_reader = SegmentReader::open(dir.clone())
            .unwrap()
            .with_vector_rescore_factor(1);
        let remaining = std::sync::Mutex::new(ceiling);
        let fetch = |_: &Path, file: &str, ranges: &[(u64, u64)]| {
            assert_eq!(file, DOC_VECTORS_FILE);
            let mut remaining = remaining.lock().unwrap();
            if let Some(left) = remaining.checked_sub(cost(ranges)) {
                *remaining = left;
                for &(start, end) in ranges {
                    put(start, end);
                }
            }
            span_cache::SpanHolds::new()
        };
        let cold = cold_reader
            .knn_rescore_shortlist_fetching("emb", &query, k, ALL, None, Some(&fetch), limit)
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(cold, warm);
        assert_eq!(remaining.into_inner().unwrap(), 0);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn exact_scores_report_a_missing_sidecar_and_read_ranged_spans() {
        let (dir, vectors) = segment("ranged", VectorQuantization::I8);
        let query = vector(31337);
        let seqs: Vec<u32> = vec![3, 17, 250, 599];
        let dv = fs::read(dir.join(DOC_VECTORS_FILE)).unwrap();
        fs::remove_file(dir.join(DOC_VECTORS_FILE)).unwrap();

        // No sidecar at all (not even its header): every candidate is
        // reported unavailable, with a reason — never silently final.
        let reader = SegmentReader::open(dir.clone()).unwrap();
        let missing = reader.knn_exact_scores_fetching("emb", &query, &seqs, None);
        assert_eq!(missing.unavailable, seqs.len());
        assert!(missing.scores.is_empty());
        assert!(missing
            .reason
            .as_deref()
            .unwrap()
            .contains(DOC_VECTORS_FILE));

        // Header cached, vectors not: ranged reads through `fetch`.
        let put = |s: u64, e: u64| {
            let d = span_cache::spans_dir(&dir, DOC_VECTORS_FILE);
            fs::create_dir_all(&d).unwrap();
            fs::write(
                d.join(span_cache::span_file_name(s, e)),
                &dv[s as usize..e as usize],
            )
            .unwrap();
        };
        let header_len = doc_vectors_header_len(&dv).unwrap().unwrap();
        put(0, header_len);
        let reader = SegmentReader::open(dir.clone()).unwrap();

        // Without a fetcher the vectors are not local: unavailable.
        let no_fetch = reader.knn_exact_scores_fetching("emb", &query, &seqs, None);
        assert!(no_fetch.ranged);
        assert_eq!(no_fetch.unavailable, seqs.len());

        let calls = Mutex::new(Vec::<(String, usize)>::new());
        let fetch = |seg: &Path, file: &str, ranges: &[(u64, u64)]| {
            assert_eq!(seg, dir.as_path());
            calls.lock().unwrap().push((file.to_string(), ranges.len()));
            for &(s, e) in ranges {
                put(s, e);
            }
            span_cache::SpanHolds::new()
        };
        let fetched = reader.knn_exact_scores_fetching("emb", &query, &seqs, Some(&fetch));
        assert!(fetched.ranged);
        assert_eq!(fetched.unavailable, 0, "{:?}", fetched.reason);
        // Only the field's bytes, as the merged runs of nearby documents
        // (the same ranges exact filtered kNN fetches), in one call.
        let runs = reader
            .local_doc_vectors()
            .unwrap()
            .field_vector_ranges("emb", &seqs)
            .len();
        assert!(runs >= 1 && runs <= seqs.len());
        assert_eq!(fetched.ranged_spans, runs);
        assert_eq!(
            *calls.lock().unwrap(),
            vec![(DOC_VECTORS_FILE.to_string(), runs)],
            "one fetch call for every missing run"
        );
        for (doc_seq, score) in &fetched.scores {
            let want = cosine(&query, &vectors[*doc_seq as usize]);
            assert!((score - want).abs() < 1e-5);
        }
        // Spans now cached: no second fetch.
        let again = reader.knn_exact_scores_fetching("emb", &query, &seqs, Some(&fetch));
        assert_eq!(again.unavailable, 0);
        assert_eq!(again.ranged_spans, 0);
        assert_eq!(calls.lock().unwrap().len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn kth_lower_bound_needs_k_candidates() {
        let c = |doc_seq, estimate, error| KnnCandidate {
            doc_seq,
            estimate,
            error,
        };
        let cands = [c(0, 0.9, 0.1), c(1, 0.8, 0.0), c(2, 0.5, 0.2)];
        assert_eq!(kth_lower_bound(&cands, 0), None);
        assert_eq!(kth_lower_bound(&cands, 4), None);
        assert!((kth_lower_bound(&cands, 1).unwrap() - 0.8).abs() < 1e-12);
        let second = kth_lower_bound(&cands, 2).unwrap();
        assert!((second - 0.8).abs() < 1e-12);
        assert!((kth_lower_bound(&cands, 3).unwrap() - 0.3).abs() < 1e-12);
    }

    /// Microbenchmark for the ranged rescore read (#381): a segment whose
    /// `doc_vectors.bin` is not local and whose span cache holds one span
    /// per document (`docs` spans), read for `selected` candidates. Compares
    /// the per-candidate `vectors_for` loop (one span-directory listing per
    /// candidate, the PR's first version) with `knn_exact_scores_fetching`
    /// (one listing per call). Timing only, so ignored by default:
    /// `cargo test -p kosha-segment --release -- --ignored --nocapture
    /// ranged_rescore_read_microbench`.
    #[test]
    #[ignore]
    fn ranged_rescore_read_microbench() {
        const BENCH_DIM: usize = 1024;
        let docs: u64 = std::env::var("MICROBENCH_DOCS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(4000);
        let selected: usize = 400;
        let dir = scratch("microbench");
        let mut w = SegmentWriter::new(SegmentId("s".into()), dir.clone())
            .with_vector_store_mode(VectorStoreMode::Sidecar)
            .with_vector_quantization(VectorQuantizationConfig::all(VectorQuantization::I8));
        let gen = |seed: u64| -> Vec<f32> {
            let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            (0..BENCH_DIM)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    (state >> 40) as f32 / (1u64 << 23) as f32 - 1.0
                })
                .collect()
        };
        for i in 0..docs {
            w.add_document(
                DocumentId(format!("d{i}")),
                vec![Field::vector("emb", gen(i + 1))],
            );
        }
        w.finalize(Bm25Params::default()).unwrap();
        let dv = fs::read(dir.join(DOC_VECTORS_FILE)).unwrap();
        fs::remove_file(dir.join(DOC_VECTORS_FILE)).unwrap();
        let spans_dir = span_cache::spans_dir(&dir, DOC_VECTORS_FILE);
        fs::create_dir_all(&spans_dir).unwrap();
        let header_len = doc_vectors_header_len(&dv).unwrap().unwrap();
        let put = |s: u64, e: u64| {
            fs::write(
                spans_dir.join(span_cache::span_file_name(s, e)),
                &dv[s as usize..e as usize],
            )
            .unwrap();
        };
        put(0, header_len);
        let reader = SegmentReader::open(dir.clone()).unwrap();
        let header = reader.doc_vectors().unwrap();
        for doc_seq in 0..docs as u32 {
            let (s, e) = header.doc_span(doc_seq).unwrap();
            put(s, e);
        }
        let query = gen(424_242);
        let seqs: Vec<u32> = (0..selected as u64)
            .map(|i| ((i * 7919) % docs) as u32)
            .collect();
        let rounds = 5;
        let t = std::time::Instant::now();
        for _ in 0..rounds {
            let mut n = 0;
            for &doc_seq in &seqs {
                n += header.vectors_for(doc_seq).unwrap().len();
            }
            assert_eq!(n, seqs.len());
        }
        let per_candidate = t.elapsed().as_secs_f64() * 1e3 / rounds as f64;
        let t = std::time::Instant::now();
        for _ in 0..rounds {
            let r = reader.knn_exact_scores_fetching("emb", &query, &seqs, None);
            assert_eq!(r.unavailable, 0, "{:?}", r.reason);
        }
        let batched = t.elapsed().as_secs_f64() * 1e3 / rounds as f64;
        println!(
            "ranged rescore read: {docs} cached spans, {selected} candidates, dim {BENCH_DIM}: \
             per-candidate listing {per_candidate:.2} ms/call, one listing {batched:.2} ms/call"
        );
        let _ = fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod doc_store_zstd_tests {
    //! Research #388: per-record zstd doc store with a per-segment
    //! dictionary, behind `KOSHA_DOC_STORE_COMPRESSION` (default off).
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-docstore-zstd-{name}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    /// Passage-like text: a shared vocabulary with per-document variation.
    fn passage(i: usize) -> String {
        const WORDS: &[&str] = &[
            "the",
            "of",
            "and",
            "a",
            "to",
            "in",
            "is",
            "for",
            "that",
            "with",
            "search",
            "index",
            "segment",
            "document",
            "query",
            "storage",
            "cache",
            "latency",
            "vector",
            "term",
            "posting",
            "block",
            "compression",
            "dictionary",
            "record",
            "page",
            "range",
            "read",
        ];
        let mut s = 0x9E37_79B9_7F4A_7C15u64.wrapping_mul(i as u64 + 1) | 1;
        let mut out = format!("passage {i}:");
        for _ in 0..(40 + i % 30) {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            out.push(' ');
            out.push_str(WORDS[(s % WORDS.len() as u64) as usize]);
        }
        out
    }

    fn fields(i: usize, with_vector: bool) -> Vec<Field> {
        let mut f = vec![
            Field::text("text", passage(i)),
            Field::keyword("tag", if i.is_multiple_of(3) { "fizz" } else { "plain" }),
            Field::integer("n", i as i64),
        ];
        if with_vector {
            f.push(Field::vector(
                "emb",
                (0..8).map(|d| (i * 8 + d) as f32 * 0.125).collect(),
            ));
        }
        f
    }

    fn write(
        dir: &Path,
        docs: usize,
        zstd: Option<DocStoreZstdConfig>,
        mode: VectorStoreMode,
    ) -> Footer {
        let mut w = SegmentWriter::new(SegmentId("z".into()), dir.to_path_buf())
            .with_vector_store_mode(mode)
            .with_doc_store_zstd(zstd);
        for i in 0..docs {
            w.add_document(DocumentId(format!("d{i}")), fields(i, true));
        }
        w.finalize(Bm25Params::default()).unwrap()
    }

    fn assert_same(a: &DocRecord, b: &DocRecord) {
        assert_eq!(a.doc_id, b.doc_id);
        assert_eq!(a.doc_seq, b.doc_seq);
        assert_eq!(a.field_length, b.field_length);
        assert_eq!(a.fields.len(), b.fields.len());
        for (x, y) in a.fields.iter().zip(&b.fields) {
            assert_eq!(
                (&x.name, x.field_type, &x.value),
                (&y.name, y.field_type, &y.value)
            );
        }
    }

    #[test]
    fn default_writer_is_raw_and_footer_has_no_new_key() {
        let dir = scratch("default");
        let footer = write(&dir, 30, None, VectorStoreMode::Sidecar);
        assert!(footer.doc_store_compression.is_none());
        let json = fs::read_to_string(dir.join("footer.json")).unwrap();
        assert!(!json.contains("doc_store_compression"));
        let r = SegmentReader::open(dir.clone()).unwrap();
        assert!(!r.doc_store_compressed());
        assert_eq!(r.doc_store_dict_bytes(), 0);
        // No trailer after the entries: the offsets file is exactly what
        // the pre-#388 writer produced.
        let (_, trailer) = try_read_doc_index_parts(&dir, 30).unwrap();
        assert!(trailer.is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    /// Round trip: every record (sidecar vectors filled back in) equals the
    /// raw-layout segment's, through `doc_record_full`, `iter_doc_records`
    /// and `iter_doc_records_raw`; and the compressed store is smaller.
    #[test]
    fn compressed_round_trips_every_record_and_is_smaller() {
        let raw_dir = scratch("rt-raw");
        let z_dir = scratch("rt-zstd");
        let docs = 400;
        write(&raw_dir, docs, None, VectorStoreMode::Sidecar);
        let footer = write(
            &z_dir,
            docs,
            Some(DocStoreZstdConfig::default()),
            VectorStoreMode::Sidecar,
        );
        let meta = footer.doc_store_compression.clone().expect("compressed");
        assert_eq!(meta.codec, kosha_core::DocStoreCompression::ZSTD_DICT);
        assert!(meta.dict_bytes > 0, "a dictionary was trained");
        let back: Footer =
            serde_json::from_str(&fs::read_to_string(z_dir.join("footer.json")).unwrap()).unwrap();
        assert_eq!(back.doc_store_compression, Some(meta.clone()));

        let raw = SegmentReader::open(raw_dir.clone()).unwrap();
        let z = SegmentReader::open(z_dir.clone()).unwrap();
        assert!(z.doc_store_compressed());
        assert_eq!(z.doc_store_dict_bytes(), meta.dict_bytes as usize);
        assert!(z.has_local_doc_store());
        for seq in 0..docs as u32 {
            assert_same(
                &raw.doc_record_full(seq).unwrap().unwrap(),
                &z.doc_record_full(seq).unwrap().unwrap(),
            );
            let m = z.doc_meta(seq).unwrap();
            assert_eq!(m.doc_id, format!("d{seq}"));
        }
        assert!(z.doc_record_full(docs as u32).unwrap().is_none());
        let a: Vec<_> = raw.iter_doc_records().map(Result::unwrap).collect();
        let b: Vec<_> = z.iter_doc_records().map(Result::unwrap).collect();
        assert_eq!(a.len(), b.len());
        for (x, y) in a.iter().zip(&b) {
            assert_same(x, y);
        }
        for (x, y) in raw.iter_doc_records_raw().zip(z.iter_doc_records_raw()) {
            let (x, y) = (x.unwrap(), y.unwrap());
            assert_same(&x.record, &y.record);
            assert_eq!(x.vectors, y.vectors);
        }
        let size = |d: &Path| fs::metadata(d.join(DOC_STORE_FILE)).unwrap().len();
        // The file is the records, then the dictionary copy and 8 bytes.
        let z_records = z.doc_store_len().unwrap();
        assert_eq!(size(&z_dir), z_records + meta.dict_bytes as u64 + 8);
        assert!(
            z_records * 2 < size(&raw_dir),
            "compressed records {z_records} vs raw {}",
            size(&raw_dir)
        );
        let _ = fs::remove_dir_all(&raw_dir);
        let _ = fs::remove_dir_all(&z_dir);
    }

    /// The ranged-read contract of #245 holds on stored (compressed)
    /// bytes: the `doc_span` slice, and only it, materializes the record,
    /// fetched remotely (`doc_record_from_bytes`) or from the sparse span
    /// cache with `doc_store.bin` absent.
    #[test]
    fn ranged_reads_fetch_only_the_compressed_span() {
        let dir = scratch("ranged");
        let docs = 200;
        write(
            &dir,
            docs,
            Some(DocStoreZstdConfig::default()),
            VectorStoreMode::Sidecar,
        );
        let r = SegmentReader::open(dir.clone()).unwrap();
        let store = fs::read(dir.join(DOC_STORE_FILE)).unwrap();
        // The records end where the dictionary's tail copy starts.
        let (dict_tail, records_end) = doc_store_zstd::read_dict_tail(&store).unwrap();
        assert_eq!(dict_tail.len(), r.doc_store_dict_bytes());
        assert_eq!(r.doc_store_len(), Some(records_end as u64));
        let expected: Vec<DocRecord> = (0..docs as u32)
            .map(|s| r.doc_record_full(s).unwrap().unwrap())
            .collect();
        let mut spans = Vec::new();
        let mut prev_end = 4u64;
        for seq in 0..docs as u32 {
            let (off, len) = r.doc_span(seq).unwrap();
            assert_eq!(off, prev_end, "records are back to back");
            prev_end = off + len as u64;
            let bytes = store[off as usize..prev_end as usize].to_vec();
            assert_same(
                &r.doc_record_from_bytes(seq, &bytes).unwrap().unwrap(),
                &expected[seq as usize],
            );
            spans.push((off, bytes));
        }
        // Wrong-length buffer: an error, never garbage.
        let (_, len0) = r.doc_span(0).unwrap();
        assert!(r
            .doc_record_from_bytes(0, &store[4..4 + len0 as usize + 1])
            .is_err());

        // Scoring-set-only hydration: doc_store.bin gone, only some spans
        // persisted in the span cache.
        fs::remove_file(dir.join(DOC_STORE_FILE)).unwrap();
        assert!(!r.has_local_doc_store());
        let page = [3u32, 77, 150];
        let sdir = span_cache::spans_dir(&dir, DOC_STORE_FILE);
        fs::create_dir_all(&sdir).unwrap();
        for &seq in &page {
            let (off, bytes) = &spans[seq as usize];
            fs::write(
                sdir.join(span_cache::span_file_name(*off, off + bytes.len() as u64)),
                bytes,
            )
            .unwrap();
        }
        for seq in 0..docs as u32 {
            let local = r.doc_is_local(seq);
            assert_eq!(local, page.contains(&seq), "doc {seq}");
            if local {
                assert_same(
                    &r.doc_record_full(seq).unwrap().unwrap(),
                    &expected[seq as usize],
                );
            } else {
                assert!(r.doc_record_full(seq).is_err());
            }
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// Vectors never go inline into a compressed doc store, even when
    /// `KOSHA_VECTOR_STORE=inline` asks for it.
    #[test]
    fn compression_forces_the_vector_sidecar() {
        let dir = scratch("inline");
        let footer = write(
            &dir,
            40,
            Some(DocStoreZstdConfig::default()),
            VectorStoreMode::Inline,
        );
        assert!(footer.doc_vectors, "vectors moved to doc_vectors.bin");
        assert!(dir.join(DOC_VECTORS_FILE).exists());
        let r = SegmentReader::open(dir.clone()).unwrap();
        for raw in r.iter_doc_records_raw() {
            let raw = raw.unwrap();
            let emb = raw.record.fields.iter().find(|f| f.name == "emb").unwrap();
            assert!(
                emb.value.is_empty(),
                "only the sidecar placeholder is stored"
            );
            assert_eq!(raw.vectors.len(), 1);
        }
        let rec = r.doc_record_full(5).unwrap().unwrap();
        let emb = rec.fields.iter().find(|f| f.name == "emb").unwrap();
        let got: Vec<f32> = serde_json::from_str(&emb.value).unwrap();
        assert_eq!(
            got,
            (0..8).map(|d| (40 + d) as f32 * 0.125).collect::<Vec<_>>()
        );
        // Without compression, inline mode still means inline.
        let raw_dir = scratch("inline-raw");
        assert!(!write(&raw_dir, 40, None, VectorStoreMode::Inline).doc_vectors);
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&raw_dir);
    }

    /// Tiny segments train no dictionary; a disabled dictionary is plain
    /// zstd. Both still round-trip, and records zstd cannot shrink stay
    /// raw inside the compressed store.
    #[test]
    fn small_segments_and_no_dictionary_round_trip() {
        for (name, docs, config) in [
            ("tiny", 3usize, DocStoreZstdConfig::default()),
            ("nodict", 50, DocStoreZstdConfig::with_dict_bytes(3, 0)),
        ] {
            let dir = scratch(name);
            let footer = write(&dir, docs, Some(config), VectorStoreMode::Sidecar);
            assert_eq!(
                footer.doc_store_compression.as_ref().unwrap().dict_bytes,
                0,
                "{name}"
            );
            let r = SegmentReader::open(dir.clone()).unwrap();
            for seq in 0..docs as u32 {
                let rec = r.doc_record_full(seq).unwrap().unwrap();
                assert_eq!(rec.doc_id.0, format!("d{seq}"));
                assert_eq!(rec.fields[0].value, passage(seq as usize));
            }
            let _ = fs::remove_dir_all(&dir);
        }
        // An empty segment stays the 4-byte raw layout.
        let dir = scratch("empty");
        let w = SegmentWriter::new(SegmentId("e".into()), dir.clone())
            .with_doc_store_zstd(Some(DocStoreZstdConfig::default()));
        let footer = w.finalize(Bm25Params::default()).unwrap();
        assert!(footer.doc_store_compression.is_none());
        assert_eq!(SegmentReader::open(dir.clone()).unwrap().doc_count(), 0);
        let _ = fs::remove_dir_all(&dir);
    }

    /// The format is the footer's call: a compressed segment never falls
    /// back to the eager full parse (it would read frames as garbage), an
    /// unknown codec is refused, and a reader that ignores the footer (a
    /// pre-#388 binary) fails to parse a record instead of returning one.
    #[test]
    fn compressed_segments_fail_loudly_instead_of_misreading() {
        let dir = scratch("loud");
        write(
            &dir,
            60,
            Some(DocStoreZstdConfig::default()),
            VectorStoreMode::Sidecar,
        );
        let r = SegmentReader::open(dir.clone()).unwrap();
        let (off, len) = r.doc_span(7).unwrap();
        let store = fs::read(dir.join(DOC_STORE_FILE)).unwrap();
        let stored = &store[off as usize..(off + len as u64) as usize];
        let mut cursor = stored;
        assert!(
            parse_one_doc_record(&mut cursor, 7).is_err(),
            "an old reader's parse of a frame errors"
        );

        // Unknown codec.
        let footer_path = dir.join("footer.json");
        let good = fs::read_to_string(&footer_path).unwrap();
        let mut footer: Footer = serde_json::from_str(&good).unwrap();
        footer.doc_store_compression.as_mut().unwrap().codec = "zstd-v9".into();
        fs::write(&footer_path, serde_json::to_string(&footer).unwrap()).unwrap();
        assert!(matches!(
            SegmentReader::open(dir.clone()),
            Err(KoshaError::CorruptSegment(_))
        ));
        fs::write(&footer_path, &good).unwrap();

        // Broken sidecar and no local doc_store.bin: an error, never the
        // eager parse.
        let offsets_path = dir.join("doc_store.offsets");
        let offsets = fs::read(&offsets_path).unwrap();
        let store_path = dir.join(DOC_STORE_FILE);
        fs::write(&offsets_path, &offsets[..offsets.len() - 10]).unwrap();
        fs::remove_file(&store_path).unwrap();
        assert!(!doc_store_opens_lazily(&dir, None));
        assert!(matches!(
            SegmentReader::open(dir.clone()),
            Err(KoshaError::CorruptSegment(_))
        ));
        // doc_store.bin with a damaged dictionary tail cannot rebuild it.
        let mut bad_tail = store.clone();
        let n = bad_tail.len();
        bad_tail[n - 1] ^= 0xFF;
        fs::write(&store_path, &bad_tail).unwrap();
        assert!(SegmentReader::open(dir.clone()).is_err());
        assert!(SegmentReader::backfill_offset_tables(&dir).is_err());
        fs::write(&store_path, &store).unwrap();
        fs::write(&offsets_path, &offsets).unwrap();
        assert!(SegmentReader::open(dir.clone()).is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    /// `doc_store.offsets` is not a single point of failure: with it
    /// missing, cut (dictionary trailer gone) or stale against the footer,
    /// the reader rebuilds the index from `doc_store.bin` and its
    /// dictionary tail copy, and `backfill_offset_tables` writes back a
    /// sidecar byte-identical to the writer's.
    #[test]
    fn broken_offsets_are_rebuilt_from_doc_store_bin() {
        for (name, dict) in [
            ("rebuild", DocStoreZstdConfig::default()),
            ("rebuild-nodict", DocStoreZstdConfig::with_dict_bytes(3, 0)),
        ] {
            let dir = scratch(name);
            let docs = 150;
            write(&dir, docs, Some(dict), VectorStoreMode::Sidecar);
            let expected: Vec<DocRecord> = {
                let r = SegmentReader::open(dir.clone()).unwrap();
                (0..docs as u32)
                    .map(|s| r.doc_record_full(s).unwrap().unwrap())
                    .collect()
            };
            let offsets_path = dir.join("doc_store.offsets");
            let offsets = fs::read(&offsets_path).unwrap();
            let check = |r: &SegmentReader| {
                assert!(r.doc_store_compressed());
                for seq in 0..docs as u32 {
                    assert_same(
                        &r.doc_record_full(seq).unwrap().unwrap(),
                        &expected[seq as usize],
                    );
                }
            };
            let mut stale = offsets.clone();
            stale[0..4].copy_from_slice(&(docs as u32 + 1).to_le_bytes());
            for broken in [
                None,
                Some(offsets[..offsets.len() - 10].to_vec()),
                Some(stale),
            ] {
                match &broken {
                    None => fs::remove_file(&offsets_path).unwrap(),
                    Some(bytes) => fs::write(&offsets_path, bytes).unwrap(),
                }
                assert!(!doc_store_opens_lazily(&dir, None), "{name}");
                check(&SegmentReader::open(dir.clone()).unwrap());
                SegmentReader::backfill_offset_tables(&dir).unwrap();
                assert_eq!(fs::read(&offsets_path).unwrap(), offsets, "{name}");
                assert!(doc_store_opens_lazily(&dir, None), "{name}");
                check(&SegmentReader::open(dir.clone()).unwrap());
            }
            let _ = fs::remove_dir_all(&dir);
        }
    }
}

/// The `knn-085` failure (exp-codes-rerank §4) through the engine's own
/// rescoring rule: a block of identical vectors shares one RaBitQ code,
/// so its estimate error is perfectly correlated across the block.
#[cfg(test)]
mod rabitq_duplicate_cluster_tests {
    use super::*;
    use kosha_vector_spfresh::{RaBitQEstimator, RaBitQQuery, RaBitQRotation};

    const DIM: usize = 1536;
    const K: usize = 10;

    fn vector(seed: u64) -> Vec<f32> {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03;
        (0..DIM)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 40) as f32 / (1u64 << 23) as f32 - 1.0
            })
            .collect()
    }

    fn unit(mut v: Vec<f32>) -> Vec<f32> {
        kosha_vector_spfresh::normalize_in_place(&mut v);
        v
    }

    /// A unit vector at cosine `c` from the unit `q`, its other component
    /// along `seed`'s direction.
    fn at(q: &[f32], c: f32, seed: u64) -> Vec<f32> {
        let mut r = vector(seed);
        let along: f32 = r.iter().zip(q).map(|(a, b)| a * b).sum();
        r.iter_mut().zip(q).for_each(|(x, qi)| *x -= along * qi);
        let r = unit(r);
        unit(
            q.iter()
                .zip(&r)
                .map(|(qi, ri)| c * qi + (1.0 - c * c).sqrt() * ri)
                .collect(),
        )
    }

    /// One posting: 9 near documents, `high` copies of the true 10th
    /// neighbour (cos 0.83198) and `low` copies of a vector 4e-5 below it.
    /// Returns ids `0..9` near, then the high block, then the low block,
    /// with their vectors, and the query.
    fn posting(h_seed: u64, l_seed: u64, high: usize, low: usize) -> (Vec<f32>, Vec<Vec<f32>>) {
        let q = unit(vector(42));
        let mut docs: Vec<Vec<f32>> = (0..9)
            .map(|i| at(&q, 0.95 - 0.01 * i as f32, 100 + i))
            .collect();
        let (h, l) = (at(&q, 0.83198, h_seed), at(&q, 0.83194, l_seed));
        docs.extend(std::iter::repeat_n(h, high));
        docs.extend(std::iter::repeat_n(l, low));
        (q, docs)
    }

    /// The per-segment probe of one RaBitQ posting under `estimator`:
    /// estimates as `VectorPosting::for_each_similarity` emits them, the
    /// shortlist of `rescore_probed_shortlist` (floor `k * 4`, bound
    /// shortlist at the code's epsilon0, cap x8), exact rescore, top `k`.
    /// `dedup`: the engine's [`rescore_shortlist`]; `false` is the rule
    /// before it, where every copy of a block takes a slot.
    fn probe(q: &[f32], docs: &[Vec<f32>], estimator: RaBitQEstimator, dedup: bool) -> Vec<u32> {
        let rotation = RaBitQRotation::new(DIM);
        let mut centroid = vec![0f32; DIM];
        docs.iter()
            .for_each(|d| centroid.iter_mut().zip(d).for_each(|(c, x)| *c += x));
        let centroid = unit(centroid);
        let query = RaBitQQuery::with_estimator(&rotation, q, estimator);
        let centroid_dot = kosha_vector_spfresh::dot(q, &centroid);
        let mut bits = Vec::new();
        let (mut scored, mut errors) = (Vec::new(), Vec::new());
        for (id, d) in docs.iter().enumerate() {
            let code = kosha_vector_spfresh::encode_rabitq(&rotation, d, &centroid, &mut bits);
            let (sim, err) = query.estimate(&code, &bits, centroid_dot);
            scored.push((id as u32, sim.clamp(-1.0, 1.0) as f64));
            errors.push(err);
        }
        let shortlist = if dedup {
            rescore_shortlist(scored, &errors, K, K * 4, true)
        } else {
            let limit = exact_shortlist_len(&scored, &errors, K, K * 4, true);
            top_k_by_score(scored, limit)
        };
        let exact: Vec<(u32, f64)> = shortlist
            .into_iter()
            .map(|(id, _)| {
                (
                    id,
                    kosha_vector_spfresh::cosine_similarity(q, &docs[id as usize]) as f64,
                )
            })
            .collect();
        top_k_by_score(exact, K)
            .into_iter()
            .map(|(id, _)| id)
            .collect()
    }

    /// Reproduces the counts in the next test's doc (`--ignored`).
    #[test]
    #[ignore]
    fn duplicate_block_miss_rate_by_estimator() {
        let (mut l_only, mut p_only, mut both, mut n, mut dedup_misses) = (0, 0, 0, 0, 0);
        for h in 1000..1100u64 {
            for l in 5000..5060u64 {
                let (q, docs) = posting(h, l, 20, 48);
                let lm = !tenth_is_high(&probe(&q, &docs, RaBitQEstimator::Lut, false), 20);
                let pm = !tenth_is_high(&probe(&q, &docs, RaBitQEstimator::Popcount4, false), 20);
                for e in [RaBitQEstimator::Lut, RaBitQEstimator::Popcount4] {
                    if !tenth_is_high(&probe(&q, &docs, e, true), 20) {
                        dedup_misses += 1;
                    }
                }
                n += 1;
                match (lm, pm) {
                    (true, true) => {
                        both += 1;
                        if both < 4 {
                            println!("BOTH {h} {l}");
                        }
                    }
                    (true, false) => l_only += 1,
                    (false, true) => p_only += 1,
                    _ => {}
                }
            }
        }
        println!(
            "n={n} both={both} lut_only={l_only} pop_only={p_only} \
             duplicate_aware_misses={dedup_misses}"
        );
    }

    /// Whether the 10th hit is a copy of the true 10th neighbour.
    fn tenth_is_high(ids: &[u32], high: usize) -> bool {
        ids.len() == K && (9..9 + high).contains(&(ids[9] as usize))
    }

    /// A duplicate block is one slot in the rescore shortlist.
    ///
    /// The miss needs the low block's estimate to sit more than both
    /// bounds above the high block's, with more copies than the shortlist
    /// has slots. The error comes from the 1-bit data code, which both
    /// estimators share (Popcount4 only adds the query's 4-bit rounding in
    /// quadrature, ~2% wider here), so they miss on nearly the same inputs.
    /// Measured over 6,000 direction pairs of this fixture (`h` 1000..1100
    /// x `l` 5000..5060, 20 high / 48 low copies,
    /// `duplicate_block_miss_rate_by_estimator`) with every copy taking a
    /// slot: LUT misses 24, Popcount4 23 (15 both). With the duplicate-aware
    /// shortlist: 0 under either. The pair below is one both missed.
    #[test]
    fn duplicate_block_takes_one_rescore_slot_under_either_estimator() {
        let estimators = [RaBitQEstimator::Lut, RaBitQEstimator::Popcount4];
        // Within the floor (9 + 20 + 20 <= k * 4 = 40): found either way.
        let (q, docs) = posting(1021, 5041, 20, 20);
        for e in estimators {
            for dedup in [false, true] {
                assert!(tenth_is_high(&probe(&q, &docs, e, dedup), 20), "{e:?}");
            }
        }
        // 48 copies of the over-estimated vector, past the floor, with the
        // high block outside both bounds: missed by both estimators when
        // every copy takes a slot ...
        let (q, docs) = posting(1021, 5041, 20, 48);
        for e in estimators {
            let ids = probe(&q, &docs, e, false);
            assert!(!tenth_is_high(&ids, 20), "{e:?}: {ids:?}");
            assert!(
                (9 + 20..9 + 20 + 48).contains(&(ids[9] as usize)),
                "{e:?}: {ids:?}"
            );
        }
        // ... and found by both when the block takes one slot.
        for e in estimators {
            let ids = probe(&q, &docs, e, true);
            assert!(tenth_is_high(&ids, 20), "{e:?}: {ids:?}");
        }
        // Without duplicates the shortlist is the old one; with them, a
        // block is one slot of at most k copies, and the slots it frees go
        // to the next distinct estimates.
        let distinct: Vec<(u32, f64)> = (0..500).map(|i| (i, 0.9 - i as f64 * 1e-3)).collect();
        let tight = vec![1e-4f32; 500];
        let ids = |v: Vec<(u32, f64)>| v.into_iter().map(|(id, _)| id).collect::<Vec<_>>();
        assert_eq!(
            ids(rescore_shortlist(distinct.clone(), &tight, K, 40, true)),
            ids(top_k_by_score(distinct.clone(), 40))
        );
        let mut dups = vec![(1000u32, 0.95f64); 100];
        dups.iter_mut()
            .enumerate()
            .for_each(|(i, d)| d.0 += i as u32);
        dups.extend(distinct);
        let errors = vec![1e-4f32; 600];
        // The rule counts the 100 copies (all within bound of the k-th):
        // 100 slots, the block one of them.
        let slots = exact_shortlist_len(&dups, &errors, K, 40, true);
        assert_eq!(slots, 100);
        let short = ids(rescore_shortlist(dups, &errors, K, 40, true));
        assert_eq!(
            short.len(),
            K + slots - 1,
            "k copies of the block + 99 distinct"
        );
        assert_eq!(short[..K], (1000..1000 + K as u32).collect::<Vec<_>>()[..]);
        assert_eq!(short[K..], (0..slots as u32 - 1).collect::<Vec<_>>()[..]);
    }

    /// A block far past the shortlist's x8 cap (1,000 copies over 320
    /// slots), so the pool widens past its first pass.
    #[test]
    fn a_thousand_copy_block_is_one_slot_and_the_pool_widens() {
        let mut dups: Vec<(u32, f64)> = (0..1000).map(|i| (10_000 + i, 0.95)).collect();
        dups.extend((0..500).map(|i| (i, 0.9 - i as f64 * 1e-3)));
        let errors = vec![1e-4f32; dups.len()];
        let slots = exact_shortlist_len(&dups, &errors, K, 40, true);
        assert_eq!(slots, 320, "the cap binds");
        // First pass: 2 x 320 = 640 candidates, all copies of the block.
        let short: Vec<u32> = rescore_shortlist(dups, &errors, K, 40, true)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(short.len(), K + 319);
        assert!(short[..K].iter().all(|&id| id >= 10_000));
        assert_eq!(short[K..], (0..319).collect::<Vec<_>>()[..]);
    }

    /// Engine level, on a written RaBitQ segment: 1,000 copies of a vector
    /// 4e-5 below the true 10th neighbour (20 copies), searched with every
    /// posting probed. The seed is the first whose on-disk codes put more
    /// than the x8 cap (320) of candidates above every copy of the true
    /// block by estimate, so a shortlist where each copy takes a slot
    /// cannot reach it; the probe must still return it.
    #[test]
    fn written_segment_finds_the_true_tenth_under_a_block_past_the_cap() {
        let (high, low) = (20usize, 1000usize);
        let unit_q = unit(vector(42));
        for l_seed in 5000..5040u64 {
            let (q, docs) = posting(1021, l_seed, high, low);
            let dir = std::env::temp_dir()
                .join(format!("kosha-rabitq-dup-{}-{l_seed}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            let mut w = SegmentWriter::new(SegmentId("dup".into()), dir.clone())
                .with_vector_store_mode(VectorStoreMode::Sidecar)
                .with_vector_quantization(
                    VectorQuantizationConfig::default()
                        .with_field("emb", VectorQuantization::RaBitQ),
                );
            for (i, d) in docs.iter().enumerate() {
                w.add_document(
                    DocumentId(format!("d{i:05}")),
                    vec![Field::vector("emb", d.clone())],
                );
            }
            w.finalize(Bm25Params::default()).unwrap();
            // Estimates exactly as the probe makes them, from the files.
            let idx = fs::read(dir.join("vector.idx")).unwrap();
            let (dim, _, version) = parse_vector_idx_header(&idx).unwrap();
            let postings =
                parse_vector_offsets(&fs::read(dir.join("vector.offsets")).unwrap(), dim, version)
                    .unwrap();
            let query = rabitq_query_for(&unit_q, true);
            let mut estimates = Vec::new();
            for p in &postings {
                let bytes = &idx[p.offset as usize..p.offset as usize + p.length as usize];
                let VectorPosting::RaBitQ {
                    code_bytes,
                    ids,
                    codes,
                    bits,
                    ..
                } = decode_posting_entries(bytes, dim, version)
                else {
                    panic!("RaBitQ column");
                };
                let centroid_dot = kosha_vector_spfresh::dot(&unit_q, &p.centroid);
                for (i, (&id, code)) in ids.iter().zip(&codes).enumerate() {
                    let entry = &bits[i * code_bytes..(i + 1) * code_bytes];
                    estimates.push((id as usize, query.estimate(code, entry, centroid_dot).0));
                }
            }
            let is_high = |id: usize| (9..9 + high).contains(&id);
            let best_high = estimates
                .iter()
                .filter(|(id, _)| is_high(*id))
                .map(|(_, e)| *e)
                .fold(f32::MIN, f32::max);
            let above = estimates.iter().filter(|(_, e)| *e > best_high).count();
            if above <= 320 {
                fs::remove_dir_all(&dir).ok();
                continue;
            }
            let reader = SegmentReader::open(dir.clone()).unwrap();
            let (probe, scan) = with_knn_scan_stats(|| {
                reader.knn_search_within_filtered("emb", &q, K, f32::MAX, usize::MAX, None)
            });
            let (hits, _) = probe.expect("lazy index").unwrap();
            // Exact reads bounded by cause, whatever the duplication: one
            // per slot (<= the x8 cap, 320) plus the other copies of the
            // top-`k` groups (<= k * (k - 1)).
            assert!(
                scan.rescored > 0 && scan.rescored <= 320 + K * (K - 1),
                "{}",
                scan.rescored
            );
            let ids: Vec<usize> = hits.iter().map(|(id, _)| *id as usize).collect();
            assert_eq!(ids[..9], (0..9).collect::<Vec<_>>()[..], "{ids:?}");
            assert!(
                is_high(ids[9]),
                "{above} candidates above the true block: {ids:?}"
            );
            fs::remove_dir_all(&dir).ok();
            return;
        }
        panic!("no seed put the block above the true one past the cap");
    }

    /// A block of identical vectors straddling the `k`-th hit (exact ties)
    /// returns the same ids on every search: the lowest ids of the block.
    /// The exact scores pass through a hash map, whose iteration order
    /// differs per map (`RandomState`); without an id tie-break the copies
    /// kept at the cut followed it (#676 review).
    #[test]
    fn exact_ties_at_the_cut_return_the_same_ids_every_time() {
        let q = unit(vector(42));
        // 6 nearer documents, then 12 copies of the next neighbour: 4 of
        // them make the top 10.
        let mut docs: Vec<Vec<f32>> = (0..6)
            .map(|i| at(&q, 0.95 - 0.01 * i as f32, 100 + i))
            .collect();
        docs.extend(std::iter::repeat_n(at(&q, 0.83, 500), 12));
        for i in 0..200u64 {
            docs.push(unit(vector(10_000 + i)));
        }
        let dir = std::env::temp_dir().join(format!("kosha-rabitq-ties-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut w = SegmentWriter::new(SegmentId("ties".into()), dir.clone())
            .with_vector_store_mode(VectorStoreMode::Sidecar)
            .with_vector_quantization(
                VectorQuantizationConfig::default().with_field("emb", VectorQuantization::RaBitQ),
            );
        for (i, d) in docs.iter().enumerate() {
            w.add_document(
                DocumentId(format!("d{i:05}")),
                vec![Field::vector("emb", d.clone())],
            );
        }
        w.finalize(Bm25Params::default()).unwrap();
        let reader = SegmentReader::open(dir.clone()).unwrap();
        let search = || -> Vec<u32> {
            reader
                .knn_search_within_filtered("emb", &q, K, f32::MAX, usize::MAX, None)
                .expect("lazy index")
                .unwrap()
                .0
                .into_iter()
                .map(|(id, _)| id)
                .collect()
        };
        let first = search();
        assert_eq!(
            first,
            vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
            "lowest ids of the block"
        );
        for _ in 0..32 {
            assert_eq!(search(), first);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn inline_store_with_quantization_is_a_config_conflict() {
        let sidecar = VectorStoreMode::Sidecar;
        let inline = VectorStoreMode::Inline;
        let rabitq =
            VectorQuantizationConfig::default().with_field("emb", VectorQuantization::RaBitQ);
        let i8_default = VectorQuantizationConfig::all(VectorQuantization::I8);
        let f32 = VectorQuantizationConfig::default();
        assert!(vector_store_quantization_conflict_of(sidecar, &rabitq).is_none());
        assert!(vector_store_quantization_conflict_of(inline, &f32).is_none());
        let why = vector_store_quantization_conflict_of(inline, &rabitq).unwrap();
        assert!(
            why.contains("emb:rabitq") && why.contains("KOSHA_VECTOR_STORE=inline"),
            "{why}"
        );
        assert!(vector_store_quantization_conflict_of(inline, &i8_default)
            .unwrap()
            .contains("default i8"));
        // f16 entries are never rescored: inline vectors are no conflict,
        // and an f16 field does not appear next to a rescored one.
        let f16 = VectorQuantizationConfig::all(VectorQuantization::F16);
        assert!(vector_store_quantization_conflict_of(inline, &f16).is_none());
        let mixed = f16.with_field("emb", VectorQuantization::RaBitQ);
        let why = vector_store_quantization_conflict_of(inline, &mixed).unwrap();
        assert!(why.contains("emb:rabitq") && !why.contains("f16"), "{why}");
    }
}
