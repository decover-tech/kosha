//! Core migration engine and pluggable source connectors for Kosha (#961, #962).

pub mod checkpoint;
pub mod connector;
pub mod dlq;
pub mod engine;
pub mod query_analyzer;
pub mod schema;
pub mod sources;
pub mod verify;
pub mod writer;

pub use checkpoint::{CheckpointState, CheckpointStore, PartitionCheckpoint, PartitionStatus};
pub use connector::{
    FieldMappingInfo, InspectReport, MigrateError, Partition, PartitionReadSummary, RecordError,
    SourceConnector,
};
pub use dlq::{DlqRecord, DlqWriter};
pub use engine::{MigrationConfig, MigrationEngine, MigrationReport};
pub use query_analyzer::{
    analyze_query_log_file, analyze_query_log_reader, canonical_query_shape, evaluate_search_body,
    format_human_report as format_query_analysis_report, CompatMatrixNotes, CompatibilityFinding,
    QueryAnalysisReport, QueryCompatibility, QueryShapeSummary,
};
pub use schema::{
    arrow_type_to_kosha, field_schema_for, field_type_to_proto_str, infer_from_arrow_schema,
    infer_json_value_type, json_value_to_fields, looks_like_iso8601, parse_schema_field_type,
    FieldMappingConfig, DEFAULT_MIN_VECTOR_DIM,
};
pub use sources::{
    build_file_connector, list_lancedb_tables, list_turbopuffer_namespaces, parse_watermark_value,
    sign_aws_sigv4, translate_turbopuffer_schema, ArrowIpcConnector, CsvConnector,
    DeleteReconcileReport, ElasticsearchConnector, EsAuth, EsConnectorConfig, EsFlavor,
    EsObjectMode, EsReadMode, FileSourceKind, JsonlConnector, LanceDbConfig, LanceDbConnector,
    MeilisearchConfig, MeilisearchConnector, ParquetConnector, PineconeConfig, PineconeConnector,
    QdrantConfig, QdrantConnector, StructMode, TranslatedSchema, TurbopufferConfig,
    TurbopufferConnector, TurbopufferHttpClient, TurbopufferMetadata, TurbopufferScanMode,
    TypesenseConfig, TypesenseConnector, WeaviateConfig, WeaviateConnector,
    DEFAULT_TURBOPUFFER_URL,
};
pub use verify::{
    cosine_similarity, hit_score_correlation, knn_recall_at_k, l2_distance, load_queries_jsonl,
    ndcg_at_k, parse_date_epoch_ms, tie_tolerant_rank_mismatch, top_k_overlap, DebugRecallResult,
    DocDiff, EsVerifySource, ExpectedField, FieldDiff, FixtureVerifySource, HitEntry,
    HttpKoshaVerifyClient, KoshaVerifyClient, LatencySummary, Level1Report, Level2Report,
    Level3Report, NormalizedDoc, QueryKind, QueryReplayEntry, QueryResult, SchemaTypeMismatch,
    SourceSchema, TurbopufferRecordingSource, VectorDimMismatch, Verifier, VerifyConfig,
    VerifyQuery, VerifyReport, VerifySource, VerifyThresholds,
};
pub use writer::{HttpKoshaSink, HttpSinkConfig, KoshaSink, NamespaceStats};
