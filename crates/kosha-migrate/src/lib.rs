//! Core migration engine and pluggable source connectors for Kosha (#961, #962).

pub mod checkpoint;
pub mod connector;
pub mod dlq;
pub mod engine;
pub mod schema;
pub mod sources;
pub mod writer;

pub use checkpoint::{CheckpointState, CheckpointStore, PartitionCheckpoint, PartitionStatus};
pub use connector::{
    FieldMappingInfo, InspectReport, MigrateError, Partition, PartitionReadSummary, RecordError,
    SourceConnector,
};
pub use dlq::{DlqRecord, DlqWriter};
pub use engine::{MigrationConfig, MigrationEngine, MigrationReport};
pub use schema::{
    arrow_type_to_kosha, field_schema_for, field_type_to_proto_str, infer_from_arrow_schema,
    infer_json_value_type, json_value_to_fields, looks_like_iso8601, parse_schema_field_type,
    FieldMappingConfig, DEFAULT_MIN_VECTOR_DIM,
};
pub use sources::{
    build_file_connector, list_turbopuffer_namespaces, parse_watermark_value,
    translate_turbopuffer_schema, ArrowIpcConnector, CsvConnector, FileSourceKind, JsonlConnector,
    ParquetConnector, TranslatedSchema, TurbopufferConfig, TurbopufferConnector,
    TurbopufferHttpClient, TurbopufferMetadata, TurbopufferScanMode, DEFAULT_TURBOPUFFER_URL,
};
pub use writer::{HttpKoshaSink, HttpSinkConfig, KoshaSink, NamespaceStats};
