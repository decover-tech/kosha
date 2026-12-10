//! Pluggable source connector trait and report types for `kosha migrate`.

use std::collections::BTreeMap;
use std::fmt;

use kosha_core::{Document, FieldType, NamespaceSchema};
use serde::{Deserialize, Serialize};

/// Errors returned by connectors, checkpoints, or writers.
#[derive(Debug)]
pub enum MigrateError {
    Config(String),
    Io(String),
    Source(String),
    Sink(String),
    Checkpoint(String),
    Verification(String),
}

impl fmt::Display for MigrateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MigrateError::Config(m) => write!(f, "configuration error: {m}"),
            MigrateError::Io(m) => write!(f, "I/O error: {m}"),
            MigrateError::Source(m) => write!(f, "source error: {m}"),
            MigrateError::Sink(m) => write!(f, "sink error: {m}"),
            MigrateError::Checkpoint(m) => write!(f, "checkpoint error: {m}"),
            MigrateError::Verification(m) => write!(f, "verification error: {m}"),
        }
    }
}

impl std::error::Error for MigrateError {}

impl From<std::io::Error> for MigrateError {
    fn from(e: std::io::Error) -> Self {
        MigrateError::Io(e.to_string())
    }
}

/// A single malformed or rejected record that can be routed to a DLQ without
/// aborting the whole migration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordError {
    pub doc_id: Option<String>,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw: Option<String>,
}

impl RecordError {
    pub fn new(doc_id: Option<String>, reason: impl Into<String>, raw: Option<String>) -> Self {
        Self {
            doc_id,
            reason: reason.into(),
            raw,
        }
    }
}

/// An independent unit of work (e.g., one file, one Parquet row group, or one
/// source slice) that can be processed in parallel and checkpointed on its own.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Partition {
    /// Stable identifier used as the checkpoint key (e.g. `path#rg=0`).
    pub id: String,
    /// Human-readable source location (path, URI, index/slice).
    pub uri: String,
    /// Optional sub-range index inside `uri` (e.g. Parquet row group index).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sub_index: Option<usize>,
    /// Optional estimated row count for progress reporting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_rows: Option<u64>,
    /// Optional source byte size for throughput estimates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_bytes: Option<u64>,
}

/// Summary of one inferred field in an `InspectReport`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldMappingInfo {
    pub source_name: String,
    pub target_name: String,
    pub source_type: String,
    pub kosha_type: FieldType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector_dim: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Result of `SourceConnector::inspect()` — shown by `--dry-run` and used to
/// create the target namespace schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InspectReport {
    pub source_kind: String,
    pub source_uri: String,
    pub partitions: Vec<Partition>,
    pub estimated_rows: Option<u64>,
    pub estimated_bytes: Option<u64>,
    pub fields: Vec<FieldMappingInfo>,
    pub schema: NamespaceSchema,
    /// Optional Kosha synonym sets (`set_name -> Solr rules`, #947) discovered
    /// from the source (e.g. Meilisearch or Typesense) to be created before
    /// the namespace schema is applied.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub synonym_sets: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

/// Summary returned after reading a single partition.
#[derive(Debug, Clone, Default)]
pub struct PartitionReadSummary {
    pub rows_read: u64,
    pub rows_failed: u64,
    pub last_offset: u64,
}

/// Pluggable source connector interface for `kosha migrate` and offline
/// segment builders.
///
/// Connectors must be `Send + Sync` so `MigrationEngine` can fan partitions
/// out across worker threads.
pub trait SourceConnector: Send + Sync {
    /// Short name of the source (e.g. `"parquet"`, `"arrow"`, `"jsonl"`, `"csv"`).
    fn kind(&self) -> &'static str;

    /// Inspect source metadata, partitions, inferred schema, and compatibility
    /// warnings without mutating Kosha.
    fn inspect(&self) -> Result<InspectReport, MigrateError>;

    /// Enumerate independent partitions for parallel, resumable reading.
    fn partitions(&self) -> Result<Vec<Partition>, MigrateError>;

    /// Stream records from `partition` starting strictly after `resume_after_offset`
    /// (pass `0` to read from the beginning; offsets are 1-based record numbers
    /// within the partition).
    ///
    /// For each record, `on_record(offset, result)` is invoked. Returning
    /// `Ok(false)` from `on_record` requests an early stop (e.g. `--limit`).
    fn read_partition(
        &self,
        partition: &Partition,
        resume_after_offset: u64,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError>;
}
