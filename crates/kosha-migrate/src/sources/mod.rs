//! Built-in file, object-store, and remote vector/search database source
//! connectors (Parquet, Arrow IPC, JSONL, CSV, Qdrant, Pinecone, Weaviate,
//! Meilisearch, Typesense).

pub mod csv;
pub(crate) mod http_util;
pub mod jsonl;
pub mod meilisearch;
pub mod parquet;
pub mod pinecone;
pub mod qdrant;
pub mod storage;
pub mod typesense;
pub mod weaviate;

pub use self::csv::CsvConnector;
pub use self::jsonl::JsonlConnector;
pub use self::meilisearch::{MeilisearchConfig, MeilisearchConnector};
pub use self::parquet::{ArrowIpcConnector, ParquetConnector};
pub use self::pinecone::{PineconeConfig, PineconeConnector};
pub use self::qdrant::{QdrantConfig, QdrantConnector};
pub use self::typesense::{TypesenseConfig, TypesenseConnector};
pub use self::weaviate::{WeaviateConfig, WeaviateConnector};

use crate::connector::{MigrateError, SourceConnector};
use crate::schema::FieldMappingConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileSourceKind {
    Parquet,
    Arrow,
    Jsonl,
    Csv,
}

impl FileSourceKind {
    pub fn parse(raw: &str) -> Result<Self, MigrateError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "parquet" | "pq" => Ok(Self::Parquet),
            "arrow" | "ipc" | "feather" => Ok(Self::Arrow),
            "jsonl" | "ndjson" => Ok(Self::Jsonl),
            "csv" | "tsv" => Ok(Self::Csv),
            other => Err(MigrateError::Config(format!(
                "unsupported source format {other:?}; expected parquet, arrow, jsonl, or csv"
            ))),
        }
    }
}

/// Construct a boxed `SourceConnector` for any built-in file/object-store format.
pub fn build_file_connector(
    kind: FileSourceKind,
    uri: &str,
    mapping: FieldMappingConfig,
    csv_delimiter: Option<u8>,
) -> Result<Box<dyn SourceConnector>, MigrateError> {
    match kind {
        FileSourceKind::Parquet => Ok(Box::new(ParquetConnector::new(uri, mapping)?)),
        FileSourceKind::Arrow => Ok(Box::new(ArrowIpcConnector::new(uri, mapping)?)),
        FileSourceKind::Jsonl => Ok(Box::new(JsonlConnector::new(uri, mapping)?)),
        FileSourceKind::Csv => Ok(Box::new(CsvConnector::new(
            uri,
            mapping,
            csv_delimiter.unwrap_or(b','),
        )?)),
    }
}
