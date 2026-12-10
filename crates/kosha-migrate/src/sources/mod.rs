//! Built-in file, object-store, and remote vector/search database source
//! connectors (Parquet, Arrow IPC, JSONL, CSV, LanceDB, Elasticsearch, OpenSearch,
//! Turbopuffer, Qdrant, Pinecone, Weaviate, Meilisearch, Typesense).

pub mod csv;
pub mod elasticsearch;
pub(crate) mod http_util;
pub mod jsonl;
pub mod lancedb;
pub mod meilisearch;
pub mod parquet;
pub mod pinecone;
pub mod qdrant;
pub mod storage;
pub mod turbopuffer;
pub mod typesense;
pub mod weaviate;

pub use self::csv::CsvConnector;
pub use self::elasticsearch::{
    sign_aws_sigv4, DeleteReconcileReport, ElasticsearchConnector, EsAuth, EsConnectorConfig,
    EsFlavor, EsObjectMode, EsReadMode,
};
pub use self::jsonl::JsonlConnector;
pub use self::lancedb::{
    encode_lance_manifest, list_lancedb_tables, parse_manifest_bytes, LanceDataFileDef,
    LanceDbConfig, LanceDbConnector, LanceDeletionFileDef, LanceFieldDef, LanceFragmentDef,
    LanceIndexDef, LanceManifest, StructMode,
};
pub use self::meilisearch::{MeilisearchConfig, MeilisearchConnector};
pub use self::parquet::{ArrowIpcConnector, ParquetConnector};
pub use self::pinecone::{PineconeConfig, PineconeConnector};
pub use self::qdrant::{QdrantConfig, QdrantConnector};
pub use self::turbopuffer::{
    list_turbopuffer_namespaces, parse_watermark_value, translate_turbopuffer_schema,
    TranslatedSchema, TurbopufferConfig, TurbopufferConnector, TurbopufferHttpClient,
    TurbopufferMetadata, TurbopufferScanMode, DEFAULT_TURBOPUFFER_URL,
};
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
    LanceDb,
}

impl FileSourceKind {
    pub fn parse(raw: &str) -> Result<Self, MigrateError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "parquet" | "pq" => Ok(Self::Parquet),
            "arrow" | "ipc" | "feather" => Ok(Self::Arrow),
            "jsonl" | "ndjson" => Ok(Self::Jsonl),
            "csv" | "tsv" => Ok(Self::Csv),
            "lancedb" | "lance" => Ok(Self::LanceDb),
            other => Err(MigrateError::Config(format!(
                "unsupported source format {other:?}; expected parquet, arrow, jsonl, csv, or lancedb"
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
        FileSourceKind::LanceDb => Ok(Box::new(LanceDbConnector::new(
            uri,
            LanceDbConfig::default(),
            mapping,
        )?)),
    }
}
