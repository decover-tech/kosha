//! Built-in file and object-store source connectors (Parquet, Arrow IPC, JSONL, CSV).

pub mod csv;
pub mod elasticsearch;
pub mod jsonl;
pub mod parquet;
pub mod storage;
pub mod turbopuffer;

pub use self::csv::CsvConnector;
pub use self::elasticsearch::{
    sign_aws_sigv4, DeleteReconcileReport, ElasticsearchConnector, EsAuth, EsConnectorConfig,
    EsFlavor, EsObjectMode, EsReadMode,
};
pub use self::jsonl::JsonlConnector;
pub use self::parquet::{ArrowIpcConnector, ParquetConnector};
pub use self::turbopuffer::{
    list_turbopuffer_namespaces, parse_watermark_value, translate_turbopuffer_schema,
    TranslatedSchema, TurbopufferConfig, TurbopufferConnector, TurbopufferHttpClient,
    TurbopufferMetadata, TurbopufferScanMode, DEFAULT_TURBOPUFFER_URL,
};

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
