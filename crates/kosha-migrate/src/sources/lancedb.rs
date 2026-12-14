//! Direct LanceDB / `.lance` dataset connector (#965).
//!
//! Reads `.lance` tables directly from local directories, S3/MinIO (`s3://`),
//! GCS (`gs://`), or LanceDB Cloud (`db://` / `https://`) without requiring a
//! running LanceDB server.
//!
//! Supports:
//! - Multi-table database discovery (`list_lancedb_tables`) and single-table
//!   `.lance` paths.
//! - Native Lance binary manifests (`_versions/<V>.manifest` with `LANC`
//!   footer and protobuf `Manifest` / `IndexSection` metadata) as well as JSON
//!   manifests.
//! - Native Lance v2 data files (`LANC` 40-byte footer), Arrow IPC fragments,
//!   and Parquet fragments, plus `_deletions/*.arrow` deletion vectors.
//! - Arrow-to-Kosha schema mapping: `FixedSizeList<Float32|Float16|Float64>`
//!   to `Vector` (preserving dimension and distance metric), FTS-aware
//!   `Utf8`/`LargeUtf8` to `Text`/`Keyword`, scalars, dates/timestamps, lists,
//!   and nested `Struct` flattening (dotted names) or JSON keyword mode.
//! - Deterministic `_rowid = (fragment_id << 32) | row_offset` fallback when
//!   `--id-column` is absent.
//! - Version-diff incremental sync (`--from-version V1 --to-version V2`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::{as_dictionary_array, AsArray};
use arrow_array::types::{
    Date32Type, Date64Type, Float16Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    Int8Type, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Date64Array, FixedSizeListArray, Float16Array,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeListArray,
    LargeStringArray, ListArray, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_ipc::reader::{FileReader as IpcFileReader, StreamReader as IpcStreamReader};
use arrow_schema::{
    DataType, Field as ArrowField, Fields, Schema as ArrowSchema, SchemaRef, TimeUnit,
};
use bytes::Bytes;
use chrono::{DateTime, NaiveDate, Utc};
use kosha_core::{Document, DocumentId, Field, FieldType, NamespaceSchema};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::connector::{
    FieldMappingInfo, InspectReport, MigrateError, Partition, PartitionReadSummary, RecordError,
    SourceConnector,
};
use crate::schema::{arrow_type_to_kosha, field_schema_for, FieldMappingConfig};
use crate::sources::storage::{ResolvedObject, StorageSource};

const LANCE_MAGIC: &[u8; 4] = b"LANC";
const MANIFEST_FOOTER_LEN: usize = 16;
const LANCE_V2_FOOTER_LEN: usize = 40;

/// How Arrow `Struct` columns are mapped into Kosha fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum StructMode {
    /// Flatten nested structs recursively into dotted field names (`meta.author`).
    #[default]
    Flatten,
    /// Serialize struct values as a single JSON-encoded `Keyword` field.
    Json,
}

impl StructMode {
    pub fn parse(raw: &str) -> Result<Self, MigrateError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "flatten" | "dotted" => Ok(Self::Flatten),
            "json" | "keyword" => Ok(Self::Json),
            other => Err(MigrateError::Config(format!(
                "unsupported --struct-mode {other:?}; expected flatten or json"
            ))),
        }
    }
}

/// Configuration options specific to `LanceDbConnector`.
#[derive(Debug, Clone, Default)]
pub struct LanceDbConfig {
    /// Table name inside a LanceDB database directory (optional when `uri`
    /// points directly to a `<table>.lance` directory).
    pub table: Option<String>,
    /// Starting Lance dataset version (exclusive) for incremental delta sync.
    pub from_version: Option<u64>,
    /// Target Lance dataset version (inclusive). Defaults to the latest version.
    pub to_version: Option<u64>,
    /// Distance metric override for vector columns (`cosine`, `l2`, `dot`).
    pub metric: Option<String>,
    /// How Arrow `Struct` columns are mapped (`Flatten` or `Json`).
    pub struct_mode: StructMode,
    /// Optional API key for LanceDB Cloud (`db://` / `https://`).
    /// Falls back to `LANCEDB_API_KEY`.
    pub api_key: Option<String>,
    /// Optional region for LanceDB Cloud (`db://`, defaults to `LANCEDB_REGION`
    /// or `us-east-1`).
    pub region: Option<String>,
    /// Optional host override for LanceDB Cloud (`LANCEDB_HOST_OVERRIDE`).
    pub host_override: Option<String>,
}

/// Resolved Lance manifest metadata for one dataset version.
#[derive(Debug, Clone, Default)]
pub struct LanceManifest {
    pub version: u64,
    pub fields: Vec<LanceFieldDef>,
    pub fragments: Vec<LanceFragmentDef>,
    pub indices: Vec<LanceIndexDef>,
}

/// Schema field entry in a Lance manifest.
#[derive(Debug, Clone)]
pub struct LanceFieldDef {
    pub id: i32,
    pub parent_id: i32,
    pub name: String,
    pub logical_type: String,
    pub nullable: bool,
    pub metadata: BTreeMap<String, String>,
}

/// Fragment metadata in a Lance manifest.
#[derive(Debug, Clone)]
pub struct LanceFragmentDef {
    pub id: u64,
    pub files: Vec<LanceDataFileDef>,
    pub deletion_file: Option<LanceDeletionFileDef>,
    pub physical_rows: u64,
}

/// Data file entry within a Lance fragment.
#[derive(Debug, Clone)]
pub struct LanceDataFileDef {
    pub path: String,
    pub fields: Vec<i32>,
}

/// Deletion file descriptor for a Lance fragment.
#[derive(Debug, Clone)]
pub struct LanceDeletionFileDef {
    /// 0 = ARROW_ARRAY (`.arrow`), 1 = BITMAP (`.bin`).
    pub file_type: i32,
    pub read_version: u64,
    pub id: u64,
    pub num_deleted_rows: u64,
}

/// Index metadata discovered in a Lance manifest's `IndexSection`.
#[derive(Debug, Clone)]
pub struct LanceIndexDef {
    pub name: String,
    pub fields: Vec<i32>,
    pub is_fts: bool,
    pub is_vector: bool,
    pub metric: Option<String>,
}

/// Internal plan for reading one fragment (possibly delta-filtered by `--from-version`).
#[derive(Debug, Clone)]
struct PlannedFragment {
    fragment: LanceFragmentDef,
    /// Skip physical rows with index `< start_physical_row` (used when rows
    /// were appended to an existing fragment between `from_version` and `to_version`).
    start_physical_row: u64,
    estimated_rows: u64,
    estimated_bytes: u64,
}

struct StorageBackend {
    storage: StorageSource,
    table_root_uri: String,
    table_name: String,
    objects_by_rel: HashMap<String, ResolvedObject>,
    target_version: u64,
    from_version: Option<u64>,
    manifest: LanceManifest,
    planned_fragments: Vec<PlannedFragment>,
    deleted_between_versions: u64,
}

enum Backend {
    Storage(Box<StorageBackend>),
    Cloud {
        base_url: String,
        db_name: Option<String>,
        table_name: String,
        api_key: Option<String>,
        client: reqwest::blocking::Client,
    },
}

/// Direct LanceDB connector implementing [`SourceConnector`].
pub struct LanceDbConnector {
    source_uri: String,
    cfg: LanceDbConfig,
    mapping: FieldMappingConfig,
    backend: Backend,
}

/// Enumerate table names inside a LanceDB database URI (local directory,
/// `s3://`, `gs://`, or LanceDB Cloud `db://` / `http(s)://`).
pub fn list_lancedb_tables(uri: &str, cfg: &LanceDbConfig) -> Result<Vec<String>, MigrateError> {
    if is_cloud_uri(uri) {
        return list_cloud_tables(uri, cfg);
    }

    let trimmed = uri.trim_end_matches('/');
    if trimmed.ends_with(".lance") {
        let name = trimmed
            .rsplit('/')
            .next()
            .unwrap_or("default")
            .trim_end_matches(".lance")
            .to_string();
        return Ok(vec![name]);
    }

    if is_remote_object_uri(uri) {
        let storage = StorageSource::open(uri)?;
        let objs = storage.list_objects(&[])?;
        let prefix = format!("{trimmed}/");
        let mut tables = BTreeSet::new();
        let mut direct_table = false;
        for obj in &objs {
            let rel = obj.uri.strip_prefix(&prefix).unwrap_or(&obj.uri);
            let first = rel.split('/').next().unwrap_or("");
            if first == "_versions" || first == "data" {
                direct_table = true;
            } else if let Some(name) = first.strip_suffix(".lance") {
                if !name.is_empty() {
                    tables.insert(name.to_string());
                }
            }
        }
        if !tables.is_empty() {
            return Ok(tables.into_iter().collect());
        }
        if direct_table {
            let name = trimmed.rsplit('/').next().unwrap_or("default").to_string();
            return Ok(vec![name]);
        }
        return Err(MigrateError::Source(format!(
            "no .lance tables found under {uri:?}"
        )));
    }

    let path = std::path::Path::new(trimmed);
    if !path.is_dir() {
        return Err(MigrateError::Source(format!(
            "LanceDB path {uri:?} does not exist or is not a directory"
        )));
    }
    if path.join("_versions").is_dir() || path.join("data").is_dir() {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("default")
            .trim_end_matches(".lance")
            .to_string();
        return Ok(vec![name]);
    }

    let mut tables = BTreeSet::new();
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        if entry.path().is_dir() {
            if let Some(name) = entry.file_name().to_str() {
                if let Some(stem) = name.strip_suffix(".lance") {
                    if !stem.is_empty() {
                        tables.insert(stem.to_string());
                    }
                }
            }
        }
    }
    if tables.is_empty() {
        return Err(MigrateError::Source(format!(
            "no *.lance table directories found under {uri:?}"
        )));
    }
    Ok(tables.into_iter().collect())
}

impl LanceDbConnector {
    /// Open a LanceDB table from a local path, `s3://`, `gs://`, or LanceDB
    /// Cloud (`db://` / `http(s)://`) URI.
    pub fn new(
        uri: &str,
        cfg: LanceDbConfig,
        mapping: FieldMappingConfig,
    ) -> Result<Self, MigrateError> {
        if let (Some(from_v), Some(to_v)) = (cfg.from_version, cfg.to_version) {
            if from_v > to_v {
                return Err(MigrateError::Config(format!(
                    "--from-version ({from_v}) cannot be greater than --to-version ({to_v})"
                )));
            }
        }

        if is_cloud_uri(uri) {
            let (base_url, db_name) = resolve_cloud_endpoint(uri, &cfg)?;
            let api_key = cfg.api_key.clone().or_else(|| {
                std::env::var("LANCEDB_API_KEY")
                    .ok()
                    .filter(|s| !s.is_empty())
            });
            let table_name = match &cfg.table {
                Some(t) => t.clone(),
                None => {
                    let tables = list_cloud_tables(uri, &cfg)?;
                    if tables.len() == 1 {
                        tables[0].clone()
                    } else {
                        return Err(MigrateError::Config(format!(
                            "multiple LanceDB Cloud tables found ({}); specify --table or --all-tables",
                            tables.join(", ")
                        )));
                    }
                }
            };
            let client = reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(120))
                .build()
                .map_err(|e| MigrateError::Config(format!("build HTTP client: {e}")))?;

            return Ok(Self {
                source_uri: uri.to_string(),
                cfg,
                mapping,
                backend: Backend::Cloud {
                    base_url,
                    db_name,
                    table_name,
                    api_key,
                    client,
                },
            });
        }

        let (table_root_uri, table_name) = resolve_table_uri(uri, cfg.table.as_deref())?;
        let storage = StorageSource::open(&table_root_uri)?;
        let objs = storage.list_objects(&[])?;

        let norm_root = table_root_uri.trim_end_matches('/');
        let mut objects_by_rel = HashMap::with_capacity(objs.len());
        for obj in objs {
            let rel = relative_path(&obj.uri, norm_root);
            objects_by_rel.insert(rel, obj);
        }

        let versions = discover_versions(&objects_by_rel);
        let (target_version, manifest, from_manifest) = if versions.is_empty() {
            // Bare data directory without `_versions/` manifests: synthesize a v1 manifest.
            if cfg.from_version.is_some() || cfg.to_version.is_some() {
                return Err(MigrateError::Source(format!(
                    "table {table_name:?} has no _versions/ manifests; cannot use --from-version/--to-version"
                )));
            }
            let synth = synthesize_manifest_from_data(&objects_by_rel)?;
            (1u64, synth, None)
        } else {
            let latest = *versions.last().unwrap();
            let target_v = match cfg.to_version {
                Some(v) => {
                    if !versions.contains(&v) {
                        return Err(MigrateError::Source(format!(
                            "Lance version {v} not found in {table_root_uri:?} (available: {versions:?})"
                        )));
                    }
                    v
                }
                None => latest,
            };
            let target_manifest = load_manifest(&storage, &objects_by_rel, target_v)?;
            let from_m = match cfg.from_version {
                Some(v) => {
                    if v > target_v {
                        return Err(MigrateError::Config(format!(
                            "--from-version ({v}) exceeds target version ({target_v})"
                        )));
                    }
                    if !versions.contains(&v) {
                        return Err(MigrateError::Source(format!(
                            "Lance --from-version {v} not found in {table_root_uri:?} (available: {versions:?})"
                        )));
                    }
                    Some(load_manifest(&storage, &objects_by_rel, v)?)
                }
                None => None,
            };
            (target_v, target_manifest, from_m)
        };

        let (planned_fragments, deleted_between_versions) =
            plan_fragments(&manifest, from_manifest.as_ref(), &objects_by_rel);

        Ok(Self {
            source_uri: table_root_uri.clone(),
            cfg,
            mapping,
            backend: Backend::Storage(Box::new(StorageBackend {
                storage,
                table_root_uri,
                table_name,
                objects_by_rel,
                target_version,
                from_version: from_manifest.as_ref().map(|m| m.version),
                manifest,
                planned_fragments,
                deleted_between_versions,
            })),
        })
    }

    /// Name of the resolved LanceDB table.
    pub fn table_name(&self) -> &str {
        match &self.backend {
            Backend::Storage(s) => &s.table_name,
            Backend::Cloud { table_name, .. } => table_name,
        }
    }

    fn resolve_arrow_schema(
        &self,
    ) -> Result<(SchemaRef, Vec<LanceFieldDef>, Vec<LanceIndexDef>), MigrateError> {
        match &self.backend {
            Backend::Storage(s) => {
                if !s.manifest.fields.is_empty() {
                    let schema = lance_fields_to_arrow_schema(&s.manifest.fields)?;
                    return Ok((
                        schema,
                        s.manifest.fields.clone(),
                        s.manifest.indices.clone(),
                    ));
                }
                // Fall back to reading schema from the first data file.
                for frag in &s.manifest.fragments {
                    if let Some(df) = frag.files.first() {
                        if let Some(obj) = find_data_object(&s.objects_by_rel, &df.path) {
                            let bytes = s.storage.read_bytes(obj)?;
                            let batches = decode_data_file(&bytes, None, &obj.uri)?;
                            if let Some(first) = batches.first() {
                                return Ok((
                                    first.schema(),
                                    s.manifest.fields.clone(),
                                    s.manifest.indices.clone(),
                                ));
                            }
                        }
                    }
                }
                Err(MigrateError::Source(format!(
                    "could not determine Arrow schema for Lance table {:?}",
                    self.source_uri
                )))
            }
            Backend::Cloud {
                base_url,
                db_name,
                table_name,
                api_key,
                client,
            } => {
                let batches = fetch_cloud_batches(
                    client,
                    base_url,
                    db_name.as_deref(),
                    table_name,
                    api_key.as_deref(),
                    Some(1),
                    0,
                )?;
                let first = batches.first().ok_or_else(|| {
                    MigrateError::Source(format!(
                        "LanceDB Cloud table {table_name:?} returned no schema/rows"
                    ))
                })?;
                Ok((first.schema(), Vec::new(), Vec::new()))
            }
        }
    }
}

impl SourceConnector for LanceDbConnector {
    fn kind(&self) -> &'static str {
        "lancedb"
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        let (arrow_schema, manifest_fields, indices) = self.resolve_arrow_schema()?;
        let partitions = self.partitions()?;
        let estimated_rows: Option<u64> = if partitions.iter().all(|p| p.estimated_rows.is_some()) {
            Some(partitions.iter().filter_map(|p| p.estimated_rows).sum())
        } else {
            None
        };
        let estimated_bytes: Option<u64> = if partitions.iter().all(|p| p.estimated_bytes.is_some())
        {
            Some(partitions.iter().filter_map(|p| p.estimated_bytes).sum())
        } else {
            None
        };

        let (fields, schema, mut warnings) = infer_lancedb_schema(
            &arrow_schema,
            &manifest_fields,
            &indices,
            &self.cfg,
            &self.mapping,
        );

        if let Backend::Storage(s) = &self.backend {
            if let Some(v1) = s.from_version {
                if s.deleted_between_versions > 0 {
                    warnings.push(format!(
                        "Lance versions {v1}..{} recorded {} deleted row(s); incremental sync upserts newly added/updated rows only",
                        s.target_version, s.deleted_between_versions
                    ));
                }
            }
        }

        Ok(InspectReport {
            source_kind: self.kind().to_string(),
            source_uri: self.source_uri.clone(),
            partitions,
            estimated_rows,
            estimated_bytes,
            fields,
            schema,
            synonym_sets: Default::default(),
            warnings,
        })
    }

    fn partitions(&self) -> Result<Vec<Partition>, MigrateError> {
        match &self.backend {
            Backend::Storage(s) => Ok(s
                .planned_fragments
                .iter()
                .map(|pf| Partition {
                    id: format!(
                        "{}#v{}#frag={}",
                        s.table_name, s.target_version, pf.fragment.id
                    ),
                    uri: format!("{}#frag={}", s.table_root_uri, pf.fragment.id),
                    sub_index: Some(pf.fragment.id as usize),
                    estimated_rows: Some(pf.estimated_rows),
                    estimated_bytes: Some(pf.estimated_bytes),
                })
                .collect()),
            Backend::Cloud {
                base_url,
                table_name,
                ..
            } => Ok(vec![Partition {
                id: format!("{table_name}#cloud=0"),
                uri: format!("{base_url}/v1/table/{table_name}"),
                sub_index: Some(0),
                estimated_rows: None,
                estimated_bytes: None,
            }]),
        }
    }

    fn read_partition(
        &self,
        partition: &Partition,
        resume_after_offset: u64,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        match &self.backend {
            Backend::Storage(s) => {
                let frag_id = partition.sub_index.ok_or_else(|| {
                    MigrateError::Source(format!("missing fragment id in {}", partition.id))
                })? as u64;
                let pf = s
                    .planned_fragments
                    .iter()
                    .find(|p| p.fragment.id == frag_id)
                    .ok_or_else(|| {
                        MigrateError::Source(format!("unknown Lance fragment {frag_id}"))
                    })?;

                let manifest_schema = if !s.manifest.fields.is_empty() {
                    Some(lance_fields_to_arrow_schema(&s.manifest.fields)?)
                } else {
                    None
                };

                let deleted_rows = load_deleted_rows(
                    &s.storage,
                    &s.objects_by_rel,
                    pf.fragment.id,
                    pf.fragment.deletion_file.as_ref(),
                )?;

                // Decode all data files for this fragment. If a fragment has
                // multiple column-split files, stitch them column-wise; if a
                // single file holds all columns, stream its batches directly.
                let batches = load_fragment_batches(
                    &s.storage,
                    &s.objects_by_rel,
                    &pf.fragment,
                    manifest_schema.as_ref(),
                )?;

                let fts_cols = extract_fts_column_names(
                    manifest_schema.as_deref(),
                    &s.manifest.fields,
                    &s.manifest.indices,
                );
                let has_fts_index = !fts_cols.is_empty();

                stream_lance_batches(
                    &batches,
                    pf.fragment.id,
                    pf.start_physical_row,
                    &deleted_rows,
                    &fts_cols,
                    has_fts_index,
                    &self.cfg,
                    &self.mapping,
                    resume_after_offset,
                    on_record,
                )
            }
            Backend::Cloud {
                base_url,
                db_name,
                table_name,
                api_key,
                client,
            } => {
                let batches = fetch_cloud_batches(
                    client,
                    base_url,
                    db_name.as_deref(),
                    table_name,
                    api_key.as_deref(),
                    None,
                    0,
                )?;
                let empty_deleted = HashSet::new();
                let empty_fts = BTreeSet::new();
                stream_lance_batches(
                    &batches,
                    0,
                    0,
                    &empty_deleted,
                    &empty_fts,
                    false,
                    &self.cfg,
                    &self.mapping,
                    resume_after_offset,
                    on_record,
                )
            }
        }
    }
}

// ---------------------------------------------------------------------------
// URI & table resolution
// ---------------------------------------------------------------------------

fn is_cloud_uri(uri: &str) -> bool {
    uri.starts_with("db://") || uri.starts_with("http://") || uri.starts_with("https://")
}

fn is_remote_object_uri(uri: &str) -> bool {
    uri.starts_with("s3://") || uri.starts_with("gs://")
}

fn resolve_table_uri(uri: &str, table: Option<&str>) -> Result<(String, String), MigrateError> {
    let trimmed = uri.trim_end_matches('/');
    if trimmed.ends_with(".lance") {
        let name = trimmed
            .rsplit('/')
            .next()
            .unwrap_or("default")
            .trim_end_matches(".lance")
            .to_string();
        if let Some(req) = table {
            if req != name && req != format!("{name}.lance") {
                return Err(MigrateError::Config(format!(
                    "URI {uri:?} already points to table {name:?}, which does not match --table {req:?}"
                )));
            }
        }
        return Ok((trimmed.to_string(), name));
    }

    if let Some(t) = table {
        let clean = t.trim().trim_end_matches(".lance");
        if clean.is_empty() {
            return Err(MigrateError::Config("--table must not be empty".into()));
        }
        let table_uri = format!("{trimmed}/{clean}.lance");
        return Ok((table_uri, clean.to_string()));
    }

    // Check if `uri` is itself a table directory (contains `_versions` or `data`).
    if !is_remote_object_uri(uri) {
        let p = std::path::Path::new(trimmed);
        if p.join("_versions").is_dir() || p.join("data").is_dir() {
            let name = p
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("default")
                .to_string();
            return Ok((trimmed.to_string(), name));
        }
    }

    let tables = list_lancedb_tables(uri, &LanceDbConfig::default())?;
    if tables.len() == 1 {
        let name = tables[0].clone();
        let candidate = format!("{trimmed}/{name}.lance");
        // Verify if the single table is a subdirectory or the root itself.
        if !is_remote_object_uri(uri) && !std::path::Path::new(&candidate).is_dir() {
            return Ok((trimmed.to_string(), name));
        }
        return Ok((candidate, name));
    }
    Err(MigrateError::Config(format!(
        "LanceDB database {uri:?} contains {} tables ({}); pass --table <NAME> or --all-tables",
        tables.len(),
        tables.join(", ")
    )))
}

fn relative_path(full_uri: &str, root: &str) -> String {
    let prefix = format!("{root}/");
    full_uri
        .strip_prefix(&prefix)
        .unwrap_or(full_uri)
        .trim_start_matches('/')
        .replace('\\', "/")
}

fn discover_versions(objects: &HashMap<String, ResolvedObject>) -> Vec<u64> {
    let mut versions = BTreeSet::new();
    for rel in objects.keys() {
        if let Some(rest) = rel.strip_prefix("_versions/") {
            if let Some(num_str) = rest
                .strip_suffix(".manifest")
                .or_else(|| rest.strip_suffix(".manifest.json"))
            {
                if let Ok(v) = num_str.parse::<u64>() {
                    versions.insert(v);
                }
            }
        }
    }
    versions.into_iter().collect()
}

fn synthesize_manifest_from_data(
    objects: &HashMap<String, ResolvedObject>,
) -> Result<LanceManifest, MigrateError> {
    let mut data_paths: Vec<String> = objects
        .keys()
        .filter(|rel| {
            rel.starts_with("data/")
                && (rel.ends_with(".lance")
                    || rel.ends_with(".arrow")
                    || rel.ends_with(".ipc")
                    || rel.ends_with(".parquet"))
        })
        .cloned()
        .collect();
    data_paths.sort();
    if data_paths.is_empty() {
        return Err(MigrateError::Source(
            "no _versions/ manifests or data/ fragments found in Lance table".into(),
        ));
    }
    let fragments = data_paths
        .into_iter()
        .enumerate()
        .map(|(idx, rel)| {
            let file_name = rel.strip_prefix("data/").unwrap_or(&rel).to_string();
            LanceFragmentDef {
                id: idx as u64,
                files: vec![LanceDataFileDef {
                    path: file_name,
                    fields: Vec::new(),
                }],
                deletion_file: None,
                physical_rows: 0,
            }
        })
        .collect();
    Ok(LanceManifest {
        version: 1,
        fields: Vec::new(),
        fragments,
        indices: Vec::new(),
    })
}

fn load_manifest(
    storage: &StorageSource,
    objects: &HashMap<String, ResolvedObject>,
    version: u64,
) -> Result<LanceManifest, MigrateError> {
    let bin_key = format!("_versions/{version}.manifest");
    let json_key = format!("_versions/{version}.manifest.json");
    let obj = objects
        .get(&bin_key)
        .or_else(|| objects.get(&json_key))
        .ok_or_else(|| MigrateError::Source(format!("missing manifest for version {version}")))?;
    let bytes = storage.read_bytes(obj)?;
    parse_manifest_bytes(&bytes, version)
}

fn plan_fragments(
    target: &LanceManifest,
    from: Option<&LanceManifest>,
    objects: &HashMap<String, ResolvedObject>,
) -> (Vec<PlannedFragment>, u64) {
    let mut planned = Vec::new();
    let mut deleted_delta = 0u64;

    let from_map: HashMap<u64, &LanceFragmentDef> = from
        .map(|m| m.fragments.iter().map(|f| (f.id, f)).collect())
        .unwrap_or_default();

    if let Some(prev) = from {
        let target_ids: HashSet<u64> = target.fragments.iter().map(|f| f.id).collect();
        for f in &prev.fragments {
            if !target_ids.contains(&f.id) {
                let prev_del = f
                    .deletion_file
                    .as_ref()
                    .map(|d| d.num_deleted_rows)
                    .unwrap_or(0);
                deleted_delta += f.physical_rows.saturating_sub(prev_del);
            }
        }
    }

    for frag in &target.fragments {
        let frag_bytes: u64 = frag
            .files
            .iter()
            .filter_map(|df| find_data_object(objects, &df.path))
            .map(|o| o.size_bytes)
            .sum();
        let del_count = frag
            .deletion_file
            .as_ref()
            .map(|d| d.num_deleted_rows)
            .unwrap_or(0);

        if let Some(prev_frag) = from_map.get(&frag.id) {
            let prev_del = prev_frag
                .deletion_file
                .as_ref()
                .map(|d| d.num_deleted_rows)
                .unwrap_or(0);
            if del_count > prev_del {
                deleted_delta += del_count - prev_del;
            }
            let same_files = prev_frag.files.len() == frag.files.len()
                && prev_frag
                    .files
                    .iter()
                    .zip(frag.files.iter())
                    .all(|(a, b)| a.path == b.path);
            if same_files && frag.physical_rows <= prev_frag.physical_rows {
                // Fragment unchanged (or only received deletions) between V1 and V2.
                continue;
            }
            let start_row = if same_files {
                prev_frag.physical_rows
            } else {
                0
            };
            let est = frag
                .physical_rows
                .saturating_sub(start_row)
                .saturating_sub(del_count.saturating_sub(prev_del));
            planned.push(PlannedFragment {
                fragment: frag.clone(),
                start_physical_row: start_row,
                estimated_rows: est,
                estimated_bytes: frag_bytes,
            });
        } else {
            let est = frag.physical_rows.saturating_sub(del_count);
            planned.push(PlannedFragment {
                fragment: frag.clone(),
                start_physical_row: 0,
                estimated_rows: est,
                estimated_bytes: frag_bytes,
            });
        }
    }

    (planned, deleted_delta)
}

fn find_data_object<'a>(
    objects: &'a HashMap<String, ResolvedObject>,
    path: &str,
) -> Option<&'a ResolvedObject> {
    let clean = path.trim_start_matches('/');
    objects
        .get(&format!("data/{clean}"))
        .or_else(|| objects.get(clean))
}

// ---------------------------------------------------------------------------
// LanceDB Cloud HTTP client (`db://` / `http(s)://`)
// ---------------------------------------------------------------------------

fn resolve_cloud_endpoint(
    uri: &str,
    cfg: &LanceDbConfig,
) -> Result<(String, Option<String>), MigrateError> {
    let override_host = cfg.host_override.clone().or_else(|| {
        std::env::var("LANCEDB_HOST_OVERRIDE")
            .ok()
            .filter(|s| !s.is_empty())
    });

    if let Some(rest) = uri.strip_prefix("db://") {
        let db = rest.trim_matches('/').to_string();
        if db.is_empty() {
            return Err(MigrateError::Config(format!(
                "LanceDB Cloud URI {uri:?} is missing a database name"
            )));
        }
        let base = if let Some(host) = override_host {
            host.trim_end_matches('/').to_string()
        } else {
            let region = cfg
                .region
                .clone()
                .or_else(|| {
                    std::env::var("LANCEDB_REGION")
                        .ok()
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or_else(|| "us-east-1".to_string());
            format!("https://{db}.{region}.api.lancedb.com")
        };
        return Ok((base, Some(db)));
    }

    Ok((uri.trim_end_matches('/').to_string(), None))
}

fn list_cloud_tables(uri: &str, cfg: &LanceDbConfig) -> Result<Vec<String>, MigrateError> {
    let (base_url, db_name) = resolve_cloud_endpoint(uri, cfg)?;
    let api_key = cfg.api_key.clone().or_else(|| {
        std::env::var("LANCEDB_API_KEY")
            .ok()
            .filter(|s| !s.is_empty())
    });
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| MigrateError::Config(format!("build HTTP client: {e}")))?;

    let mut req = client.get(format!("{base_url}/v1/table/"));
    if let Some(key) = &api_key {
        req = req.header("x-api-key", key);
    }
    if let Some(db) = &db_name {
        req = req.header("x-lancedb-database", db);
    }
    let resp = req
        .send()
        .map_err(|e| MigrateError::Source(format!("LanceDB Cloud list tables failed: {e}")))?;
    if !resp.status().is_success() {
        return Err(MigrateError::Source(format!(
            "LanceDB Cloud list tables HTTP {}",
            resp.status()
        )));
    }
    let val: Value = resp
        .json()
        .map_err(|e| MigrateError::Source(format!("parse LanceDB Cloud table list: {e}")))?;
    let arr = val
        .get("tables")
        .and_then(|v| v.as_array())
        .or_else(|| val.as_array())
        .ok_or_else(|| {
            MigrateError::Source("unexpected LanceDB Cloud /v1/table/ JSON response".into())
        })?;
    let mut tables: Vec<String> = arr
        .iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect();
    tables.sort();
    Ok(tables)
}

fn fetch_cloud_batches(
    client: &reqwest::blocking::Client,
    base_url: &str,
    db_name: Option<&str>,
    table_name: &str,
    api_key: Option<&str>,
    limit: Option<usize>,
    offset: usize,
) -> Result<Vec<RecordBatch>, MigrateError> {
    let encoded = urlencoding::encode(table_name);
    let url = format!("{base_url}/v1/table/{encoded}/query/");
    let mut body = Map::new();
    body.insert(
        "k".into(),
        Value::Number((limit.unwrap_or(10_000) as u64).into()),
    );
    body.insert("offset".into(), Value::Number((offset as u64).into()));

    let mut req = client
        .post(&url)
        .header("accept", "application/vnd.apache.arrow.stream")
        .json(&Value::Object(body));
    if let Some(key) = api_key {
        req = req.header("x-api-key", key);
    }
    if let Some(db) = db_name {
        req = req.header("x-lancedb-database", db);
    }
    let resp = req
        .send()
        .map_err(|e| MigrateError::Source(format!("LanceDB Cloud query {table_name:?}: {e}")))?;
    if !resp.status().is_success() {
        return Err(MigrateError::Source(format!(
            "LanceDB Cloud query {table_name:?} HTTP {}",
            resp.status()
        )));
    }
    let bytes = resp
        .bytes()
        .map_err(|e| MigrateError::Source(format!("read LanceDB Cloud response: {e}")))?;
    decode_arrow_ipc(&bytes, &url)
}

// ---------------------------------------------------------------------------
// Lance binary manifest & index metadata parser (safe, zero-dependency protobuf)
// ---------------------------------------------------------------------------

/// Parse either a native Lance binary `.manifest` (with `LANC` footer) or a
/// JSON manifest fallback.
pub fn parse_manifest_bytes(
    bytes: &[u8],
    expected_version: u64,
) -> Result<LanceManifest, MigrateError> {
    if bytes.len() >= MANIFEST_FOOTER_LEN && &bytes[bytes.len() - 4..] == LANCE_MAGIC {
        let footer = &bytes[bytes.len() - MANIFEST_FOOTER_LEN..];
        let manifest_pos = u64::from_le_bytes(footer[0..8].try_into().unwrap()) as usize;
        if manifest_pos + 4 > bytes.len() - MANIFEST_FOOTER_LEN {
            return Err(MigrateError::Source(
                "invalid Lance manifest: manifest_pos out of bounds".into(),
            ));
        }
        let msg_len =
            u32::from_le_bytes(bytes[manifest_pos..manifest_pos + 4].try_into().unwrap()) as usize;
        let msg_start = manifest_pos + 4;
        let msg_end = msg_start + msg_len;
        if msg_end > bytes.len() - MANIFEST_FOOTER_LEN {
            return Err(MigrateError::Source(
                "invalid Lance manifest: protobuf length out of bounds".into(),
            ));
        }
        let (mut manifest, index_section_pos) = decode_manifest_proto(&bytes[msg_start..msg_end])?;
        if manifest.version == 0 {
            manifest.version = expected_version;
        }
        if let Some(idx_pos) = index_section_pos {
            let idx_pos = idx_pos as usize;
            if idx_pos + 4 <= bytes.len() - MANIFEST_FOOTER_LEN {
                let idx_len =
                    u32::from_le_bytes(bytes[idx_pos..idx_pos + 4].try_into().unwrap()) as usize;
                let s = idx_pos + 4;
                let e = s + idx_len;
                if e <= bytes.len() - MANIFEST_FOOTER_LEN {
                    manifest.indices = decode_index_section_proto(&bytes[s..e])?;
                }
            }
        }
        return Ok(manifest);
    }

    // Fallback: JSON manifest format.
    if bytes.first().copied() == Some(b'{') {
        #[derive(Deserialize)]
        struct JsonManifest {
            #[serde(default)]
            version: u64,
            #[serde(default)]
            fragments: Vec<JsonFragment>,
        }
        #[derive(Deserialize)]
        struct JsonFragment {
            id: u64,
            #[serde(default)]
            files: Vec<String>,
            #[serde(default)]
            physical_rows: u64,
        }
        let jm: JsonManifest = serde_json::from_slice(bytes)
            .map_err(|e| MigrateError::Source(format!("parse JSON Lance manifest: {e}")))?;
        return Ok(LanceManifest {
            version: if jm.version == 0 {
                expected_version
            } else {
                jm.version
            },
            fields: Vec::new(),
            fragments: jm
                .fragments
                .into_iter()
                .map(|f| LanceFragmentDef {
                    id: f.id,
                    files: f
                        .files
                        .into_iter()
                        .map(|p| LanceDataFileDef {
                            path: p,
                            fields: Vec::new(),
                        })
                        .collect(),
                    deletion_file: None,
                    physical_rows: f.physical_rows,
                })
                .collect(),
            indices: Vec::new(),
        });
    }

    Err(MigrateError::Source(
        "unrecognized Lance manifest format (missing LANC magic footer)".into(),
    ))
}

struct ProtoReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ProtoReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.buf.len()
    }

    fn read_varint(&mut self) -> Result<u64, MigrateError> {
        let mut result = 0u64;
        let mut shift = 0u32;
        while self.pos < self.buf.len() {
            let byte = self.buf[self.pos];
            self.pos += 1;
            result |= ((byte & 0x7f) as u64) << shift;
            if byte & 0x80 == 0 {
                return Ok(result);
            }
            shift += 7;
            if shift >= 64 {
                return Err(MigrateError::Source("protobuf varint overflow".into()));
            }
        }
        Err(MigrateError::Source(
            "unexpected EOF in protobuf varint".into(),
        ))
    }

    fn read_tag(&mut self) -> Result<(u32, u8), MigrateError> {
        let tag = self.read_varint()?;
        Ok(((tag >> 3) as u32, (tag & 0x07) as u8))
    }

    fn read_bytes(&mut self) -> Result<&'a [u8], MigrateError> {
        let len = self.read_varint()? as usize;
        if self.pos + len > self.buf.len() {
            return Err(MigrateError::Source(
                "unexpected EOF in protobuf length-delimited field".into(),
            ));
        }
        let slice = &self.buf[self.pos..self.pos + len];
        self.pos += len;
        Ok(slice)
    }

    fn read_string(&mut self) -> Result<String, MigrateError> {
        let b = self.read_bytes()?;
        Ok(String::from_utf8_lossy(b).into_owned())
    }

    fn skip(&mut self, wire_type: u8) -> Result<(), MigrateError> {
        match wire_type {
            0 => {
                let _ = self.read_varint()?;
                Ok(())
            }
            1 => {
                if self.pos + 8 > self.buf.len() {
                    return Err(MigrateError::Source("unexpected EOF in fixed64".into()));
                }
                self.pos += 8;
                Ok(())
            }
            2 => {
                let _ = self.read_bytes()?;
                Ok(())
            }
            5 => {
                if self.pos + 4 > self.buf.len() {
                    return Err(MigrateError::Source("unexpected EOF in fixed32".into()));
                }
                self.pos += 4;
                Ok(())
            }
            other => Err(MigrateError::Source(format!(
                "unsupported protobuf wire type {other}"
            ))),
        }
    }
}

fn decode_manifest_proto(data: &[u8]) -> Result<(LanceManifest, Option<u64>), MigrateError> {
    let mut r = ProtoReader::new(data);
    let mut manifest = LanceManifest::default();
    let mut index_section = None;

    while !r.is_eof() {
        let (field_num, wire) = r.read_tag()?;
        match (field_num, wire) {
            (1, 2) => {
                let b = r.read_bytes()?;
                manifest.fields.push(decode_field_proto(b)?);
            }
            (2, 2) => {
                let b = r.read_bytes()?;
                manifest.fragments.push(decode_fragment_proto(b)?);
            }
            (3, 0) => manifest.version = r.read_varint()?,
            (4, 0) => index_section = Some(r.read_varint()?),
            _ => r.skip(wire)?,
        }
    }
    Ok((manifest, index_section))
}

fn decode_field_proto(data: &[u8]) -> Result<LanceFieldDef, MigrateError> {
    let mut r = ProtoReader::new(data);
    let mut id = 0i32;
    let mut parent_id = -1i32;
    let mut name = String::new();
    let mut logical_type = String::new();
    let mut nullable = true;
    let mut metadata = BTreeMap::new();

    while !r.is_eof() {
        let (field_num, wire) = r.read_tag()?;
        match (field_num, wire) {
            (2, 2) => name = r.read_string()?,
            (3, 0) => id = r.read_varint()? as i32,
            (4, 0) => parent_id = r.read_varint()? as i32,
            (5, 2) => logical_type = r.read_string()?,
            (6, 0) => nullable = r.read_varint()? != 0,
            (10, 2) => {
                let entry = r.read_bytes()?;
                let mut er = ProtoReader::new(entry);
                let mut k = String::new();
                let mut v = String::new();
                while !er.is_eof() {
                    let (fn_, w) = er.read_tag()?;
                    match (fn_, w) {
                        (1, 2) => k = er.read_string()?,
                        (2, 2) => v = er.read_string()?,
                        _ => er.skip(w)?,
                    }
                }
                if !k.is_empty() {
                    metadata.insert(k, v);
                }
            }
            _ => r.skip(wire)?,
        }
    }
    Ok(LanceFieldDef {
        id,
        parent_id,
        name,
        logical_type,
        nullable,
        metadata,
    })
}

fn decode_fragment_proto(data: &[u8]) -> Result<LanceFragmentDef, MigrateError> {
    let mut r = ProtoReader::new(data);
    let mut id = 0u64;
    let mut files = Vec::new();
    let mut deletion_file = None;
    let mut physical_rows = 0u64;

    while !r.is_eof() {
        let (field_num, wire) = r.read_tag()?;
        match (field_num, wire) {
            (1, 0) => id = r.read_varint()?,
            (2, 2) => {
                let b = r.read_bytes()?;
                files.push(decode_data_file_proto(b)?);
            }
            (3, 2) => {
                let b = r.read_bytes()?;
                deletion_file = Some(decode_deletion_file_proto(b)?);
            }
            (5, 0) => physical_rows = r.read_varint()?,
            _ => r.skip(wire)?,
        }
    }
    Ok(LanceFragmentDef {
        id,
        files,
        deletion_file,
        physical_rows,
    })
}

fn decode_data_file_proto(data: &[u8]) -> Result<LanceDataFileDef, MigrateError> {
    let mut r = ProtoReader::new(data);
    let mut path = String::new();
    let mut fields = Vec::new();

    while !r.is_eof() {
        let (field_num, wire) = r.read_tag()?;
        match (field_num, wire) {
            (1, 2) => path = r.read_string()?,
            (2, 0) => fields.push(r.read_varint()? as i32),
            (2, 2) => {
                let packed = r.read_bytes()?;
                let mut pr = ProtoReader::new(packed);
                while !pr.is_eof() {
                    fields.push(pr.read_varint()? as i32);
                }
            }
            _ => r.skip(wire)?,
        }
    }
    Ok(LanceDataFileDef { path, fields })
}

fn decode_deletion_file_proto(data: &[u8]) -> Result<LanceDeletionFileDef, MigrateError> {
    let mut r = ProtoReader::new(data);
    let mut file_type = 0i32;
    let mut read_version = 0u64;
    let mut id = 0u64;
    let mut num_deleted_rows = 0u64;

    while !r.is_eof() {
        let (field_num, wire) = r.read_tag()?;
        match (field_num, wire) {
            (1, 0) => file_type = r.read_varint()? as i32,
            (2, 0) => read_version = r.read_varint()?,
            (3, 0) => id = r.read_varint()?,
            (4, 0) => num_deleted_rows = r.read_varint()?,
            _ => r.skip(wire)?,
        }
    }
    Ok(LanceDeletionFileDef {
        file_type,
        read_version,
        id,
        num_deleted_rows,
    })
}

fn decode_index_section_proto(data: &[u8]) -> Result<Vec<LanceIndexDef>, MigrateError> {
    let mut r = ProtoReader::new(data);
    let mut out = Vec::new();
    while !r.is_eof() {
        let (field_num, wire) = r.read_tag()?;
        if field_num == 1 && wire == 2 {
            let b = r.read_bytes()?;
            out.push(decode_index_metadata_proto(b)?);
        } else {
            r.skip(wire)?;
        }
    }
    Ok(out)
}

fn decode_index_metadata_proto(data: &[u8]) -> Result<LanceIndexDef, MigrateError> {
    let mut r = ProtoReader::new(data);
    let mut name = String::new();
    let mut fields = Vec::new();
    let mut type_url = String::new();
    let mut details_raw = Vec::new();

    while !r.is_eof() {
        let (field_num, wire) = r.read_tag()?;
        match (field_num, wire) {
            (2, 0) => fields.push(r.read_varint()? as i32),
            (2, 2) => {
                let packed = r.read_bytes()?;
                let mut pr = ProtoReader::new(packed);
                while !pr.is_eof() {
                    fields.push(pr.read_varint()? as i32);
                }
            }
            (3, 2) => name = r.read_string()?,
            (5, 2) => {
                let any_bytes = r.read_bytes()?;
                let mut ar = ProtoReader::new(any_bytes);
                while !ar.is_eof() {
                    let (af, aw) = ar.read_tag()?;
                    match (af, aw) {
                        (1, 2) => type_url = ar.read_string()?,
                        (2, 2) => details_raw = ar.read_bytes()?.to_vec(),
                        _ => ar.skip(aw)?,
                    }
                }
            }
            _ => r.skip(wire)?,
        }
    }

    let lower_type = type_url.to_ascii_lowercase();
    let lower_name = name.to_ascii_lowercase();
    let details_text = String::from_utf8_lossy(&details_raw).to_ascii_lowercase();

    let is_fts = lower_type.contains("inverted")
        || lower_type.contains("fts")
        || lower_name.contains("fts")
        || lower_name.contains("inverted");
    let is_vector = lower_type.contains("vector")
        || lower_type.contains("ivf")
        || lower_type.contains("hnsw")
        || lower_name.contains("vector")
        || lower_name.contains("ivf")
        || lower_name.contains("hnsw");
    let metric = if details_text.contains("cosine") || lower_name.contains("cosine") {
        Some("cosine".to_string())
    } else if details_text.contains("dot") || lower_name.contains("dot") {
        Some("dot".to_string())
    } else if details_text.contains("l2") || lower_name.contains("l2") {
        Some("l2".to_string())
    } else {
        None
    };

    Ok(LanceIndexDef {
        name,
        fields,
        is_fts,
        is_vector,
        metric,
    })
}

// ---------------------------------------------------------------------------
// Lance logical schema -> Arrow Schema conversion
// ---------------------------------------------------------------------------

fn lance_fields_to_arrow_schema(fields: &[LanceFieldDef]) -> Result<SchemaRef, MigrateError> {
    let mut by_parent: HashMap<i32, Vec<&LanceFieldDef>> = HashMap::new();
    for f in fields {
        by_parent.entry(f.parent_id).or_default().push(f);
    }
    let roots = by_parent.get(&-1).cloned().unwrap_or_default();
    let mut arrow_fields = Vec::with_capacity(roots.len());
    for root in roots {
        arrow_fields.push(build_arrow_field(root, &by_parent)?);
    }
    Ok(Arc::new(ArrowSchema::new(arrow_fields)))
}

fn build_arrow_field(
    f: &LanceFieldDef,
    by_parent: &HashMap<i32, Vec<&LanceFieldDef>>,
) -> Result<ArrowField, MigrateError> {
    let children = by_parent.get(&f.id).cloned().unwrap_or_default();
    let dt = parse_lance_logical_type(&f.logical_type, &children, by_parent)?;
    let mut af = ArrowField::new(&f.name, dt, f.nullable);
    if !f.metadata.is_empty() {
        af = af.with_metadata(
            f.metadata
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        );
    }
    Ok(af)
}

fn parse_lance_logical_type(
    lt: &str,
    children: &[&LanceFieldDef],
    by_parent: &HashMap<i32, Vec<&LanceFieldDef>>,
) -> Result<DataType, MigrateError> {
    let t = lt.trim();
    if let Some(dim_str) = t.strip_prefix("fixed_size_list:") {
        let dim: i32 = dim_str.parse().map_err(|_| {
            MigrateError::Source(format!("invalid Lance fixed_size_list dimension: {t:?}"))
        })?;
        let child = children.first().ok_or_else(|| {
            MigrateError::Source(format!("Lance {t:?} field missing child item definition"))
        })?;
        let child_field = build_arrow_field(child, by_parent)?;
        return Ok(DataType::FixedSizeList(Arc::new(child_field), dim));
    }

    match t {
        "string" | "utf8" => Ok(DataType::Utf8),
        "large_string" | "large_utf8" => Ok(DataType::LargeUtf8),
        "bool" | "boolean" => Ok(DataType::Boolean),
        "int8" => Ok(DataType::Int8),
        "int16" => Ok(DataType::Int16),
        "int32" => Ok(DataType::Int32),
        "int64" => Ok(DataType::Int64),
        "uint8" => Ok(DataType::UInt8),
        "uint16" => Ok(DataType::UInt16),
        "uint32" => Ok(DataType::UInt32),
        "uint64" => Ok(DataType::UInt64),
        "halffloat" | "float16" => Ok(DataType::Float16),
        "float" | "float32" => Ok(DataType::Float32),
        "double" | "float64" => Ok(DataType::Float64),
        "date32:day" | "date32" => Ok(DataType::Date32),
        "date64:ms" | "date64" => Ok(DataType::Date64),
        "list" | "list.struct" => {
            let child = children.first().ok_or_else(|| {
                MigrateError::Source("Lance list field missing child item definition".into())
            })?;
            Ok(DataType::List(Arc::new(build_arrow_field(
                child, by_parent,
            )?)))
        }
        "large_list" => {
            let child = children.first().ok_or_else(|| {
                MigrateError::Source("Lance large_list field missing child item definition".into())
            })?;
            Ok(DataType::LargeList(Arc::new(build_arrow_field(
                child, by_parent,
            )?)))
        }
        "struct" => {
            let mut sub = Vec::with_capacity(children.len());
            for c in children {
                sub.push(build_arrow_field(c, by_parent)?);
            }
            Ok(DataType::Struct(Fields::from(sub)))
        }
        other if other.starts_with("timestamp:") => {
            let rest = other.strip_prefix("timestamp:").unwrap_or("us");
            let mut parts = rest.splitn(2, ':');
            let unit = match parts.next().unwrap_or("us") {
                "s" => TimeUnit::Second,
                "ms" => TimeUnit::Millisecond,
                "us" => TimeUnit::Microsecond,
                "ns" => TimeUnit::Nanosecond,
                _ => TimeUnit::Microsecond,
            };
            let tz = parts.next().filter(|s| !s.is_empty()).map(Arc::<str>::from);
            Ok(DataType::Timestamp(unit, tz))
        }
        other => Err(MigrateError::Source(format!(
            "unsupported Lance logical_type {other:?}"
        ))),
    }
}

// ---------------------------------------------------------------------------
// Fragment loading: Lance v2 binary, Arrow IPC, Parquet, and deletion vectors
// ---------------------------------------------------------------------------

fn load_deleted_rows(
    storage: &StorageSource,
    objects: &HashMap<String, ResolvedObject>,
    frag_id: u64,
    del: Option<&LanceDeletionFileDef>,
) -> Result<HashSet<u64>, MigrateError> {
    let Some(del) = del else {
        return Ok(HashSet::new());
    };
    if del.num_deleted_rows == 0 {
        return Ok(HashSet::new());
    }
    let ext = if del.file_type == 1 { "bin" } else { "arrow" };
    let rel = format!("_deletions/{frag_id}-{}-{}.{ext}", del.read_version, del.id);
    let Some(obj) = objects.get(&rel) else {
        return Err(MigrateError::Source(format!(
            "missing Lance deletion file {rel:?}"
        )));
    };
    let bytes = storage.read_bytes(obj)?;
    let mut deleted = HashSet::new();

    if ext == "arrow" {
        let batches = decode_arrow_ipc(&bytes, &obj.uri)?;
        for batch in batches {
            if batch.num_columns() == 0 {
                continue;
            }
            let col = batch.column(0);
            for row in 0..batch.num_rows() {
                if col.is_null(row) {
                    continue;
                }
                let idx = match col.data_type() {
                    DataType::UInt32 => col.as_primitive::<UInt32Type>().value(row) as u64,
                    DataType::Int32 => col.as_primitive::<Int32Type>().value(row) as u64,
                    DataType::UInt64 => col.as_primitive::<UInt64Type>().value(row),
                    DataType::Int64 => col.as_primitive::<Int64Type>().value(row) as u64,
                    _ => continue,
                };
                deleted.insert(idx);
            }
        }
    } else {
        // Simple 4-byte LE row-index list fallback for binary deletion files.
        for chunk in bytes.as_chunks::<4>().0 {
            deleted.insert(u32::from_le_bytes(*chunk) as u64);
        }
    }

    Ok(deleted)
}

fn load_fragment_batches(
    storage: &StorageSource,
    objects: &HashMap<String, ResolvedObject>,
    frag: &LanceFragmentDef,
    manifest_schema: Option<&SchemaRef>,
) -> Result<Vec<RecordBatch>, MigrateError> {
    if frag.files.is_empty() {
        return Ok(Vec::new());
    }
    if frag.files.len() == 1 {
        let df = &frag.files[0];
        let obj = find_data_object(objects, &df.path).ok_or_else(|| {
            MigrateError::Source(format!("missing Lance fragment data file {:?}", df.path))
        })?;
        let bytes = storage.read_bytes(obj)?;
        return decode_data_file(&bytes, manifest_schema, &obj.uri);
    }

    // Multiple data files in one fragment (column-split or appended schema):
    // decode each file and combine columns horizontally when row counts align.
    let mut file_batches: Vec<Vec<RecordBatch>> = Vec::with_capacity(frag.files.len());
    for df in &frag.files {
        let obj = find_data_object(objects, &df.path).ok_or_else(|| {
            MigrateError::Source(format!("missing Lance fragment data file {:?}", df.path))
        })?;
        let bytes = storage.read_bytes(obj)?;
        file_batches.push(decode_data_file(&bytes, manifest_schema, &obj.uri)?);
    }
    if file_batches.iter().all(|b| b.len() == 1) {
        let num_rows = file_batches[0][0].num_rows();
        if file_batches.iter().all(|b| b[0].num_rows() == num_rows) {
            let mut fields = Vec::new();
            let mut cols = Vec::new();
            for bs in file_batches {
                let batch = &bs[0];
                for (f, c) in batch.schema().fields().iter().zip(batch.columns().iter()) {
                    fields.push(Arc::clone(f));
                    cols.push(Arc::clone(c));
                }
            }
            let merged = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), cols)
                .map_err(|e| MigrateError::Source(format!("merge fragment columns: {e}")))?;
            return Ok(vec![merged]);
        }
    }
    Ok(file_batches.into_iter().flatten().collect())
}

fn decode_data_file(
    bytes: &Bytes,
    schema_hint: Option<&SchemaRef>,
    uri: &str,
) -> Result<Vec<RecordBatch>, MigrateError> {
    // 1. Arrow IPC File ("ARROW1")
    if bytes.len() >= 6 && &bytes[0..6] == b"ARROW1" {
        return decode_arrow_ipc(bytes, uri);
    }
    // 2. Parquet ("PAR1")
    if bytes.len() >= 8 && &bytes[0..4] == b"PAR1" && &bytes[bytes.len() - 4..] == b"PAR1" {
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
            .map_err(|e| MigrateError::Source(format!("open Parquet fragment {uri}: {e}")))?;
        let reader = builder
            .with_batch_size(1024)
            .build()
            .map_err(|e| MigrateError::Source(format!("build Parquet reader {uri}: {e}")))?;
        let mut out = Vec::new();
        for b in reader {
            out.push(
                b.map_err(|e| MigrateError::Source(format!("read Parquet batch {uri}: {e}")))?,
            );
        }
        return Ok(out);
    }
    // 3. Native Lance v2 binary file (40-byte footer ending with "LANC")
    if bytes.len() >= LANCE_V2_FOOTER_LEN && &bytes[bytes.len() - 4..] == LANCE_MAGIC {
        return decode_lance_v2_file(bytes, schema_hint, uri);
    }
    // 4. Fallback: Arrow IPC Stream
    decode_arrow_ipc(bytes, uri)
}

fn decode_arrow_ipc(bytes: &[u8], uri: &str) -> Result<Vec<RecordBatch>, MigrateError> {
    if let Ok(reader) = IpcFileReader::try_new(Cursor::new(bytes), None) {
        let mut out = Vec::new();
        for b in reader {
            out.push(b.map_err(|e| MigrateError::Source(format!("read Arrow IPC {uri}: {e}")))?);
        }
        return Ok(out);
    }
    let reader = IpcStreamReader::try_new(Cursor::new(bytes), None)
        .map_err(|e| MigrateError::Source(format!("open Arrow IPC {uri}: {e}")))?;
    let mut out = Vec::new();
    for b in reader {
        out.push(b.map_err(|e| MigrateError::Source(format!("read Arrow stream {uri}: {e}")))?);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Native Lance v2 data file reader (flat / plain Arrow buffer pages)
// ---------------------------------------------------------------------------

struct LanceV2Page {
    buffer_offsets: Vec<u64>,
    buffer_sizes: Vec<u64>,
    length: u64,
}

fn decode_lance_v2_file(
    bytes: &Bytes,
    schema_hint: Option<&SchemaRef>,
    uri: &str,
) -> Result<Vec<RecordBatch>, MigrateError> {
    let footer = &bytes[bytes.len() - LANCE_V2_FOOTER_LEN..];
    let _col_meta_start = u64::from_le_bytes(footer[0..8].try_into().unwrap()) as usize;
    let col_meta_offsets_start = u64::from_le_bytes(footer[8..16].try_into().unwrap()) as usize;
    let global_buff_offsets_start = u64::from_le_bytes(footer[16..24].try_into().unwrap()) as usize;
    let num_global_buffers = u32::from_le_bytes(footer[24..28].try_into().unwrap()) as usize;
    let num_columns = u32::from_le_bytes(footer[28..32].try_into().unwrap()) as usize;

    let mut file_schema: Option<SchemaRef> = None;
    let mut file_rows: Option<usize> = None;

    // Global buffer 0 holds protobuf FileDescriptor { schema (1), length (2) }.
    if num_global_buffers > 0 && global_buff_offsets_start + 16 <= bytes.len() - LANCE_V2_FOOTER_LEN
    {
        let gb_pos = u64::from_le_bytes(
            bytes[global_buff_offsets_start..global_buff_offsets_start + 8]
                .try_into()
                .unwrap(),
        ) as usize;
        let gb_len = u64::from_le_bytes(
            bytes[global_buff_offsets_start + 8..global_buff_offsets_start + 16]
                .try_into()
                .unwrap(),
        ) as usize;
        if gb_pos + gb_len <= bytes.len() {
            let (fields, len) = decode_file_descriptor_proto(&bytes[gb_pos..gb_pos + gb_len])?;
            if !fields.is_empty() {
                file_schema = Some(lance_fields_to_arrow_schema(&fields)?);
            }
            if len > 0 {
                file_rows = Some(len as usize);
            }
        }
    }

    let schema = file_schema
        .or_else(|| schema_hint.cloned())
        .ok_or_else(|| {
            MigrateError::Source(format!(
                "Lance v2 file {uri} has no FileDescriptor schema and no manifest schema"
            ))
        })?;

    if col_meta_offsets_start + num_columns * 16 > bytes.len() - LANCE_V2_FOOTER_LEN {
        return Err(MigrateError::Source(format!(
            "Lance v2 file {uri}: column metadata offset table out of bounds"
        )));
    }

    let mut col_pages: Vec<Vec<LanceV2Page>> = Vec::with_capacity(num_columns);
    for c in 0..num_columns {
        let entry_off = col_meta_offsets_start + c * 16;
        let pos = u64::from_le_bytes(bytes[entry_off..entry_off + 8].try_into().unwrap()) as usize;
        let len =
            u64::from_le_bytes(bytes[entry_off + 8..entry_off + 16].try_into().unwrap()) as usize;
        if pos + len > bytes.len() {
            return Err(MigrateError::Source(format!(
                "Lance v2 file {uri}: column {c} metadata out of bounds"
            )));
        }
        col_pages.push(decode_column_metadata_proto(&bytes[pos..pos + len])?);
    }

    let mut col_cursor = 0usize;
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let arr = decode_lance_v2_field(
            bytes,
            field.data_type(),
            &col_pages,
            &mut col_cursor,
            file_rows,
            uri,
        )?;
        arrays.push(arr);
    }

    let batch = RecordBatch::try_new(schema, arrays)
        .map_err(|e| MigrateError::Source(format!("assemble RecordBatch from {uri}: {e}")))?;
    Ok(vec![batch])
}

fn decode_file_descriptor_proto(data: &[u8]) -> Result<(Vec<LanceFieldDef>, u64), MigrateError> {
    let mut r = ProtoReader::new(data);
    let mut fields = Vec::new();
    let mut length = 0u64;
    while !r.is_eof() {
        let (field_num, wire) = r.read_tag()?;
        match (field_num, wire) {
            (1, 2) => {
                let schema_bytes = r.read_bytes()?;
                let mut sr = ProtoReader::new(schema_bytes);
                while !sr.is_eof() {
                    let (sf, sw) = sr.read_tag()?;
                    if sf == 1 && sw == 2 {
                        fields.push(decode_field_proto(sr.read_bytes()?)?);
                    } else {
                        sr.skip(sw)?;
                    }
                }
            }
            (2, 0) => length = r.read_varint()?,
            _ => r.skip(wire)?,
        }
    }
    Ok((fields, length))
}

fn decode_column_metadata_proto(data: &[u8]) -> Result<Vec<LanceV2Page>, MigrateError> {
    let mut r = ProtoReader::new(data);
    let mut pages = Vec::new();
    while !r.is_eof() {
        let (field_num, wire) = r.read_tag()?;
        if field_num == 2 && wire == 2 {
            let pb = r.read_bytes()?;
            pages.push(decode_page_proto(pb)?);
        } else {
            r.skip(wire)?;
        }
    }
    Ok(pages)
}

fn decode_page_proto(data: &[u8]) -> Result<LanceV2Page, MigrateError> {
    let mut r = ProtoReader::new(data);
    let mut buffer_offsets = Vec::new();
    let mut buffer_sizes = Vec::new();
    let mut length = 0u64;
    while !r.is_eof() {
        let (field_num, wire) = r.read_tag()?;
        match (field_num, wire) {
            (1, 0) => buffer_offsets.push(r.read_varint()?),
            (1, 2) => {
                let packed = r.read_bytes()?;
                let mut pr = ProtoReader::new(packed);
                while !pr.is_eof() {
                    buffer_offsets.push(pr.read_varint()?);
                }
            }
            (2, 0) => buffer_sizes.push(r.read_varint()?),
            (2, 2) => {
                let packed = r.read_bytes()?;
                let mut pr = ProtoReader::new(packed);
                while !pr.is_eof() {
                    buffer_sizes.push(pr.read_varint()?);
                }
            }
            (3, 0) => length = r.read_varint()?,
            _ => r.skip(wire)?,
        }
    }
    Ok(LanceV2Page {
        buffer_offsets,
        buffer_sizes,
        length,
    })
}

fn read_page_buf<'a>(
    bytes: &'a [u8],
    page: &LanceV2Page,
    idx: usize,
    uri: &str,
) -> Result<&'a [u8], MigrateError> {
    let off = *page.buffer_offsets.get(idx).ok_or_else(|| {
        MigrateError::Source(format!("Lance v2 {uri}: missing buffer offset {idx}"))
    })? as usize;
    let sz =
        *page.buffer_sizes.get(idx).ok_or_else(|| {
            MigrateError::Source(format!("Lance v2 {uri}: missing buffer size {idx}"))
        })? as usize;
    if off + sz > bytes.len() {
        return Err(MigrateError::Source(format!(
            "Lance v2 {uri}: buffer {idx} ({off}..{}) out of bounds",
            off + sz
        )));
    }
    Ok(&bytes[off..off + sz])
}

fn decode_lance_v2_field(
    bytes: &Bytes,
    dt: &DataType,
    col_pages: &[Vec<LanceV2Page>],
    col_cursor: &mut usize,
    row_count_hint: Option<usize>,
    uri: &str,
) -> Result<ArrayRef, MigrateError> {
    if let DataType::Struct(fields) = dt {
        let mut child_arrays = Vec::with_capacity(fields.len());
        for child in fields {
            child_arrays.push(decode_lance_v2_field(
                bytes,
                child.data_type(),
                col_pages,
                col_cursor,
                row_count_hint,
                uri,
            )?);
        }
        return Ok(Arc::new(
            StructArray::try_new(fields.clone(), child_arrays, None)
                .map_err(|e| MigrateError::Source(format!("build StructArray in {uri}: {e}")))?,
        ));
    }

    let pages = col_pages.get(*col_cursor).ok_or_else(|| {
        MigrateError::Source(format!(
            "Lance v2 {uri}: missing column {} for type {dt:?}",
            *col_cursor
        ))
    })?;
    *col_cursor += 1;

    let page = pages
        .first()
        .ok_or_else(|| MigrateError::Source(format!("Lance v2 {uri}: column has no pages")))?;
    let n = if page.length > 0 {
        page.length as usize
    } else {
        row_count_hint.unwrap_or(0)
    };

    match dt {
        DataType::Int8 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<i8> = raw.iter().take(n).map(|&b| b as i8).collect();
            Ok(Arc::new(Int8Array::from(vals)))
        }
        DataType::Int16 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<i16> = raw
                .as_chunks::<2>()
                .0
                .iter()
                .take(n)
                .map(|c| i16::from_le_bytes(*c))
                .collect();
            Ok(Arc::new(Int16Array::from(vals)))
        }
        DataType::Int32 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<i32> = raw
                .as_chunks::<4>()
                .0
                .iter()
                .take(n)
                .map(|c| i32::from_le_bytes(*c))
                .collect();
            Ok(Arc::new(Int32Array::from(vals)))
        }
        DataType::Int64 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<i64> = raw
                .as_chunks::<8>()
                .0
                .iter()
                .take(n)
                .map(|c| i64::from_le_bytes(*c))
                .collect();
            Ok(Arc::new(Int64Array::from(vals)))
        }
        DataType::UInt8 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            Ok(Arc::new(UInt8Array::from(raw[..n.min(raw.len())].to_vec())))
        }
        DataType::UInt16 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<u16> = raw
                .as_chunks::<2>()
                .0
                .iter()
                .take(n)
                .map(|c| u16::from_le_bytes(*c))
                .collect();
            Ok(Arc::new(UInt16Array::from(vals)))
        }
        DataType::UInt32 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<u32> = raw
                .as_chunks::<4>()
                .0
                .iter()
                .take(n)
                .map(|c| u32::from_le_bytes(*c))
                .collect();
            Ok(Arc::new(UInt32Array::from(vals)))
        }
        DataType::UInt64 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<u64> = raw
                .as_chunks::<8>()
                .0
                .iter()
                .take(n)
                .map(|c| u64::from_le_bytes(*c))
                .collect();
            Ok(Arc::new(UInt64Array::from(vals)))
        }
        DataType::Float16 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<<Float16Type as arrow_array::ArrowPrimitiveType>::Native> = raw
                .as_chunks::<2>()
                .0
                .iter()
                .take(n)
                .map(|c| {
                    <Float16Type as arrow_array::ArrowPrimitiveType>::Native::from_le_bytes(*c)
                })
                .collect();
            Ok(Arc::new(Float16Array::from(vals)))
        }
        DataType::Float32 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<f32> = raw
                .as_chunks::<4>()
                .0
                .iter()
                .take(n)
                .map(|c| f32::from_le_bytes(*c))
                .collect();
            Ok(Arc::new(Float32Array::from(vals)))
        }
        DataType::Float64 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<f64> = raw
                .as_chunks::<8>()
                .0
                .iter()
                .take(n)
                .map(|c| f64::from_le_bytes(*c))
                .collect();
            Ok(Arc::new(Float64Array::from(vals)))
        }
        DataType::Boolean => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let bb = BooleanBuffer::new(Buffer::from(raw), 0, n);
            Ok(Arc::new(BooleanArray::new(bb, None)))
        }
        DataType::Date32 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<i32> = raw
                .as_chunks::<4>()
                .0
                .iter()
                .take(n)
                .map(|c| i32::from_le_bytes(*c))
                .collect();
            Ok(Arc::new(Date32Array::from(vals)))
        }
        DataType::Date64 => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<i64> = raw
                .as_chunks::<8>()
                .0
                .iter()
                .take(n)
                .map(|c| i64::from_le_bytes(*c))
                .collect();
            Ok(Arc::new(Date64Array::from(vals)))
        }
        DataType::Timestamp(unit, tz) => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let vals: Vec<i64> = raw
                .as_chunks::<8>()
                .0
                .iter()
                .take(n)
                .map(|c| i64::from_le_bytes(*c))
                .collect();
            let arr: ArrayRef = match unit {
                TimeUnit::Second => {
                    Arc::new(TimestampSecondArray::from(vals).with_timezone_opt(tz.clone()))
                }
                TimeUnit::Millisecond => {
                    Arc::new(TimestampMillisecondArray::from(vals).with_timezone_opt(tz.clone()))
                }
                TimeUnit::Microsecond => {
                    Arc::new(TimestampMicrosecondArray::from(vals).with_timezone_opt(tz.clone()))
                }
                TimeUnit::Nanosecond => {
                    Arc::new(TimestampNanosecondArray::from(vals).with_timezone_opt(tz.clone()))
                }
            };
            Ok(arr)
        }
        DataType::Utf8 => {
            let offsets_raw = read_page_buf(bytes, page, 0, uri)?;
            let data_raw = read_page_buf(bytes, page, 1, uri)?;
            let offsets: Vec<i32> = offsets_raw
                .as_chunks::<4>()
                .0
                .iter()
                .take(n + 1)
                .map(|c| i32::from_le_bytes(*c))
                .collect();
            let ob = OffsetBuffer::new(ScalarBuffer::from(offsets));
            let nulls = if page.buffer_offsets.len() > 2 {
                let nb = read_page_buf(bytes, page, 2, uri)?;
                Some(NullBuffer::new(BooleanBuffer::new(Buffer::from(nb), 0, n)))
            } else {
                None
            };
            Ok(Arc::new(
                StringArray::try_new(ob, Buffer::from(data_raw), nulls)
                    .map_err(|e| MigrateError::Source(format!("decode Utf8 in {uri}: {e}")))?,
            ))
        }
        DataType::LargeUtf8 => {
            let offsets_raw = read_page_buf(bytes, page, 0, uri)?;
            let data_raw = read_page_buf(bytes, page, 1, uri)?;
            let offsets: Vec<i64> = offsets_raw
                .as_chunks::<8>()
                .0
                .iter()
                .take(n + 1)
                .map(|c| i64::from_le_bytes(*c))
                .collect();
            let ob = OffsetBuffer::new(ScalarBuffer::from(offsets));
            Ok(Arc::new(
                LargeStringArray::try_new(ob, Buffer::from(data_raw), None)
                    .map_err(|e| MigrateError::Source(format!("decode LargeUtf8 in {uri}: {e}")))?,
            ))
        }
        DataType::FixedSizeList(inner, dim) => {
            let raw = read_page_buf(bytes, page, 0, uri)?;
            let total = n * (*dim as usize);
            let child: ArrayRef = match inner.data_type() {
                DataType::Float32 => {
                    let vals: Vec<f32> = raw
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .take(total)
                        .map(|c| f32::from_le_bytes(*c))
                        .collect();
                    Arc::new(Float32Array::from(vals))
                }
                DataType::Float16 => {
                    let vals: Vec<<Float16Type as arrow_array::ArrowPrimitiveType>::Native> = raw
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .take(total)
                        .map(|c| {
                            <Float16Type as arrow_array::ArrowPrimitiveType>::Native::from_le_bytes(
                                *c,
                            )
                        })
                        .collect();
                    Arc::new(Float16Array::from(vals))
                }
                DataType::Float64 => {
                    let vals: Vec<f64> = raw
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .take(total)
                        .map(|c| f64::from_le_bytes(*c))
                        .collect();
                    Arc::new(Float64Array::from(vals))
                }
                other => {
                    return Err(MigrateError::Source(format!(
                        "unsupported FixedSizeList inner type {other:?} in Lance v2 {uri}"
                    )))
                }
            };
            Ok(Arc::new(
                FixedSizeListArray::try_new(Arc::clone(inner), *dim, child, None).map_err(|e| {
                    MigrateError::Source(format!("decode FixedSizeList in {uri}: {e}"))
                })?,
            ))
        }
        other => Err(MigrateError::Source(format!(
            "unsupported Lance v2 column type {other:?} in {uri}"
        ))),
    }
}

// ---------------------------------------------------------------------------
// Schema inference & Arrow -> Kosha document conversion
// ---------------------------------------------------------------------------

fn extract_fts_column_names(
    schema: Option<&ArrowSchema>,
    manifest_fields: &[LanceFieldDef],
    indices: &[LanceIndexDef],
) -> BTreeSet<String> {
    let mut id_to_name: HashMap<i32, String> = HashMap::new();
    for f in manifest_fields {
        id_to_name.insert(f.id, f.name.clone());
    }
    let mut out = BTreeSet::new();
    for idx in indices {
        if idx.is_fts {
            for fid in &idx.fields {
                if let Some(name) = id_to_name.get(fid) {
                    out.insert(name.clone());
                } else if let Some(s) = schema {
                    if let Some(af) = s.fields().get(*fid as usize) {
                        out.insert(af.name().clone());
                    }
                }
            }
        }
    }
    out
}

fn extract_vector_metrics(
    schema: &ArrowSchema,
    manifest_fields: &[LanceFieldDef],
    indices: &[LanceIndexDef],
) -> HashMap<String, String> {
    let mut id_to_name: HashMap<i32, String> = HashMap::new();
    for f in manifest_fields {
        id_to_name.insert(f.id, f.name.clone());
    }
    let mut out = HashMap::new();
    for idx in indices {
        if idx.is_vector {
            if let Some(metric) = &idx.metric {
                for fid in &idx.fields {
                    if let Some(name) = id_to_name.get(fid) {
                        out.insert(name.clone(), metric.clone());
                    } else if let Some(af) = schema.fields().get(*fid as usize) {
                        out.insert(af.name().clone(), metric.clone());
                    }
                }
            }
        }
    }
    out
}

fn infer_lancedb_schema(
    arrow_schema: &ArrowSchema,
    manifest_fields: &[LanceFieldDef],
    indices: &[LanceIndexDef],
    cfg: &LanceDbConfig,
    mapping: &FieldMappingConfig,
) -> (Vec<FieldMappingInfo>, NamespaceSchema, Vec<String>) {
    let mut fields_info = Vec::new();
    let mut schema = mapping.explicit_schema.clone().unwrap_or_default();
    let mut warnings = Vec::new();

    let id_col = mapping.id_col();
    if arrow_schema.index_of(id_col).is_err() && arrow_schema.index_of("_rowid").is_err() {
        warnings.push(format!(
            "ID column {id_col:?} not found in Lance table; falling back to deterministic Lance _rowid"
        ));
    }

    let fts_cols = extract_fts_column_names(Some(arrow_schema), manifest_fields, indices);
    let has_fts_index = !fts_cols.is_empty();
    let vec_metrics = extract_vector_metrics(arrow_schema, manifest_fields, indices);

    for field in arrow_schema.fields() {
        let src_name = field.name();
        if src_name == "_rowid" || !mapping.should_include(src_name) {
            continue;
        }
        let target_name = mapping.target_name(src_name).to_string();

        // Recursively flatten Struct columns when `StructMode::Flatten` is active.
        if cfg.struct_mode == StructMode::Flatten {
            if let DataType::Struct(sub_fields) = field.data_type() {
                collect_flattened_struct_schema(
                    src_name,
                    &target_name,
                    sub_fields,
                    mapping,
                    &mut fields_info,
                    &mut schema,
                    &mut warnings,
                );
                continue;
            }
        }

        let (mut inferred_type, vector_dim, mut note) = arrow_type_to_kosha(field.data_type());
        if matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) && has_fts_index
        {
            if fts_cols.contains(src_name) {
                inferred_type = FieldType::Text;
                note = Some("FTS-indexed in LanceDB".into());
            } else {
                inferred_type = FieldType::Keyword;
                note = Some("non-FTS string mapped to Keyword".into());
            }
        }

        let kosha_type = mapping
            .explicit_type(src_name, &target_name)
            .unwrap_or(inferred_type);

        if kosha_type == FieldType::Vector {
            if let Some(dim) = vector_dim {
                schema.vector_dims.insert(target_name.clone(), dim as u32);
            }
            let metric = cfg
                .metric
                .clone()
                .or_else(|| {
                    mapping
                        .vector_fields
                        .get(src_name)
                        .or_else(|| mapping.vector_fields.get(&target_name))
                        .and_then(|m| m.clone())
                })
                .or_else(|| vec_metrics.get(src_name).cloned())
                .unwrap_or_else(|| "cosine".to_string());
            let metric_lower = metric.to_ascii_lowercase();
            note = Some(format!("metric={metric_lower}"));
            if metric_lower != "cosine" {
                warnings.push(format!(
                    "vector column {src_name:?} uses metric={metric_lower}; Kosha's vector index uses cosine similarity (unit-normalize vectors if migrating from dot/l2)"
                ));
            }
        } else if let Some(n) = &note {
            if !n.contains("FTS-indexed") && !n.contains("non-FTS string") {
                warnings.push(format!("field {src_name:?}: {n}"));
            }
        }

        schema
            .fields
            .entry(target_name.clone())
            .or_insert_with(|| field_schema_for(kosha_type));

        fields_info.push(FieldMappingInfo {
            source_name: src_name.clone(),
            target_name,
            source_type: format!("{:?}", field.data_type()),
            kosha_type,
            vector_dim: (kosha_type == FieldType::Vector)
                .then_some(vector_dim)
                .flatten(),
            note,
        });
    }

    (fields_info, schema, warnings)
}

fn collect_flattened_struct_schema(
    src_prefix: &str,
    target_prefix: &str,
    sub_fields: &Fields,
    mapping: &FieldMappingConfig,
    fields_info: &mut Vec<FieldMappingInfo>,
    schema: &mut NamespaceSchema,
    warnings: &mut Vec<String>,
) {
    for sub in sub_fields {
        let src_path = format!("{src_prefix}.{}", sub.name());
        let target_path = format!("{target_prefix}.{}", sub.name());
        if let DataType::Struct(nested) = sub.data_type() {
            collect_flattened_struct_schema(
                &src_path,
                &target_path,
                nested,
                mapping,
                fields_info,
                schema,
                warnings,
            );
            continue;
        }
        let (inferred_type, vector_dim, note) = arrow_type_to_kosha(sub.data_type());
        let kosha_type = mapping
            .explicit_type(&src_path, &target_path)
            .unwrap_or(inferred_type);
        if let Some(dim) = vector_dim {
            if kosha_type == FieldType::Vector {
                schema.vector_dims.insert(target_path.clone(), dim as u32);
            }
        }
        if let Some(n) = &note {
            warnings.push(format!("field {src_path:?}: {n}"));
        }
        schema
            .fields
            .entry(target_path.clone())
            .or_insert_with(|| field_schema_for(kosha_type));
        fields_info.push(FieldMappingInfo {
            source_name: src_path,
            target_name: target_path,
            source_type: format!("{:?}", sub.data_type()),
            kosha_type,
            vector_dim: (kosha_type == FieldType::Vector)
                .then_some(vector_dim)
                .flatten(),
            note,
        });
    }
}

#[allow(clippy::too_many_arguments)]
fn stream_lance_batches(
    batches: &[RecordBatch],
    fragment_id: u64,
    start_physical_row: u64,
    deleted_rows: &HashSet<u64>,
    fts_cols: &BTreeSet<String>,
    has_fts_index: bool,
    cfg: &LanceDbConfig,
    mapping: &FieldMappingConfig,
    resume_after_offset: u64,
    on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
) -> Result<PartitionReadSummary, MigrateError> {
    let mut summary = PartitionReadSummary::default();
    let mut physical_row = 0u64;
    let mut emitted_offset = 0u64;

    for batch in batches {
        let schema = batch.schema();
        let id_col_idx = schema
            .index_of(mapping.id_col())
            .ok()
            .or_else(|| schema.index_of("_rowid").ok());

        let mut col_specs: Vec<(usize, String, FieldType)> = Vec::new();
        for (idx, field) in schema.fields().iter().enumerate() {
            let src = field.name();
            if src == "_rowid" || !mapping.should_include(src) {
                continue;
            }
            let target = mapping.target_name(src).to_string();
            let (mut inferred, _, _) = arrow_type_to_kosha(field.data_type());
            if matches!(
                field.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) && has_fts_index
            {
                inferred = if fts_cols.contains(src) {
                    FieldType::Text
                } else {
                    FieldType::Keyword
                };
            }
            let ft = mapping.explicit_type(src, &target).unwrap_or(inferred);
            col_specs.push((idx, target, ft));
        }

        for row in 0..batch.num_rows() {
            let cur_phys = physical_row;
            physical_row += 1;
            if cur_phys < start_physical_row || deleted_rows.contains(&cur_phys) {
                continue;
            }
            emitted_offset += 1;
            if emitted_offset <= resume_after_offset {
                continue;
            }
            let deterministic_rowid = (fragment_id << 32) | cur_phys;
            let record = extract_lance_row(
                batch,
                row,
                id_col_idx,
                &col_specs,
                deterministic_rowid,
                cfg.struct_mode,
                mapping,
            );
            if record.is_ok() {
                summary.rows_read += 1;
            } else {
                summary.rows_failed += 1;
            }
            summary.last_offset = emitted_offset;
            let keep_going = on_record(emitted_offset, record)?;
            if !keep_going {
                return Ok(summary);
            }
        }
    }

    Ok(summary)
}

fn extract_lance_row(
    batch: &RecordBatch,
    row: usize,
    id_col_idx: Option<usize>,
    col_specs: &[(usize, String, FieldType)],
    deterministic_rowid: u64,
    struct_mode: StructMode,
    mapping: &FieldMappingConfig,
) -> Result<Document, RecordError> {
    let doc_id = match id_col_idx {
        Some(idx) => {
            let col = batch.column(idx);
            if col.is_null(row) {
                deterministic_rowid.to_string()
            } else {
                arrow_scalar_to_string(col, row).ok_or_else(|| {
                    RecordError::new(
                        None,
                        format!(
                            "row {deterministic_rowid} ID column type {:?} not convertible to string",
                            col.data_type()
                        ),
                        None,
                    )
                })?
            }
        }
        None => deterministic_rowid.to_string(),
    };

    let mut fields = Vec::with_capacity(col_specs.len());
    for (col_idx, target_name, target_type) in col_specs {
        let col = batch.column(*col_idx);
        if col.is_null(row) {
            continue;
        }
        match arrow_cell_to_fields(col, row, target_name, *target_type, struct_mode, mapping) {
            Ok(fs) => fields.extend(fs),
            Err(reason) => {
                return Err(RecordError::new(Some(doc_id), reason, None));
            }
        }
    }

    Ok(Document {
        id: DocumentId(doc_id),
        fields,
    })
}

fn arrow_cell_to_fields(
    col: &ArrayRef,
    row: usize,
    name: &str,
    target_type: FieldType,
    struct_mode: StructMode,
    mapping: &FieldMappingConfig,
) -> Result<Vec<Field>, String> {
    if target_type == FieldType::Vector {
        let vec = extract_float_vector(col, row).ok_or_else(|| {
            format!(
                "column {name:?}: expected float vector, got {:?}",
                col.data_type()
            )
        })?;
        return Ok(vec![Field::vector(name, vec)]);
    }

    match col.data_type() {
        DataType::List(_) => {
            let list = col.as_any().downcast_ref::<ListArray>().unwrap();
            let values = list.value(row);
            extract_list_fields(&values, name, target_type)
        }
        DataType::LargeList(_) => {
            let list = col.as_any().downcast_ref::<LargeListArray>().unwrap();
            let values = list.value(row);
            extract_list_fields(&values, name, target_type)
        }
        DataType::FixedSizeList(_, _) => {
            let list = col.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
            let values = list.value(row);
            extract_list_fields(&values, name, target_type)
        }
        DataType::Struct(_) => match struct_mode {
            StructMode::Flatten => {
                let s = col.as_struct();
                let mut out = Vec::new();
                for (sub_field, child_col) in s.fields().iter().zip(s.columns().iter()) {
                    if child_col.is_null(row) {
                        continue;
                    }
                    let dotted = format!("{name}.{}", sub_field.name());
                    let (inferred, _, _) = arrow_type_to_kosha(sub_field.data_type());
                    let sub_type = mapping.explicit_type(&dotted, &dotted).unwrap_or(inferred);
                    out.extend(arrow_cell_to_fields(
                        child_col,
                        row,
                        &dotted,
                        sub_type,
                        struct_mode,
                        mapping,
                    )?);
                }
                Ok(out)
            }
            StructMode::Json => {
                let json_val = arrow_struct_to_json(col, row);
                Ok(vec![Field {
                    name: name.to_string(),
                    field_type: FieldType::Keyword,
                    value: serde_json::to_string(&json_val).unwrap_or_default(),
                }])
            }
        },
        _ => {
            let s = arrow_scalar_to_string(col, row).ok_or_else(|| {
                format!(
                    "column {name:?}: unsupported Arrow type {:?}",
                    col.data_type()
                )
            })?;
            Ok(vec![Field {
                name: name.to_string(),
                field_type: target_type,
                value: s,
            }])
        }
    }
}

fn extract_list_fields(
    values: &ArrayRef,
    name: &str,
    target_type: FieldType,
) -> Result<Vec<Field>, String> {
    let mut out = Vec::with_capacity(values.len());
    for i in 0..values.len() {
        if values.is_null(i) {
            continue;
        }
        if let Some(s) = arrow_scalar_to_string(values, i) {
            out.push(Field {
                name: name.to_string(),
                field_type: target_type,
                value: s,
            });
        }
    }
    Ok(out)
}

fn extract_float_vector(col: &ArrayRef, row: usize) -> Option<Vec<f32>> {
    match col.data_type() {
        DataType::FixedSizeList(_, _) => {
            let list = col.as_any().downcast_ref::<FixedSizeListArray>()?;
            let values = list.value(row);
            array_to_f32_vec(&values)
        }
        DataType::List(_) => {
            let list = col.as_any().downcast_ref::<ListArray>()?;
            let values = list.value(row);
            array_to_f32_vec(&values)
        }
        DataType::LargeList(_) => {
            let list = col.as_any().downcast_ref::<LargeListArray>()?;
            let values = list.value(row);
            array_to_f32_vec(&values)
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let s = arrow_scalar_to_string(col, row)?;
            serde_json::from_str::<Vec<f32>>(&s).ok()
        }
        _ => None,
    }
}

fn array_to_f32_vec(arr: &ArrayRef) -> Option<Vec<f32>> {
    match arr.data_type() {
        DataType::Float32 => {
            let a = arr.as_primitive::<Float32Type>();
            Some((0..a.len()).map(|i| a.value(i)).collect())
        }
        DataType::Float64 => {
            let a = arr.as_primitive::<Float64Type>();
            Some((0..a.len()).map(|i| a.value(i) as f32).collect())
        }
        DataType::Float16 => {
            let a = arr.as_primitive::<Float16Type>();
            Some((0..a.len()).map(|i| a.value(i).to_f32()).collect())
        }
        _ => None,
    }
}

fn arrow_struct_to_json(col: &ArrayRef, row: usize) -> Value {
    let Some(s) = col.as_struct_opt() else {
        return Value::Null;
    };
    let mut map = Map::new();
    for (field, child) in s.fields().iter().zip(s.columns().iter()) {
        if child.is_null(row) {
            continue;
        }
        if matches!(child.data_type(), DataType::Struct(_)) {
            map.insert(field.name().clone(), arrow_struct_to_json(child, row));
        } else if let Some(v) = arrow_scalar_to_string(child, row) {
            map.insert(field.name().clone(), Value::String(v));
        }
    }
    Value::Object(map)
}

fn arrow_scalar_to_string(col: &ArrayRef, row: usize) -> Option<String> {
    match col.data_type() {
        DataType::Utf8 => Some(col.as_string::<i32>().value(row).to_string()),
        DataType::LargeUtf8 => Some(col.as_string::<i64>().value(row).to_string()),
        DataType::Utf8View => Some(col.as_string_view().value(row).to_string()),
        DataType::Int8 => Some(col.as_primitive::<Int8Type>().value(row).to_string()),
        DataType::Int16 => Some(col.as_primitive::<Int16Type>().value(row).to_string()),
        DataType::Int32 => Some(col.as_primitive::<Int32Type>().value(row).to_string()),
        DataType::Int64 => Some(col.as_primitive::<Int64Type>().value(row).to_string()),
        DataType::UInt8 => Some(col.as_primitive::<UInt8Type>().value(row).to_string()),
        DataType::UInt16 => Some(col.as_primitive::<UInt16Type>().value(row).to_string()),
        DataType::UInt32 => Some(col.as_primitive::<UInt32Type>().value(row).to_string()),
        DataType::UInt64 => Some(col.as_primitive::<UInt64Type>().value(row).to_string()),
        DataType::Float16 => Some(
            col.as_primitive::<Float16Type>()
                .value(row)
                .to_f32()
                .to_string(),
        ),
        DataType::Float32 => Some(col.as_primitive::<Float32Type>().value(row).to_string()),
        DataType::Float64 => Some(col.as_primitive::<Float64Type>().value(row).to_string()),
        DataType::Boolean => Some(col.as_boolean().value(row).to_string()),
        DataType::Date32 => {
            let days = col.as_primitive::<Date32Type>().value(row);
            let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
            let date = epoch + chrono::Duration::days(days as i64);
            Some(date.format("%Y-%m-%dT00:00:00Z").to_string())
        }
        DataType::Date64 => {
            let ms = col.as_primitive::<Date64Type>().value(row);
            let dt = DateTime::<Utc>::from_timestamp_millis(ms)?;
            Some(dt.to_rfc3339())
        }
        DataType::Timestamp(unit, _) => {
            let dt = match unit {
                TimeUnit::Second => DateTime::<Utc>::from_timestamp(
                    col.as_primitive::<TimestampSecondType>().value(row),
                    0,
                )?,
                TimeUnit::Millisecond => DateTime::<Utc>::from_timestamp_millis(
                    col.as_primitive::<TimestampMillisecondType>().value(row),
                )?,
                TimeUnit::Microsecond => DateTime::<Utc>::from_timestamp_micros(
                    col.as_primitive::<TimestampMicrosecondType>().value(row),
                )?,
                TimeUnit::Nanosecond => DateTime::<Utc>::from_timestamp_nanos(
                    col.as_primitive::<TimestampNanosecondType>().value(row),
                ),
            };
            Some(dt.to_rfc3339())
        }
        DataType::Dictionary(key_type, _) => {
            macro_rules! dict_str {
                ($kty:ty) => {{
                    let dict = as_dictionary_array::<$kty>(col);
                    let idx = dict.keys().value(row) as usize;
                    arrow_scalar_to_string(dict.values(), idx)
                }};
            }
            match key_type.as_ref() {
                DataType::Int8 => dict_str!(Int8Type),
                DataType::Int16 => dict_str!(Int16Type),
                DataType::Int32 => dict_str!(Int32Type),
                DataType::Int64 => dict_str!(Int64Type),
                DataType::UInt8 => dict_str!(UInt8Type),
                DataType::UInt16 => dict_str!(UInt16Type),
                DataType::UInt32 => dict_str!(UInt32Type),
                DataType::UInt64 => dict_str!(UInt64Type),
                _ => None,
            }
        }
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Binary Lance manifest encoder (for tests & fixture generation)
// ---------------------------------------------------------------------------

/// Encode a [`LanceManifest`] into a valid binary Lance `.manifest` file
/// (protobuf payload + optional `IndexSection` + 16-byte `LANC` footer).
pub fn encode_lance_manifest(manifest: &LanceManifest) -> Vec<u8> {
    fn write_varint(out: &mut Vec<u8>, mut v: u64) {
        loop {
            let mut b = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            out.push(b);
            if v == 0 {
                break;
            }
        }
    }
    fn write_tag(out: &mut Vec<u8>, field: u32, wire: u8) {
        write_varint(out, ((field as u64) << 3) | (wire as u64));
    }
    fn write_bytes_field(out: &mut Vec<u8>, field: u32, data: &[u8]) {
        write_tag(out, field, 2);
        write_varint(out, data.len() as u64);
        out.extend_from_slice(data);
    }

    let mut file = Vec::new();

    // Optional IndexSection placed before the Manifest message.
    let index_section_pos = if !manifest.indices.is_empty() {
        let pos = file.len() as u64;
        let mut sec_buf = Vec::new();
        for idx in &manifest.indices {
            let mut ib = Vec::new();
            for &fid in &idx.fields {
                write_tag(&mut ib, 2, 0);
                write_varint(&mut ib, fid as u64);
            }
            write_bytes_field(&mut ib, 3, idx.name.as_bytes());
            let mut any_buf = Vec::new();
            let type_url = if idx.is_fts {
                "type.googleapis.com/lance.table.InvertedIndexDetails"
            } else if idx.is_vector {
                "type.googleapis.com/lance.table.VectorIndexDetails"
            } else {
                "type.googleapis.com/lance.table.ScalarIndexDetails"
            };
            write_bytes_field(&mut any_buf, 1, type_url.as_bytes());
            if let Some(metric) = &idx.metric {
                write_bytes_field(&mut any_buf, 2, metric.as_bytes());
            }
            write_bytes_field(&mut ib, 5, &any_buf);
            write_bytes_field(&mut sec_buf, 1, &ib);
        }
        file.extend_from_slice(&(sec_buf.len() as u32).to_le_bytes());
        file.extend_from_slice(&sec_buf);
        Some(pos)
    } else {
        None
    };

    let manifest_pos = file.len() as u64;
    let mut mb = Vec::new();
    for f in &manifest.fields {
        let mut fb = Vec::new();
        write_bytes_field(&mut fb, 2, f.name.as_bytes());
        write_tag(&mut fb, 3, 0);
        write_varint(&mut fb, f.id as u64);
        write_tag(&mut fb, 4, 0);
        write_varint(&mut fb, f.parent_id as u64);
        write_bytes_field(&mut fb, 5, f.logical_type.as_bytes());
        write_tag(&mut fb, 6, 0);
        write_varint(&mut fb, u64::from(f.nullable));
        write_bytes_field(&mut mb, 1, &fb);
    }
    for frag in &manifest.fragments {
        let mut frb = Vec::new();
        write_tag(&mut frb, 1, 0);
        write_varint(&mut frb, frag.id);
        for df in &frag.files {
            let mut dfb = Vec::new();
            write_bytes_field(&mut dfb, 1, df.path.as_bytes());
            for &fid in &df.fields {
                write_tag(&mut dfb, 2, 0);
                write_varint(&mut dfb, fid as u64);
            }
            write_bytes_field(&mut frb, 2, &dfb);
        }
        if let Some(del) = &frag.deletion_file {
            let mut db = Vec::new();
            write_tag(&mut db, 1, 0);
            write_varint(&mut db, del.file_type as u64);
            write_tag(&mut db, 2, 0);
            write_varint(&mut db, del.read_version);
            write_tag(&mut db, 3, 0);
            write_varint(&mut db, del.id);
            write_tag(&mut db, 4, 0);
            write_varint(&mut db, del.num_deleted_rows);
            write_bytes_field(&mut frb, 3, &db);
        }
        write_tag(&mut frb, 5, 0);
        write_varint(&mut frb, frag.physical_rows);
        write_bytes_field(&mut mb, 2, &frb);
    }
    write_tag(&mut mb, 3, 0);
    write_varint(&mut mb, manifest.version);
    if let Some(pos) = index_section_pos {
        write_tag(&mut mb, 4, 0);
        write_varint(&mut mb, pos);
    }

    file.extend_from_slice(&(mb.len() as u32).to_le_bytes());
    file.extend_from_slice(&mb);

    // 16-byte footer: manifest_pos (u64) + major (u16) + minor (u16) + "LANC".
    file.extend_from_slice(&manifest_pos.to_le_bytes());
    file.extend_from_slice(&2u16.to_le_bytes());
    file.extend_from_slice(&0u16.to_le_bytes());
    file.extend_from_slice(LANCE_MAGIC);
    file
}
