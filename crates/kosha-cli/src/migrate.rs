//! `kosha migrate` subcommand (#961, #962, #963).

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Subcommand, ValueEnum};
use kosha_migrate::{
    analyze_query_log_file, build_file_connector, format_query_analysis_report,
    list_lancedb_tables, list_turbopuffer_namespaces, parse_watermark_value, DeleteReconcileReport,
    ElasticsearchConnector, EsAuth, EsConnectorConfig, EsFlavor, EsObjectMode, EsReadMode,
    EsVerifySource, FieldMappingConfig, FileSourceKind, FixtureVerifySource, HttpKoshaSink,
    HttpKoshaVerifyClient, HttpSinkConfig, LanceDbConfig, LanceDbConnector, MeilisearchConfig,
    MeilisearchConnector, MigrationConfig, MigrationEngine, MigrationReport, PineconeConfig,
    PineconeConnector, QdrantConfig, QdrantConnector, SourceConnector, StructMode,
    TurbopufferConfig, TurbopufferConnector, TurbopufferRecordingSource, TurbopufferScanMode,
    TypesenseConfig, TypesenseConnector, Verifier, VerifyConfig, VerifySource, VerifyThresholds,
    WeaviateConfig, WeaviateConnector, DEFAULT_TURBOPUFFER_URL,
};

use crate::config::Connection;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum MigrateSource {
    Parquet,
    Arrow,
    Jsonl,
    Csv,
    Elasticsearch,
    Opensearch,
    Turbopuffer,
    Lancedb,
    Qdrant,
    Pinecone,
    Weaviate,
    Meilisearch,
    Typesense,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum QueryLogSource {
    Elasticsearch,
    Opensearch,
}

impl QueryLogSource {
    pub fn as_str(self) -> &'static str {
        match self {
            QueryLogSource::Elasticsearch => "elasticsearch",
            QueryLogSource::Opensearch => "opensearch",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum CliEsReadMode {
    Auto,
    Pit,
    Scroll,
}

impl From<CliEsReadMode> for EsReadMode {
    fn from(m: CliEsReadMode) -> Self {
        match m {
            CliEsReadMode::Auto => EsReadMode::Auto,
            CliEsReadMode::Pit => EsReadMode::Pit,
            CliEsReadMode::Scroll => EsReadMode::Scroll,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum CliEsObjectMode {
    Flatten,
    FlattenAll,
    JsonKeyword,
}

impl From<CliEsObjectMode> for EsObjectMode {
    fn from(m: CliEsObjectMode) -> Self {
        match m {
            CliEsObjectMode::Flatten => EsObjectMode::Flatten,
            CliEsObjectMode::FlattenAll => EsObjectMode::FlattenAll,
            CliEsObjectMode::JsonKeyword => EsObjectMode::JsonKeyword,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum VerifySourceKindArg {
    Elasticsearch,
    Opensearch,
    Turbopuffer,
    Parquet,
    Arrow,
    Jsonl,
    Csv,
    Lancedb,
}

#[derive(Debug, Subcommand)]
pub enum MigrateSubcommand {
    /// Analyze a JSONL log of captured Elasticsearch/OpenSearch _search queries
    /// for Kosha compatibility and rewrite hints
    AnalyzeQueries(AnalyzeQueriesArgs),
    /// Verify data completeness, field fidelity, search relevance, and kNN recall against a source
    Verify(Box<VerifyArgs>),
}

#[derive(Debug, Args)]
pub struct AnalyzeQueriesArgs {
    /// Source query dialect
    #[arg(long, value_enum, default_value_t = QueryLogSource::Elasticsearch)]
    pub from: QueryLogSource,

    /// Path to JSONL file of captured _search request bodies
    #[arg(short = 'i', long = "input", value_name = "PATH")]
    pub input: PathBuf,

    /// Optional path to docs/compat/opensearch.json to enrich compatibility notes
    #[arg(long = "compat-matrix", value_name = "PATH")]
    pub compat_matrix: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct VerifyArgs {
    /// Source type to verify against
    #[arg(long, value_enum)]
    pub from: VerifySourceKindArg,

    /// Source host URL (ES/OpenSearch), recording JSONL path (Turbopuffer), or file/directory URI
    #[arg(long)]
    pub uri: String,

    /// Source index name (for --from elasticsearch / opensearch; defaults to --namespace)
    #[arg(long)]
    pub index: Option<String>,

    /// Optional Authorization header value for source HTTP requests (e.g. "ApiKey ..." or "Basic ...")
    #[arg(long, env = "KOSHA_VERIFY_SOURCE_AUTH")]
    pub source_auth: Option<String>,

    /// Target Kosha namespace to verify
    #[arg(short = 'n', long)]
    pub namespace: String,

    /// Explicit Kosha NamespaceSchema JSON or Turbopuffer schema JSON file
    #[arg(long, value_name = "PATH")]
    pub schema: Option<PathBuf>,

    /// Level 2: number of documents to sample and diff field-by-field (0 disables Level 2)
    #[arg(long, default_value_t = 0)]
    pub sample: usize,

    /// Level 2: field name for stratified sampling
    #[arg(long)]
    pub stratify_field: Option<String>,

    /// Deterministic RNG seed for Level 2 document sampling
    #[arg(long, default_value_t = 42)]
    pub seed: u64,

    /// Level 3: JSONL file of queries (native, ES, or Turbopuffer format) to replay
    #[arg(long, value_name = "PATH")]
    pub queries: Option<PathBuf>,

    /// Level 3: default top-k cutoff for overlap, NDCG, and recall metrics
    #[arg(long, default_value_t = 10)]
    pub top_k: usize,

    /// Level 3: invoke Kosha's POST /v1/namespaces/{ns}/_debug/recall endpoint
    #[arg(long)]
    pub debug_recall: bool,

    /// Vector field name for _debug/recall (auto-detected from schema if omitted)
    #[arg(long)]
    pub debug_recall_field: Option<String>,

    /// Number of query vectors _debug/recall samples (default: 20)
    #[arg(long, default_value_t = 20)]
    pub debug_recall_num: usize,

    /// Minimum required mean kNN recall@k and _debug/recall avg_recall
    #[arg(long, default_value_t = 0.95)]
    pub min_recall: f64,

    /// Minimum required mean BM25/hybrid top-k overlap
    #[arg(long, default_value_t = 0.90)]
    pub min_overlap: f64,

    /// Minimum required mean BM25/hybrid NDCG@k
    #[arg(long, default_value_t = 0.90)]
    pub min_ndcg: f64,

    /// Maximum allowed absolute document count difference in Level 1
    #[arg(long, default_value_t = 0)]
    pub max_doc_diff: u64,

    /// Accept Kosha holding more documents than the source in Level 1
    #[arg(long)]
    pub allow_extra: bool,

    /// Maximum allowed sampled documents with missing or mismatched fields in Level 2
    #[arg(long, default_value_t = 0)]
    pub max_field_diffs: u64,

    /// Maximum allowed tie-tolerant rank mismatches in Level 3 (unset = advisory)
    #[arg(long)]
    pub max_rank_mismatches: Option<usize>,

    /// Maximum allowed filter/count parity mismatches in Level 3
    #[arg(long, default_value_t = 0)]
    pub max_filter_mismatches: usize,

    /// Maximum allowed aggregation parity mismatches in Level 3
    #[arg(long, default_value_t = 0)]
    pub max_agg_mismatches: usize,

    /// Relative score tolerance for grouping tied lexical scores (default: 0.01)
    #[arg(long, default_value_t = 0.01)]
    pub score_tolerance: f64,

    /// Numeric tolerance for scalar/aggregation field comparisons
    #[arg(long, default_value_t = 1e-5)]
    pub float_tolerance: f64,

    /// Minimum cosine similarity for Level 2 vector field equivalence
    #[arg(long, default_value_t = 0.9999)]
    pub vector_cosine_min: f64,

    /// Maximum L2 distance for Level 2 vector field equivalence
    #[arg(long, default_value_t = 1e-3)]
    pub vector_l2_max: f64,

    /// Column or JSON key used as document ID for file/fixture sources
    #[arg(long, default_value = "id")]
    pub id_column: String,

    /// Comma-separated or repeated column names expected as Keyword (for fixture sources)
    #[arg(long = "keyword-field", value_delimiter = ',')]
    pub keyword_fields: Vec<String>,

    /// Comma-separated or repeated vector columns (for fixture sources)
    #[arg(long = "vector-field", value_delimiter = ',')]
    pub vector_fields: Vec<String>,

    /// Field delimiter for --from csv (default: ,; use \t for TSV)
    #[arg(long, default_value = ",")]
    pub csv_delimiter: String,

    /// Write machine-readable JSON verification report to this file
    #[arg(long, value_name = "PATH")]
    pub report_json: Option<PathBuf>,

    /// Write Markdown verification report (for cutover PRs / CI summaries) to this file
    #[arg(long, value_name = "PATH")]
    pub report_md: Option<PathBuf>,

    /// Per-request HTTP timeout in seconds
    #[arg(long, default_value_t = 60)]
    pub timeout: u64,
}

#[derive(Debug, Args)]
#[command(args_conflicts_with_subcommands = true)]
pub struct MigrateArgs {
    #[command(subcommand)]
    pub command: Option<MigrateSubcommand>,

    /// Source format to migrate from
    #[arg(long, value_enum)]
    pub from: Option<MigrateSource>,

    /// Source path, glob, directory, or object-store URI (s3://..., gs://...)
    #[arg(long)]
    pub uri: Option<String>,

    /// Target Kosha namespace (optional for multi-namespace/table migrations)
    #[arg(short = 'n', long)]
    pub namespace: Option<String>,

    /// Source Elasticsearch/OpenSearch index or alias name (optional if embedded in --uri path)
    #[arg(long)]
    pub index: Option<String>,

    /// Elasticsearch/OpenSearch HTTP Basic auth username
    #[arg(long, env = "ELASTICSEARCH_USER")]
    pub es_user: Option<String>,

    /// Elasticsearch/OpenSearch HTTP Basic auth password
    #[arg(long, env = "ELASTICSEARCH_PASSWORD")]
    pub es_password: Option<String>,

    /// Elasticsearch API key (id:api_key or base64-encoded token; sent as `Authorization: ApiKey ...`)
    #[arg(long, env = "ELASTICSEARCH_API_KEY")]
    pub es_api_key: Option<String>,

    /// Bearer token for Elasticsearch/OpenSearch auth
    #[arg(long, env = "ELASTICSEARCH_BEARER_TOKEN")]
    pub es_bearer_token: Option<String>,

    /// Sign Elasticsearch/OpenSearch requests with AWS SigV4 (uses AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN)
    #[arg(long)]
    pub aws_sigv4: bool,

    /// AWS region for --aws-sigv4
    #[arg(long, env = "AWS_REGION")]
    pub aws_region: Option<String>,

    /// AWS SigV4 service name (`es` for Amazon OpenSearch Service, `aoss` for OpenSearch Serverless)
    #[arg(long, default_value = "es")]
    pub aws_service: String,

    /// Pagination strategy for ES/OS (`auto` prefers PIT + search_after and falls back to scroll)
    #[arg(long, value_enum, default_value_t = CliEsReadMode::Auto)]
    pub es_read_mode: CliEsReadMode,

    /// Page size per ES/OS search request
    #[arg(long, default_value_t = 1000)]
    pub es_page_size: usize,

    /// Keep-alive duration for ES/OS PIT or scroll contexts (e.g. 2m, 5m)
    #[arg(long, default_value = "2m")]
    pub es_keep_alive: String,

    /// How ES/OS object and nested fields are mapped to Kosha fields
    #[arg(long, value_enum, default_value_t = CliEsObjectMode::Flatten)]
    pub es_object_mode: CliEsObjectMode,

    /// Timestamp/watermark field for incremental delta catch-up (e.g. updated_at)
    #[arg(long, requires = "since")]
    pub since_field: Option<String>,

    /// Lower-bound watermark value (inclusive) for --since-field delta catch-up
    #[arg(long, alias = "since-value", requires = "since_field")]
    pub since: Option<String>,

    /// After copying, diff source vs Kosha document IDs and delete stale Kosha documents
    #[arg(long)]
    pub reconcile_deletes: bool,

    /// Skip TLS certificate verification when talking to self-signed ES/OS clusters
    #[arg(long)]
    pub insecure_tls: bool,

    /// LanceDB table name(s) to migrate (repeatable or comma-separated; for --from lancedb)
    #[arg(long = "table", value_delimiter = ',')]
    pub tables: Vec<String>,

    /// Migrate all *.lance tables found under --uri (for --from lancedb)
    #[arg(long)]
    pub all_tables: bool,

    /// Starting Lance dataset version (exclusive) for incremental delta sync (for --from lancedb)
    #[arg(long)]
    pub from_version: Option<u64>,

    /// Target Lance dataset version (inclusive; defaults to latest) (for --from lancedb)
    #[arg(long)]
    pub to_version: Option<u64>,

    /// Vector distance metric override for --from lancedb (cosine, l2, dot)
    #[arg(long)]
    pub metric: Option<String>,

    /// How Arrow Struct columns are mapped for --from lancedb: flatten (dotted names) or json (JSON keyword)
    #[arg(long, default_value = "flatten")]
    pub struct_mode: String,

    /// Inspect source schema, partition counts, and compatibility without writing
    #[arg(long)]
    pub dry_run: bool,

    /// Write the inferred Kosha NamespaceSchema JSON to this file
    #[arg(long, value_name = "PATH")]
    pub emit_schema: Option<PathBuf>,

    /// Explicit Kosha NamespaceSchema JSON file overriding inferred field types
    #[arg(long, value_name = "PATH")]
    pub schema: Option<PathBuf>,

    /// Column or JSON key to use as the Kosha document ID (default: id)
    #[arg(long, default_value = "id")]
    pub id_column: String,

    /// Comma-separated or repeated column names to index as Keyword instead of Text
    #[arg(long = "keyword-field", value_delimiter = ',')]
    pub keyword_fields: Vec<String>,

    /// Comma-separated or repeated vector columns (format: col or col:metric)
    #[arg(long = "vector-field", value_delimiter = ',')]
    pub vector_fields: Vec<String>,

    /// Rename columns on import (repeatable, format: old=new)
    #[arg(long = "rename", value_name = "OLD=NEW")]
    pub renames: Vec<String>,

    /// Only include these source columns (repeatable or comma-separated)
    #[arg(long = "include", value_delimiter = ',')]
    pub include: Vec<String>,

    /// Exclude these source columns (repeatable or comma-separated)
    #[arg(long = "exclude", value_delimiter = ',')]
    pub exclude: Vec<String>,

    /// Field delimiter for --from csv (default: ,; use \t for TSV)
    #[arg(long, default_value = ",")]
    pub csv_delimiter: String,

    /// API key for remote database sources (Qdrant, Pinecone, Weaviate, Meilisearch, Typesense)
    #[arg(long, env = "KOSHA_MIGRATE_SOURCE_API_KEY")]
    pub source_api_key: Option<String>,

    /// Source collection, class, or index name (required for Qdrant, Weaviate, Meilisearch, Typesense)
    #[arg(long, value_name = "NAME")]
    pub source_collection: Option<String>,

    /// Weaviate multi-tenancy tenant name
    #[arg(long, value_name = "TENANT")]
    pub source_tenant: Option<String>,

    /// Target Kosha synonym set name for Meilisearch/Typesense synonyms (default: <collection>-synonyms)
    #[arg(long, value_name = "NAME")]
    pub synonym_set: Option<String>,

    /// Parallel worker threads (also controls ES/OS slice count)
    #[arg(long, default_value_t = 4)]
    pub workers: usize,

    /// Documents per Kosha write batch
    #[arg(long, default_value_t = 250)]
    pub batch_size: usize,

    /// Maximum estimated payload bytes per write batch (default: 8 MiB)
    #[arg(long, default_value_t = 8 * 1024 * 1024)]
    pub max_batch_bytes: usize,

    /// Path to the checkpoint file for resumable migrations
    #[arg(long, value_name = "PATH")]
    pub checkpoint_file: Option<PathBuf>,

    /// Resume from an existing --checkpoint-file
    #[arg(long, requires = "checkpoint_file")]
    pub resume: bool,

    /// Write malformed or rejected records to this JSONL dead-letter file instead of aborting
    #[arg(long, value_name = "PATH")]
    pub dlq: Option<PathBuf>,

    /// Do not auto-create the namespace schema before writing
    #[arg(long)]
    pub no_create_schema: bool,

    /// Skip the post-copy document count check
    #[arg(long)]
    pub no_verify: bool,

    /// Accept Kosha holding more documents than this run wrote during verification
    #[arg(long)]
    pub allow_extra: bool,

    /// Copy at most N documents total (useful for smoke tests)
    #[arg(long)]
    pub limit: Option<u64>,

    /// Throttle when Kosha's namespace segment count reaches this threshold (0 disables)
    #[arg(long, default_value_t = 256)]
    pub max_segments_before_throttle: u64,

    /// Per-request HTTP timeout in seconds
    #[arg(long, default_value_t = 120)]
    pub timeout: u64,

    /// Turbopuffer API key (defaults to TURBOPUFFER_API_KEY env var)
    #[arg(long, env = "TURBOPUFFER_API_KEY")]
    pub tpuf_api_key: Option<String>,

    /// Prefix filter when enumerating source namespaces (e.g. GET /v1/namespaces?prefix=...)
    #[arg(long)]
    pub prefix: Option<String>,

    /// Source namespace name(s) to migrate (repeatable or comma-separated)
    #[arg(
        long = "source-namespace",
        alias = "tpuf-namespace",
        value_delimiter = ','
    )]
    pub source_namespaces: Vec<String>,

    /// Prefix prepended to target Kosha namespace names during multi-namespace migration
    #[arg(long, default_value = "")]
    pub namespace_prefix: String,

    /// Parallel ID-range partitions per source namespace (Turbopuffer)
    #[arg(long, default_value_t = 1)]
    pub partitions: usize,

    /// Page/scroll batch size for HTTP source connectors (defaults: 1000 for Turbopuffer, 250 for Qdrant/Pinecone/Weaviate/Meilisearch)
    #[arg(long)]
    pub page_size: Option<usize>,

    /// Turbopuffer scan mode: auto, export, or query
    #[arg(long, default_value = "auto")]
    pub tpuf_mode: String,
}

impl MigrateArgs {
    /// True when the command runs without requiring a live Kosha server connection.
    pub fn is_offline(&self) -> bool {
        match &self.command {
            Some(MigrateSubcommand::AnalyzeQueries(_)) => true,
            Some(MigrateSubcommand::Verify(_)) => false,
            None => self.dry_run,
        }
    }
}

pub fn parse_mapping(args: &MigrateArgs) -> Result<FieldMappingConfig, Box<dyn std::error::Error>> {
    let mut cfg = FieldMappingConfig {
        id_column: Some(args.id_column.clone()),
        ..Default::default()
    };
    for k in &args.keyword_fields {
        if !k.trim().is_empty() {
            cfg.keyword_fields.insert(k.trim().to_string());
        }
    }
    for v in &args.vector_fields {
        let trimmed = v.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some((col, metric)) = trimmed.split_once(':') {
            cfg.vector_fields
                .insert(col.trim().to_string(), Some(metric.trim().to_string()));
        } else {
            cfg.vector_fields.insert(trimmed.to_string(), None);
        }
    }
    for r in &args.renames {
        let (old, new) = r
            .split_once('=')
            .ok_or_else(|| format!("--rename {r:?} must be in OLD=NEW format"))?;
        cfg.rename
            .insert(old.trim().to_string(), new.trim().to_string());
    }
    for inc in &args.include {
        if !inc.trim().is_empty() {
            cfg.include.insert(inc.trim().to_string());
        }
    }
    for exc in &args.exclude {
        if !exc.trim().is_empty() {
            cfg.exclude.insert(exc.trim().to_string());
        }
    }
    if let Some(schema_path) = &args.schema {
        cfg.explicit_schema = Some(FieldMappingConfig::load_schema_file(schema_path)?);
    }
    Ok(cfg)
}

fn parse_delimiter(raw: &str) -> Result<u8, Box<dyn std::error::Error>> {
    if raw == "\\t" || raw == "\t" {
        return Ok(b'\t');
    }
    let bytes = raw.as_bytes();
    if bytes.len() == 1 {
        Ok(bytes[0])
    } else {
        Err(format!("--csv-delimiter must be a single ASCII byte or \\t, got {raw:?}").into())
    }
}

fn build_es_auth(args: &MigrateArgs) -> Result<EsAuth, Box<dyn std::error::Error>> {
    if args.aws_sigv4 {
        let region = args
            .aws_region
            .clone()
            .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
            .ok_or("--aws-sigv4 requires --aws-region or AWS_REGION")?;
        let access_key_id = std::env::var("AWS_ACCESS_KEY_ID")
            .map_err(|_| "--aws-sigv4 requires AWS_ACCESS_KEY_ID in the environment")?;
        let secret_access_key = std::env::var("AWS_SECRET_ACCESS_KEY")
            .map_err(|_| "--aws-sigv4 requires AWS_SECRET_ACCESS_KEY in the environment")?;
        let session_token = std::env::var("AWS_SESSION_TOKEN").ok();
        return Ok(EsAuth::AwsSigV4 {
            region,
            service: args.aws_service.clone(),
            access_key_id,
            secret_access_key,
            session_token,
        });
    }
    if let Some(api_key) = &args.es_api_key {
        return Ok(EsAuth::ApiKey(api_key.clone()));
    }
    if let Some(token) = &args.es_bearer_token {
        return Ok(EsAuth::Bearer(token.clone()));
    }
    if let Some(user) = &args.es_user {
        return Ok(EsAuth::Basic {
            username: user.clone(),
            password: args.es_password.clone().unwrap_or_default(),
        });
    }
    Ok(EsAuth::None)
}

fn per_table_path(path: &Option<PathBuf>, table: &str, multi: bool) -> Option<PathBuf> {
    let p = path.as_ref()?;
    if !multi {
        return Some(p.clone());
    }
    let parent = p.parent().unwrap_or_else(|| Path::new(""));
    let stem = p
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("migration");
    let new_name = match p.extension().and_then(|e| e.to_str()) {
        Some(ext) => format!("{stem}.{table}.{ext}"),
        None => format!("{stem}.{table}"),
    };
    Some(parent.join(new_name))
}

fn build_migration_config(
    args: &MigrateArgs,
    namespace: &str,
    table_for_paths: Option<&str>,
    multi: bool,
    json_output: bool,
) -> MigrationConfig {
    let mut cfg = MigrationConfig::new(namespace);
    cfg.dry_run = args.dry_run;
    cfg.emit_schema = match table_for_paths {
        Some(t) => per_table_path(&args.emit_schema, t, multi),
        None => args.emit_schema.clone(),
    };
    cfg.create_schema = !args.no_create_schema;
    cfg.workers = args.workers.max(1);
    cfg.batch_size = args.batch_size.max(1);
    cfg.max_batch_bytes = args.max_batch_bytes.max(1024);
    cfg.checkpoint_file = match table_for_paths {
        Some(t) => per_table_path(&args.checkpoint_file, t, multi),
        None => args.checkpoint_file.clone(),
    };
    cfg.resume = args.resume;
    cfg.dlq_file = match table_for_paths {
        Some(t) => per_table_path(&args.dlq, t, multi),
        None => args.dlq.clone(),
    };
    cfg.verify = !args.no_verify;
    cfg.allow_extra = args.allow_extra || args.since_field.is_some();
    cfg.limit = args.limit;
    cfg.max_segments_before_throttle = args.max_segments_before_throttle;
    cfg.quiet = json_output;
    cfg
}

fn require_source_collection(
    args: &MigrateArgs,
    engine: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    args.source_collection
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("--source-collection is required for --from {engine}").into())
}

fn build_connector(
    from: MigrateSource,
    uri: &str,
    args: &MigrateArgs,
    mapping: FieldMappingConfig,
) -> Result<Box<dyn SourceConnector>, Box<dyn std::error::Error>> {
    let timeout = Duration::from_secs(args.timeout.max(1));
    let page_size = args.page_size.unwrap_or(250).max(1);

    match from {
        MigrateSource::Parquet => Ok(build_file_connector(
            FileSourceKind::Parquet,
            uri,
            mapping,
            None,
        )?),
        MigrateSource::Arrow => Ok(build_file_connector(
            FileSourceKind::Arrow,
            uri,
            mapping,
            None,
        )?),
        MigrateSource::Jsonl => Ok(build_file_connector(
            FileSourceKind::Jsonl,
            uri,
            mapping,
            None,
        )?),
        MigrateSource::Csv => {
            let delimiter = parse_delimiter(&args.csv_delimiter)?;
            Ok(build_file_connector(
                FileSourceKind::Csv,
                uri,
                mapping,
                Some(delimiter),
            )?)
        }
        MigrateSource::Qdrant => {
            let collection = require_source_collection(args, "qdrant")?;
            let mut cfg = QdrantConfig::new(uri, collection, mapping);
            cfg.api_key = args.source_api_key.clone();
            cfg.page_size = page_size;
            cfg.timeout = timeout;
            Ok(Box::new(QdrantConnector::new(cfg)?))
        }
        MigrateSource::Pinecone => {
            let mut cfg = PineconeConfig::new(uri, mapping);
            cfg.api_key = args.source_api_key.clone();
            cfg.namespaces = args
                .source_namespaces
                .iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            cfg.list_page_size = page_size;
            cfg.fetch_batch_size = page_size.min(100);
            cfg.timeout = timeout;
            Ok(Box::new(PineconeConnector::new(cfg)?))
        }
        MigrateSource::Weaviate => {
            let class_name = require_source_collection(args, "weaviate")?;
            let mut cfg = WeaviateConfig::new(uri, class_name, mapping);
            cfg.api_key = args.source_api_key.clone();
            cfg.tenant = args.source_tenant.clone();
            cfg.page_size = page_size;
            cfg.timeout = timeout;
            Ok(Box::new(WeaviateConnector::new(cfg)?))
        }
        MigrateSource::Meilisearch => {
            let index_uid = require_source_collection(args, "meilisearch")?;
            let mut cfg = MeilisearchConfig::new(uri, index_uid, mapping);
            cfg.api_key = args.source_api_key.clone();
            cfg.page_size = page_size;
            cfg.synonym_set_name = args.synonym_set.clone();
            cfg.timeout = timeout;
            Ok(Box::new(MeilisearchConnector::new(cfg)?))
        }
        MigrateSource::Typesense => {
            let collection = require_source_collection(args, "typesense")?;
            let mut cfg = TypesenseConfig::new(uri, collection, mapping);
            cfg.api_key = args.source_api_key.clone();
            cfg.synonym_set_name = args.synonym_set.clone();
            cfg.timeout = timeout;
            Ok(Box::new(TypesenseConnector::new(cfg)?))
        }
        MigrateSource::Elasticsearch
        | MigrateSource::Opensearch
        | MigrateSource::Turbopuffer
        | MigrateSource::Lancedb => unreachable!(),
    }
}
pub fn run_migrate(
    args: &MigrateArgs,
    conn: Option<&Connection>,
    json_output: bool,
) -> Result<ExitCode, Box<dyn std::error::Error>> {
    if let Some(MigrateSubcommand::AnalyzeQueries(aq)) = &args.command {
        let report =
            analyze_query_log_file(&aq.input, aq.from.as_str(), aq.compat_matrix.as_deref())?;
        if json_output {
            println!("{}", serde_json::to_string_pretty(&report)?);
        } else {
            print!("{}", format_query_analysis_report(&report));
        }
        return Ok(if report.unsupported_count > 0 {
            ExitCode::from(2)
        } else {
            ExitCode::SUCCESS
        });
    }
    if let Some(MigrateSubcommand::Verify(verify_args)) = &args.command {
        return run_verify(verify_args, conn, json_output);
    }

    let from = args
        .from
        .ok_or("--from <source> is required (or use `kosha migrate verify` / `kosha migrate analyze-queries`)")?;
    let mapping = parse_mapping(args)?;

    if from == MigrateSource::Turbopuffer {
        return run_turbopuffer_migrate(args, conn, json_output, mapping);
    }

    let uri = args
        .uri
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or("--uri <path-or-url> is required")?;

    let sink = build_sink(args, conn)?;

    if from == MigrateSource::Lancedb {
        return run_lancedb_migrate(args, uri, mapping, sink.as_ref(), json_output);
    }

    let namespace = args
        .namespace
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or("--namespace <ns> is required")?;

    let cfg = build_migration_config(args, namespace, None, false, json_output);

    let (report, reconcile_report): (MigrationReport, Option<DeleteReconcileReport>) = match from {
        MigrateSource::Elasticsearch | MigrateSource::Opensearch => {
            let flavor = if from == MigrateSource::Opensearch {
                EsFlavor::OpenSearch
            } else {
                EsFlavor::Elasticsearch
            };
            let mut es_cfg =
                EsConnectorConfig::new(uri, args.index.as_deref().unwrap_or(""), flavor);
            es_cfg.auth = build_es_auth(args)?;
            es_cfg.read_mode = args.es_read_mode.into();
            es_cfg.slices = args.workers.max(1);
            es_cfg.page_size = args.es_page_size.max(1);
            es_cfg.keep_alive = args.es_keep_alive.clone();
            es_cfg.since_field = args.since_field.clone();
            es_cfg.since = args.since.clone();
            es_cfg.object_mode = args.es_object_mode.into();
            es_cfg.timeout = Duration::from_secs(args.timeout);
            es_cfg.mapping = mapping;
            es_cfg.insecure_tls = args.insecure_tls;

            let connector = ElasticsearchConnector::new(es_cfg)?;
            let rep = MigrationEngine::run(
                &connector,
                sink.as_ref().map(|s| s as &dyn kosha_migrate::KoshaSink),
                &cfg,
            )?;
            let rec = if args.reconcile_deletes && !args.dry_run {
                let s = sink.as_ref().expect("sink required when not dry_run");
                Some(connector.reconcile_deletes(s, namespace, args.batch_size)?)
            } else {
                None
            };
            (rep, rec)
        }
        other_src => {
            let connector = build_connector(other_src, uri, args, mapping)?;
            let rep = MigrationEngine::run(
                connector.as_ref(),
                sink.as_ref().map(|s| s as &dyn kosha_migrate::KoshaSink),
                &cfg,
            )?;
            (rep, None)
        }
    };

    if json_output {
        if let Some(rec) = &reconcile_report {
            let mut val = serde_json::to_value(&report)?;
            val["delete_reconciliation"] = serde_json::to_value(rec)?;
            println!("{}", serde_json::to_string_pretty(&val)?);
        } else {
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
    } else {
        print_human_report(&report, reconcile_report.as_ref());
    }

    Ok(exit_code_for_reports(&[report]))
}

fn build_sink(
    args: &MigrateArgs,
    conn: Option<&Connection>,
) -> Result<Option<HttpKoshaSink>, Box<dyn std::error::Error>> {
    if args.dry_run {
        return Ok(None);
    }
    let c = conn.ok_or("Kosha host connection required when --dry-run is not set")?;
    let mut sink_cfg = HttpSinkConfig::new(&c.host, c.api_key.clone());
    sink_cfg.timeout = Duration::from_secs(args.timeout);
    Ok(Some(HttpKoshaSink::new(sink_cfg)?))
}

fn exit_code_for_reports(reports: &[MigrationReport]) -> ExitCode {
    if reports.iter().any(|r| r.count_verified == Some(false)) {
        return ExitCode::FAILURE;
    }
    if reports.iter().any(|r| r.docs_failed > 0) {
        return ExitCode::from(2);
    }
    ExitCode::SUCCESS
}

fn run_turbopuffer_migrate(
    args: &MigrateArgs,
    conn: Option<&Connection>,
    json_output: bool,
    mapping: FieldMappingConfig,
) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let raw_uri = args.uri.as_deref().unwrap_or("").trim();
    let base_url = if raw_uri.is_empty() {
        DEFAULT_TURBOPUFFER_URL.to_string()
    } else {
        raw_uri.to_string()
    };
    let scan_mode = TurbopufferScanMode::parse(&args.tpuf_mode)?;
    let timeout = Duration::from_secs(args.timeout);
    let raw_ns = args.namespace.as_deref().unwrap_or("").trim();

    let source_namespaces = if !args.source_namespaces.is_empty() || args.prefix.is_some() {
        list_turbopuffer_namespaces(
            &base_url,
            args.tpuf_api_key.clone(),
            args.prefix.as_deref(),
            &args.source_namespaces,
            timeout,
        )?
    } else if !raw_ns.is_empty() {
        vec![raw_ns.to_string()]
    } else {
        list_turbopuffer_namespaces(&base_url, args.tpuf_api_key.clone(), None, &[], timeout)?
    };

    if source_namespaces.is_empty() {
        return Err("no Turbopuffer namespaces matched the requested filter".into());
    }

    let sink = build_sink(args, conn)?;
    let multi = source_namespaces.len() > 1;
    let since_val = args.since.as_deref().map(parse_watermark_value);
    let mut reports = Vec::with_capacity(source_namespaces.len());

    for src_ns in &source_namespaces {
        let target_ns = if !multi && !raw_ns.is_empty() {
            raw_ns.to_string()
        } else {
            format!("{}{src_ns}", args.namespace_prefix)
        };

        let mut tpuf_cfg = TurbopufferConfig::new(&base_url, src_ns);
        tpuf_cfg.api_key = args.tpuf_api_key.clone();
        tpuf_cfg.partitions = args.partitions.max(1);
        tpuf_cfg.page_size = args.page_size.unwrap_or(1000).max(1);
        tpuf_cfg.since_field = args.since_field.clone();
        tpuf_cfg.since_value = since_val.clone();
        tpuf_cfg.scan_mode = scan_mode;
        tpuf_cfg.timeout = timeout;

        let connector = TurbopufferConnector::new(tpuf_cfg, mapping.clone())?;
        let cfg = build_migration_config(args, &target_ns, Some(src_ns), multi, json_output);

        let report = MigrationEngine::run(
            &connector,
            sink.as_ref().map(|s| s as &dyn kosha_migrate::KoshaSink),
            &cfg,
        )?;
        if !json_output {
            print_human_report(&report, None);
        }
        reports.push(report);
    }

    if json_output {
        if multi {
            println!("{}", serde_json::to_string_pretty(&reports)?);
        } else if let Some(rep) = reports.first() {
            println!("{}", serde_json::to_string_pretty(rep)?);
        }
    }

    Ok(exit_code_for_reports(&reports))
}

fn run_lancedb_migrate(
    args: &MigrateArgs,
    uri: &str,
    mapping: FieldMappingConfig,
    sink: Option<&HttpKoshaSink>,
    json_output: bool,
) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let struct_mode = StructMode::parse(&args.struct_mode)?;
    let base_cfg = LanceDbConfig {
        table: None,
        from_version: args.from_version,
        to_version: args.to_version,
        metric: args.metric.clone(),
        struct_mode,
        ..Default::default()
    };

    let selected_tables: Vec<Option<String>> = if args.all_tables {
        list_lancedb_tables(uri, &base_cfg)?
            .into_iter()
            .map(Some)
            .collect()
    } else if !args.tables.is_empty() {
        args.tables
            .iter()
            .map(|t| t.trim())
            .filter(|t| !t.is_empty())
            .map(|t| Some(t.to_string()))
            .collect()
    } else {
        vec![None]
    };

    let multi = selected_tables.len() > 1;
    let mut reports: Vec<MigrationReport> = Vec::with_capacity(selected_tables.len());

    for table_opt in selected_tables {
        let mut lcfg = base_cfg.clone();
        lcfg.table = table_opt;
        let connector = LanceDbConnector::new(uri, lcfg, mapping.clone())?;
        let table_name = connector.table_name().to_string();
        let target_ns = match (&args.namespace, multi) {
            (Some(ns), true) => format!("{ns}-{table_name}"),
            (Some(ns), false) => ns.clone(),
            (None, _) => table_name.clone(),
        };
        let cfg = build_migration_config(args, &target_ns, Some(&table_name), multi, json_output);
        let report = MigrationEngine::run(
            &connector,
            sink.map(|s| s as &dyn kosha_migrate::KoshaSink),
            &cfg,
        )?;
        reports.push(report);
    }

    if json_output {
        if multi {
            println!("{}", serde_json::to_string_pretty(&reports)?);
        } else if let Some(first) = reports.first() {
            println!("{}", serde_json::to_string_pretty(first)?);
        }
    } else {
        for (i, report) in reports.iter().enumerate() {
            if i > 0 {
                println!();
            }
            print_human_report(report, None);
        }
    }

    Ok(exit_code_for_reports(&reports))
}

fn print_human_report(report: &MigrationReport, reconcile: Option<&DeleteReconcileReport>) {
    if report.dry_run {
        println!(
            "Dry run: {} ({}) -> namespace {}",
            report.source_kind, report.source_uri, report.namespace
        );
        if let Some(ins) = &report.inspect {
            println!(
                "Partitions: {}  Estimated rows: {}  Estimated bytes: {}",
                ins.partitions.len(),
                ins.estimated_rows
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| "unknown".into()),
                ins.estimated_bytes
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| "unknown".into()),
            );
            if !ins.fields.is_empty() {
                println!("\nField mapping:");
                println!(
                    "  {:<24} {:<24} {:<22} {:<12}",
                    "SOURCE", "TARGET", "SOURCE TYPE", "KOSHA TYPE"
                );
                for f in &ins.fields {
                    let ktype = match f.vector_dim {
                        Some(d) => format!("{:?}({d})", f.kosha_type),
                        None => format!("{:?}", f.kosha_type),
                    };
                    println!(
                        "  {:<24} {:<24} {:<22} {:<12}",
                        f.source_name, f.target_name, f.source_type, ktype
                    );
                }
            }
            if !ins.synonym_sets.is_empty() {
                println!("\nSynonym sets:");
                for (name, rules) in &ins.synonym_sets {
                    println!("  {name} ({} rules)", rules.len());
                }
            }
        }
    } else {
        println!(
            "Migrated {} ({}) -> namespace {} in {:.2}s",
            report.source_kind, report.source_uri, report.namespace, report.elapsed_secs
        );
        println!(
            "  Partitions: {}/{} completed ({} skipped from checkpoint)",
            report.partitions_completed, report.partitions_total, report.partitions_skipped_resumed
        );
        println!(
            "  Documents:  {} written ({:.0} docs/s), {} failed/DLQ, {} retries",
            report.docs_written, report.docs_per_sec, report.docs_failed, report.retries
        );
        if let (Some(kosha_docs), Some(ok)) = (report.verified_kosha_docs, report.count_verified) {
            println!(
                "  Verify:     Kosha has {} docs ({})",
                kosha_docs,
                if ok { "OK" } else { "MISMATCH" }
            );
        }
        if let Some(rec) = reconcile {
            println!(
                "  Deletes:    {} stale docs removed (source={}, kosha_before={})",
                rec.deleted_count, rec.source_ids_count, rec.kosha_ids_count
            );
        }
    }

    for w in &report.warnings {
        eprintln!("warning: {w}");
    }
}

pub fn run_verify(
    args: &VerifyArgs,
    conn: Option<&Connection>,
    json_output: bool,
) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let c = conn.ok_or("Kosha host connection required for `kosha migrate verify`")?;
    let timeout = Duration::from_secs(args.timeout);
    let source = build_verify_source(args, timeout)?;
    let kosha = HttpKoshaVerifyClient::new(&c.host, c.api_key.clone(), timeout)?;

    let mut cfg = VerifyConfig::new(&args.namespace);
    cfg.sample = args.sample;
    cfg.stratify_field = args.stratify_field.clone();
    cfg.seed = args.seed;
    cfg.queries_path = args.queries.clone();
    cfg.top_k = args.top_k.max(1);
    cfg.debug_recall = args.debug_recall;
    cfg.debug_recall_field = args.debug_recall_field.clone();
    cfg.debug_recall_num = args.debug_recall_num.max(1);
    cfg.timeout = timeout;
    cfg.thresholds = VerifyThresholds {
        max_doc_diff: args.max_doc_diff,
        allow_extra_docs: args.allow_extra,
        max_field_diffs: args.max_field_diffs,
        min_recall: args.min_recall,
        min_overlap: args.min_overlap,
        min_ndcg: args.min_ndcg,
        max_rank_mismatches: args.max_rank_mismatches,
        max_filter_mismatches: args.max_filter_mismatches,
        max_agg_mismatches: args.max_agg_mismatches,
        score_tolerance: args.score_tolerance,
        float_tolerance: args.float_tolerance,
        vector_cosine_min: args.vector_cosine_min,
        vector_l2_max: args.vector_l2_max,
    };

    let report = Verifier::run(source.as_ref(), &kosha, &cfg)?;

    if let Some(json_path) = &args.report_json {
        report.write_json(json_path)?;
    }
    if let Some(md_path) = &args.report_md {
        report.write_markdown(md_path)?;
    }

    if json_output {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print!("{}", report.render_summary_table());
    }

    Ok(if report.passed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn build_verify_source(
    args: &VerifyArgs,
    timeout: Duration,
) -> Result<Box<dyn VerifySource>, Box<dyn std::error::Error>> {
    match args.from {
        VerifySourceKindArg::Elasticsearch | VerifySourceKindArg::Opensearch => {
            let index = args.index.as_deref().unwrap_or(&args.namespace);
            let src = EsVerifySource::new(&args.uri, index, args.source_auth.clone(), timeout)?;
            Ok(Box::new(src))
        }
        VerifySourceKindArg::Turbopuffer => {
            let src = TurbopufferRecordingSource::from_files(
                std::path::Path::new(&args.uri),
                args.schema.as_deref(),
            )?;
            Ok(Box::new(src))
        }
        VerifySourceKindArg::Parquet
        | VerifySourceKindArg::Arrow
        | VerifySourceKindArg::Jsonl
        | VerifySourceKindArg::Csv
        | VerifySourceKindArg::Lancedb => {
            let mut mapping = FieldMappingConfig {
                id_column: Some(args.id_column.clone()),
                ..Default::default()
            };
            for k in &args.keyword_fields {
                if !k.trim().is_empty() {
                    mapping.keyword_fields.insert(k.trim().to_string());
                }
            }
            for v in &args.vector_fields {
                let trimmed = v.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if let Some((col, metric)) = trimmed.split_once(':') {
                    mapping
                        .vector_fields
                        .insert(col.trim().to_string(), Some(metric.trim().to_string()));
                } else {
                    mapping.vector_fields.insert(trimmed.to_string(), None);
                }
            }
            if let Some(sp) = &args.schema {
                mapping.explicit_schema = Some(FieldMappingConfig::load_schema_file(sp)?);
            }
            let file_kind = match args.from {
                VerifySourceKindArg::Parquet => FileSourceKind::Parquet,
                VerifySourceKindArg::Arrow => FileSourceKind::Arrow,
                VerifySourceKindArg::Jsonl => FileSourceKind::Jsonl,
                VerifySourceKindArg::Csv => FileSourceKind::Csv,
                VerifySourceKindArg::Lancedb => detect_lancedb_fixture_kind(&args.uri),
                _ => unreachable!(),
            };
            let delim = parse_delimiter(&args.csv_delimiter)?;
            let src = FixtureVerifySource::from_file(file_kind, &args.uri, mapping, Some(delim))?;
            Ok(Box::new(src))
        }
    }
}

fn detect_lancedb_fixture_kind(uri: &str) -> FileSourceKind {
    let lower = uri.to_ascii_lowercase();
    if lower.ends_with(".jsonl") || lower.ends_with(".ndjson") {
        return FileSourceKind::Jsonl;
    }
    if lower.ends_with(".arrow") || lower.ends_with(".ipc") || lower.ends_with(".feather") {
        return FileSourceKind::Arrow;
    }
    if lower.ends_with(".csv") {
        return FileSourceKind::Csv;
    }
    let path = std::path::Path::new(uri);
    if path.is_dir() {
        if let Ok(entries) = std::fs::read_dir(path) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_ascii_lowercase();
                if name.ends_with(".parquet") {
                    return FileSourceKind::Parquet;
                }
                if name.ends_with(".arrow") || name.ends_with(".ipc") {
                    return FileSourceKind::Arrow;
                }
                if name.ends_with(".jsonl") || name.ends_with(".ndjson") {
                    return FileSourceKind::Jsonl;
                }
            }
        }
    }
    FileSourceKind::Parquet
}
