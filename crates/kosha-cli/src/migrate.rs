//! `kosha migrate` subcommand (#961, #962).

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Subcommand, ValueEnum};
use kosha_migrate::{
    build_file_connector, EsVerifySource, FieldMappingConfig, FileSourceKind, FixtureVerifySource,
    HttpKoshaSink, HttpKoshaVerifyClient, HttpSinkConfig, MigrationConfig, MigrationEngine,
    MigrationReport, TurbopufferRecordingSource, Verifier, VerifyConfig, VerifySource,
    VerifyThresholds,
};

use crate::config::Connection;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum MigrateSource {
    Parquet,
    Arrow,
    Jsonl,
    Csv,
}

impl From<MigrateSource> for FileSourceKind {
    fn from(s: MigrateSource) -> Self {
        match s {
            MigrateSource::Parquet => FileSourceKind::Parquet,
            MigrateSource::Arrow => FileSourceKind::Arrow,
            MigrateSource::Jsonl => FileSourceKind::Jsonl,
            MigrateSource::Csv => FileSourceKind::Csv,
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
    /// Verify data completeness, field fidelity, search relevance, and kNN recall against a source
    Verify(Box<VerifyArgs>),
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

    /// Target Kosha namespace
    #[arg(short = 'n', long)]
    pub namespace: Option<String>,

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

    /// Parallel worker threads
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

pub fn run_migrate(
    args: &MigrateArgs,
    conn: Option<&Connection>,
    json_output: bool,
) -> Result<ExitCode, Box<dyn std::error::Error>> {
    if let Some(MigrateSubcommand::Verify(verify_args)) = &args.command {
        return run_verify(verify_args, conn, json_output);
    }

    let from = args
        .from
        .ok_or("--from is required (or use `kosha migrate verify`)")?;
    let uri = args
        .uri
        .as_deref()
        .ok_or("--uri is required (or use `kosha migrate verify`)")?;
    let namespace = args
        .namespace
        .as_deref()
        .ok_or("--namespace is required (or use `kosha migrate verify`)")?;

    let mapping = parse_mapping(args)?;
    let delimiter = parse_delimiter(&args.csv_delimiter)?;
    let connector = build_file_connector(from.into(), uri, mapping, Some(delimiter))?;

    let mut cfg = MigrationConfig::new(namespace);
    cfg.dry_run = args.dry_run;
    cfg.emit_schema = args.emit_schema.clone();
    cfg.create_schema = !args.no_create_schema;
    cfg.workers = args.workers.max(1);
    cfg.batch_size = args.batch_size.max(1);
    cfg.max_batch_bytes = args.max_batch_bytes.max(1024);
    cfg.checkpoint_file = args.checkpoint_file.clone();
    cfg.resume = args.resume;
    cfg.dlq_file = args.dlq.clone();
    cfg.verify = !args.no_verify;
    cfg.allow_extra = args.allow_extra;
    cfg.limit = args.limit;
    cfg.max_segments_before_throttle = args.max_segments_before_throttle;
    cfg.quiet = json_output;

    let sink = if args.dry_run {
        None
    } else {
        let c = conn.ok_or("Kosha host connection required when --dry-run is not set")?;
        let mut sink_cfg = HttpSinkConfig::new(&c.host, c.api_key.clone());
        sink_cfg.timeout = Duration::from_secs(args.timeout);
        Some(HttpKoshaSink::new(sink_cfg)?)
    };

    let report = MigrationEngine::run(
        connector.as_ref(),
        sink.as_ref().map(|s| s as &dyn kosha_migrate::KoshaSink),
        &cfg,
    )?;

    if json_output {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_human_report(&report);
    }

    if report.count_verified == Some(false) {
        return Ok(ExitCode::FAILURE);
    }
    if report.docs_failed > 0 {
        // Exit 2 signals partial success (some records routed to DLQ).
        return Ok(ExitCode::from(2));
    }
    Ok(ExitCode::SUCCESS)
}

fn print_human_report(report: &MigrationReport) {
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
