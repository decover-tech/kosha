//! `kosha migrate` subcommand (#961, #962).

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, ValueEnum};
use kosha_migrate::{
    build_file_connector, list_turbopuffer_namespaces, parse_watermark_value, FieldMappingConfig,
    FileSourceKind, HttpKoshaSink, HttpSinkConfig, MigrationConfig, MigrationEngine,
    MigrationReport, TurbopufferConfig, TurbopufferConnector, TurbopufferScanMode,
    DEFAULT_TURBOPUFFER_URL,
};

use crate::config::Connection;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum MigrateSource {
    Parquet,
    Arrow,
    Jsonl,
    Csv,
    Turbopuffer,
}

impl TryFrom<MigrateSource> for FileSourceKind {
    type Error = String;

    fn try_from(s: MigrateSource) -> Result<Self, Self::Error> {
        match s {
            MigrateSource::Parquet => Ok(FileSourceKind::Parquet),
            MigrateSource::Arrow => Ok(FileSourceKind::Arrow),
            MigrateSource::Jsonl => Ok(FileSourceKind::Jsonl),
            MigrateSource::Csv => Ok(FileSourceKind::Csv),
            MigrateSource::Turbopuffer => Err("turbopuffer is not a file source".into()),
        }
    }
}

#[derive(Debug, Args)]
pub struct MigrateArgs {
    /// Source format to migrate from
    #[arg(long, value_enum)]
    pub from: MigrateSource,

    /// Source path, glob, directory, object-store URI (s3://..., gs://...), or API base URL
    #[arg(long, default_value = "")]
    pub uri: String,

    /// Target Kosha namespace (optional when migrating multiple namespaces with --prefix)
    #[arg(short = 'n', long, default_value = "")]
    pub namespace: String,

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

    /// Page size for paginated source scans (Turbopuffer)
    #[arg(long, default_value_t = 1000)]
    pub page_size: usize,

    /// Attribute name for incremental catch-up watermark filtering (requires --since-value)
    #[arg(long, requires = "since_value")]
    pub since_field: Option<String>,

    /// Lower-bound watermark value for --since-field (e.g. ISO-8601 timestamp or integer)
    #[arg(long, requires = "since_field")]
    pub since_value: Option<String>,

    /// Turbopuffer scan mode: auto, export, or query
    #[arg(long, default_value = "auto")]
    pub tpuf_mode: String,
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
    let mapping = parse_mapping(args)?;

    if args.from == MigrateSource::Turbopuffer {
        return run_turbopuffer_migrate(args, conn, json_output, mapping);
    }

    if args.uri.trim().is_empty() {
        return Err("--uri is required for file/object-store sources".into());
    }
    if args.namespace.trim().is_empty() {
        return Err("--namespace is required for file/object-store sources".into());
    }

    let delimiter = parse_delimiter(&args.csv_delimiter)?;
    let kind = FileSourceKind::try_from(args.from)?;
    let connector = build_file_connector(kind, &args.uri, mapping, Some(delimiter))?;

    let cfg = build_migration_config(
        args,
        &args.namespace,
        args.checkpoint_file.clone(),
        json_output,
    );
    let sink = build_sink(args, conn)?;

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

    Ok(exit_code_for_reports(&[report]))
}

fn build_migration_config(
    args: &MigrateArgs,
    target_namespace: &str,
    checkpoint_file: Option<PathBuf>,
    json_output: bool,
) -> MigrationConfig {
    let mut cfg = MigrationConfig::new(target_namespace);
    cfg.dry_run = args.dry_run;
    cfg.emit_schema = args.emit_schema.clone();
    cfg.create_schema = !args.no_create_schema;
    cfg.workers = args.workers.max(1);
    cfg.batch_size = args.batch_size.max(1);
    cfg.max_batch_bytes = args.max_batch_bytes.max(1024);
    cfg.checkpoint_file = checkpoint_file;
    cfg.resume = args.resume;
    cfg.dlq_file = args.dlq.clone();
    cfg.verify = !args.no_verify;
    cfg.allow_extra = args.allow_extra;
    cfg.limit = args.limit;
    cfg.max_segments_before_throttle = args.max_segments_before_throttle;
    cfg.quiet = json_output;
    cfg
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
    let base_url = if args.uri.trim().is_empty() {
        DEFAULT_TURBOPUFFER_URL.to_string()
    } else {
        args.uri.trim().to_string()
    };
    let scan_mode = TurbopufferScanMode::parse(&args.tpuf_mode)?;
    let timeout = Duration::from_secs(args.timeout);

    let source_namespaces = if !args.source_namespaces.is_empty() || args.prefix.is_some() {
        list_turbopuffer_namespaces(
            &base_url,
            args.tpuf_api_key.clone(),
            args.prefix.as_deref(),
            &args.source_namespaces,
            timeout,
        )?
    } else if !args.namespace.trim().is_empty() {
        vec![args.namespace.trim().to_string()]
    } else {
        list_turbopuffer_namespaces(&base_url, args.tpuf_api_key.clone(), None, &[], timeout)?
    };

    if source_namespaces.is_empty() {
        return Err("no Turbopuffer namespaces matched the requested filter".into());
    }

    let sink = build_sink(args, conn)?;
    let multi = source_namespaces.len() > 1;
    let since_val = args.since_value.as_deref().map(parse_watermark_value);
    let mut reports = Vec::with_capacity(source_namespaces.len());

    for src_ns in &source_namespaces {
        let target_ns = if !multi && !args.namespace.trim().is_empty() {
            args.namespace.trim().to_string()
        } else {
            format!("{}{src_ns}", args.namespace_prefix)
        };

        let ckpt = args.checkpoint_file.as_ref().map(|p| {
            if multi {
                let mut name = p.file_name().unwrap_or_default().to_os_string();
                name.push(format!(".{src_ns}"));
                p.with_file_name(name)
            } else {
                p.clone()
            }
        });

        let mut tpuf_cfg = TurbopufferConfig::new(&base_url, src_ns);
        tpuf_cfg.api_key = args.tpuf_api_key.clone();
        tpuf_cfg.partitions = args.partitions.max(1);
        tpuf_cfg.page_size = args.page_size.max(1);
        tpuf_cfg.since_field = args.since_field.clone();
        tpuf_cfg.since_value = since_val.clone();
        tpuf_cfg.scan_mode = scan_mode;
        tpuf_cfg.timeout = timeout;

        let connector = TurbopufferConnector::new(tpuf_cfg, mapping.clone())?;
        let cfg = build_migration_config(args, &target_ns, ckpt, json_output);

        let report = MigrationEngine::run(
            &connector,
            sink.as_ref().map(|s| s as &dyn kosha_migrate::KoshaSink),
            &cfg,
        )?;
        if !json_output {
            print_human_report(&report);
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
