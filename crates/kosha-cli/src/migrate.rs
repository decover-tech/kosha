//! `kosha migrate` subcommand (#961, #962).

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, ValueEnum};
use kosha_migrate::{
    build_file_connector, list_lancedb_tables, FieldMappingConfig, FileSourceKind, HttpKoshaSink,
    HttpSinkConfig, LanceDbConfig, LanceDbConnector, MigrationConfig, MigrationEngine,
    MigrationReport, StructMode,
};

use crate::config::Connection;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum MigrateSource {
    Parquet,
    Arrow,
    Jsonl,
    Csv,
    Lancedb,
}

impl From<MigrateSource> for FileSourceKind {
    fn from(s: MigrateSource) -> Self {
        match s {
            MigrateSource::Parquet => FileSourceKind::Parquet,
            MigrateSource::Arrow => FileSourceKind::Arrow,
            MigrateSource::Jsonl => FileSourceKind::Jsonl,
            MigrateSource::Csv => FileSourceKind::Csv,
            MigrateSource::Lancedb => FileSourceKind::LanceDb,
        }
    }
}

#[derive(Debug, Args)]
pub struct MigrateArgs {
    /// Source format to migrate from
    #[arg(long, value_enum)]
    pub from: MigrateSource,

    /// Source path, glob, directory, or URI (s3://..., gs://..., db://... for LanceDB Cloud)
    #[arg(long)]
    pub uri: String,

    /// Target Kosha namespace (optional for --from lancedb; defaults to table name, or <namespace>-<table> when migrating multiple tables)
    #[arg(short = 'n', long)]
    pub namespace: Option<String>,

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
    cfg.allow_extra = args.allow_extra;
    cfg.limit = args.limit;
    cfg.max_segments_before_throttle = args.max_segments_before_throttle;
    cfg.quiet = json_output;
    cfg
}

pub fn run_migrate(
    args: &MigrateArgs,
    conn: Option<&Connection>,
    json_output: bool,
) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let mapping = parse_mapping(args)?;

    let sink = if args.dry_run {
        None
    } else {
        let c = conn.ok_or("Kosha host connection required when --dry-run is not set")?;
        let mut sink_cfg = HttpSinkConfig::new(&c.host, c.api_key.clone());
        sink_cfg.timeout = Duration::from_secs(args.timeout);
        Some(HttpKoshaSink::new(sink_cfg)?)
    };

    if args.from == MigrateSource::Lancedb {
        return run_lancedb_migrate(args, mapping, sink.as_ref(), json_output);
    }

    let namespace = args
        .namespace
        .as_deref()
        .ok_or("--namespace is required for this source format")?;
    let delimiter = parse_delimiter(&args.csv_delimiter)?;
    let connector = build_file_connector(args.from.into(), &args.uri, mapping, Some(delimiter))?;
    let cfg = build_migration_config(args, namespace, None, false, json_output);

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

fn run_lancedb_migrate(
    args: &MigrateArgs,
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
        list_lancedb_tables(&args.uri, &base_cfg)?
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
        let connector = LanceDbConnector::new(&args.uri, lcfg, mapping.clone())?;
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
            print_human_report(report);
        }
    }

    if reports.iter().any(|r| r.count_verified == Some(false)) {
        return Ok(ExitCode::FAILURE);
    }
    if reports.iter().any(|r| r.docs_failed > 0) {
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
