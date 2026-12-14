//! Thread-safe JSONL dead-letter queue writer for malformed or rejected records.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::connector::{MigrateError, RecordError};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DlqRecord {
    pub partition: String,
    pub offset: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub doc_id: Option<String>,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw: Option<String>,
}

pub struct DlqWriter {
    writer: Option<Mutex<BufWriter<File>>>,
    count: AtomicU64,
}

impl DlqWriter {
    pub fn none() -> Self {
        Self {
            writer: None,
            count: AtomicU64::new(0),
        }
    }

    pub fn open(path: &Path) -> Result<Self, MigrateError> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|e| MigrateError::Io(format!("failed to open DLQ {}: {e}", path.display())))?;
        Ok(Self {
            writer: Some(Mutex::new(BufWriter::new(file))),
            count: AtomicU64::new(0),
        })
    }

    pub fn push(
        &self,
        partition: &str,
        offset: u64,
        err: &RecordError,
    ) -> Result<(), MigrateError> {
        self.count.fetch_add(1, Ordering::Relaxed);
        let Some(mutex) = &self.writer else {
            return Ok(());
        };
        let record = DlqRecord {
            partition: partition.to_string(),
            offset,
            doc_id: err.doc_id.clone(),
            reason: err.reason.clone(),
            raw: err.raw.clone(),
        };
        let line = serde_json::to_string(&record)
            .map_err(|e| MigrateError::Io(format!("serialize DLQ record: {e}")))?;
        let mut guard = mutex.lock().unwrap();
        writeln!(guard, "{line}")?;
        guard.flush()?;
        Ok(())
    }

    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    pub fn is_enabled(&self) -> bool {
        self.writer.is_some()
    }
}
