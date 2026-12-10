//! Atomic checkpoint store for resumable migrations.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::connector::MigrateError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionStatus {
    Pending,
    InProgress,
    Completed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionCheckpoint {
    pub status: PartitionStatus,
    /// Last 1-based record offset durably written (or DLQ'd) in this partition.
    pub last_offset: u64,
    pub docs_written: u64,
    pub docs_failed: u64,
}

impl Default for PartitionCheckpoint {
    fn default() -> Self {
        Self {
            status: PartitionStatus::Pending,
            last_offset: 0,
            docs_written: 0,
            docs_failed: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckpointState {
    pub version: u32,
    pub source_kind: String,
    pub source_uri: String,
    pub namespace: String,
    pub partitions: BTreeMap<String, PartitionCheckpoint>,
}

/// Thread-safe checkpoint store backed by an atomic JSON file (temp file +
/// rename on every flush so a mid-run crash never corrupts state).
pub struct CheckpointStore {
    path: Option<PathBuf>,
    state: Mutex<CheckpointState>,
}

impl CheckpointStore {
    /// Create a new store or load an existing checkpoint file when `resume` is true.
    pub fn open(
        path: Option<PathBuf>,
        resume: bool,
        source_kind: &str,
        source_uri: &str,
        namespace: &str,
    ) -> Result<Self, MigrateError> {
        let state = if let Some(p) = &path {
            if resume && p.exists() {
                let raw = fs::read_to_string(p).map_err(|e| {
                    MigrateError::Checkpoint(format!(
                        "failed to read checkpoint {}: {e}",
                        p.display()
                    ))
                })?;
                let loaded: CheckpointState = serde_json::from_str(&raw).map_err(|e| {
                    MigrateError::Checkpoint(format!("corrupt checkpoint {}: {e}", p.display()))
                })?;
                if loaded.namespace != namespace {
                    return Err(MigrateError::Checkpoint(format!(
                        "checkpoint {} is for namespace {:?}, not {:?}",
                        p.display(),
                        loaded.namespace,
                        namespace
                    )));
                }
                loaded
            } else {
                CheckpointState {
                    version: 1,
                    source_kind: source_kind.to_string(),
                    source_uri: source_uri.to_string(),
                    namespace: namespace.to_string(),
                    partitions: BTreeMap::new(),
                }
            }
        } else {
            CheckpointState {
                version: 1,
                source_kind: source_kind.to_string(),
                source_uri: source_uri.to_string(),
                namespace: namespace.to_string(),
                partitions: BTreeMap::new(),
            }
        };

        Ok(Self {
            path,
            state: Mutex::new(state),
        })
    }

    pub fn partition_state(&self, partition_id: &str) -> PartitionCheckpoint {
        let guard = self.state.lock().unwrap();
        guard
            .partitions
            .get(partition_id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn record_progress(
        &self,
        partition_id: &str,
        last_offset: u64,
        delta_written: u64,
        delta_failed: u64,
    ) -> Result<(), MigrateError> {
        let mut guard = self.state.lock().unwrap();
        let entry = guard
            .partitions
            .entry(partition_id.to_string())
            .or_default();
        entry.status = PartitionStatus::InProgress;
        entry.last_offset = entry.last_offset.max(last_offset);
        entry.docs_written += delta_written;
        entry.docs_failed += delta_failed;
        self.persist(&guard)
    }

    pub fn mark_completed(
        &self,
        partition_id: &str,
        final_offset: u64,
    ) -> Result<(), MigrateError> {
        let mut guard = self.state.lock().unwrap();
        let entry = guard
            .partitions
            .entry(partition_id.to_string())
            .or_default();
        entry.status = PartitionStatus::Completed;
        entry.last_offset = entry.last_offset.max(final_offset);
        self.persist(&guard)
    }

    pub fn snapshot(&self) -> CheckpointState {
        self.state.lock().unwrap().clone()
    }

    fn persist(&self, state: &CheckpointState) -> Result<(), MigrateError> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        write_atomic(path, state)
    }
}

fn write_atomic(path: &Path, state: &CheckpointState) -> Result<(), MigrateError> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|e| {
                MigrateError::Checkpoint(format!(
                    "failed to create checkpoint dir {}: {e}",
                    parent.display()
                ))
            })?;
        }
    }
    let tmp = path.with_extension("ckpt.tmp");
    let bytes = serde_json::to_vec_pretty(state)
        .map_err(|e| MigrateError::Checkpoint(format!("serialize checkpoint: {e}")))?;
    fs::write(&tmp, bytes).map_err(|e| {
        MigrateError::Checkpoint(format!("write temp checkpoint {}: {e}", tmp.display()))
    })?;
    fs::rename(&tmp, path).map_err(|e| {
        MigrateError::Checkpoint(format!(
            "atomic rename {} -> {}: {e}",
            tmp.display(),
            path.display()
        ))
    })?;
    Ok(())
}
