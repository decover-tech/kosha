//! Lower-bound read tokens and the coverage of a pinned search view.
//!
//! A WAL sequence is meaningful only within its origin. Manifest versions are
//! monotonic across namespace recreation; the server also checks the control
//! store's retired version to reject tokens from deleted incarnations.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{Manifest, NamespaceId};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadToken {
    pub version: u32,
    pub namespace: NamespaceId,
    pub manifest_version: u64,
    pub wal_origin: String,
    pub wal_sequence: u64,
}

impl ReadToken {
    pub fn validate_for(&self, namespace: &NamespaceId) -> Result<(), &'static str> {
        if self.version != 1 {
            return Err("unsupported read token version");
        }
        if &self.namespace != namespace {
            return Err("read token belongs to another namespace");
        }
        if self.wal_origin.is_empty() || self.wal_origin.len() > 256 {
            return Err("invalid read token WAL origin");
        }
        Ok(())
    }

    pub fn is_retired(&self, retired_version: Option<u64>) -> bool {
        retired_version.is_some_and(|retired| self.manifest_version <= retired)
    }
}

/// Descriptor of one shard's pinned manifest (including schema and deletion
/// generations) and optional immutable tail. Ownership/pinning lives in the
/// server's SearchView. This is not a cross-shard transaction or a persistent
/// time-travel handle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadSnapshot {
    pub namespace: NamespaceId,
    pub manifest_version: u64,
    pub wal_checkpoints: BTreeMap<String, u64>,
    pub tail_fingerprint: Option<String>,
}

impl ReadSnapshot {
    pub fn from_manifest(namespace: NamespaceId, manifest: &Manifest) -> Self {
        let mut wal_checkpoints = manifest.wal_checkpoints.clone();
        if let Some(origin) = &manifest.wal_origin {
            wal_checkpoints.insert(origin.clone(), manifest.wal_checkpoint_for(origin));
        }
        Self {
            namespace,
            manifest_version: manifest.version,
            wal_checkpoints,
            tail_fingerprint: None,
        }
    }

    pub fn covers(&self, token: &ReadToken) -> bool {
        token.validate_for(&self.namespace).is_ok()
            && self.manifest_version >= token.manifest_version
            && self
                .wal_checkpoints
                .get(&token.wal_origin)
                .copied()
                .unwrap_or(0)
                >= token.wal_sequence
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coverage_requires_namespace_origin_and_manifest_floor() {
        let snapshot = ReadSnapshot {
            namespace: NamespaceId("a/docs".into()),
            manifest_version: 7,
            wal_checkpoints: BTreeMap::from([("writer-a".into(), 100)]),
            tail_fingerprint: None,
        };
        let mut token = ReadToken {
            version: 1,
            namespace: snapshot.namespace.clone(),
            manifest_version: 6,
            wal_origin: "writer-a".into(),
            wal_sequence: 100,
        };
        assert!(snapshot.covers(&token));
        token.wal_origin = "writer-b".into();
        assert!(!snapshot.covers(&token));
        token.wal_origin = "writer-a".into();
        token.wal_sequence = 101;
        assert!(!snapshot.covers(&token));
        token.wal_sequence = 100;
        token.manifest_version = 8;
        assert!(!snapshot.covers(&token));
        token.manifest_version = 6;
        token.namespace = NamespaceId("b/docs".into());
        assert!(!snapshot.covers(&token));
        assert!(token.is_retired(Some(6)));
        assert!(!token.is_retired(Some(5)));
        assert!(!token.is_retired(None));
    }
}
