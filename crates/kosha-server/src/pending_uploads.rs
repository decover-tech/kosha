//! Pending-upload journal (#857): the segments this node has started
//! uploading to S3 but not yet seen committed (`_COMMIT` landed).
//!
//! A publication uploads every segment, `_COMMIT` last, before it commits
//! the manifest that names it, so a segment a committed manifest lists is
//! durable. The only segments boot needs to look at are the ones an upload
//! was in flight for when the previous process stopped. Each one is a
//! marker file under `{data_dir}/_pending_uploads/`, written (and fsynced)
//! before the upload starts and removed once its `_COMMIT` lands, so boot
//! checks those instead of every segment of every manifest.

use std::path::{Path, PathBuf};

use kosha_core::{KoshaError, NamespaceId, SegmentId};
use serde::{Deserialize, Serialize};

/// Directory under `data_dir`. Not cache content (`kosha-cache` skips it).
pub(crate) const DIR: &str = "_pending_uploads";

/// One segment whose upload has not been confirmed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PendingUpload {
    /// The segment's home namespace (a `synced_segments` key).
    pub namespace: NamespaceId,
    pub segment: SegmentId,
    /// Segment directory relative to `data_dir`.
    pub rel_dir: String,
}

pub(crate) struct PendingUploads {
    dir: PathBuf,
}

impl PendingUploads {
    pub(crate) fn new(data_dir: &Path) -> Self {
        Self {
            dir: data_dir.join(DIR),
        }
    }

    fn marker(&self, namespace: &NamespaceId, segment: &SegmentId) -> PathBuf {
        // FNV-1a over the key: namespaces nest (`a/b`) and segment ids are
        // only unique within their namespace.
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in namespace.0.bytes().chain([0]).chain(segment.0.bytes()) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        let name: String = segment
            .0
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .take(120)
            .collect();
        self.dir.join(format!("{hash:016x}-{name}.json"))
    }

    /// Durably record `entries` before their upload starts.
    pub(crate) fn record(&self, entries: &[PendingUpload]) -> Result<(), KoshaError> {
        if entries.is_empty() {
            return Ok(());
        }
        std::fs::create_dir_all(&self.dir)?;
        for entry in entries {
            let path = self.marker(&entry.namespace, &entry.segment);
            let tmp = path.with_extension("tmp");
            let bytes =
                serde_json::to_vec(entry).map_err(|e| KoshaError::Io(std::io::Error::other(e)))?;
            let file = std::fs::File::create(&tmp)?;
            std::io::Write::write_all(&mut &file, &bytes)?;
            file.sync_all()?;
            std::fs::rename(&tmp, &path)?;
        }
        std::fs::File::open(&self.dir)?.sync_all()?;
        Ok(())
    }

    /// The upload of `segment` committed. A marker that outlives this (a
    /// crash before the unlink reaches disk) only costs boot one check.
    pub(crate) fn confirm(&self, namespace: &NamespaceId, segment: &SegmentId) {
        let path = self.marker(namespace, segment);
        if let Err(e) = std::fs::remove_file(&path) {
            if e.kind() != std::io::ErrorKind::NotFound {
                eprintln!(
                    "WARN: pending-upload journal: cannot remove {}: {e}",
                    path.display()
                );
            }
        }
    }

    /// Every recorded entry. Unreadable markers (and leftover `.tmp`
    /// files of a record that never completed) are removed: their upload
    /// never started.
    pub(crate) fn entries(&self) -> Vec<PendingUpload> {
        let Ok(read) = std::fs::read_dir(&self.dir) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for item in read.flatten() {
            let path = item.path();
            let parsed = (path.extension().is_some_and(|e| e == "json"))
                .then(|| std::fs::read(&path).ok())
                .flatten()
                .and_then(|bytes| serde_json::from_slice::<PendingUpload>(&bytes).ok());
            match parsed {
                Some(entry) => out.push(entry),
                None => {
                    eprintln!(
                        "WARN: pending-upload journal: dropping unreadable {}",
                        path.display()
                    );
                    let _ = std::fs::remove_file(&path);
                }
            }
        }
        out.sort_by(|a, b| (&a.namespace.0, &a.segment.0).cmp(&(&b.namespace.0, &b.segment.0)));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(ns: &str, seg: &str) -> PendingUpload {
        PendingUpload {
            namespace: NamespaceId(ns.into()),
            segment: SegmentId(seg.into()),
            rel_dir: format!("{ns}/{seg}"),
        }
    }

    #[test]
    fn record_confirm_and_list() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-pending-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let journal = PendingUploads::new(&dir);
        assert!(journal.entries().is_empty(), "no directory yet");
        let a = entry("t/docs", "t_docs-1");
        let b = entry("t", "docs-1");
        let c = entry("t_docs", "t_docs-1");
        journal.record(&[a.clone(), b.clone(), c.clone()]).unwrap();
        std::fs::write(dir.join(DIR).join("x.tmp"), b"partial").unwrap();
        let mut want = vec![b.clone(), a.clone(), c.clone()];
        want.sort_by(|x, y| (&x.namespace.0, &x.segment.0).cmp(&(&y.namespace.0, &y.segment.0)));
        assert_eq!(journal.entries(), want);
        assert!(
            !dir.join(DIR).join("x.tmp").exists(),
            "leftover tmp removed"
        );
        journal.confirm(&a.namespace, &a.segment);
        journal.confirm(&a.namespace, &a.segment);
        assert_eq!(journal.entries().len(), 2);
        // Survives a "restart".
        assert_eq!(PendingUploads::new(&dir).entries().len(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
