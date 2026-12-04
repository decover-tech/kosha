//! Per-namespace deletion snapshots (#858).
//!
//! A manifest names one deletion bitmap object per segment with deletes.
//! Loading a namespace used to read every one of them: ~22K S3 GETs at
//! boot on a large cell (#847). A deletion snapshot
//! ([`kosha_core::deletes::DeletionSnapshot`]) holds all of a namespace's
//! bitmaps in one object, `{ns}/_deletion_snapshot.kds`, so a load costs one
//! GET plus one per bitmap the snapshot does not hold.
//!
//! The snapshot is a cache keyed by segment *and* generation, and every
//! bitmap taken from it is checked against the generation's SHA-256 the
//! manifest names. It is therefore never committed with the manifest:
//! writers rewrite it in the background, at most once per
//! `KOSHA_DELETION_SNAPSHOT_INTERVAL_MS` per namespace, from the deletes
//! they hold in memory. A stale, missing, half-written or corrupt snapshot
//! only means more per-segment reads (the old path), never a missing
//! delete.
//!
//! Settings:
//! * `KOSHA_DELETION_SNAPSHOT=off` reads and writes none (every load reads
//!   each bitmap, as before).
//! * `KOSHA_DELETION_SNAPSHOT_MIN_VECTORS` (default 16): namespaces with
//!   fewer deletion vectors neither get a snapshot nor look for one; their
//!   load is a handful of reads anyway.
//! * `KOSHA_DELETION_SNAPSHOT_INTERVAL_MS` (default 60000): how often a
//!   writer rewrites one namespace's snapshot at most.

use crate::AppState;
use kosha_core::deletes::{self, DeletionSnapshot, DeletionVector, HydrateStats};
use kosha_core::{KoshaError, Manifest, NamespaceId, SegmentId};
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// `KOSHA_BOOT_LAZY_NAMESPACES`: whether a query replica skips the boot
/// restore and loads each namespace on first use. On by default; `off`
/// restores every namespace before listening, as before. Writing roles
/// always restore at boot: their deletes must be complete before any write
/// or publish touches a namespace.
pub(crate) fn lazy_boot_from_env(query_role: bool) -> bool {
    query_role && parse_lazy(std::env::var("KOSHA_BOOT_LAZY_NAMESPACES").ok().as_deref())
}

fn parse_lazy(value: Option<&str>) -> bool {
    !value
        .map(|v| v.trim().to_ascii_lowercase())
        .is_some_and(|v| matches!(v.as_str(), "off" | "false" | "0"))
}

pub(crate) const DEFAULT_MIN_VECTORS: usize = 16;
pub(crate) const DEFAULT_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Settings {
    pub enabled: bool,
    pub min_vectors: usize,
    pub interval: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            enabled: true,
            min_vectors: DEFAULT_MIN_VECTORS,
            interval: DEFAULT_INTERVAL,
        }
    }
}

impl Settings {
    pub(crate) fn from_env() -> Self {
        let var = |name: &str| std::env::var(name).ok();
        Self::parse(
            var("KOSHA_DELETION_SNAPSHOT").as_deref(),
            var("KOSHA_DELETION_SNAPSHOT_MIN_VECTORS").as_deref(),
            var("KOSHA_DELETION_SNAPSHOT_INTERVAL_MS").as_deref(),
        )
    }

    fn parse(enabled: Option<&str>, min_vectors: Option<&str>, interval_ms: Option<&str>) -> Self {
        let defaults = Self::default();
        let off = enabled
            .map(|v| v.trim().to_ascii_lowercase())
            .is_some_and(|v| matches!(v.as_str(), "off" | "false" | "0"));
        Self {
            enabled: !off,
            min_vectors: min_vectors
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(defaults.min_vectors),
            interval: interval_ms
                .and_then(|v| v.trim().parse().ok())
                .map(Duration::from_millis)
                .unwrap_or(defaults.interval),
        }
    }

    /// Whether `manifest` is large enough to have (and look for) a
    /// snapshot.
    pub(crate) fn applies(&self, manifest: &Manifest) -> bool {
        self.enabled && manifest.deletion_vectors.len() >= self.min_vectors.max(1)
    }
}

/// Where a namespace's bitmaps and snapshot live: S3 when configured, else
/// the data directory.
#[derive(Clone, Copy)]
pub(crate) struct Store<'a> {
    pub data_dir: &'a Path,
    #[cfg(feature = "s3")]
    pub s3: Option<&'a crate::s3_storage::S3Storage>,
}

impl Store<'_> {
    /// One deletion bitmap, from where the manifest of `ns` says it lives.
    pub(crate) fn read_vector(
        &self,
        ns: &NamespaceId,
        segment: &SegmentId,
        vector: &DeletionVector,
    ) -> Result<Vec<u8>, KoshaError> {
        let path = vector.path(ns, segment)?;
        #[cfg(feature = "s3")]
        if let Some(s3) = self.s3 {
            use kosha_core::StorageBackend;
            return s3.read(&path);
        }
        Ok(std::fs::read(self.data_dir.join(path))?)
    }

    /// `ns`'s snapshot, or `None` when there is none or it cannot be used.
    /// Read past any local copy: the path is overwritten in place.
    pub(crate) fn read_snapshot(&self, ns: &NamespaceId) -> Option<DeletionSnapshot> {
        let path = deletes::snapshot_path(ns);
        #[cfg(feature = "s3")]
        let bytes = match self.s3 {
            Some(s3) => s3.read_uncached(&path),
            None => std::fs::read(self.data_dir.join(&path)).map_err(KoshaError::from),
        };
        #[cfg(not(feature = "s3"))]
        let bytes = std::fs::read(self.data_dir.join(&path)).map_err(KoshaError::from);
        let bytes = match bytes {
            Ok(bytes) => bytes,
            Err(KoshaError::NotFound(_)) => return None,
            Err(KoshaError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => return None,
            Err(e) => {
                eprintln!(
                    "WARN: deletion snapshot of namespace {} unreadable ({e}); reading each \
                     deletion bitmap instead",
                    ns.0
                );
                return None;
            }
        };
        match DeletionSnapshot::decode(&bytes) {
            Ok(snapshot) => Some(snapshot),
            Err(e) => {
                eprintln!(
                    "WARN: deletion snapshot of namespace {} is corrupt ({e}, {} bytes); \
                     reading each deletion bitmap instead",
                    ns.0,
                    bytes.len()
                );
                None
            }
        }
    }

    /// Replace `ns`'s snapshot. One PUT on S3; a temporary file renamed
    /// into place locally. Either way a reader sees the old object or the
    /// new one whole, and a torn one would fail its checksum anyway.
    pub(crate) fn write_snapshot(
        &self,
        ns: &NamespaceId,
        snapshot: &DeletionSnapshot,
    ) -> Result<(), KoshaError> {
        let path = deletes::snapshot_path(ns);
        let bytes = snapshot.encode();
        #[cfg(feature = "s3")]
        if let Some(s3) = self.s3 {
            return s3.upload_object(&path, bytes);
        }
        let target = self.data_dir.join(&path);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        static TMP: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let tmp = target.with_extension(format!(
            "kds.tmp-{}-{}",
            std::process::id(),
            TMP.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let written = (|| {
            use std::io::Write;
            let mut file = std::fs::File::create(&tmp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            std::fs::rename(&tmp, &target)
        })();
        if written.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        Ok(written?)
    }

    /// Resolve `manifest`'s deletes: the snapshot when the namespace is
    /// large enough to have one, then every bitmap it does not hold, on up
    /// to `concurrency` threads. Fails, leaving `manifest` untouched, when
    /// any bitmap cannot be read, exactly like [`deletes::hydrate`].
    pub(crate) fn load(
        &self,
        settings: &Settings,
        concurrency: usize,
        ns: &NamespaceId,
        manifest: &mut Manifest,
    ) -> Result<HydrateStats, KoshaError> {
        let snapshot = settings
            .applies(manifest)
            .then(|| self.read_snapshot(ns))
            .flatten();
        let missing: Vec<(&SegmentId, &DeletionVector)> = manifest
            .deletion_vectors
            .iter()
            .filter(|(segment, vector)| {
                !snapshot.as_ref().is_some_and(|s| s.covers(segment, vector))
            })
            .collect();
        let read = crate::boot_restore::run_parallel(&missing, concurrency, |(segment, vector)| {
            self.read_vector(ns, segment, vector)
        });
        let mut read: HashMap<SegmentId, Result<Vec<u8>, KoshaError>> = missing
            .iter()
            .map(|(segment, _)| (*segment).clone())
            .zip(read)
            .collect();
        deletes::hydrate_with_snapshot(manifest, snapshot.as_ref(), |segment, vector| {
            // A snapshot entry that failed to decode was not read above.
            read.remove(segment)
                .unwrap_or_else(|| self.read_vector(ns, segment, vector))
        })
    }
}

/// What a writer still has to do: namespaces published since their
/// snapshot was last written, and when and what it last wrote.
pub(crate) struct Writer {
    pub(crate) settings: Settings,
    dirty: Mutex<HashSet<NamespaceId>>,
    /// Last write per namespace, and a fingerprint of the (segment,
    /// generation) pairs it held, so an unchanged set is not rewritten.
    written: Mutex<HashMap<NamespaceId, (Instant, u64)>>,
}

impl Writer {
    pub(crate) fn new(settings: Settings) -> Self {
        Self {
            settings,
            dirty: Mutex::new(HashSet::new()),
            written: Mutex::new(HashMap::new()),
        }
    }

    /// `ns` committed a manifest: its snapshot may be stale.
    pub(crate) fn note(&self, ns: &NamespaceId) {
        if self.settings.enabled {
            self.dirty.lock().unwrap().insert(ns.clone());
        }
    }

    fn fingerprint(snapshot: &DeletionSnapshot) -> u64 {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        for key in snapshot.keys() {
            key.hash(&mut hasher);
        }
        hasher.finish()
    }
}

impl AppState {
    pub(crate) fn deletes_store(&self) -> Store<'_> {
        Store {
            data_dir: &self.data_dir,
            #[cfg(feature = "s3")]
            s3: self.s3_storage.as_ref(),
        }
    }

    /// Mark `ns` for a snapshot rewrite after a commit.
    pub(crate) fn note_deletion_snapshot(&self, ns: &NamespaceId) {
        self.deletion_snapshots.note(ns);
    }

    /// Rewrite the snapshot of every namespace marked since its last
    /// write, from the deletes this writer holds in memory. A namespace
    /// written less than the interval ago stays marked for a later pass,
    /// unless `force`. Returns how many snapshots were written.
    pub(crate) fn write_due_deletion_snapshots(&self, force: bool) -> usize {
        let writer = &self.deletion_snapshots;
        let due: Vec<NamespaceId> = writer.dirty.lock().unwrap().drain().collect();
        let mut written = 0;
        for ns in due {
            let recent = writer
                .written
                .lock()
                .unwrap()
                .get(&ns)
                .is_some_and(|(at, _)| at.elapsed() < writer.settings.interval);
            if recent && !force {
                writer.note(&ns);
                continue;
            }
            match self.write_deletion_snapshot(&ns) {
                Ok(true) => written += 1,
                Ok(false) => {}
                Err(e) => {
                    eprintln!(
                        "WARN: deletion snapshot of namespace {} not written ({e}); \
                         will retry",
                        ns.0
                    );
                    writer.note(&ns);
                }
            }
        }
        written
    }

    /// Write `ns`'s snapshot now if it has enough deletion vectors and they
    /// changed since the last write. `Ok(true)` when written.
    fn write_deletion_snapshot(&self, ns: &NamespaceId) -> Result<bool, KoshaError> {
        let writer = &self.deletion_snapshots;
        // A namespace deleted meanwhile is gone from the indexer: nothing
        // to write into its erased prefix.
        let Some(manifest) = self.indexer.manifest_shared(ns) else {
            writer.written.lock().unwrap().remove(ns);
            return Ok(false);
        };
        if !writer.settings.applies(&manifest) {
            return Ok(false);
        }
        let (snapshot, skipped) = DeletionSnapshot::from_manifest(&manifest)?;
        drop(manifest);
        let fingerprint = Writer::fingerprint(&snapshot);
        if writer
            .written
            .lock()
            .unwrap()
            .get(ns)
            .is_some_and(|(_, last)| *last == fingerprint)
        {
            return Ok(false);
        }
        let started = Instant::now();
        self.deletes_store().write_snapshot(ns, &snapshot)?;
        writer
            .written
            .lock()
            .unwrap()
            .insert(ns.clone(), (Instant::now(), fingerprint));
        println!(
            "deletion snapshot written: ns={} bitmaps={} left_out={skipped} ms={:.1}",
            ns.0,
            snapshot.len(),
            started.elapsed().as_secs_f64() * 1e3
        );
        Ok(true)
    }

    /// Start the background snapshot writer on a role that commits
    /// manifests. The thread holds only a `Weak` and exits with the state.
    pub(crate) fn spawn_deletion_snapshot_writer(self: &Arc<Self>) {
        if self.role == crate::role::Role::Query || !self.deletion_snapshots.settings.enabled {
            return;
        }
        let tick = (self.deletion_snapshots.settings.interval / 4)
            .clamp(Duration::from_millis(250), Duration::from_secs(15));
        let weak = Arc::downgrade(self);
        std::thread::Builder::new()
            .name("kosha-deletion-snapshots".into())
            .spawn(move || loop {
                std::thread::sleep(tick);
                let Some(state) = weak.upgrade() else {
                    return;
                };
                state.write_due_deletion_snapshots(false);
            })
            .expect("failed to spawn deletion snapshot writer thread");
    }

    /// The lock one namespace's manifest loads take on a query replica.
    pub(crate) fn namespace_load_lock(&self, ns: &NamespaceId) -> Arc<Mutex<()>> {
        Arc::clone(
            self.namespace_loads
                .lock()
                .unwrap()
                .entry(ns.clone())
                .or_default(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_parse() {
        assert_eq!(Settings::parse(None, None, None), Settings::default());
        let off = Settings::parse(Some(" OFF "), Some("4"), Some("250"));
        assert!(!off.enabled);
        assert_eq!(off.min_vectors, 4);
        assert_eq!(off.interval, Duration::from_millis(250));
        assert!(Settings::parse(Some("on"), Some("x"), Some("y")) == Settings::default());
        let mut manifest = Manifest::empty(1);
        let zero = Settings::parse(None, Some("0"), None);
        assert!(!zero.applies(&manifest), "no vectors, nothing to snapshot");
        let (vector, _) = DeletionVector::encode(&HashSet::from([1])).unwrap();
        manifest
            .deletion_vectors
            .insert(SegmentId("s".into()), vector);
        assert!(zero.applies(&manifest));
        assert!(!Settings::default().applies(&manifest));
        assert!(!off.applies(&manifest));
    }
}
