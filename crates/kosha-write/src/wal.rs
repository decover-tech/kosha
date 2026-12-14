//! Write-ahead log for buffered documents and deletes (DESIGN.md §7).
//!
//! Every record gets its own log sequence number (LSN). Concurrent appends
//! are group-committed: one leader writes every queued record into a single
//! WAL file, fsyncs it once and then acknowledges every caller the file
//! covers. A namespace manifest's `wal_checkpoint` is the highest LSN its
//! segments contain; a file is reclaimed only when every namespace with a
//! record in it has a published checkpoint at or past that record.
//!
//! On-disk formats, all little-endian:
//! - v3 (written now): a file holds one or more frames, each
//!   `magic u32 | version=3 u32 | lsn u64 | len u64 | crc32c u32 | payload`.
//!   The CRC covers the LSN bytes and the payload. The payload is a binary
//!   record; vector fields are stored as raw f32 (see [`encode_record`]).
//! - v2: one frame per file, `magic | version=2 | len u64 | crc32c | JSON`.
//! - v1: unchecksummed binary records.
//!
//! v1 and v2 files remain readable; their records take the LSN in the file
//! name. A torn final file keeps every complete frame and drops only the
//! incomplete tail; a corrupt complete frame fails recovery closed.
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use kosha_core::{Document, DocumentId, Field, FieldType, KoshaError, NamespaceId, WalRecord};

pub fn durable_write(path: &std::path::Path, bytes: &[u8]) -> Result<(), KoshaError> {
    use std::io::Write;
    let temporary = path.with_extension("tmp");
    let mut file = std::fs::File::create(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    std::fs::rename(&temporary, path)?;
    std::fs::File::open(path.parent().unwrap())?.sync_all()?;
    Ok(())
}

const MAGIC: u32 = 0x4B57414C;
const VERSION: u32 = 3;
/// v4 WAL frame: identical header to v3, payload is Zstd-compressed binary record
/// (Phase V.2). Readers transparently decode both v3 and v4 frames.
const VERSION_ZSTD: u32 = 4;
/// magic + version + lsn + len + crc.
const FRAME_HEADER: usize = 4 + 4 + 8 + 8 + 4;

/// Durable storage for WAL files. A file is keyed by an LSN no greater than
/// its first record's ([`LocalWalStore`] uses exactly the first record's
/// LSN). [`WalWriter`] decides which files a checkpoint covers; the store
/// only persists, lists, reads and deletes them. Implementations:
/// [`LocalWalStore`] (local disk) and
/// [`ObjectWalStore`](crate::object_wal::ObjectWalStore) (S3, #236).
pub trait WalStore: Send + Sync + std::fmt::Debug {
    /// Atomically and durably persist one group-commit file. Returns only
    /// after the bytes survive a crash; a failure leaves no visible file.
    /// A [`conditional`](Self::conditional) store never replaces an
    /// existing key: it fails with [`std::io::ErrorKind::AlreadyExists`].
    fn append_batch(&self, first_lsn: u64, bytes: &[u8]) -> Result<(), KoshaError>;
    /// `true` when `append_batch` is a create-if-absent (S3
    /// `If-None-Match: *`) on a store other writers can reach. The writer
    /// then keys each group by the first LSN after the previous group, so
    /// two writers on one stream race for the same key and exactly one
    /// wins (see [`WalWriter`]).
    fn conditional(&self) -> bool {
        false
    }
    /// Write-once metadata (`origin`): create `name` unless it exists; an
    /// existing value is kept and is not an error.
    fn create_meta(&self, name: &str, bytes: &[u8]) -> Result<(), KoshaError> {
        match self.read_meta(name)? {
            Some(_) => Ok(()),
            None => self.write_meta(name, bytes),
        }
    }
    /// Create `name` unless it exists: `Ok(false)` when it already did.
    /// Only a [`conditional`](Self::conditional) store must make this
    /// atomic (two writers creating one name: exactly one gets `true`);
    /// the writer uses it for stream epochs, which only those stores claim.
    fn try_create_meta(&self, name: &str, bytes: &[u8]) -> Result<bool, KoshaError> {
        match self.read_meta(name)? {
            Some(_) => Ok(false),
            None => self.write_meta(name, bytes).map(|()| true),
        }
    }
    /// First LSNs of every WAL file, ascending.
    fn list(&self) -> Result<Vec<u64>, KoshaError>;
    fn read(&self, first_lsn: u64) -> Result<Vec<u8>, KoshaError>;
    /// Delete files fully covered by published checkpoints. Missing files
    /// are not an error.
    fn delete(&self, first_lsns: &[u64]) -> Result<(), KoshaError>;
    /// Whether [`Self::delete`] of a key removes that key's records. False
    /// when keys share a physical file (append-only local files): the
    /// records stay until every key of the file is deleted.
    fn delete_removes_records(&self) -> bool {
        true
    }
    /// Keep only the first `complete_len` bytes (whole frames) of a final
    /// file that ends in a torn frame, preserving the original bytes out of
    /// the replay set, so later appends cannot turn the torn frame into a
    /// corrupt middle record.
    fn truncate_torn_tail(&self, first_lsn: u64, complete_len: usize) -> Result<(), KoshaError>;
    /// Small metadata blobs (`origin`, `sequence`).
    fn read_meta(&self, name: &str) -> Result<Option<Vec<u8>>, KoshaError>;
    fn write_meta(&self, name: &str, bytes: &[u8]) -> Result<(), KoshaError>;
    /// Delete meta entries; missing ones are not an error. Only stores that
    /// hold per-epoch entries (conditional ones) need it.
    fn delete_meta(&self, _names: &[String]) -> Result<(), KoshaError> {
        Ok(())
    }
    /// Whether this store writes directly to `dir` on local disk (so
    /// `Indexer::with_wal_stores` does not attempt to migrate `dir` into itself).
    fn is_local_dir(&self, _dir: &Path) -> bool {
        false
    }
}

/// Default roll size (64 MiB) for append-only [`LocalWalStore`] files
/// (`KOSHA_LOCAL_WAL_ROLL_BYTES`). Setting `0` reverts to one file per group
/// commit (`durable_write` with temp + rename + dir fsync).
pub const DEFAULT_LOCAL_WAL_ROLL_BYTES: u64 = 64 * 1024 * 1024;

/// Parse `KOSHA_LOCAL_WAL_ROLL_BYTES` (default 64 MiB; `0` disables append-only
/// coalescing and writes one file per group commit).
pub fn local_wal_roll_bytes_from_env() -> u64 {
    parse_local_wal_roll_bytes(std::env::var("KOSHA_LOCAL_WAL_ROLL_BYTES").ok().as_deref())
}

fn parse_local_wal_roll_bytes(raw: Option<&str>) -> u64 {
    raw.and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_LOCAL_WAL_ROLL_BYTES)
}

#[derive(Debug)]
struct ActiveWalFile {
    file_lsn: u64,
    last_key: u64,
    bytes_written: u64,
    file: std::fs::File,
}

#[derive(Debug, Default)]
struct AppendState {
    active: Option<ActiveWalFile>,
    /// Logical batch key (`first_lsn`) -> physical file key (`file_lsn`).
    key_to_file: HashMap<u64, u64>,
    /// Physical file key -> logical batch keys still live (not yet deleted).
    live_keys: HashMap<u64, std::collections::HashSet<u64>>,
}

/// WAL files in one local directory: `wal-{first_lsn:020x}.wal`.
///
/// With `roll_bytes == 0` ([`Self::new`]), every group commit writes a
/// separate file via [`durable_write`] (temp + fsync + rename + dir fsync).
/// With `roll_bytes > 0` ([`Self::append_only`]), consecutive group commits
/// append CRC32C-checked v3/v4 frames to one open `.wal` file with a single
/// `sync_data()` per commit, rolling (with one dir fsync) every `roll_bytes`.
#[derive(Debug, Clone)]
pub struct LocalWalStore {
    dir: PathBuf,
    roll_bytes: u64,
    append: Arc<Mutex<AppendState>>,
}

impl LocalWalStore {
    pub fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            roll_bytes: 0,
            append: Arc::new(Mutex::new(AppendState::default())),
        }
    }

    /// Append-only local WAL store: coalesces consecutive group commits into an
    /// open `wal-{file_lsn:020x}.wal` file using `sync_data()`, rolling to a
    /// new file once `bytes_written >= roll_bytes` (or falling back to
    /// [`durable_write`] when `roll_bytes == 0`).
    pub fn append_only(dir: PathBuf, roll_bytes: u64) -> Self {
        Self {
            dir,
            roll_bytes,
            append: Arc::new(Mutex::new(AppendState::default())),
        }
    }

    fn path(&self, first_lsn: u64) -> PathBuf {
        self.dir.join(format!("wal-{first_lsn:020x}.wal"))
    }
}

impl WalStore for LocalWalStore {
    fn delete_removes_records(&self) -> bool {
        self.roll_bytes == 0
    }

    fn is_local_dir(&self, dir: &Path) -> bool {
        self.dir == dir
    }

    fn append_batch(&self, first_lsn: u64, bytes: &[u8]) -> Result<(), KoshaError> {
        if self.roll_bytes == 0 {
            kosha_core::create_dir_named(&self.dir)?;
            return durable_write(&self.path(first_lsn), bytes);
        }
        use std::io::Write;
        let mut st = self.append.lock().unwrap();
        // Sentinel keys (e.g. GATE_KEY / seal markers) always get their own file.
        if first_lsn >= u64::MAX - 1024 {
            st.active = None;
            kosha_core::create_dir_named(&self.dir)?;
            return durable_write(&self.path(first_lsn), bytes);
        }
        let can_append = st.active.as_ref().is_some_and(|act| {
            first_lsn > act.last_key
                && act.bytes_written.saturating_add(bytes.len() as u64) <= self.roll_bytes
        });
        if can_append {
            let file_lsn = {
                let act = st.active.as_mut().expect("checked above");
                if let Err(err) = act
                    .file
                    .write_all(bytes)
                    .and_then(|()| act.file.sync_data())
                {
                    // Drop the active handle so the next attempt rolls a clean file
                    // instead of appending past a partial write.
                    st.active = None;
                    return Err(err.into());
                }
                act.last_key = first_lsn;
                act.bytes_written = act.bytes_written.saturating_add(bytes.len() as u64);
                act.file_lsn
            };
            st.key_to_file.insert(first_lsn, file_lsn);
            st.live_keys.entry(file_lsn).or_default().insert(first_lsn);
            return Ok(());
        }

        // Roll to a fresh file (one create + dir fsync per `roll_bytes`).
        st.active = None;
        kosha_core::create_dir_named(&self.dir)?;
        let path = self.path(first_lsn);
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::File::open(&self.dir)?.sync_all()?;
        st.active = Some(ActiveWalFile {
            file_lsn: first_lsn,
            last_key: first_lsn,
            bytes_written: bytes.len() as u64,
            file,
        });
        st.key_to_file.insert(first_lsn, first_lsn);
        st.live_keys.entry(first_lsn).or_default().insert(first_lsn);
        Ok(())
    }

    fn list(&self) -> Result<Vec<u64>, KoshaError> {
        let entries = match std::fs::read_dir(&self.dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut files = Vec::new();
        for entry in entries {
            let path = entry?.path();
            if path.extension().is_some_and(|e| e == "wal") {
                let lsn = path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .and_then(|s| s.strip_prefix("wal-"))
                    .and_then(|s| u64::from_str_radix(s, 16).ok())
                    .ok_or_else(|| KoshaError::NotFound("invalid WAL filename".into()))?;
                files.push(lsn);
            }
        }
        files.sort_unstable();
        Ok(files)
    }

    fn read(&self, first_lsn: u64) -> Result<Vec<u8>, KoshaError> {
        let file_lsn = if self.roll_bytes > 0 {
            self.append
                .lock()
                .unwrap()
                .key_to_file
                .get(&first_lsn)
                .copied()
                .unwrap_or(first_lsn)
        } else {
            first_lsn
        };
        Ok(std::fs::read(self.path(file_lsn))?)
    }

    fn delete(&self, first_lsns: &[u64]) -> Result<(), KoshaError> {
        if self.roll_bytes == 0 {
            for lsn in first_lsns {
                match std::fs::remove_file(self.path(*lsn)) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
            return Ok(());
        }
        let mut st = self.append.lock().unwrap();
        let mut to_remove = Vec::new();
        for lsn in first_lsns {
            if let Some(file_lsn) = st.key_to_file.remove(lsn) {
                let empty = if let Some(keys) = st.live_keys.get_mut(&file_lsn) {
                    keys.remove(lsn);
                    keys.is_empty()
                } else {
                    true
                };
                if empty {
                    st.live_keys.remove(&file_lsn);
                    if st.active.as_ref().is_some_and(|a| a.file_lsn == file_lsn) {
                        st.active = None;
                    }
                    to_remove.push(file_lsn);
                }
            } else {
                // Recovered file from before this process started.
                if st.active.as_ref().is_some_and(|a| a.file_lsn == *lsn) {
                    st.active = None;
                }
                to_remove.push(*lsn);
            }
        }
        drop(st);
        for file_lsn in to_remove {
            match std::fs::remove_file(self.path(file_lsn)) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    fn truncate_torn_tail(&self, first_lsn: u64, complete_len: usize) -> Result<(), KoshaError> {
        if self.roll_bytes > 0 {
            let mut st = self.append.lock().unwrap();
            if st.active.as_ref().is_some_and(|a| a.file_lsn == first_lsn) {
                st.active = None;
            }
        }
        let path = self.path(first_lsn);
        let torn = path.with_extension("torn");
        if complete_len == 0 {
            std::fs::rename(&path, &torn)?;
            std::fs::File::open(&self.dir)?.sync_all()?;
        } else {
            let bytes = std::fs::read(&path)?;
            durable_write(&torn, &bytes)?;
            durable_write(&path, &bytes[..complete_len])?;
        }
        Ok(())
    }

    fn read_meta(&self, name: &str) -> Result<Option<Vec<u8>>, KoshaError> {
        match std::fs::read(self.dir.join(name)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn write_meta(&self, name: &str, bytes: &[u8]) -> Result<(), KoshaError> {
        kosha_core::create_dir_named(&self.dir)?;
        durable_write(&self.dir.join(name), bytes)
    }
}

/// WAL payload compression (Phase V.2).
///
/// Configured by `KOSHA_WAL_COMPRESSION`: `"zstd"` (default, level 1),
/// `"zstd:<level>"` (e.g. `"zstd:3"`), or `"none"` / `"off"`. Compression runs
/// on caller threads outside the commit-leader lock, and falls back to an
/// uncompressed v3 frame whenever compression does not shrink the record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalCompression {
    None,
    Zstd(i32),
}

/// Group-commit tuning. `max_delay` is how long a commit leader waits for
/// more records once concurrent appends have been observed (the previous
/// group held more than one record); a lone writer never waits. A group is
/// cut early once it holds `max_bytes` of frames.
///
/// On a [`conditional`](WalStore::conditional) store (the S3 WAL) up to
/// `max_inflight_groups` groups, holding up to `max_inflight_bytes` of
/// frames, are being put at once; a local WAL commits one group at a time.
/// Groups are acknowledged in log order either way (see [`WalWriter`]).
#[derive(Debug, Clone)]
pub struct GroupCommitConfig {
    pub max_delay: Duration,
    pub max_bytes: usize,
    pub compression: WalCompression,
    pub max_inflight_groups: usize,
    pub max_inflight_bytes: usize,
}

/// Default `max_inflight_groups`. With `D` slots a write that finds them
/// all busy waits for the next one to free, on average `L / (2D)` for a PUT
/// latency `L`, then for its own PUT; meanwhile writes gather into the
/// group it will lead, so fewer slots mean bigger groups and fewer PUTs.
/// `D = 1` is the old cost, up to two PUTs per acknowledgement; `D = 4`
/// bounds the average slot wait to an eighth of a PUT (~6 ms at the 46 ms
/// measured on S3, staging 12-04), and each further slot buys at most a
/// few ms of that wait for many more, smaller PUTs. Large writes need
/// bandwidth × PUT time in flight (see [`DEFAULT_MAX_INFLIGHT_BYTES`]):
/// ~39 MB, i.e. four to six multi-MB groups, which four slots also cover.
pub const DEFAULT_MAX_INFLIGHT_GROUPS: usize = 4;

/// Default `max_inflight_bytes`: four full groups (4 × 16 MiB). Large
/// writes need bandwidth × PUT time in flight: 20K chunks/s of 1536-d
/// vectors (6 KiB of f32 each, which zstd does not shrink, plus text,
/// ~8.5 KB) is ~170 MB/s, and a multi-MB group PUT took ~230 ms on staging
/// 12-04 (1000 × 1536-d per request, p50 228 ms), so ~39 MB in flight.
pub const DEFAULT_MAX_INFLIGHT_BYTES: usize = 64 * 1024 * 1024;

/// Upper bound of `max_inflight_bytes` and `max_bytes` (4 GiB each): a
/// stopped writer's groups in flight then span at most 8 GiB / 28 B ≈ 307M
/// LSNs, inside the [`EPOCH_LSN_GAP`] (2^32 ≈ 4.3G) a successor leaves.
pub const MAX_WINDOW_BYTES: usize = 4 << 30;

impl Default for GroupCommitConfig {
    fn default() -> Self {
        Self {
            max_delay: Duration::from_millis(2),
            max_bytes: 16 * 1024 * 1024,
            compression: WalCompression::Zstd(1),
            max_inflight_groups: DEFAULT_MAX_INFLIGHT_GROUPS,
            max_inflight_bytes: DEFAULT_MAX_INFLIGHT_BYTES,
        }
    }
}

impl GroupCommitConfig {
    /// `KOSHA_WAL_GROUP_COMMIT_MS` (default 2, `0` commits as soon as the
    /// previous fsync finishes), `KOSHA_WAL_GROUP_COMMIT_BYTES`
    /// (default 16 MiB), `KOSHA_WAL_COMPRESSION` (default `zstd` level 1),
    /// `KOSHA_WAL_INFLIGHT_GROUPS` (default [`DEFAULT_MAX_INFLIGHT_GROUPS`],
    /// `1` puts one group at a time) and `KOSHA_WAL_INFLIGHT_BYTES` (default
    /// [`DEFAULT_MAX_INFLIGHT_BYTES`]).
    pub fn from_env() -> Self {
        let mut config = Self::default();
        if let Some(ms) = std::env::var("KOSHA_WAL_GROUP_COMMIT_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
        {
            config.max_delay = Duration::from_millis(ms);
        }
        if let Some(bytes) = std::env::var("KOSHA_WAL_GROUP_COMMIT_BYTES")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
        {
            config.max_bytes = bytes.clamp(1, MAX_WINDOW_BYTES);
        }
        if let Some(groups) = std::env::var("KOSHA_WAL_INFLIGHT_GROUPS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
        {
            config.max_inflight_groups = groups.clamp(1, 1024);
        }
        if let Some(bytes) = std::env::var("KOSHA_WAL_INFLIGHT_BYTES")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
        {
            config.max_inflight_bytes = bytes.clamp(1, MAX_WINDOW_BYTES);
        }
        if let Ok(raw) = std::env::var("KOSHA_WAL_COMPRESSION") {
            let v = raw.trim().to_ascii_lowercase();
            match v.as_str() {
                "none" | "off" | "0" | "false" => config.compression = WalCompression::None,
                "zstd" | "on" | "1" | "true" => config.compression = WalCompression::Zstd(1),
                other => {
                    if let Some(level) = other
                        .strip_prefix("zstd:")
                        .and_then(|s| s.parse::<i32>().ok())
                    {
                        config.compression = WalCompression::Zstd(level.clamp(1, 19));
                    }
                }
            }
        }
        config
    }
}

/// A record encoded (and compressed) for the WAL but not yet queued:
/// [`WalWriter::encode`] does the CPU work outside every lock, then
/// [`WalWriter::enqueue`] assigns its LSN.
pub struct EncodedRecord {
    namespace: NamespaceId,
    payload: Vec<u8>,
    compressed: bool,
}

struct PendingRecord {
    lsn: u64,
    namespace: NamespaceId,
    payload: Vec<u8>,
    compressed: bool,
}

struct WriterState {
    /// Next LSN to assign. Never moves backwards.
    next_lsn: u64,
    /// Highest LSN durably recorded in the `sequence` meta file.
    persisted_high: u64,
    pending: Vec<PendingRecord>,
    pending_bytes: usize,
    /// A caller is gathering the next group (the group-commit delay).
    cutting: bool,
    /// Groups cut and not yet resolved, oldest first. A group is resolved
    /// (acknowledged or failed) only after every group before it, whatever
    /// order their puts finish in.
    window: VecDeque<Slot>,
    /// Frame bytes of the groups in `window`.
    window_bytes: usize,
    /// Every assigned LSN at or below this has a final outcome. Groups are
    /// resolved in LSN order, so this only grows.
    resolved_through: u64,
    /// LSNs whose group failed to persist; removed by their waiter.
    failed: HashMap<u64, KoshaError>,
    last_group_len: usize,
    /// File first LSN -> highest LSN each namespace has in that file.
    files: BTreeMap<u64, HashMap<NamespaceId, u64>>,
    /// Highest published checkpoint per namespace (for this origin).
    checkpoints: HashMap<NamespaceId, u64>,
    files_written: u64,
    /// Conditional stores only: key of the next group, one past the last
    /// LSN of the newest group this writer persisted or recovered. It
    /// does not move when a group fails, so the next group retries the
    /// same key and a writer that lost a race for it learns so.
    next_key: u64,
    /// Bytes of failed conditional puts to `ambiguous_key` whose outcome is
    /// unknown (a timeout may still have landed). A later conflict on that
    /// key is this writer's own write when the stored bytes match one.
    ambiguous: Vec<Arc<Vec<u8>>>,
    ambiguous_key: u64,
    /// Set when another writer won a key this writer needed: every later
    /// append fails until the process restarts and re-reads the stream.
    fenced: Option<String>,
    /// Deleted namespace -> highest LSN of its records that recovery must
    /// skip (the durable `discarded` meta entry, see
    /// [`WalWriter::discard_namespace`]).
    discarded: BTreeMap<String, u64>,
    /// Conditional stores: the stream epoch this writer claimed when it
    /// opened. A newer writer of the stream claims `epoch + 1`.
    epoch: Option<u64>,
    /// The highest-keyed object this writer landed (or the seal it placed
    /// when it opened), kept out of reclamation so an opener always lists
    /// it; `None` before the first. See [`Slot::serial_safe`].
    anchor_key: Option<u64>,
    /// The key an opener of the stream would seal now: one past the last
    /// LSN of `anchor_key` (or 1 on a fresh stream).
    anchor_next: Option<u64>,
    /// After a group failed while later groups were in flight: the last
    /// LSN of those later groups, which fail too, and the error.
    cascade: Option<(u64, KoshaError)>,
    /// Conditional stores: a moment before which no successor had claimed
    /// its epoch (the start of this writer's own claim, then the start of
    /// its latest epoch read that found none), on both clocks. A lone group
    /// skips the epoch check only within [`LONE_GROUP_TRUST`] of it.
    fresh_since: Option<(Instant, SystemTime)>,
    /// When this writer finished opening the stream: it holds seals until
    /// [`SEAL_HOLD`] after it.
    opened_at: Instant,
}

/// A group cut from `pending`, being put or waiting for the groups before
/// it to resolve.
struct Slot {
    /// Key it was cut at (on a local store, its first LSN).
    key: u64,
    first: u64,
    last: u64,
    bytes: usize,
    /// Cut with no group in flight, at `anchor_next`: the key every opener
    /// of the stream seals (see [`WalWriter::open`]). An opener that has not
    /// listed this group's object therefore takes its key first, and this
    /// writer's put conflicts. Such a group needs no epoch check, unless
    /// another group was cut before it resolved (`overtaken`): that group's
    /// object could land first and move the key an opener seals. Nor when
    /// it lands more than [`LONE_GROUP_TRUST`] after this writer last knew
    /// no successor existed: the successor's seal at that key may have been
    /// reclaimed since (see [`SEAL_HOLD`]).
    serial_safe: bool,
    overtaken: bool,
    done: Option<SlotDone>,
}

struct SlotDone {
    outcome: GroupOutcome,
    /// The object exists at `outcome.key` with this group's bytes, even if
    /// the group failed afterwards (its epoch check).
    landed: bool,
    /// `(lsn, namespace)` of every record of the group.
    locations: Vec<(u64, NamespaceId)>,
    /// The bytes of a put whose outcome is unknown.
    attempt: Option<Arc<Vec<u8>>>,
}

/// Meta entry listing deleted namespaces whose records still sit in group
/// files shared with other namespaces: `{"namespace": through_lsn}` (JSON).
/// Recovery skips every record of such a namespace at or below its LSN, so
/// a restart cannot resurrect it. An entry is dropped once no file that
/// could hold those records is left.
const DISCARDED_META: &str = "discarded";

pub(crate) fn read_discarded(store: &dyn WalStore) -> Result<BTreeMap<String, u64>, KoshaError> {
    match store.read_meta(DISCARDED_META)? {
        None => Ok(BTreeMap::new()),
        Some(bytes) => {
            serde_json::from_slice(&bytes).map_err(|_| invalid("invalid WAL discard list"))
        }
    }
}

pub(crate) fn write_discarded(
    store: &dyn WalStore,
    discarded: &BTreeMap<String, u64>,
) -> Result<(), KoshaError> {
    let bytes = serde_json::to_vec(discarded).map_err(|e| invalid(&e.to_string()))?;
    store.write_meta(DISCARDED_META, &bytes)
}

/// Keep only entries that can still match a record: some file whose key
/// (no greater than its first LSN) is at or below the entry's LSN.
fn live_discards(
    discarded: &BTreeMap<String, u64>,
    files: impl Iterator<Item = u64> + Clone,
) -> BTreeMap<String, u64> {
    discarded
        .iter()
        .filter(|(_, through)| files.clone().any(|file| file <= **through))
        .map(|(ns, through)| (ns.clone(), *through))
        .collect()
}

/// An object that holds no records: a v1 file with a record count of 0.
/// Every reader, old or new, decodes it as an empty, untorn file. Openers
/// put one at the key they fence (see [`WalWriter::open`]).
const SEAL: [u8; 12] = [0x4C, 0x41, 0x57, 0x4B, 1, 0, 0, 0, 0, 0, 0, 0];

/// How long a writer keeps every seal it knows (placed or listed when it
/// opened) before it may reclaim one. A seal sits at the key the writer it
/// fenced puts its next lone group at; once it is gone that group lands
/// unseen, below what readers have already passed. That writer checks the
/// epoch instead once [`LONE_GROUP_TRUST`] has passed since it last knew
/// no successor existed, which is before the seal existed. Four times the
/// trust window.
///
/// Clock assumption: safe while the old writer's clocks measure at least a
/// quarter of the real time that passes. A suspended host is caught (its
/// wall clock advances while its monotonic clock stops; a group is trusted
/// only when both say the window is open). Not caught: a pause that
/// restores both clocks afterwards (a hypervisor resuming a guest with
/// kvmclock compensation hidden), longer than `SEAL_HOLD` and with the old
/// writer idle across it: its next lone group can then land on a reclaimed
/// seal and be acknowledged unseen. The clock-free alternative considered
/// was never reclaiming seals (12 bytes per writer open, but one more
/// object in every LIST and recovery/indexer GET pass, forever).
const SEAL_HOLD: Duration = Duration::from_secs(120);

/// How long after [`WriterState::fresh_since`] a lone group may still be
/// acknowledged on its key alone (see [`Slot::serial_safe`]). Past it the
/// group is checked against the epoch like an overlapped one: one GET, at
/// most once per window for a writer that keeps writing (a check that finds
/// no successor renews the window). Cost: at most one epoch GET per 30 s
/// per active stripe; a writer that acknowledges less often than every 30 s
/// pays one S3 GET per acknowledgement. See [`SEAL_HOLD`] for the clock
/// assumption.
const LONE_GROUP_TRUST: Duration = Duration::from_secs(30);

/// Times an opener lists the stream again because an object landed at the
/// key it was sealing. Each retry means a predecessor is still landing
/// groups one at a time, which it stops doing once it meets the seal or
/// the new epoch.
const OPEN_SEAL_ATTEMPTS: usize = 16;

/// Gap an opener leaves above everything it listed when the stream had a
/// writer of an earlier epoch (`2^32` LSNs). That writer may still land
/// groups it had in flight, at most `max_inflight_bytes` plus one group of
/// frames of at least `FRAME_HEADER` bytes each: (64 + 16) MiB / 28 B ≈ 3M
/// LSNs past its newest listed object with the defaults, and ≈ 307M at the
/// [`MAX_WINDOW_BYTES`] caps, inside `2^32` with a margin of 14. Each restart adds
/// `2^32` to the LSN, so the `i64` checkpoints in the control store
/// overflow only after `2^31` restarts.
const EPOCH_LSN_GAP: u64 = 1 << 32;

/// Meta entries `frontier-{epoch:020}`: a key below which every group of
/// the stream is resolved, written by the writer of that epoch; readers
/// take the newest epoch's and no record at or above it. One per epoch, so
/// a stale writer's late write can never move the frontier a newer writer
/// published backwards: readers ignore it.
/// Earlier epochs' frontier entries an opener deletes (see `WalWriter::open`).
const STALE_FRONTIERS: u64 = 64;

fn frontier_name(epoch: u64) -> String {
    format!("frontier-{epoch:020}")
}
/// Key of the stream gate: a 4-byte object (the WAL magic alone) that
/// every writer of this version puts when it opens the stream. Readers from
/// before the frontier existed decode it as a torn group and fail the scan
/// instead of reading past a group still in flight, so an indexer pod not
/// yet upgraded stops indexing rather than lose records. A writer from
/// before it (a rollback) treats it as a torn tail and removes it, which
/// lets those readers resume; its LSNs then continue above `2^62`, well
/// inside the `i64` checkpoints. This version never lists it.
pub(crate) const GATE_KEY: u64 = 1 << 62;
const GATE: [u8; 4] = MAGIC.to_le_bytes();

/// The group files of a stream, without the gate.
fn list_groups(store: &dyn WalStore) -> Result<Vec<u64>, KoshaError> {
    let mut files = store.list()?;
    files.retain(|file| *file != GATE_KEY);
    Ok(files)
}

/// Meta entry: a lower bound of the newest epoch, to start claiming from.
const EPOCH_META: &str = "epoch";
/// Attempts to claim one epoch number whose create reported a conflict
/// but which could not be read back (a create of it was in flight).
const EPOCH_CLAIM_ATTEMPTS: usize = 64;

fn epoch_name(epoch: u64) -> String {
    format!("epoch-{epoch:020}")
}

fn read_u64_meta(store: &dyn WalStore, name: &str) -> Result<Option<u64>, KoshaError> {
    store
        .read_meta(name)?
        .map(|bytes| {
            String::from_utf8(bytes)
                .ok()
                .and_then(|s| s.trim().parse::<u64>().ok())
                .ok_or_else(|| invalid(&format!("invalid WAL {name} entry")))
        })
        .transpose()
}

fn write_frontier(store: &dyn WalStore, epoch: u64, frontier: u64) -> Result<(), KoshaError> {
    store.write_meta(&frontier_name(epoch), frontier.to_string().as_bytes())
}

/// The frontier of the newest epoch that has written one. A newer epoch
/// without one is a writer still opening the stream: it acknowledges
/// nothing before it writes its own, so the previous epoch's still holds.
fn read_frontier(store: &dyn WalStore) -> Result<Option<u64>, KoshaError> {
    let mut newest = read_u64_meta(store, EPOCH_META)?.unwrap_or(0);
    while store.read_meta(&epoch_name(newest + 1))?.is_some() {
        newest += 1;
    }
    for epoch in (1..=newest).rev() {
        if let Some(frontier) = read_u64_meta(store, &frontier_name(epoch))? {
            return Ok(Some(frontier));
        }
    }
    Ok(None)
}

/// Claim the next epoch of the stream: the lowest `meta/epoch-{n}` that does
/// not exist yet, created with create-if-absent. Epochs stay contiguous (a
/// number is skipped only once it is read back), so a writer's successor is
/// always at `epoch + 1`.
fn claim_epoch(store: &dyn WalStore) -> Result<u64, KoshaError> {
    let mut epoch = read_u64_meta(store, EPOCH_META)?.unwrap_or(0) + 1;
    let mut unresolved = 0;
    loop {
        if store.try_create_meta(&epoch_name(epoch), b"")? {
            break;
        }
        if store.read_meta(&epoch_name(epoch))?.is_some() {
            epoch += 1;
            unresolved = 0;
            continue;
        }
        // A create of this number was in flight (S3 answers 409) and its
        // outcome is not visible yet.
        unresolved += 1;
        if unresolved == EPOCH_CLAIM_ATTEMPTS {
            return Err(std::io::Error::other(format!(
                "WAL epoch {epoch} reports a conflicting create but cannot be read back"
            ))
            .into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    // A hint only: a stale (lower) value just makes the next opener probe
    // a few taken numbers first.
    store.write_meta(EPOCH_META, epoch.to_string().as_bytes())?;
    Ok(epoch)
}

/// List a stream for reading: its files and the frontier to stop at, if
/// any. The frontier is read before the listing: every group below it was
/// resolved then, so the listing holds every one of them that landed.
///
/// The frontier counts only while the gate is listed. A writer of this
/// version puts the gate before its first frontier and never removes it;
/// a writer from before (a rollback) removes it and puts one group at a
/// time, so its stream is read whole, past any frontier left behind. A
/// gated stream whose frontier this read did not find is read up to
/// nothing.
fn list_for_read(store: &dyn WalStore) -> Result<(Vec<u64>, Option<u64>), KoshaError> {
    let frontier = read_frontier(store)?;
    let mut files = store.list()?;
    let gated = files.contains(&GATE_KEY);
    files.retain(|file| *file != GATE_KEY);
    if !gated {
        return Ok((files, None));
    }
    // Gated but no frontier found: a writer still opening the stream, or
    // openers that removed the entries this read walked to. Either way
    // nothing is known to be resolved, so read nothing now; the next poll
    // finds the newest frontier.
    Ok((files, Some(frontier.unwrap_or(0))))
}

/// Writes this writer's `meta/frontier-{epoch}` on its own thread, so no
/// write waits for it. One
/// put at a time with the newest value, at most every
/// [`FRONTIER_MIN_INTERVAL`]: a reader polls a stream about once a second
/// (the indexer's default `KOSHA_INDEXER_WAL_POLL_MS`), so a frontier at most
/// that much older delays nothing it would have read sooner, and the cost
/// stays at most 10 small puts a second per stripe however fast groups
/// resolve. Readers only lag while it is behind; nothing is lost.
struct FrontierPublisher {
    shared: Arc<(Mutex<FrontierState>, Condvar)>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

struct FrontierState {
    epoch: u64,
    desired: u64,
    published: u64,
    stop: bool,
    failing: bool,
}

/// See [`FrontierPublisher`].
const FRONTIER_MIN_INTERVAL: Duration = Duration::from_millis(100);

impl FrontierPublisher {
    fn start(store: Arc<dyn WalStore>, epoch: u64, published: u64) -> Self {
        let shared = Arc::new((
            Mutex::new(FrontierState {
                epoch,
                desired: published,
                published,
                stop: false,
                failing: false,
            }),
            Condvar::new(),
        ));
        let worker = Arc::clone(&shared);
        let thread = std::thread::Builder::new()
            .name("kosha-wal-frontier".into())
            .spawn(move || Self::run(&store, &worker))
            .expect("cannot start the WAL frontier thread");
        Self {
            shared,
            thread: Mutex::new(Some(thread)),
        }
    }

    fn run(store: &Arc<dyn WalStore>, shared: &(Mutex<FrontierState>, Condvar)) {
        let (lock, wake) = shared;
        loop {
            let target = {
                let mut state = lock.lock().unwrap();
                while state.desired <= state.published && !state.stop {
                    state = wake.wait(state).unwrap();
                }
                if state.desired <= state.published {
                    return;
                }
                (state.epoch, state.desired)
            };
            let (epoch, target) = target;
            let result = write_frontier(store.as_ref(), epoch, target);
            let mut state = lock.lock().unwrap();
            match result {
                Ok(()) => {
                    if state.failing {
                        eprintln!("WAL frontier: writes recovered at {target}");
                    }
                    state.failing = false;
                    state.published = state.published.max(target);
                    wake.notify_all();
                }
                Err(error) => {
                    // Readers stop at the last frontier written until a
                    // write succeeds. Logged once per run of failures.
                    if !state.failing {
                        eprintln!(
                            "WARN: WAL frontier: cannot write {target}, readers stay at {}: {error}",
                            state.published
                        );
                    }
                    state.failing = true;
                    if state.stop {
                        return;
                    }
                }
            }
            let pause = if state.failing {
                Duration::from_secs(1)
            } else {
                FRONTIER_MIN_INTERVAL
            };
            // Only a stop ends the pause early: a newer frontier waits for
            // it, which is what bounds the rate.
            let until = Instant::now() + pause;
            while !state.stop {
                let now = Instant::now();
                if now >= until {
                    break;
                }
                state = wake.wait_timeout(state, until - now).unwrap().0;
            }
        }
    }

    fn advance(&self, frontier: u64) {
        let (lock, wake) = &*self.shared;
        let mut state = lock.lock().unwrap();
        if frontier > state.desired {
            state.desired = frontier;
            wake.notify_all();
        }
    }

    /// Block until the newest frontier is written (or a write failed).
    fn sync(&self) -> Result<(), KoshaError> {
        let (lock, wake) = &*self.shared;
        let mut state = lock.lock().unwrap();
        wake.notify_all();
        while state.published < state.desired && !state.failing {
            state = wake.wait(state).unwrap();
        }
        if state.published < state.desired {
            return Err(std::io::Error::other("WAL frontier write failed").into());
        }
        Ok(())
    }
}

impl Drop for FrontierPublisher {
    /// Writes the last frontier (one attempt) before returning, so readers
    /// get every acknowledged group after a clean shutdown.
    fn drop(&mut self) {
        {
            let (lock, wake) = &*self.shared;
            lock.lock().unwrap().stop = true;
            wake.notify_all();
        }
        if let Some(thread) = self.thread.lock().unwrap().take() {
            if thread.join().is_err() {
                eprintln!("WARN: WAL frontier thread panicked; readers stay at the last frontier");
            }
        }
    }
}

/// Failed puts remembered for `next_key`. Once this many are remembered
/// the writer sends no further put to that key until a read of it answers
/// (see `WalWriter::persist_conditional`), so an attempt that landed is
/// never forgotten while the store is unreachable (#368). One is forgotten
/// only after the store answered that the key is still absent, which can
/// only turn a later self-conflict into a (safe) fence.
const MAX_AMBIGUOUS_PUTS: usize = 8;

/// Write-Ahead Log for durability of buffered documents. Thread-safe:
/// appends from many threads are group-committed into shared files.
///
/// LSNs are allocated per writer stream (one `origin`), not per namespace:
/// one group file holds every namespace's records that arrived together,
/// and a namespace manifest's `(wal_origin, wal_checkpoint)` names the
/// highest LSN of that origin its segments contain.
///
/// On a [`conditional`](WalStore::conditional) store the writer keys group
/// `n + 1` by the LSN after group `n`'s last record, and persists it with a
/// create-if-absent. Two processes appending to one stream therefore race
/// for the same key: one wins, and the loser fails that group, is fenced
/// (every later append fails) and must restart, which re-reads the stream.
/// Neither acknowledges a record the other cannot recover.
///
/// On a conditional store several groups are put at once (up to
/// [`GroupCommitConfig::max_inflight_groups`]), so a later group's object
/// can land before an earlier one's. Three rules keep that invisible:
/// - **Log order.** A group is acknowledged only once it and every group
///   cut before it have landed. When one fails, every group cut while it
///   was in flight fails too, landed or not (their records were never
///   acknowledged, so a replay of them is the same at-least-once outcome as
///   a put whose reply was lost), and the next group takes a key past them.
/// - **Readers stop at the frontier.** The `frontier-{epoch}` meta entry is
///   a key below which every group is resolved; readers ([`WalReader`])
///   take the newest epoch's and no record at or above it, so they never
///   index past a group whose put is still in flight, and a replaced
///   writer's late write cannot move it backwards. The writer advances it
///   in the background ([`FrontierPublisher`]).
/// - **Epochs fence an old writer's later groups.** Every writer claims
///   epoch `n` (`meta/epoch-{n}`, create-if-absent) before it lists the
///   stream. A group put while another was in flight is acknowledged only
///   after a read of `meta/epoch-{n+1}`, started after it landed, finds
///   nothing: a successor claims its epoch before listing, so it either
///   lists that group or the old writer sees the epoch and stops. A group
///   put alone is fenced by its key instead, as before (see
///   [`Slot::serial_safe`]), while the successor's seal there is certain to
///   exist: within [`LONE_GROUP_TRUST`] of the last moment this writer knew
///   no successor existed, as seals are kept [`SEAL_HOLD`].
pub struct WalWriter {
    store: Arc<dyn WalStore>,
    origin: String,
    config: GroupCommitConfig,
    state: Mutex<WriterState>,
    wake: Condvar,
    /// Serializes reclamation (`clear_through`, `clear`).
    reclaim: Mutex<()>,
    /// Receives one report per group commit (#785).
    observer: crate::write_stats::ObserverSlot,
    /// Conditional stores: writes `meta/frontier` off the write path.
    frontier: Option<FrontierPublisher>,
}

/// Records recovered when a [`WalWriter`] opens, with their LSNs, in order.
pub type RecoveredRecords = Vec<(u64, WalRecord)>;

/// Read a durable WAL stream without opening a writer, repairing files, or
/// updating checkpoints.
pub struct WalReader {
    store: Arc<dyn WalStore>,
    origin: String,
    window: ReadWindow,
}

/// How many WAL objects one read fetches at once: the writer's own
/// group-commit window (`KOSHA_WAL_INFLIGHT_GROUPS` groups, within
/// `KOSHA_WAL_INFLIGHT_BYTES`, see [`GroupCommitConfig`]). A writer puts at
/// most that many groups at once and a GET of a group takes no longer than
/// its PUT, so a reader with the same window keeps up with the stream it
/// reads. Memory: at most `groups` objects are in flight or waiting to be
/// consumed, each at most one group (`max_bytes`, 16 MiB by default, plus
/// one record), so `groups` is also capped at `max_inflight_bytes /
/// max_bytes` (at least 1): with the defaults 4 × 16 MiB = 64 MiB.
#[derive(Debug, Clone, Copy)]
struct ReadWindow {
    groups: usize,
}

impl ReadWindow {
    fn from_env() -> Self {
        Self::from_config(&GroupCommitConfig::from_env())
    }

    fn from_config(config: &GroupCommitConfig) -> Self {
        let by_bytes = config.max_inflight_bytes / config.max_bytes.max(1);
        Self {
            groups: config.max_inflight_groups.min(by_bytes).max(1),
        }
    }
}

/// What discovery needs from one WAL object: the highest LSN each namespace
/// has in it, and the object's last LSN (for the overlap check).
#[derive(Debug, Clone)]
struct ObjectSummary {
    last: Option<u64>,
    namespaces: Vec<(String, u64)>,
}

/// Per-object summaries that [`StripedWalReader::discover_pending_cached`]
/// keeps across passes, so discovery fetches each WAL object once per
/// process instead of every live object on every pass. A WAL object is
/// immutable once listed whole (conditional puts never replace a key, and
/// LSNs, hence keys, are never reused within a stream's origin), so a
/// summary stays valid while its key is listed. Entries are keyed by
/// stream origin and object key; each pass keeps only the keys its LIST
/// returned below the frontier (LIST is the source of truth) and drops the
/// streams it no longer reads. Size: one entry per live WAL object below
/// the frontier (tens of bytes plus one name and LSN per namespace in the
/// object), so it is bounded by the WAL itself, which reclamation and the
/// unindexed-bytes cap keep bounded.
#[derive(Debug, Default)]
pub struct DiscoveryCache {
    streams: Mutex<HashMap<String, BTreeMap<u64, ObjectSummary>>>,
}

impl DiscoveryCache {
    fn take(&self, origin: &str) -> BTreeMap<u64, ObjectSummary> {
        self.streams
            .lock()
            .unwrap()
            .remove(origin)
            .unwrap_or_default()
    }

    fn put(&self, origin: &str, objects: BTreeMap<u64, ObjectSummary>) {
        self.streams
            .lock()
            .unwrap()
            .insert(origin.to_owned(), objects);
    }

    fn retain_streams(&self, origins: &[&str]) {
        self.streams
            .lock()
            .unwrap()
            .retain(|origin, _| origins.contains(&origin.as_str()));
    }

    /// Objects remembered across every stream.
    pub fn object_count(&self) -> usize {
        self.streams
            .lock()
            .unwrap()
            .values()
            .map(BTreeMap::len)
            .sum()
    }
}

impl WalReader {
    /// Attach to an existing stream. An ingest process creates the origin
    /// before its first append, so a reader may have to retry an empty stream.
    pub fn open(store: Arc<dyn WalStore>) -> Result<Option<Self>, KoshaError> {
        Ok(read_origin(store.as_ref())?.map(|origin| Self {
            store,
            origin,
            window: ReadWindow::from_env(),
        }))
    }

    pub fn origin(&self) -> &str {
        &self.origin
    }

    /// Read this namespace's records in `(after, through]`, in LSN order,
    /// stopping below the stream's frontier (see [`WalWriter`]).
    /// Only use a manifest checkpoint as `after` if its origin matches
    /// [`Self::origin`]. An object deleted after the listing at or below the
    /// reclamation mark is treated as reclaimed and skipped (see
    /// [`read_listed`]): the writer deletes an object only once every
    /// namespace in it is checkpointed past its records there, so it held
    /// none of this namespace's records past a current `after`. One missing
    /// above the mark is an error.
    ///
    /// This is not a publication fence. The caller must still coordinate
    /// with competing indexers and namespace deletion before committing.
    pub fn read_namespace(
        &self,
        namespace: &NamespaceId,
        after: u64,
        through: u64,
    ) -> Result<RecoveredRecords, KoshaError> {
        if through <= after {
            return Ok(Vec::new());
        }
        let (files, frontier) = list_for_read(self.store.as_ref())?;
        // Nothing at or past the frontier: a group below it may still land.
        let through = frontier.map_or(through, |f| through.min(f.saturating_sub(1)));
        let discarded = read_discarded(self.store.as_ref())?;
        let after = after.max(discarded.get(&namespace.0).copied().unwrap_or(0));
        if through <= after {
            return Ok(Vec::new());
        }
        self.read_range(&files, namespace, after, through)
    }

    /// This namespace's records in `(after, through]` from the listed
    /// `files`, in LSN order. Objects are fetched [`ReadWindow`] at a time
    /// and decoded on the fetching threads; only this namespace's records
    /// are decoded, and they are reassembled strictly in key order.
    fn read_range(
        &self,
        files: &[u64],
        namespace: &NamespaceId,
        after: u64,
        through: u64,
    ) -> Result<RecoveredRecords, KoshaError> {
        let mut records = Vec::new();
        self.read_range_each(files, namespace, after, through, |mut found| {
            records.append(&mut found);
            Ok(())
        })?;
        Ok(records)
    }

    /// [`Self::read_range`], handing each object's records to `consume`
    /// in LSN order as they arrive instead of collecting them.
    fn read_range_each(
        &self,
        files: &[u64],
        namespace: &NamespaceId,
        after: u64,
        through: u64,
        mut consume: impl FnMut(RecoveredRecords) -> Result<(), KoshaError>,
    ) -> Result<(), KoshaError> {
        // The file that starts at or immediately before `after` can still
        // contain later records if the checkpoint falls inside a group.
        let start = files.partition_point(|key| *key <= after).saturating_sub(1);
        let end = files.partition_point(|key| *key <= through).max(start);
        read_ordered(
            self.store.as_ref(),
            &files[start..end],
            self.window,
            |key, bytes| namespace_records(bytes, key, namespace, after, through),
            |i, (last, found)| {
                if let (Some(last), Some(next_key)) = (last, files.get(start + i + 1)) {
                    if last >= *next_key {
                        return Err(invalid("overlapping WAL groups"));
                    }
                }
                if found.is_empty() {
                    return Ok(());
                }
                consume(found)
            },
        )
    }

    /// Scan the durable WAL stream, below its frontier (see [`WalWriter`]),
    /// for namespaces that have records past their
    /// committed `checkpoints` (and past any namespace discard entry). Returns
    /// each pending namespace paired with its highest LSN in the stream, sorted
    /// by namespace id.
    ///
    /// Only include namespaces in `checkpoints` whose committed manifest
    /// `wal_origin` matches [`Self::origin`].
    pub fn discover_pending(
        &self,
        checkpoints: &HashMap<NamespaceId, u64>,
    ) -> Result<Vec<(NamespaceId, u64)>, KoshaError> {
        self.discover_pending_cached(checkpoints, &DiscoveryCache::default())
    }

    /// [`Self::discover_pending`], fetching only the objects `cache` has no
    /// summary of (see [`DiscoveryCache`]), and reading of each only the
    /// frame headers and record namespaces, never the documents.
    pub fn discover_pending_cached(
        &self,
        checkpoints: &HashMap<NamespaceId, u64>,
        cache: &DiscoveryCache,
    ) -> Result<Vec<(NamespaceId, u64)>, KoshaError> {
        let mut known = cache.take(&self.origin);
        let result = self.discover_with(checkpoints, &mut known);
        cache.put(&self.origin, known);
        result
    }

    fn discover_with(
        &self,
        checkpoints: &HashMap<NamespaceId, u64>,
        known: &mut BTreeMap<u64, ObjectSummary>,
    ) -> Result<Vec<(NamespaceId, u64)>, KoshaError> {
        let (files, frontier) = list_for_read(self.store.as_ref())?;
        let readable = &files[..files.partition_point(|key| frontier.is_none_or(|f| *key < f))];
        // LIST is the source of truth: forget every object it no longer
        // returns (reclaimed) and everything at or past the frontier.
        known.retain(|key, _| readable.binary_search(key).is_ok());
        if files.is_empty() {
            return Ok(Vec::new());
        }
        let discarded = read_discarded(self.store.as_ref())?;
        let missing: Vec<u64> = readable
            .iter()
            .copied()
            .filter(|key| !known.contains_key(key))
            .collect();
        // Summaries that depend on this pass's frontier (an object with
        // records at or past it) are used now but not remembered.
        let mut transient: BTreeMap<u64, ObjectSummary> = BTreeMap::new();
        read_ordered(
            self.store.as_ref(),
            &missing,
            self.window,
            |key, bytes| object_summary(bytes, key, frontier),
            |i, summary| {
                // An object with no records (an opener's seal) is never
                // remembered: once reclaimed, its key can be taken again by
                // a stopped writer's lone group (a create-if-absent put that
                // the seal used to fence), and a remembered empty summary
                // would hide that group's records.
                let whole = summary
                    .last
                    .is_some_and(|last| frontier.is_none_or(|f| last < f));
                if whole {
                    known.insert(missing[i], summary);
                } else {
                    transient.insert(missing[i], summary);
                }
                Ok(())
            },
        )?;
        let mut highest: BTreeMap<&str, u64> = BTreeMap::new();
        for (i, key) in readable.iter().enumerate() {
            // Absent: deleted after the listing, at or below the
            // reclamation mark (see `read_listed`).
            let Some(summary) = known.get(key).or_else(|| transient.get(key)) else {
                continue;
            };
            if let (Some(last), Some(next_key)) = (summary.last, files.get(i + 1)) {
                if last >= *next_key {
                    return Err(invalid("overlapping WAL groups"));
                }
            }
            for (name, lsn) in &summary.namespaces {
                let entry = highest.entry(name.as_str()).or_insert(0);
                *entry = (*entry).max(*lsn);
            }
        }
        let pending = highest
            .into_iter()
            .filter_map(|(name, max_lsn)| {
                let ns = NamespaceId(name.to_owned());
                let floor = checkpoints
                    .get(&ns)
                    .copied()
                    .unwrap_or(0)
                    .max(discarded.get(&ns.0).copied().unwrap_or(0));
                (max_lsn > floor).then_some((ns, max_lsn))
            })
            .collect();
        Ok(pending)
    }

    /// Read all records for `namespace` strictly after `after` up to the
    /// frontier (see [`WalWriter`]), which is also the
    /// current head of the WAL stream, returning `(max_lsn, records)`.
    pub fn read_namespace_tail(
        &self,
        namespace: &NamespaceId,
        after: u64,
    ) -> Result<(u64, RecoveredRecords), KoshaError> {
        let (files, frontier) = list_for_read(self.store.as_ref())?;
        if files.is_empty() {
            return Ok((after, Vec::new()));
        }
        let discarded = read_discarded(self.store.as_ref())?;
        let effective_after = after.max(discarded.get(&namespace.0).copied().unwrap_or(0));
        // Nothing at or past the frontier.
        let through = frontier.map_or(u64::MAX, |f| f.saturating_sub(1));
        let records = self.read_range(&files, namespace, effective_after, through)?;
        let max_lsn = records.last().map_or(effective_after, |(lsn, _)| *lsn);
        Ok((max_lsn.max(effective_after), records))
    }

    /// [`Self::read_namespace_tail`] in rounds: hands `round` the tail's
    /// records in LSN order, in consecutive runs of at least `round_bytes`
    /// approximate bytes ([`wal_record_bytes`]; the last run may be
    /// smaller, and one record larger than that is a run alone). A run
    /// ends at a record boundary, so a run's last LSN is the checkpoint
    /// the next run starts after. The fetch window keeps reading while
    /// `round` runs, and a run is cut as soon as it is full: at most one
    /// run plus the window's objects are held here at once. `None` hands
    /// over the whole tail as one run. An error from `round` stops the
    /// read and is returned.
    pub fn read_namespace_tail_rounds(
        &self,
        namespace: &NamespaceId,
        after: u64,
        round_bytes: Option<u64>,
        mut round: impl FnMut(RecoveredRecords) -> Result<(), KoshaError>,
    ) -> Result<(), KoshaError> {
        let (files, frontier) = list_for_read(self.store.as_ref())?;
        if files.is_empty() {
            return Ok(());
        }
        let discarded = read_discarded(self.store.as_ref())?;
        let effective_after = after.max(discarded.get(&namespace.0).copied().unwrap_or(0));
        let through = frontier.map_or(u64::MAX, |f| f.saturating_sub(1));
        let limit = round_bytes.unwrap_or(u64::MAX).max(1);
        let (mut run, mut bytes) = (Vec::new(), 0u64);
        self.read_range_each(&files, namespace, effective_after, through, |found| {
            for record in found {
                bytes = bytes.saturating_add(wal_record_bytes(&record.1));
                run.push(record);
                if bytes >= limit {
                    bytes = 0;
                    round(std::mem::take(&mut run))?;
                }
            }
            Ok(())
        })?;
        if !run.is_empty() {
            round(run)?;
        }
        Ok(())
    }
}

/// Approximate in-memory size of a WAL record, in the unit of
/// `KOSHA_FLUSH_BYTES` ([`crate::approx_document_bytes`]): its documents
/// plus the ids it deletes.
pub fn wal_record_bytes(record: &WalRecord) -> u64 {
    let documents: u64 = record
        .documents
        .iter()
        .map(crate::approx_document_bytes)
        .sum();
    let deletes: u64 = record.deleted_ids.iter().map(|id| id.0.len() as u64).sum();
    documents + deletes
}

fn read_origin(store: &dyn WalStore) -> Result<Option<String>, KoshaError> {
    store
        .read_meta("origin")?
        .map(|bytes| {
            let origin = String::from_utf8(bytes).map_err(|_| invalid("invalid WAL origin"))?;
            uuid::Uuid::parse_str(&origin).map_err(|_| invalid("invalid WAL origin"))?;
            Ok(origin)
        })
        .transpose()
}

/// The stream's `sequence` meta entry, 0 when absent: the writer's highest
/// assigned LSN as of its last reclamation. It is one value for the whole
/// stream and is NOT a consumed mark: objects nobody has indexed yet sit
/// below it too. Its only guarantee is that every deletion of a group object
/// (`clear_through`, `discard_namespace`, `clear`, and the discarded-only
/// objects `open` removes) durably raises it to at least the object's key
/// first.
fn read_sequence(store: &dyn WalStore) -> Result<u64, KoshaError> {
    Ok(store
        .read_meta("sequence")?
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0))
}

fn is_not_found(error: &KoshaError) -> bool {
    match error {
        KoshaError::NotFound(_) => true,
        KoshaError::Io(io) => io.kind() == std::io::ErrorKind::NotFound,
        _ => false,
    }
}

/// Read group object `key` that a `list()` of `store` returned. Every
/// reader of a stream that is not its writer must use this, not
/// [`WalStore::read`]: the writer reclaims objects concurrently.
///
/// Returns `Ok(None)` when the object is gone and its key is at or below the
/// `sequence` reclamation mark (read after the miss, so it reflects the
/// delete that caused it): it is treated as reclaimed. That is safe because
/// only the stream's writer deletes group objects, and reclamation
/// (`clear_through`) deletes only objects whose every namespace is
/// checkpointed past its records there (or `discard_namespace`, a deleted
/// namespace's): such an object holds nothing a reader still has to apply.
/// The mark does not prove the object was consumed; an object deleted
/// out-of-band below it is indistinguishable and is skipped too.
///
/// An object missing above the mark cannot have been deleted by the writer
/// and stays an error. That guard is narrow: it covers only objects written
/// since the writer's last reclamation.
pub fn read_listed(store: &dyn WalStore, key: u64) -> Result<Option<Vec<u8>>, KoshaError> {
    read_listed_marked(store, key, &AtomicU64::new(0))
}

/// [`read_listed`], remembering in `mark` the highest reclamation mark
/// read so far. The mark only rises, and a delete raises it to at least
/// the object's key first, so once a read found it at or above `key` a
/// later read would too: a miss at or below `mark` is decided without
/// another `sequence` GET, exactly as a fresh read would decide it.
fn read_listed_marked(
    store: &dyn WalStore,
    key: u64,
    mark: &AtomicU64,
) -> Result<Option<Vec<u8>>, KoshaError> {
    let error = match store.read(key) {
        Ok(bytes) => return Ok(Some(bytes)),
        Err(error) if is_not_found(&error) => error,
        Err(error) => return Err(error),
    };
    let mut high = mark.load(Ordering::Relaxed);
    if key > high {
        high = read_sequence(store)?;
        mark.fetch_max(high, Ordering::Relaxed);
    }
    if key > high {
        return Err(KoshaError::NotFound(format!(
            "{error}: vanished above the WAL reclamation mark {high}, so the writer did not \
             delete it; its records may be lost"
        )));
    }
    println!(
        "WAL object {key} deleted after listing, at or below reclamation mark {high}; \
         treated as reclaimed"
    );
    Ok(None)
}

/// Fetch the listed objects `keys` with [`read_listed`] semantics, up to
/// `window.groups` at once, run `decode` on each on the fetching thread,
/// and hand the results to `consume` on the calling thread strictly in
/// `keys` order (`consume(index, value)`); a reclaimed object is skipped.
/// The first error in key order is returned and stops further fetches.
///
/// A fetch starts only while fewer than `window.groups` objects are in
/// flight or fetched but not yet consumed: the [`std::thread::scope`] pool
/// bounds concurrency, this bounds the queue of results the caller has not
/// taken yet.
fn read_ordered<T: Send>(
    store: &dyn WalStore,
    keys: &[u64],
    window: ReadWindow,
    decode: impl Fn(u64, &[u8]) -> Result<T, KoshaError> + Sync,
    mut consume: impl FnMut(usize, T) -> Result<(), KoshaError>,
) -> Result<(), KoshaError> {
    let mark = AtomicU64::new(0);
    let fetch = |key: u64| -> Result<Option<T>, KoshaError> {
        read_listed_marked(store, key, &mark)?
            .map(|bytes| decode(key, &bytes))
            .transpose()
    };
    let workers = window.groups.min(keys.len());
    if workers <= 1 {
        for (i, key) in keys.iter().enumerate() {
            if let Some(value) = fetch(*key)? {
                consume(i, value)?;
            }
        }
        return Ok(());
    }

    type Fetched<T> = Result<Option<T>, KoshaError>;
    struct Queue<T> {
        /// Next index to fetch.
        next: usize,
        /// Indexes below this were consumed.
        consumed: usize,
        done: HashMap<usize, Fetched<T>>,
        /// The caller stopped consuming, or a fetching thread panicked.
        stop: bool,
    }
    /// Sets `stop` when dropped: always for the caller, only while
    /// unwinding for a fetching thread, so nobody waits for a thread that
    /// is gone.
    struct Stop<'a, T> {
        queue: &'a Mutex<Queue<T>>,
        changed: &'a Condvar,
        always: bool,
    }
    impl<T> Drop for Stop<'_, T> {
        fn drop(&mut self) {
            if self.always || std::thread::panicking() {
                let mut q = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
                q.stop = true;
                self.changed.notify_all();
            }
        }
    }
    let queue = Mutex::new(Queue {
        next: 0,
        consumed: 0,
        done: HashMap::new(),
        stop: false,
    });
    let changed = Condvar::new();
    let lock = || queue.lock().unwrap_or_else(PoisonError::into_inner);
    let wait = |q| changed.wait(q).unwrap_or_else(PoisonError::into_inner);
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                let _stop = Stop {
                    queue: &queue,
                    changed: &changed,
                    always: false,
                };
                loop {
                    let i = {
                        let mut q = lock();
                        while !q.stop && q.next < keys.len() && q.next - q.consumed >= window.groups
                        {
                            q = wait(q);
                        }
                        if q.stop || q.next >= keys.len() {
                            return;
                        }
                        q.next += 1;
                        q.next - 1
                    };
                    let fetched = fetch(keys[i]);
                    lock().done.insert(i, fetched);
                    changed.notify_all();
                }
            });
        }
        let _stop = Stop {
            queue: &queue,
            changed: &changed,
            always: true,
        };
        for i in 0..keys.len() {
            let fetched = {
                let mut q = lock();
                let fetched = loop {
                    if let Some(fetched) = q.done.remove(&i) {
                        break fetched;
                    }
                    if q.stop {
                        // A fetching thread panicked; the scope re-raises it.
                        return Ok(());
                    }
                    q = wait(q);
                };
                q.consumed = i + 1;
                changed.notify_all();
                fetched
            };
            if let Some(value) = fetched? {
                consume(i, value)?;
            }
        }
        Ok(())
    })
}

/// Fence a durable WAL stream during shard takeover / handoff (sharding v2
/// P2-4) without starting a background writer on it.
///
/// On a conditional object store this claims the next writer epoch
/// (`meta/epoch-{n+1}`), places an empty `SEAL` object at `high_lsn + 1`
/// (re-listing if an in-flight group lands first), ensures the frontier gate
/// exists, and publishes `meta/frontier-{epoch}` past the seal. Any old
/// [`WalWriter`] on this stream then fails both concurrent epoch checks and
/// lone-group conditional puts, while [`WalReader`] can immediately read every
/// committed record up through the returned `high_lsn`.
pub fn fence_stream(store: &dyn WalStore) -> Result<u64, KoshaError> {
    if !store.conditional() {
        return Ok(recover_from(store)?.high_lsn);
    }
    if store.read_meta("origin")?.is_none() {
        return Ok(0);
    }
    let epoch = claim_epoch(store)?;
    let mut attempts = 0;
    let (high_lsn, seal) = loop {
        let recovered = recover_from(store)?;
        let seal = recovered.high_lsn + 1;
        match store.append_batch(seal, &SEAL) {
            Ok(()) => break (recovered.high_lsn, seal),
            Err(error) if is_conflict(&error) && attempts < OPEN_SEAL_ATTEMPTS => {
                attempts += 1;
            }
            Err(error) => return Err(error),
        }
    };
    match store.append_batch(GATE_KEY, &GATE) {
        Ok(()) => {}
        Err(error) if is_conflict(&error) => {}
        Err(error) => return Err(error),
    }
    write_frontier(store, epoch, seal + 1)?;
    Ok(high_lsn)
}

impl WalWriter {
    /// Local-disk WAL in `wal_dir`, group commit configured from the
    /// environment.
    pub fn new(wal_dir: PathBuf) -> Self {
        Self::with_config(wal_dir, GroupCommitConfig::from_env())
    }

    pub fn with_config(wal_dir: PathBuf, config: GroupCommitConfig) -> Self {
        std::fs::create_dir_all(&wal_dir).expect("cannot create WAL directory");
        Self::with_store(Arc::new(LocalWalStore::new(wal_dir)), config)
    }

    pub fn with_store(store: Arc<dyn WalStore>, config: GroupCommitConfig) -> Self {
        Self::open(store, config).expect("WAL recovery failed").0
    }

    /// Open a writer on `store` and return the records it recovered (every
    /// complete record of every file, in LSN order). Fails instead of
    /// panicking, for stores that can be briefly unavailable.
    pub fn open(
        store: Arc<dyn WalStore>,
        mut config: GroupCommitConfig,
    ) -> Result<(Self, RecoveredRecords), KoshaError> {
        // Keep the `EPOCH_LSN_GAP` argument true whatever the caller set.
        config.max_bytes = config.max_bytes.clamp(1, MAX_WINDOW_BYTES);
        config.max_inflight_bytes = config.max_inflight_bytes.clamp(1, MAX_WINDOW_BYTES);
        if store.read_meta("origin")?.is_none() {
            store.create_meta("origin", uuid::Uuid::new_v4().to_string().as_bytes())?;
        }
        // Read back: a concurrent opener of a shared stream may have
        // created it first.
        let origin = read_origin(store.as_ref())?
            .ok_or_else(|| invalid("WAL origin missing after creation"))?;
        let conditional = store.conditional();
        // Claimed before the stream is listed: see `WalWriter`. No successor
        // can claim the next epoch before this claim lands.
        let claim_started = (Instant::now(), SystemTime::now());
        let epoch = if conditional {
            Some(claim_epoch(store.as_ref())?)
        } else {
            None
        };
        let mut attempts = 0;
        let (mut recovered, seal) = loop {
            let recovered = recover_from(store.as_ref())?;
            if let Some((file, complete_len)) = recovered.torn_tail {
                // A discarded tail must not become a corrupt middle record after
                // subsequent writes.
                store.truncate_torn_tail(file, complete_len)?;
            }
            let fresh = recovered.files.is_empty() && epoch.is_none_or(|e| e == 1);
            if !conditional || fresh {
                break (recovered, None);
            }
            // Take the key a writer that has put the newest listed object
            // puts its next lone group at (see `Slot::serial_safe`), so it
            // conflicts instead of landing unseen. An empty v1 file: every
            // reader, old or new, decodes it as no records.
            let seal = recovered.high_lsn + 1;
            match store.append_batch(seal, &SEAL) {
                Ok(()) => break (recovered, Some(seal)),
                // Something landed there after the listing: list again.
                Err(error) if is_conflict(&error) && attempts < OPEN_SEAL_ATTEMPTS => {
                    attempts += 1;
                }
                Err(error) => return Err(error),
            }
        };
        let persisted = read_sequence(store.as_ref())?;
        let mut high = persisted.max(recovered.high_lsn).max(seal.unwrap_or(0));
        let mut persisted = persisted;
        // Files that held nothing but records of deleted namespaces (a
        // crash between recording the discard and deleting them).
        let fully_discarded: Vec<u64> = recovered
            .discarded_files
            .iter()
            .copied()
            .filter(|file| !recovered.locations.iter().any(|(f, _, _)| f == file))
            .collect();
        if !fully_discarded.is_empty() {
            if high > persisted {
                store.write_meta("sequence", high.to_string().as_bytes())?;
                persisted = high;
            }
            store.delete(&fully_discarded)?;
            recovered
                .files
                .retain(|file| !fully_discarded.contains(file));
        }
        let discarded = live_discards(&recovered.discarded, recovered.files.iter().copied());
        if discarded != recovered.discarded {
            write_discarded(store.as_ref(), &discarded)?;
        }
        high = high.max(persisted);
        // A writer of an earlier epoch may still put groups it cut before
        // it stopped, under keys and LSNs up to its own head, which can be
        // past anything listed here. Start far above them so they can never
        // overlap this writer's groups (see `EPOCH_LSN_GAP`).
        if epoch.is_some_and(|e| e > 1) {
            high = high.saturating_add(EPOCH_LSN_GAP);
        }
        let mut files: BTreeMap<u64, HashMap<NamespaceId, u64>> = BTreeMap::new();
        for (file, lsn, namespace) in &recovered.locations {
            let max = files
                .entry(*file)
                .or_default()
                .entry(namespace.clone())
                .or_insert(*lsn);
            *max = (*max).max(*lsn);
        }
        // Files without records (seals) are reclaimed like the others.
        for file in recovered.files.iter().chain(seal.iter()) {
            if !recovered.discarded_files.contains(file) {
                files.entry(*file).or_default();
            }
        }
        let next_key = high + 1;
        let frontier = if conditional {
            // Readers may take everything listed above: every group of an
            // earlier writer is resolved or will never be acknowledged.
            // The gate first: readers trust a frontier only while it is there.
            match store.append_batch(GATE_KEY, &GATE) {
                Ok(()) => {}
                Err(error) if is_conflict(&error) => {}
                Err(error) => return Err(error),
            }
            let epoch = epoch.expect("a conditional store claims an epoch");
            write_frontier(store.as_ref(), epoch, next_key)?;
            // Readers take the newest epoch's frontier, so earlier ones are
            // dead weight now. Up to `STALE_FRONTIERS` back: more are left
            // only if that many openers in a row died between their
            // frontier and this delete. A failure only leaves them for the
            // next opener.
            let stale: Vec<String> = (epoch.saturating_sub(STALE_FRONTIERS).max(1)..epoch)
                .map(frontier_name)
                .collect();
            if let Err(error) = store.delete_meta(&stale) {
                eprintln!("WARN: WAL: cannot delete earlier epochs' frontiers: {error}");
            }
            Some(FrontierPublisher::start(
                Arc::clone(&store),
                epoch,
                next_key,
            ))
        } else {
            None
        };
        let anchor_next = match seal {
            Some(seal) => Some(seal + 1),
            None => Some(next_key),
        };
        let writer = Self {
            store,
            origin,
            config,
            state: Mutex::new(WriterState {
                next_lsn: next_key,
                persisted_high: persisted,
                pending: Vec::new(),
                pending_bytes: 0,
                cutting: false,
                window: VecDeque::new(),
                window_bytes: 0,
                resolved_through: high,
                failed: HashMap::new(),
                last_group_len: 0,
                files,
                checkpoints: HashMap::new(),
                files_written: 0,
                next_key,
                ambiguous: Vec::new(),
                ambiguous_key: next_key,
                fenced: None,
                discarded,
                epoch,
                anchor_key: seal,
                anchor_next,
                cascade: None,
                fresh_since: conditional.then_some(claim_started),
                opened_at: Instant::now(),
            }),
            wake: Condvar::new(),
            reclaim: Mutex::new(()),
            observer: crate::write_stats::ObserverSlot::default(),
            frontier,
        };
        Ok((writer, recovered.records))
    }

    pub fn origin(&self) -> &str {
        &self.origin
    }

    /// Highest LSN assigned so far. Under concurrent appends this is not
    /// the caller's own record: use the LSN `append` returns.
    pub fn last_sequence(&self) -> u64 {
        self.state.lock().unwrap().next_lsn - 1
    }

    /// Number of group-commit files this writer has persisted (each one
    /// file fsync plus one directory fsync).
    pub fn files_written(&self) -> u64 {
        self.state.lock().unwrap().files_written
    }

    /// A fresh ingest disk must not reuse sequence numbers already covered
    /// by the remote manifests restored on startup.
    pub fn advance_past(&self, checkpoint: u64) {
        let mut state = self.state.lock().unwrap();
        state.next_lsn = state.next_lsn.max(checkpoint.saturating_add(1));
    }

    /// Record a namespace's published checkpoint without reclaiming files
    /// (startup restore). Lets a later [`clear_through`] of another
    /// namespace reclaim files the two share.
    ///
    /// [`clear_through`]: Self::clear_through
    pub fn note_checkpoint(&self, namespace: &NamespaceId, checkpoint: u64) {
        let mut state = self.state.lock().unwrap();
        let known = state.checkpoints.entry(namespace.clone()).or_insert(0);
        *known = (*known).max(checkpoint);
    }

    /// Reclaim only records covered by a successfully published namespace
    /// manifest. A file shared with other namespaces is deleted once every
    /// namespace in it is checkpointed past its records there; later writes
    /// and every other namespace remain recoverable.
    pub fn clear_through(
        &self,
        namespace: &NamespaceId,
        checkpoint: u64,
    ) -> Result<(), KoshaError> {
        // Reclamations run one at a time so the `sequence` high-water mark
        // is written in order (it never regresses) and concurrent meta
        // writes never share a temporary file.
        let _reclaim = self.reclaim.lock().unwrap();
        let (eligible, high) = {
            let mut state = self.state.lock().unwrap();
            let known = state.checkpoints.entry(namespace.clone()).or_insert(0);
            *known = (*known).max(checkpoint);
            let eligible: Vec<u64> = state
                .files
                .range(..=checkpoint)
                // Not the anchor while a group is in flight: an opener must
                // list it (see `Slot::serial_safe`). A seal (no records)
                // goes with the files before it, once held for `SEAL_HOLD`.
                .filter(|(file, _)| state.anchor_key != Some(**file) || state.window.is_empty())
                .filter(|(_, namespaces)| {
                    namespaces.is_empty() && state.opened_at.elapsed() >= SEAL_HOLD
                        || namespaces.contains_key(namespace)
                            && namespaces.iter().all(|(ns, max)| {
                                state.checkpoints.get(ns).is_some_and(|cp| cp >= max)
                            })
                })
                .map(|(file, _)| *file)
                .collect();
            if eligible.is_empty() {
                return Ok(());
            }
            forget_anchor_in(&mut state, &eligible);
            (eligible, state.next_lsn - 1)
        };
        // Deleted files no longer witness their LSNs: persist the high
        // water mark first so a restart never reuses a checkpointed LSN.
        self.persist_high(high)?;
        self.store.delete(&eligible)?;
        let mut state = self.state.lock().unwrap();
        for file in &eligible {
            state.files.remove(file);
        }
        drop(state);
        self.prune_discarded()
    }

    /// Drop `discarded` entries no remaining file can match. Callers hold
    /// `reclaim`.
    fn prune_discarded(&self) -> Result<(), KoshaError> {
        if self.state.lock().unwrap().discarded.is_empty() {
            return Ok(());
        }
        // A deleted key's records can outlive it in a shared physical file:
        // match against the files still on the store.
        let physical = if self.store.delete_removes_records() {
            None
        } else {
            Some(self.store.list()?)
        };
        let pruned = {
            let state = self.state.lock().unwrap();
            let pruned = match &physical {
                Some(files) => live_discards(&state.discarded, files.iter().copied()),
                None => live_discards(&state.discarded, state.files.keys().copied()),
            };
            if pruned == state.discarded {
                return Ok(());
            }
            pruned
        };
        write_discarded(self.store.as_ref(), &pruned)?;
        self.state.lock().unwrap().discarded = pruned;
        Ok(())
    }

    /// Durably record `high` in the `sequence` meta file unless an equal or
    /// higher value is already there. Callers hold `reclaim`.
    fn persist_high(&self, high: u64) -> Result<(), KoshaError> {
        if high <= self.state.lock().unwrap().persisted_high {
            return Ok(());
        }
        self.store
            .write_meta("sequence", high.to_string().as_bytes())?;
        let mut state = self.state.lock().unwrap();
        state.persisted_high = state.persisted_high.max(high);
        Ok(())
    }

    /// Discard every WAL record of a deleted namespace, whatever its LSN,
    /// so a restart cannot replay them and resurrect the namespace. A
    /// group-commit file that holds only this namespace's records is
    /// deleted now. A file shared with other namespaces' records is kept
    /// (those records are still needed) and counted in the returned number.
    /// For those, the namespace and the highest LSN it has in them are
    /// durably recorded (the `discarded` meta entry) before this returns,
    /// and recovery skips its records at or below that LSN; the namespace
    /// is also marked checkpointed through them, so the file is reclaimed
    /// as soon as the other namespaces in it are checkpointed.
    ///
    /// The caller must keep new records of `namespace` from being appended
    /// until this returns.
    pub fn discard_namespace(&self, namespace: &NamespaceId) -> Result<usize, KoshaError> {
        let _reclaim = self.reclaim.lock().unwrap();
        let (eligible, shared, high, shared_through) = {
            let mut state = self.state.lock().unwrap();
            let mut eligible = Vec::new();
            let mut shared = 0usize;
            let mut through = 0u64;
            let mut shared_through = 0u64;
            for (file, namespaces) in &state.files {
                let Some(max) = namespaces.get(namespace) else {
                    continue;
                };
                through = through.max(*max);
                // The anchor stays while a group is in flight (see
                // `clear_through`); its records are then skipped like
                // those of a shared file.
                let anchored = state.anchor_key == Some(*file) && !state.window.is_empty();
                if namespaces.len() == 1 && !anchored && self.store.delete_removes_records() {
                    eligible.push(*file);
                } else {
                    shared += 1;
                    shared_through = shared_through.max(*max);
                }
            }
            if through > 0 {
                let known = state.checkpoints.entry(namespace.clone()).or_insert(0);
                *known = (*known).max(through);
            }
            if !self.store.delete_removes_records() {
                // Keys already reclaimed may still have records in a file
                // another namespace keeps: skip everything checkpointed.
                let checkpointed = state.checkpoints.get(namespace).copied().unwrap_or(0);
                shared_through = shared_through.max(checkpointed);
            }
            forget_anchor_in(&mut state, &eligible);
            (eligible, shared, state.next_lsn - 1, shared_through)
        };
        if shared_through > 0 {
            // Durable before the delete is acknowledged: a restart must not
            // replay this namespace's records from the shared files.
            let mut discarded = self.state.lock().unwrap().discarded.clone();
            let entry = discarded.entry(namespace.0.clone()).or_insert(0);
            *entry = (*entry).max(shared_through);
            write_discarded(self.store.as_ref(), &discarded)?;
            self.state.lock().unwrap().discarded = discarded;
        }
        if !eligible.is_empty() {
            // Deleted files no longer witness their LSNs (as in
            // `clear_through`).
            self.persist_high(high)?;
            self.store.delete(&eligible)?;
            let mut state = self.state.lock().unwrap();
            for file in &eligible {
                state.files.remove(file);
            }
        }
        Ok(shared)
    }

    /// Deleted namespaces whose records recovery skips, with the highest
    /// LSN skipped (see [`Self::discard_namespace`]).
    pub fn discarded_namespaces(&self) -> BTreeMap<String, u64> {
        self.state.lock().unwrap().discarded.clone()
    }

    /// Append a batch of documents; returns the record's LSN once it is
    /// durable.
    pub fn append(
        &self,
        namespace: &NamespaceId,
        documents: &[Document],
    ) -> Result<u64, KoshaError> {
        let record = WalRecord::new(namespace.clone(), documents.to_vec());
        self.append_record(&record)
    }

    pub fn append_delete(
        &self,
        namespace: &NamespaceId,
        ids: Vec<DocumentId>,
    ) -> Result<u64, KoshaError> {
        let mut record = WalRecord::new(namespace.clone(), Vec::new());
        record.deleted_ids = ids;
        self.append_record(&record)
    }

    pub fn append_versioned_delete(
        &self,
        namespace: &NamespaceId,
        ids: Vec<DocumentId>,
        versioned_deletes: Vec<(DocumentId, kosha_core::VersionedTombstone)>,
    ) -> Result<u64, KoshaError> {
        let mut record = WalRecord::new(namespace.clone(), Vec::new());
        record.deleted_ids = ids;
        record.versioned_deletes = versioned_deletes;
        self.append_record(&record)
    }

    pub fn append_record(&self, record: &WalRecord) -> Result<u64, KoshaError> {
        let lsn = self.enqueue(self.encode(record));
        self.wait_durable(lsn)
    }

    /// Encode (and compress) `record` for [`Self::enqueue`]. Takes no lock.
    pub fn encode(&self, record: &WalRecord) -> EncodedRecord {
        let (payload, compressed) = encode_record_with_compression(record, self.config.compression);
        EncodedRecord {
            namespace: record.namespace.clone(),
            payload,
            compressed,
        }
    }

    /// Queue `record` for the next group commit and return its LSN without
    /// waiting (#785). LSNs are assigned in call order, and groups are
    /// committed in LSN order. The record is not durable, and must not be
    /// acknowledged, until [`Self::wait_durable`] returns `Ok` for its LSN.
    /// Every enqueued LSN must be waited for exactly once: a failure is
    /// kept until its waiter collects it.
    ///
    /// Splitting the two lets a caller assign the order of a write under
    /// its own lock, release that lock and only then wait for the PUT, so
    /// concurrent writers to one namespace share a group commit.
    pub fn enqueue(&self, record: EncodedRecord) -> u64 {
        let state = self.state.lock().unwrap();
        let (state, lsn) =
            self.enqueue_locked(state, record.namespace, record.payload, record.compressed);
        drop(state);
        lsn
    }

    /// Block until the record at `lsn` (from [`Self::enqueue`]) is durable,
    /// leading a group commit if no other caller is. `Err` when its group
    /// failed: the record is not in the WAL.
    pub fn wait_durable(&self, lsn: u64) -> Result<u64, KoshaError> {
        self.await_commit(self.state.lock().unwrap(), lsn)
    }

    /// Append several records into one commit (they land in the same file
    /// unless the group is cut by `max_bytes`). Returns their LSNs in order.
    pub fn append_records(&self, records: &[WalRecord]) -> Result<Vec<u64>, KoshaError> {
        let payloads: Vec<_> = records
            .iter()
            .map(|r| encode_record_with_compression(r, self.config.compression))
            .collect();
        let mut state = self.state.lock().unwrap();
        let mut lsns = Vec::with_capacity(records.len());
        for (record, (payload, compressed)) in records.iter().zip(payloads) {
            let (next, lsn) =
                self.enqueue_locked(state, record.namespace.clone(), payload, compressed);
            state = next;
            lsns.push(lsn);
        }
        let mut first_error = None;
        for lsn in &lsns {
            match self.await_commit(state, *lsn) {
                Ok(_) => {}
                Err(e) => first_error = first_error.or(Some(e)),
            }
            state = self.state.lock().unwrap();
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(lsns),
        }
    }

    fn enqueue_locked<'a>(
        &'a self,
        mut state: MutexGuard<'a, WriterState>,
        namespace: NamespaceId,
        payload: Vec<u8>,
        compressed: bool,
    ) -> (MutexGuard<'a, WriterState>, u64) {
        let lsn = state.next_lsn;
        state.next_lsn += 1;
        state.pending_bytes += FRAME_HEADER + payload.len();
        state.pending.push(PendingRecord {
            lsn,
            namespace,
            payload,
            compressed,
        });
        if state.cutting && state.pending_bytes >= self.config.max_bytes {
            self.wake.notify_all();
        }
        (state, lsn)
    }

    /// Groups that may be in flight at once: one on a local store.
    fn window_limit(&self) -> usize {
        if self.store.conditional() {
            self.config.max_inflight_groups.max(1)
        } else {
            1
        }
    }

    fn await_commit<'a>(
        &'a self,
        mut state: MutexGuard<'a, WriterState>,
        lsn: u64,
    ) -> Result<u64, KoshaError> {
        loop {
            if lsn <= state.resolved_through {
                return match state.failed.remove(&lsn) {
                    Some(error) => Err(error),
                    None => Ok(lsn),
                };
            }
            // Lead the next group while this record still waits to be cut
            // and a slot is free (the bytes bound admits one group past it,
            // so a group of any size can always go once the window drains).
            let waiting = state.pending.first().is_some_and(|r| r.lsn <= lsn);
            let room = state.window.len() < self.window_limit()
                && (state.window.is_empty() || state.window_bytes < self.config.max_inflight_bytes);
            if waiting && room && !state.cutting {
                state.cutting = true;
                state = self.commit_group(state);
                continue;
            }
            state = self.wake.wait(state).unwrap();
        }
    }

    /// Leader: gather a group, put it with one durable write (while other
    /// leaders put theirs), then resolve every group whose turn has come.
    fn commit_group<'a>(
        &'a self,
        mut state: MutexGuard<'a, WriterState>,
    ) -> MutexGuard<'a, WriterState> {
        // Gather while writes are evidently concurrent: the last group held
        // several, or another group is in flight (so this one would wait
        // for it to resolve anyway). A lone writer never waits.
        if (state.last_group_len > 1 || !state.window.is_empty())
            && !self.config.max_delay.is_zero()
        {
            let deadline = Instant::now() + self.config.max_delay;
            while state.pending_bytes < self.config.max_bytes {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                state = self.wake.wait_timeout(state, deadline - now).unwrap().0;
            }
        }
        let mut taken_bytes = 0;
        let mut cut = 0;
        for record in &state.pending {
            if cut > 0 && taken_bytes >= self.config.max_bytes {
                break;
            }
            taken_bytes += FRAME_HEADER + record.payload.len();
            cut += 1;
        }
        let batch: Vec<PendingRecord> = state.pending.drain(..cut).collect();
        state.pending_bytes -= taken_bytes;
        let conditional = self.store.conditional();
        let (first, last) = (batch[0].lsn, batch[batch.len() - 1].lsn);
        let key = if conditional { state.next_key } else { first };
        let serial_safe = conditional
            && state.window.is_empty()
            && state.anchor_next == Some(key)
            && state.fenced.is_none();
        if conditional {
            // The next group goes right after this one, before this one's
            // outcome is known (see `resolve_ready` when it fails).
            state.next_key = last + 1;
        }
        for slot in state.window.iter_mut() {
            slot.overtaken = true;
        }
        state.window.push_back(Slot {
            key,
            first,
            last,
            bytes: taken_bytes,
            serial_safe,
            overtaken: false,
            done: None,
        });
        state.window_bytes += taken_bytes;
        state.last_group_len = batch.len();
        state.cutting = false;
        let fenced = state.fenced.clone();
        let ambiguous = if state.ambiguous_key == key {
            state.ambiguous.clone()
        } else {
            Vec::new()
        };
        let epoch = state.epoch;
        // Another waiter may lead the next group while this one is put.
        self.wake.notify_all();
        drop(state);

        let mut bytes = Vec::with_capacity(taken_bytes);
        let mut locations = Vec::with_capacity(batch.len());
        for record in batch {
            let version = if record.compressed {
                VERSION_ZSTD
            } else {
                VERSION
            };
            encode_frame_version(&mut bytes, record.lsn, &record.payload, version);
            locations.push((record.lsn, record.namespace));
        }
        // Crash-point seam (#257): nothing of this group is durable yet, and
        // no caller has been acknowledged.
        fail::fail_point!("wal.append.before_fsync");
        let persisting = Instant::now();
        let mut outcome = match fenced {
            Some(reason) => GroupOutcome {
                key,
                adopted: None,
                result: Err(GroupFailure::Fenced(reason)),
            },
            None if conditional => self.persist_conditional(key, &bytes, &ambiguous),
            None => GroupOutcome {
                key,
                adopted: None,
                result: self
                    .store
                    .append_batch(key, &bytes)
                    .map_err(GroupFailure::Failed),
            },
        };
        // At or after the landing, on both clocks.
        let returned = (Instant::now(), SystemTime::now());

        if let Some(observer) = self.observer.get() {
            observer.wal_group(&crate::write_stats::WalGroup {
                records: locations.len(),
                bytes: bytes.len(),
                persist: persisting.elapsed(),
                ok: outcome.result.is_ok(),
            });
        }
        let landed = outcome.result.is_ok();
        if landed {
            // Crash-point seam (#257): the group is durable, but no caller
            // has been acknowledged yet.
            fail::fail_point!("wal.append.after_fsync");
        }
        let mut state = self.state.lock().unwrap();
        if let (true, Some(epoch)) = (landed, epoch) {
            let slot = state
                .window
                .iter()
                .find(|slot| slot.first == first)
                .expect("an unresolved group stays in the window");
            // Decided under the lock: a lone group not overtaken by now is
            // resolved before any other group can be cut.
            if !slot.serial_safe || slot.overtaken || !lone_key_trusted(&state, returned) {
                drop(state);
                let checking = (Instant::now(), SystemTime::now());
                let checked = self.check_epoch(epoch);
                state = self.state.lock().unwrap();
                match checked {
                    // No successor had claimed its epoch when this read
                    // started.
                    Ok(()) => {
                        if state.fresh_since.is_none_or(|(at, _)| at < checking.0) {
                            state.fresh_since = Some(checking);
                        }
                    }
                    Err(failure) => outcome.result = Err(failure),
                }
            }
        }
        let attempt =
            matches!(outcome.result, Err(GroupFailure::Failed(_))).then(|| Arc::new(bytes));
        let slot = state
            .window
            .iter_mut()
            .find(|slot| slot.first == first)
            .expect("an unresolved group stays in the window");
        slot.done = Some(SlotDone {
            outcome,
            landed,
            locations,
            attempt,
        });
        self.resolve_ready(&mut state);
        self.wake.notify_all();
        state
    }

    /// After a group landed while it was not alone (or alone, past
    /// [`LONE_GROUP_TRUST`]): succeed only if no
    /// writer of a later epoch has opened the stream. Started after the
    /// landing, so a successor that claimed its epoch before this read
    /// listed the stream after it, and lists this group's object.
    fn check_epoch(&self, epoch: u64) -> Result<(), GroupFailure> {
        match self.store.read_meta(&epoch_name(epoch + 1)) {
            Ok(None) => Ok(()),
            Ok(Some(_)) => Err(GroupFailure::Lost(
                std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!("a newer writer (epoch {}) opened the stream", epoch + 1),
                )
                .into(),
            )),
            Err(error) => Err(GroupFailure::Unverified(error)),
        }
    }

    /// Resolve, in order, every group at the front of the window whose put
    /// has finished.
    fn resolve_ready(&self, state: &mut WriterState) {
        while state.window.front().is_some_and(|slot| slot.done.is_some()) {
            let slot = state.window.pop_front().unwrap();
            let done = slot.done.unwrap();
            state.window_bytes -= slot.bytes;
            let outcome = done.outcome;
            if let Some((file, high, locations)) = outcome.adopted {
                let entry = state.files.entry(file).or_default();
                for (lsn, namespace) in locations {
                    let max = entry.entry(namespace).or_insert(lsn);
                    *max = (*max).max(lsn);
                }
                if self.store.conditional() {
                    note_landed(state, file, high);
                }
                state.next_key = state.next_key.max(high + 1);
                state.files_written += 1;
            }
            if done.landed {
                let file = state.files.entry(outcome.key).or_default();
                for (lsn, namespace) in &done.locations {
                    let max = file.entry(namespace.clone()).or_insert(*lsn);
                    *max = (*max).max(*lsn);
                }
                if self.store.conditional() {
                    note_landed(state, outcome.key, slot.last);
                }
                state.files_written += 1;
            }
            let own_maybe_applied = own_put_maybe_applied(done.landed, &outcome.result);
            let cascaded = state
                .cascade
                .as_ref()
                .filter(|(through, _)| slot.first <= *through)
                .map(|(_, root)| behind(root, own_maybe_applied));
            let failure = match (cascaded.is_some(), outcome.result) {
                (true, _) => cascaded,
                (false, Ok(())) => {
                    state.ambiguous.clear();
                    None
                }
                (false, Err(GroupFailure::Fenced(reason))) => Some(fenced_error(&reason)),
                (false, Err(GroupFailure::Lost(error))) => {
                    let reason = format!(
                        "another writer owns WAL key {} of origin {} ({error})",
                        outcome.key, self.origin
                    );
                    state.fenced.get_or_insert(reason.clone());
                    Some(fenced_error(&reason))
                }
                (false, Err(GroupFailure::Unsent(error))) => {
                    self.retry_key(state, outcome.key, None);
                    Some(error)
                }
                (false, Err(GroupFailure::Failed(error))) => {
                    self.retry_key(state, outcome.key, done.attempt);
                    Some(error)
                }
                // Landed: its key is taken, and the next group goes past it.
                // Its records are in the store, whatever the epoch read's
                // failure says about that read.
                (false, Err(GroupFailure::Unverified(error))) => Some(match error {
                    KoshaError::StorageUnavailable { message, .. } => {
                        KoshaError::storage_unavailable(message, true)
                    }
                    other => other,
                }),
            };
            if let Some(e) = failure {
                // Groups cut while this one was in flight fail with it, so
                // no group is acknowledged unless every group cut before it
                // landed. Their keys may hold landed objects: never reuse
                // them. They fail the way the first one did (a transient
                // store failure stays retryable, a permanent one does not),
                // so the first failure stays the root.
                if let Some(newest) = state.window.back().map(|s| s.last) {
                    let root = match state.cascade.take() {
                        Some((through, root)) if slot.first <= through => root,
                        _ => e.replica(),
                    };
                    state.cascade = Some((newest, root));
                    state.ambiguous.clear();
                }
                for (lsn, _) in &done.locations {
                    state.failed.insert(*lsn, e.replica());
                }
            }
            state.resolved_through = state.resolved_through.max(slot.last);
        }
        if let Some(frontier) = &self.frontier {
            if state.fenced.is_none() {
                let lowest = state
                    .window
                    .front()
                    .map_or(state.next_key, |slot| slot.key.min(state.next_key));
                frontier.advance(lowest);
            }
        }
    }

    /// A lone group failed without landing: the next group retries its key,
    /// as with one group in flight, unless groups after it were already
    /// cut at keys past it.
    fn retry_key(&self, state: &mut WriterState, key: u64, attempt: Option<Arc<Vec<u8>>>) {
        if !self.store.conditional() || !state.window.is_empty() {
            return;
        }
        state.next_key = key;
        if state.ambiguous_key != key {
            state.ambiguous.clear();
            state.ambiguous_key = key;
        }
        if let Some(bytes) = attempt {
            if state.ambiguous.len() == MAX_AMBIGUOUS_PUTS {
                state.ambiguous.remove(0);
            }
            state.ambiguous.push(bytes);
        }
    }

    /// Block until `meta/frontier` covers every group resolved so far, for
    /// tests and tools that read the stream right after writing it.
    pub fn sync_frontier(&self) -> Result<(), KoshaError> {
        match &self.frontier {
            Some(frontier) => frontier.sync(),
            None => Ok(()),
        }
    }

    /// Create the group at `key`. On a conflict the stored object decides:
    /// - the bytes being written now: this put landed although its reply
    ///   said otherwise (an SDK retry of a put whose first reply was lost
    ///   gets 412). The group is persisted.
    /// - a remembered failed attempt: this writer's own earlier put whose
    ///   reply was lost. That file is adopted and the group retries at the
    ///   key after it.
    /// - nothing, or unreadable: the outcome is unknown (an earlier put may
    ///   still be in flight). The group fails and the key is retried.
    /// - anything else: another writer owns the key; fence this one.
    ///
    /// With [`MAX_AMBIGUOUS_PUTS`] failed attempts remembered for `key`,
    /// the key is read before anything is sent (#368). Remembering one more
    /// attempt would forget the oldest, and if that one had landed, the
    /// conflict it causes later would look like another writer and fence
    /// this one for good. So an existing object is resolved as above
    /// without a put, and a failed read fails the group without a put:
    /// nothing new can land, so nothing has to be remembered or forgotten.
    fn persist_conditional(
        &self,
        key: u64,
        bytes: &[u8],
        ambiguous: &[Arc<Vec<u8>>],
    ) -> GroupOutcome {
        let outcome = |key, adopted, result| GroupOutcome {
            key,
            adopted,
            result,
        };
        let found = if ambiguous.len() >= MAX_AMBIGUOUS_PUTS {
            match self.read_conflicting(key) {
                Ok(found) => found,
                Err(error) => {
                    let message = format!(
                        "WAL key {key} has {} earlier puts with an unknown outcome and \
                         cannot be read back yet; not sending another ({error})",
                        ambiguous.len()
                    );
                    let error = match &error {
                        // Nothing was sent: whatever the read's outcome, this
                        // group's records cannot have landed.
                        KoshaError::StorageUnavailable { .. } => {
                            KoshaError::storage_unavailable(message, false)
                        }
                        KoshaError::Io(io) => std::io::Error::new(io.kind(), message).into(),
                        _ => std::io::Error::other(message).into(),
                    };
                    return outcome(key, None, Err(GroupFailure::Unsent(error)));
                }
            }
        } else {
            None
        };
        let (stored, error) = match found {
            // Not sent: the key is taken, by this writer or by another.
            Some(stored) => {
                let error = std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!("WAL key {key} already holds an object; this group was not sent"),
                );
                (stored, KoshaError::from(error))
            }
            None => {
                let error = match self.store.append_batch(key, bytes) {
                    Ok(()) => return outcome(key, None, Ok(())),
                    Err(error) if is_conflict(&error) => error,
                    Err(error) => return outcome(key, None, Err(GroupFailure::Failed(error))),
                };
                let stored = match self.read_conflicting(key) {
                    Ok(Some(stored)) => stored,
                    Ok(None) | Err(_) => {
                        return outcome(key, None, Err(GroupFailure::Failed(error)))
                    }
                };
                if stored == bytes {
                    return outcome(key, None, Ok(()));
                }
                (stored, error)
            }
        };
        let decoded = Some(stored)
            .filter(|stored| ambiguous.iter().any(|attempt| **attempt == *stored))
            .and_then(|stored| decode_frames(&stored, key).ok())
            .filter(|decoded| !decoded.torn);
        let Some(decoded) = decoded else {
            return outcome(key, None, Err(GroupFailure::Lost(error)));
        };
        let high = decoded.records.last().map_or(key, |(lsn, _)| *lsn);
        let locations = decoded
            .records
            .into_iter()
            .map(|(lsn, record)| (lsn, record.namespace))
            .collect();
        let retry = high + 1;
        let result = match self.store.append_batch(retry, bytes) {
            Ok(()) => Ok(()),
            Err(error) if is_conflict(&error) => match self.read_conflicting(retry) {
                Ok(Some(stored)) if stored == bytes => Ok(()),
                Ok(Some(_)) => Err(GroupFailure::Lost(error)),
                Ok(None) | Err(_) => Err(GroupFailure::Failed(error)),
            },
            Err(error) => Err(GroupFailure::Failed(error)),
        };
        outcome(retry, Some((key, high, locations)), result)
    }

    /// The object at `key` after a conflicting put; `None` when there is
    /// none (yet).
    fn read_conflicting(&self, key: u64) -> Result<Option<Vec<u8>>, KoshaError> {
        match self.store.read(key) {
            Ok(stored) => Ok(Some(stored)),
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Explicit administrative reset. Normal flushes use `clear_through`
    /// only after durable publication.
    pub fn clear(&self) -> Result<(), KoshaError> {
        let _reclaim = self.reclaim.lock().unwrap();
        let high = self.state.lock().unwrap().next_lsn - 1;
        self.persist_high(high)?;
        let files = list_groups(self.store.as_ref())?;
        self.store.delete(&files)?;
        let mut state = self.state.lock().unwrap();
        for file in &files {
            state.files.remove(file);
        }
        // The anchor is gone: the next group is checked against the epoch.
        state.anchor_key = None;
        state.anchor_next = None;
        state.checkpoints.clear();
        drop(state);
        self.prune_discarded()
    }

    /// Read all records from all WAL files for recovery.
    pub fn recover(wal_dir: &Path) -> Result<Vec<WalRecord>, KoshaError> {
        Ok(Self::recover_sequenced(wal_dir)?
            .into_iter()
            .map(|(_, r)| r)
            .collect())
    }

    /// Every recoverable record with its LSN, in LSN order.
    pub fn recover_sequenced(wal_dir: &Path) -> Result<Vec<(u64, WalRecord)>, KoshaError> {
        Ok(recover_from(&LocalWalStore::new(wal_dir.to_path_buf()))?.records)
    }

    #[cfg(test)]
    fn pending_len(&self) -> usize {
        self.state.lock().unwrap().pending.len()
    }

    /// Move only the wall clock of [`WriterState::fresh_since`] `by` into
    /// the past: as if the host was suspended that long (the monotonic
    /// clock stops while suspended).
    #[cfg(test)]
    pub(crate) fn rewind_wall_clock(&self, by: Duration) {
        let mut state = self.state.lock().unwrap();
        state.fresh_since = state.fresh_since.map(|(at, wall)| (at, wall - by));
    }

    /// Move this writer's clocks `by` into the past: as if it opened, and
    /// last knew no successor existed, that much earlier.
    #[cfg(test)]
    pub(crate) fn rewind_clocks(&self, by: Duration) {
        let mut state = self.state.lock().unwrap();
        state.opened_at = state
            .opened_at
            .checked_sub(by)
            .expect("uptime covers the rewind");
        state.fresh_since = state.fresh_since.map(|(at, wall)| {
            (
                at.checked_sub(by).expect("uptime covers the rewind"),
                wall - by,
            )
        });
    }
}

/// Deterministic namespace-to-stripe mapping (FNV-1a 64-bit, Phase V.2).
///
/// Every namespace always maps to the same stripe for a given `stripes` count,
/// keeping per-namespace LSNs strictly monotonic while letting distinct
/// namespaces commit to object storage concurrently across `stripes` lanes.
pub fn stripe_for_namespace(namespace: &NamespaceId, stripes: usize) -> usize {
    if stripes <= 1 {
        return 0;
    }
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in namespace.0.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash as usize) % stripes
}

/// Partitioned WAL writer backed by `N >= 1` independent [`WalWriter`] stripes
/// (Phase V.2).
///
/// When `N == 1`, behavior and on-disk/S3 layout are identical to a single
/// [`WalWriter`]. When `N > 1`, each namespace hashes deterministically to one
/// stripe so up to `N` group-commit S3 PUTs execute concurrently across
/// namespaces while preserving strict per-namespace LSN ordering and fencing.
pub struct StripedWalWriter {
    stripes: Vec<WalWriter>,
}

impl StripedWalWriter {
    /// Report every stripe's group commits to `observer` (#785).
    pub(crate) fn set_observer(&self, observer: Arc<dyn crate::write_stats::WriteObserver>) {
        for stripe in &self.stripes {
            stripe.observer.set(Arc::clone(&observer));
        }
    }

    pub fn single(writer: WalWriter) -> Self {
        Self {
            stripes: vec![writer],
        }
    }

    /// Open `stores.len()` independent WAL stripes (`stores` must be non-empty).
    pub fn open(
        stores: Vec<Arc<dyn WalStore>>,
        config: GroupCommitConfig,
    ) -> Result<(Self, RecoveredRecords), KoshaError> {
        assert!(
            !stores.is_empty(),
            "StripedWalWriter requires at least one store"
        );
        let mut stripes = Vec::with_capacity(stores.len());
        let mut recovered = Vec::new();
        for store in stores {
            let (writer, records) = WalWriter::open(store, config.clone())?;
            stripes.push(writer);
            recovered.extend(records);
        }
        Ok((Self { stripes }, recovered))
    }

    pub fn stripe_count(&self) -> usize {
        self.stripes.len()
    }

    pub fn primary_origin(&self) -> &str {
        self.stripes[0].origin()
    }

    pub fn stripe_for(&self, namespace: &NamespaceId) -> &WalWriter {
        &self.stripes[stripe_for_namespace(namespace, self.stripes.len())]
    }

    pub fn origin_for(&self, namespace: &NamespaceId) -> &str {
        self.stripe_for(namespace).origin()
    }

    pub fn append(
        &self,
        namespace: &NamespaceId,
        documents: &[Document],
    ) -> Result<u64, KoshaError> {
        self.stripe_for(namespace).append(namespace, documents)
    }

    pub fn append_delete(
        &self,
        namespace: &NamespaceId,
        ids: Vec<DocumentId>,
    ) -> Result<u64, KoshaError> {
        self.stripe_for(namespace).append_delete(namespace, ids)
    }

    pub fn append_versioned_delete(
        &self,
        namespace: &NamespaceId,
        ids: Vec<DocumentId>,
        versioned_deletes: Vec<(DocumentId, kosha_core::VersionedTombstone)>,
    ) -> Result<u64, KoshaError> {
        self.stripe_for(namespace)
            .append_versioned_delete(namespace, ids, versioned_deletes)
    }

    pub fn clear_through(
        &self,
        namespace: &NamespaceId,
        checkpoint: u64,
    ) -> Result<(), KoshaError> {
        self.stripe_for(namespace)
            .clear_through(namespace, checkpoint)
    }

    pub fn discard_namespace(&self, namespace: &NamespaceId) -> Result<usize, KoshaError> {
        self.stripe_for(namespace).discard_namespace(namespace)
    }

    pub fn note_checkpoint(&self, namespace: &NamespaceId, checkpoint: u64) {
        self.stripe_for(namespace)
            .note_checkpoint(namespace, checkpoint);
    }

    pub fn advance_past(&self, namespace: &NamespaceId, lsn: u64) {
        self.stripe_for(namespace).advance_past(lsn);
    }

    pub fn clear(&self) -> Result<(), KoshaError> {
        for stripe in &self.stripes {
            stripe.clear()?;
        }
        Ok(())
    }

    /// [`WalWriter::sync_frontier`] on every stripe.
    pub fn sync_frontier(&self) -> Result<(), KoshaError> {
        for stripe in &self.stripes {
            stripe.sync_frontier()?;
        }
        Ok(())
    }
}

/// Read-only counterpart to [`StripedWalWriter`] for `Role::Indexer` pods
/// (Phase V.2).
///
/// Discovers pending namespaces across all stripes in parallel and reads any
/// namespace's tail exclusively from its 1/N stripe.
pub struct StripedWalReader {
    stripes: Vec<Option<WalReader>>,
}

impl StripedWalReader {
    pub fn open(stores: &[Arc<dyn WalStore>]) -> Result<Self, KoshaError> {
        let mut stripes = Vec::with_capacity(stores.len());
        for store in stores {
            stripes.push(WalReader::open(Arc::clone(store))?);
        }
        Ok(Self { stripes })
    }

    pub fn is_empty(&self) -> bool {
        self.stripes.iter().all(Option::is_none)
    }

    pub fn stripe_count(&self) -> usize {
        self.stripes.len()
    }

    pub fn origin_for(&self, namespace: &NamespaceId) -> Option<&str> {
        let idx = stripe_for_namespace(namespace, self.stripes.len());
        self.stripes.get(idx)?.as_ref().map(WalReader::origin)
    }

    /// Discover pending namespaces across all initialized stripes in parallel.
    /// `checkpoints` maps `(namespace, wal_origin) -> committed wal_checkpoint`.
    pub fn discover_pending(
        &self,
        checkpoints: &HashMap<(NamespaceId, String), u64>,
    ) -> Result<Vec<(NamespaceId, u64)>, KoshaError> {
        self.discover_pending_cached(checkpoints, &DiscoveryCache::default())
    }

    /// [`Self::discover_pending`] with summaries of the objects read on
    /// earlier passes kept in `cache` (see [`DiscoveryCache`]); streams
    /// this reader no longer has are dropped from it.
    pub fn discover_pending_cached(
        &self,
        checkpoints: &HashMap<(NamespaceId, String), u64>,
        cache: &DiscoveryCache,
    ) -> Result<Vec<(NamespaceId, u64)>, KoshaError> {
        let active: Vec<&WalReader> = self.stripes.iter().flatten().collect();
        let origins: Vec<&str> = active.iter().map(|r| r.origin()).collect();
        cache.retain_streams(&origins);
        if active.is_empty() {
            return Ok(Vec::new());
        }
        let per_stripe: Vec<Result<Vec<(NamespaceId, u64)>, KoshaError>> = if active.len() == 1 {
            let r = active[0];
            let origin = r.origin();
            let cp: HashMap<NamespaceId, u64> = checkpoints
                .iter()
                .filter(|((_, o), _)| o == origin)
                .map(|((ns, _), &v)| (ns.clone(), v))
                .collect();
            vec![r.discover_pending_cached(&cp, cache)]
        } else {
            std::thread::scope(|scope| {
                let handles: Vec<_> = active
                    .into_iter()
                    .map(|r| {
                        scope.spawn(move || {
                            let origin = r.origin();
                            let cp: HashMap<NamespaceId, u64> = checkpoints
                                .iter()
                                .filter(|((_, o), _)| o == origin)
                                .map(|((ns, _), &v)| (ns.clone(), v))
                                .collect();
                            r.discover_pending_cached(&cp, cache)
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| h.join().expect("WAL discovery thread panicked"))
                    .collect()
            })
        };
        let mut merged: BTreeMap<String, u64> = BTreeMap::new();
        for res in per_stripe {
            for (ns, lsn) in res? {
                let entry = merged.entry(ns.0).or_insert(lsn);
                *entry = (*entry).max(lsn);
            }
        }
        Ok(merged
            .into_iter()
            .map(|(ns, lsn)| (NamespaceId(ns), lsn))
            .collect())
    }

    pub fn read_namespace_tail(
        &self,
        namespace: &NamespaceId,
        after: u64,
    ) -> Result<(u64, RecoveredRecords), KoshaError> {
        let idx = stripe_for_namespace(namespace, self.stripes.len());
        match self.stripes.get(idx).and_then(Option::as_ref) {
            Some(reader) => reader.read_namespace_tail(namespace, after),
            None => Ok((after, Vec::new())),
        }
    }

    /// [`WalReader::read_namespace_tail_rounds`] on `namespace`'s stripe.
    pub fn read_namespace_tail_rounds(
        &self,
        namespace: &NamespaceId,
        after: u64,
        round_bytes: Option<u64>,
        round: impl FnMut(RecoveredRecords) -> Result<(), KoshaError>,
    ) -> Result<(), KoshaError> {
        let idx = stripe_for_namespace(namespace, self.stripes.len());
        match self.stripes.get(idx).and_then(Option::as_ref) {
            Some(reader) => reader.read_namespace_tail_rounds(namespace, after, round_bytes, round),
            None => Ok(()),
        }
    }
}

/// An earlier put of this writer that landed although it reported a
/// failure: `(key, highest LSN, (lsn, namespace) of each record)`.
type AdoptedFile = (u64, u64, Vec<(u64, NamespaceId)>);

/// Result of persisting one group: the key it was written (or tried) at,
/// and an [`AdoptedFile`] found on the way.
struct GroupOutcome {
    key: u64,
    adopted: Option<AdoptedFile>,
    result: Result<(), GroupFailure>,
}

enum GroupFailure {
    /// The writer was already fenced.
    Fenced(String),
    /// Another writer owns the key: fence this one.
    Lost(KoshaError),
    /// The put failed (or its outcome is unknown); the key is retried.
    Failed(KoshaError),
    /// Nothing was sent, so there is no attempt to remember; the key is
    /// retried.
    Unsent(KoshaError),
    /// The object landed but the epoch check could not be read, so the
    /// group is not acknowledged. The key is taken, so it is not retried.
    Unverified(KoshaError),
}

/// Whether a lone group whose put returned at `returned` may rely on its
/// key alone (see [`Slot::serial_safe`]): only within [`LONE_GROUP_TRUST`]
/// of the last moment no successor existed, on both clocks. A successor's
/// seal is newer than that moment and is kept [`SEAL_HOLD`] after it was
/// placed, so it still fences the key. The monotonic clock stops while
/// the host is suspended and the wall clock can step; a group counts as
/// trusted only when neither says the window passed (a wall clock that
/// went backwards counts as passed).
fn lone_key_trusted(state: &WriterState, returned: (Instant, SystemTime)) -> bool {
    state.fresh_since.is_some_and(|(at, wall)| {
        returned.0.saturating_duration_since(at) < LONE_GROUP_TRUST
            && returned
                .1
                .duration_since(wall)
                .is_ok_and(|passed| passed < LONE_GROUP_TRUST)
    })
}

/// The anchor is about to be deleted: until the next object lands, a lone
/// group is checked against the epoch instead (no group is in flight, so
/// none relies on it now).
fn forget_anchor_in(state: &mut WriterState, deleting: &[u64]) {
    if state
        .anchor_key
        .is_some_and(|anchor| deleting.contains(&anchor))
    {
        state.anchor_key = None;
        state.anchor_next = None;
    }
}

/// Record that this writer's object at `key` (last LSN `last`) exists.
fn note_landed(state: &mut WriterState, key: u64, last: u64) {
    if state.anchor_key.is_none_or(|anchor| key > anchor) {
        state.anchor_key = Some(key);
        state.anchor_next = Some(last + 1);
    }
}

/// The error of a group that fails because a group put before it did. It
/// takes that failure's class (a transient store failure stays retryable,
/// a permanent one does not) and its own outcome: whether its own put may
/// have taken effect (`maybe_applied`: it landed, or its put's outcome is
/// unknown) or certainly did not (never sent, or refused).
fn behind(root: &KoshaError, maybe_applied: bool) -> KoshaError {
    let message = format!("a WAL group put before this one failed: {root}");
    match root {
        KoshaError::StorageUnavailable { .. } => {
            KoshaError::storage_unavailable(message, maybe_applied)
        }
        KoshaError::Io(io) => std::io::Error::new(io.kind(), message).into(),
        _ => std::io::Error::other(message).into(),
    }
}

/// Whether a group's own put may have taken effect: it landed, or it failed
/// in a way the store says may still have applied.
fn own_put_maybe_applied(landed: bool, result: &Result<(), GroupFailure>) -> bool {
    landed
        || matches!(
            result,
            Err(GroupFailure::Failed(KoshaError::StorageUnavailable {
                maybe_applied: true,
                ..
            }))
        )
}

fn is_conflict(error: &KoshaError) -> bool {
    matches!(error, KoshaError::Io(io) if io.kind() == std::io::ErrorKind::AlreadyExists)
}

fn fenced_error(reason: &str) -> KoshaError {
    std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        format!("WAL writer fenced, restart to re-read the stream: {reason}"),
    )
    .into()
}

struct Recovered {
    records: Vec<(u64, WalRecord)>,
    /// Every file listed, ascending.
    files: Vec<u64>,
    /// The `discarded` meta entry as read.
    discarded: BTreeMap<String, u64>,
    /// Files with at least one record skipped because its namespace was
    /// discarded.
    discarded_files: Vec<u64>,
    /// (file, lsn, namespace) for every recovered record.
    locations: Vec<(u64, u64, NamespaceId)>,
    /// Highest LSN or file name seen, including a torn file's.
    high_lsn: u64,
    /// Final file ending in an incomplete frame: (file, complete prefix).
    torn_tail: Option<(u64, usize)>,
}

fn recover_from(store: &dyn WalStore) -> Result<Recovered, KoshaError> {
    let files = list_groups(store)?;
    let discarded = read_discarded(store)?;
    let mut recovered = Recovered {
        files: files.clone(),
        discarded,
        discarded_files: Vec::new(),
        records: Vec::new(),
        locations: Vec::new(),
        high_lsn: files.last().copied().unwrap_or(0),
        torn_tail: None,
    };
    let mut previous = 0u64;
    for (n, file) in files.iter().enumerate() {
        // A previous writer of the stream (a pod being replaced) may still
        // be reclaiming: an object it deleted is already checkpointed.
        let Some(data) = read_listed(store, *file)? else {
            continue;
        };
        let decoded = decode_frames(&data, *file)?;
        if decoded.torn {
            if n + 1 != files.len() {
                return Err(torn());
            }
            recovered.torn_tail = Some((*file, decoded.complete_len));
        }
        for (lsn, record) in decoded.records {
            if lsn < previous {
                return Err(invalid("WAL LSNs out of order"));
            }
            previous = lsn;
            recovered.high_lsn = recovered.high_lsn.max(lsn);
            if recovered
                .discarded
                .get(&record.namespace.0)
                .is_some_and(|through| lsn <= *through)
            {
                // A deleted namespace's record (see `discard_namespace`).
                if recovered.discarded_files.last() != Some(file) {
                    recovered.discarded_files.push(*file);
                }
                continue;
            }
            recovered
                .locations
                .push((*file, lsn, record.namespace.clone()));
            recovered.records.push((lsn, record));
        }
    }
    Ok(recovered)
}

fn encode_frame(out: &mut Vec<u8>, lsn: u64, payload: &[u8]) {
    encode_frame_version(out, lsn, payload, VERSION);
}

fn encode_frame_version(out: &mut Vec<u8>, lsn: u64, payload: &[u8], version: u32) {
    let lsn_bytes = lsn.to_le_bytes();
    let crc = crc32c::crc32c_append(crc32c::crc32c(&lsn_bytes), payload);
    out.extend_from_slice(&MAGIC.to_le_bytes());
    out.extend_from_slice(&version.to_le_bytes());
    out.extend_from_slice(&lsn_bytes);
    out.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(payload);
}

fn encode_record_with_compression(
    record: &WalRecord,
    compression: WalCompression,
) -> (Vec<u8>, bool) {
    let raw = encode_record(record);
    match compression {
        WalCompression::None => (raw, false),
        WalCompression::Zstd(level) => {
            // Skip compression for tiny records where zstd framing cannot win.
            if raw.len() < 128 {
                return (raw, false);
            }
            match zstd::bulk::compress(&raw, level) {
                Ok(compressed) if compressed.len() < raw.len() => (compressed, true),
                _ => (raw, false),
            }
        }
    }
}

const VALUE_STRING: u8 = 0;
const VALUE_F32: u8 = 1;
/// Optional trailer tag appended after `deleted_ids` in v3 WAL records when
/// `WalRecord::versioned_deletes` is non-empty (#948). Records without
/// versioned tombstones emit the exact pre-#948 byte representation.
const WAL_EXT_VERSIONED_DELETES: u8 = 1;

fn field_type_code(field_type: FieldType) -> u8 {
    match field_type {
        FieldType::Text => 0,
        // Normalized to `Keyword` at ingest; recorded as one regardless.
        FieldType::Keyword | FieldType::Uuid => 1,
        // Likewise normalized to `Integer` (#825).
        FieldType::Integer | FieldType::Uint => 2,
        FieldType::Float => 3,
        FieldType::Date => 4,
        FieldType::Boolean => 5,
        FieldType::Vector => 6,
        FieldType::GeoPoint => 7,
        FieldType::SparseVector => 8,
        FieldType::Bytes => 9,
    }
}

fn field_type_from_code(code: u8) -> Result<FieldType, KoshaError> {
    Ok(match code {
        0 => FieldType::Text,
        1 => FieldType::Keyword,
        2 => FieldType::Integer,
        3 => FieldType::Float,
        4 => FieldType::Date,
        5 => FieldType::Boolean,
        6 => FieldType::Vector,
        7 => FieldType::GeoPoint,
        8 => FieldType::SparseVector,
        9 => FieldType::Bytes,
        _ => return Err(invalid("unknown WAL field type")),
    })
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

/// A vector value whose JSON text is exactly what serde_json prints for its
/// f32s (every value built by `Field::vector`) is stored as raw f32 and
/// re-serialized on replay to the same text. Anything else stays a string,
/// so replay never changes a stored value.
fn binary_vector(field: &Field) -> Option<Vec<f32>> {
    if field.field_type != FieldType::Vector {
        return None;
    }
    let vector: Vec<f32> = serde_json::from_str(&field.value).ok()?;
    (serde_json::to_string(&vector).ok()? == field.value).then_some(vector)
}

/// v3 record payload: namespace, timestamp, documents (id, fields with a
/// type code and a string or f32 value), deleted IDs.
pub(crate) fn encode_record(record: &WalRecord) -> Vec<u8> {
    let mut out = Vec::new();
    put_str(&mut out, &record.namespace.0);
    out.extend_from_slice(&record.timestamp.to_le_bytes());
    out.extend_from_slice(&(record.documents.len() as u32).to_le_bytes());
    for doc in &record.documents {
        put_str(&mut out, &doc.id.0);
        out.extend_from_slice(&(doc.fields.len() as u32).to_le_bytes());
        for field in &doc.fields {
            put_str(&mut out, &field.name);
            out.push(field_type_code(field.field_type));
            match binary_vector(field) {
                Some(vector) => {
                    out.push(VALUE_F32);
                    out.extend_from_slice(&(vector.len() as u32).to_le_bytes());
                    for value in vector {
                        out.extend_from_slice(&value.to_le_bytes());
                    }
                }
                None => {
                    out.push(VALUE_STRING);
                    out.extend_from_slice(&(field.value.len() as u64).to_le_bytes());
                    out.extend_from_slice(field.value.as_bytes());
                }
            }
        }
    }
    out.extend_from_slice(&(record.deleted_ids.len() as u32).to_le_bytes());
    for id in &record.deleted_ids {
        put_str(&mut out, &id.0);
    }
    if !record.versioned_deletes.is_empty() {
        out.push(WAL_EXT_VERSIONED_DELETES);
        out.extend_from_slice(&(record.versioned_deletes.len() as u32).to_le_bytes());
        for (id, tombstone) in &record.versioned_deletes {
            put_str(&mut out, &id.0);
            put_str(&mut out, &tombstone.field);
            put_str(&mut out, &tombstone.version);
            out.extend_from_slice(&tombstone.deleted_at_ms.to_le_bytes());
        }
    }
    out
}

fn decode_record(payload: &[u8]) -> Result<WalRecord, KoshaError> {
    let mut input = payload;
    let input = &mut input;
    let len = u32_value(input)? as usize;
    let namespace = NamespaceId(string(input, len)?);
    let timestamp = u64_value(input)?;
    let count = u32_value(input)?;
    let mut documents = Vec::new();
    for _ in 0..count {
        let len = u32_value(input)? as usize;
        let id = DocumentId(string(input, len)?);
        let field_count = u32_value(input)?;
        let mut fields = Vec::new();
        for _ in 0..field_count {
            let len = u32_value(input)? as usize;
            let name = string(input, len)?;
            let field_type = field_type_from_code(take(input, 1)?[0])?;
            let value = match take(input, 1)?[0] {
                VALUE_STRING => {
                    let len = usize::try_from(u64_value(input)?)
                        .map_err(|_| invalid("WAL field too large"))?;
                    string(input, len)?
                }
                VALUE_F32 if field_type == FieldType::Vector => {
                    let dims = u32_value(input)? as usize;
                    let raw = take(input, dims.checked_mul(4).ok_or_else(torn)?)?;
                    let vector: Vec<f32> = raw
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|b| f32::from_le_bytes(*b))
                        .collect();
                    serde_json::to_string(&vector)?
                }
                _ => return Err(invalid("unknown WAL value encoding")),
            };
            fields.push(Field {
                name,
                field_type,
                value,
            });
        }
        documents.push(Document { id, fields });
    }
    let deleted = u32_value(input)?;
    let mut deleted_ids = Vec::new();
    for _ in 0..deleted {
        let len = u32_value(input)? as usize;
        deleted_ids.push(DocumentId(string(input, len)?));
    }
    let mut versioned_deletes = Vec::new();
    if !input.is_empty() {
        match take(input, 1)?[0] {
            WAL_EXT_VERSIONED_DELETES => {
                let count = u32_value(input)?;
                if count == 0 {
                    return Err(invalid("empty WAL versioned_deletes extension"));
                }
                for _ in 0..count {
                    let len = u32_value(input)? as usize;
                    let id = DocumentId(string(input, len)?);
                    let len = u32_value(input)? as usize;
                    let field = string(input, len)?;
                    let len = u32_value(input)? as usize;
                    let version = string(input, len)?;
                    let deleted_at_ms = u64_value(input)?;
                    versioned_deletes.push((
                        id,
                        kosha_core::VersionedTombstone {
                            field,
                            version,
                            deleted_at_ms,
                        },
                    ));
                }
            }
            _ => return Err(invalid("trailing WAL record bytes")),
        }
    }
    if !input.is_empty() {
        return Err(invalid("trailing WAL record bytes"));
    }
    Ok(WalRecord {
        namespace,
        documents,
        deleted_ids,
        versioned_deletes,
        timestamp,
    })
}

struct DecodedFile {
    records: Vec<(u64, WalRecord)>,
    /// Bytes of whole frames (the whole file unless `torn`).
    complete_len: usize,
    /// The file ends in an incomplete frame.
    torn: bool,
}

/// Decode one WAL file of any version. An incomplete final frame is
/// reported as `torn` with every complete frame before it; malformed or
/// checksum-failed data is an error.
fn decode_frames(data: &[u8], file_lsn: u64) -> Result<DecodedFile, KoshaError> {
    let mut records = Vec::new();
    let scanned = scan_frames(data, file_lsn, |lsn, version, payload| {
        records.push((lsn, frame_record(version, payload)?));
        Ok(())
    })?;
    match scanned {
        Scanned::Framed { complete_len, torn } => Ok(DecodedFile {
            records,
            complete_len,
            torn,
        }),
        // v1/v2: a whole file is one unit and takes the file's LSN.
        Scanned::Legacy => match decode_file(data) {
            Ok(records) => Ok(DecodedFile {
                records: records.into_iter().map(|r| (file_lsn, r)).collect(),
                complete_len: data.len(),
                torn: false,
            }),
            Err(KoshaError::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                Ok(DecodedFile {
                    records: Vec::new(),
                    complete_len: 0,
                    torn: true,
                })
            }
            Err(e) => Err(e),
        },
    }
}

/// What [`scan_frames`] found.
enum Scanned {
    /// A v1/v2 file: no frames; decode it whole with [`decode_file`].
    Legacy,
    /// A v3/v4 file (or fewer than 8 bytes: torn, empty).
    Framed {
        /// Bytes of whole frames (the whole file unless `torn`).
        complete_len: usize,
        /// The file ends in an incomplete frame.
        torn: bool,
    },
}

/// Walk the complete frames of a v3/v4 file in order, passing each one's
/// LSN, version and stored payload to `visit` once its magic, version,
/// checksum and LSN order are verified. Payloads are not decoded here:
/// [`frame_record`] decodes one, [`frame_namespace`] reads only its
/// namespace.
fn scan_frames(
    data: &[u8],
    file_lsn: u64,
    mut visit: impl FnMut(u64, u32, &[u8]) -> Result<(), KoshaError>,
) -> Result<Scanned, KoshaError> {
    if data.len() < 8 {
        return Ok(Scanned::Framed {
            complete_len: 0,
            torn: true,
        });
    }
    let version = u32::from_le_bytes(data[4..8].try_into().unwrap());
    if u32::from_le_bytes(data[..4].try_into().unwrap()) != MAGIC {
        return Err(invalid("invalid WAL magic"));
    }
    if version != VERSION && version != VERSION_ZSTD {
        return Ok(Scanned::Legacy);
    }
    let mut offset = 0;
    let mut previous: Option<u64> = None;
    while offset < data.len() {
        let rest = &data[offset..];
        if rest.len() < FRAME_HEADER {
            return Ok(Scanned::Framed {
                complete_len: offset,
                torn: true,
            });
        }
        let mut header = &rest[..FRAME_HEADER];
        if u32_value(&mut header)? != MAGIC {
            return Err(invalid("invalid WAL magic"));
        }
        let frame_version = u32_value(&mut header)?;
        if frame_version != VERSION && frame_version != VERSION_ZSTD {
            return Err(invalid("mixed WAL frame versions"));
        }
        let lsn_bytes: [u8; 8] = header[..8].try_into().unwrap();
        let lsn = u64_value(&mut header)?;
        let len = u64_value(&mut header)?;
        let crc = u32_value(&mut header)?;
        let available = (rest.len() - FRAME_HEADER) as u64;
        if len > available {
            return Ok(Scanned::Framed {
                complete_len: offset,
                torn: true,
            });
        }
        let payload = &rest[FRAME_HEADER..FRAME_HEADER + len as usize];
        if crc32c::crc32c_append(crc32c::crc32c(&lsn_bytes), payload) != crc {
            return Err(invalid("WAL checksum mismatch"));
        }
        if lsn < file_lsn || previous.is_some_and(|p| lsn <= p) {
            return Err(invalid("WAL LSN out of order"));
        }
        previous = Some(lsn);
        visit(lsn, frame_version, payload)?;
        offset += FRAME_HEADER + len as usize;
    }
    Ok(Scanned::Framed {
        complete_len: data.len(),
        torn: false,
    })
}

/// Decode the record in one verified frame payload.
fn frame_record(version: u32, payload: &[u8]) -> Result<WalRecord, KoshaError> {
    // The payload is complete and checksummed: a short read inside it
    // is corruption, not a torn tail.
    let decompressed;
    let raw_payload = if version == VERSION_ZSTD {
        decompressed = zstd::stream::decode_all(payload)
            .map_err(|_| invalid("corrupt zstd WAL record payload"))?;
        decompressed.as_slice()
    } else {
        payload
    };
    decode_record(raw_payload).map_err(|e| match e {
        KoshaError::Io(io) if io.kind() == std::io::ErrorKind::UnexpectedEof => {
            invalid("truncated WAL record payload")
        }
        other => other,
    })
}

/// The namespace bytes of the record in one verified frame payload (its
/// first field), without decoding the rest of the record. A v4 payload is
/// decompressed only as far as the namespace.
fn frame_namespace(version: u32, payload: &[u8]) -> Result<Cow<'_, [u8]>, KoshaError> {
    if version == VERSION_ZSTD {
        use std::io::Read;
        let corrupt = |_| invalid("corrupt zstd WAL record payload");
        let mut decoder = zstd::stream::read::Decoder::with_buffer(payload).map_err(corrupt)?;
        let mut len = [0u8; 4];
        decoder.read_exact(&mut len).map_err(corrupt)?;
        let len = u64::from(u32::from_le_bytes(len));
        let mut name = Vec::new();
        decoder.take(len).read_to_end(&mut name).map_err(corrupt)?;
        if name.len() as u64 != len {
            return Err(invalid("truncated WAL record payload"));
        }
        return Ok(Cow::Owned(name));
    }
    let mut input = payload;
    let truncated = |_| invalid("truncated WAL record payload");
    let len = u32_value(&mut input).map_err(truncated)? as usize;
    Ok(Cow::Borrowed(take(&mut input, len).map_err(truncated)?))
}

/// The records of `namespace` with `after < lsn <= through` in one WAL
/// object, and the object's last LSN. Other records are skipped after
/// their frame is verified, without being decoded. A torn object fails
/// (a reader never reads past one).
fn namespace_records(
    data: &[u8],
    file_lsn: u64,
    namespace: &NamespaceId,
    after: u64,
    through: u64,
) -> Result<(Option<u64>, RecoveredRecords), KoshaError> {
    let wanted = |lsn: u64| lsn > after && lsn <= through;
    let mut last = None;
    let mut records = Vec::new();
    let scanned = scan_frames(data, file_lsn, |lsn, version, payload| {
        last = Some(lsn);
        if wanted(lsn) && *frame_namespace(version, payload)? == *namespace.0.as_bytes() {
            records.push((lsn, frame_record(version, payload)?));
        }
        Ok(())
    })?;
    match scanned {
        Scanned::Framed { torn: true, .. } => Err(torn()),
        Scanned::Framed { .. } => Ok((last, records)),
        Scanned::Legacy => {
            let file = decode_frames(data, file_lsn)?;
            if file.torn {
                return Err(torn());
            }
            let last = file.records.last().map(|(lsn, _)| *lsn);
            let records = file
                .records
                .into_iter()
                .filter(|(lsn, record)| wanted(*lsn) && &record.namespace == namespace)
                .collect();
            Ok((last, records))
        }
    }
}

/// Discovery's view of one WAL object: its last LSN and the highest LSN
/// below `frontier` of each namespace in it, read from frame headers and
/// record namespaces only. A torn object fails.
fn object_summary(
    data: &[u8],
    file_lsn: u64,
    frontier: Option<u64>,
) -> Result<ObjectSummary, KoshaError> {
    let mut last = None;
    let mut highest: BTreeMap<String, u64> = BTreeMap::new();
    let mut note = |name: String, lsn: u64| {
        if frontier.is_none_or(|f| lsn < f) {
            let entry = highest.entry(name).or_insert(0);
            *entry = (*entry).max(lsn);
        }
    };
    let scanned = scan_frames(data, file_lsn, |lsn, version, payload| {
        last = Some(lsn);
        if frontier.is_none_or(|f| lsn < f) {
            let name = frame_namespace(version, payload)?.into_owned();
            note(
                String::from_utf8(name).map_err(|_| invalid("invalid UTF-8 in WAL"))?,
                lsn,
            );
        }
        Ok(())
    })?;
    match scanned {
        Scanned::Framed { torn: true, .. } => return Err(torn()),
        Scanned::Framed { .. } => {}
        Scanned::Legacy => {
            let file = decode_frames(data, file_lsn)?;
            if file.torn {
                return Err(torn());
            }
            for (lsn, record) in file.records {
                last = Some(lsn);
                note(record.namespace.0, lsn);
            }
        }
    }
    Ok(ObjectSummary {
        last,
        namespaces: highest.into_iter().collect(),
    })
}

/// Encode `records` as one v3 WAL file, exactly as a group commit writes
/// them. For property tests and fuzzing (#257).
#[doc(hidden)]
pub fn encode_wal_file(records: &[(u64, WalRecord)]) -> Vec<u8> {
    let mut out = Vec::new();
    for (lsn, record) in records {
        encode_frame(&mut out, *lsn, &encode_record(record));
    }
    out
}

/// Decode one WAL file (any format version) exactly as recovery does:
/// the complete records and whether the file ends in a torn frame. For
/// property tests and fuzzing (#257); never panics, whatever the bytes.
#[doc(hidden)]
pub fn decode_wal_file(
    data: &[u8],
    file_lsn: u64,
) -> Result<(Vec<(u64, WalRecord)>, bool), KoshaError> {
    let decoded = decode_frames(data, file_lsn)?;
    Ok((decoded.records, decoded.torn))
}

fn invalid(message: &str) -> KoshaError {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message).into()
}
fn torn() -> KoshaError {
    std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "torn WAL tail").into()
}
fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8], KoshaError> {
    if input.len() < n {
        return Err(torn());
    }
    let (value, rest) = input.split_at(n);
    *input = rest;
    Ok(value)
}
fn u32_value(input: &mut &[u8]) -> Result<u32, KoshaError> {
    Ok(u32::from_le_bytes(take(input, 4)?.try_into().unwrap()))
}
fn u64_value(input: &mut &[u8]) -> Result<u64, KoshaError> {
    Ok(u64::from_le_bytes(take(input, 8)?.try_into().unwrap()))
}
fn string(input: &mut &[u8], n: usize) -> Result<String, KoshaError> {
    String::from_utf8(take(input, n)?.to_vec()).map_err(|_| invalid("invalid UTF-8 in WAL"))
}

/// Decode a legacy (v1 or v2) WAL file.
fn decode_file(data: &[u8]) -> Result<Vec<WalRecord>, KoshaError> {
    let mut input = data;
    if u32_value(&mut input)? != MAGIC {
        return Err(invalid("invalid WAL magic"));
    }
    match u32_value(&mut input)? {
        2 => {
            let len = usize::try_from(u64_value(&mut input)?)
                .map_err(|_| invalid("WAL record too large"))?;
            let crc = u32_value(&mut input)?;
            let payload = take(&mut input, len)?;
            if !input.is_empty() {
                return Err(invalid("trailing WAL bytes"));
            }
            if crc32c::crc32c(payload) != crc {
                return Err(invalid("WAL checksum mismatch"));
            }
            Ok(vec![serde_json::from_slice(payload)?])
        }
        1 => {
            // Legacy files remain readable, but incomplete records are never
            // partially replayed and unknown field types fail closed.
            let count = u32_value(&mut input)?;
            let mut records = Vec::new();
            for _ in 0..count {
                let len = u32_value(&mut input)? as usize;
                let namespace = NamespaceId(string(&mut input, len)?);
                let timestamp = u64_value(&mut input)?;
                let docs = u32_value(&mut input)?;
                let mut documents = Vec::new();
                for _ in 0..docs {
                    let len = u32_value(&mut input)? as usize;
                    let id = DocumentId(string(&mut input, len)?);
                    let count = u32_value(&mut input)?;
                    let mut fields = Vec::new();
                    for _ in 0..count {
                        let len = u32_value(&mut input)? as usize;
                        let name = string(&mut input, len)?;
                        let field_type = field_type_from_code(take(&mut input, 1)?[0])?;
                        let len = usize::try_from(u64_value(&mut input)?)
                            .map_err(|_| invalid("WAL field too large"))?;
                        let value = string(&mut input, len)?;
                        fields.push(Field {
                            name,
                            field_type,
                            value,
                        });
                    }
                    documents.push(Document { id, fields });
                }
                records.push(WalRecord {
                    namespace,
                    timestamp,
                    documents,
                    deleted_ids: Vec::new(),
                    versioned_deletes: Vec::new(),
                });
            }
            if !input.is_empty() {
                return Err(invalid("trailing legacy WAL bytes"));
            }
            Ok(records)
        }
        _ => Err(invalid("unsupported WAL version")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    fn temp_dir(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("kosha-wal-{name}-{}", uuid::Uuid::new_v4()))
    }

    fn doc(id: &str) -> Document {
        Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("body", id)],
        }
    }

    fn record(ns: &str, id: &str) -> WalRecord {
        WalRecord::new(NamespaceId(ns.into()), vec![doc(id)])
    }

    fn wal_files(dir: &Path) -> Vec<u64> {
        LocalWalStore::new(dir.to_path_buf()).list().unwrap()
    }

    fn file_path(dir: &Path, first_lsn: u64) -> PathBuf {
        dir.join(format!("wal-{first_lsn:020x}.wal"))
    }

    fn ids(records: &[WalRecord]) -> Vec<String> {
        records
            .iter()
            .flat_map(|r| r.documents.iter().map(|d| d.id.0.clone()))
            .collect()
    }

    /// The v2 encoding written by releases before group commit.
    fn v2_file(record: &WalRecord) -> Vec<u8> {
        let payload = serde_json::to_vec(record).unwrap();
        let mut out = Vec::new();
        out.extend_from_slice(&MAGIC.to_le_bytes());
        out.extend_from_slice(&2u32.to_le_bytes());
        out.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        out.extend_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
        out.extend_from_slice(&payload);
        out
    }

    #[test]
    fn framed_wal_torn_tail_never_replays_partial_documents_or_deletes() {
        let dir = temp_dir("tail");
        let wal = WalWriter::new(dir.clone());
        let ns = NamespaceId("ns".into());
        wal.append(&ns, &[doc("a")]).unwrap();
        let delete_lsn = wal
            .append_delete(&ns, vec![DocumentId("a".into())])
            .unwrap();
        let tail = file_path(&dir, delete_lsn);
        let bytes = std::fs::read(&tail).unwrap();
        assert_eq!(
            WalWriter::recover(&dir).unwrap()[1].deleted_ids,
            vec![DocumentId("a".into())]
        );
        for end in 0..bytes.len() {
            std::fs::write(&tail, &bytes[..end]).unwrap();
            let recovered = WalWriter::recover(&dir).unwrap();
            assert_eq!(recovered.len(), 1, "tail length {end}");
            assert_eq!(recovered[0].documents[0].id.0, "a");
        }
        let mut corrupt = bytes;
        *corrupt.last_mut().unwrap() ^= 1;
        std::fs::write(&tail, corrupt).unwrap();
        assert!(WalWriter::recover(&dir).is_err());
        std::fs::write(&tail, [0u8; 3]).unwrap();
        drop(wal);
        let restarted = WalWriter::new(dir.clone());
        restarted.append(&ns, &[doc("b")]).unwrap();
        drop(restarted);
        let _second_restart = WalWriter::new(dir.clone());
        assert_eq!(
            WalWriter::recover(&dir).unwrap().len(),
            2,
            "discarded tail must not block a later restart"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn legacy_wal_rejects_unknown_field_types_and_partial_records() {
        let mut data = Vec::new();
        for n in [MAGIC, 1, 1, 2] {
            data.extend_from_slice(&n.to_le_bytes());
        }
        data.extend_from_slice(b"ns");
        data.extend_from_slice(&1u64.to_le_bytes());
        for n in [1u32, 1] {
            data.extend_from_slice(&n.to_le_bytes());
        }
        data.push(b'a');
        for n in [1u32, 1] {
            data.extend_from_slice(&n.to_le_bytes());
        }
        data.push(b'f');
        let type_offset = data.len();
        data.push(0);
        data.extend_from_slice(&1u64.to_le_bytes());
        data.push(b'v');
        assert_eq!(decode_file(&data).unwrap()[0].documents[0].id.0, "a");
        for end in 0..data.len() {
            assert!(decode_file(&data[..end]).is_err());
        }
        data[type_offset] = 255;
        assert!(decode_file(&data).is_err());
    }

    #[test]
    fn v3_record_rejects_unknown_field_types_and_value_encodings() {
        let mut record = record("ns", "a");
        record.documents[0].fields = vec![Field::keyword("k", "v")];
        let payload = encode_record(&record);
        // namespace (4 + 2), timestamp, doc count, id (4 + 1), field count,
        // field name (4 + 1), then the type code and value encoding.
        let type_offset = 6 + 8 + 4 + 5 + 4 + 5;
        assert_eq!(payload[type_offset], 1);
        let mut bad_type = payload.clone();
        bad_type[type_offset] = 255;
        assert!(decode_record(&bad_type).is_err());
        let mut bad_encoding = payload.clone();
        bad_encoding[type_offset + 1] = 9;
        assert!(decode_record(&bad_encoding).is_err());
        // f32 encoding is only valid for vector fields.
        let mut f32_keyword = payload;
        f32_keyword[type_offset + 1] = VALUE_F32;
        assert!(decode_record(&f32_keyword).is_err());
    }

    #[test]
    fn wal_write_and_recover() {
        let dir = temp_dir("recover");
        let wal = WalWriter::new(dir.clone());
        let ns = NamespaceId("test-ns".into());
        let docs = vec![
            Document {
                id: DocumentId("d1".into()),
                fields: vec![Field::text("title", "hello world")],
            },
            Document {
                id: DocumentId("d2".into()),
                fields: vec![Field::keyword("status", "active")],
            },
        ];
        wal.append(&ns, &docs).unwrap();

        let recovered = WalWriter::recover(&dir).unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].namespace.0, "test-ns");
        assert_eq!(recovered[0].documents.len(), 2);
        assert_eq!(recovered[0].documents[0].id.0, "d1");

        wal.clear().unwrap();
        assert!(WalWriter::recover(&dir).unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wal_multiple_batches() {
        let dir = temp_dir("multi");
        let wal = WalWriter::new(dir.clone());
        let ns = NamespaceId("ns".into());
        let first = wal.append(&ns, &[doc("d1")]).unwrap();
        let second = wal.append(&ns, &[doc("d2")]).unwrap();
        assert!(second > first);
        let recovered = WalWriter::recover_sequenced(&dir).unwrap();
        assert_eq!(
            recovered.iter().map(|(lsn, _)| *lsn).collect::<Vec<_>>(),
            vec![first, second]
        );
        assert_eq!(recovered[0].1.documents[0].id.0, "d1");
        assert_eq!(recovered[1].1.documents[0].id.0, "d2");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn vectors_are_binary_f32_and_replay_to_the_same_value() {
        let mut record = record("ns", "v");
        let values: Vec<f32> = (0..256).map(|n| n as f32 * 0.123_456_7).collect();
        record.documents[0].fields = vec![
            Field::vector("embedding", values.clone()),
            // Not serde_json's canonical text: kept verbatim.
            Field {
                name: "raw".into(),
                field_type: FieldType::Vector,
                value: "[1, 2.50]".into(),
            },
        ];
        let payload = encode_record(&record);
        let json = serde_json::to_vec(&record).unwrap();
        assert!(
            payload.len() < json.len() / 2,
            "binary {} vs json {}",
            payload.len(),
            json.len()
        );
        let raw: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        assert!(payload.windows(raw.len()).any(|w| w == raw.as_slice()));
        let decoded = decode_record(&payload).unwrap();
        assert_eq!(
            decoded.documents[0].fields[0].value,
            record.documents[0].fields[0].value
        );
        assert_eq!(decoded.documents[0].fields[1].value, "[1, 2.50]");
        assert_eq!(decoded.timestamp, record.timestamp);
    }

    #[test]
    fn sparse_vectors_replay_with_their_type() {
        let mut record = record("ns", "s");
        let value = r#"{"indices":[3,7],"values":[1.0,2.0]}"#;
        record.documents[0].fields = vec![Field {
            name: "sv".into(),
            field_type: FieldType::SparseVector,
            value: value.into(),
        }];
        let decoded = decode_record(&encode_record(&record)).unwrap();
        let field = &decoded.documents[0].fields[0];
        assert_eq!(field.field_type, FieldType::SparseVector);
        assert_eq!(field.value, value);
    }

    #[test]
    fn geo_points_replay_with_their_type() {
        // #212 GeoPoint fields go through the v3 binary record as strings.
        let mut record = record("ns", "g");
        record.documents[0].fields = vec![Field {
            name: "loc".into(),
            field_type: FieldType::GeoPoint,
            value: "52.52,13.405".into(),
        }];
        let decoded = decode_record(&encode_record(&record)).unwrap();
        let field = &decoded.documents[0].fields[0];
        assert_eq!(field.field_type, FieldType::GeoPoint);
        assert_eq!(field.value, "52.52,13.405");
    }

    #[test]
    fn bytes_replay_with_their_type() {
        // #825: a stored-only `Bytes` field keeps its type through the WAL,
        // so a replayed document is still not indexed.
        let mut record = record("ns", "b");
        record.documents[0].fields = vec![Field {
            name: "blob".into(),
            field_type: FieldType::Bytes,
            value: "AAEC/w==".into(),
        }];
        let decoded = decode_record(&encode_record(&record)).unwrap();
        let field = &decoded.documents[0].fields[0];
        assert_eq!(field.field_type, FieldType::Bytes);
        assert_eq!(field.value, "AAEC/w==");
    }

    #[test]
    fn concurrent_appends_share_files_and_recover_in_order() {
        const THREADS: usize = 16;
        const PER_THREAD: usize = 25;
        let dir = temp_dir("group");
        let wal = Arc::new(WalWriter::with_config(
            dir.clone(),
            GroupCommitConfig {
                max_delay: Duration::from_millis(5),
                max_bytes: 4 * 1024 * 1024,
                ..GroupCommitConfig::default()
            },
        ));
        let barrier = Arc::new(Barrier::new(THREADS));
        let handles: Vec<_> = (0..THREADS)
            .map(|t| {
                let wal = wal.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    let ns = NamespaceId(if t % 2 == 0 { "a" } else { "b" }.into());
                    (0..PER_THREAD)
                        .map(|i| {
                            let id = format!("t{t}-{i}");
                            (wal.append(&ns, &[doc(&id)]).unwrap(), id)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut acked: HashMap<String, u64> = HashMap::new();
        for handle in handles {
            let lsns = handle.join().unwrap();
            assert!(lsns.windows(2).all(|w| w[0].0 < w[1].0));
            acked.extend(lsns.into_iter().map(|(lsn, id)| (id, lsn)));
        }
        let appends = (THREADS * PER_THREAD) as u64;
        let files = wal.files_written();
        assert!(files < appends, "{files} files for {appends} appends");
        assert_eq!(wal_files(&dir).len() as u64, files);
        let recovered = WalWriter::recover_sequenced(&dir).unwrap();
        assert_eq!(recovered.len() as u64, appends);
        assert!(recovered.windows(2).all(|w| w[0].0 < w[1].0));
        for (lsn, record) in &recovered {
            let id = &record.documents[0].id.0;
            assert_eq!(acked[id], *lsn, "{id} recovered under its own LSN");
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Blocks the first `append_batch` until released, so the next group
    /// deterministically collects the records queued meanwhile.
    #[derive(Debug)]
    struct GateStore {
        inner: LocalWalStore,
        /// (entered, released)
        gate: Mutex<(bool, bool)>,
        signal: Condvar,
    }

    impl GateStore {
        fn wait_entered(&self) {
            let mut gate = self.gate.lock().unwrap();
            while !gate.0 {
                gate = self.signal.wait(gate).unwrap();
            }
        }
        fn release(&self) {
            self.gate.lock().unwrap().1 = true;
            self.signal.notify_all();
        }
    }

    impl WalStore for GateStore {
        fn append_batch(&self, first_lsn: u64, bytes: &[u8]) -> Result<(), KoshaError> {
            let mut gate = self.gate.lock().unwrap();
            gate.0 = true;
            self.signal.notify_all();
            while !gate.1 {
                gate = self.signal.wait(gate).unwrap();
            }
            drop(gate);
            self.inner.append_batch(first_lsn, bytes)
        }
        fn list(&self) -> Result<Vec<u64>, KoshaError> {
            self.inner.list()
        }
        fn read(&self, first_lsn: u64) -> Result<Vec<u8>, KoshaError> {
            self.inner.read(first_lsn)
        }
        fn delete(&self, first_lsns: &[u64]) -> Result<(), KoshaError> {
            self.inner.delete(first_lsns)
        }
        fn truncate_torn_tail(&self, first_lsn: u64, len: usize) -> Result<(), KoshaError> {
            self.inner.truncate_torn_tail(first_lsn, len)
        }
        fn read_meta(&self, name: &str) -> Result<Option<Vec<u8>>, KoshaError> {
            self.inner.read_meta(name)
        }
        fn write_meta(&self, name: &str, bytes: &[u8]) -> Result<(), KoshaError> {
            self.inner.write_meta(name, bytes)
        }
    }

    /// A WAL dir that cannot be created fails the append with the dir's
    /// path, not with NotFound on a temp file inside it.
    #[test]
    fn append_names_a_wal_dir_it_cannot_create() {
        let dir = temp_dir("not-a-dir");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("file");
        std::fs::write(&file, b"").unwrap();
        let wal_dir = file.join("_wal");
        let err = LocalWalStore::new(wal_dir.clone())
            .append_batch(1, b"x")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(&format!("cannot create {}", wal_dir.display())),
            "{err}"
        );
    }

    #[test]
    fn shared_group_file_reclaimed_only_after_every_namespace_checkpoints() {
        let dir = temp_dir("shared");
        std::fs::create_dir_all(&dir).unwrap();
        let store = Arc::new(GateStore {
            inner: LocalWalStore::new(dir.clone()),
            gate: Mutex::new((false, false)),
            signal: Condvar::new(),
        });
        let wal = Arc::new(WalWriter::with_store(
            store.clone(),
            GroupCommitConfig::default(),
        ));
        let (a, b) = (NamespaceId("a".into()), NamespaceId("b".into()));
        let append = |ns: &NamespaceId, id: &'static str| {
            let wal = wal.clone();
            let ns = ns.clone();
            std::thread::spawn(move || wal.append(&ns, &[doc(id)]).unwrap())
        };
        let a1 = append(&a, "a1");
        store.wait_entered();
        let b1 = append(&b, "b1");
        let a2 = append(&a, "a2");
        while wal.pending_len() < 2 {
            std::thread::yield_now();
        }
        store.release();
        let (a1, b1, a2) = (a1.join().unwrap(), b1.join().unwrap(), a2.join().unwrap());
        assert_eq!(wal.files_written(), 2);
        let files = wal_files(&dir);
        assert_eq!(files, vec![a1, b1.min(a2)], "b1 and a2 share one file");

        // Flush A: its own file goes, the shared one keeps B's record.
        wal.clear_through(&a, a1.max(a2)).unwrap();
        assert_eq!(wal_files(&dir), vec![b1.min(a2)]);
        drop(wal);
        let restarted = WalWriter::new(dir.clone());
        let recovered = WalWriter::recover(&dir).unwrap();
        assert!(ids(&recovered).contains(&"b1".to_string()));
        // After a restart the checkpoint of A comes from its manifest.
        restarted.note_checkpoint(&a, a1.max(a2));
        restarted.clear_through(&b, b1).unwrap();
        assert!(wal_files(&dir).is_empty());
        // Reclaimed LSNs are never reused.
        drop(restarted);
        let reopened = WalWriter::new(dir.clone());
        assert!(reopened.append(&a, &[doc("a3")]).unwrap() > a1.max(a2).max(b1));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn discarded_namespace_in_a_shared_file_is_not_replayed_after_restart() {
        let dir = temp_dir("discard-shared");
        let wal = WalWriter::new(dir.clone());
        let (a, b) = (NamespaceId("a".into()), NamespaceId("b".into()));
        let lsns = wal
            .append_records(&[record("a", "a1"), record("b", "b1"), record("a", "a2")])
            .unwrap();
        assert_eq!(wal_files(&dir).len(), 1, "one shared group file");
        assert_eq!(wal.discard_namespace(&a).unwrap(), 1);
        assert_eq!(wal_files(&dir).len(), 1, "B still needs the file");
        drop(wal);

        // Restart before B flushes: only B's record comes back.
        let (reopened, recovered) = WalWriter::open(
            Arc::new(LocalWalStore::new(dir.clone())),
            GroupCommitConfig::default(),
        )
        .unwrap();
        let recovered: Vec<WalRecord> = recovered.into_iter().map(|(_, r)| r).collect();
        assert_eq!(ids(&recovered), vec!["b1"]);
        assert_eq!(ids(&WalWriter::recover(&dir).unwrap()), vec!["b1"]);
        // A re-created A is replayed: its new records are above the floor.
        let a3 = reopened.append(&a, &[doc("a3")]).unwrap();
        assert!(a3 > lsns[2]);
        assert_eq!(ids(&WalWriter::recover(&dir).unwrap()), vec!["b1", "a3"]);
        // B's flush reclaims the shared file and retires the discard.
        reopened.clear_through(&b, lsns[1]).unwrap();
        reopened.clear_through(&a, a3).unwrap();
        assert!(wal_files(&dir).is_empty());
        assert!(reopened.discarded_namespaces().is_empty());
        drop(reopened);
        assert!(WalWriter::new(dir.clone())
            .discarded_namespaces()
            .is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rediscarded_namespace_in_a_shared_append_file_is_not_replayed() {
        let dir = temp_dir("discard-append-shared");
        let store = Arc::new(LocalWalStore::append_only(dir.clone(), 1 << 20));
        let (wal, _) = WalWriter::open(store, GroupCommitConfig::default()).unwrap();
        let (a, b) = (NamespaceId("a".into()), NamespaceId("b".into()));
        wal.append(&a, &[doc("a1")]).unwrap();
        wal.append(&b, &[doc("b1")]).unwrap();
        assert_eq!(wal_files(&dir).len(), 1, "one shared append file");
        wal.discard_namespace(&a).unwrap();
        // A re-created A flushes: its keys are reclaimed, but B still pins
        // the file holding a1.
        let a2 = wal.append(&a, &[doc("a2")]).unwrap();
        wal.clear_through(&a, a2).unwrap();
        assert_eq!(wal_files(&dir).len(), 1, "B still needs the file");
        wal.discard_namespace(&a).unwrap();
        drop(wal);

        let (_reopened, recovered) = WalWriter::open(
            Arc::new(LocalWalStore::append_only(dir.clone(), 1 << 20)),
            GroupCommitConfig::default(),
        )
        .unwrap();
        let recovered: Vec<WalRecord> = recovered.into_iter().map(|(_, r)| r).collect();
        assert_eq!(ids(&recovered), vec!["b1"]);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn file_left_with_only_discarded_records_is_reclaimed_on_open() {
        let dir = temp_dir("discard-crash");
        let wal = WalWriter::new(dir.clone());
        let lsn = wal.append(&NamespaceId("a".into()), &[doc("a1")]).unwrap();
        drop(wal);
        // Crash after the discard was recorded, before the file went.
        let store = LocalWalStore::new(dir.clone());
        write_discarded(&store, &BTreeMap::from([("a".to_string(), lsn)])).unwrap();
        let reopened = WalWriter::new(dir.clone());
        assert!(wal_files(&dir).is_empty());
        assert!(reopened.discarded_namespaces().is_empty());
        assert!(
            reopened
                .append(&NamespaceId("a".into()), &[doc("x")])
                .unwrap()
                > lsn
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn torn_multi_frame_file_keeps_every_complete_frame() {
        let dir = temp_dir("torn-group");
        let wal = WalWriter::new(dir.clone());
        let lsns = wal
            .append_records(&[record("a", "x"), record("b", "y"), record("a", "z")])
            .unwrap();
        drop(wal);
        let files = wal_files(&dir);
        assert_eq!(files, vec![lsns[0]]);
        let path = file_path(&dir, lsns[0]);
        let bytes = std::fs::read(&path).unwrap();
        // Frame boundaries.
        let mut ends = Vec::new();
        let mut offset = 0;
        while offset < bytes.len() {
            let len = u64::from_le_bytes(bytes[offset + 16..offset + 24].try_into().unwrap());
            offset += FRAME_HEADER + len as usize;
            ends.push(offset);
        }
        assert_eq!(ends.len(), 3);
        let expected = ["x", "y", "z"];
        for end in 0..bytes.len() {
            std::fs::write(&path, &bytes[..end]).unwrap();
            let complete = ends.iter().filter(|e| **e <= end).count();
            let recovered = WalWriter::recover_sequenced(&dir).unwrap();
            assert_eq!(
                ids(&recovered.iter().map(|(_, r)| r.clone()).collect::<Vec<_>>()),
                expected[..complete].to_vec(),
                "tail length {end}"
            );
            assert_eq!(
                recovered.iter().map(|(lsn, _)| *lsn).collect::<Vec<_>>(),
                lsns[..complete].to_vec()
            );
        }
        // A corrupt complete frame before the tail fails closed.
        let mut corrupt = bytes.clone();
        corrupt[ends[0] + FRAME_HEADER] ^= 1;
        std::fs::write(&path, &corrupt).unwrap();
        assert!(WalWriter::recover(&dir).is_err());

        // Restart repairs the tail to its complete frames; appends after it
        // and a second restart still recover them.
        std::fs::write(&path, &bytes[..ends[1] + 5]).unwrap();
        let restarted = WalWriter::new(dir.clone());
        assert_eq!(std::fs::read(&path).unwrap(), bytes[..ends[1]].to_vec());
        assert!(path.with_extension("torn").exists());
        let next = restarted
            .append(&NamespaceId("a".into()), &[doc("w")])
            .unwrap();
        assert!(next > lsns[1]);
        drop(restarted);
        let _again = WalWriter::new(dir.clone());
        assert_eq!(ids(&WalWriter::recover(&dir).unwrap()), ["x", "y", "w"]);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn v2_files_from_older_writers_still_replay() {
        let dir = temp_dir("v2");
        std::fs::create_dir_all(&dir).unwrap();
        let origin = uuid::Uuid::new_v4().to_string();
        std::fs::write(dir.join("origin"), &origin).unwrap();
        std::fs::write(dir.join("sequence"), "8").unwrap();
        let mut deleted = record("a", "gone");
        deleted.documents.clear();
        deleted.deleted_ids = vec![DocumentId("old".into())];
        std::fs::write(file_path(&dir, 7), v2_file(&record("a", "old"))).unwrap();
        std::fs::write(file_path(&dir, 8), v2_file(&deleted)).unwrap();

        let wal = WalWriter::new(dir.clone());
        assert_eq!(wal.origin(), origin);
        let lsn = wal.append(&NamespaceId("b".into()), &[doc("new")]).unwrap();
        assert!(lsn > 8, "sequence {lsn} must not reuse a v2 sequence");
        let recovered = WalWriter::recover_sequenced(&dir).unwrap();
        assert_eq!(
            recovered.iter().map(|(lsn, _)| *lsn).collect::<Vec<_>>(),
            vec![7, 8, lsn]
        );
        assert_eq!(recovered[0].1.documents[0].id.0, "old");
        assert_eq!(recovered[1].1.deleted_ids, vec![DocumentId("old".into())]);
        assert_eq!(recovered[2].1.documents[0].id.0, "new");

        // v2 files are reclaimed by checkpoint like v3 ones.
        wal.clear_through(&NamespaceId("a".into()), 8).unwrap();
        assert_eq!(wal_files(&dir), vec![lsn]);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn failed_group_reports_error_to_every_caller() {
        let dir = temp_dir("fail");
        let wal = WalWriter::new(dir.clone());
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::write(&dir, b"blocked").unwrap();
        assert!(wal
            .append_records(&[record("a", "x"), record("b", "y")])
            .is_err());
        assert!(wal.append(&NamespaceId("a".into()), &[doc("z")]).is_err());
        std::fs::remove_file(&dir).unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        let lsn = wal.append(&NamespaceId("a".into()), &[doc("ok")]).unwrap();
        assert_eq!(
            WalWriter::recover_sequenced(&dir).unwrap()[0].0,
            lsn,
            "a later group still commits"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Fails `write_meta("sequence")` while `fail_meta` is set.
    #[derive(Debug)]
    struct MetaFailStore {
        inner: LocalWalStore,
        fail_meta: std::sync::atomic::AtomicBool,
    }

    impl WalStore for MetaFailStore {
        fn append_batch(&self, first_lsn: u64, bytes: &[u8]) -> Result<(), KoshaError> {
            self.inner.append_batch(first_lsn, bytes)
        }
        fn list(&self) -> Result<Vec<u64>, KoshaError> {
            self.inner.list()
        }
        fn read(&self, first_lsn: u64) -> Result<Vec<u8>, KoshaError> {
            self.inner.read(first_lsn)
        }
        fn delete(&self, first_lsns: &[u64]) -> Result<(), KoshaError> {
            self.inner.delete(first_lsns)
        }
        fn truncate_torn_tail(&self, first_lsn: u64, len: usize) -> Result<(), KoshaError> {
            self.inner.truncate_torn_tail(first_lsn, len)
        }
        fn read_meta(&self, name: &str) -> Result<Option<Vec<u8>>, KoshaError> {
            self.inner.read_meta(name)
        }
        fn write_meta(&self, name: &str, bytes: &[u8]) -> Result<(), KoshaError> {
            if name == "sequence" && self.fail_meta.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(std::io::Error::other("sequence write failed").into());
            }
            self.inner.write_meta(name, bytes)
        }
    }

    fn persisted_sequence(dir: &Path) -> u64 {
        std::fs::read_to_string(dir.join("sequence"))
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    }

    #[test]
    fn failed_sequence_write_keeps_files_and_a_retry_reclaims_them() {
        let dir = temp_dir("meta-fail");
        std::fs::create_dir_all(&dir).unwrap();
        let store = Arc::new(MetaFailStore {
            inner: LocalWalStore::new(dir.clone()),
            fail_meta: std::sync::atomic::AtomicBool::new(true),
        });
        let wal = WalWriter::with_store(store.clone(), GroupCommitConfig::default());
        let ns = NamespaceId("a".into());
        let lsn = wal.append(&ns, &[doc("x")]).unwrap();
        assert!(wal.clear_through(&ns, lsn).is_err());
        assert_eq!(wal_files(&dir), vec![lsn], "nothing deleted unpersisted");
        store
            .fail_meta
            .store(false, std::sync::atomic::Ordering::SeqCst);
        // No new appends: the retry must still persist the high-water mark
        // before deleting the file that witnessed it.
        wal.clear_through(&ns, lsn).unwrap();
        assert!(wal_files(&dir).is_empty());
        assert_eq!(persisted_sequence(&dir), lsn);
        drop(wal);
        assert!(
            WalWriter::new(dir.clone())
                .append(&ns, &[doc("y")])
                .unwrap()
                > lsn
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn concurrent_reclamation_never_regresses_the_sequence() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 25;
        let dir = temp_dir("reclaim-race");
        let wal = Arc::new(WalWriter::with_config(
            dir.clone(),
            GroupCommitConfig {
                max_delay: Duration::ZERO,
                ..GroupCommitConfig::default()
            },
        ));
        let handles: Vec<_> = (0..THREADS)
            .map(|t| {
                let wal = wal.clone();
                std::thread::spawn(move || {
                    let ns = NamespaceId(format!("ns{t}"));
                    for i in 0..ROUNDS {
                        let lsn = wal.append(&ns, &[doc(&format!("{t}-{i}"))]).unwrap();
                        wal.clear_through(&ns, lsn).unwrap();
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
        let high = wal.last_sequence();
        assert!(wal_files(&dir).is_empty());
        assert_eq!(persisted_sequence(&dir), high);
        drop(wal);
        let ns = NamespaceId("ns0".into());
        assert!(
            WalWriter::new(dir.clone())
                .append(&ns, &[doc("z")])
                .unwrap()
                > high
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn v4_zstd_frames_roundtrip_and_mix_with_v3_frames() {
        let dir = temp_dir("v4-zstd");
        let ns = NamespaceId("t/zstd".into());
        let big_doc = Document {
            id: DocumentId("big-1".into()),
            fields: vec![
                Field::text("body", "contract indemnity deposition ".repeat(64)),
                Field::integer("version", 7),
                Field::vector("emb", vec![0.125; 64]),
            ],
        };
        let wal_zstd = WalWriter::with_config(
            dir.clone(),
            GroupCommitConfig {
                compression: WalCompression::Zstd(1),
                ..GroupCommitConfig::default()
            },
        );
        let lsn1 = wal_zstd
            .append(&ns, std::slice::from_ref(&big_doc))
            .unwrap();
        drop(wal_zstd);

        // Reopen with compression disabled and append an uncompressed v3 frame.
        let wal_plain = WalWriter::with_config(
            dir.clone(),
            GroupCommitConfig {
                compression: WalCompression::None,
                ..GroupCommitConfig::default()
            },
        );
        let lsn2 = wal_plain.append(&ns, &[doc("plain-2")]).unwrap();
        assert!(lsn2 > lsn1);
        drop(wal_plain);

        // Recovery must decode both v4 (zstd) and v3 (plain) files seamlessly.
        let recovered = WalWriter::recover_sequenced(&dir).unwrap();
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].0, lsn1);
        assert_eq!(recovered[0].1.documents[0].id.0, "big-1");
        assert_eq!(recovered[1].0, lsn2);
        assert_eq!(recovered[1].1.documents[0].id.0, "plain-2");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn striped_wal_writer_and_reader_discover_and_recover_across_stripes() {
        use crate::object_wal::{MemoryObjectBackend, ObjectWalStore, WalObjectBackend};

        let backend: Arc<dyn WalObjectBackend> = Arc::new(MemoryObjectBackend::new());
        let stores: Vec<Arc<dyn WalStore>> = (0..4)
            .map(|i| {
                Arc::new(ObjectWalStore::new(Arc::clone(&backend), &format!("w-s{i}")).unwrap())
                    as Arc<dyn WalStore>
            })
            .collect();
        let (writer, initial) =
            StripedWalWriter::open(stores.clone(), GroupCommitConfig::default()).unwrap();
        assert!(initial.is_empty());

        let namespaces: Vec<NamespaceId> = (0..8)
            .map(|i| NamespaceId(format!("tenant/ns-{i}")))
            .collect();
        for (i, ns) in namespaces.iter().enumerate() {
            let lsn = writer.append(ns, &[doc(&format!("d-{i}"))]).unwrap();
            assert_eq!(
                lsn,
                writer.append(ns, &[doc(&format!("d-{i}-b"))]).unwrap() - 1
            );
        }

        writer.sync_frontier().unwrap();
        let reader = StripedWalReader::open(&stores).unwrap();
        let pending = reader.discover_pending(&HashMap::new()).unwrap();
        assert_eq!(pending.len(), namespaces.len());
        for (i, ns) in namespaces.iter().enumerate() {
            let (_, records) = reader.read_namespace_tail(ns, 0).unwrap();
            assert_eq!(records.len(), 2);
            assert_eq!(records[0].1.documents[0].id.0, format!("d-{i}"));
            assert_eq!(records[1].1.documents[0].id.0, format!("d-{i}-b"));
        }

        // Reopen recovers all records across all 4 stripes.
        let (_reopened, recovered) =
            StripedWalWriter::open(stores, GroupCommitConfig::default()).unwrap();
        assert_eq!(recovered.len(), namespaces.len() * 2);
    }

    // ── Windowed, namespace-filtered reads and cached discovery (P5 A+B) ──

    use crate::object_wal::{MemoryObjectBackend, ObjectWalStore, WalObjectBackend};
    use std::sync::atomic::AtomicUsize;

    /// Counts group-object and `sequence` GETs; a group GET of an earlier
    /// key sleeps longer, so a windowed read sees later objects complete
    /// first; `vanish` keys answer "not found" while LIST still has them
    /// (deleted between a reader's LIST and its GET).
    #[derive(Debug, Default)]
    struct Probe {
        inner: MemoryObjectBackend,
        group_gets: AtomicUsize,
        sequence_gets: AtomicUsize,
        reverse_delay: bool,
        vanish: Mutex<Vec<String>>,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
    }

    impl WalObjectBackend for Probe {
        fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
            self.inner.put_if_absent(key, bytes)
        }
        fn put(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
            self.inner.put(key, bytes)
        }
        fn get(&self, key: &str) -> Result<Option<Vec<u8>>, KoshaError> {
            if key.ends_with("/meta/sequence") {
                self.sequence_gets.fetch_add(1, Ordering::SeqCst);
            }
            if key.ends_with(".bin") {
                self.group_gets.fetch_add(1, Ordering::SeqCst);
                if self.vanish.lock().unwrap().iter().any(|v| v == key) {
                    return Ok(None);
                }
                let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                self.max_in_flight.fetch_max(now, Ordering::SeqCst);
                if self.reverse_delay {
                    let lsn: u64 = key.rsplit('/').next().unwrap()[..20].parse().unwrap();
                    std::thread::sleep(Duration::from_micros(8_000u64.saturating_sub(lsn * 100)));
                }
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
            }
            self.inner.get(key)
        }
        fn list(&self, prefix: &str) -> Result<Vec<String>, KoshaError> {
            self.inner.list(prefix)
        }
        fn delete(&self, keys: &[String]) -> Result<(), KoshaError> {
            self.inner.delete(keys)
        }
    }

    fn vector_doc(id: &str, seed: f32) -> Document {
        Document {
            id: DocumentId(id.into()),
            fields: vec![
                Field::text("body", id),
                Field::vector("v", (0..8).map(|i| seed + i as f32 / 7.0).collect()),
            ],
        }
    }

    /// A stream with no writer: a v2 object, then objects of one to four
    /// frames over three namespaces (upserts with vectors and deletes),
    /// alternating plain v3 and zstd v4 frames. Returns every namespace.
    fn mixed_stream(store: &dyn WalStore) -> Vec<NamespaceId> {
        let names = ["t/a", "t/b", "t/ü-c"].map(|n| NamespaceId(n.into()));
        store
            .write_meta("origin", uuid::Uuid::new_v4().to_string().as_bytes())
            .unwrap();
        let legacy = WalRecord::new(names[1].clone(), vec![vector_doc("legacy", 0.5)]);
        store.append_batch(1, &v2_file(&legacy)).unwrap();
        let mut lsn = 2u64;
        for object in 0..24u64 {
            let key = lsn;
            let mut bytes = Vec::new();
            for frame in 0..=(object % 4) {
                let ns = &names[((object + frame) % 3) as usize];
                let mut record =
                    WalRecord::new(ns.clone(), vec![vector_doc(&format!("d{lsn}"), lsn as f32)]);
                if lsn.is_multiple_of(5) {
                    record.deleted_ids = vec![DocumentId(format!("d{}", lsn - 3))];
                }
                let raw = encode_record(&record);
                if frame % 2 == 1 {
                    let compressed = zstd::bulk::compress(&raw, 1).unwrap();
                    encode_frame_version(&mut bytes, lsn, &compressed, VERSION_ZSTD);
                } else {
                    encode_frame(&mut bytes, lsn, &raw);
                }
                lsn += 1;
            }
            store.append_batch(key, &bytes).unwrap();
            // Gaps between groups, as LSNs a failed group skipped.
            lsn += object % 2;
        }
        names.to_vec()
    }

    /// `read_namespace_tail` as it was before windowed reads: every object
    /// fetched in turn and decoded whole, then filtered.
    fn sequential_tail(
        store: &dyn WalStore,
        namespace: &NamespaceId,
        after: u64,
    ) -> (u64, RecoveredRecords) {
        let (files, frontier) = list_for_read(store).unwrap();
        let discarded = read_discarded(store).unwrap();
        let after = after.max(discarded.get(&namespace.0).copied().unwrap_or(0));
        let start = files.partition_point(|k| *k <= after).saturating_sub(1);
        let (mut max_lsn, mut records) = (after, Vec::new());
        for &key in &files[start..] {
            if frontier.is_some_and(|f| key >= f) {
                break;
            }
            let Some(bytes) = read_listed(store, key).unwrap() else {
                continue;
            };
            for (lsn, record) in decode_frames(&bytes, key).unwrap().records {
                if frontier.is_some_and(|f| lsn >= f) {
                    break;
                }
                if lsn > after && &record.namespace == namespace {
                    max_lsn = max_lsn.max(lsn);
                    records.push((lsn, record));
                }
            }
        }
        (max_lsn, records)
    }

    fn json(records: &RecoveredRecords) -> Vec<u8> {
        serde_json::to_vec(records).unwrap()
    }

    fn reader_with(store: Arc<dyn WalStore>, groups: usize) -> WalReader {
        let origin = read_origin(store.as_ref()).unwrap().unwrap();
        WalReader {
            store,
            origin,
            window: ReadWindow { groups },
        }
    }

    #[test]
    fn windowed_namespace_reads_return_exactly_what_sequential_reads_did() {
        let probe = Arc::new(Probe {
            reverse_delay: true,
            ..Probe::default()
        });
        let store: Arc<dyn WalStore> = Arc::new(ObjectWalStore::new(probe.clone(), "w").unwrap());
        let names = mixed_stream(store.as_ref());
        // The same objects without the delays, for the reference reads.
        let plain = ObjectWalStore::new(Arc::new(probe.inner.clone()), "w").unwrap();
        let high = store.list().unwrap().into_iter().max().unwrap() + 4;
        for groups in [1, 4, 64] {
            let reader = reader_with(Arc::clone(&store), groups);
            probe.max_in_flight.store(0, Ordering::SeqCst);
            for ns in &names {
                for after in [0, 1, 7, 20, 33, high] {
                    let (max_lsn, records) = reader.read_namespace_tail(ns, after).unwrap();
                    let (want_max, want) = sequential_tail(&plain, ns, after);
                    assert_eq!(max_lsn, want_max, "{} after {after} groups {groups}", ns.0);
                    assert_eq!(json(&records), json(&want), "{} after {after}", ns.0);
                    let lsns: Vec<u64> = records.iter().map(|(l, _)| *l).collect();
                    assert!(lsns.windows(2).all(|w| w[0] < w[1]), "LSN order {lsns:?}");
                    for through in [after + 9, high] {
                        let ranged = reader.read_namespace(ns, after, through).unwrap();
                        let want: RecoveredRecords = want_records(&want, through);
                        assert_eq!(json(&ranged), json(&want), "{} ({after}, {through}]", ns.0);
                    }
                }
            }
            // The window is used, and bounds the GETs in flight.
            let peak = probe.max_in_flight.load(Ordering::SeqCst);
            assert!(peak <= groups, "{peak} GETs in flight, window {groups}");
            assert!(
                groups == 1 || peak > 1,
                "window {groups} never overlapped GETs"
            );
        }
        // Every namespace's records together are the whole stream, once.
        let every: usize = names
            .iter()
            .map(|ns| sequential_tail(&plain, ns, 0).1.len())
            .sum();
        let mut frames = 0;
        for key in store.list().unwrap() {
            frames += decode_frames(&store.read(key).unwrap(), key)
                .unwrap()
                .records
                .len();
        }
        assert_eq!(every, frames);
    }

    fn want_records(records: &RecoveredRecords, through: u64) -> RecoveredRecords {
        records
            .iter()
            .filter(|(l, _)| *l <= through)
            .cloned()
            .collect()
    }

    /// A tail read in rounds hands over exactly the records of the whole
    /// read, in order, cut at record boundaries: every round but the last
    /// reaches the bound and would not without its last record. An error
    /// from a round stops the read.
    #[test]
    fn tail_rounds_partition_the_tail_at_record_boundaries_within_the_bound() {
        let store: Arc<dyn WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(MemoryObjectBackend::new()), "w").unwrap());
        let names = mixed_stream(store.as_ref());
        let lsns = |records: &RecoveredRecords| -> Vec<(u64, String)> {
            records
                .iter()
                .map(|(lsn, r)| (*lsn, r.documents[0].id.0.clone()))
                .collect()
        };
        let bytes = |records: &[(u64, WalRecord)]| -> u64 {
            records.iter().map(|(_, r)| wal_record_bytes(r)).sum()
        };
        let mut multi_round = 0;
        for groups in [1, 4] {
            let reader = reader_with(Arc::clone(&store), groups);
            for ns in &names {
                for after in [0, 7, 20] {
                    let (_, whole) = reader.read_namespace_tail(ns, after).unwrap();
                    let one = whole.first().map_or(1, |(_, r)| wal_record_bytes(r));
                    for bound in [Some(1), Some(one * 5 / 2), Some(u64::MAX), None] {
                        let mut rounds: Vec<RecoveredRecords> = Vec::new();
                        reader
                            .read_namespace_tail_rounds(ns, after, bound, |round| {
                                rounds.push(round);
                                Ok(())
                            })
                            .unwrap();
                        let joined: RecoveredRecords = rounds.iter().flatten().cloned().collect();
                        assert_eq!(
                            lsns(&joined),
                            lsns(&whole),
                            "{ns:?} after {after} {bound:?}"
                        );
                        let limit = bound.unwrap_or(u64::MAX);
                        for (i, round) in rounds.iter().enumerate() {
                            assert!(!round.is_empty());
                            if i + 1 < rounds.len() {
                                assert!(bytes(round) >= limit, "round {i} under the bound");
                                assert!(bytes(&round[..round.len() - 1]) < limit, "round {i} over");
                            }
                        }
                        if rounds.len() > 2 {
                            multi_round += 1;
                        }
                    }
                }
            }
        }
        assert!(multi_round > 0, "some reads took several rounds");

        let reader = reader_with(Arc::clone(&store), 4);
        let mut calls = 0;
        let error = reader
            .read_namespace_tail_rounds(&names[0], 0, Some(1), |_| {
                calls += 1;
                if calls == 2 {
                    return Err(invalid("stop"));
                }
                Ok(())
            })
            .unwrap_err();
        assert!(error.to_string().contains("stop"), "{error}");
        assert_eq!(calls, 2, "no round is handed over after an error");
    }

    /// The segments an indexer builds from a windowed tail read are byte for
    /// byte the ones it builds from the sequential read.
    #[test]
    fn segments_built_from_windowed_reads_are_byte_identical() {
        let probe = Arc::new(Probe {
            reverse_delay: true,
            ..Probe::default()
        });
        let store: Arc<dyn WalStore> = Arc::new(ObjectWalStore::new(probe, "w").unwrap());
        let names = mixed_stream(store.as_ref());
        let reader = reader_with(Arc::clone(&store), 4);
        let origin = reader.origin().to_owned();
        let build = |records: &RecoveredRecords, ns: &NamespaceId| {
            let dir = temp_dir("segments-identical");
            let indexer = crate::Indexer::new(dir.clone());
            assert!(indexer
                .index_wal_records(ns, &origin, records.clone())
                .unwrap());
            let manifest = indexer.manifest(ns).unwrap();
            let mut files = Vec::new();
            for (n, segment) in manifest.segments.iter().enumerate() {
                let id = segment.segment_id.0.clone();
                let mut stack = vec![dir.clone()];
                while let Some(path) = stack.pop() {
                    for entry in std::fs::read_dir(&path).unwrap() {
                        let path = entry.unwrap().path();
                        if path.is_dir() {
                            stack.push(path);
                        } else if path.to_string_lossy().contains(&id) {
                            let name = path
                                .strip_prefix(&dir)
                                .unwrap()
                                .to_string_lossy()
                                .replace(&id, &format!("segment-{n}"));
                            let mut bytes = std::fs::read(&path).unwrap();
                            if name.ends_with("footer.json") {
                                // The only per-build values: the random id
                                // and the wall-clock build time.
                                let mut footer: serde_json::Value =
                                    serde_json::from_slice(&bytes).unwrap();
                                let footer = footer.as_object_mut().unwrap();
                                assert_eq!(footer.remove("segment_id").unwrap(), id.as_str());
                                footer.remove("created_at").unwrap();
                                bytes = serde_json::to_vec(footer).unwrap();
                            }
                            files.push((name, bytes));
                        }
                    }
                }
            }
            files.sort();
            std::fs::remove_dir_all(dir).unwrap();
            files
        };
        for ns in &names {
            let (_, windowed) = reader.read_namespace_tail(ns, 0).unwrap();
            let (_, sequential) = sequential_tail(store.as_ref(), ns, 0);
            let built = build(&windowed, ns);
            assert!(!built.is_empty(), "{} built no segment files", ns.0);
            let reference = build(&sequential, ns);
            let names = |files: &[(String, Vec<u8>)]| -> Vec<String> {
                files.iter().map(|(n, _)| n.clone()).collect()
            };
            assert_eq!(names(&built), names(&reference), "{}", ns.0);
            let differing: Vec<&String> = built
                .iter()
                .zip(&reference)
                .filter(|(a, b)| a.1 != b.1)
                .map(|(a, _)| &a.0)
                .collect();
            assert!(differing.is_empty(), "{}: {differing:?} differ", ns.0);
        }
    }

    #[test]
    fn cached_discovery_fetches_each_object_once_and_forgets_reclaimed_ones() {
        let probe = Arc::new(Probe::default());
        let store: Arc<dyn WalStore> = Arc::new(ObjectWalStore::new(probe.clone(), "w").unwrap());
        let (writer, _) =
            WalWriter::open(Arc::clone(&store), GroupCommitConfig::default()).unwrap();
        let (a, b) = (NamespaceId("t/a".into()), NamespaceId("t/b".into()));
        let mut last = HashMap::new();
        for i in 0..6 {
            let ns = if i % 2 == 0 { &a } else { &b };
            last.insert(
                ns.clone(),
                writer
                    .append(ns, &[vector_doc(&format!("d{i}"), 1.0)])
                    .unwrap(),
            );
        }
        writer.sync_frontier().unwrap();
        let reader = StripedWalReader::open(std::slice::from_ref(&store)).unwrap();
        let cache = DiscoveryCache::default();
        let none = HashMap::new();
        let gets = || probe.group_gets.load(Ordering::SeqCst);
        let objects = list_groups(store.as_ref()).unwrap().len();

        let before = gets();
        let first = reader.discover_pending_cached(&none, &cache).unwrap();
        assert_eq!(first, reader.discover_pending(&none).unwrap());
        assert_eq!(first, vec![(a.clone(), last[&a]), (b.clone(), last[&b])]);
        let uncached = gets() - before;
        assert!(uncached >= objects, "{uncached} GETs for {objects} objects");
        assert_eq!(cache.object_count(), objects);

        // A second pass fetches no object, and finds the same.
        let before = gets();
        assert_eq!(
            reader.discover_pending_cached(&none, &cache).unwrap(),
            first
        );
        assert_eq!(gets() - before, 0, "a cached pass fetched objects");

        // Only new objects are fetched.
        let c = NamespaceId("t/c".into());
        let lsn_c = writer.append(&c, &[vector_doc("c", 2.0)]).unwrap();
        writer.sync_frontier().unwrap();
        let before = gets();
        let found = reader.discover_pending_cached(&none, &cache).unwrap();
        assert_eq!(gets() - before, 1);
        assert!(found.contains(&(c.clone(), lsn_c)));
        let checkpoints = HashMap::from([(
            (a.clone(), reader.origin_for(&a).unwrap().to_owned()),
            last[&a],
        )]);
        assert_eq!(
            reader
                .discover_pending_cached(&checkpoints, &cache)
                .unwrap(),
            reader.discover_pending(&checkpoints).unwrap()
        );

        // Reclaimed objects leave the cache with the LIST.
        writer.clear_through(&a, last[&a]).unwrap();
        writer.clear_through(&b, last[&b]).unwrap();
        reader.discover_pending_cached(&none, &cache).unwrap();
        let listed = list_groups(store.as_ref()).unwrap().len();
        assert!(listed < objects + 1, "reclamation deleted objects");
        assert!(cache.object_count() <= listed);
        // A stream the reader no longer has is dropped.
        StripedWalReader { stripes: vec![] }
            .discover_pending_cached(&none, &cache)
            .unwrap();
        assert_eq!(cache.object_count(), 0);
    }

    #[test]
    fn objects_vanished_after_listing_cost_one_reclamation_mark_read_not_one_each() {
        let probe = Arc::new(Probe::default());
        let store: Arc<dyn WalStore> = Arc::new(ObjectWalStore::new(probe.clone(), "w").unwrap());
        let names = mixed_stream(store.as_ref());
        let keys = store.list().unwrap();
        // The writer reclaimed (and raised the mark past) all but the last
        // two objects after the reader listed them.
        store
            .write_meta("sequence", keys[keys.len() - 3].to_string().as_bytes())
            .unwrap();
        *probe.vanish.lock().unwrap() = keys[..keys.len() - 2]
            .iter()
            .map(|k| format!("_wal/w/{k:020}.bin"))
            .collect();
        let vanished = keys.len() - 2;
        for groups in [1, 4] {
            let reader = reader_with(Arc::clone(&store), groups);
            probe.sequence_gets.store(0, Ordering::SeqCst);
            let pending = reader.discover_pending(&HashMap::new()).unwrap();
            assert!(!pending.is_empty());
            let reads = probe.sequence_gets.load(Ordering::SeqCst);
            assert!(
                reads <= groups,
                "{reads} mark reads for {vanished} vanished objects"
            );
            probe.sequence_gets.store(0, Ordering::SeqCst);
            for ns in &names {
                reader.read_namespace_tail(ns, 0).unwrap();
            }
            let reads = probe.sequence_gets.load(Ordering::SeqCst);
            assert!(
                reads <= groups * names.len(),
                "{reads} mark reads in tail reads"
            );
        }
        // One above the mark is still lost, not reclaimed.
        probe
            .vanish
            .lock()
            .unwrap()
            .push(format!("_wal/w/{:020}.bin", keys[keys.len() - 1]));
        let reader = reader_with(Arc::clone(&store), 4);
        assert!(matches!(
            reader.discover_pending(&HashMap::new()),
            Err(KoshaError::NotFound(m)) if m.contains("may be lost")
        ));
    }

    /// A slow consumer holds back fetching: at most a window of objects is
    /// fetched ahead of the one being consumed (the queue is bounded, not
    /// only the threads).
    #[test]
    fn windowed_reads_fetch_at_most_one_window_ahead_of_the_consumer() {
        let store: Arc<dyn WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(Probe::default()), "w").unwrap());
        mixed_stream(store.as_ref());
        let keys = store.list().unwrap();
        let decoded = AtomicUsize::new(0);
        let mut seen = Vec::new();
        read_ordered(
            store.as_ref(),
            &keys,
            ReadWindow { groups: 3 },
            |key, _| {
                decoded.fetch_add(1, Ordering::SeqCst);
                Ok(key)
            },
            |i, key| {
                std::thread::sleep(Duration::from_millis(2));
                let ahead = decoded.load(Ordering::SeqCst);
                assert!(ahead <= i + 1 + 3, "{ahead} fetched while consuming #{i}");
                seen.push(key);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(seen, keys);
    }

    /// A panic on either side of a windowed read unwinds instead of leaving
    /// the other side waiting.
    #[test]
    fn a_panicking_consumer_or_decoder_does_not_hang_a_windowed_read() {
        let store: Arc<dyn WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(Probe::default()), "w").unwrap());
        mixed_stream(store.as_ref());
        let keys = store.list().unwrap();
        for in_decode in [false, true] {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                read_ordered(
                    store.as_ref(),
                    &keys,
                    ReadWindow { groups: 3 },
                    |key, _| {
                        assert!(!in_decode || key != keys[1], "decoder panics");
                        Ok(key)
                    },
                    |_, _| {
                        assert!(in_decode, "consumer panics");
                        Ok(())
                    },
                )
            }));
            assert!(result.is_err(), "in_decode={in_decode}");
        }
    }

    /// One object holding `(lsn, namespace)` records, each its own frame.
    fn object_of(records: &[(u64, &str)]) -> Vec<u8> {
        let mut bytes = Vec::new();
        for (lsn, ns) in records {
            encode_frame(
                &mut bytes,
                *lsn,
                &encode_record(&record(ns, &format!("d{lsn}"))),
            );
        }
        bytes
    }

    fn names(pending: &[(NamespaceId, u64)]) -> Vec<(&str, u64)> {
        pending
            .iter()
            .map(|(ns, lsn)| (ns.0.as_str(), *lsn))
            .collect()
    }

    /// An opener's seal (an empty object) is reclaimed and a stopped
    /// writer's lone group lands at the same key before the indexer lists
    /// again: cached discovery finds that group, as uncached discovery does.
    #[test]
    fn a_seal_key_taken_again_by_a_zombie_group_is_not_hidden_by_the_cache() {
        let store: Arc<dyn WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(Probe::default()), "w").unwrap());
        mixed_stream(store.as_ref());
        let seal_key = store.list().unwrap().last().unwrap() + 100;
        store.append_batch(seal_key, &SEAL).unwrap();
        let reader = reader_with(Arc::clone(&store), 4);
        let cache = DiscoveryCache::default();
        let none = HashMap::new();
        let before = reader.discover_pending_cached(&none, &cache).unwrap();
        assert!(before.iter().all(|(ns, _)| ns.0 != "t/zombie"));
        // The seal is reclaimed (mark raised first); the zombie's group
        // lands at its key.
        store
            .write_meta("sequence", seal_key.to_string().as_bytes())
            .unwrap();
        store.delete(&[seal_key]).unwrap();
        store
            .append_batch(seal_key, &object_of(&[(seal_key, "t/zombie")]))
            .unwrap();
        let uncached = reader.discover_pending(&none).unwrap();
        assert!(uncached.contains(&(NamespaceId("t/zombie".into()), seal_key)));
        assert_eq!(
            reader.discover_pending_cached(&none, &cache).unwrap(),
            uncached
        );
    }

    /// An object with records on both sides of the frontier counts only
    /// those below it, and is not remembered: once the frontier moves past
    /// it, the records above the old frontier are found.
    #[test]
    fn an_object_straddling_the_frontier_is_summarised_again_once_it_moves() {
        let store: Arc<dyn WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(Probe::default()), "w").unwrap());
        store
            .write_meta("origin", uuid::Uuid::new_v4().to_string().as_bytes())
            .unwrap();
        store.append_batch(GATE_KEY, &GATE).unwrap();
        store.write_meta(&epoch_name(1), b"").unwrap();
        store
            .append_batch(
                10,
                &object_of(&[(10, "t/low"), (11, "t/high"), (12, "t/high")]),
            )
            .unwrap();
        write_frontier(store.as_ref(), 1, 11).unwrap();
        let reader = reader_with(Arc::clone(&store), 4);
        let cache = DiscoveryCache::default();
        let none = HashMap::new();
        let first = reader.discover_pending_cached(&none, &cache).unwrap();
        assert_eq!(names(&first), vec![("t/low", 10)]);
        assert_eq!(
            cache.object_count(),
            0,
            "a frontier-cut summary is not kept"
        );
        write_frontier(store.as_ref(), 1, 100).unwrap();
        let second = reader.discover_pending_cached(&none, &cache).unwrap();
        assert_eq!(names(&second), vec![("t/high", 12), ("t/low", 10)]);
        assert_eq!(second, reader.discover_pending(&none).unwrap());
        assert_eq!(cache.object_count(), 1);
    }

    /// Objects whose LSN ranges overlap fail every read, as before.
    #[test]
    fn overlapping_objects_fail_tail_reads_and_discovery() {
        let store: Arc<dyn WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(Probe::default()), "w").unwrap());
        store
            .write_meta("origin", uuid::Uuid::new_v4().to_string().as_bytes())
            .unwrap();
        store
            .append_batch(10, &object_of(&[(10, "t/a"), (11, "t/b"), (12, "t/a")]))
            .unwrap();
        store.append_batch(12, &object_of(&[(13, "t/a")])).unwrap();
        let overlapping = |error: KoshaError| {
            assert!(
                error.to_string().contains("overlapping WAL groups"),
                "{error}"
            );
        };
        for groups in [1, 4] {
            let reader = reader_with(Arc::clone(&store), groups);
            for ns in ["t/a", "t/b"] {
                let ns = NamespaceId(ns.into());
                overlapping(reader.read_namespace_tail(&ns, 0).unwrap_err());
                overlapping(reader.read_namespace(&ns, 0, 20).unwrap_err());
            }
            overlapping(reader.discover_pending(&HashMap::new()).unwrap_err());
        }
    }

    /// The read window is the writer's group window, capped by its byte
    /// window: many slots of large groups do not multiply a read's memory.
    #[test]
    fn the_read_window_stays_within_the_writers_byte_window() {
        let window = |groups, bytes, max_bytes| {
            ReadWindow::from_config(&GroupCommitConfig {
                max_inflight_groups: groups,
                max_inflight_bytes: bytes,
                max_bytes,
                ..GroupCommitConfig::default()
            })
            .groups
        };
        let mib = 1 << 20;
        assert_eq!(window(4, 64 * mib, 16 * mib), 4);
        assert_eq!(window(64, 64 * mib, 16 * mib), 4);
        assert_eq!(window(64, 1024 * mib, 16 * mib), 64);
        assert_eq!(window(4, 1, 16 * mib), 1);
        assert_eq!(window(1, 64 * mib, 1), 1);
    }

    #[test]
    fn append_only_local_wal_coalesces_rolls_recovers_and_gcs() {
        let dir = temp_dir("append-only");
        let store = Arc::new(LocalWalStore::append_only(dir.clone(), 4096));
        let (wal, recovered) =
            WalWriter::open(store.clone(), GroupCommitConfig::default()).unwrap();
        assert!(recovered.is_empty());

        let ns_a = NamespaceId("t/a".into());
        let ns_b = NamespaceId("t/b".into());
        let lsn1 = wal.append(&ns_a, &[doc("a1")]).unwrap();
        let lsn2 = wal.append(&ns_b, &[doc("b1")]).unwrap();
        let lsn3 = wal.append(&ns_a, &[doc("a2")]).unwrap();

        // All three sequential commits coalesced into ONE physical file.
        assert_eq!(wal_files(&dir).len(), 1, "expected 1 coalesced WAL file");

        // Fresh recovery replays every coalesced record in order.
        let replayed = WalWriter::recover(&dir).unwrap();
        assert_eq!(ids(&replayed), vec!["a1", "b1", "a2"]);

        // Clearing only ns_a keeps the coalesced file alive because ns_b still needs it.
        wal.clear_through(&ns_a, lsn3).unwrap();
        assert_eq!(
            wal_files(&dir).len(),
            1,
            "ns_b still live in coalesced file"
        );

        // Clearing ns_b deletes the now-empty coalesced file.
        wal.clear_through(&ns_b, lsn2).unwrap();
        assert!(
            wal_files(&dir).is_empty(),
            "fully checkpointed file deleted"
        );

        // Rolling past roll_bytes creates multiple physical files and recovers all records.
        // Use incompressible text so zstd-compressed WAL frames exceed the 4 KiB roll size.
        let mut x: u64 = 0x9e3779b97f4a7c15;
        let payload: String = (0..6000)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (b'a' + (x % 26) as u8) as char
            })
            .collect();
        let big = Document {
            id: DocumentId("big".into()),
            fields: vec![Field::text("body", payload)],
        };
        let lsn4 = wal.append(&ns_a, std::slice::from_ref(&big)).unwrap();
        let lsn5 = wal.append(&ns_a, &[big]).unwrap();
        assert!(lsn5 > lsn4 && lsn4 > lsn1);
        assert_eq!(wal_files(&dir).len(), 2, "roll_bytes triggered second file");

        // Corrupt the tail of the second file with torn bytes and verify crash recovery.
        let files = wal_files(&dir);
        let tail = file_path(&dir, *files.last().unwrap());
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&tail)
                .unwrap();
            f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01]).unwrap();
        }
        let (_reopened, replayed2) = WalWriter::open(
            Arc::new(LocalWalStore::append_only(dir.clone(), 4096)),
            GroupCommitConfig::default(),
        )
        .unwrap();
        let recs: Vec<WalRecord> = replayed2.into_iter().map(|(_, r)| r).collect();
        assert_eq!(ids(&recs), vec!["big", "big"]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
