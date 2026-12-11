//! Confirmed-upload journal (#857): which segments this writer already
//! knows are durable in S3, kept on local disk across restarts so the boot
//! durability check (#847) only probes the rest.
//!
//! Without it, a writing node's boot ran a LIST and a GET of `_COMMIT` for
//! every segment of every manifest: ~22K round trips on a large node, most
//! of its boot. Yet the publish protocol uploads a segment, `_COMMIT` last,
//! before any manifest names it, so nearly every one of those checks
//! confirms what this process already saw happen.
//!
//! # Polarity
//!
//! #857 sketches a journal of segments *pending* upload, trusting every
//! segment it does not list. This one records the opposite: segments
//! *confirmed* durable. Boot then probes every manifest segment the
//! journal does not vouch for. With the publish protocol the two probe the
//! same segments, but this polarity fails safe: a record that was never
//! written (a crash between a `_COMMIT` landing and its record, a torn
//! append, a lost page cache, a code path that forgets to record, a
//! deleted or corrupt file) costs one extra probe and can never mark a
//! segment durable, and therefore evictable (#854), when it is not.
//!
//! A record is written only for a key that has just entered
//! `AppState::synced_segments`, the set the disk cache's eviction filter
//! already trusts at run time: a segment whose `_COMMIT` this process saw
//! land, one a boot check found durable, or one of a manifest another
//! writer committed (durable by the same protocol). The journal only
//! carries that knowledge across a restart.
//!
//! # Format
//!
//! `{data_dir}/_upload_journal/confirmed-uploads`:
//!
//! ```text
//! header:  "KUPJRNL1" | u32 LE storage length | storage | u32 LE crc32(all before)
//! record:  u32 LE payload length | u32 LE crc32(payload) | payload
//! payload: u16 LE namespace length | namespace | segment id
//! ```
//!
//! `storage` names the object store the records are about (scheme, bucket
//! and prefix). A journal written against another store is ignored: its
//! records say nothing about this one.
//!
//! Records are appended without fsync: one lost to a power cut is only an
//! extra probe. Reading stops at the first record that is truncated, fails
//! its checksum or does not decode (a torn or zero-filled tail after a
//! crash); everything before it is a confirmation that really happened.
//! Every boot rewrites the file from the boot's synced set (temp file,
//! fsync, rename, fsync of the directory), which also drops the records of
//! segments no manifest names any more; a long-running writer compacts the
//! same way once appends outgrow the live set.

use kosha_core::{NamespaceId, SegmentId};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// A `synced_segments` key: the segment's home namespace and its id.
pub(crate) type Key = (NamespaceId, SegmentId);

/// Directory under the data dir. The disk cache skips it at the root, like
/// `_wal`.
pub(crate) const DIR: &str = "_upload_journal";
const FILE: &str = "confirmed-uploads";
const TEMP: &str = "confirmed-uploads.tmp";
const MAGIC: &[u8; 8] = b"KUPJRNL1";
/// Larger records are corruption: namespaces and segment ids are short.
const MAX_PAYLOAD: usize = 64 * 1024;
/// Appends a long-running writer accumulates before compacting, at least.
const COMPACT_MIN_APPENDS: usize = 100_000;

/// `KOSHA_BOOT_DURABILITY_SWEEP`: how a writing node's boot checks that the
/// segments of its manifests are durable in S3.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SweepMode {
    /// Probe only the segments the journal does not vouch for (default).
    Journal,
    /// Probe every segment, as before #857 (recovery, audits).
    Full,
    /// `Journal` before serving, then every segment in the background.
    Background,
}

impl SweepMode {
    pub(crate) fn from_env() -> Self {
        Self::parse(std::env::var("KOSHA_BOOT_DURABILITY_SWEEP").ok().as_deref())
    }

    /// Unset or empty is `journal`. A value that is neither is `full`, the
    /// safe direction, with a warning.
    pub(crate) fn parse(value: Option<&str>) -> Self {
        match value.map(str::trim).unwrap_or("") {
            "" | "journal" => Self::Journal,
            "full" => Self::Full,
            "background" => Self::Background,
            other => {
                eprintln!(
                    "WARN: KOSHA_BOOT_DURABILITY_SWEEP={other:?} is not \"journal\", \"full\" \
                     or \"background\"; running the full sweep"
                );
                Self::Full
            }
        }
    }
}

/// What reading the journal found.
#[derive(Debug)]
pub(crate) enum Loaded {
    /// No journal: a first boot, or the first one of a binary with it.
    Missing,
    /// The file could not be read, or its header is not a journal's.
    Unreadable(String),
    /// Written against another object store.
    OtherStorage(String),
    Read {
        confirmed: HashSet<Key>,
        /// Bytes after the last valid record, ignored (a torn tail).
        ignored_tail: u64,
    },
}

fn path(data_dir: &Path) -> PathBuf {
    data_dir.join(DIR).join(FILE)
}

/// Remove the journal under `data_dir`, when it could not be rewritten
/// from what this boot found: it may still vouch for a segment just found
/// not durable. Without one the next boot checks every segment.
pub(crate) fn discard(data_dir: &Path) {
    match std::fs::remove_file(path(data_dir)) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => eprintln!(
            "WARN: upload journal: cannot remove the stale journal ({e}); the next boot may \
             trust it"
        ),
    }
}

/// Read the journal under `data_dir` for the object store `storage`.
pub(crate) fn load(data_dir: &Path, storage: &str) -> Loaded {
    match fs::read(path(data_dir)) {
        Ok(bytes) => parse(&bytes, storage),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Loaded::Missing,
        Err(e) => Loaded::Unreadable(e.to_string()),
    }
}

/// What a writing node's boot may skip probing: the journal's keys, or
/// `None` (probe everything) when the journal is missing, unreadable, of
/// another store, or `mode` is [`SweepMode::Full`]. Logs which.
pub(crate) fn boot_confirmed(
    data_dir: &Path,
    storage: &str,
    mode: SweepMode,
) -> Option<HashSet<Key>> {
    if mode == SweepMode::Full {
        println!("upload journal: KOSHA_BOOT_DURABILITY_SWEEP=full, checking every segment");
        return None;
    }
    match load(data_dir, storage) {
        Loaded::Read {
            confirmed,
            ignored_tail,
        } => {
            if ignored_tail > 0 {
                println!(
                    "upload journal: ignored a {ignored_tail}-byte torn tail; its segments are \
                     checked"
                );
            }
            println!(
                "upload journal: {} segment(s) confirmed durable by earlier runs",
                confirmed.len()
            );
            Some(confirmed)
        }
        Loaded::Missing => {
            println!("upload journal: none yet, checking every segment once");
            None
        }
        Loaded::Unreadable(why) => {
            eprintln!("WARN: upload journal unreadable ({why}); checking every segment");
            None
        }
        Loaded::OtherStorage(theirs) => {
            eprintln!(
                "WARN: upload journal was written for another object store ({theirs}); \
                 checking every segment"
            );
            None
        }
    }
}

fn header(storage: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + storage.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&(storage.len() as u32).to_le_bytes());
    out.extend_from_slice(storage.as_bytes());
    let crc = crc32fast::hash(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

fn encode(out: &mut Vec<u8>, (ns, segment): &Key) {
    let ns = ns.0.as_bytes();
    let segment = segment.0.as_bytes();
    // A key too long to encode is not recorded: one extra probe.
    let Ok(ns_len) = u16::try_from(ns.len()) else {
        return;
    };
    let len = 2 + ns.len() + segment.len();
    if len > MAX_PAYLOAD {
        return;
    }
    let mut payload = Vec::with_capacity(len);
    payload.extend_from_slice(&ns_len.to_le_bytes());
    payload.extend_from_slice(ns);
    payload.extend_from_slice(segment);
    out.extend_from_slice(&(len as u32).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
}

fn decode(payload: &[u8]) -> Option<Key> {
    let ns_len = u16::from_le_bytes(payload.get(..2)?.try_into().ok()?) as usize;
    let ns = std::str::from_utf8(payload.get(2..2 + ns_len)?).ok()?;
    let segment = std::str::from_utf8(payload.get(2 + ns_len..)?).ok()?;
    if ns.is_empty() || segment.is_empty() {
        return None;
    }
    Some((NamespaceId(ns.into()), SegmentId(segment.into())))
}

fn le_u32(bytes: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(bytes.get(at..at + 4)?.try_into().ok()?))
}

fn parse(bytes: &[u8], storage: &str) -> Loaded {
    let bad = |why: &str| Loaded::Unreadable(why.to_string());
    if bytes.get(..MAGIC.len()) != Some(MAGIC.as_slice()) {
        return bad("not an upload journal");
    }
    let Some(storage_len) = le_u32(bytes, MAGIC.len()) else {
        return bad("truncated header");
    };
    let storage_end = MAGIC.len() + 4 + storage_len as usize;
    let Some(crc) = le_u32(bytes, storage_end) else {
        return bad("truncated header");
    };
    if crc32fast::hash(&bytes[..storage_end]) != crc {
        return bad("header checksum mismatch");
    }
    let theirs = String::from_utf8_lossy(&bytes[MAGIC.len() + 4..storage_end]);
    if theirs != storage {
        return Loaded::OtherStorage(theirs.into_owned());
    }
    let mut confirmed = HashSet::new();
    let mut at = storage_end + 4;
    while at < bytes.len() {
        let Some(key) = record_at(bytes, at) else {
            break;
        };
        at += 8 + key.1;
        confirmed.insert(key.0);
    }
    Loaded::Read {
        confirmed,
        ignored_tail: (bytes.len() - at) as u64,
    }
}

/// The record at `at` and its payload length, if it is whole and valid.
fn record_at(bytes: &[u8], at: usize) -> Option<(Key, usize)> {
    let len = le_u32(bytes, at)? as usize;
    // A zero length is a zero-filled tail (the crc32 of nothing is 0).
    if len == 0 || len > MAX_PAYLOAD {
        return None;
    }
    let crc = le_u32(bytes, at + 4)?;
    let payload = bytes.get(at + 8..at + 8 + len)?;
    if crc32fast::hash(payload) != crc {
        return None;
    }
    Some((decode(payload)?, len))
}

/// Write the journal holding exactly `keys` atomically: a crash leaves the
/// previous journal or this one, never a mix. Returns the file opened for
/// appending, and its length.
fn rewrite<'k>(
    data_dir: &Path,
    storage: &str,
    keys: impl IntoIterator<Item = &'k Key>,
) -> io::Result<(File, u64)> {
    let dir = data_dir.join(DIR);
    fs::create_dir_all(&dir)?;
    let mut bytes = header(storage);
    for key in keys {
        encode(&mut bytes, key);
    }
    let temp = dir.join(TEMP);
    {
        let mut file = File::create(&temp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    fs::rename(&temp, dir.join(FILE))?;
    // The rename itself survives a power cut only once the directory is
    // synced. Not every platform can open a directory for that.
    if let Ok(handle) = File::open(&dir) {
        let _ = handle.sync_all();
    }
    let file = File::options().append(true).open(dir.join(FILE))?;
    Ok((file, bytes.len() as u64))
}

/// The open journal of a running writer.
pub(crate) struct UploadJournal {
    data_dir: PathBuf,
    storage: String,
    inner: Mutex<Inner>,
}

struct Inner {
    /// `None` once an append could not be undone: nothing more is
    /// recorded, and the next boot probes what was not.
    file: Option<File>,
    /// Length of the valid journal on disk.
    len: u64,
    /// Records appended since the last rewrite, and keys it wrote.
    appended: usize,
    live: usize,
}

impl UploadJournal {
    /// Replace the journal under `data_dir` with exactly `keys` (the boot's
    /// synced set) and open it for appending.
    pub(crate) fn create(data_dir: &Path, storage: &str, keys: &HashSet<Key>) -> io::Result<Self> {
        let (file, len) = rewrite(data_dir, storage, keys)?;
        Ok(Self {
            data_dir: data_dir.to_path_buf(),
            storage: storage.to_string(),
            inner: Mutex::new(Inner {
                file: Some(file),
                len,
                appended: 0,
                live: keys.len(),
            }),
        })
    }

    /// Record `keys`, each just confirmed durable and added to the synced
    /// set. Once appends outgrow the live set, the journal is rewritten
    /// from `live()` (the synced set now; the caller must not hold its
    /// lock). Never fails: a record that is not written is one more probe
    /// at the next boot.
    pub(crate) fn record(&self, keys: &[Key], live: impl FnOnce() -> HashSet<Key>) {
        if keys.is_empty() {
            return;
        }
        let mut bytes = Vec::new();
        for key in keys {
            encode(&mut bytes, key);
        }
        let mut inner = self.inner.lock().unwrap();
        let Inner { file, len, .. } = &mut *inner;
        let Some(handle) = file.as_mut() else {
            return;
        };
        if let Err(e) = handle.write_all(&bytes) {
            // A partial append would hide every later record behind it:
            // cut it off, or stop recording.
            if handle.set_len(*len).is_err() {
                *file = None;
                eprintln!(
                    "WARN: upload journal: append failed ({e}) and could not be undone; no \
                     more uploads are recorded until the next boot (which checks them)"
                );
            } else {
                eprintln!("WARN: upload journal: append failed ({e}); the next boot checks it");
            }
            return;
        }
        *len += bytes.len() as u64;
        inner.appended += keys.len();
        if inner.appended >= COMPACT_MIN_APPENDS.max(2 * inner.live) {
            let keys = live();
            match rewrite(&self.data_dir, &self.storage, &keys) {
                Ok((file, len)) => {
                    inner.file = Some(file);
                    inner.len = len;
                    inner.appended = 0;
                    inner.live = keys.len();
                }
                // The old journal is intact and still appended to.
                Err(e) => {
                    inner.appended = 0;
                    eprintln!("WARN: upload journal: compaction failed: {e}");
                }
            }
        }
    }

    /// Rewrite the journal from `live`, the synced set after a key left
    /// it (a segment found not durable), so the next boot checks that
    /// segment again. On failure recording stops: the old journal would
    /// still vouch for it.
    pub(crate) fn retract(&self, live: &HashSet<Key>) {
        let mut inner = self.inner.lock().unwrap();
        match rewrite(&self.data_dir, &self.storage, live) {
            Ok((file, len)) => {
                inner.file = Some(file);
                inner.len = len;
                inner.appended = 0;
                inner.live = live.len();
            }
            Err(e) => {
                inner.file = None;
                if let Err(remove) = std::fs::remove_file(path(&self.data_dir)) {
                    eprintln!(
                        "WARN: upload journal: cannot drop a segment found not durable ({e}) \
                         nor remove the journal ({remove}); the next boot may skip it"
                    );
                } else {
                    eprintln!(
                        "WARN: upload journal: cannot drop a segment found not durable ({e}); \
                         removed the journal, so the next boot checks every segment"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STORE: &str = "s3://bucket/prefix";

    fn key(ns: &str, segment: &str) -> Key {
        (NamespaceId(ns.into()), SegmentId(segment.into()))
    }

    fn keys(n: usize) -> Vec<Key> {
        (0..n)
            .map(|i| {
                key(
                    &format!("tenant/ns-{}", i % 3),
                    &format!("seg-{i:04}-abcdef"),
                )
            })
            .collect()
    }

    fn dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir()
            .join(format!("kosha-upload-journal-{tag}-{}", std::process::id(),));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn confirmed(loaded: Loaded) -> (HashSet<Key>, u64) {
        match loaded {
            Loaded::Read {
                confirmed,
                ignored_tail,
            } => (confirmed, ignored_tail),
            other => panic!("expected a readable journal, got {other:?}"),
        }
    }

    #[test]
    fn sweep_mode_defaults_to_journal_and_unknown_is_full() {
        assert_eq!(SweepMode::parse(None), SweepMode::Journal);
        assert_eq!(SweepMode::parse(Some("")), SweepMode::Journal);
        assert_eq!(SweepMode::parse(Some(" journal ")), SweepMode::Journal);
        assert_eq!(SweepMode::parse(Some("full")), SweepMode::Full);
        assert_eq!(SweepMode::parse(Some("background")), SweepMode::Background);
        assert_eq!(SweepMode::parse(Some("fast")), SweepMode::Full);
    }

    #[test]
    fn create_then_record_round_trips() {
        let dir = dir("round-trip");
        assert!(matches!(load(&dir, STORE), Loaded::Missing));
        let all = keys(10);
        let boot: HashSet<Key> = all[..4].iter().cloned().collect();
        let journal = UploadJournal::create(&dir, STORE, &boot).unwrap();
        journal.record(&all[4..7], || unreachable!());
        journal.record(&all[7..], || unreachable!());
        let (read, tail) = confirmed(load(&dir, STORE));
        assert_eq!(read, all.iter().cloned().collect::<HashSet<_>>());
        assert_eq!(tail, 0);
        // A rewrite drops what it is not given.
        UploadJournal::create(&dir, STORE, &boot).unwrap();
        assert_eq!(confirmed(load(&dir, STORE)).0, boot);
        fs::remove_dir_all(dir).ok();
    }

    /// A crash can cut an append anywhere. Whatever prefix of the file
    /// survives, every key read back was really recorded, every record
    /// wholly before the cut is kept, and nothing is invented.
    #[test]
    fn a_truncated_journal_yields_only_whole_records() {
        let dir = dir("truncated");
        let all = keys(6);
        let journal = UploadJournal::create(&dir, STORE, &HashSet::new()).unwrap();
        let mut ends = Vec::new();
        for k in &all {
            journal.record(std::slice::from_ref(k), || unreachable!());
            ends.push(fs::metadata(path(&dir)).unwrap().len() as usize);
        }
        let bytes = fs::read(path(&dir)).unwrap();
        let header_len = header(STORE).len();
        for cut in 0..=bytes.len() {
            let loaded = parse(&bytes[..cut], STORE);
            if cut < header_len {
                assert!(matches!(loaded, Loaded::Unreadable(_)), "cut {cut}");
                continue;
            }
            let (read, tail) = confirmed(loaded);
            let whole = ends.iter().filter(|end| **end <= cut).count();
            assert_eq!(
                read,
                all[..whole].iter().cloned().collect::<HashSet<_>>(),
                "cut {cut}"
            );
            let last_end = if whole == 0 {
                header_len
            } else {
                ends[whole - 1]
            };
            assert_eq!(tail as usize, cut - last_end, "cut {cut}");
        }
        fs::remove_dir_all(dir).ok();
    }

    /// After a power cut a file can come back longer than what reached
    /// the disk, the gap zero-filled; or a record can be corrupted in
    /// place. Reading stops there, and the later records are not trusted
    /// either.
    #[test]
    fn zero_filled_or_corrupt_records_end_the_journal() {
        let dir = dir("corrupt");
        let all = keys(3);
        let journal = UploadJournal::create(&dir, STORE, &HashSet::new()).unwrap();
        journal.record(&all[..1], || unreachable!());
        let first_end = fs::metadata(path(&dir)).unwrap().len() as usize;
        journal.record(&all[1..2], || unreachable!());
        let second_end = fs::metadata(path(&dir)).unwrap().len() as usize;
        journal.record(&all[2..], || unreachable!());
        let bytes = fs::read(path(&dir)).unwrap();

        let mut zeroed = bytes[..first_end].to_vec();
        zeroed.extend(std::iter::repeat_n(0u8, 64));
        let (read, tail) = confirmed(parse(&zeroed, STORE));
        assert_eq!(read, all[..1].iter().cloned().collect::<HashSet<_>>());
        assert_eq!(tail, 64);

        for flip in first_end..second_end {
            let mut flipped = bytes.clone();
            flipped[flip] ^= 0x40;
            let (read, _) = confirmed(parse(&flipped, STORE));
            assert_eq!(
                read,
                all[..1].iter().cloned().collect::<HashSet<_>>(),
                "a flipped byte at {flip} ends the journal at the record it hits"
            );
        }
        fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn a_bad_header_or_another_store_is_not_trusted() {
        let dir = dir("header");
        let all: HashSet<Key> = keys(3).into_iter().collect();
        UploadJournal::create(&dir, STORE, &all).unwrap();
        assert!(matches!(
            load(&dir, "s3://other-bucket/prefix"),
            Loaded::OtherStorage(_)
        ));
        assert!(boot_confirmed(&dir, "s3://other-bucket/prefix", SweepMode::Journal).is_none());
        assert_eq!(
            boot_confirmed(&dir, STORE, SweepMode::Journal),
            Some(all.clone())
        );
        assert!(boot_confirmed(&dir, STORE, SweepMode::Full).is_none());

        let mut bytes = fs::read(path(&dir)).unwrap();
        bytes[MAGIC.len() + 5] ^= 1;
        fs::write(path(&dir), &bytes).unwrap();
        assert!(matches!(load(&dir, STORE), Loaded::Unreadable(_)));
        assert!(boot_confirmed(&dir, STORE, SweepMode::Journal).is_none());

        fs::write(path(&dir), b"garbage").unwrap();
        assert!(matches!(load(&dir, STORE), Loaded::Unreadable(_)));
        fs::write(path(&dir), b"").unwrap();
        assert!(matches!(load(&dir, STORE), Loaded::Unreadable(_)));
        fs::remove_dir_all(dir).ok();
    }

    /// A crash while rewriting leaves the temp file behind and the old
    /// journal in place; the old journal is read and the temp file
    /// replaced by the next rewrite.
    #[test]
    fn a_crash_mid_rewrite_keeps_the_previous_journal() {
        let dir = dir("mid-rewrite");
        let old: HashSet<Key> = keys(4).into_iter().collect();
        UploadJournal::create(&dir, STORE, &old).unwrap();
        fs::write(dir.join(DIR).join(TEMP), &header(STORE)[..5]).unwrap();
        assert_eq!(confirmed(load(&dir, STORE)).0, old);
        let new: HashSet<Key> = keys(2).into_iter().collect();
        UploadJournal::create(&dir, STORE, &new).unwrap();
        assert_eq!(confirmed(load(&dir, STORE)).0, new);
        assert!(!dir.join(DIR).join(TEMP).exists());
        fs::remove_dir_all(dir).ok();
    }

    /// A key retracted from the live set (a segment found not durable) is
    /// no longer vouched for, and later appends still land.
    #[test]
    fn a_retracted_key_is_checked_at_the_next_boot() {
        let dir = dir("retract");
        let all = keys(3);
        let journal = UploadJournal::create(&dir, STORE, &all.iter().cloned().collect()).unwrap();
        let live: HashSet<Key> = all[1..].iter().cloned().collect();
        journal.retract(&live);
        assert_eq!(confirmed(load(&dir, STORE)).0, live);
        journal.record(&all[..1], || unreachable!());
        assert_eq!(confirmed(load(&dir, STORE)).0.len(), 3);
        fs::remove_dir_all(dir).ok();
    }

    /// Appends past the live set's size trigger a rewrite from it, which
    /// drops keys no longer live.
    #[test]
    fn appends_compact_to_the_live_set() {
        let dir = dir("compact");
        let journal = UploadJournal::create(&dir, STORE, &HashSet::new()).unwrap();
        let all = keys(COMPACT_MIN_APPENDS + 1);
        let live: HashSet<Key> = all[..10].iter().cloned().collect();
        let mut compacted = false;
        journal.record(&all[..COMPACT_MIN_APPENDS - 1], || unreachable!());
        let before = fs::metadata(path(&dir)).unwrap().len();
        journal.record(&all[COMPACT_MIN_APPENDS - 1..], || {
            compacted = true;
            live.clone()
        });
        assert!(compacted);
        assert!(fs::metadata(path(&dir)).unwrap().len() < before);
        assert_eq!(confirmed(load(&dir, STORE)).0, live);
        // Appends continue after the rewrite.
        let extra = key("tenant/late", "seg-late");
        journal.record(std::slice::from_ref(&extra), || unreachable!());
        let (read, _) = confirmed(load(&dir, STORE));
        assert!(read.contains(&extra) && read.len() == 11);
        fs::remove_dir_all(dir).ok();
    }

    /// Reading a 22K-segment journal, the size of the largest boot so far,
    /// takes milliseconds.
    #[test]
    fn loading_a_large_journal_is_fast() {
        let dir = dir("large");
        let all: HashSet<Key> = (0..22_000)
            .map(|i| {
                key(
                    &format!("tenant-{}/namespace-{}", i % 7, i % 289),
                    &format!("tenant_namespace-{:032x}-{i:06}", i * 7919),
                )
            })
            .collect();
        let start = std::time::Instant::now();
        UploadJournal::create(&dir, STORE, &all).unwrap();
        let wrote = start.elapsed();
        let start = std::time::Instant::now();
        let (read, _) = confirmed(load(&dir, STORE));
        let took = start.elapsed();
        assert_eq!(read, all);
        println!(
            "upload journal: 22,000 records, {} bytes, written in {wrote:?}, read in {took:?}",
            fs::metadata(path(&dir)).unwrap().len()
        );
        fs::remove_dir_all(dir).ok();
    }
}
