//! Read-only memory maps of immutable segment files.
//!
//! This crate is the workspace's one `unsafe_code` exception: every other
//! crate has `unsafe_code = "forbid"`. Here the lint is `deny`, lifted for
//! the single `memmap2` map call in [`MappedFile::map_published_segment_file`]. Its callers get a
//! plain `&[u8]` ([`MappedFile::bytes`]) and bounds-check every read
//! against it, so a short file is an `Err`/`None` in the caller, never an
//! out-of-bounds read.
//!
//! What it is for (G1): an open segment's document ids live in
//! `doc_store.offsets`. Mapped, they sit in the OS page cache, which the
//! kernel can drop under memory pressure and refill from the file, instead
//! of in the process heap for the reader's whole life.

use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

/// Bytes of every [`MappedFile`] alive in the process (address space, not
/// resident memory: how much of it is in RAM is the page cache's choice).
static MAPPED_BYTES: AtomicU64 = AtomicU64::new(0);

/// Bytes of every [`MappedFile`] alive in the process.
pub fn mapped_bytes() -> u64 {
    MAPPED_BYTES.load(Ordering::Relaxed)
}

/// A whole file mapped read-only, shared (`MAP_SHARED`, `PROT_READ`).
pub struct MappedFile {
    map: memmap2::Mmap,
    /// `(st_dev, st_ino)` of the mapped file (unix), so callers can tell
    /// two maps of one inode apart from maps of two files.
    file_id: Option<(u64, u64)>,
}

impl MappedFile {
    /// Map all of the file at `path`, read-only.
    ///
    /// # Contract (the caller's obligation; soundness depends on it)
    ///
    /// `path` must name a file of a **published Kosha segment**: a file that
    /// is never written, truncated or extended in place for as long as the
    /// returned map lives. Such a file may be **replaced only by rename**
    /// (`kosha_core::atomic_write`: temp file + rename) and may be
    /// **unlinked** at any time (disk-cache eviction); both leave this map on
    /// the original, unchanged inode. Any other file — one being written,
    /// a log, a file another process edits — must not be mapped with this:
    /// a change under the map breaks Rust's `&[u8]` guarantee, and a
    /// truncation makes a read of the lost pages raise SIGBUS (the process
    /// dies; there is no error to return). A disk read error on a page not
    /// in RAM is also SIGBUS rather than an `io::Error`.
    ///
    /// Errors: the file cannot be opened, its length changes while it is
    /// being mapped, it is larger than the address space, or the platform
    /// is not unix (the caller keeps a heap copy there).
    pub fn map_published_segment_file(path: &Path) -> io::Result<Self> {
        if !cfg!(unix) {
            // Windows refuses to delete a file while a view of it is open,
            // so a mapping would make the disk cache's eviction of the file
            // fail for the reader's whole life. Other targets are untested.
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "memory-mapped segment files are only used on unix",
            ));
        }
        let file = File::open(path)?;
        let meta = file.metadata()?;
        let file_id = file_id(&meta);
        let len = usize::try_from(meta.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "file larger than address space")
        })?;
        #[allow(unsafe_code)]
        // SAFETY: `Mmap::map` is unsafe because Rust's `&[u8]` promises the
        // bytes never change while borrowed, and a mapped file can change
        // underneath the process. What keeps that promise here:
        //
        // * Immutability. The function's documented contract: callers map
        //   only files of a published segment (the one caller is
        //   kosha-segment's doc index, mapping `doc_store.offsets`).
        //   Kosha never writes one in place: the writer builds a segment in
        //   its own directory and publishes it whole; later rewrites of a
        //   footer or `doc_store.offsets` go through
        //   `kosha_core::atomic_write` (temp file + rename, a new inode);
        //   hydration from S3 writes a temp file and renames it. A rename
        //   leaves this mapping on the old inode, unchanged.
        // * Unlink while mapped (the disk cache evicting the file, or its
        //   segment or namespace directory going). On unix the mapping
        //   holds the inode: the pages stay valid and readable until this
        //   `MappedFile` drops, after which the kernel frees the inode. The
        //   cost is disk, not safety: the evicted file's blocks stay
        //   allocated until then (callers document this; see kosha-segment
        //   `DocIds::Mapped`). Windows refuses the delete instead, which is
        //   why non-unix targets return above.
        // * Truncation. A file truncated in place after this call would make
        //   a read of a page past the new end raise SIGBUS. No Kosha code
        //   path truncates a published segment file (see the first point;
        //   checked by grep for `File::create`/`set_len`/`truncate` on the G1
        //   branch). An operator or another process editing the data
        //   directory in place is outside that guarantee, exactly as it is
        //   for every other open file of the segment. The length is checked
        //   again below so a change racing the map call is an error, and
        //   callers bounds-check each read against `bytes().len()`.
        // * Lifetime. Borrows of `bytes()` are tied to `&self`, so no slice
        //   outlives the unmap in `Drop`.
        let map = unsafe { memmap2::MmapOptions::new().len(len).map(&file)? };
        if file.metadata()?.len() != len as u64 || map.len() != len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "file length changed while it was being mapped",
            ));
        }
        MAPPED_BYTES.fetch_add(len as u64, Ordering::Relaxed);
        // The descriptor is not needed once mapped: the map holds the inode.
        drop(file);
        Ok(Self { map, file_id })
    }

    /// `(st_dev, st_ino)` of the mapped file; `None` off unix.
    pub fn file_id(&self) -> Option<(u64, u64)> {
        self.file_id
    }

    /// The file's bytes. Reading a page not in RAM is a page fault the
    /// kernel serves from the file.
    pub fn bytes(&self) -> &[u8] {
        &self.map
    }

    /// The mapped length.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Whether the file was empty.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

#[cfg(unix)]
fn file_id(meta: &std::fs::Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Some((meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn file_id(_meta: &std::fs::Metadata) -> Option<(u64, u64)> {
    None
}

impl Drop for MappedFile {
    fn drop(&mut self) {
        MAPPED_BYTES.fetch_sub(self.map.len() as u64, Ordering::Relaxed);
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::io::Write;

    fn temp_file(name: &str, data: &[u8]) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("kosha-mmap-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("f");
        std::fs::File::create(&path)
            .unwrap()
            .write_all(data)
            .unwrap();
        path
    }

    #[test]
    fn maps_the_whole_file_and_counts_it() {
        let path = temp_file("whole", b"abcdef");
        let before = mapped_bytes();
        let m = MappedFile::map_published_segment_file(&path).unwrap();
        assert_eq!(m.bytes(), b"abcdef");
        assert!(m.file_id().is_some());
        assert!(mapped_bytes() >= before + 6);
        drop(m);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn a_mapping_survives_the_unlink_and_a_rename_over_its_path() {
        let path = temp_file("unlink", b"original");
        let m = MappedFile::map_published_segment_file(&path).unwrap();
        // Atomic replace (what `atomic_write` does), then unlink.
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, b"replaced-with-longer").unwrap();
        std::fs::rename(&tmp, &path).unwrap();
        assert_eq!(m.bytes(), b"original");
        std::fs::remove_file(&path).unwrap();
        assert_eq!(m.bytes(), b"original");
        drop(m);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn an_empty_file_maps_to_no_bytes() {
        let path = temp_file("empty", b"");
        let m = MappedFile::map_published_segment_file(&path).unwrap();
        assert!(m.is_empty());
        drop(m);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}
