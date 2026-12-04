//! Process memory: the global allocator and what `/metrics` reports about
//! it (#785).
//!
//! The server allocates with jemalloc (see the `#[global_allocator]` in
//! `main.rs`). Under sustained bulk writes glibc malloc kept the memory of
//! freed request bodies, write buffers and flush batches in its per-thread
//! arenas: an ingest pod grew by roughly the size of every row ever written
//! and stayed there when the writes stopped, until a restart. jemalloc
//! returns freed pages to the OS on its decay timer (`dirty_decay_ms`,
//! `muzzy_decay_ms`, 10 s by default). [`enable_background_purge`] turns on
//! its background threads, which run that purge while the process is idle;
//! without them it runs only when some thread allocates.
//!
//! Tuning goes through jemalloc's own environment variable, which this
//! prefixed build reads as `_RJEM_MALLOC_CONF` (for example
//! `_RJEM_MALLOC_CONF=dirty_decay_ms:5000,muzzy_decay_ms:5000`).

/// Allocator and process figures for one `/metrics` scrape. Zero where the
/// platform or allocator does not report one.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MemoryStats {
    /// Bytes the application holds in live allocations.
    pub allocated: u64,
    /// Bytes in pages the allocator has handed out (live allocations plus
    /// their size-class rounding and partly used pages).
    pub active: u64,
    /// Bytes of allocator memory physically resident: `active` plus its
    /// metadata and dirty pages not yet returned to the OS.
    pub allocator_resident: u64,
    /// Bytes the allocator has returned to the OS but keeps mapped (virtual
    /// only; not resident).
    pub retained: u64,
    /// The process's resident set (`VmRSS`), Linux only.
    pub process_resident: u64,
    /// Its anonymous part (`RssAnon`): heap and stacks, not file mappings.
    /// Linux only.
    pub process_resident_anon: u64,
}

/// Start jemalloc's background purge threads, so memory freed by a burst
/// of writes goes back to the OS while the server is idle. Returns a line
/// for the startup log.
pub(crate) fn enable_background_purge() -> String {
    #[cfg(not(target_env = "msvc"))]
    {
        match tikv_jemalloc_ctl::background_thread::write(true) {
            Ok(()) => "allocator: jemalloc, background purge on".to_string(),
            // Not supported on every platform (macOS builds lack it); the
            // decay purge still runs on allocation there.
            Err(e) => format!("allocator: jemalloc, background purge unavailable ({e})"),
        }
    }
    #[cfg(target_env = "msvc")]
    {
        "allocator: system".to_string()
    }
}

/// Read the allocator's and the process's current figures.
pub(crate) fn stats() -> MemoryStats {
    let mut stats = MemoryStats::default();
    #[cfg(not(target_env = "msvc"))]
    {
        use tikv_jemalloc_ctl::{epoch, stats as je};
        // jemalloc caches its statistics; advancing the epoch refreshes them.
        if epoch::advance().is_ok() {
            let read = |r: tikv_jemalloc_ctl::Result<usize>| r.map_or(0, |v| v as u64);
            stats.allocated = read(je::allocated::read());
            stats.active = read(je::active::read());
            stats.allocator_resident = read(je::resident::read());
            stats.retained = read(je::retained::read());
        }
    }
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        let (rss, anon) = parse_proc_status(&status);
        stats.process_resident = rss;
        stats.process_resident_anon = anon;
    }
    stats
}

/// `VmRSS` and `RssAnon` of a `/proc/<pid>/status` file, in bytes.
fn parse_proc_status(status: &str) -> (u64, u64) {
    let field = |name: &str| {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|rest| rest.trim().strip_suffix("kB"))
            .and_then(|kb| kb.trim().parse::<u64>().ok())
            .map_or(0, |kb| kb * 1024)
    };
    (field("VmRSS:"), field("RssAnon:"))
}

/// Bytes this thread has allocated minus bytes it has freed, since it
/// started: what it allocated and still holds, give or take memory that
/// crossed threads. Tests measure what a code path retains with it, immune
/// to what other tests allocate at the same time.
#[cfg(all(test, not(target_env = "msvc")))]
pub(crate) fn thread_net_allocated() -> i64 {
    use tikv_jemalloc_ctl::thread;
    let allocated = thread::allocatedp::read().expect("thread.allocatedp").get();
    let deallocated = thread::deallocatedp::read()
        .expect("thread.deallocatedp")
        .get();
    allocated as i64 - deallocated as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_resident_figures_from_proc_status() {
        let status = "Name:\tkosha-server\nVmHWM:\t 9000 kB\nVmRSS:\t   51200 kB\n\
                      RssAnon:\t   40960 kB\nRssFile:\t   10240 kB\n";
        assert_eq!(parse_proc_status(status), (51200 * 1024, 40960 * 1024));
        assert_eq!(parse_proc_status("Name:\tx\n"), (0, 0));
    }

    /// The allocator's figures see a large live allocation, and the
    /// per-thread counters follow it and its release. (Process-wide figures
    /// move with whatever other tests allocate, so only lower bounds are
    /// checked on them.)
    #[cfg(not(target_env = "msvc"))]
    #[test]
    fn allocator_stats_track_a_large_allocation() {
        let start = thread_net_allocated();
        let block = vec![7u8; 64 << 20];
        let during = stats();
        assert!(during.allocated >= 64 << 20, "{during:?}");
        assert!(during.active >= during.allocated, "{during:?}");
        assert!(during.allocator_resident > 0, "{during:?}");
        assert!(thread_net_allocated() - start >= 64 << 20);
        std::hint::black_box(&block);
        drop(block);
        assert!(thread_net_allocated() - start < 1 << 20);
    }
}
