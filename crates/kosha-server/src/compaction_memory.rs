//! Memory admission for compaction merge groups.
//!
//! The scheduler budget (`KOSHA_COMPACTION_MAX_CONCURRENT`) counts jobs, not
//! bytes, and a group's size is capped by input bytes
//! (`KOSHA_COMPACT_MAX_SEGMENT_BYTES`), which tracks memory only loosely
//! (vector docs dominate the merge peak; bytes per doc vary by 1.5x). Nothing
//! compared the merge working set with the pod's memory, so two concurrent
//! jobs, or one large group next to a WAL round, could exceed the cgroup
//! limit and the kernel killed the pod mid-merge.
//!
//! This module is a pod-wide byte ledger. Before a group hydrates, its peak
//! working set is estimated from the manifest (footers' vector counts and
//! dimensions, else the inputs' on-disk bytes) and reserved:
//! - a group whose estimate does not fit next to the groups already running
//!   waits until they release;
//! - a group larger than the whole budget is trimmed to the largest prefix of
//!   its (smallest-first) inputs that fits, so it still makes progress;
//! - a group that cannot fit even with two inputs is refused (the pass fails
//!   with a retryable `memory_budget` error and the scheduler backs off)
//!   instead of running into the OOM killer.
//!
//! The budget is `KOSHA_COMPACTION_MEMORY_BUDGET_BYTES` when set (`0` turns
//! admission off). Unset, it is the container's cgroup memory limit minus the
//! process's live heap sampled while no group holds a reservation (the idle
//! baseline: manifests, footers, caches). Outside a cgroup with no
//! explicit budget admission is off, as before.

use std::collections::HashMap;
use std::sync::{Condvar, Mutex};
use std::time::Duration;

use kosha_core::{Footer, Manifest, ManifestEntry, SegmentId};
use kosha_write::MergePlan;

/// Multipart part buffers one segment upload may hold at once:
/// `MULTIPART_MAX_CONCURRENCY` (32) x the large part size (16 MiB) in
/// `s3_storage.rs`.
pub(crate) const UPLOAD_PART_BUFFER_BYTES: u64 = 32 * 16 * 1024 * 1024;

/// Per merged document, on top of its vectors: remap entries, filter and
/// field-length columns, doc-store offsets and Vec slack. COMPACTION_OOM_RCA
/// put these at 0.3-3 KB/doc; after #979 the measured peak was 8.2 KB/doc at
/// 1536 dimensions (6.1 KB of f32 vector), i.e. 2.1 KB/doc of overhead. 3 KiB
/// keeps the estimate above that measurement.
pub(crate) const PER_DOC_OVERHEAD_BYTES: u64 = 3 * 1024;

/// How often a waiting group re-checks whether the pod is shutting down.
const WAIT_POLL: Duration = Duration::from_secs(1);

/// Peak bytes one live input adds to a merge: one resident f32 copy of each
/// of its vectors (what the finalize build holds after #979) plus the
/// per-document overhead. Without a footer the vector bytes are bounded by
/// the input's on-disk size, which includes `doc_vectors.bin` in f32.
pub(crate) fn input_estimate(
    entry: &ManifestEntry,
    footer: Option<&Footer>,
    on_disk: Option<u64>,
) -> u64 {
    let docs = u64::from(entry.doc_count);
    let vectors = match footer {
        Some(footer) => footer
            .vector_fields
            .iter()
            .flatten()
            .map(|vf| u64::from(vf.count) * u64::from(vf.dim) * 4)
            .sum(),
        None => on_disk.unwrap_or(0),
    };
    vectors.saturating_add(docs.saturating_mul(PER_DOC_OVERHEAD_BYTES))
}

/// Bytes every merge holds whatever its inputs: the postings build budget
/// and the upload part buffers.
pub(crate) fn group_fixed_bytes() -> u64 {
    kosha_segment::segment_build_memory_bytes() as u64 + UPLOAD_PART_BUFFER_BYTES
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BudgetSource {
    Disabled,
    Fixed(u64),
    /// The cgroup memory limit; the budget is this minus the idle baseline.
    Cgroup(u64),
}

#[derive(Debug, Default)]
struct Ledger {
    reserved: u64,
    holders: usize,
    /// Budget computed at the last moment no group held memory.
    idle_budget: Option<u64>,
}

/// Pod-wide compaction memory ledger (one per `AppState`).
#[derive(Debug)]
pub(crate) struct CompactionMemory {
    source: Mutex<BudgetSource>,
    ledger: Mutex<Ledger>,
    released: Condvar,
}

/// Reserved bytes, given back when dropped.
#[derive(Debug)]
pub(crate) struct MemoryReservation<'a> {
    owner: &'a CompactionMemory,
    bytes: u64,
}

impl Drop for MemoryReservation<'_> {
    fn drop(&mut self) {
        let mut ledger = self.owner.ledger.lock().unwrap();
        ledger.reserved = ledger.reserved.saturating_sub(self.bytes);
        ledger.holders = ledger.holders.saturating_sub(1);
        drop(ledger);
        self.owner.released.notify_all();
    }
}

impl MemoryReservation<'_> {
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }
}

/// What admission decided for one planned group.
#[derive(Debug)]
pub(crate) enum GroupAdmission<'a> {
    /// Run the (possibly trimmed) plan; `None` when admission is off or the
    /// group reads nothing.
    Admitted(Option<MemoryReservation<'a>>),
    /// Not even two inputs fit the budget.
    Refused { estimate: u64, budget: u64 },
    /// The pod started draining while the group waited.
    Draining,
}

/// Memory the process holds while no group runs. jemalloc's live
/// `allocated` bytes, not the resident set: pages a finished merge freed
/// stay resident for the decay period (10 s) but are reused by the next
/// merge's allocations, so counting them would shrink the budget right after
/// every group. Falls back to the anonymous resident set where the
/// allocator reports nothing.
fn baseline_bytes() -> u64 {
    let stats = crate::memory::stats();
    if stats.allocated > 0 {
        stats.allocated
    } else {
        stats.process_resident_anon
    }
}

impl CompactionMemory {
    pub(crate) fn from_env() -> Self {
        let raw = std::env::var("KOSHA_COMPACTION_MEMORY_BUDGET_BYTES").ok();
        let source = parse_source(raw.as_deref(), crate::wal_indexer::cgroup_memory_limit());
        let line = match source {
            BudgetSource::Disabled => "compaction memory admission: off".to_string(),
            BudgetSource::Fixed(b) => format!("compaction memory admission: budget {b} B"),
            BudgetSource::Cgroup(l) => format!(
                "compaction memory admission: budget = cgroup limit {l} B minus idle heap"
            ),
        };
        println!("{line}");
        Self::with_source(source)
    }

    fn with_source(source: BudgetSource) -> Self {
        Self {
            source: Mutex::new(source),
            ledger: Mutex::new(Ledger::default()),
            released: Condvar::new(),
        }
    }

    /// A ledger with a fixed budget (`None` = off), for tests.
    #[cfg(test)]
    pub(crate) fn fixed(budget: Option<u64>) -> Self {
        Self::with_source(budget.map_or(BudgetSource::Disabled, BudgetSource::Fixed))
    }

    #[cfg(test)]
    pub(crate) fn set_fixed_budget(&self, budget: Option<u64>) {
        *self.source.lock().unwrap() = budget.map_or(BudgetSource::Disabled, BudgetSource::Fixed);
        self.ledger.lock().unwrap().idle_budget = None;
    }

    #[cfg(test)]
    pub(crate) fn reserved(&self) -> u64 {
        self.ledger.lock().unwrap().reserved
    }

    /// The budget, refreshing the idle baseline when no group holds memory.
    fn budget_locked(&self, ledger: &mut Ledger) -> Option<u64> {
        match *self.source.lock().unwrap() {
            BudgetSource::Disabled => None,
            BudgetSource::Fixed(b) => Some(b),
            BudgetSource::Cgroup(limit) => {
                if ledger.holders == 0 || ledger.idle_budget.is_none() {
                    ledger.idle_budget = Some(limit.saturating_sub(baseline_bytes()));
                }
                ledger.idle_budget
            }
        }
    }

    pub(crate) fn budget(&self) -> Option<u64> {
        let mut ledger = self.ledger.lock().unwrap();
        self.budget_locked(&mut ledger)
    }

    /// Reserve `bytes`, waiting while other groups hold memory and `bytes`
    /// does not fit beside them. A lone group is always admitted (callers
    /// trim to the budget first). Returns `None` when `draining()` turns
    /// true while waiting.
    pub(crate) fn reserve(
        &self,
        bytes: u64,
        draining: &dyn Fn() -> bool,
    ) -> Option<MemoryReservation<'_>> {
        let mut ledger = self.ledger.lock().unwrap();
        loop {
            let budget = self.budget_locked(&mut ledger).unwrap_or(u64::MAX);
            if ledger.holders == 0 || ledger.reserved.saturating_add(bytes) <= budget {
                ledger.reserved = ledger.reserved.saturating_add(bytes);
                ledger.holders += 1;
                return Some(MemoryReservation { owner: self, bytes });
            }
            if draining() {
                return None;
            }
            ledger = self.released.wait_timeout(ledger, WAIT_POLL).unwrap().0;
        }
    }

    /// Admit one planned group: estimate it, trim it to the budget when it
    /// is larger than the whole budget, then reserve (waiting for other
    /// groups if needed). Fully deleted inputs read nothing and are free.
    pub(crate) fn admit_group(
        &self,
        manifest: &Manifest,
        plan: &mut MergePlan,
        sizes: &HashMap<SegmentId, u64>,
        draining: &dyn Fn() -> bool,
    ) -> GroupAdmission<'_> {
        let Some(budget) = self.budget() else {
            return GroupAdmission::Admitted(None);
        };
        let live: Vec<u64> = plan
            .inputs
            .iter()
            .filter(|e| !kosha_write::is_fully_deleted(e, manifest.tombstones.get(&e.segment_id)))
            .map(|e| {
                input_estimate(
                    e,
                    manifest.segment_footers.get(&e.segment_id).map(|f| &**f),
                    sizes.get(&e.segment_id).copied(),
                )
            })
            .collect();
        if live.is_empty() {
            return GroupAdmission::Admitted(None);
        }
        let fixed = group_fixed_bytes();
        let mut estimate = fixed;
        let mut fit = 0;
        for bytes in &live {
            if estimate.saturating_add(*bytes) > budget {
                break;
            }
            estimate += bytes;
            fit += 1;
        }
        if fit < live.len() {
            // Fewer than two inputs is not a merge (a lone input is
            // rewritten only when it was planned alone, as a tombstone
            // rewrite, and then `fit == live.len()` above).
            if fit < 2 {
                let full = live.iter().fold(fixed, |a, b| a.saturating_add(*b));
                let two = live.iter().take(2).fold(fixed, |a, b| a.saturating_add(*b));
                return GroupAdmission::Refused {
                    estimate: two.min(full),
                    budget,
                };
            }
            // Live and fully deleted inputs are never planned together
            // (`select_merge_inputs`), so the plan is all live here.
            plan.inputs.truncate(fit);
        }
        match self.reserve(estimate, draining) {
            Some(r) => GroupAdmission::Admitted(Some(r)),
            None => GroupAdmission::Draining,
        }
    }
}

fn parse_source(raw: Option<&str>, cgroup_limit: Option<u64>) -> BudgetSource {
    match raw.map(str::trim) {
        None | Some("") => cgroup_limit.map_or(BudgetSource::Disabled, BudgetSource::Cgroup),
        Some(v) => match v.parse::<u64>() {
            Ok(0) => BudgetSource::Disabled,
            Ok(n) => BudgetSource::Fixed(n),
            Err(_) => {
                eprintln!(
                    "WARN: KOSHA_COMPACTION_MEMORY_BUDGET_BYTES={v} is not a byte count — \
                     using the cgroup limit"
                );
                cgroup_limit.map_or(BudgetSource::Disabled, BudgetSource::Cgroup)
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    #[test]
    fn source_parsing() {
        assert_eq!(parse_source(None, None), BudgetSource::Disabled);
        assert_eq!(parse_source(None, Some(16)), BudgetSource::Cgroup(16));
        assert_eq!(parse_source(Some("0"), Some(16)), BudgetSource::Disabled);
        assert_eq!(parse_source(Some(" 42 "), None), BudgetSource::Fixed(42));
        assert_eq!(parse_source(Some("x"), Some(16)), BudgetSource::Cgroup(16));
        assert_eq!(parse_source(Some("x"), None), BudgetSource::Disabled);
    }

    #[test]
    fn estimate_uses_footer_vectors_else_disk_bytes() {
        let entry = ManifestEntry::new(SegmentId("s".into()), 1_000);
        assert_eq!(
            input_estimate(&entry, None, Some(10_000_000)),
            10_000_000 + 1_000 * PER_DOC_OVERHEAD_BYTES
        );
        assert_eq!(
            input_estimate(&entry, None, None),
            1_000 * PER_DOC_OVERHEAD_BYTES
        );
    }

    /// Two reservations whose sum exceeds the budget never coexist: the
    /// second waits until the first is released.
    #[test]
    fn second_group_waits_until_the_first_releases() {
        let ledger = Arc::new(CompactionMemory::fixed(Some(100)));
        let first = ledger.reserve(70, &|| false).unwrap();
        let admitted = Arc::new(AtomicBool::new(false));
        let handle = {
            let ledger = Arc::clone(&ledger);
            let admitted = Arc::clone(&admitted);
            std::thread::spawn(move || {
                let r = ledger.reserve(70, &|| false).unwrap();
                admitted.store(true, Ordering::SeqCst);
                assert_eq!(ledger.reserved(), 70, "never 140 at once");
                drop(r);
            })
        };
        std::thread::sleep(Duration::from_millis(200));
        assert!(!admitted.load(Ordering::SeqCst), "admitted over budget");
        assert_eq!(ledger.reserved(), 70);
        drop(first);
        handle.join().unwrap();
        assert!(admitted.load(Ordering::SeqCst));
        assert_eq!(ledger.reserved(), 0);
    }

    #[test]
    fn groups_that_fit_together_run_together_and_a_lone_group_always_runs() {
        let ledger = CompactionMemory::fixed(Some(100));
        let a = ledger.reserve(40, &|| false).unwrap();
        let b = ledger.reserve(60, &|| false).unwrap();
        assert_eq!(ledger.reserved(), 100);
        drop((a, b));
        let lone = ledger.reserve(1_000, &|| false).unwrap();
        assert_eq!(lone.bytes(), 1_000);
    }

    #[test]
    fn a_waiting_group_gives_up_when_draining() {
        let ledger = CompactionMemory::fixed(Some(100));
        let _held = ledger.reserve(90, &|| true).unwrap();
        assert!(ledger.reserve(20, &|| true).is_none());
        assert_eq!(ledger.reserved(), 90);
    }

    #[test]
    fn disabled_ledger_never_waits() {
        let ledger = CompactionMemory::fixed(None);
        let _a = ledger.reserve(u64::MAX / 2, &|| false).unwrap();
        let _b = ledger.reserve(u64::MAX / 2, &|| false).unwrap();
    }
}
