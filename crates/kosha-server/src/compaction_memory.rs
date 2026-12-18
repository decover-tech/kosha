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
//! working set is estimated from the manifest ([`input_estimate`]) and
//! reserved, first come first served:
//! - a group that does not fit beside the groups already running waits, in
//!   arrival order (a pass that releases and re-plans queues behind earlier
//!   waiters);
//! - a group larger than the whole budget is trimmed to the largest prefix
//!   of its inputs that fits. Inputs are in planner order: smallest bytes
//!   first in a capped `full` pass, tombstone-heavy then fewest documents
//!   first in a `tiered` pass (`compaction::select_merge_inputs`);
//! - a group that cannot fit even with two inputs runs its two first inputs
//!   alone: it waits until no other group holds memory and blocks new ones
//!   while it runs (the smallest merge that still makes progress; the
//!   planner would otherwise pick the same group forever). Its estimate is
//!   above the budget, so it may still be OOM-killed: admission makes that
//!   the only merge on the pod, it cannot make the merge smaller.
//!
//! Budget: `KOSHA_COMPACTION_MEMORY_BUDGET_BYTES` when set (`0` turns
//! admission off). Unset, inside a cgroup: the memory limit, minus
//! [`HEADROOM_DIVISOR`] of it, minus the memory the process uses with no
//! group running (resident anonymous memory minus jemalloc's resident but
//! unused pages; re-sampled at every admission; while groups run, use beyond
//! their reservations counts too). Outside a cgroup with no explicit budget
//! admission is off.

use std::collections::{HashMap, VecDeque};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use kosha_core::{FilterColumnKind, FilterStatValue, Footer, Manifest, ManifestEntry, SegmentId};
use kosha_write::MergePlan;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

/// Multipart part buffers one segment upload may hold at once:
/// `MULTIPART_MAX_CONCURRENCY` (32) x the large part size (16 MiB) in
/// `s3_storage.rs`.
pub(crate) const UPLOAD_PART_BUFFER_BYTES: u64 = 32 * 16 * 1024 * 1024;

/// Per vector, beyond its `dim x 4` f32 payload: its
/// `VectorColumn::vectors` entry `(u32, Vec<f32>)` (32 B) and its
/// `doc_vector_entries` entry `(u32, u32, VectorRef)` (16 B), each in a Vec
/// whose capacity is at most twice its length (doubling growth).
pub(crate) const VECTOR_ENTRY_BYTES: u64 = 2 * 32 + 2 * 16;

/// Per `(doc, value)` entry of a string filter column while the writer
/// holds it: `filter_string`'s `(u32, String)` (32 B) at up to 2x Vec
/// capacity. The value's own heap bytes come on top
/// ([`string_value_heap_bytes`]).
const STRING_FILTER_ENTRY_BYTES: u64 = 2 * 32;
/// `(u32, i64)` / `(u32, f64)` (16 B) at up to 2x Vec capacity.
const NUMERIC_FILTER_ENTRY_BYTES: u64 = 2 * 16;
/// Stand-in length of a string filter value whose min/max were not
/// recorded: the footer stats omit strings over
/// `FILTER_STAT_MAX_STRING_BYTES` (64), and `Text` values over
/// `DEFAULT_TEXT_FILTER_IGNORE_ABOVE` (256) are not filter values at all.
const UNRECORDED_STRING_BYTES: u64 = 256;

/// Per merged document, independent of its schema: `seq_remap`
/// (`(SegmentId, u32) -> u32`, 40 B per entry at hashbrown's <= 2.3x
/// capacity, plus the cloned segment-id string), `field_lengths`, doc-store
/// offsets, and the parsed record in flight. Measured (see the
/// `measure_decover_merge_peak` harness, postings spilled at 8 MiB to take
/// them out): 1.4 KB/doc with one long text field and no metadata. 3 KiB is
/// twice that, rounded up.
pub(crate) const PER_DOC_BASE_BYTES: u64 = 3 * 1024;

/// Stand-in for an input with no footer and no known size: the default
/// merged-segment cap, i.e. the largest input the planner would build.
const UNKNOWN_INPUT_BYTES: u64 = kosha_write::compaction::DEFAULT_MAX_MERGED_SEGMENT_BYTES;

/// Headroom kept below the cgroup limit: 1/10, the kernel's default
/// `vm.dirty_background_ratio`. Dirty page cache from writing the merged
/// output (vector.idx, doc_vectors.bin) is charged to the cgroup and stays
/// around that level before writeback catches up. jemalloc pages a finished
/// group freed stay resident for the 10 s decay; the baseline leaves them
/// out (`in_use_bytes`) because the next merge reuses them.
pub(crate) const HEADROOM_DIVISOR: u64 = 10;

/// How often a waiting group re-checks whether the pod is shutting down.
const WAIT_POLL: Duration = Duration::from_secs(1);

/// jemalloc size class of an `n`-byte allocation: 8, then steps of 16 up to
/// 128, then four classes per doubling.
fn size_class(n: u64) -> u64 {
    match n {
        0 => 0,
        1..=8 => 8,
        _ => {
            let step = (n.next_power_of_two() / 8).max(16);
            n.div_ceil(step) * step
        }
    }
}

/// Heap bytes the writer allocates for one string value of a column: the
/// size class of the longer of its average encoded bytes per entry and its
/// recorded min/max lengths.
fn string_value_heap_bytes(
    bytes: u64,
    values: u64,
    min: Option<&FilterStatValue>,
    max: Option<&FilterStatValue>,
) -> u64 {
    let stat_len = |v: Option<&FilterStatValue>| match v {
        Some(FilterStatValue::String(s)) => Some(s.len() as u64),
        _ => None,
    };
    let recorded = match (stat_len(min), stat_len(max)) {
        (Some(a), Some(b)) => a.max(b),
        _ => UNRECORDED_STRING_BYTES,
    };
    size_class(bytes.div_ceil(values.max(1)).max(recorded))
}

/// Bytes the writer holds for one input's filter values, from its footer.
/// Columnar footers (`filter_columns`) give per-column entry counts; a
/// legacy `filters.bin` segment only names its fields (`filter_blooms`), so
/// each field is taken as one value per document of the stats cap's length
/// (64 B). `None` when the footer says neither.
fn filter_bytes(footer: &Footer, docs: u64) -> Option<u64> {
    if let Some(columns) = &footer.filter_columns {
        return Some(
            columns
                .iter()
                .map(|c| match c.kind {
                    FilterColumnKind::String => c.stats.values.saturating_mul(
                        STRING_FILTER_ENTRY_BYTES
                            + string_value_heap_bytes(
                                c.bytes,
                                c.stats.values,
                                c.stats.min.as_ref(),
                                c.stats.max.as_ref(),
                            ),
                    ),
                    FilterColumnKind::Integer | FilterColumnKind::Float => {
                        c.stats.values.saturating_mul(NUMERIC_FILTER_ENTRY_BYTES)
                    }
                })
                .fold(0u64, u64::saturating_add),
        );
    }
    footer.filter_blooms.as_ref().map(|fields| {
        (fields.len() as u64)
            .saturating_mul(docs)
            .saturating_mul(STRING_FILTER_ENTRY_BYTES + size_class(64))
    })
}

/// Peak bytes one live input adds to a merge: one resident f32 copy of each
/// vector plus its entries (what the finalize build holds after #979), the
/// filter values the writer holds until finalize, and the per-document base.
/// Postings are bounded separately by `KOSHA_SEGMENT_BUILD_MEMORY_BYTES`
/// ([`group_fixed_bytes`]). Without a footer, the input's on-disk size
/// stands in for vectors and filters (it includes `doc_vectors.bin` in f32),
/// and without a size either, the default merged-segment cap.
pub(crate) fn input_estimate(
    entry: &ManifestEntry,
    footer: Option<&Footer>,
    on_disk: Option<u64>,
) -> u64 {
    let docs = u64::from(entry.doc_count);
    let unknown = || on_disk.unwrap_or(UNKNOWN_INPUT_BYTES);
    let payload = match footer {
        Some(footer) => {
            let vectors: u64 = footer
                .vector_fields
                .iter()
                .flatten()
                .map(|vf| u64::from(vf.count) * (u64::from(vf.dim) * 4 + VECTOR_ENTRY_BYTES))
                .fold(0, u64::saturating_add);
            vectors.saturating_add(filter_bytes(footer, docs).unwrap_or_else(unknown))
        }
        None => unknown(),
    };
    payload.saturating_add(docs.saturating_mul(PER_DOC_BASE_BYTES))
}

/// Per input document of a clustered merge (G2 phase B), every input:
/// its global sequence in the merged output (`Vec<u32>`, the multi-output
/// RC3 remap) — 4 B — plus the open reader's resident doc index (ids +
/// field lengths, 48 B/doc measured in heap mode by G1/OS2).
pub(crate) const CLUSTERED_PER_INPUT_DOC_BYTES: u64 = 4 + 48;

/// Per live document of an input a clustered merge reads through a sorted
/// view (not sorted under the plan's epoch): a 4 B arena offset, a 4 B
/// doc_seq, the key (at most 65 B: a Single string key's 64-byte prefix
/// and tag; Z-order keys are 8–32 B) and its 4 B permutation slot.
pub(crate) const SORTED_VIEW_PER_DOC_BYTES: u64 = 8 + 65 + 4;

/// Peak bytes of a clustered merge (`PlanKind::Merge`, G2 phase B): one
/// output writer is live at a time, so the writer part is the inputs'
/// writer estimate scaled to one output (`target_bytes` of the inputs'
/// on-disk bytes, never more than all of them), plus per input its reader
/// and remap ([`CLUSTERED_PER_INPUT_DOC_BYTES`]) and, when it is read
/// through a sorted view, its key arena ([`SORTED_VIEW_PER_DOC_BYTES`]).
/// `fixed` (postings budget + upload parts) is added by the caller. This is
/// `outputs_bound` of `kosha_write::clustered_merge`'s contract.
pub(crate) fn outputs_bound(
    manifest: &Manifest,
    plan: &MergePlan,
    live_estimates: &[u64],
    sizes: &HashMap<SegmentId, u64>,
) -> u64 {
    let Some(layout) = plan.layout.as_ref() else {
        return live_estimates.iter().fold(0, |a, b| a.saturating_add(*b));
    };
    let writer_all = live_estimates
        .iter()
        .fold(0u64, |a, b| a.saturating_add(*b));
    let input_bytes = plan
        .inputs
        .iter()
        .map(|e| {
            sizes
                .get(&e.segment_id)
                .copied()
                .or(e.size_bytes)
                .unwrap_or(0)
        })
        .fold(0u64, u64::saturating_add);
    // One output's share of the writer estimate; unknown sizes keep all.
    let writer_one = if input_bytes == 0 || layout.target_bytes >= input_bytes {
        writer_all
    } else {
        ((u128::from(writer_all) * u128::from(layout.target_bytes))
            .div_ceil(u128::from(input_bytes))) as u64
    };
    let readers = plan
        .inputs
        .iter()
        .map(|e| {
            let docs = u64::from(e.doc_count);
            let dead = manifest
                .tombstones
                .get(&e.segment_id)
                .map_or(0, |d| d.len() as u64);
            let sorted = e.level.as_ref().is_some_and(|t| t.epoch == layout.epoch);
            let view = if sorted {
                0
            } else {
                docs.saturating_sub(dead)
                    .saturating_mul(SORTED_VIEW_PER_DOC_BYTES)
            };
            docs.saturating_mul(CLUSTERED_PER_INPUT_DOC_BYTES)
                .saturating_add(view)
        })
        .fold(0u64, u64::saturating_add);
    writer_one.saturating_add(readers)
}

/// Bytes every merge holds whatever its inputs: the postings build budget
/// and the upload part buffers.
pub(crate) fn group_fixed_bytes() -> u64 {
    kosha_segment::segment_build_memory_bytes() as u64 + UPLOAD_PART_BUFFER_BYTES
}

/// `kosha_compaction_memory_*` series (docs/metrics.md).
#[derive(Debug, Clone)]
pub(crate) struct AdmissionMetrics {
    /// Admitted groups by outcome: `immediate`, `waited`, `trimmed`,
    /// `alone` (oversized, run with nothing else).
    admitted: [Counter; 4],
    wait_seconds: Counter<f64, std::sync::atomic::AtomicU64>,
    waiters: Gauge,
    reserved_bytes: Gauge,
    budget_bytes: Gauge,
}

const OUTCOMES: [&str; 4] = ["immediate", "waited", "trimmed", "alone"];

impl AdmissionMetrics {
    pub(crate) fn register(registry: &mut Registry) -> Self {
        let admitted = Family::<Vec<(&'static str, String)>, Counter>::default();
        registry.register(
            "kosha_compaction_memory_admissions",
            "Compaction merge groups admitted by the memory ledger, by outcome: immediate, \
             waited (queued behind other groups), trimmed (cut to the inputs that fit), \
             alone (larger than the budget, run with no other group)",
            admitted.clone(),
        );
        let admitted = OUTCOMES.map(|o| {
            admitted
                .get_or_create(&vec![("outcome", o.to_string())])
                .clone()
        });
        let wait_seconds = Counter::<f64, std::sync::atomic::AtomicU64>::default();
        registry.register(
            "kosha_compaction_memory_wait_seconds",
            "Time compaction merge groups spent queued for memory",
            wait_seconds.clone(),
        );
        let gauge = |registry: &mut Registry, name: &str, help: &str| {
            let g = Gauge::default();
            registry.register(name, help, g.clone());
            g
        };
        let waiters = gauge(
            registry,
            "kosha_compaction_memory_waiters",
            "Compaction merge groups queued for memory now",
        );
        let reserved_bytes = gauge(
            registry,
            "kosha_compaction_memory_reserved_bytes",
            "Estimated peak bytes reserved by running compaction merge groups",
        );
        let budget_bytes = gauge(
            registry,
            "kosha_compaction_memory_budget_bytes",
            "Bytes running compaction merge groups may reserve together at the last admission \
             (0 when admission is off)",
        );
        Self {
            admitted,
            wait_seconds,
            waiters,
            reserved_bytes,
            budget_bytes,
        }
    }

    fn admitted(&self, outcome: Outcome) {
        self.admitted[outcome as usize].inc();
    }

    #[cfg(test)]
    pub(crate) fn admitted_count(&self, outcome: &str) -> u64 {
        let i = OUTCOMES
            .iter()
            .position(|o| *o == outcome)
            .expect("outcome");
        self.admitted[i].get()
    }
}

impl Default for AdmissionMetrics {
    fn default() -> Self {
        Self::register(&mut Registry::default())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Immediate = 0,
    Waited = 1,
    Trimmed = 2,
    Alone = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BudgetSource {
    Disabled,
    Fixed(u64),
    /// The cgroup memory limit.
    Cgroup(u64),
}

#[derive(Debug, Default)]
struct Ledger {
    reserved: u64,
    holders: usize,
    /// A group larger than the budget is running; nothing else starts.
    exclusive: bool,
    /// Resident bytes sampled when no group last held memory.
    idle_resident: Option<u64>,
    /// Arrival order of waiting groups (tickets).
    queue: VecDeque<u64>,
    next_ticket: u64,
}

/// Pod-wide compaction memory ledger (one per `AppState`).
#[derive(Debug)]
pub(crate) struct CompactionMemory {
    source: Mutex<BudgetSource>,
    ledger: Mutex<Ledger>,
    released: Condvar,
    /// Resident-bytes probe; swapped in tests.
    resident: fn() -> u64,
}

/// Reserved bytes, given back when dropped.
#[derive(Debug)]
pub(crate) struct MemoryReservation<'a> {
    owner: &'a CompactionMemory,
    metrics: &'a AdmissionMetrics,
    bytes: u64,
    exclusive: bool,
    /// The budget it was admitted against (`u64::MAX` when admission is off).
    budget: u64,
}

impl Drop for MemoryReservation<'_> {
    fn drop(&mut self) {
        let mut ledger = self.owner.ledger.lock().unwrap();
        ledger.reserved = ledger.reserved.saturating_sub(self.bytes);
        ledger.holders = ledger.holders.saturating_sub(1);
        if self.exclusive {
            ledger.exclusive = false;
        }
        self.metrics.reserved_bytes.set(ledger.reserved as i64);
        drop(ledger);
        self.owner.released.notify_all();
    }
}

impl MemoryReservation<'_> {
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    pub(crate) fn budget(&self) -> u64 {
        self.budget
    }
}

/// What admission decided for one planned group.
#[derive(Debug)]
pub(crate) enum GroupAdmission<'a> {
    /// Run the (possibly trimmed) plan; `None` when admission is off or the
    /// group reads nothing.
    Admitted(Option<MemoryReservation<'a>>),
    /// The pod started draining while the group waited.
    Draining,
}

/// Memory the process is using now: its resident anonymous set minus the
/// pages jemalloc holds resident but unused (`resident - active`: dirty
/// pages a finished merge freed, kept until the 10 s decay, which the next
/// merge's allocations reuse). Without counting them out, the budget right
/// after a merge would count that merge's peak a second time. Where the
/// process set is not reported (macOS), jemalloc `active`.
fn in_use_bytes() -> u64 {
    let stats = crate::memory::stats();
    let unused = stats.allocator_resident.saturating_sub(stats.active);
    if stats.process_resident_anon > 0 {
        stats.process_resident_anon.saturating_sub(unused)
    } else {
        stats.active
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
                "compaction memory admission: budget = cgroup limit {l} B minus 1/{HEADROOM_DIVISOR} \
                 headroom minus memory in use"
            ),
        };
        println!("{line}");
        Self::with_source(source, in_use_bytes)
    }

    fn with_source(source: BudgetSource, resident: fn() -> u64) -> Self {
        Self {
            source: Mutex::new(source),
            ledger: Mutex::new(Ledger::default()),
            released: Condvar::new(),
            resident,
        }
    }

    /// A ledger with a fixed budget (`None` = off), for tests.
    #[cfg(test)]
    pub(crate) fn fixed(budget: Option<u64>) -> Self {
        Self::with_source(
            budget.map_or(BudgetSource::Disabled, BudgetSource::Fixed),
            || 0,
        )
    }

    #[cfg(test)]
    pub(crate) fn set_fixed_budget(&self, budget: Option<u64>) {
        *self.source.lock().unwrap() = budget.map_or(BudgetSource::Disabled, BudgetSource::Fixed);
    }

    /// instr: bytes reserved by running merge groups now (the peak sampler).
    pub(crate) fn reserved_now(&self) -> u64 {
        self.ledger.lock().unwrap().reserved
    }

    #[cfg(test)]
    pub(crate) fn reserved(&self) -> u64 {
        self.ledger.lock().unwrap().reserved
    }

    /// Hold `bytes` as if another group ran, for tests.
    #[cfg(test)]
    pub(crate) fn hold_for_test<'a>(
        &'a self,
        bytes: u64,
        metrics: &'a AdmissionMetrics,
    ) -> MemoryReservation<'a> {
        self.reserve(bytes, false, metrics, &|| false).unwrap().0
    }

    #[cfg(test)]
    fn waiters(&self) -> usize {
        self.ledger.lock().unwrap().queue.len()
    }

    /// Bytes groups may reserve together. Re-samples in-use memory every
    /// call: with no group running it is the idle baseline; with groups
    /// running, `in_use - reserved` above that baseline (another component
    /// growing) raises it too. Blind spot: while running groups are still
    /// below their reservation, their unused share hides the same amount
    /// of growth elsewhere until they reach their peak.
    fn budget_locked(&self, ledger: &mut Ledger) -> Option<u64> {
        match *self.source.lock().unwrap() {
            BudgetSource::Disabled => None,
            BudgetSource::Fixed(b) => Some(b),
            BudgetSource::Cgroup(limit) => {
                let resident = (self.resident)();
                let baseline = if ledger.holders == 0 {
                    ledger.idle_resident = Some(resident);
                    resident
                } else {
                    let others = resident.saturating_sub(ledger.reserved);
                    ledger.idle_resident.map_or(others, |idle| idle.max(others))
                };
                Some(
                    limit
                        .saturating_sub(limit / HEADROOM_DIVISOR)
                        .saturating_sub(baseline),
                )
            }
        }
    }

    pub(crate) fn budget(&self) -> Option<u64> {
        let mut ledger = self.ledger.lock().unwrap();
        self.budget_locked(&mut ledger)
    }

    /// Reserve `bytes` in arrival order. A normal reservation is admitted
    /// at the head of the queue when it fits beside the running groups (or
    /// none runs); an `exclusive` one only when no group runs, and it then
    /// keeps every other group out until released. Returns `None` when
    /// `draining()` turns true while waiting. Production goes through
    /// [`Self::admit_group`] -> [`Self::reserve_with`].
    #[cfg(test)]
    fn reserve<'a>(
        &'a self,
        bytes: u64,
        exclusive: bool,
        metrics: &'a AdmissionMetrics,
        draining: &dyn Fn() -> bool,
    ) -> Option<(MemoryReservation<'a>, bool)> {
        self.reserve_with(bytes, exclusive, None, metrics, draining)
    }

    /// [`Self::reserve`], deciding the first attempt on `first_budget`
    /// (the sample the caller trimmed against) rather than a new one.
    fn reserve_with<'a>(
        &'a self,
        bytes: u64,
        exclusive: bool,
        mut first_budget: Option<Option<u64>>,
        metrics: &'a AdmissionMetrics,
        draining: &dyn Fn() -> bool,
    ) -> Option<(MemoryReservation<'a>, bool)> {
        let mut ledger = self.ledger.lock().unwrap();
        let ticket = ledger.next_ticket;
        ledger.next_ticket += 1;
        ledger.queue.push_back(ticket);
        let started = Instant::now();
        let mut waited = false;
        loop {
            let budget = match first_budget.take() {
                Some(sample) => sample,
                None => self.budget_locked(&mut ledger),
            };
            metrics.budget_bytes.set(budget.unwrap_or(0) as i64);
            let budget = budget.unwrap_or(u64::MAX);
            let head = ledger.queue.front() == Some(&ticket);
            let fits = if exclusive {
                ledger.holders == 0
            } else {
                !ledger.exclusive
                    && (ledger.holders == 0 || ledger.reserved.saturating_add(bytes) <= budget)
            };
            if head && fits {
                ledger.queue.pop_front();
                ledger.reserved = ledger.reserved.saturating_add(bytes);
                ledger.holders += 1;
                ledger.exclusive |= exclusive;
                metrics.reserved_bytes.set(ledger.reserved as i64);
                metrics.waiters.set(ledger.queue.len() as i64);
                if waited {
                    metrics.wait_seconds.inc_by(started.elapsed().as_secs_f64());
                }
                drop(ledger);
                // The next waiter may fit beside this group.
                self.released.notify_all();
                return Some((
                    MemoryReservation {
                        owner: self,
                        metrics,
                        bytes,
                        exclusive,
                        budget,
                    },
                    waited,
                ));
            }
            if draining() {
                ledger.queue.retain(|t| *t != ticket);
                metrics.waiters.set(ledger.queue.len() as i64);
                if waited {
                    metrics.wait_seconds.inc_by(started.elapsed().as_secs_f64());
                }
                drop(ledger);
                self.released.notify_all();
                return None;
            }
            waited = true;
            metrics.waiters.set(ledger.queue.len() as i64);
            ledger = self.released.wait_timeout(ledger, WAIT_POLL).unwrap().0;
        }
    }

    /// Admit one planned group: estimate it, trim it when it is larger than
    /// the whole budget, then reserve in arrival order. Fully deleted inputs
    /// read nothing and are free.
    pub(crate) fn admit_group<'a>(
        &'a self,
        manifest: &Manifest,
        plan: &mut MergePlan,
        sizes: &HashMap<SegmentId, u64>,
        metrics: &'a AdmissionMetrics,
        draining: &dyn Fn() -> bool,
    ) -> GroupAdmission<'a> {
        // One sample decides the trim and the first admission attempt.
        let Some(budget) = self.budget() else {
            return GroupAdmission::Admitted(None);
        };
        let is_dead = |e: &ManifestEntry| {
            kosha_write::is_fully_deleted(e, manifest.tombstones.get(&e.segment_id))
        };
        let live: Vec<u64> = plan
            .inputs
            .iter()
            .filter(|e| !is_dead(e))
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
        // Live and fully deleted inputs are never planned together
        // (`select_merge_inputs`), so truncating by `live` indexes is
        // truncating the plan.
        debug_assert_eq!(live.len(), plan.inputs.len(), "dead inputs in a live plan");
        let fixed = group_fixed_bytes();
        // G2 phase B layout plans are all-or-nothing (`MergePlan::layout`):
        // never trimmed, bulk (phase F/G) jobs included. A trivial move
        // reads nothing; a clustered merge is
        // bounded by one output's writer (`outputs_bound`); an arrival merge
        // is today's single-writer merge. Over the whole budget, the plan
        // runs whole, alone.
        if let Some(layout) = plan.layout.as_ref() {
            use kosha_write::layout_compaction::PlanKind;
            if layout.kind == PlanKind::Move {
                return GroupAdmission::Admitted(None);
            }
            let estimate = fixed.saturating_add(outputs_bound(manifest, plan, &live, sizes));
            let (outcome, exclusive) = if estimate <= budget {
                (Outcome::Immediate, false)
            } else {
                eprintln!(
                    "WARN: compaction: memory admission: a {:?} layout plan of {} inputs needs an \
                     estimated {estimate} B, over the compaction memory budget of {budget} B; \
                     running it whole (layout plans are never trimmed) with no other group",
                    layout.kind,
                    plan.inputs.len()
                );
                (Outcome::Alone, true)
            };
            return match self.reserve_with(
                estimate,
                exclusive,
                Some(Some(budget)),
                metrics,
                draining,
            ) {
                Some((reservation, waited)) => {
                    metrics.admitted(if waited && outcome == Outcome::Immediate {
                        Outcome::Waited
                    } else {
                        outcome
                    });
                    GroupAdmission::Admitted(Some(reservation))
                }
                None => GroupAdmission::Draining,
            };
        }
        let mut estimate = fixed;
        let mut fit = 0;
        for bytes in &live {
            if estimate.saturating_add(*bytes) > budget {
                break;
            }
            estimate += bytes;
            fit += 1;
        }
        let (outcome, exclusive) = if fit == live.len() {
            (Outcome::Immediate, false)
        } else if fit >= 2 {
            plan.inputs.truncate(fit);
            (Outcome::Trimmed, false)
        } else {
            // Fewer than two inputs fit: run the smallest merge that still
            // makes progress (two inputs, or the lone tombstone rewrite it
            // was planned as) with no other group beside it.
            let keep = live.len().min(2);
            plan.inputs.truncate(keep);
            estimate = live[..keep].iter().fold(fixed, |a, b| a.saturating_add(*b));
            eprintln!(
                "WARN: compaction: memory admission: the smallest merge of this group needs an \
                 estimated {estimate} B, over the compaction memory budget of {budget} B; \
                 running {keep} input(s) with no other group"
            );
            (Outcome::Alone, true)
        };
        match self.reserve_with(estimate, exclusive, Some(Some(budget)), metrics, draining) {
            Some((reservation, waited)) => {
                metrics.admitted(if waited && outcome == Outcome::Immediate {
                    Outcome::Waited
                } else {
                    outcome
                });
                GroupAdmission::Admitted(Some(reservation))
            }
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
    use kosha_core::{FilterColumnMeta, FilterColumnStats};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    fn reserve<'a>(
        ledger: &'a CompactionMemory,
        m: &'a AdmissionMetrics,
        bytes: u64,
    ) -> MemoryReservation<'a> {
        ledger.reserve(bytes, false, m, &|| false).unwrap().0
    }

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
    fn size_classes_match_jemalloc() {
        let got: Vec<u64> = [0, 1, 8, 9, 17, 100, 129, 200, 257, 300, 1000]
            .map(size_class)
            .to_vec();
        assert_eq!(got, [0, 8, 8, 16, 32, 112, 160, 224, 320, 320, 1024]);
    }

    fn footer_json(extra: serde_json::Value) -> Footer {
        let mut base = serde_json::json!({
            "segment_id": "s", "doc_count": 1000, "total_field_length": 0,
            "avg_field_length": 0.0, "bm25_params": {"k1": 1.2, "b": 0.75},
            "created_at": "", "filter_blooms": null, "term_bloom": null, "format_version": 1
        });
        base.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(base).expect("footer")
    }

    #[test]
    fn estimate_counts_vectors_filters_and_the_per_doc_base() {
        let entry = ManifestEntry::new(SegmentId("s".into()), 1_000);
        let mut footer = footer_json(serde_json::json!({
            "vector_fields": [{"name": "emb", "dim": 1536, "count": 1000, "slot": 0}]
        }));
        let column = |kind, values, bytes, min: &str, max: &str| FilterColumnMeta {
            name: "f".into(),
            kind,
            id: 0,
            bytes,
            pack_offset: None,
            stats: FilterColumnStats {
                values,
                min: Some(FilterStatValue::String(min.into())),
                max: Some(FilterStatValue::String(max.into())),
                ..Default::default()
            },
        };
        footer.filter_columns = Some(vec![
            // Low cardinality: "false" x 1000 -> 8-byte class.
            column(FilterColumnKind::String, 1_000, 1_100, "false", "false"),
            // 32-char ids: 48 B encoded per entry -> 48-byte class.
            column(
                FilterColumnKind::String,
                1_000,
                48_000,
                &"a".repeat(32),
                &"b".repeat(32),
            ),
            column(FilterColumnKind::Integer, 1_000, 8_000, "", ""),
        ]);
        let vectors = 1_000 * (1536 * 4 + VECTOR_ENTRY_BYTES);
        let filters = 1_000 * (64 + 8) + 1_000 * (64 + 48) + 1_000 * 32;
        assert_eq!(
            input_estimate(&entry, Some(&footer), Some(1)),
            vectors + filters + 1_000 * PER_DOC_BASE_BYTES
        );
        // Legacy filters.bin: one 64-byte value per named field per doc.
        footer.filter_columns = None;
        footer.filter_blooms = Some(HashMap::from([
            ("a".to_string(), kosha_core::BloomFilter::build(["x"])),
            ("b".to_string(), kosha_core::BloomFilter::build(["y"])),
        ]));
        assert_eq!(
            input_estimate(&entry, Some(&footer), Some(1)),
            vectors + 2 * 1_000 * (64 + 64) + 1_000 * PER_DOC_BASE_BYTES
        );
        // Neither: the on-disk size stands in for the filters.
        footer.filter_blooms = None;
        assert_eq!(
            input_estimate(&entry, Some(&footer), Some(7_000_000)),
            vectors + 7_000_000 + 1_000 * PER_DOC_BASE_BYTES
        );
    }

    #[test]
    fn estimate_without_footer_is_conservative() {
        let entry = ManifestEntry::new(SegmentId("s".into()), 1_000);
        assert_eq!(
            input_estimate(&entry, None, Some(10_000_000)),
            10_000_000 + 1_000 * PER_DOC_BASE_BYTES
        );
        assert_eq!(
            input_estimate(&entry, None, None),
            UNKNOWN_INPUT_BYTES + 1_000 * PER_DOC_BASE_BYTES
        );
    }

    /// Two reservations whose sum exceeds the budget never coexist: the
    /// second waits until the first is released.
    #[test]
    fn second_group_waits_until_the_first_releases() {
        let ledger = Arc::new(CompactionMemory::fixed(Some(100)));
        let m = Arc::new(AdmissionMetrics::default());
        let first = reserve(&ledger, &m, 70);
        let admitted = Arc::new(AtomicBool::new(false));
        let handle = {
            let (ledger, m, admitted) =
                (Arc::clone(&ledger), Arc::clone(&m), Arc::clone(&admitted));
            std::thread::spawn(move || {
                let (r, waited) = ledger.reserve(70, false, &m, &|| false).unwrap();
                admitted.store(true, Ordering::SeqCst);
                assert!(waited);
                assert_eq!(ledger.reserved(), 70, "never 140 at once");
                drop(r);
            })
        };
        std::thread::sleep(Duration::from_millis(200));
        assert!(!admitted.load(Ordering::SeqCst), "admitted over budget");
        assert_eq!(ledger.waiters(), 1);
        assert_eq!(m.waiters.get(), 1);
        drop(first);
        handle.join().unwrap();
        assert!(admitted.load(Ordering::SeqCst));
        assert_eq!(ledger.reserved(), 0);
        assert!(m.wait_seconds.get() > 0.1);
    }

    /// FIFO: a small group arriving after a waiting large one does not
    /// overtake it, even though it would fit.
    #[test]
    fn admission_is_first_come_first_served() {
        let ledger = Arc::new(CompactionMemory::fixed(Some(100)));
        let m = Arc::new(AdmissionMetrics::default());
        let held = reserve(&ledger, &m, 60);
        let order = Arc::new(Mutex::new(Vec::new()));
        let spawn = |bytes: u64, tag: &'static str| {
            let (ledger, m, order) = (Arc::clone(&ledger), Arc::clone(&m), Arc::clone(&order));
            std::thread::spawn(move || {
                let r = reserve(&ledger, &m, bytes);
                order.lock().unwrap().push(tag);
                std::thread::sleep(Duration::from_millis(50));
                drop(r);
            })
        };
        let big = spawn(80, "big");
        while ledger.waiters() < 1 {
            std::thread::sleep(Duration::from_millis(5));
        }
        let small = spawn(10, "small");
        while ledger.waiters() < 2 {
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(100));
        assert!(order.lock().unwrap().is_empty(), "small overtook the queue");
        drop(held);
        big.join().unwrap();
        small.join().unwrap();
        assert_eq!(*order.lock().unwrap(), ["big", "small"]);
    }

    #[test]
    fn an_exclusive_group_waits_for_an_empty_ledger_and_keeps_others_out() {
        let ledger = Arc::new(CompactionMemory::fixed(Some(100)));
        let m = Arc::new(AdmissionMetrics::default());
        let held = reserve(&ledger, &m, 10);
        let excl_in = Arc::new(AtomicBool::new(false));
        let excl = {
            let (ledger, m, excl_in) = (Arc::clone(&ledger), Arc::clone(&m), Arc::clone(&excl_in));
            std::thread::spawn(move || {
                // Within the budget, so only the exclusive flag keeps others out.
                let (r, _) = ledger.reserve(50, true, &m, &|| false).unwrap();
                excl_in.store(true, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(150));
                drop(r);
            })
        };
        std::thread::sleep(Duration::from_millis(100));
        assert!(!excl_in.load(Ordering::SeqCst), "ran beside another group");
        drop(held);
        while !excl_in.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
        // A tiny group still waits while the oversized one runs.
        let started = Instant::now();
        let r = reserve(&ledger, &m, 1);
        assert!(
            started.elapsed() >= Duration::from_millis(50),
            "{:?}",
            started.elapsed()
        );
        drop(r);
        excl.join().unwrap();
    }

    #[test]
    fn a_waiting_group_gives_up_when_draining() {
        let ledger = CompactionMemory::fixed(Some(100));
        let m = AdmissionMetrics::default();
        let _held = reserve(&ledger, &m, 90);
        assert!(ledger.reserve(20, false, &m, &|| true).is_none());
        assert_eq!(ledger.reserved(), 90);
        assert_eq!(ledger.waiters(), 0, "ticket removed");
    }

    #[test]
    fn disabled_ledger_never_waits() {
        let ledger = CompactionMemory::fixed(None);
        let m = AdmissionMetrics::default();
        let _a = reserve(&ledger, &m, u64::MAX / 2);
        let _b = reserve(&ledger, &m, u64::MAX / 2);
    }

    /// G2 x C3: a layout plan is never trimmed. A clustered merge is
    /// admitted for one output's writer (`outputs_bound`), not every input
    /// in one writer; over the whole budget it runs whole, alone; a trivial
    /// move reserves nothing.
    #[test]
    fn layout_plans_are_bounded_by_one_output_and_never_trimmed() {
        use kosha_write::layout_compaction::{PlanKind, PlanLayout};
        const GB: u64 = 1 << 30;
        let mut manifest = Manifest::empty(1);
        let mut sizes = HashMap::new();
        let inputs: Vec<ManifestEntry> = (0..4)
            .map(|i| {
                let id = SegmentId(format!("s{i}"));
                sizes.insert(id.clone(), GB);
                ManifestEntry::new(id, 1_000)
            })
            .collect();
        manifest.segments = inputs.clone();
        let plan_of = |kind| MergePlan {
            inputs: inputs.clone(),
            layout: Some(PlanLayout {
                kind,
                epoch: 1,
                target_level: 1,
                target_bytes: GB,
                bulk: None,
            }),
        };
        let one = input_estimate(&inputs[0], None, Some(GB));
        let fixed = group_fixed_bytes();
        let m = AdmissionMetrics::default();

        // Fits for one output (a plain plan of the same inputs would trim to 2).
        let ledger = CompactionMemory::fixed(Some(fixed + 2 * one));
        let mut plan = plan_of(PlanKind::Merge);
        let expected = fixed + outputs_bound(&manifest, &plan, &[one; 4], &sizes);
        assert!(expected < fixed + 2 * one, "{expected}");
        assert_eq!(
            expected,
            fixed + one + 4 * 1_000 * (CLUSTERED_PER_INPUT_DOC_BYTES + SORTED_VIEW_PER_DOC_BYTES)
        );
        match ledger.admit_group(&manifest, &mut plan, &sizes, &m, &|| false) {
            GroupAdmission::Admitted(Some(r)) => assert_eq!(r.bytes(), expected),
            _ => panic!("not admitted"),
        }
        assert_eq!(plan.inputs.len(), 4, "a clustered plan was trimmed");
        assert_eq!(m.admitted_count("immediate"), 1);

        // Over the whole budget: whole, alone.
        let ledger = CompactionMemory::fixed(Some(fixed + one / 2));
        for kind in [PlanKind::Merge, PlanKind::Arrival] {
            let mut plan = plan_of(kind);
            match ledger.admit_group(&manifest, &mut plan, &sizes, &m, &|| false) {
                GroupAdmission::Admitted(Some(_)) => {}
                _ => panic!("not admitted"),
            }
            assert_eq!(plan.inputs.len(), 4, "{kind:?} plan was trimmed");
        }
        assert_eq!(m.admitted_count("alone"), 2);
        assert_eq!(m.admitted_count("trimmed"), 0);

        // A trivial move reads nothing.
        let mut plan = plan_of(PlanKind::Move);
        assert!(matches!(
            ledger.admit_group(&manifest, &mut plan, &sizes, &m, &|| false),
            GroupAdmission::Admitted(None)
        ));
        assert_eq!(plan.inputs.len(), 4);

        // The same inputs as a plain merge are trimmed (unchanged C3).
        let ledger = CompactionMemory::fixed(Some(fixed + 2 * one));
        let mut plain = MergePlan::new(inputs.clone());
        assert!(matches!(
            ledger.admit_group(&manifest, &mut plain, &sizes, &m, &|| false),
            GroupAdmission::Admitted(Some(_))
        ));
        assert_eq!(plain.inputs.len(), 2);
    }

    static RESIDENT: AtomicU64 = AtomicU64::new(0);

    /// Cgroup budget: limit - 1/10 headroom - resident. While a group runs,
    /// resident growth beyond its reservation lowers the budget; growth
    /// within it does not.
    #[test]
    fn cgroup_budget_tracks_resident_memory() {
        let ledger = CompactionMemory::with_source(BudgetSource::Cgroup(1_000), || {
            RESIDENT.load(Ordering::SeqCst)
        });
        let m = AdmissionMetrics::default();
        RESIDENT.store(100, Ordering::SeqCst);
        assert_eq!(ledger.budget(), Some(1_000 - 100 - 100));
        let r = reserve(&ledger, &m, 300);
        RESIDENT.store(350, Ordering::SeqCst); // group at 250 of its 300
        assert_eq!(ledger.budget(), Some(800), "idle baseline kept");
        RESIDENT.store(600, Ordering::SeqCst); // something else grew by 200
        assert_eq!(ledger.budget(), Some(900 - 300));
        drop(r);
        RESIDENT.store(150, Ordering::SeqCst);
        assert_eq!(ledger.budget(), Some(750), "re-sampled when idle");
    }
}
