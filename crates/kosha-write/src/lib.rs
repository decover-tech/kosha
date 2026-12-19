mod clustered_merge;
pub mod compaction;
mod id_index;
pub mod instr;
pub mod layout_bulk;
pub mod layout_compaction;
pub mod object_wal;
pub mod stream_merge;
pub mod wal;
pub mod write_stats;

#[cfg(test)]
mod bulk_tests;

pub use compaction::{
    is_fully_deleted, needs_compaction, plan_merge_group, tombstone_heavy_segments,
    tombstone_ratio, CompactMode, CompactOptions, CompactResult, CompactionPolicy, MergePlan,
    VectorSeeding,
};

use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, Weak};
use std::time::{Duration, Instant};

use kosha_core::gc::CommittedRefs;
use kosha_core::{
    Bm25Params, Document, DocumentId, FilterClause, FilterStore, KoshaError, Manifest,
    ManifestEntry, NamespaceId, SegmentId,
};
use kosha_segment::SegmentWriter;

use compaction::select_merge_inputs;
use id_index::IdIndex;

#[derive(Clone)]
struct NamespaceBuffer {
    documents: Vec<Document>,
    /// `seqs[i]` is the WAL sequence of the write `documents[i]` came from
    /// ([`NOT_IN_WAL`] when it was not written to the WAL). A committed
    /// checkpoint of this writer's WAL stream drops the documents it covers
    /// ([`Indexer::forget_committed_in`]): in split mode (#254) an indexer
    /// commits them, not this writer's flush. As long as `documents`; only
    /// the methods below change either.
    seqs: Vec<u64>,
    /// Set of document ids currently buffered (#703). Lets `apply_indexed`
    /// skip the O(buffer_len) `retain` scan when no incoming id collides with
    /// an already-buffered document (turning O(N^2) large-buffer log ingest
    /// into O(N)).
    doc_ids: HashSet<DocumentId>,
    /// Approximate bytes ([`approx_document_bytes`]) of `documents` currently
    /// held in the buffer: used for both the `KOSHA_FLUSH_BYTES` trigger
    /// (#785) and O(1) `unindexed_usage` / `pending_storage_bytes` accounting.
    approx_bytes: u64,
    /// The lowest WAL sequence of a buffered copy a newer copy of the same
    /// id replaced since a flush last took the buffer ([`NOT_IN_WAL`]:
    /// none). A checkpoint someone else committed may cover that older
    /// copy while the newer one is still buffered: the committed segments
    /// then hold the id, and the flush of the newer copy must tombstone it
    /// ([`Indexer::forget_committed_in`] marks buffered upserts pending).
    oldest_replaced: u64,
    segment_counter: u64,
    segment_prefix: String,
    bm25_params: Bm25Params,
}

/// The [`NamespaceBuffer::seqs`] entry of a document that was not written
/// to the WAL: no checkpoint ever covers it.
const NOT_IN_WAL: u64 = u64::MAX;

/// A segment one of this writer's flushes built, not yet published: the
/// WAL stream its documents came from and `seqs[doc_seq]`, each
/// document's WAL sequence ([`NOT_IN_WAL`] for none).
#[derive(Clone)]
struct UnpublishedFlush {
    segment: SegmentId,
    origin: String,
    seqs: Vec<u64>,
}

/// What a partial replacement patches, looked up under the state lock so
/// the write never needs a copy of the namespace state.
enum MergeBase {
    /// The fields of the newest buffered copy, or of the flushed copy
    /// once [`Indexer::read_flushed_bases`] has read it.
    Buffered(Vec<kosha_core::Field>),
    /// The segment directory and doc seq of the newest live flushed copy.
    Flushed(PathBuf, u32),
    /// No copy: the replacement is a new document.
    Absent,
}

/// What a write that builds its own segment reads from the namespace
/// state, taken under the state lock with its lookups.
struct SegmentParams {
    wal_sequence: u64,
    analysis: kosha_core::AnalysisConfig,
    time_field: String,
    bm25: Bm25Params,
}

impl UnpublishedFlush {
    /// The `doc_seq`s whose writes a checkpoint at `through` covers.
    fn covered(&self, through: u64) -> impl Iterator<Item = u32> + '_ {
        (0u32..)
            .zip(&self.seqs)
            .filter(move |(_, seq)| **seq <= through)
            .map(|(doc_seq, _)| doc_seq)
    }
}

impl NamespaceBuffer {
    /// Append `documents`, all from the write at WAL sequence `seq`.
    fn push_write(&mut self, seq: u64, documents: impl IntoIterator<Item = Document>) {
        for doc in documents {
            self.approx_bytes = self
                .approx_bytes
                .saturating_add(approx_document_bytes(&doc));
            self.doc_ids.insert(doc.id.clone());
            self.documents.push(doc);
        }
        self.seqs.resize(self.documents.len(), seq);
    }

    /// True if any document in `incoming` shares an id with a buffered doc.
    fn has_any_id(&self, incoming: &[Document]) -> bool {
        !self.doc_ids.is_empty() && incoming.iter().any(|doc| self.doc_ids.contains(&doc.id))
    }

    /// Drop the buffered copies of `ids`, which a newer write replaces.
    fn replace_ids(&mut self, ids: &HashSet<&DocumentId>) {
        let mut oldest = self.oldest_replaced;
        self.retain(|doc, seq| {
            let replaced = ids.contains(&doc.id);
            if replaced {
                oldest = oldest.min(seq);
            }
            !replaced
        });
        self.oldest_replaced = oldest;
    }

    /// Keep the documents `keep(document, seq)` accepts.
    fn retain(&mut self, mut keep: impl FnMut(&Document, u64) -> bool) {
        let (mut next, mut kept) = (0, 0);
        let seqs = &mut self.seqs;
        let doc_ids = &mut self.doc_ids;
        let approx_bytes = &mut self.approx_bytes;
        // `Vec::retain` visits every element once, in order.
        self.documents.retain(|doc| {
            let seq = seqs[next];
            next += 1;
            let keep = keep(doc, seq);
            if keep {
                seqs[kept] = seq;
                kept += 1;
            } else {
                doc_ids.remove(&doc.id);
                *approx_bytes = approx_bytes.saturating_sub(approx_document_bytes(doc));
            }
            keep
        });
        seqs.truncate(kept);
        if self.documents.is_empty() {
            self.approx_bytes = 0;
        }
        if doc_ids.len() < self.documents.len() {
            self.rebuild_doc_ids();
        }
    }

    fn rebuild_doc_ids(&mut self) {
        self.doc_ids.clear();
        self.doc_ids.reserve(self.documents.len());
        for doc in &self.documents {
            self.doc_ids.insert(doc.id.clone());
        }
    }

    fn rebuild_metadata(&mut self) {
        self.rebuild_doc_ids();
        self.approx_bytes = self
            .documents
            .iter()
            .map(approx_document_bytes)
            .fold(0u64, u64::saturating_add);
    }

    /// Take every document, last copy of each id winning
    /// ([`dedupe_buffered_last_wins`]), with its sequence and total approximate bytes.
    fn take_all_with_bytes(&mut self) -> (Vec<Document>, Vec<u64>, u64) {
        let approx_bytes = self.approx_bytes;
        self.approx_bytes = 0;
        self.oldest_replaced = NOT_IN_WAL;
        let unique = self.doc_ids.len() == self.documents.len();
        self.doc_ids.clear();
        let docs = std::mem::take(&mut self.documents);
        let seqs = std::mem::take(&mut self.seqs);
        if unique {
            (docs, seqs, approx_bytes)
        } else {
            let (docs, seqs) = dedupe_buffered_last_wins(docs, seqs);
            let bytes = docs
                .iter()
                .map(approx_document_bytes)
                .fold(0u64, u64::saturating_add);
            (docs, seqs, bytes)
        }
    }

    /// Take every document, last copy of each id winning
    /// ([`dedupe_buffered_last_wins`]), with its sequence.
    fn take_all(&mut self) -> (Vec<Document>, Vec<u64>) {
        let (docs, seqs, _) = self.take_all_with_bytes();
        (docs, seqs)
    }

    /// Put documents a failed flush took back ahead of what was buffered
    /// since; a newer buffered copy of an id wins. Documents at or below
    /// `committed_through` ([`NamespaceState::committed_through`]) stay
    /// out: a manifest this writer adopted while they were out of the
    /// buffer holds them.
    fn restore(
        &mut self,
        mut documents: Vec<Document>,
        mut seqs: Vec<u64>,
        committed_through: u64,
    ) {
        let restored_oldest = seqs.iter().copied().min().unwrap_or(NOT_IN_WAL);
        documents.append(&mut self.documents);
        seqs.append(&mut self.seqs);
        let total = documents.len();
        (self.documents, self.seqs) = dedupe_buffered_last_wins(documents, seqs);
        self.rebuild_metadata();
        if self.documents.len() < total {
            // A newer buffered copy replaced a restored one.
            self.oldest_replaced = self.oldest_replaced.min(restored_oldest);
        }
        self.retain(|_, seq| seq > committed_through);
    }
}

/// Mutable per-namespace write state (DESIGN.md §7.1).
#[derive(Clone)]
struct NamespaceState {
    buffer: Option<NamespaceBuffer>,
    manifest: Manifest,
    published_version: u64,
    /// What the control store held at `published_version`, as far as this
    /// writer knows: the base [`Indexer::rebase_onto`] diffs the local
    /// manifest against to find this writer's unpublished delta.
    published_base: PublishedBase,
    /// The bases the snapshots most recently handed out by
    /// [`Indexer::prepare_publication`] would become once committed, keyed
    /// by snapshot version (newest last, a few kept). Promoted by
    /// `acknowledge_manifest`; also how a rebase recognizes a commit of its
    /// own whose reply was lost.
    pending_bases: Vec<(u64, PublishedBase)>,
    /// Tombstoned docs: segment_id → set of doc_seqs
    tombstones: HashMap<SegmentId, HashSet<u32>>,
    /// The doc_seq maps of this writer's unpublished compactions, keyed by
    /// input segment (see [`CompactionRemap`]). Pruned to what a rebase
    /// can still need whenever `published_base` changes
    /// ([`Indexer::prune_compaction_remaps_in`]).
    compaction_remaps: HashMap<SegmentId, CompactionRemap>,
    /// Lazy map of doc_id → flushed (segment, seq) locations.
    /// Built on first `/exists` call; invalidated across replace/compact/restore.
    /// Shared (`Arc`) so a state snapshot does not copy it: it holds every
    /// flushed id of the namespace (#785).
    id_index: Option<Arc<IdIndex>>,
    /// The last id index, set aside when a manifest change (a compaction,
    /// an adopted remote manifest, a restore) made it stale. The next build
    /// starts from it: it drops the segments the manifest no longer lists
    /// and reads the ids of only the segments it has not seen, instead of
    /// re-reading every segment of the namespace. `None` while `id_index`
    /// is set, and on a namespace never indexed (a cold build).
    id_index_base: Option<Arc<IdIndex>>,
    /// True while [`Indexer::ensure_id_index`] holds a set-aside index out
    /// of `id_index_base` to catch it up, so [`Indexer::append_ready`]
    /// still sees one.
    id_index_catching_up: bool,
    /// True once a manifest has been created or restored for this namespace.
    /// Distinguishes "unknown namespace" from "empty namespace".
    known: bool,
    wal_sequence: u64,
    // Only successfully applied native writes from this writer's WAL origin.
    // Replay may advance wal_sequence using another origin; it is not proof.
    native_applied_sequence: u64,
    /// LSNs of writes queued in the WAL whose documents are not in the
    /// buffer yet (#785). `index_documents` releases `writes` while its
    /// group commit is in flight, so concurrent writers share one PUT;
    /// each then applies its documents in LSN order (lowest first, see
    /// [`NamespaceHandle::applied`]), so the buffer agrees with what WAL
    /// replay would rebuild. Anything else that takes `writes` waits for
    /// this to drain first ([`Indexer::lock_writes`]).
    inflight: BTreeSet<u64>,
    flushing_ids: HashSet<DocumentId>,
    /// The documents of the flush round in progress (#255): taken out of
    /// the buffer but not yet in a committed segment, so still part of the
    /// namespace's unindexed tail. Shared with the writer threads, not
    /// copied.
    flushing_docs: Vec<Arc<Vec<Document>>>,
    /// Document count of `flushing_docs` for O(1) `unindexed_usage`.
    flushing_doc_count: usize,
    /// Sum of `approx_document_bytes` over `flushing_docs` for O(1) `unindexed_usage`.
    flushing_approx_bytes: u64,
    /// Bumped whenever the unindexed tail (buffer, flushing documents,
    /// pending deletes) may have changed without a manifest version bump.
    /// With the manifest version and [`Indexer::instance`] it names one
    /// tail state — see [`UnindexedTail::fingerprint`].
    tail_epoch: u64,
    recovered: Vec<(u64, kosha_core::WalRecord)>,
    /// Ids deleted by WAL-recovered records, each with the WAL sequence of
    /// its delete, so a committed checkpoint that covers the delete drops it
    /// ([`Indexer::forget_committed_in`]) instead of tombstoning a later
    /// copy of the id.
    recovered_deletes: HashMap<DocumentId, u64>,
    /// Versioned tombstones recovered from WAL records after the restored
    /// manifest's checkpoint (#948), keyed by doc id with `(wal_seq, tombstone)`.
    recovered_versioned_tombstones: HashMap<DocumentId, (u64, kosha_core::VersionedTombstone)>,
    replay_required: bool,
    /// The checkpoint of this writer's own WAL stream that the manifest it
    /// last adopted (a rebase, a restore) committed, lowered as well as
    /// raised by each adoption (an admin import can go back): in split
    /// mode (#254), an indexer's commit of this writer's records. A write
    /// at or below it is in that manifest, so it is never buffered, put
    /// back by a failed flush, or published again from a flush round that
    /// was writing its segment while the manifest was adopted.
    committed_through: u64,
    /// Segments this writer's flushes built that it has not published,
    /// with each document's WAL position: a rebase onto a manifest that
    /// committed those writes too tombstones these copies
    /// ([`Indexer::rebase_onto`]).
    unpublished_flushes: Vec<UnpublishedFlush>,
    /// True when `buffer` contains at least one document whose id also lives
    /// in a flushed or currently-flushing segment (Phase V.1 buffered upserts).
    /// Cleared when a flush pass tombstones the superseded locations atomically
    /// with the new segment.
    buffered_upserts_pending: bool,
    /// The manifest as last handed to a search, with what it was built
    /// from — see [`Indexer::manifest_shared`].
    shared_manifest: Option<(ManifestStamp, Arc<Manifest>)>,
    /// Every snapshot [`Indexer::manifest_shared`] handed out that may still
    /// be alive. A segment retired while one of these is held stays on
    /// local disk until it is dropped (#239).
    snapshots: Vec<Weak<Manifest>>,
    /// What the control store held at `published_version`: the base
    /// retirement records are computed against (#239).
    committed: CommittedRefs,
    /// `retired_at_ms` for each object a prepared publication retired, so
    /// rebuilding the same candidate (a retried publish) yields the same
    /// bytes for the compare-and-swap.
    retire_stamps: HashMap<(SegmentId, Option<String>), u64>,
    /// Rolling ingest-rate tracker for `KOSHA_ADAPTIVE_FLUSH` (#703).
    rate_window_start: Instant,
    rate_window_docs: usize,
    ingest_rate_ewma: f64,
}

/// A segment (or one deletion generation of a segment) this node's
/// manifest stopped referencing, waiting until no reader can still use its
/// local copy (#239). See [`Indexer::reclaim_local`].
#[derive(Clone)]
struct LocalRetirement {
    namespace: NamespaceId,
    segment_id: SegmentId,
    generation: Option<String>,
    since: Instant,
    /// The manifest version that dropped it. Its files stay until this
    /// node has committed that version: until then the control store still
    /// references the segment, and without S3 this disk is its only copy.
    after_version: u64,
    /// Search snapshots that were alive when it was retired. They may
    /// reference the segment, so it stays until every one is dropped.
    pins: Vec<Weak<Manifest>>,
}

impl LocalRetirement {
    fn same_object(&self, other: &LocalRetirement) -> bool {
        self.namespace == other.namespace
            && self.segment_id == other.segment_id
            && self.generation == other.generation
    }

    fn relative_path(&self) -> String {
        match &self.generation {
            None => format!("{}/{}", self.namespace.0, self.segment_id.0),
            Some(g) => format!(
                "{}/{}/deletes-{g}.roaring",
                self.namespace.0, self.segment_id.0
            ),
        }
    }
}

/// What one [`Indexer::reclaim_local`] pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocalReclaimReport {
    pub segments_removed: usize,
    pub deletion_vectors_removed: usize,
    pub bytes_removed: u64,
    /// Retired objects still waiting: inside the grace window, pinned by a
    /// live snapshot or reader, or a removal failed.
    pub pending: usize,
}

fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// How many prepared-but-unacknowledged publication bases a namespace keeps.
const MAX_PENDING_BASES: usize = 4;

/// Where one input segment of a local compaction went: per input
/// `doc_seq`, the document's *global* sequence in the merge (`u32::MAX`, or
/// past the end: not copied, i.e. already deleted when the merge planned),
/// and the merge's outputs, each covering the contiguous global range from
/// its start (G2 phase B: a clustered merge cuts several outputs; every
/// other merge has one output at start 0, so the global sequence is the
/// output doc_seq, as before). Kept until the compaction is published, so a
/// rebase can carry deletes a competing writer added to the input onto the
/// output holding the document ([`Indexer::rebase_onto`]). 4 bytes per
/// input document, plus one entry per output.
#[derive(Clone)]
struct CompactionRemap {
    /// `(output, first global sequence)`, ascending by start.
    outputs: Arc<Vec<(SegmentId, u32)>>,
    seqs: Arc<Vec<u32>>,
}

impl CompactionRemap {
    /// The output and its doc_seq that input `seq` was copied to.
    fn get(&self, seq: u32) -> Option<(&SegmentId, u32)> {
        let global = self
            .seqs
            .get(seq as usize)
            .copied()
            .filter(|&new| new != u32::MAX)?;
        let at = self.outputs.partition_point(|(_, start)| *start <= global);
        let (output, start) = self.outputs.get(at.checked_sub(1)?)?;
        Some((output, global - start))
    }

    fn targets(&self) -> impl Iterator<Item = &SegmentId> {
        self.outputs.iter().map(|(id, _)| id)
    }
}

/// Segment set and deletes of a published manifest version.
#[derive(Clone, Default)]
struct PublishedBase {
    segments: HashSet<SegmentId>,
    tombstones: HashMap<SegmentId, HashSet<u32>>,
    /// Versioned tombstones at `published_version` (#948), so a rebase can
    /// 3-way merge locally added/cleared tombstones with remote ones.
    versioned_tombstones: std::collections::BTreeMap<String, kosha_core::VersionedTombstone>,
    /// The namespace schema as published (#220), so a rebase can tell a
    /// local, unpublished schema change from the remote's.
    schema: Option<kosha_core::NamespaceSchema>,
    /// The published WAL checkpoint of each origin, so the caller can tell
    /// whether a remote commit indexed WAL records this writer applied but
    /// has not published ([`Indexer::unpublished_wal_overlap`]).
    wal_checkpoints: std::collections::BTreeMap<String, u64>,
}

impl PublishedBase {
    fn of(manifest: &Manifest, tombstones: &HashMap<SegmentId, HashSet<u32>>) -> Self {
        let segments: HashSet<SegmentId> = manifest
            .segments
            .iter()
            .map(|entry| entry.segment_id.clone())
            .collect();
        let tombstones = tombstones
            .iter()
            .filter(|(segment, ids)| segments.contains(*segment) && !ids.is_empty())
            .map(|(segment, ids)| (segment.clone(), ids.clone()))
            .collect();
        let mut wal_checkpoints = manifest.wal_checkpoints.clone();
        if let Some(origin) = &manifest.wal_origin {
            wal_checkpoints.insert(origin.clone(), manifest.wal_checkpoint_for(origin));
        }
        Self {
            segments,
            tombstones,
            versioned_tombstones: manifest.versioned_tombstones.clone(),
            schema: manifest.schema.clone(),
            wal_checkpoints,
        }
    }

    /// Deletes in `current` on `segment` that this base does not have.
    fn new_deletes(
        &self,
        segment: &SegmentId,
        current: &HashMap<SegmentId, HashSet<u32>>,
    ) -> usize {
        let base = self.tombstones.get(segment);
        current.get(segment).map_or(0, |ids| {
            ids.iter()
                .filter(|seq| !base.is_some_and(|base| base.contains(seq)))
                .count()
        })
    }
}

/// The writes a namespace has acknowledged but not yet indexed into a
/// segment of its manifest (#255): what a strong-consistency search scans
/// exhaustively on top of the indexed segments.
///
/// It is relative to one local manifest version, `manifest_version`: the
/// documents and deletes here are exactly what that version is missing.
/// A reader whose own manifest has another version must not combine the
/// two (it would double-count a flush that published in between, or miss
/// one) — it refreshes its manifest and asks again.
///
/// Served by the ingest pod as `GET /internal/namespaces/{ns}/unindexed`.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct UnindexedTail {
    /// Coverage captured under the same lock as the documents/deletes. None
    /// identifies an older writer that cannot prove token coverage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_frontier: Option<std::collections::BTreeMap<String, u64>>,
    /// The local manifest version the tail applies on top of.
    pub manifest_version: u64,
    /// That manifest's `wal_checkpoint`: every WAL record after it is in
    /// the tail (informational; the version is what readers compare).
    #[serde(default)]
    pub wal_checkpoint: u64,
    /// Names this exact tail state (writer process, manifest version and a
    /// tail change counter). Equal fingerprints mean equal tails, so a
    /// reader can keep what it built from one and ask with
    /// `if_none_match` next time.
    #[serde(default)]
    pub fingerprint: String,
    /// The newest unindexed version of each upserted document, oldest
    /// first. Each one supersedes any indexed copy of its id.
    #[serde(default)]
    pub documents: Vec<Document>,
    /// Ids deleted since `manifest_version` whose deletes are not in the
    /// manifest yet (WAL-recovered deletes awaiting replay).
    #[serde(default)]
    pub deleted_ids: Vec<DocumentId>,
    /// The live indexed copies (segment, doc seq) that the documents and
    /// deletes above supersede: treated as deleted by a search over
    /// `manifest_version`, so the newest version wins and deletes apply.
    #[serde(default)]
    pub masked: HashMap<SegmentId, Vec<u32>>,
    /// The reader already has this tail (`known_fingerprint` matched):
    /// documents, deletes and masks are left out.
    #[serde(default)]
    pub not_modified: bool,
    /// The reader asked for a tail relative to another manifest version
    /// than the writer's current one: documents, deletes and masks are left
    /// out, and the reader should refresh its manifest and ask again.
    #[serde(default)]
    pub stale: bool,
    /// Whether `manifest_version` is the version this writer last committed
    /// to, or adopted from, the control store. Stored versions are unique
    /// (compare-and-swap), but a writer's unpublished local version is not:
    /// an indexer can publish a different manifest under the same number.
    /// A reader holding a stored manifest can use this tail only when it is
    /// `true` (see [`Indexer::published_unindexed_tail`]). `None`: an older
    /// writer that does not say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_published: Option<bool>,
}

impl UnindexedTail {
    /// Nothing to scan and nothing to hide.
    pub fn is_empty(&self) -> bool {
        self.documents.is_empty()
            && self.deleted_ids.is_empty()
            && self.masked.values().all(Vec::is_empty)
    }
}

/// Approximate in-memory size of a buffered document, the unit of
/// `KOSHA_MAX_UNINDEXED_BYTES` (#255): its id and every field's name and
/// value, plus a small per-field overhead.
pub fn approx_document_bytes(doc: &Document) -> u64 {
    let fields: usize = doc
        .fields
        .iter()
        .map(|field| field.name.len() + field.value.len() + 8)
        .sum();
    (doc.id.0.len() + fields) as u64
}

/// Default `KOSHA_FLUSH_BYTES` (#785): a namespace buffer is flushed once
/// it holds about this many bytes, whatever its document count, so a bulk
/// load of large (vector) documents cuts bounded segments and bounds the
/// buffer's memory.
pub const DEFAULT_FLUSH_BYTES: u64 = 64 * 1024 * 1024;

/// Default documents per namespace buffer that trigger a flush (the
/// server's `KOSHA_FLUSH_THRESHOLD` default is this value). 10,000 (G2/G3
/// phase F, user decision D7, was 1,000): fewer, larger flush segments;
/// visibility stays bounded by the idle-flush age timer, memory by
/// [`DEFAULT_FLUSH_BYTES`].
pub const DEFAULT_FLUSH_THRESHOLD: usize = 10_000;

/// What [`Indexer::rebase_onto`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RebaseOutcome {
    /// This writer had nothing unpublished: the remote manifest was
    /// installed as is, and there is nothing left to publish.
    Adopted,
    /// The writer's unpublished delta was replayed on top of the remote
    /// manifest; publish the new snapshot against the remote version.
    Rebased,
}

/// What a shared manifest snapshot was built from. Two equal stamps mean
/// the snapshot is still what `publication_snapshot` would build.
///
/// The version covers every publish (flush, rewrite, compaction, restore
/// of a newer manifest). Deletes add tombstones between publishes, which
/// the tombstone counts cover: within one version tombstones only grow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ManifestStamp {
    version: u64,
    segments: usize,
    footers: usize,
    tombstoned_segments: usize,
    tombstones: usize,
    deletion_vectors: usize,
    versioned_tombstones: usize,
}

impl ManifestStamp {
    fn of(state: &NamespaceState) -> Self {
        Self {
            version: state.manifest.version,
            segments: state.manifest.segments.len(),
            footers: state.manifest.segment_footers.len(),
            tombstoned_segments: state.tombstones.len(),
            tombstones: state.tombstones.values().map(HashSet::len).sum(),
            deletion_vectors: state.manifest.deletion_vectors.len(),
            versioned_tombstones: state.manifest.versioned_tombstones.len(),
        }
    }
}

impl NamespaceState {
    fn new() -> Self {
        Self {
            buffer: None,
            manifest: Manifest {
                version: 0,
                segments: Vec::new(),
                segment_footers: Default::default(),
                footer_crc32: Default::default(),
                wal_checkpoint: 0,
                wal_origin: None,
                tombstones: Default::default(),
                deletion_vectors: Default::default(),
                deletion_snapshot: None,
                branch: None,
                schema: None,
                retired: Default::default(),
                shards: None,
                ..Default::default()
            },
            published_version: 0,
            published_base: PublishedBase::default(),
            pending_bases: Vec::new(),
            tombstones: HashMap::new(),
            compaction_remaps: HashMap::new(),
            id_index: None,
            id_index_base: None,
            id_index_catching_up: false,
            known: false,
            wal_sequence: 0,
            native_applied_sequence: 0,
            inflight: BTreeSet::new(),
            flushing_ids: HashSet::new(),
            flushing_docs: Vec::new(),
            flushing_doc_count: 0,
            flushing_approx_bytes: 0,
            tail_epoch: 0,
            recovered: Vec::new(),
            recovered_deletes: HashMap::new(),
            recovered_versioned_tombstones: HashMap::new(),
            replay_required: false,
            committed_through: 0,
            unpublished_flushes: Vec::new(),
            buffered_upserts_pending: false,
            shared_manifest: None,
            snapshots: Vec::new(),
            committed: CommittedRefs::default(),
            retire_stamps: HashMap::new(),
            rate_window_start: Instant::now(),
            rate_window_docs: 0,
            ingest_rate_ewma: 0.0,
        }
    }
}

/// Singleflight coordinator for `flush_namespace` — see its doc comment.
/// `generation` counts completed rounds (a "round" is one leader's full
/// snapshot -> I/O -> commit cycle, possibly repeated in place if `pending`
/// was set partway through); waiters block on `NamespaceHandle::flush_done`
/// until it advances past the value they observed.
struct FlushCoord {
    in_progress: bool,
    pending: bool,
    generation: u64,
    /// Set (alongside bumping `generation`) if the round that just finished
    /// failed, so waiters who piggybacked on it know not to treat it as a
    /// silent success. Cleared at the start of the next round. Kept as an
    /// error ([`KoshaError::replica`]) so a transient object-store failure
    /// ([`KoshaError::StorageUnavailable`]) fails its waiters the same way.
    last_round_error: Option<KoshaError>,
}

impl FlushCoord {
    /// End the running round with `result` and release its waiters' wait
    /// (the caller notifies `flush_done`).
    fn finish_round(&mut self, result: &Result<(), KoshaError>) {
        self.in_progress = false;
        self.pending = false;
        self.generation += 1;
        self.last_round_error = result.as_ref().err().map(KoshaError::replica);
    }
}

/// `(field name, is a late-interaction bag)`: see
/// [`NamespaceHandle::vector_dims`].
type VectorDimKey = (String, bool);
type NamespaceCentroidMetadataReader<'a> = dyn Fn(&str) -> Result<Vec<u8>, KoshaError> + 'a;

/// The dimension a `Vector` field value carries, for the write-time check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VectorValueDim {
    /// A flat vector of this many dimensions.
    Flat(usize),
    /// A late-interaction bag (#205) whose tokens all have this dimension.
    Bag(usize),
    /// A bag whose tokens disagree in dimension, or include an empty one.
    RaggedBag,
}

/// Whether a vector value is shaped as a bag of token vectors (`[[`), or
/// as a flat vector (`[` then anything else); `None` when it does not
/// start with `[`. [`vector_value_dim`] can only return a `Bag` /
/// `RaggedBag` for a bag-shaped value and a `Flat` for a flat-shaped one
/// (JSON whitespace is a subset of what `trim_start` skips).
fn vector_value_is_bag(value: &str) -> Option<bool> {
    let rest = value.trim_start().strip_prefix('[')?;
    Some(rest.trim_start().starts_with('['))
}

/// `None` for an empty vector or a value that is neither a vector nor a
/// bag: nothing indexes those, and they are stored as given.
fn vector_value_dim(value: &str) -> Option<VectorValueDim> {
    if let Ok(v) = serde_json::from_str::<Vec<f32>>(value) {
        return (!v.is_empty()).then_some(VectorValueDim::Flat(v.len()));
    }
    let bag = serde_json::from_str::<Vec<Vec<f32>>>(value).ok()?;
    let dim = bag.first()?.len();
    Some(if dim > 0 && bag.iter().all(|t| t.len() == dim) {
        VectorValueDim::Bag(dim)
    } else {
        VectorValueDim::RaggedBag
    })
}

/// Read a flushed segment's ID index (`kosha_segment::segment_doc_ids`) and
/// compute per-target-shard deletion masks (sharding v2 P3-2).
pub fn route_masks_for_segment_dir(
    segment_dir: &Path,
    doc_count: u32,
    existing_tombstones: Option<&HashSet<u32>>,
    targets: &[u32],
    new_shard_count: u32,
) -> Result<HashMap<u32, kosha_core::split::RoaringBitmap>, KoshaError> {
    let ids = kosha_segment::segment_doc_ids(segment_dir)?;
    Ok(kosha_core::split::compute_route_masks(
        ids.iter().map(|(id, pos)| (id.as_ref(), *pos)),
        doc_count,
        existing_tombstones,
        targets,
        new_shard_count,
    ))
}

/// Extract flat vector field dimensions from a batch of documents, verifying
/// that all documents in the batch agree on each field's dimension (P1-5).
pub fn extract_flat_vector_dims(
    documents: &[Document],
) -> Result<std::collections::BTreeMap<String, u32>, KoshaError> {
    let mut dims = std::collections::BTreeMap::new();
    for doc in documents {
        for f in &doc.fields {
            if f.field_type != kosha_core::FieldType::Vector {
                continue;
            }
            if let Some(VectorValueDim::Flat(dim)) = vector_value_dim(&f.value) {
                let dim_u32 = u32::try_from(dim).map_err(|_| {
                    KoshaError::InvalidQuery(format!(
                        "document '{}': vector field '{}' dimension {dim} overflows u32",
                        doc.id.0, f.name
                    ))
                })?;
                if let Some(&expected) = dims.get(&f.name) {
                    if expected != dim_u32 {
                        return Err(KoshaError::InvalidQuery(format!(
                            "document '{}': vector field '{}' has {dim_u32} dimensions, but \
                             earlier document in batch has {expected}",
                            doc.id.0, f.name
                        )));
                    }
                } else {
                    dims.insert(f.name.clone(), dim_u32);
                }
            }
        }
    }
    Ok(dims)
}

/// What this node holds for a namespace, as [`Indexer::while_quiesced`]
/// reads it.
#[derive(Debug, Clone)]
pub struct LocalNamespace {
    /// The local manifest, including segments not yet published.
    pub manifest: Manifest,
    /// Whether anything here is not in the control store yet: a manifest
    /// version that was never published, buffered or WAL-recovered writes,
    /// or pending deletes.
    pub unpublished: bool,
}

/// Fills a restored manifest's `tombstones` from its `deletion_vectors`
/// ([`Indexer::set_deletes_loader`], #858).
pub type DeletesLoader =
    dyn Fn(&NamespaceId, &mut Manifest) -> Result<(), KoshaError> + Send + Sync;

/// Invoked after a WAL write becomes durable and before it is applied to the
/// memtable / acknowledged to the client (sharding v2 P2-4). Returning
/// `Err(KoshaError::Fenced { .. })` refuses acknowledgement after lease loss.
pub type PostDurableLeaseCheck = dyn Fn(&NamespaceId) -> Result<(), KoshaError> + Send + Sync;

struct NamespaceHandle {
    /// Restored without its deletion data (#858): the first access loads
    /// it, through [`Indexer::set_deletes_loader`].
    deletes_pending: std::sync::atomic::AtomicBool,
    /// One load at a time; concurrent first accesses wait for it.
    deletes_load: Mutex<()>,
    /// After a failed load, implicit accesses wait until then before
    /// retrying, so one failing request does not retry inside itself.
    deletes_retry_at: Mutex<Option<Instant>>,
    mutation: Mutex<()>,
    /// Orders writes to the namespace. `index_documents` holds it only to
    /// validate a batch and queue its WAL record, not across the WAL
    /// commit (#785); every other holder drains in-flight writes first.
    writes: Mutex<()>,
    state: Mutex<NamespaceState>,
    /// Signalled (with `state`) whenever an LSN leaves
    /// [`NamespaceState::inflight`].
    applied: Condvar,
    /// At most one compaction in flight per namespace. Held across merge I/O
    /// while `state` is released (DESIGN.md §7.1).
    compact: Mutex<()>,
    /// Bounded pool of concurrent segment-write "slots" for this namespace —
    /// see `run_one_flush_pass`'s doc comment for the full parallel-flush
    /// design this backs.
    ///
    /// This used to be a plain `Mutex<()>` (`flush_io`) held across the
    /// *entire* `SegmentWriter` I/O for a flush pass while `state` was
    /// released — mirroring `compact` above. That fixed `flush_namespace`
    /// blocking `index_documents`'s cheap bookkeeping behind disk I/O
    /// (issue #176 / PR #177), and PR #178 added singleflight coalescing on
    /// top so N concurrent small `/flush` calls collapse into far fewer
    /// segment writes. Both were validated with synthetic bursts. **Live
    /// production traffic then found the remaining gap**: a real, sustained
    /// (multi-minute, not bursty) ingest from multiple concurrent backend
    /// workers can arrive faster than one writer can drain it to disk, no
    /// matter how well the arrivals are coalesced — coalescing reduces the
    /// *number* of segment-write cycles needed, but a strict single-writer
    /// namespace can still only ever run one of them at a time, so a
    /// sustained-enough arrival rate builds an ever-growing backlog and
    /// every caller queued behind it times out, indefinitely, not just
    /// during a brief burst (755-document real ingest via
    /// `decover-tech/backend`'s shadow-write path: 100% `/flush` timeout for
    /// the full multi-minute duration).
    ///
    /// Widened from exactly-one to a configurable bound
    /// (`Indexer::max_concurrent_flush_writers`) so a flush round with
    /// enough buffered backlog to justify it can drain the namespace's
    /// buffer with multiple `SegmentWriter`s running concurrently, each
    /// writing a distinct segment. Acquiring a permit here is the actual
    /// backstop on how many segment writes run at once; `run_one_flush_pass`
    /// already caps the number of chunks it spawns at this pool's capacity,
    /// so in normal operation a chunk never has to wait on a permit here —
    /// this exists so that bound is enforced structurally, not just by
    /// chunk-count arithmetic that could have a bug.
    writer_slots: WriterSlots,
    /// Coalescing on top of `writer_slots`: even with parallel writers,
    /// still no reason to spin up a brand new round for every tiny
    /// concurrent `/flush` call when one is already running.
    /// `kosha_client.bulk()` calls `/flush` after *every* single `bulk()`
    /// call, so bursty small-batch writes (the shadow-write mirror under
    /// real document-upload traffic, or any real-time ingestion workload)
    /// turn into exactly that pattern. `flush_coord`/`flush_done` implement
    /// a singleflight pattern: while one round is running, later callers
    /// don't start their own — they mark `pending` and wait for the current
    /// leader's guaranteed extra pass (see `flush_namespace`) instead of
    /// each doing a dedicated `SegmentWriter` cycle for their own tiny
    /// batch. A round that picks up a large-enough backlog (because
    /// multiple callers piled up pending work, or because a burst simply
    /// arrived faster than one round could drain it) is exactly where
    /// `writer_slots` kicks in and that one round uses more than one
    /// concurrent writer to drain it.
    flush_coord: Mutex<FlushCoord>,
    flush_done: Condvar,
    /// Dimension of each vector field written to this namespace (#204),
    /// learned lazily from segment footers and the write buffer on the
    /// first write, then from every accepted batch. See
    /// [`Indexer::check_vector_dims`]. Keyed by field and kind: a flat
    /// vector column and a late-interaction bag field (#205, whose
    /// dimension is its tokens') are tracked apart.
    vector_dims: Mutex<Option<HashMap<VectorDimKey, usize>>>,
    /// Distinct field names written to this namespace (#704), learned lazily
    /// from segment footers, schema declarations and the write buffer only
    /// when a `total_fields_limit` is active.
    known_fields: Mutex<Option<HashSet<String>>>,
    /// One id index build at a time per namespace ([`Indexer::ensure_id_index`]):
    /// callers that find the index missing share one fetch and one build,
    /// and the build owns [`NamespaceState::id_index_base`] while it runs.
    /// Taken before `state`, never while holding it; it takes no other
    /// namespace lock.
    id_index_build: Mutex<()>,
    /// One [`Indexer::prepare_append`] at a time per namespace: the first
    /// writes after a restart share one id index build and one vector
    /// dimension scan instead of each starting their own. Taken before any
    /// other namespace lock, and never by anything else.
    append_prep: Mutex<()>,
}

/// Makes the files [`kosha_segment::segment_doc_ids`] reads
/// ([`kosha_segment::DOC_ID_FILES`]) local for segments whose files live in
/// remote storage, before an id index build reads them. The server installs
/// one ([`Indexer::set_doc_id_fetcher`]); without one, segments must already
/// be local. Called with no namespace lock held.
pub trait DocIdFetcher: Send + Sync {
    /// Fetch what `segment_dirs` lack to read their document ids. A
    /// segment with no `doc_store.offsets` (older segments) needs its doc
    /// store instead; a fetcher may fetch that, or leave the segment for
    /// the build to report missing.
    fn fetch_doc_ids(
        &self,
        namespace: &NamespaceId,
        segment_dirs: &[PathBuf],
    ) -> Result<(), KoshaError>;

    /// Keep the id files of every one of `segment_dirs` local until the
    /// returned guard is dropped, those already local included, fetching
    /// what is not ([`Self::fetch_doc_ids`] on the dirs whose ids are not
    /// readable), so a disk cache over its bound cannot evict them between
    /// the fetch (or the readability check) and the read. The default only
    /// fetches.
    fn hold_doc_ids(
        &self,
        namespace: &NamespaceId,
        segment_dirs: &[PathBuf],
    ) -> Result<SegmentHold, KoshaError> {
        let remote: Vec<PathBuf> = segment_dirs
            .iter()
            .filter(|dir| !kosha_segment::doc_ids_readable(dir))
            .cloned()
            .collect();
        if !remote.is_empty() {
            self.fetch_doc_ids(namespace, &remote)?;
        }
        Ok(Box::new(()))
    }
}

/// Makes one remote segment local and keeps it local while a write reads
/// it: the segment-by-segment counterpart of making every segment local
/// before the write, which a namespace larger than the node's disk cache
/// could never finish (the cache evicted the first segments to fit the
/// last, and the write failed on them). The server installs one
/// ([`Indexer::set_segment_fetcher`]); without one, segments must already
/// be local.
pub trait SegmentFetcher: Send + Sync {
    /// Make `segment_dir` readable (its vector indexes excepted: no write
    /// path reads them) and keep it in place until the returned guard is
    /// dropped. `Err(KoshaError::SegmentNotFound)` when it cannot be
    /// fetched.
    fn hold_segment(
        &self,
        namespace: &NamespaceId,
        segment_dir: &Path,
    ) -> Result<SegmentHold, KoshaError>;

    /// Make the stored records (vectors included) of `doc_seqs` in each
    /// listed segment readable and keep them in place until the returned
    /// guard is dropped: what a partial replacement merges onto. Called
    /// with no namespace lock held, so a fetch here stalls no other write.
    /// The default holds each whole segment ([`Self::hold_segment`]); the
    /// server fetches only the documents' byte ranges.
    fn hold_documents(
        &self,
        namespace: &NamespaceId,
        segments: &[(PathBuf, Vec<u32>)],
    ) -> Result<SegmentHold, KoshaError> {
        let held = segments
            .iter()
            .map(|(dir, _)| self.hold_segment(namespace, dir))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Box::new(held))
    }

    /// Hold `segment_dir` in place, but only if every file a delete by
    /// filter reads is already local: never fetches. `None` when it is not
    /// (the caller then fetches it with no namespace lock held). The
    /// default says not local, which is always safe.
    fn hold_segment_if_local(
        &self,
        _namespace: &NamespaceId,
        _segment_dir: &Path,
    ) -> Option<SegmentHold> {
        None
    }
}

/// Attempts a partial replacement makes to find each document it merges
/// onto already held when it takes the namespace's write locks
/// ([`Indexer::prefetch_merge_bases`]). Each attempt fetches, unlocked,
/// what the last one found moved (a concurrent flush, compaction or rebase
/// between the lookup and the locks); past this many it gives up with a
/// retryable `SegmentNotFound` rather than fetch under the locks.
const MERGE_BASE_ATTEMPTS: u32 = 4;

/// The merge bases a partial replacement fetched and holds, with no
/// namespace lock held ([`Indexer::prefetch_merge_bases`]): each
/// `(segment dir, doc_seq)` it covers stays readable until this drops.
#[derive(Default)]
struct HeldBases {
    covered: HashSet<(PathBuf, u32)>,
    _holds: Vec<SegmentHold>,
}

/// The stored records of documents a conditional write fetched and holds
/// before its lock ([`Indexer::hold_latest_documents`]), readable until
/// this drops.
#[derive(Default)]
pub struct HeldDocuments(HeldBases);

/// Attempts a delete by filter makes, under `writes` + `mutation`, to find
/// every segment of the namespace scanned before it gives up (retryably,
/// `SegmentNotFound`). An attempt fails when a compaction or rebase
/// retired a segment it was reading, or brought a segment that is not
/// local, which it scans after letting go of the locks
/// ([`Indexer::delete_by_query_measured`]).
const DELETE_SCAN_ATTEMPTS: u32 = 3;

/// Segments whose id files an id index build fetches and holds local at
/// once ([`DocIdFetcher::hold_doc_ids`]): bounds what the build adds to the
/// disk cache to this many segments' `doc_store.offsets`.
const ID_READ_BATCH_SEGMENTS: usize = 32;

/// One segment of a delete by filter's snapshot
/// ([`Indexer::delete_by_query_measured`]), read after `state` is released.
struct DeleteCandidate {
    segment_id: SegmentId,
    time_bounds: Option<[i64; 2]>,
    /// G3: the declared clustering-key bounds (`ManifestEntry::key_bounds`),
    /// which rule a segment out before its footer is read.
    key_bounds: Option<Vec<kosha_core::KeyColumnBounds>>,
    dir: PathBuf,
    footer: Option<Arc<kosha_core::Footer>>,
}

/// A delete by filter's result for one segment
/// ([`Indexer::delete_by_query_measured`]), kept across its attempts while
/// the segment is in the manifest. A segment's documents never change, so
/// neither does the result: it lists every match, dead or alive, and the
/// apply drops those tombstoned by then (under `state`). Scanned with no
/// namespace lock held, a result was otherwise stale as soon as a
/// concurrent write tombstoned anything in the segment.
struct SegmentScan {
    /// `None` when the segment's time bounds or column stats rule the
    /// filter out (pruned, never opened).
    result: Option<SegmentMatches>,
}

/// Every document of one segment a delete by filter matches, tombstoned
/// or not: `(doc_seq, id, stored bytes)`.
struct SegmentMatches {
    docs: Vec<(u32, DocumentId, u64)>,
}

/// How [`Indexer::scan_delete_candidate`] gets the segment's files.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ScanFetch {
    /// Fetch what is not local (no namespace lock held).
    Fetch,
    /// Read only if already local ([`SegmentFetcher::hold_segment_if_local`]);
    /// under the namespace's write locks.
    LocalOnly,
}

/// What [`SegmentFetcher::hold_segment`] returns: the segment stays local
/// until this is dropped.
pub type SegmentHold = Box<dyn Send>;

/// An `index_documents` write queued in the WAL whose documents are not
/// applied yet (#785): its LSN in [`NamespaceState::inflight`], removed (and
/// the next writer woken) when this is dropped.
struct InflightWrite<'a> {
    handle: &'a NamespaceHandle,
    lsn: u64,
}

impl Drop for InflightWrite<'_> {
    fn drop(&mut self) {
        let mut state = self
            .handle
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.inflight.remove(&self.lsn);
        drop(state);
        self.handle.applied.notify_all();
    }
}

/// Bounded counting semaphore backing `NamespaceHandle::writer_slots`. Not a
/// general-purpose primitive — small and specific to bounding concurrent
/// `SegmentWriter`s for one namespace's flush round.
struct WriterSlots {
    available: Mutex<usize>,
    released: Condvar,
    capacity: usize,
}

impl WriterSlots {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            available: Mutex::new(capacity.max(1)),
            released: Condvar::new(),
        }
    }

    fn acquire(&self) -> WriterSlotGuard<'_> {
        let mut avail = self.available.lock().unwrap();
        while *avail == 0 {
            avail = self.released.wait(avail).unwrap();
        }
        *avail -= 1;
        WriterSlotGuard { slots: self }
    }
}

struct WriterSlotGuard<'a> {
    slots: &'a WriterSlots,
}

impl Drop for WriterSlotGuard<'_> {
    fn drop(&mut self) {
        let mut avail = self.slots.available.lock().unwrap();
        *avail += 1;
        self.slots.released.notify_one();
    }
}

/// Result of one whole-segment retention sweep (#708).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetentionExpiryOutcome {
    pub segments_dropped: usize,
    pub dropped_ids: Vec<SegmentId>,
    pub oldest_retained_ms: Option<i64>,
    pub cutoff_ms: i64,
}

/// What [`Indexer::delete_by_query_measured`] deleted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeleteOutcome {
    /// Documents newly tombstoned.
    pub documents: usize,
    /// Their records' bytes in `doc_store.bin`, as stored (compressed when
    /// the segment's doc store is). Zero for documents in legacy segments
    /// written before `doc_store.offsets`.
    pub stored_bytes: u64,
    /// Segments never opened because their footer's column stats prove no
    /// document can match the filter (#702).
    pub segments_pruned: usize,
}

/// Server-wide fallback cap on distinct field names per namespace when a
/// namespace's schema does not declare `total_fields_limit` (#704).
/// `0` or unset means unlimited.
fn default_total_fields_limit_from_env() -> Option<u32> {
    match std::env::var("KOSHA_DEFAULT_TOTAL_FIELDS_LIMIT") {
        Ok(v) => {
            let trimmed = v.trim();
            if trimmed.is_empty() || trimmed == "0" {
                return None;
            }
            match trimmed.parse::<u32>() {
                Ok(n) if n > 0 => Some(n),
                _ => {
                    eprintln!(
                        "WARN: KOSHA_DEFAULT_TOTAL_FIELDS_LIMIT={trimmed} not valid (expected non-negative integer); leaving unlimited"
                    );
                    None
                }
            }
        }
        Err(_) => None,
    }
}

/// Default ceiling for `KOSHA_ADAPTIVE_FLUSH_MAX_DOCS` (#703).
pub const DEFAULT_ADAPTIVE_FLUSH_MAX_DOCS: usize = 50_000;

/// Default retention window for versioned delete tombstones
/// (`KOSHA_VERSIONED_TOMBSTONE_GRACE`, #948): 7 days. Tombstones older than
/// this are pruned during compaction.
pub const DEFAULT_VERSIONED_TOMBSTONE_GRACE_SECS: u64 = 7 * 24 * 3600;

fn parse_duration_grace(raw: &str) -> Option<Duration> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(secs) = s.parse::<u64>() {
        return Some(Duration::from_secs(secs));
    }
    let (num, mult_ms): (&str, u64) = if let Some(n) = s.strip_suffix("ms") {
        (n, 1)
    } else if let Some(n) = s.strip_suffix('s') {
        (n, 1_000)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60_000)
    } else if let Some(n) = s.strip_suffix('h') {
        (n, 3_600_000)
    } else {
        (s.strip_suffix('d')?, 86_400_000)
    };
    let n: u64 = num.trim().parse().ok()?;
    Some(Duration::from_millis(n.checked_mul(mult_ms)?))
}

fn versioned_tombstone_grace_from_env() -> Duration {
    let default = Duration::from_secs(DEFAULT_VERSIONED_TOMBSTONE_GRACE_SECS);
    match std::env::var("KOSHA_VERSIONED_TOMBSTONE_GRACE") {
        Ok(v) if !v.trim().is_empty() => parse_duration_grace(&v).unwrap_or_else(|| {
            eprintln!(
                "WARN: invalid KOSHA_VERSIONED_TOMBSTONE_GRACE={v:?}, using default {}s",
                DEFAULT_VERSIONED_TOMBSTONE_GRACE_SECS
            );
            default
        }),
        _ => default,
    }
}

fn merge_versioned_tombstone(
    map: &mut std::collections::BTreeMap<String, kosha_core::VersionedTombstone>,
    id: &str,
    incoming: kosha_core::VersionedTombstone,
) -> bool {
    if let Some(existing) = map.get(id) {
        if existing.field == incoming.field {
            if let Some(ord) =
                kosha_core::compare_condition_values(&existing.version, &incoming.version)
            {
                if ord == std::cmp::Ordering::Greater {
                    return false;
                }
                if ord == std::cmp::Ordering::Equal
                    && existing.deleted_at_ms >= incoming.deleted_at_ms
                {
                    return false;
                }
            }
        }
    }
    map.insert(id.to_owned(), incoming);
    true
}

fn prune_expired_versioned_tombstones_in(
    map: &mut std::collections::BTreeMap<String, kosha_core::VersionedTombstone>,
    now_ms: u64,
    grace: Duration,
) -> usize {
    let grace_ms = u64::try_from(grace.as_millis()).unwrap_or(u64::MAX);
    let before = map.len();
    map.retain(|_, tomb| now_ms.saturating_sub(tomb.deleted_at_ms) < grace_ms);
    before - map.len()
}

fn has_expired_versioned_tombstones_in(
    map: &std::collections::BTreeMap<String, kosha_core::VersionedTombstone>,
    now_ms: u64,
    grace: Duration,
) -> bool {
    let grace_ms = u64::try_from(grace.as_millis()).unwrap_or(u64::MAX);
    map.values()
        .any(|tomb| now_ms.saturating_sub(tomb.deleted_at_ms) >= grace_ms)
}

fn merge_versioned_tombstones_three_way(
    base: &std::collections::BTreeMap<String, kosha_core::VersionedTombstone>,
    local: &std::collections::BTreeMap<String, kosha_core::VersionedTombstone>,
    remote: &std::collections::BTreeMap<String, kosha_core::VersionedTombstone>,
) -> std::collections::BTreeMap<String, kosha_core::VersionedTombstone> {
    let mut merged = std::collections::BTreeMap::new();
    let keys: HashSet<&String> = local.keys().chain(remote.keys()).collect();
    for key in keys {
        match (local.get(key), remote.get(key), base.get(key)) {
            (Some(l), Some(r), _) => {
                merged.insert(key.clone(), r.clone());
                merge_versioned_tombstone(&mut merged, key, l.clone());
            }
            (Some(l), None, Some(b)) => {
                // Remote removed/expired it; keep only if local updated it.
                if l != b {
                    merged.insert(key.clone(), l.clone());
                }
            }
            (Some(l), None, None) => {
                merged.insert(key.clone(), l.clone());
            }
            (None, Some(r), Some(b)) => {
                // Local removed/expired it; keep only if remote updated it.
                if r != b {
                    merged.insert(key.clone(), r.clone());
                }
            }
            (None, Some(r), None) => {
                merged.insert(key.clone(), r.clone());
            }
            (None, None, _) => {}
        }
    }
    merged
}

fn adaptive_flush_from_env() -> bool {
    matches!(
        std::env::var("KOSHA_ADAPTIVE_FLUSH")
            .ok()
            .as_deref()
            .map(str::trim),
        Some("1" | "true" | "TRUE" | "on" | "ON")
    )
}

fn adaptive_flush_max_docs_from_env() -> usize {
    std::env::var("KOSHA_ADAPTIVE_FLUSH_MAX_DOCS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_ADAPTIVE_FLUSH_MAX_DOCS)
}

/// Thread-safe indexer with per-namespace isolation (DESIGN.md §7.1).
///
/// Request handlers share one `Indexer` without a process-wide mutex: each
/// namespace serializes its own mutations via [`NamespaceHandle::state`].
pub struct Indexer {
    data_dir: PathBuf,
    flush_threshold: usize,
    /// A write that leaves this many approximate bytes buffered (since the
    /// last flush) triggers a flush, whatever the document count
    /// (`KOSHA_FLUSH_BYTES`, #785). `0` disables the byte trigger.
    flush_bytes: u64,
    bm25_params: Bm25Params,
    /// Write-Ahead Log for durability (single or striped across namespaces, Phase V.2)
    wal: crate::wal::StripedWalWriter,
    /// Whether WAL is enabled
    wal_enabled: bool,
    namespaces: RwLock<HashMap<NamespaceId, Arc<NamespaceHandle>>>,
    compaction_policy: CompactionPolicy,
    /// Upper bound on concurrent `SegmentWriter`s for one namespace's flush
    /// round (see `NamespaceHandle::writer_slots` / `run_one_flush_pass`).
    /// 1 reproduces the pre-parallel single-writer-per-namespace behavior.
    max_concurrent_flush_writers: usize,
    /// A flush round only splits its buffered snapshot across more than one
    /// concurrent writer once there's at least this many documents *per*
    /// writer to hand out — keeps light bursts (a handful of buffered docs,
    /// the common case) on the cheap single-writer path instead of paying
    /// thread-spawn overhead for work too small to benefit from it.
    min_docs_per_flush_writer: usize,
    /// Segment builds running at once across every namespace of this
    /// process, on top of each namespace's `writer_slots`
    /// ([`Self::with_max_concurrent_segment_builds`]). `None`: no bound
    /// beyond the per-namespace one.
    segment_builds: Option<WriterSlots>,
    /// Segments and deletion generations retired from this node's
    /// manifests whose local files are not yet removed (#239).
    ///
    /// Lock order: may be taken while a namespace `state` lock is held,
    /// never the other way round.
    local_retired: Mutex<Vec<LocalRetirement>>,
    /// Random per-process id: part of every [`UnindexedTail::fingerprint`],
    /// so a restarted writer never hands out a fingerprint an earlier
    /// process used for a different tail.
    instance: String,
    /// Whether compaction writes its merged segment's documents in
    /// recursive-graph-bisection order (#385). `KOSHA_DOC_REORDER`,
    /// default off; see [`kosha_segment::DocReorder`].
    doc_reorder: kosha_segment::DocReorder,
    /// Largest merged output (live docs) compaction reorders with BP;
    /// `0` (the default) never. `KOSHA_DOC_REORDER_COMPACTION_MAX_DOCS`;
    /// see [`kosha_segment::reorder::compaction_max_docs_from_env`].
    doc_reorder_compaction_max_docs: u64,
    /// When true (Phase V.1), `index_documents` absorbs ID-colliding upserts
    /// into the namespace write buffer and tombstones superseded flushed
    /// copies atomically at flush time instead of bypassing the buffer into a
    /// synchronous `-upsert-` segment.
    buffered_upserts: bool,
    /// Receives write-path timings (#785); unset in tests and tools.
    observer: write_stats::ObserverSlot,
    /// Fetches the id files of remote segments for id index builds; unset
    /// when every segment is local (tests, tools, local storage).
    doc_id_fetcher: OnceLock<Arc<dyn DocIdFetcher>>,
    /// Holds remote segments local while a write reads them, one at a
    /// time ([`SegmentFetcher`]); unset when every segment is local.
    segment_fetcher: OnceLock<Arc<dyn SegmentFetcher>>,
    adaptive_flush: bool,
    adaptive_flush_max_docs: usize,
    deletes_loader: Mutex<Option<Arc<DeletesLoader>>>,
    post_durable_lease_check: Mutex<Option<Arc<PostDurableLeaseCheck>>>,
    /// G2/G3 phase G: streamed inputs and upload-before-publish for
    /// bulk-mode clustered merges ([`stream_merge`]); unset = every input
    /// is read hydrated and outputs stay local until the publish.
    merge_streams: Mutex<Option<Arc<dyn stream_merge::MergeStreams>>>,
    deletes_loads: std::sync::atomic::AtomicU64,
    /// Server-wide fallback cap on distinct field names per namespace when
    /// `NamespaceSchema::total_fields_limit` is unset (#704). `None` = unlimited.
    /// Read from `KOSHA_DEFAULT_TOTAL_FIELDS_LIMIT` (`0` or unset = unlimited).
    default_total_fields_limit: Option<u32>,
    /// How long versioned delete tombstones are retained before compaction
    /// prunes them (`KOSHA_VERSIONED_TOMBSTONE_GRACE`, #948).
    versioned_tombstone_grace: Duration,
    /// Optional server-level segment format defaults (#985): sized posting
    /// shards, i8 vector quantization, and zstd doc_store compression.
    /// `None` in library unit tests (`Indexer::new`) so unit tests keep exact
    /// legacy segment defaults unless opted in.
    segment_format_defaults: Option<SegmentFormatDefaults>,
}

/// What [`Indexer::set_schema_inner`] stores, decided under the
/// namespace's `mutation` lock against the schema in place.
enum SchemaUpdate {
    /// A client/operator schema (keeps the current layout when it has none).
    Replace(Box<kosha_core::NamespaceSchema>),
    /// A system-chosen clustering key over the current schema (G3).
    Learned {
        key: Vec<String>,
        applied_at_ms: i64,
        evidence: Option<String>,
    },
}

/// Server-level defaults for newly written segments (#985).
///
/// Avoids 256-file posting shard sprawl (`sized` layout -> 1–4 shards for
/// small/medium segments), eliminates 2× uncompressed float32 vector
/// duplication (`i8` quantized `vector.idx` rescored against the single
/// full-precision `doc_vectors.bin`), and compresses `doc_store.bin` with
/// zstd — while honoring any explicit `KOSHA_POSTING_SHARD_LAYOUT`,
/// `KOSHA_VECTOR_QUANTIZATION`, or `KOSHA_DOC_STORE_COMPRESSION` override.
#[derive(Debug, Clone)]
pub struct SegmentFormatDefaults {
    pub sized_posting_shards: bool,
    pub vector_quantization: kosha_segment::VectorQuantizationConfig,
    pub doc_store_zstd: Option<kosha_segment::DocStoreZstdConfig>,
    pub vector_reassign_radius: Option<usize>,
}

impl SegmentFormatDefaults {
    /// Build production server defaults from the current environment, falling
    /// back to `sized` posting shards, `i8` vector postings (or `f32` when
    /// `KOSHA_VECTOR_STORE=inline`), and `zstd` doc-store compression whenever
    /// the corresponding env var is unset.
    pub fn server_defaults_from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Self {
        let sized_posting_shards = !matches!(
            get("KOSHA_POSTING_SHARD_LAYOUT")
                .as_deref()
                .map(str::trim)
                .map(str::to_ascii_lowercase)
                .as_deref(),
            Some("fixed")
        );

        let inline_vectors = matches!(
            get("KOSHA_VECTOR_STORE")
                .as_deref()
                .map(str::trim)
                .map(str::to_ascii_lowercase)
                .as_deref(),
            Some("inline")
        );
        let raw_q = get("KOSHA_VECTOR_QUANTIZATION");
        let raw_q_fields = get("KOSHA_VECTOR_QUANTIZATION_FIELDS");
        let default_q = match raw_q.as_deref().map(str::trim) {
            None | Some("") => {
                if inline_vectors {
                    Some("f32")
                } else {
                    Some("i8")
                }
            }
            other => other,
        };
        let vector_quantization =
            kosha_segment::VectorQuantizationConfig::parse(default_q, raw_q_fields.as_deref());

        let doc_store_zstd = match get("KOSHA_DOC_STORE_COMPRESSION")
            .as_deref()
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("none") | Some("off") | Some("raw") | Some("auto") => None,
            _ => Some(kosha_segment::DocStoreZstdConfig::from_env()),
        };

        let vector_reassign_radius = match get("KOSHA_VECTOR_REASSIGN_RADIUS")
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            Some(raw) => raw.parse::<usize>().ok().filter(|r| (1..=1024).contains(r)),
            None => Some(32),
        };

        Self {
            sized_posting_shards,
            vector_quantization,
            doc_store_zstd,
            vector_reassign_radius,
        }
    }

    fn apply_to(&self, writer: SegmentWriter) -> SegmentWriter {
        let mut writer = writer
            .with_sized_posting_shards(self.sized_posting_shards)
            .with_vector_quantization(self.vector_quantization.clone());
        if let Some(radius) = self.vector_reassign_radius {
            writer = writer.with_vector_reassign_radius(radius);
        }
        match self.doc_store_zstd {
            Some(cfg) => writer.with_doc_store_zstd(Some(cfg)),
            None => writer,
        }
    }
}

impl Indexer {
    pub fn new(data_dir: PathBuf) -> Self {
        let wal_dir = data_dir.join("_wal");
        // No WAL dir = every acknowledged write would fail; stop here, like
        // the failed recovery below, instead of at the first append.
        kosha_core::create_dir_named(&wal_dir).unwrap_or_else(|e| panic!("WAL: {e}"));
        let (wal, records) = crate::wal::WalWriter::open(
            Arc::new(crate::wal::LocalWalStore::new(wal_dir)),
            crate::wal::GroupCommitConfig::from_env(),
        )
        .expect("WAL recovery failed");
        Self::with_wal_writer(data_dir, crate::wal::StripedWalWriter::single(wal), records)
    }

    /// An indexer whose WAL lives in `store` instead of `data_dir/_wal`
    /// (`KOSHA_WAL_MODE=s3`, #236). A local WAL left in `data_dir/_wal` is
    /// first copied into `store` (see
    /// [`migrate_local_wal`](crate::object_wal::migrate_local_wal)); then
    /// every record in `store` is recovered into the write buffers, exactly
    /// like a local restart, so a fresh disk loses no acknowledged write.
    pub fn with_wal_store(
        data_dir: PathBuf,
        store: Arc<dyn crate::wal::WalStore>,
    ) -> Result<Self, KoshaError> {
        Self::with_wal_stores(data_dir, vec![store])
    }

    /// An indexer whose WAL is partitioned across `stores.len()` independent
    /// stripes (`KOSHA_WAL_STRIPES`, Phase V.2). When `stores.len() == 1`,
    /// this is identical to [`Self::with_wal_store`]. When `stores.len() > 1`,
    /// namespaces hash deterministically to stripes so up to `N` S3 WAL PUTs
    /// execute concurrently across namespaces.
    pub fn with_wal_stores(
        data_dir: PathBuf,
        stores: Vec<Arc<dyn crate::wal::WalStore>>,
    ) -> Result<Self, KoshaError> {
        Self::with_wal_stores_and_config(
            data_dir,
            stores,
            crate::wal::GroupCommitConfig::from_env(),
        )
    }

    /// Like [`Self::with_wal_stores`] with an explicit [`crate::wal::GroupCommitConfig`].
    pub fn with_wal_stores_and_config(
        data_dir: PathBuf,
        stores: Vec<Arc<dyn crate::wal::WalStore>>,
        config: crate::wal::GroupCommitConfig,
    ) -> Result<Self, KoshaError> {
        assert!(
            !stores.is_empty(),
            "with_wal_stores requires at least one store"
        );
        std::fs::create_dir_all(&data_dir)?;
        let local_wal_dir = data_dir.join("_wal");
        if stores.len() == 1 && !stores[0].is_local_dir(&local_wal_dir) {
            crate::object_wal::migrate_local_wal(&local_wal_dir, stores[0].as_ref())?;
        }
        let (wal, records) = crate::wal::StripedWalWriter::open(stores, config)?;
        Ok(Self::with_wal_writer(data_dir, wal, records))
    }

    fn with_wal_writer(
        data_dir: PathBuf,
        wal: crate::wal::StripedWalWriter,
        records: crate::wal::RecoveredRecords,
    ) -> Self {
        let idx = Self {
            data_dir,
            flush_threshold: DEFAULT_FLUSH_THRESHOLD,
            flush_bytes: DEFAULT_FLUSH_BYTES,
            bm25_params: Bm25Params::default(),
            wal,
            wal_enabled: true,
            namespaces: RwLock::new(HashMap::new()),
            compaction_policy: CompactionPolicy::default(),
            max_concurrent_flush_writers: 4,
            // Matches `flush_threshold`'s default: a threshold flush is one
            // segment; only a >= 2x backlog splits (#241).
            min_docs_per_flush_writer: DEFAULT_FLUSH_THRESHOLD,
            segment_builds: None,
            local_retired: Mutex::new(Vec::new()),
            instance: uuid::Uuid::new_v4().simple().to_string(),
            doc_reorder: kosha_segment::DocReorder::from_env(),
            doc_reorder_compaction_max_docs: kosha_segment::reorder::compaction_max_docs_from_env(),
            buffered_upserts: false,
            observer: write_stats::ObserverSlot::default(),
            doc_id_fetcher: OnceLock::new(),
            segment_fetcher: OnceLock::new(),
            adaptive_flush: adaptive_flush_from_env(),
            adaptive_flush_max_docs: adaptive_flush_max_docs_from_env(),
            deletes_loader: Mutex::new(None),
            post_durable_lease_check: Mutex::new(None),
            merge_streams: Mutex::new(None),
            deletes_loads: std::sync::atomic::AtomicU64::new(0),
            default_total_fields_limit: default_total_fields_limit_from_env(),
            versioned_tombstone_grace: versioned_tombstone_grace_from_env(),
            segment_format_defaults: None,
        };

        // Recover un-flushed documents from WAL on startup: each namespace's
        // records in WAL order, applied as one batch.
        let mut by_namespace: Vec<(NamespaceId, Vec<(u64, kosha_core::WalRecord)>)> = Vec::new();
        let mut slot: HashMap<NamespaceId, usize> = HashMap::new();
        for (seq, record) in records {
            let i = *slot.entry(record.namespace.clone()).or_insert_with(|| {
                by_namespace.push((record.namespace.clone(), Vec::new()));
                by_namespace.len() - 1
            });
            by_namespace[i].1.push((seq, record));
        }
        for (namespace, records) in by_namespace {
            let handle = idx.ns_handle(&namespace);
            let mut state = handle.state.lock().unwrap();
            state.recovered.extend(records.iter().cloned());
            idx.apply_recovered_records(&mut state, records);
            state.known = true;
        }

        idx
    }

    /// Apply `records` (WAL sequence, record), in WAL order, to `state`:
    /// each record's deletes drop every buffered copy of their ids, then its
    /// documents are buffered, the last copy of an id winning at the
    /// position of its first surviving copy, with the highest sequence of
    /// its surviving copies. Returns how many records it applied.
    ///
    /// One pass over the records and one dedupe of the buffer, the
    /// documents moved, not copied: applying record by record re-deduped
    /// the whole buffer per record, quadratic in a round's size. The result
    /// is the same: a buffered copy survives exactly when no later record
    /// deletes its id (a record's deletes precede its own documents).
    fn apply_recovered_records(
        &self,
        state: &mut NamespaceState,
        records: impl IntoIterator<Item = (u64, kosha_core::WalRecord)>,
    ) -> usize {
        // Id -> ordinal (1-based) of the last record that deletes it.
        let mut deleted_at: HashMap<DocumentId, usize> = HashMap::new();
        // (ordinal, sequence, document) of every document written.
        let mut written: Vec<(usize, u64, Document)> = Vec::new();
        let mut namespace = None;
        let mut count = 0usize;
        for (seq, record) in records {
            count += 1;
            state.tail_epoch += 1;
            state.wal_sequence = state.wal_sequence.max(seq);
            for id in record.deleted_ids {
                state.recovered_deletes.insert(id.clone(), seq);
                deleted_at.insert(id, count);
            }
            for (id, tomb) in record.versioned_deletes {
                state.recovered_deletes.insert(id.clone(), seq);
                deleted_at.insert(id.clone(), count);
                let replace = match state.recovered_versioned_tombstones.get(&id) {
                    Some((_, existing)) if existing.field == tomb.field => !matches!(
                        kosha_core::compare_condition_values(&existing.version, &tomb.version),
                        Some(std::cmp::Ordering::Greater)
                    ),
                    _ => true,
                };
                if replace {
                    state
                        .recovered_versioned_tombstones
                        .insert(id.clone(), (seq, tomb.clone()));
                }
            }
            for doc in &record.documents {
                state.recovered_deletes.remove(&doc.id);
                state.recovered_versioned_tombstones.remove(&doc.id);
            }
            written.extend(record.documents.into_iter().map(|doc| (count, seq, doc)));
            namespace.get_or_insert(record.namespace);
        }
        let Some(namespace) = namespace else {
            return 0;
        };
        let buf = Self::buffer_mut_in(state, namespace, &self.data_dir, &self.bm25_params);
        if !deleted_at.is_empty() {
            buf.retain(|doc, _| !deleted_at.contains_key(&doc.id));
        }
        for (ordinal, seq, doc) in written {
            if deleted_at.get(&doc.id).is_none_or(|&at| at <= ordinal) {
                buf.push_write(seq, std::iter::once(doc));
            }
        }
        (buf.documents, buf.seqs) = dedupe_buffered_last_wins(
            std::mem::take(&mut buf.documents),
            std::mem::take(&mut buf.seqs),
        );
        buf.rebuild_metadata();
        count
    }

    /// Enable or disable the WAL.
    pub fn with_wal(mut self, enabled: bool) -> Self {
        self.wal_enabled = enabled;
        self
    }

    /// Override the default per-namespace `total_fields_limit` (#704) when
    /// a namespace's schema does not declare one. `None` = unlimited.
    pub fn with_default_total_fields_limit(mut self, limit: Option<u32>) -> Self {
        self.default_total_fields_limit = limit.filter(|&n| n > 0);
        self
    }

    /// Override the versioned delete tombstone retention grace period (#948),
    /// regardless of `KOSHA_VERSIONED_TOMBSTONE_GRACE`.
    pub fn with_versioned_tombstone_grace(mut self, grace: Duration) -> Self {
        self.versioned_tombstone_grace = grace;
        self
    }

    /// Apply server-level segment format defaults (`sized` posting shards,
    /// `i8` vector postings, `zstd` doc store) to every segment written by
    /// this indexer (#985).
    pub fn with_segment_format_defaults(mut self, defaults: SegmentFormatDefaults) -> Self {
        self.segment_format_defaults = Some(defaults);
        self
    }

    fn apply_segment_format(&self, writer: SegmentWriter) -> SegmentWriter {
        match &self.segment_format_defaults {
            Some(defaults) => defaults.apply_to(writer),
            None => writer,
        }
    }

    /// Configured versioned delete tombstone retention grace period (#948).
    pub fn versioned_tombstone_grace(&self) -> Duration {
        self.versioned_tombstone_grace
    }

    /// Compact into segments whose documents are reordered by `mode`
    /// (#385), regardless of `KOSHA_DOC_REORDER`.
    pub fn with_doc_reorder(mut self, mode: kosha_segment::DocReorder) -> Self {
        self.doc_reorder = mode;
        self
    }

    /// Cap on the merged output (live docs) compaction reorders with BP
    /// (#385), regardless of `KOSHA_DOC_REORDER_COMPACTION_MAX_DOCS`. `0`
    /// never reorders; a larger merge streams in input order.
    pub fn with_doc_reorder_compaction_max_docs(mut self, max_docs: u64) -> Self {
        self.doc_reorder_compaction_max_docs = max_docs;
        self
    }

    pub fn with_flush_threshold(mut self, threshold: usize) -> Self {
        self.flush_threshold = threshold;
        self
    }

    /// Enable or disable adaptive byte-targeted flush sizing (#703,
    /// `KOSHA_ADAPTIVE_FLUSH` / `KOSHA_ADAPTIVE_FLUSH_MAX_DOCS`). Under
    /// sustained high ingest rates, scales the effective document flush
    /// threshold up toward `max_docs` (bounded by `flush_bytes`) to prevent
    /// micro-segment sprawl while keeping low-rate latency unchanged.
    pub fn with_adaptive_flush(mut self, enabled: bool, max_docs: usize) -> Self {
        self.adaptive_flush = enabled;
        self.adaptive_flush_max_docs = max_docs.max(1);
        self
    }

    /// Flush once a namespace buffers `bytes` approximate bytes, whatever
    /// its document count (`KOSHA_FLUSH_BYTES`). `0` disables it.
    pub fn with_flush_bytes(mut self, bytes: u64) -> Self {
        self.flush_bytes = bytes;
        self
    }

    /// Lock `writes` for anything other than an `index_documents` append,
    /// after the appends already queued have landed in the buffer (#785).
    /// Holding `writes` stops new ones from being queued, so this waits at
    /// most one group commit.
    /// `writes`, once the writes in flight have applied. Timed on the
    /// current write request's trace ([`write_stats::lock_timed`]): the
    /// wait for the in-flight writes counts as lock wait.
    fn lock_writes(handle: &NamespaceHandle) -> write_stats::TimedGuard<'_, ()> {
        let waited = Instant::now();
        let writes = handle.writes.lock().unwrap();
        let state = handle.state.lock().unwrap();
        drop(
            handle
                .applied
                .wait_while(state, |state| !state.inflight.is_empty())
                .unwrap(),
        );
        write_stats::timed_since(writes, waited)
    }

    /// Start the [`write_stats::WriteTrace`] of a write request on this
    /// thread (or join the one already running), reported to the write
    /// observer when the returned scope drops.
    pub fn trace_write(
        &self,
        namespace: &NamespaceId,
        kind: write_stats::WriteKind,
    ) -> write_stats::TraceScope {
        write_stats::TraceScope::begin(self.observer.get().cloned(), namespace, kind)
    }

    /// Enable buffered upserts (Phase V.1): ID-colliding writes stay in the
    /// write buffer and tombstone superseded flushed locations atomically on
    /// flush instead of forcing a synchronous `-upsert-` segment build.
    pub fn with_buffered_upserts(mut self, enabled: bool) -> Self {
        self.buffered_upserts = enabled;
        self
    }

    pub fn with_bm25_params(mut self, params: Bm25Params) -> Self {
        self.bm25_params = params;
        self
    }

    /// The BM25 parameters new segments are built with.
    pub fn bm25_params(&self) -> &Bm25Params {
        &self.bm25_params
    }

    pub fn with_compaction_policy(mut self, policy: CompactionPolicy) -> Self {
        self.compaction_policy = policy;
        self
    }

    pub fn compaction_policy(&self) -> &CompactionPolicy {
        &self.compaction_policy
    }

    /// Change the compaction policy in place (tests and embedders that
    /// build the indexer before deciding its policy).
    pub fn compaction_policy_mut(&mut self) -> &mut CompactionPolicy {
        &mut self.compaction_policy
    }

    /// See `Indexer::max_concurrent_flush_writers`. `n` is floored at 1.
    pub fn with_max_concurrent_flush_writers(mut self, n: usize) -> Self {
        self.max_concurrent_flush_writers = n.max(1);
        self
    }

    /// See `Indexer::min_docs_per_flush_writer`. `n` is floored at 1.
    pub fn with_min_docs_per_flush_writer(mut self, n: usize) -> Self {
        self.min_docs_per_flush_writer = n.max(1);
        self
    }

    /// Run at most `n` segment builds at once across every namespace of
    /// this process (floored at 1), each still within its namespace's
    /// `max_concurrent_flush_writers`. Several namespaces flushing at once
    /// otherwise run up to namespaces x writers builds, each a CPU-bound
    /// thread.
    pub fn with_max_concurrent_segment_builds(mut self, n: usize) -> Self {
        self.segment_builds = Some(WriterSlots::new(n));
        self
    }

    /// See `Indexer::max_concurrent_flush_writers`.
    pub fn max_concurrent_flush_writers(&self) -> usize {
        self.max_concurrent_flush_writers
    }

    /// The process-wide bound set by
    /// [`Self::with_max_concurrent_segment_builds`], if any.
    pub fn max_concurrent_segment_builds(&self) -> Option<usize> {
        self.segment_builds.as_ref().map(|slots| slots.capacity)
    }

    /// The namespace's handle, created if absent, with its deletion data
    /// loaded first if it was restored without (#858). A load that fails
    /// is logged and retried by the next access; publishing refuses until
    /// it succeeds, so it can never drop the namespace's deletes.
    fn ns_handle(&self, namespace: &NamespaceId) -> Arc<NamespaceHandle> {
        let handle = self.ns_handle_raw(namespace);
        if let Err(error) = self.load_pending_deletes(namespace, &handle, false) {
            eprintln!(
                "ERROR: cannot load the deletion data of {}: {error}",
                namespace.0
            );
        }
        handle
    }

    /// The namespace's deletion data loaded, or the load's error: for an
    /// answer that would be wrong without it (#858).
    fn require_deletes(&self, namespace: &NamespaceId) -> Result<(), KoshaError> {
        let handle = self.namespaces.read().unwrap().get(namespace).cloned();
        match handle {
            Some(handle) => self.load_pending_deletes(namespace, &handle, false),
            None => Ok(()),
        }
    }

    /// [`Self::ns_handle`] for a namespace whose handle already exists.
    fn ensure_deletes(&self, namespace: &NamespaceId) {
        let handle = self.namespaces.read().unwrap().get(namespace).cloned();
        if let Some(handle) = handle {
            if let Err(error) = self.load_pending_deletes(namespace, &handle, false) {
                eprintln!(
                    "ERROR: cannot load the deletion data of {}: {error}",
                    namespace.0
                );
            }
        }
    }

    fn load_pending_deletes(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
        explicit: bool,
    ) -> Result<(), KoshaError> {
        use std::sync::atomic::Ordering;
        if !handle.deletes_pending.load(Ordering::Acquire) {
            return Ok(());
        }
        let _load = handle.deletes_load.lock().unwrap();
        if !handle.deletes_pending.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut retry_at = handle.deletes_retry_at.lock().unwrap();
        if !explicit && retry_at.is_some_and(|at| Instant::now() < at) {
            return Err(KoshaError::Io(std::io::Error::other(
                "deletion data not loaded; the last load failed",
            )));
        }
        let mut manifest = handle.state.lock().unwrap().manifest.clone();
        if let Err(error) = self.run_deletes_loader(namespace, &mut manifest) {
            *retry_at = Some(Instant::now() + Duration::from_secs(1));
            return Err(error);
        }
        *retry_at = None;
        drop(retry_at);
        self.deletes_loads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // Clears `deletes_pending`; a newer (hydrated) manifest installed
        // meanwhile already did, and wins.
        self.restore_manifest(namespace.clone(), manifest);
        Ok(())
    }

    fn run_deletes_loader(
        &self,
        namespace: &NamespaceId,
        manifest: &mut Manifest,
    ) -> Result<(), KoshaError> {
        let loader = self.deletes_loader.lock().unwrap().clone();
        match loader {
            Some(load) => load(namespace, manifest),
            None => kosha_core::deletes::hydrate(manifest, |segment, vector| {
                Ok(std::fs::read(
                    self.data_dir.join(vector.path(namespace, segment)?),
                )?)
            }),
        }
    }

    /// Whether `namespace` was restored without its deletion data and no
    /// access has loaded it yet (#858).
    pub fn deletes_pending(&self, namespace: &NamespaceId) -> bool {
        self.namespaces
            .read()
            .unwrap()
            .get(namespace)
            .is_some_and(|h| h.deletes_pending.load(std::sync::atomic::Ordering::Acquire))
    }

    /// Load `namespace`'s deletion data now if it was restored without
    /// (#858); a no-op otherwise. Concurrent callers share one load.
    pub fn load_deletes(&self, namespace: &NamespaceId) -> Result<(), KoshaError> {
        let handle = self.namespaces.read().unwrap().get(namespace).cloned();
        match handle {
            Some(handle) => self.load_pending_deletes(namespace, &handle, true),
            None => Ok(()),
        }
    }

    /// How `restore_manifest_unloaded` namespaces get their deletes: fill
    /// `manifest.tombstones` from its `deletion_vectors`. Without one, the
    /// bitmaps are read from the local data directory.
    pub fn set_deletes_loader(&self, loader: Arc<DeletesLoader>) {
        *self.deletes_loader.lock().unwrap() = Some(loader);
    }

    /// G2/G3 phase G: stream the sorted inputs of bulk-mode clustered
    /// merges through `streams` and hand each finished output to it before
    /// the publish ([`stream_merge`]). `None` turns it off.
    pub fn set_merge_streams(&self, streams: Option<Arc<dyn stream_merge::MergeStreams>>) {
        *self.merge_streams.lock().unwrap() = streams;
    }

    /// The streams set by [`Self::set_merge_streams`].
    pub fn merge_streams(&self) -> Option<Arc<dyn stream_merge::MergeStreams>> {
        self.merge_streams.lock().unwrap().clone()
    }

    /// Install a lease verification hook executed after `wal.wait_durable`
    /// returns and before the write is applied to memory or acknowledged
    /// (sharding v2 P2-4).
    pub fn set_post_durable_lease_check(&self, check: Arc<PostDurableLeaseCheck>) {
        *self.post_durable_lease_check.lock().unwrap() = Some(check);
    }

    /// Namespaces restored without their deletion data that no access has
    /// loaded yet.
    pub fn namespaces_with_deletes_unloaded(&self) -> usize {
        self.namespaces
            .read()
            .unwrap()
            .values()
            .filter(|h| h.deletes_pending.load(std::sync::atomic::Ordering::Acquire))
            .count()
    }

    /// Deletion-data loads run so far (#858).
    pub fn deletes_loads(&self) -> u64 {
        self.deletes_loads
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn ns_handle_raw(&self, namespace: &NamespaceId) -> Arc<NamespaceHandle> {
        if let Some(handle) = self.namespaces.read().unwrap().get(namespace).cloned() {
            return handle;
        }
        let mut map = self.namespaces.write().unwrap();
        map.entry(namespace.clone())
            .or_insert_with(|| {
                Arc::new(NamespaceHandle {
                    deletes_pending: std::sync::atomic::AtomicBool::new(false),
                    deletes_load: Mutex::new(()),
                    deletes_retry_at: Mutex::new(None),
                    mutation: Mutex::new(()),
                    writes: Mutex::new(()),
                    state: Mutex::new(NamespaceState::new()),
                    applied: Condvar::new(),
                    compact: Mutex::new(()),
                    writer_slots: WriterSlots::new(self.max_concurrent_flush_writers),
                    flush_coord: Mutex::new(FlushCoord {
                        in_progress: false,
                        pending: false,
                        generation: 0,
                        last_round_error: None,
                    }),
                    flush_done: Condvar::new(),
                    vector_dims: Mutex::new(None),
                    known_fields: Mutex::new(None),
                    id_index_build: Mutex::new(()),
                    append_prep: Mutex::new(()),
                })
            })
            .clone()
    }

    /// A sharded root (#207) holds no documents: writes go to its shards.
    /// Reaching here with one is a routing bug, refused rather than written
    /// where no search would look.
    fn refuse_sharded_root(
        handle: &NamespaceHandle,
        namespace: &NamespaceId,
    ) -> Result<(), KoshaError> {
        if handle
            .state
            .lock()
            .unwrap()
            .manifest
            .shards
            .is_some_and(|n| n > 1)
        {
            return Err(KoshaError::InvalidQuery(format!(
                "namespace '{}' is sharded; write to its shards",
                namespace.0
            )));
        }
        Ok(())
    }

    fn buffer_mut_in<'a>(
        state: &'a mut NamespaceState,
        namespace: NamespaceId,
        data_dir: &Path,
        bm25_params: &Bm25Params,
    ) -> &'a mut NamespaceBuffer {
        if state.buffer.is_none() {
            let counter = if data_dir.join(&namespace.0).exists() {
                std::fs::read_dir(data_dir.join(&namespace.0))
                    .map(|e| e.filter_map(|e| e.ok()).count() as u64)
                    .unwrap_or(0)
            } else {
                0
            };
            state.buffer = Some(NamespaceBuffer {
                documents: Vec::new(),
                seqs: Vec::new(),
                doc_ids: HashSet::new(),
                approx_bytes: 0,
                oldest_replaced: NOT_IN_WAL,
                segment_counter: counter,
                segment_prefix: format!(
                    "{}-{}",
                    namespace.0.replace('/', "_"),
                    uuid::Uuid::new_v4().simple()
                ),
                bm25_params: bm25_params.clone(),
            });
        }
        state.buffer.as_mut().unwrap()
    }

    /// Delete documents matching a filter clause.
    /// Records tombstones so subsequent searches exclude them.
    pub fn delete_by_query(
        &self,
        namespace: &NamespaceId,
        manifest: &Manifest,
        filter: &FilterClause,
    ) -> Result<usize, KoshaError> {
        self.delete_by_query_measured(namespace, manifest, filter)
            .map(|outcome| outcome.documents)
    }

    /// [`Self::delete_by_query`], also reporting the doc-store bytes of the
    /// deleted documents (usage metering, #348). Measured from the
    /// in-memory `doc_store.offsets` spans, so it reads nothing more than
    /// the delete itself does.
    pub fn delete_by_query_measured(
        &self,
        namespace: &NamespaceId,
        manifest: &Manifest,
        filter: &FilterClause,
    ) -> Result<DeleteOutcome, KoshaError> {
        self.ensure_deletes(namespace);
        filter.check_indexed(&manifest.analysis_config())?;
        // Segments that still hold a filtered field store-only would keep
        // documents the filter should delete (`kosha_core::reindex`).
        filter.check_reindex_pending(manifest)?;
        let _trace = self.trace_write(namespace, write_stats::WriteKind::DeleteByFilter);
        let handle = self.ns_handle(namespace);
        // Locks: `mutation` (with `writes`) keeps the tombstones this writer
        // adds as they are from the locked snapshot below to the apply: no
        // flush, retention expiry or other delete or upsert runs meanwhile.
        // `state` is held only to snapshot and to apply.
        //
        // No segment is fetched under `writes`/`mutation`: every write to
        // the namespace queues on `writes`, and a delete across cold
        // segments held it for as long as their fetches took. With a
        // [`SegmentFetcher`] the segments are scanned first, with no
        // namespace lock held (fetching what is not local); the locked
        // attempt scans only segments that arrived since and are local
        // (this writer's flushes). One that is not local (a rebase brought
        // it) makes the attempt let go of the locks, scan it unlocked and
        // try again.
        //
        // A segment's result stays valid for as long as the segment is in
        // the manifest (its documents never change); the apply drops the
        // matches tombstoned by then. Neither `compact` nor anything else
        // stops the two operations that change the segment set without
        // `mutation`: a compaction commit (so a delete by filter still
        // lands while a compaction merges, minutes on a large group; the
        // commit carries it onto the output) and a rebase onto a remote
        // manifest (`rebase_onto` takes `compact` and `state`). Either can
        // retire a scanned segment and add one that is not scanned; the
        // apply (under `state`, held from the check to the end) requires a
        // result for every segment in the manifest and uses only those.
        let mut scanned: HashMap<SegmentId, SegmentScan> = HashMap::new();
        if self.segment_fetcher.get().is_some() {
            let (time_field, candidates) = {
                let state = handle.state.lock().unwrap();
                (
                    state.manifest.effective_time_field().to_string(),
                    self.delete_candidates_in(&state, namespace),
                )
            };
            self.scan_delete_candidates_unlocked(
                namespace,
                &handle,
                filter,
                &time_field,
                candidates,
                &mut scanned,
            )?;
        }
        let mut attempt = 0;
        let (_writes, _mutation, mut state, changes, deleted_ids, stored_bytes, segments_pruned) = loop {
            attempt += 1;
            if attempt > 1 {
                write_stats::note_resolve_retry();
            }
            // The flush below resolves buffered upserts against the id
            // index: build it first, through the fetcher, before `writes`
            // (a fetch under it stalls every write to the namespace). Again
            // under it in the rare case a manifest change set it aside
            // meanwhile.
            if handle.state.lock().unwrap().buffered_upserts_pending {
                self.ensure_id_index(namespace, &handle)?;
            }
            let writes = Self::lock_writes(&handle);
            if self.needs_recovery_hydration(namespace) {
                let _instr = instr::flush_trigger_if_unset(instr::FlushTrigger::Recovery);
                self.flush_namespace(namespace)?;
            }
            if handle.state.lock().unwrap().buffered_upserts_pending {
                self.ensure_id_index(namespace, &handle)?;
            }
            let mutation = write_stats::lock_timed(&handle.mutation);
            let (time_field, candidates) = {
                let mut state = handle.state.lock().unwrap();
                // Include buffered documents in the deletion's snapshot.
                let _instr = instr::flush_trigger_if_unset(instr::FlushTrigger::DeleteByFilter);
                Self::flush_namespace_in(
                    &mut state,
                    namespace,
                    &self.data_dir,
                    self.wal_enabled,
                    self.wal.stripe_for(namespace),
                    self.segment_format_defaults.as_ref(),
                    &self.compaction_policy.layout,
                )?;
                (
                    state.manifest.effective_time_field().to_string(),
                    self.delete_candidates_in(&state, namespace),
                )
            };
            // Results of segments no longer in the snapshot are dropped.
            scanned.retain(|segment, _| candidates.iter().any(|c| &c.segment_id == segment));
            // First compute every match; read failure must not leave a
            // partial deletion in memory that the caller was told failed.
            let mut failed = None;
            let mut not_local = Vec::new();
            let instr_scan = write_stats::hold_stage(write_stats::HoldStage::SegmentScan);
            for candidate in candidates {
                if scanned.contains_key(&candidate.segment_id) {
                    continue;
                }
                write_stats::note_hold_segments(1);
                match self.scan_delete_candidate(
                    namespace,
                    filter,
                    &time_field,
                    &candidate,
                    ScanFetch::LocalOnly,
                ) {
                    Ok(Some(scan)) => {
                        scanned.insert(candidate.segment_id, scan);
                    }
                    Ok(None) => not_local.push(candidate),
                    Err(error) => {
                        failed = Some((candidate.segment_id, error));
                        break;
                    }
                }
            }
            drop(instr_scan);
            if !not_local.is_empty() && failed.is_none() {
                // Fetched and scanned with the locks released, never under
                // them; the next attempt takes them again.
                drop((mutation, writes));
                if attempt >= DELETE_SCAN_ATTEMPTS {
                    return Err(KoshaError::SegmentNotFound(
                        not_local.swap_remove(0).segment_id,
                    ));
                }
                self.scan_delete_candidates_unlocked(
                    namespace,
                    &handle,
                    filter,
                    &time_field,
                    not_local,
                    &mut scanned,
                )?;
                continue;
            }
            let state = handle.state.lock().unwrap();
            if let Some((segment, error)) = failed {
                // A segment that could not be read because a compaction or
                // rebase retired it meanwhile: scan what changed again.
                // Anything else fails the delete.
                if Self::in_manifest(&state, &segment) {
                    return Err(error);
                }
                if attempt < DELETE_SCAN_ATTEMPTS {
                    continue;
                }
                return Err(KoshaError::SegmentNotFound(segment));
            }
            // Every live segment needs a result: one a compaction or rebase
            // added while the locked scan read is scanned again.
            if let Some(unscanned) = state
                .manifest
                .segments
                .iter()
                .find(|e| !scanned.contains_key(&e.segment_id))
                .map(|e| e.segment_id.clone())
            {
                if attempt < DELETE_SCAN_ATTEMPTS {
                    continue;
                }
                return Err(KoshaError::SegmentNotFound(unscanned));
            }
            let mut changes = Vec::new();
            let mut deleted_ids = HashSet::new();
            let mut stored_bytes = 0u64;
            let mut segments_pruned = 0usize;
            for (segment, scan) in scanned.drain() {
                // Retired since the check above could not be (`state` is
                // held); retired before it, its documents are in a segment
                // that has a result of its own.
                if !Self::in_manifest(&state, &segment) {
                    continue;
                }
                let Some(found) = scan.result else {
                    segments_pruned += 1;
                    continue;
                };
                let dead = state.tombstones.get(&segment);
                let mut matching = Vec::new();
                for (seq, id, bytes) in found.docs {
                    if dead.is_some_and(|dead| dead.contains(&seq)) {
                        continue;
                    }
                    matching.push(seq);
                    stored_bytes = stored_bytes.saturating_add(bytes);
                    deleted_ids.insert(id);
                }
                changes.push((segment, matching));
            }
            break (
                writes,
                mutation,
                state,
                changes,
                deleted_ids,
                stored_bytes,
                segments_pruned,
            );
        };
        let total = changes.iter().map(|(_, ids)| ids.len()).sum();
        // Crash-point seam (#257): the matches are known, nothing of the
        // delete is durable or applied yet.
        fail::fail_point!("delete.persist.before");
        let instr_stage = write_stats::hold_stage(write_stats::HoldStage::WalAppend);
        if total > 0 && self.wal_enabled {
            let lsn = self
                .wal
                .append_delete(namespace, deleted_ids.into_iter().collect())?;
            state.wal_sequence = state.wal_sequence.max(lsn);
            let seq = state.wal_sequence;
            let origin = self.wal.origin_for(namespace).to_owned();
            state.manifest.record_wal_checkpoint(origin, seq);
        }
        drop(instr_stage);
        let _instr_stage = write_stats::hold_stage(write_stats::HoldStage::Apply);
        for (segment, matching) in changes {
            if !matching.is_empty() {
                state
                    .tombstones
                    .entry(segment)
                    .or_default()
                    .extend(matching);
            }
        }
        if total > 0 {
            state.manifest.version += 1;
        }
        state.manifest.tombstones = state.tombstones.clone();
        Ok(DeleteOutcome {
            documents: total,
            stored_bytes: if total > 0 { stored_bytes } else { 0 },
            segments_pruned,
        })
    }

    /// Delete documents directly by ID, optionally persisting versioned
    /// tombstones in the WAL and manifest (#948).
    ///
    /// Unlike [`Self::delete_by_query_measured`], this handles both buffered
    /// and flushed copies without forcing an unrelated buffer flush, and works
    /// on empty/uninitialized namespaces so an out-of-order conditional delete
    /// can record a versioned tombstone before any upsert arrives.
    pub fn delete_by_ids_measured(
        &self,
        namespace: &NamespaceId,
        ids: &[DocumentId],
        versioned: Vec<(DocumentId, kosha_core::VersionedTombstone)>,
    ) -> Result<DeleteOutcome, KoshaError> {
        if ids.is_empty() && versioned.is_empty() {
            return Ok(DeleteOutcome::default());
        }
        self.ensure_deletes(namespace);
        let all_ids: HashSet<DocumentId> = ids
            .iter()
            .cloned()
            .chain(versioned.iter().map(|(id, _)| id.clone()))
            .collect();
        let _trace = self.trace_write(namespace, write_stats::WriteKind::Delete);
        let handle = self.ns_handle(namespace);
        let (_writes, _compact, _mutation, lookups) = loop {
            self.ensure_id_index(namespace, &handle)?;
            let writes = Self::lock_writes(&handle);
            Self::refuse_sharded_root(&handle, namespace)?;
            if self.needs_recovery_hydration(namespace) {
                let _instr = instr::flush_trigger_if_unset(instr::FlushTrigger::Recovery);
                self.flush_namespace(namespace)?;
            }
            let compact = write_stats::lock_timed(&handle.compact);
            let mutation = write_stats::lock_timed(&handle.mutation);
            let state = handle.state.lock().unwrap();
            let _instr_stage = write_stats::hold_stage(write_stats::HoldStage::IdLookup);
            if state.id_index.is_some() {
                // The deleted ids' buffered copies and flushed locations,
                // read under this lock hold instead of from a copy of the
                // whole state (see `upsert_documents_with_hook`).
                let mut buffered_live_ids: HashSet<DocumentId> = HashSet::new();
                let mut buffered_bytes = 0u64;
                for (id, doc) in Self::newest_buffered(state.buffer.as_ref(), &all_ids) {
                    buffered_live_ids.insert(id.clone());
                    buffered_bytes = buffered_bytes.saturating_add(approx_document_bytes(doc));
                }
                let mut flushed_by_seg: HashMap<SegmentId, (PathBuf, Vec<(DocumentId, u32)>)> =
                    HashMap::new();
                let mut flushed_live_ids: HashSet<DocumentId> = HashSet::new();
                for id in &all_ids {
                    for (seg, seq) in Self::live_upsert_locations(&state, id) {
                        flushed_live_ids.insert(id.clone());
                        let entry = flushed_by_seg.entry(seg.clone()).or_insert_with(|| {
                            (
                                state.manifest.segment_dir(&self.data_dir, namespace, seg),
                                Vec::new(),
                            )
                        });
                        entry.1.push((id.clone(), seq));
                    }
                }
                drop(state);
                let lookups = (
                    buffered_live_ids,
                    buffered_bytes,
                    flushed_by_seg,
                    flushed_live_ids,
                );
                break (writes, compact, mutation, lookups);
            }
        };
        let (buffered_live_ids, buffered_bytes, flushed_by_seg, flushed_live_ids) = lookups;

        let mut flushed_bytes = 0u64;
        let mut changes: Vec<(SegmentId, Vec<u32>)> = Vec::with_capacity(flushed_by_seg.len());
        let instr_scan = write_stats::hold_stage(write_stats::HoldStage::SegmentScan);
        write_stats::note_hold_segments(flushed_by_seg.len());
        for (seg_id, (seg_dir, targets)) in flushed_by_seg {
            let mut seqs: Vec<u32> = Vec::with_capacity(targets.len());
            if seg_dir.exists() {
                // `delete_by_ids_measured` only reads per-doc byte spans from
                // `doc_store.offsets` + `footer.json`; avoid opening
                // `inverted.idx` or vectors so id-index-only local segments do
                // not require full hydration.
                let reader = kosha_segment::SegmentReader::open_with_arc_footer_lazy(
                    seg_dir, false, None, None, false, true,
                )
                .ok();
                for (id, seq) in targets {
                    // Do not double-count bytes for an id whose buffered copy
                    // already supersedes this flushed copy.
                    if !buffered_live_ids.contains(&id) {
                        let span = reader
                            .as_ref()
                            .map(|r| r.try_doc_span(seq))
                            .transpose()?
                            .flatten();
                        if let Some((_, length)) = span {
                            flushed_bytes = flushed_bytes.saturating_add(u64::from(length));
                        }
                    }
                    seqs.push(seq);
                }
            } else {
                for (_, seq) in targets {
                    seqs.push(seq);
                }
            }
            seqs.sort_unstable();
            seqs.dedup();
            if !seqs.is_empty() {
                changes.push((seg_id, seqs));
            }
        }

        drop(instr_scan);
        let mut live_deleted_ids: Vec<DocumentId> = buffered_live_ids
            .union(&flushed_live_ids)
            .cloned()
            .collect();
        live_deleted_ids.sort_by(|a, b| a.0.cmp(&b.0));
        let live_deleted_count = live_deleted_ids.len();
        let stored_bytes = buffered_bytes.saturating_add(flushed_bytes);

        fail::fail_point!("delete.persist.before");

        let instr_stage = write_stats::hold_stage(write_stats::HoldStage::WalAppend);
        let wal_lsn = if self.wal_enabled && (live_deleted_count > 0 || !versioned.is_empty()) {
            let lsn = if versioned.is_empty() {
                self.wal.append_delete(namespace, live_deleted_ids)?
            } else {
                self.wal
                    .append_versioned_delete(namespace, live_deleted_ids, versioned.clone())?
            };
            Some(lsn)
        } else {
            None
        };

        drop(instr_stage);
        let _instr_stage = write_stats::hold_stage(write_stats::HoldStage::Apply);
        let origin = self.wal.origin_for(namespace).to_owned();
        let mut state = handle.state.lock().unwrap();
        if let Some(lsn) = wal_lsn {
            state.wal_sequence = state.wal_sequence.max(lsn);
        }
        if !buffered_live_ids.is_empty() {
            if let Some(buf) = state.buffer.as_mut() {
                buf.retain(|doc, _| !buffered_live_ids.contains(&doc.id));
            }
            state.tail_epoch += 1;
        }
        for (segment, seqs) in changes {
            state.tombstones.entry(segment).or_default().extend(seqs);
        }
        let mut versioned_changed = false;
        if versioned.is_empty() {
            // An unconditional delete of a live buffered document clears any
            // older manifest tombstone that the buffered upsert had superseded,
            // so a pre-upsert tombstone cannot resurface after the buffer entry
            // is removed.
            for id in &buffered_live_ids {
                state.recovered_versioned_tombstones.remove(id);
                if state.manifest.versioned_tombstones.remove(&id.0).is_some() {
                    versioned_changed = true;
                }
            }
        }
        for (id, tomb) in versioned {
            state.recovered_versioned_tombstones.remove(&id);
            if merge_versioned_tombstone(&mut state.manifest.versioned_tombstones, &id.0, tomb) {
                versioned_changed = true;
            }
        }
        if live_deleted_count > 0 || versioned_changed {
            state.known = true;
            state.manifest.version += 1;
            state.manifest.tombstones = state.tombstones.clone();
            state.shared_manifest = None;
        }
        // Only advance the WAL checkpoint when no other buffered documents
        // remain unindexed; otherwise those documents must stay WAL-recoverable.
        if let Some(lsn) = wal_lsn {
            if state.buffer.as_ref().is_none_or(|b| b.documents.is_empty())
                && state.flushing_docs.is_empty()
            {
                state.manifest.record_wal_checkpoint(origin, lsn);
            }
        }
        Ok(DeleteOutcome {
            documents: live_deleted_count,
            stored_bytes: if live_deleted_count > 0 {
                stored_bytes
            } else {
                0
            },
            segments_pruned: 0,
        })
    }

    /// Active versioned tombstones for `ids` in `namespace` (#948).
    ///
    /// Combines the manifest's `versioned_tombstones` with any uncheckpointed
    /// WAL-recovered versioned tombstones, excluding any id that currently has
    /// a live unindexed document in the write buffer or in-flight flush.
    pub fn versioned_tombstones_for(
        &self,
        namespace: &NamespaceId,
        ids: &[DocumentId],
    ) -> HashMap<DocumentId, kosha_core::VersionedTombstone> {
        let mut out = HashMap::new();
        if ids.is_empty() {
            return out;
        }
        let Some(handle) = self.namespaces.read().unwrap().get(namespace).cloned() else {
            return out;
        };
        let state = handle.state.lock().unwrap();
        if !state.known && state.recovered_versioned_tombstones.is_empty() {
            return out;
        }
        for id in ids {
            if out.contains_key(id) {
                continue;
            }
            let live_unindexed = state
                .buffer
                .as_ref()
                .is_some_and(|b| b.doc_ids.contains(id))
                || state.flushing_ids.contains(id);
            if live_unindexed {
                continue;
            }
            let manifest_tomb = state.manifest.versioned_tombstones.get(&id.0);
            let recovered_tomb = state.recovered_versioned_tombstones.get(id).map(|(_, t)| t);
            let chosen = match (manifest_tomb, recovered_tomb) {
                (Some(m), Some(r)) => {
                    if m.field == r.field {
                        match kosha_core::compare_condition_values(&m.version, &r.version) {
                            Some(std::cmp::Ordering::Greater) => Some(m.clone()),
                            _ => Some(r.clone()),
                        }
                    } else {
                        Some(r.clone())
                    }
                }
                (Some(m), None) => Some(m.clone()),
                (None, Some(r)) => Some(r.clone()),
                (None, None) => None,
            };
            if let Some(tomb) = chosen {
                out.insert(id.clone(), tomb);
            }
        }
        out
    }

    /// Prune expired versioned delete tombstones from `namespace`'s manifest
    /// without merging segments (#948). Returns how many tombstones were
    /// removed (bumping `manifest.version` when non-zero so the caller can
    /// publish the updated manifest).
    pub fn prune_expired_versioned_tombstones(&self, namespace: &NamespaceId) -> usize {
        let Some(handle) = self.namespaces.read().unwrap().get(namespace).cloned() else {
            return 0;
        };
        let _compact = handle.compact.lock().unwrap();
        let mut state = handle.state.lock().unwrap();
        if !state.known || state.manifest.versioned_tombstones.is_empty() {
            return 0;
        }
        let pruned = prune_expired_versioned_tombstones_in(
            &mut state.manifest.versioned_tombstones,
            unix_now_ms(),
            self.versioned_tombstone_grace,
        );
        if pruned > 0 {
            state.manifest.version += 1;
            state.shared_manifest = None;
        }
        pruned
    }

    /// Get tombstoned doc_seqs for a namespace, keyed by segment.
    pub fn get_tombstones(
        &self,
        namespace: &NamespaceId,
    ) -> Option<HashMap<SegmentId, HashSet<u32>>> {
        self.ensure_deletes(namespace);
        let handle = self.namespaces.read().unwrap().get(namespace)?.clone();
        let state = handle.state.lock().unwrap();
        if !state.known && state.tombstones.is_empty() {
            return None;
        }
        if state.tombstones.is_empty() {
            return None;
        }
        Some(state.tombstones.clone())
    }

    /// Which of `ids` already exist in the namespace (buffer or flushed segments)?
    ///
    /// Flushed lookups require local segment files (hydrated cache). Missing
    /// local files fail the lookup rather than treating live IDs as absent.
    pub fn existing_ids(
        &self,
        namespace: &NamespaceId,
        ids: &[DocumentId],
    ) -> Result<HashSet<DocumentId>, KoshaError> {
        self.require_deletes(namespace)?;
        let mut found = HashSet::new();
        if ids.is_empty() {
            return Ok(found);
        }
        let wanted: HashSet<&DocumentId> = ids.iter().collect();
        let handle = self.ns_handle(namespace);
        let state = handle.state.lock().unwrap();

        if let Some(buf) = state.buffer.as_ref() {
            for doc in &buf.documents {
                if wanted.contains(&doc.id) {
                    found.insert(doc.id.clone());
                }
            }
        }
        for chunk in &state.flushing_docs {
            for doc in chunk.iter() {
                if wanted.contains(&doc.id) {
                    found.insert(doc.id.clone());
                }
            }
        }

        if found.len() == wanted.len() {
            return Ok(found);
        }

        if state.id_index.is_none() {
            // Build it (fetching what is not local) without the state lock,
            // then look again.
            drop(state);
            self.ensure_id_index(namespace, &handle)?;
            return self.existing_ids(namespace, ids);
        }
        if let Some(index) = state.id_index.as_ref() {
            for id in ids {
                if found.contains(id) || state.recovered_deletes.contains_key(id) {
                    continue;
                }
                let alive = index.get(id).any(|(seg, seq)| {
                    !state
                        .tombstones
                        .get(seg)
                        .is_some_and(|set| set.contains(&seq))
                });
                if alive {
                    found.insert(id.clone());
                }
            }
        }
        Ok(found)
    }

    /// The latest committed fields of each of `ids` that has a live
    /// version: the newest buffered copy, else the newest live segment copy
    /// Latest committed fields for each id in `ids` that is live in `namespace`
    /// (conditional writes, #729).
    pub fn latest_fields(
        &self,
        namespace: &NamespaceId,
        ids: &[DocumentId],
    ) -> Result<HashMap<DocumentId, Vec<kosha_core::Field>>, KoshaError> {
        self.latest_fields_for(namespace, ids, None)
    }

    /// Flushed segment directories that hold the newest live copy of any id in
    /// `ids` not already satisfied by the write buffer or flushing buffer.
    ///
    /// Uses only the in-memory id index (built from `DOC_ID_FILES` via the
    /// installed [`DocIdFetcher`]) so callers performing conditional field
    /// lookups hydrate only the specific segments that actually contain
    /// matching ids rather than every segment in the namespace.
    pub fn segment_paths_for_ids(
        &self,
        namespace: &NamespaceId,
        ids: &[DocumentId],
    ) -> Result<Vec<PathBuf>, KoshaError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        self.ensure_deletes(namespace);
        let wanted: HashSet<&DocumentId> = ids.iter().collect();
        let handle = self.ns_handle(namespace);
        self.ensure_id_index(namespace, &handle)?;

        let mut in_memory: HashSet<DocumentId> = HashSet::new();
        let mut seen_segs: HashSet<SegmentId> = HashSet::new();
        let mut paths: Vec<PathBuf> = Vec::new();
        let state = handle.state.lock().unwrap();

        if let Some(buf) = state.buffer.as_ref() {
            for doc in buf.documents.iter().rev() {
                if wanted.contains(&doc.id) {
                    in_memory.insert(doc.id.clone());
                }
            }
        }
        if in_memory.len() == wanted.len() {
            return Ok(paths);
        }
        for chunk in state.flushing_docs.iter().rev() {
            for doc in chunk.iter().rev() {
                if wanted.contains(&doc.id) {
                    in_memory.insert(doc.id.clone());
                }
            }
        }
        if in_memory.len() == wanted.len() {
            return Ok(paths);
        }
        if state.id_index.is_none() {
            drop(state);
            self.ensure_id_index(namespace, &handle)?;
            return self.segment_paths_for_ids(namespace, ids);
        }
        let mut seen_ids: HashSet<&DocumentId> = HashSet::new();
        for id in ids {
            if in_memory.contains(id)
                || state.recovered_deletes.contains_key(id)
                || !seen_ids.insert(id)
            {
                continue;
            }
            if let Some((seg, _seq)) = Self::live_upsert_locations(&state, id).next_back() {
                if seen_segs.insert(seg.clone()) {
                    paths.push(state.manifest.segment_dir(&self.data_dir, namespace, seg));
                }
            }
        }
        Ok(paths)
    }

    /// Optimized variant of [`Self::latest_fields`] for conditional writes
    /// (Phase V.1):
    /// - Resolves buffered docs first, then snapshots flushed `(SegmentId, PathBuf, doc_seq)`
    ///   locations under `handle.state` and **releases `handle.state` before segment I/O**.
    /// - Groups lookups by `SegmentId` so each segment is opened at most **once** per batch.
    /// - When `needed_field` is `Some(field)`, attempts O(log N) columnar lookup via
    ///   [`kosha_segment::SegmentReader::condition_field_values`] first, falling back to
    ///   `page_doc_record(seq, needs_vectors, &mut spans)` (skipping `doc_vectors.bin` unless
    ///   `field` is a vector column) instead of decompressing full records with vectors per doc.
    pub fn latest_fields_for(
        &self,
        namespace: &NamespaceId,
        ids: &[DocumentId],
        needed_field: Option<&str>,
    ) -> Result<HashMap<DocumentId, Vec<kosha_core::Field>>, KoshaError> {
        self.latest_fields_for_held(namespace, ids, needed_field, None)
    }

    /// Fetch and hold, with no lock held, the stored records of the newest
    /// flushed copy of each of `ids` ([`SegmentFetcher::hold_documents`]),
    /// adding to `held` what it does not cover yet: what a conditional
    /// write's lookup ([`Self::latest_fields_for_held`]) reads under the
    /// server's conditional-write lock. Nothing without a
    /// [`SegmentFetcher`] (segments are local).
    pub fn hold_latest_documents(
        &self,
        namespace: &NamespaceId,
        ids: &[DocumentId],
        held: &mut HeldDocuments,
    ) -> Result<(), KoshaError> {
        if self.segment_fetcher.get().is_none() || ids.is_empty() {
            return Ok(());
        }
        self.ensure_deletes(namespace);
        let handle = self.ns_handle(namespace);
        self.ensure_id_index(namespace, &handle)?;
        let wanted = self.flushed_base_locations(&handle, namespace, ids);
        self.prefetch_merge_bases(namespace, wanted, &mut held.0)
    }

    /// Whether `held` covers the newest flushed copy of every one of `ids`
    /// as the namespace is now: `false` when a flush, compaction or rebase
    /// moved one after [`Self::hold_latest_documents`]. Brief `state` lock
    /// only. Always `true` without a [`SegmentFetcher`].
    pub fn latest_documents_held(
        &self,
        namespace: &NamespaceId,
        ids: &[DocumentId],
        held: &HeldDocuments,
    ) -> bool {
        if self.segment_fetcher.get().is_none() {
            return true;
        }
        let handle = self.ns_handle(namespace);
        self.flushed_base_locations(&handle, namespace, ids)
            .iter()
            .all(|location| held.0.covered.contains(location))
    }

    /// [`Self::latest_fields_for`] reading, for a segment that is not
    /// wholly local, the records `held` covers
    /// ([`Self::hold_latest_documents`]) instead of fetching the segment:
    /// the caller holds a lock other writes wait on. A segment neither
    /// local nor covered (a copy moved after the hold) is still fetched
    /// whole, never read wrong.
    pub fn latest_fields_for_held(
        &self,
        namespace: &NamespaceId,
        ids: &[DocumentId],
        needed_field: Option<&str>,
        held: Option<&HeldDocuments>,
    ) -> Result<HashMap<DocumentId, Vec<kosha_core::Field>>, KoshaError> {
        self.ensure_deletes(namespace);
        let mut found: HashMap<DocumentId, Vec<kosha_core::Field>> = HashMap::new();
        if ids.is_empty() {
            return Ok(found);
        }
        let wanted: HashSet<&DocumentId> = ids.iter().collect();
        let handle = self.ns_handle(namespace);

        self.ensure_id_index(namespace, &handle)?;
        // Phase 1: check buffered writes and snapshot flushed locations under `handle.state`,
        // then release the lock before opening any segment on disk.
        let mut by_segment: HashMap<SegmentId, (PathBuf, Vec<(DocumentId, u32)>)> = HashMap::new();
        {
            let state = handle.state.lock().unwrap();
            if let Some(buf) = state.buffer.as_ref() {
                for doc in buf.documents.iter().rev() {
                    if wanted.contains(&doc.id) && !found.contains_key(&doc.id) {
                        let fields = match needed_field {
                            Some(name) => doc
                                .fields
                                .iter()
                                .rev()
                                .find(|f| f.name == name)
                                .cloned()
                                .into_iter()
                                .collect(),
                            None => doc.fields.clone(),
                        };
                        found.insert(doc.id.clone(), fields);
                    }
                }
            }
            if found.len() == wanted.len() {
                return Ok(found);
            }
            // Check in-flight flushing_docs too (still newer than flushed segments).
            for chunk in state.flushing_docs.iter().rev() {
                for doc in chunk.iter().rev() {
                    if wanted.contains(&doc.id) && !found.contains_key(&doc.id) {
                        let fields = match needed_field {
                            Some(name) => doc
                                .fields
                                .iter()
                                .rev()
                                .find(|f| f.name == name)
                                .cloned()
                                .into_iter()
                                .collect(),
                            None => doc.fields.clone(),
                        };
                        found.insert(doc.id.clone(), fields);
                    }
                }
            }
            if found.len() == wanted.len() {
                return Ok(found);
            }
            if state.id_index.is_none() {
                // As in `existing_ids`.
                drop(state);
                self.ensure_id_index(namespace, &handle)?;
                return self.latest_fields_for_held(namespace, ids, needed_field, held);
            }
            let mut seen = HashSet::new();
            for id in ids {
                if found.contains_key(id)
                    || state.recovered_deletes.contains_key(id)
                    || !seen.insert(id)
                {
                    continue;
                }
                let Some((seg, seq)) = Self::live_upsert_locations(&state, id).next_back() else {
                    continue;
                };
                let entry = by_segment.entry(seg.clone()).or_insert_with(|| {
                    (
                        state.manifest.segment_dir(&self.data_dir, namespace, seg),
                        Vec::new(),
                    )
                });
                entry.1.push((id.clone(), seq));
            }
        }

        // Phase 2 (state unlocked): open each referenced segment once.
        // Condition field lookups read filter columns / doc_store only and
        // never touch inverted postings.
        for (_seg_id, (path, targets)) in by_segment {
            // Wholly local: read in place, columns and all. Not local but
            // every target's record held by the caller: read those records
            // only (the column read and the record read agree, see
            // `latest_fields_for_columnar_matches_doc_record_full`).
            // Otherwise fetched whole and held while read.
            let covered = |held: &HeldDocuments| {
                targets
                    .iter()
                    .all(|(_, seq)| held.0.covered.contains(&(path.clone(), *seq)))
            };
            let (_held, columns) = match self.segment_fetcher.get() {
                None => (None, true),
                Some(fetcher) => match fetcher.hold_segment_if_local(namespace, &path) {
                    Some(hold) => (Some(hold), true),
                    None if held.is_some_and(covered) => (None, false),
                    None => (Some(fetcher.hold_segment(namespace, &path)?), true),
                },
            };
            let reader = kosha_segment::SegmentReader::open_with_arc_footer_lazy(
                path, false, None, None, false, true,
            )?;
            let mut fallback_indices: Vec<usize> = Vec::new();
            if !columns {
                fallback_indices.extend(0..targets.len());
            } else if let Some(field_name) = needed_field {
                let seqs: Vec<u32> = targets.iter().map(|(_, seq)| *seq).collect();
                if let Some(values) = reader.condition_field_values(field_name, &seqs)? {
                    for (idx, val) in values.into_iter().enumerate() {
                        if let Some(field) = val {
                            found.insert(targets[idx].0.clone(), vec![field]);
                        } else {
                            // Fall back on None to preserve exact semantics for
                            // store-only, malformed, or truncated text fields.
                            fallback_indices.push(idx);
                        }
                    }
                } else {
                    fallback_indices.extend(0..targets.len());
                }
            } else {
                fallback_indices.extend(0..targets.len());
            }

            if !fallback_indices.is_empty() {
                let load_vectors = match needed_field {
                    Some(name) => reader.page_reads_doc_vectors(|f| f == name),
                    None => true,
                };
                let mut spans = kosha_segment::PageSpans::default();
                for idx in fallback_indices {
                    let (ref id, seq) = targets[idx];
                    if let Some(record) = reader.page_doc_record(seq, load_vectors, &mut spans)? {
                        let fields = match needed_field {
                            Some(name) => record
                                .fields
                                .into_iter()
                                .rev()
                                .find(|f| f.name == name)
                                .into_iter()
                                .collect(),
                            None => record.fields,
                        };
                        found.insert(id.clone(), fields);
                    }
                }
            }
        }
        Ok(found)
    }

    /// The `(segment, dir)` pairs an id index over `state` must cover, in
    /// manifest order (empty for an unknown namespace).
    fn id_index_segments(
        state: &NamespaceState,
        namespace: &NamespaceId,
        data_dir: &Path,
    ) -> Vec<(SegmentId, PathBuf)> {
        if !state.known {
            return Vec::new();
        }
        state
            .manifest
            .segments
            .iter()
            .map(|entry| {
                (
                    entry.segment_id.clone(),
                    state
                        .manifest
                        .segment_dir(data_dir, namespace, &entry.segment_id),
                )
            })
            .collect()
    }

    /// Add `segments`' live flushed ids to `index`, in manifest order,
    /// excluding positions already tombstoned/masked in `tombstones` (sharding
    /// v2 P3-5 / M2: a split shard's IdIndex holds only its own ~1/N live ids
    /// from shared segments). Segments are read on a few threads at a time,
    /// then inserted in order so each id's newest location stays last. Each
    /// segment's ids come from its `doc_store.offsets`
    /// ([`kosha_segment::segment_doc_ids`]), not a full segment open.
    fn index_segments(
        index: &mut IdIndex,
        segments: &[(SegmentId, PathBuf)],
        tombstones: &HashMap<SegmentId, HashSet<u32>>,
    ) -> Result<(), KoshaError> {
        type SegmentIds = Vec<(Box<str>, u32)>;
        fn read(dir: &Path, id: &SegmentId) -> Result<SegmentIds, KoshaError> {
            if !dir.join("footer.json").is_file() {
                return Err(KoshaError::SegmentNotFound(id.clone()));
            }
            kosha_segment::segment_doc_ids(dir)
        }
        let threads = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .clamp(1, 8);
        // Bounded batches: each holds its segments' ids twice (read, then
        // inserted) only until the batch is folded in.
        for batch in segments.chunks(threads * 4) {
            let read_batch: Vec<Result<SegmentIds, KoshaError>> = if batch.len() == 1 {
                vec![read(&batch[0].1, &batch[0].0)]
            } else {
                std::thread::scope(|scope| {
                    let per = batch.len().div_ceil(threads);
                    let handles: Vec<_> = batch
                        .chunks(per)
                        .map(|chunk| {
                            scope.spawn(move || {
                                chunk
                                    .iter()
                                    .map(|(id, dir)| read(dir, id))
                                    .collect::<Vec<_>>()
                            })
                        })
                        .collect();
                    handles
                        .into_iter()
                        .flat_map(|h| h.join().expect("id index reader thread panicked"))
                        .collect()
                })
            };
            for ((segment, _), ids) in batch.iter().zip(read_batch) {
                let ids = ids?;
                let dead = tombstones.get(segment);
                let live_count = ids
                    .iter()
                    .filter(|(_, seq)| dead.is_none_or(|d| !d.contains(seq)))
                    .count();
                index.reserve(live_count);
                index.push_segment(
                    segment,
                    ids.iter()
                        .filter(|(_, seq)| dead.is_none_or(|d| !d.contains(seq)))
                        .map(|(id, seq)| (&**id, *seq)),
                );
            }
        }
        Ok(())
    }

    /// Whether `index` holds exactly the ids of `segments`.
    fn id_index_matches(index: &IdIndex, segments: &[(SegmentId, PathBuf)]) -> bool {
        index.covered().count() == segments.len() && segments.iter().all(|(id, _)| index.covers(id))
    }

    /// Drop from `index` the segments not in `segments`; return the ones of
    /// `segments` it does not hold yet, in manifest order.
    fn id_index_gap(
        index: &mut IdIndex,
        segments: &[(SegmentId, PathBuf)],
    ) -> Vec<(SegmentId, PathBuf)> {
        let current: HashSet<&SegmentId> = segments.iter().map(|(id, _)| id).collect();
        index.retain_segments(|segment| current.contains(segment));
        segments
            .iter()
            .filter(|(id, _)| !index.covers(id))
            .cloned()
            .collect()
    }

    /// Set the namespace's id index aside after a manifest change that may
    /// have removed or added segments, for the next build to start from
    /// ([`NamespaceState::id_index_base`]).
    fn set_id_index_aside(state: &mut NamespaceState) {
        if let Some(index) = state.id_index.take() {
            state.id_index_base = Some(index);
        }
    }

    /// Build the id index under the state lock the caller holds, from local
    /// segment files only. For callers that cannot release the lock; the
    /// write path uses [`Self::ensure_id_index`], which fetches and reads
    /// without it.
    fn ensure_id_index_in(
        state: &mut NamespaceState,
        namespace: &NamespaceId,
        data_dir: &Path,
    ) -> Result<(), KoshaError> {
        if state.id_index.is_some() {
            return Ok(());
        }
        let mut index = state
            .id_index_base
            .take()
            .map(Arc::unwrap_or_clone)
            .unwrap_or_default();
        let segments = Self::id_index_segments(state, namespace, data_dir);
        let missing = Self::id_index_gap(&mut index, &segments);
        match Self::index_segments(&mut index, &missing, &state.tombstones) {
            Ok(()) => {
                state.id_index = Some(Arc::new(index));
                Ok(())
            }
            Err(error) => {
                // What it holds is still exact for the segments it covers.
                state.id_index_base = Some(Arc::new(index));
                Err(error)
            }
        }
    }

    /// Bring the namespace's id index up to date without holding any lock a
    /// write waits on.
    ///
    /// Starts from the index a manifest change set aside (or from nothing,
    /// on a cold namespace), drops the segments the manifest no longer
    /// lists, and adds the ids of the segments it does not hold yet: after
    /// an adopted compaction that is the one merged segment, whose id file
    /// ([`kosha_segment::DOC_ID_FILES`]) is fetched through the installed
    /// [`DocIdFetcher`] when it is not local. All of that runs with `state`
    /// released; only installing the result takes it, after checking the
    /// manifest still lists exactly the segments the index holds. Segments
    /// that appeared meanwhile (flushes keep landing) are absorbed in
    /// another round, and segments removed meanwhile (a compaction or
    /// replace swapped them out) are dropped from it, which is what a full
    /// rebuild would produce without re-reading every other segment.
    ///
    /// Returns whether it had anything to do (the index was not current).
    fn ensure_id_index(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
    ) -> Result<bool, KoshaError> {
        if handle.state.lock().unwrap().id_index.is_some() {
            return Ok(false);
        }
        let _build = handle.id_index_build.lock().unwrap();
        let (mut index, mut segments, mut tombstones) = {
            let mut state = handle.state.lock().unwrap();
            if state.id_index.is_some() {
                return Ok(true);
            }
            let base = state.id_index_base.take();
            state.id_index_catching_up = base.is_some();
            let index = base.map(Arc::unwrap_or_clone).unwrap_or_default();
            (
                index,
                Self::id_index_segments(&state, namespace, &self.data_dir),
                state.tombstones.clone(),
            )
        };
        let started = Instant::now();
        let (mut absorbed, mut rounds) = (0usize, 0usize);
        loop {
            let missing = Self::id_index_gap(&mut index, &segments);
            if !missing.is_empty() {
                rounds += 1;
                absorbed += missing.len();
                if let Err(error) =
                    self.read_missing_ids(namespace, &mut index, &missing, &tombstones)
                {
                    let mut state = handle.state.lock().unwrap();
                    state.id_index_catching_up = false;
                    if state.id_index.is_none() && state.id_index_base.is_none() {
                        state.id_index_base = Some(Arc::new(index));
                    }
                    return Err(error);
                }
            }
            let mut state = handle.state.lock().unwrap();
            if state.id_index.is_some() {
                // A caller that could not wait built it under the lock.
                state.id_index_catching_up = false;
                return Ok(true);
            }
            // Re-check against the manifest as it is now: the segment set,
            // not the version, is what the index must match (a tombstone-only
            // version bump needs no new round).
            let current = Self::id_index_segments(&state, namespace, &self.data_dir);
            if Self::id_index_matches(&index, &current) {
                state.id_index = Some(Arc::new(index));
                state.id_index_catching_up = false;
                drop(state);
                if absorbed > 0 {
                    eprintln!(
                        "id index of namespace {}: read the ids of {absorbed} segment(s) in \
                         {rounds} round(s), {} ms",
                        namespace.0,
                        started.elapsed().as_millis()
                    );
                }
                return Ok(true);
            }
            segments = current;
            tombstones = state.tombstones.clone();
        }
    }

    /// Read `missing` segments' ids into `index`, fetching the id files of
    /// those that are not local first. No namespace lock is held.
    fn read_missing_ids(
        &self,
        namespace: &NamespaceId,
        index: &mut IdIndex,
        missing: &[(SegmentId, PathBuf)],
        tombstones: &HashMap<SegmentId, HashSet<u32>>,
    ) -> Result<(), KoshaError> {
        let Some(fetcher) = self.doc_id_fetcher.get() else {
            return Self::index_segments(index, missing, tombstones);
        };
        // A batch at a time, each batch's id files held local from its
        // fetch to its read and released before the next: fetched all at
        // once and unpinned, a disk cache over its bound evicted some
        // before they were read and the write failed (`SegmentNotFound`).
        for batch in missing.chunks(ID_READ_BATCH_SEGMENTS) {
            let dirs: Vec<PathBuf> = batch.iter().map(|(_, dir)| dir.clone()).collect();
            let _held = fetcher.hold_doc_ids(namespace, &dirs)?;
            Self::index_segments(index, batch, tombstones)?;
        }
        Ok(())
    }

    /// Number of distinct ids currently held in `namespace`'s in-memory
    /// `IdIndex`, if built (for tests verifying M2 shared-segment filtering).
    #[cfg(test)]
    pub fn id_index_len(&self, namespace: &NamespaceId) -> Option<usize> {
        let handle = self.namespaces.read().unwrap().get(namespace)?.clone();
        let len = handle
            .state
            .lock()
            .unwrap()
            .id_index
            .as_ref()
            .map(|i| i.len());
        len
    }

    fn remember_flushed_ids_in(state: &mut NamespaceState, seg_id: &SegmentId, docs: &[Document]) {
        let Some(index) = state.id_index.as_mut() else {
            return;
        };
        // Copy-on-write: only copies when a snapshot holds the same index at
        // this moment, which is what every snapshot used to pay.
        let index = Arc::make_mut(index);
        index.reserve(docs.len());
        for (seq, doc) in docs.iter().enumerate() {
            index.push(&doc.id.0, seg_id, seq as u32);
        }
    }

    /// Reject a batch whose vectors disagree in dimension with their
    /// field's (#204): each vector column has one dimension per namespace,
    /// fixed by the first vector written to it. Without this check a
    /// mismatched document would land in the buffer and could only be
    /// dropped from the index at flush time, silently.
    ///
    /// Late-interaction bags (#205) are held to the same rule for their
    /// token dimension, and a ragged bag (tokens of different lengths) is
    /// rejected outright: a segment indexes a bag field at the dimension of
    /// the first bag it sees and leaves every other bag out of the index,
    /// and a segment whose dimension differs from the query's fails every
    /// late-interaction search of the namespace.
    ///
    /// Called with the namespace's `writes` lock held, so accepted batches
    /// update the map in order.
    fn check_vector_dims(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
        documents: &[Document],
    ) -> Result<(), KoshaError> {
        let mut vectors: Vec<(&DocumentId, VectorDimKey, usize)> = Vec::new();
        for doc in documents {
            for f in &doc.fields {
                if f.field_type != kosha_core::FieldType::Vector {
                    continue;
                }
                match vector_value_dim(&f.value) {
                    Some(VectorValueDim::Flat(dim)) => {
                        vectors.push((&doc.id, (f.name.clone(), false), dim))
                    }
                    Some(VectorValueDim::Bag(dim)) => {
                        vectors.push((&doc.id, (f.name.clone(), true), dim))
                    }
                    Some(VectorValueDim::RaggedBag) => {
                        return Err(KoshaError::InvalidQuery(format!(
                            "document '{}': late-interaction field '{}' holds token vectors \
                             of different dimensions",
                            doc.id.0, f.name
                        )));
                    }
                    None => {}
                }
            }
        }
        // Learned on the first write even when it carries no vectors: the
        // server skips per-write hydration only once the dimensions are
        // known ([`Self::append_ready`]), and a namespace without vectors
        // would otherwise never get there, making every segment local
        // before every write (a compaction output in full each time).
        let mut guard = handle.vector_dims.lock().unwrap();
        if guard.is_none() {
            *guard = Some(self.known_vector_dims(namespace, handle).0);
        }
        if vectors.is_empty() {
            return Ok(());
        }
        let known = guard.as_mut().unwrap();
        let mut batch: HashMap<&VectorDimKey, usize> = HashMap::new();
        for (id, key, dim) in &vectors {
            let expected = known.get(key).copied().or_else(|| batch.get(key).copied());
            match expected {
                Some(expected) if expected != *dim => {
                    let (field, bag) = (&key.0, key.1);
                    return Err(KoshaError::InvalidQuery(if bag {
                        format!(
                            "document '{}': late-interaction field '{field}' has \
                             {dim}-dimensional token vectors, but '{field}' tokens in \
                             namespace '{}' have {expected}",
                            id.0, namespace.0
                        )
                    } else {
                        format!(
                            "document '{}': vector field '{field}' has {dim} dimensions, but \
                             '{field}' vectors in namespace '{}' have {expected}",
                            id.0, namespace.0
                        )
                    }));
                }
                Some(_) => {}
                None => {
                    batch.insert(key, *dim);
                }
            }
        }
        for (key, dim) in batch {
            known.insert(key.clone(), dim);
        }
        Ok(())
    }

    /// Enforce `NamespaceSchema::total_fields_limit` (or
    /// `KOSHA_DEFAULT_TOTAL_FIELDS_LIMIT`, #704) on incoming documents before
    /// writing to the WAL. Rejects the batch with `InvalidQuery` (HTTP 400)
    /// when accepting it would push distinct field names past the cap.
    ///
    /// Fast path: zero work when neither schema nor server default sets a cap.
    fn check_total_fields_limit(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
        documents: &[Document],
    ) -> Result<(), KoshaError> {
        let limit = handle
            .state
            .lock()
            .unwrap()
            .manifest
            .schema
            .as_ref()
            .and_then(|s| s.total_fields_limit)
            .or(self.default_total_fields_limit);
        let Some(limit) = limit else {
            return Ok(());
        };
        let mut guard = handle.known_fields.lock().unwrap();
        if guard.is_none() {
            *guard = Some(self.known_fields(namespace, handle));
        }
        let known = guard.as_mut().unwrap();
        let mut new_fields: HashSet<&str> = HashSet::new();
        for doc in documents {
            for f in &doc.fields {
                if !known.contains(&f.name) {
                    new_fields.insert(f.name.as_str());
                }
            }
        }
        if known.len() + new_fields.len() > limit as usize {
            return Err(KoshaError::InvalidQuery(format!(
                "Limit of total fields [{limit}] in namespace '{}' has been exceeded \
                 (existing: {}, new: {})",
                namespace.0,
                known.len(),
                new_fields.len()
            )));
        }
        for name in new_fields {
            known.insert(name.to_string());
        }
        Ok(())
    }

    /// Distinct field names already present in `namespace`, collected from
    /// declared schema fields, segment footers, flushing docs and buffered docs.
    fn known_fields(&self, namespace: &NamespaceId, handle: &NamespaceHandle) -> HashSet<String> {
        fn footer_fields(footer: &kosha_core::Footer, fields: &mut HashSet<String>) {
            if let Some(cols) = footer.filter_columns.as_ref() {
                for col in cols {
                    fields.insert(col.name.clone());
                }
            }
            if let Some(blooms) = footer.filter_blooms.as_ref() {
                for name in blooms.keys() {
                    fields.insert(name.clone());
                }
            }
            if let Some(fi) = footer.field_index.as_ref() {
                for name in fi.fields.keys() {
                    fields.insert(name.clone());
                }
            }
            if let Some(vfields) = footer.vector_fields.as_ref() {
                for vf in vfields {
                    fields.insert(vf.name.clone());
                }
            }
            for mv in &footer.multi_vectors {
                fields.insert(mv.name.clone());
            }
        }
        // Names from the state under its lock (no copy of the state); the
        // footers the manifest does not cache are read after letting go.
        let mut fields = HashSet::new();
        let mut uncached: Vec<PathBuf> = Vec::new();
        {
            let state = handle.state.lock().unwrap();
            if let Some(schema) = &state.manifest.schema {
                for name in schema.fields.keys() {
                    fields.insert(name.clone());
                }
            }
            for entry in &state.manifest.segments {
                match state.manifest.segment_footer(&entry.segment_id) {
                    Some(footer) => footer_fields(footer, &mut fields),
                    None => uncached.push(state.manifest.segment_dir(
                        &self.data_dir,
                        namespace,
                        &entry.segment_id,
                    )),
                }
            }
            // Under the lock: allocate only for a name not seen yet.
            let flushing = state.flushing_docs.iter().flat_map(|batch| batch.iter());
            let buffered = state.buffer.iter().flat_map(|buf| &buf.documents);
            for f in flushing.chain(buffered).flat_map(|doc| &doc.fields) {
                if !fields.contains(&f.name) {
                    fields.insert(f.name.clone());
                }
            }
        }
        for seg_dir in uncached {
            if let Ok(footer) = kosha_segment::SegmentReader::read_footer(&seg_dir) {
                footer_fields(&footer, &mut fields);
            }
        }
        fields
    }

    /// Vector field dimensions already in the namespace: from the schema
    /// (`vector_dims` / `embedding.dims`), from the footers
    /// of its segments (those written since #204 list their columns, and
    /// every segment lists its late-interaction fields) and from documents
    /// still in the write buffer. Also returns how many segments' footers
    /// could not be read (neither cached in the manifest nor readable from
    /// a local `footer.json`): their dimensions are missing from the map.
    fn known_vector_dims(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
    ) -> (HashMap<VectorDimKey, usize>, usize) {
        fn footer_dims(footer: &kosha_core::Footer) -> Vec<(VectorDimKey, usize)> {
            let flat = footer
                .vector_fields
                .iter()
                .flatten()
                .map(|meta| ((meta.name.clone(), false), meta.dim as usize));
            let bags = footer
                .multi_vectors
                .iter()
                .map(|meta| ((meta.name.clone(), true), meta.dim as usize));
            flat.chain(bags).collect()
        }
        // Each source in the order the first one wins (schema, segments in
        // manifest order, buffer), read under the state lock without
        // copying the state; footers the manifest does not cache keep
        // their slot and are read after letting go of the lock.
        let mut dims = HashMap::new();
        let mut segments: Vec<Result<Vec<(VectorDimKey, usize)>, PathBuf>> = Vec::new();
        let mut buffered: Vec<(VectorDimKey, usize)> = Vec::new();
        {
            let state = handle.state.lock().unwrap();
            if let Some(schema) = &state.manifest.schema {
                for (field, &dim) in &schema.vector_dims {
                    dims.entry((field.clone(), false)).or_insert(dim as usize);
                }
                for (field, spec) in schema.embedded_fields() {
                    dims.entry((field.clone(), false))
                        .or_insert(spec.dims as usize);
                }
            }
            // The manifest's cached footer when it has one; else the local
            // footer.json, wherever the segment lives (a branch's inherited
            // segments sit under their home namespace, #208).
            for entry in &state.manifest.segments {
                segments.push(match state.manifest.segment_footer(&entry.segment_id) {
                    Some(footer) => Ok(footer_dims(footer)),
                    None => Err(state.manifest.segment_dir(
                        &self.data_dir,
                        namespace,
                        &entry.segment_id,
                    )),
                });
            }
            // Only the first parseable copy of each key can win, so a value
            // whose key is already found is not parsed (a JSON parse of
            // every buffered vector would hold the lock longer than the
            // copy this replaces). The key a value can yield is fixed by
            // its shape: `[[` only parses as a bag, any other `[` only as
            // a flat vector.
            let mut found: HashSet<(&str, bool)> = HashSet::new();
            let docs = state.buffer.iter().flat_map(|buf| &buf.documents);
            for field in docs.flat_map(|doc| &doc.fields) {
                if field.field_type != kosha_core::FieldType::Vector {
                    continue;
                }
                if let Some(bag) = vector_value_is_bag(&field.value) {
                    if found.contains(&(field.name.as_str(), bag)) {
                        continue;
                    }
                }
                let (bag, dim) = match vector_value_dim(&field.value) {
                    Some(VectorValueDim::Flat(dim)) => (false, dim),
                    Some(VectorValueDim::Bag(dim)) => (true, dim),
                    _ => continue,
                };
                if found.insert((field.name.as_str(), bag)) {
                    buffered.push(((field.name.clone(), bag), dim));
                }
            }
        }
        let mut unread = 0usize;
        for segment in segments {
            let found = match segment {
                Ok(found) => found,
                Err(seg_dir) => match kosha_segment::SegmentReader::read_footer(&seg_dir) {
                    Ok(footer) => footer_dims(&footer),
                    Err(_) => {
                        unread += 1;
                        continue;
                    }
                },
            };
            for (key, dim) in found {
                dims.entry(key).or_insert(dim);
            }
        }
        for (key, dim) in buffered {
            dims.entry(key).or_insert(dim);
        }
        (dims, unread)
    }

    /// Make an append to `namespace` acceptable without its segments being
    /// local ([`Self::append_ready`]), as far as that is possible, and say
    /// whether it now is.
    ///
    /// A pod that restarted holds neither the namespace's id index nor its
    /// vector dimensions until a write builds them, and the write path
    /// learns both only after the caller decided whether to make every
    /// segment local first: so without this the first write after every
    /// restart downloaded the whole namespace (#785's gate). Here the id
    /// index is built (or caught up) through the installed
    /// [`DocIdFetcher`], which fetches only each segment's id files
    /// ([`kosha_segment::DOC_ID_FILES`]), and the vector dimensions are
    /// learned from the segments' footers (the manifest's cached copy, or
    /// `footer.json`, fetched the same way when it is not local).
    ///
    /// A WAL recovery still waiting to delete the flushed copies of the ids
    /// it replayed needs nothing else (it resolves them through the id
    /// index), so it is resolved here too, with the flush the next write
    /// would have run.
    ///
    /// Returns `false`, leaving the caller to make the segments local, when
    /// no fetcher is installed, the namespace is unknown, or a segment's
    /// footer stayed unreadable. Concurrent callers for one namespace share
    /// one preparation: the others wait for it, then find the namespace
    /// ready.
    pub fn prepare_append(&self, namespace: &NamespaceId) -> Result<bool, KoshaError> {
        if self.append_ready(namespace) {
            return Ok(true);
        }
        let Some(fetcher) = self.doc_id_fetcher.get() else {
            return Ok(false);
        };
        let Some(handle) = self.namespaces.read().unwrap().get(namespace).cloned() else {
            return Ok(false);
        };
        let _prep = handle.append_prep.lock().unwrap();
        if self.append_ready(namespace) {
            return Ok(true);
        }
        if !handle.state.lock().unwrap().known {
            return Ok(false);
        }
        let started = Instant::now();
        self.ensure_id_index(namespace, &handle)?;
        if handle.vector_dims.lock().unwrap().is_none() {
            // The id index build fetched the footers of the segments it
            // read; a segment it already covered may still lack one.
            let footerless: Vec<PathBuf> = {
                let state = handle.state.lock().unwrap();
                state
                    .manifest
                    .segments
                    .iter()
                    .filter(|entry| state.manifest.segment_footer(&entry.segment_id).is_none())
                    .map(|entry| {
                        state
                            .manifest
                            .segment_dir(&self.data_dir, namespace, &entry.segment_id)
                    })
                    .filter(|dir| !dir.join("footer.json").is_file())
                    .collect()
            };
            let _held = if footerless.is_empty() {
                None
            } else {
                Some(fetcher.hold_doc_ids(namespace, &footerless)?)
            };
            let mut guard = handle.vector_dims.lock().unwrap();
            if guard.is_none() {
                let (dims, unread) = self.known_vector_dims(namespace, &handle);
                if unread > 0 {
                    eprintln!(
                        "WARN: namespace {}: {unread} segment footer(s) unreadable; the write \
                         falls back to making its segments local",
                        namespace.0
                    );
                    return Ok(false);
                }
                *guard = Some(dims);
            }
        }
        if self.needs_recovery_hydration(namespace) {
            // A WAL replay still has to delete the flushed copies of the
            // ids it brought back. That reads only the id index, built
            // above: resolve it with the flush the next write would run.
            let _instr = instr::flush_trigger_if_unset(instr::FlushTrigger::Recovery);
            self.flush_namespace(namespace)?;
        }
        let ready = self.append_ready(namespace);
        eprintln!(
            "namespace {}: prepared for appends from id files and footers in {} ms (ready: \
             {ready})",
            namespace.0,
            started.elapsed().as_millis()
        );
        Ok(ready)
    }

    /// Index documents into a namespace (OpenSearch `index` semantics).
    ///
    /// Same `doc_id` overwrites any prior live copy: buffered versions are
    /// dropped in place; flushed versions are marked deleted while a new
    /// immutable segment contains only the replacement documents. Incoming batches are last-write-wins
    /// on `doc_id`. New ids take the fast append path.
    /// Report write-path timings (lock wait, WAL append, flushes and WAL
    /// group commits) to `observer` from now on (#785). Set at most once;
    /// a second call is ignored.
    pub fn set_write_observer(&self, observer: Arc<dyn write_stats::WriteObserver>) {
        self.wal.set_observer(Arc::clone(&observer));
        self.observer.set(observer);
    }

    /// Drop the namespace's id index outright, set-aside copy included, as
    /// on a pod that never built one.
    #[cfg(test)]
    fn forget_id_index(&self, namespace: &NamespaceId) {
        let handle = self.ns_handle(namespace);
        let mut state = handle.state.lock().unwrap();
        state.id_index = None;
        state.id_index_base = None;
    }

    /// Fetch remote segments' id files through `fetcher` when an id index
    /// build needs segments that are not local. Set at most once; a second
    /// call is ignored.
    pub fn set_doc_id_fetcher(&self, fetcher: Arc<dyn DocIdFetcher>) {
        let _ = self.doc_id_fetcher.set(fetcher);
    }

    /// Hold remote segments local through `fetcher` while a write reads
    /// them ([`SegmentFetcher`]). Set at most once; a second call is
    /// ignored.
    pub fn set_segment_fetcher(&self, fetcher: Arc<dyn SegmentFetcher>) {
        let _ = self.segment_fetcher.set(fetcher);
    }

    /// Whether writes fetch the segments they read one at a time
    /// ([`Self::set_segment_fetcher`]), so a caller need not make them all
    /// local first.
    pub fn fetches_segments(&self) -> bool {
        self.segment_fetcher.get().is_some()
    }

    /// Where the newest live flushed copy of each of `ids` is stored, read
    /// under a brief `state` lock and no other lock: what a partial
    /// replacement merges onto unless a flush, compaction or rebase moves
    /// it before the write takes its locks (it checks again under them).
    /// Buffered ids are left out: their base is in memory. Empty without a
    /// [`SegmentFetcher`] (segments are local) or an id index.
    fn flushed_base_locations<'a>(
        &self,
        handle: &NamespaceHandle,
        namespace: &NamespaceId,
        ids: impl IntoIterator<Item = &'a DocumentId>,
    ) -> Vec<(PathBuf, u32)> {
        if self.segment_fetcher.get().is_none() {
            return Vec::new();
        }
        let state = handle.state.lock().unwrap();
        if state.id_index.is_none() {
            return Vec::new();
        }
        let buffered = state.buffer.as_ref().map(|buffer| &buffer.doc_ids);
        let mut seen = HashSet::new();
        let mut locations = Vec::new();
        for id in ids {
            if !seen.insert(id) || buffered.is_some_and(|ids| ids.contains(id)) {
                continue;
            }
            if let Some((seg, seq)) = Self::live_upsert_locations(&state, id).next_back() {
                locations.push((
                    state.manifest.segment_dir(&self.data_dir, namespace, seg),
                    seq,
                ));
            }
        }
        locations
    }

    /// Fetch and hold the stored copies at `locations` that `held` does not
    /// cover yet ([`SegmentFetcher::hold_documents`]). Call with no
    /// namespace lock held: this is where a partial replacement waits on
    /// remote storage, instead of under `writes`/`compact`/`mutation`,
    /// where the fetch of a cold segment stalled every other write to the
    /// namespace for as long as it took.
    fn prefetch_merge_bases(
        &self,
        namespace: &NamespaceId,
        locations: Vec<(PathBuf, u32)>,
        held: &mut HeldBases,
    ) -> Result<(), KoshaError> {
        let Some(fetcher) = self.segment_fetcher.get() else {
            return Ok(());
        };
        let mut by_segment: HashMap<PathBuf, Vec<u32>> = HashMap::new();
        for (dir, seq) in locations {
            if !held.covered.contains(&(dir.clone(), seq)) {
                let seqs = by_segment.entry(dir).or_default();
                if !seqs.contains(&seq) {
                    seqs.push(seq);
                }
            }
        }
        if by_segment.is_empty() {
            return Ok(());
        }
        let segments: Vec<(PathBuf, Vec<u32>)> = by_segment.into_iter().collect();
        let hold = fetcher.hold_documents(namespace, &segments)?;
        held._holds.push(hold);
        for (dir, seqs) in segments {
            for seq in seqs {
                held.covered.insert((dir.clone(), seq));
            }
        }
        Ok(())
    }

    /// A flushed base among `bases` that `held` does not cover, which the
    /// write would have to fetch under its locks; `None` when every one is
    /// covered, or without a [`SegmentFetcher`] (segments are local).
    fn uncovered_base<'a>(
        &self,
        held: &HeldBases,
        bases: impl IntoIterator<Item = &'a MergeBase>,
    ) -> Option<PathBuf> {
        self.segment_fetcher.get()?;
        bases.into_iter().find_map(|base| match base {
            MergeBase::Flushed(dir, seq) if !held.covered.contains(&(dir.clone(), *seq)) => {
                Some(dir.clone())
            }
            _ => None,
        })
    }

    /// The retryable error of a partial replacement whose bases kept moving
    /// for [`MERGE_BASE_ATTEMPTS`] attempts (409 `segment_retired`).
    fn merge_bases_moved(dir: &Path) -> KoshaError {
        KoshaError::SegmentNotFound(SegmentId(
            dir.file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default(),
        ))
    }

    /// One segment of a delete by filter: pruned by its time bounds or
    /// column stats, or held local while the filter is evaluated on it and
    /// its matches' ids and stored sizes are read, then released.
    /// `Ok(None)` with [`ScanFetch::LocalOnly`] when the segment is not
    /// local: nothing was read or fetched.
    fn scan_delete_candidate(
        &self,
        namespace: &NamespaceId,
        filter: &FilterClause,
        time_field: &str,
        candidate: &DeleteCandidate,
        fetch: ScanFetch,
    ) -> Result<Option<SegmentScan>, KoshaError> {
        let pruned = SegmentScan { result: None };
        if let Some(bounds) = candidate.time_bounds {
            if !kosha_core::manifest_entry_may_match_range(filter, time_field, bounds) {
                return Ok(Some(pruned));
            }
        }
        // G3: the same manifest-level pruning as `manifest_entry_may_match`.
        if candidate
            .key_bounds
            .as_deref()
            .is_some_and(|bounds| !kosha_core::key_bounds_may_match(filter, bounds))
        {
            return Ok(Some(pruned));
        }
        let seg_dir = &candidate.dir;
        // A segment whose column stats rule the filter out is never
        // opened. A missing or unreadable footer keeps the segment.
        let footer = candidate.footer.clone().or_else(|| {
            kosha_segment::SegmentReader::read_footer(seg_dir)
                .ok()
                .map(Arc::new)
        });
        if footer.is_some_and(|footer| !kosha_core::footer_stats_may_match(filter, &footer)) {
            return Ok(Some(pruned));
        }
        // One segment local at a time, released before the next: the
        // segments a delete reads need not fit the disk cache together.
        let _held = match (fetch, self.segment_fetcher.get()) {
            (_, None) => None,
            (ScanFetch::Fetch, Some(fetcher)) => Some(fetcher.hold_segment(namespace, seg_dir)?),
            (ScanFetch::LocalOnly, Some(fetcher)) => {
                match fetcher.hold_segment_if_local(namespace, seg_dir) {
                    Some(hold) => Some(hold),
                    None => return Ok(None),
                }
            }
        };
        let reader = kosha_segment::SegmentReader::open(seg_dir.clone())?;
        // The search path's evaluator (columnar or `filters.bin`), so a
        // delete matches exactly the documents a search would.
        let matching = reader.evaluate_filter(filter)?;
        let mut docs = Vec::new();
        for seq in matching.iter() {
            let meta = reader
                .doc_meta(seq)
                .ok_or_else(|| KoshaError::NotFound("delete doc metadata missing".into()))?;
            // `None` for a legacy segment without `doc_store.offsets`.
            let stored = reader
                .try_doc_span(seq)?
                .map_or(0, |(_, length)| u64::from(length));
            docs.push((seq, DocumentId(meta.doc_id.to_owned()), stored));
        }
        Ok(Some(SegmentScan {
            result: Some(SegmentMatches { docs }),
        }))
    }

    /// Scan `candidates` with no namespace lock held, fetching each one
    /// that is not local ([`ScanFetch::Fetch`]) into `scanned`. A segment
    /// that could not be read because a compaction or rebase retired it
    /// meanwhile is skipped (its documents are in the segment that
    /// replaced it, which the locked attempt finds unscanned); any other
    /// failure fails the delete.
    fn scan_delete_candidates_unlocked(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
        filter: &FilterClause,
        time_field: &str,
        candidates: Vec<DeleteCandidate>,
        scanned: &mut HashMap<SegmentId, SegmentScan>,
    ) -> Result<(), KoshaError> {
        for candidate in candidates {
            if scanned.contains_key(&candidate.segment_id) {
                continue;
            }
            match self.scan_delete_candidate(
                namespace,
                filter,
                time_field,
                &candidate,
                ScanFetch::Fetch,
            ) {
                Ok(Some(scan)) => {
                    scanned.insert(candidate.segment_id, scan);
                }
                Ok(None) => {}
                Err(error) => {
                    let state = handle.state.lock().unwrap();
                    if Self::in_manifest(&state, &candidate.segment_id) {
                        return Err(error);
                    }
                }
            }
        }
        Ok(())
    }

    /// The segments of `state`'s manifest, as a delete by filter scans
    /// them.
    fn delete_candidates_in(
        &self,
        state: &NamespaceState,
        namespace: &NamespaceId,
    ) -> Vec<DeleteCandidate> {
        state
            .manifest
            .segments
            .iter()
            .map(|entry| DeleteCandidate {
                segment_id: entry.segment_id.clone(),
                time_bounds: entry.time_bounds,
                key_bounds: entry.key_bounds.clone(),
                dir: state
                    .manifest
                    .segment_dir(&self.data_dir, namespace, &entry.segment_id),
                footer: state.manifest.segment_footer_arc(&entry.segment_id),
            })
            .collect()
    }

    fn in_manifest(state: &NamespaceState, segment: &SegmentId) -> bool {
        state
            .manifest
            .segments
            .iter()
            .any(|e| &e.segment_id == segment)
    }

    /// Whether an id index build fetches the id files of segments that are
    /// not local ([`Self::set_doc_id_fetcher`]), rather than failing on them.
    pub fn fetches_doc_ids(&self) -> bool {
        self.doc_id_fetcher.get().is_some()
    }

    fn observe_stage(
        &self,
        namespace: &NamespaceId,
        stage: write_stats::WriteStage,
        started: Instant,
    ) {
        self.observe_duration(namespace, stage, started.elapsed());
    }

    fn observe_duration(
        &self,
        namespace: &NamespaceId,
        stage: write_stats::WriteStage,
        elapsed: Duration,
    ) {
        if let Some(observer) = self.observer.get() {
            observer.stage(namespace, stage, elapsed);
        }
    }

    pub fn index_documents(
        &self,
        namespace: NamespaceId,
        documents: Vec<Document>,
    ) -> Result<usize, KoshaError> {
        let ns = namespace.clone();
        let (count, needs_flush) = self.index_documents_deferred(namespace, documents)?;
        if needs_flush {
            self.flush_for_write(&ns)?;
        }
        Ok(count)
    }

    /// Append-only fast path (#703) for workloads with guaranteed-unique
    /// document ids (e.g. log events with freshly generated ids): skips
    /// `IdIndex` hydration and flushed-id collision lookups while preserving
    /// full WAL durability, schema/vector checks, and flush triggers.
    pub fn index_documents_append_only(
        &self,
        namespace: NamespaceId,
        documents: Vec<Document>,
    ) -> Result<usize, KoshaError> {
        let ns = namespace.clone();
        let (count, needs_flush) =
            self.index_documents_deferred_append_only(namespace, documents)?;
        if needs_flush {
            self.flush_for_write(&ns)?;
        }
        Ok(count)
    }

    /// The flush a write runs (or joins) because its namespace crossed a
    /// flush trigger, timed as the write's `flush` stage.
    pub fn flush_for_write(&self, namespace: &NamespaceId) -> Result<(), KoshaError> {
        let _instr = instr::flush_trigger_if_unset(instr::FlushTrigger::Threshold);
        let flushing = Instant::now();
        let flushed = self.flush_namespace(namespace);
        self.observe_stage(namespace, write_stats::WriteStage::Flush, flushing);
        flushed
    }

    /// [`Self::index_documents`] without the threshold flush: returns the
    /// documents accepted and whether the namespace's buffer is now due
    /// for a flush (`flush_threshold` documents or `flush_bytes` bytes).
    /// The caller flushes, now or on another thread (#785: the server
    /// flushes and publishes in the background so writes stop queueing
    /// behind segment builds and manifest publications). The write is
    /// durable and visible either way.
    pub fn index_documents_deferred(
        &self,
        namespace: NamespaceId,
        documents: Vec<Document>,
    ) -> Result<(usize, bool), KoshaError> {
        self.index_documents_deferred_mode(namespace, documents, false)
    }

    /// Append-only variant of [`Self::index_documents_deferred`] (#703): skips
    /// `IdIndex` catch-up and flushed-id lookup for guaranteed-unique ids.
    pub fn index_documents_deferred_append_only(
        &self,
        namespace: NamespaceId,
        documents: Vec<Document>,
    ) -> Result<(usize, bool), KoshaError> {
        self.index_documents_deferred_mode(namespace, documents, true)
    }

    fn index_documents_deferred_mode(
        &self,
        namespace: NamespaceId,
        documents: Vec<Document>,
        append_only: bool,
    ) -> Result<(usize, bool), KoshaError> {
        let documents = if append_only {
            documents
        } else {
            dedupe_documents_last_wins(documents)
        };
        let count = documents.len();
        if count == 0 {
            return Ok((0, false));
        }

        let ids: Vec<DocumentId> = if append_only {
            Vec::new()
        } else {
            documents.iter().map(|doc| doc.id.clone()).collect()
        };
        let _trace = self.trace_write(&namespace, write_stats::WriteKind::Upsert);
        let handle = self.ns_handle(&namespace);
        let wal = self.wal.stripe_for(&namespace);
        // Encode (and compress) the WAL record before taking any lock: it
        // is the CPU-heavy part of an append, and concurrent writers to
        // one namespace would otherwise take turns at it.
        let (documents, encoded) = if self.wal_enabled {
            let record = kosha_core::WalRecord::new(namespace.clone(), documents);
            let encoded = wal.encode(&record);
            (record.documents, Some(encoded))
        } else {
            (documents, None)
        };

        // The id index is brought up to date before `writes` is taken, never
        // under it: after a compaction replaced segments it has to read the
        // ids of the merged segment (fetching its id file from storage), and
        // every other write to the namespace queues on `writes`. If a
        // manifest change sets the index aside again while this write waits
        // for the lock, it lets go and catches up again.
        let (mut lock_wait, mut indexing) = (Duration::ZERO, None);
        let (writes, mut state) = loop {
            if !append_only {
                let started = Instant::now();
                if self.ensure_id_index(&namespace, &handle)? {
                    indexing = Some(indexing.unwrap_or_default() + started.elapsed());
                }
            }
            let waited = Instant::now();
            let writes = write_stats::lock_timed(&handle.writes);
            lock_wait += waited.elapsed();
            Self::refuse_sharded_root(&handle, &namespace)?;
            if self.needs_recovery_hydration(&namespace) {
                let _instr = instr::flush_trigger_if_unset(instr::FlushTrigger::Recovery);
                self.flush_namespace(&namespace)?;
            }
            self.check_vector_dims(&namespace, &handle, &documents)?;
            self.check_total_fields_limit(&namespace, &handle, &documents)?;
            let state = handle.state.lock().unwrap();
            if append_only || state.id_index.is_some() {
                break (writes, state);
            }
        };
        self.observe_duration(&namespace, write_stats::WriteStage::LockWait, lock_wait);
        if let Some(indexing) = indexing {
            self.observe_duration(&namespace, write_stats::WriteStage::IdIndex, indexing);
        }
        let collides = if append_only {
            false
        } else {
            Self::has_flushed_ids_in(&mut state, &namespace, &self.data_dir, &ids)?
        };
        if collides && !self.buffered_upserts {
            drop(state);
            drop(writes);
            return Ok((self.upsert_documents(namespace, documents, false)?, false));
        }
        let Some(encoded) = encoded else {
            drop(writes);
            let needs_flush =
                self.apply_indexed(&mut state, &namespace, NOT_IN_WAL, documents, collides);
            return Ok((count, needs_flush));
        };

        // Group commit (#785): take this write's place in the WAL order
        // under `writes`, then release every lock while the commit (an
        // fsync, or an S3 PUT in s3 mode) is in flight. Concurrent writers
        // to this namespace, not just to others, then share one commit
        // instead of paying a full round trip each in turn. The documents
        // stay out of the buffer, invisible, until the record is durable,
        // and writers apply in LSN order, so the buffer always matches
        // what WAL replay would rebuild.
        let lsn = wal.enqueue(encoded);
        state.inflight.insert(lsn);
        // Leaves `inflight` when dropped, on every path out (an error or a
        // panic included), so a failed write never blocks later ones.
        let inflight = InflightWrite {
            handle: &handle,
            lsn,
        };
        drop(state);
        drop(writes);
        let appending = Instant::now();
        let durable = wal.wait_durable(lsn);
        self.observe_stage(&namespace, write_stats::WriteStage::WalAppend, appending);
        // Sharding v2 P2-4: re-verify writer-lease ownership AFTER WAL
        // durability and BEFORE applying to the memtable or acknowledging the
        // write, so a pod that lost its lease during `wait_durable` never acks
        // a write a successor cannot see.
        let durable = durable.and_then(|_| {
            let check = self.post_durable_lease_check.lock().unwrap().clone();
            if let Some(check) = check {
                check(&namespace)?;
            }
            Ok(())
        });
        let mut state = loop {
            let state = handle
                .applied
                .wait_while(handle.state.lock().unwrap(), |state| {
                    state.inflight.first() != Some(&lsn)
                })
                .unwrap();
            if durable.is_err() || append_only || state.id_index.is_some() {
                break state;
            }
            drop(state);
            // From here on the record is durable: an error says so
            // (`after_durable`), the write may have taken effect.
            self.ensure_id_index(&namespace, &handle)
                .map_err(KoshaError::after_durable)?;
        };
        let applied = durable.and_then(|_| {
            let mut after_durable = || {
                // Seam: a failure once the record is durable.
                fail::fail_point!("write.after_durable", |_| Err(
                    KoshaError::storage_unavailable("injected failure after the WAL append", false)
                ));
                state.wal_sequence = state.wal_sequence.max(lsn);
                // A flush may have taken a buffered copy of one of these
                // ids meanwhile. The record is durable (replay is
                // last-write-wins), so either publish through the upsert
                // path or mark buffered upserts pending for the next flush
                // pass.
                if append_only {
                    Ok(false)
                } else {
                    Self::has_flushed_ids_in(&mut state, &namespace, &self.data_dir, &ids)
                }
            };
            after_durable().map_err(KoshaError::after_durable)
        });
        let mut documents = Some(documents);
        let outcome = match applied {
            // A manifest adopted while the record was in flight (an
            // indexer read it from the WAL and committed it) holds it.
            Ok(_) if lsn <= state.committed_through => Ok(Some(false)),
            Ok(true) if !self.buffered_upserts => Ok(None),
            Ok(collides_now) => Ok(Some(self.apply_indexed(
                &mut state,
                &namespace,
                lsn,
                documents.take().unwrap_or_default(),
                collides || collides_now,
            ))),
            Err(error) => Err(error),
        };
        drop(state);
        drop(inflight);
        match (outcome?, documents) {
            (Some(needs_flush), _) => Ok((count, needs_flush)),
            // Out of `inflight` first: the upsert path drains it.
            (None, documents) => Ok((
                self.upsert_documents(namespace, documents.unwrap_or_default(), false)
                    .map_err(KoshaError::after_durable)?,
                false,
            )),
        }
    }

    /// Effective document flush threshold for `state`: fixed `flush_threshold`
    /// unless `adaptive_flush` is enabled, in which case sustained ingest
    /// rates scale the threshold up toward `adaptive_flush_max_docs` (~1s of
    /// buffered events, bounded by `flush_bytes`) to prevent micro-segment
    /// sprawl (#703).
    fn effective_doc_threshold(&self, state: &NamespaceState) -> usize {
        if !self.adaptive_flush {
            return self.flush_threshold;
        }
        let elapsed = state.rate_window_start.elapsed().as_secs_f64();
        let live_rate = if state.rate_window_docs > 0 {
            state.rate_window_docs as f64 / elapsed.max(0.05)
        } else {
            0.0
        };
        let rate = state.ingest_rate_ewma.max(live_rate);
        let ceiling = self.adaptive_flush_max_docs.max(self.flush_threshold);
        (rate.ceil() as usize).clamp(self.flush_threshold, ceiling)
    }

    /// Effective auto-flush triggers `(doc_threshold, flush_bytes)` for
    /// `namespace` (accounting for `KOSHA_ADAPTIVE_FLUSH` when active).
    pub fn effective_flush_triggers(&self, namespace: &NamespaceId) -> (usize, u64) {
        if !self.adaptive_flush {
            return (self.flush_threshold, self.flush_bytes);
        }
        let handle = self.namespaces.read().unwrap().get(namespace).cloned();
        let docs = handle
            .map(|h| self.effective_doc_threshold(&h.state.lock().unwrap()))
            .unwrap_or(self.flush_threshold);
        (docs, self.flush_bytes)
    }

    /// Put an acknowledged batch, the write at WAL sequence `seq`, into
    /// the namespace buffer; whether the buffer is now due for a flush
    /// (`flush_threshold` documents or `flush_bytes` bytes).
    fn apply_indexed(
        &self,
        state: &mut NamespaceState,
        namespace: &NamespaceId,
        seq: u64,
        documents: Vec<Document>,
        collides: bool,
    ) -> bool {
        if collides {
            state.buffered_upserts_pending = true;
        }
        // Only scan `buf.documents` when an incoming id actually collides with
        // an already-buffered doc (#703): turns O(N^2) large-buffer ingest into O(N).
        if let Some(buf) = state.buffer.as_mut() {
            if buf.has_any_id(&documents) {
                let id_set: HashSet<&DocumentId> = documents.iter().map(|doc| &doc.id).collect();
                buf.replace_ids(&id_set);
            }
        }
        let batch_len = documents.len();
        if self.adaptive_flush {
            state.rate_window_docs += batch_len;
            let now = Instant::now();
            let elapsed = now.duration_since(state.rate_window_start);
            if elapsed >= Duration::from_millis(250) {
                let rate = state.rate_window_docs as f64 / elapsed.as_secs_f64();
                state.ingest_rate_ewma = if state.ingest_rate_ewma == 0.0 {
                    rate
                } else {
                    0.7 * rate + 0.3 * state.ingest_rate_ewma
                };
                state.rate_window_start = now;
                state.rate_window_docs = 0;
            }
        }
        if self.wal_enabled && seq != NOT_IN_WAL {
            state.native_applied_sequence = state.native_applied_sequence.max(seq);
        }
        let threshold = self.effective_doc_threshold(state);
        state.known = true;
        state.tail_epoch += 1;
        if !state.recovered_versioned_tombstones.is_empty() {
            for doc in &documents {
                state.recovered_versioned_tombstones.remove(&doc.id);
            }
        }
        let buf = Self::buffer_mut_in(state, namespace.clone(), &self.data_dir, &self.bm25_params);
        buf.push_write(seq, documents);
        buf.documents.len() >= threshold
            || (self.flush_bytes > 0 && buf.approx_bytes >= self.flush_bytes)
    }

    /// The auto-flush triggers: `(flush_threshold, flush_bytes)`.
    pub fn flush_triggers(&self) -> (usize, u64) {
        (self.flush_threshold, self.flush_bytes)
    }

    /// Whether an append to `namespace` can be accepted without its
    /// segments being local (#785): the id index and the vector dimensions
    /// a write checks against are already built in memory, and no WAL
    /// recovery is waiting to tombstone flushed copies. A write that
    /// collides with a flushed id builds a new segment and tombstones the
    /// old copies by position, which reads no old segment. Otherwise the
    /// caller makes every segment local first.
    ///
    /// An index a manifest change set aside counts as built when a
    /// [`DocIdFetcher`] is installed: the write catches it up by fetching
    /// only the id files of the segments it has not seen (after a
    /// compaction, the merged segment), not by making every segment local.
    pub fn append_ready(&self, namespace: &NamespaceId) -> bool {
        let Some(handle) = self.namespaces.read().unwrap().get(namespace).cloned() else {
            return false;
        };
        let catch_up = self.doc_id_fetcher.get().is_some();
        let ready = {
            let state = handle.state.lock().unwrap();
            state.known
                && (state.id_index.is_some()
                    || (catch_up && (state.id_index_base.is_some() || state.id_index_catching_up)))
                && !state.replay_required
                && state.recovered_deletes.is_empty()
                && state.recovered_versioned_tombstones.is_empty()
        };
        ready && handle.vector_dims.lock().unwrap().is_some()
    }

    /// Replace documents by id with atomic mark-deleted + append publication.
    ///
    /// Immutable segments keep their other live documents unchanged. Partial
    /// replacements merge fields onto the latest copy (OpenSearch `_update`
    /// semantics). The replacement segment and old-copy deletions become
    /// visible in one manifest update and survive restart together.
    pub fn replace_documents(
        &self,
        namespace: NamespaceId,
        documents: Vec<Document>,
    ) -> Result<usize, KoshaError> {
        self.upsert_documents(namespace, documents, true)
    }

    /// Atomic partial replacement with `if_exists` and field removal (#983).
    ///
    /// Evaluated entirely under the namespace writer + compaction + mutation
    /// locks so concurrent deletes can never be resurrected by a racing patch.
    /// When `if_exists` is `true`, documents that do not exist (neither in the
    /// write buffer, nor in any live un-tombstoned segment, nor applied earlier
    /// in the same batch) are skipped and reported with status `"skipped"`;
    /// when every item is skipped, no WAL entry, segment, or manifest version
    /// is written.
    pub fn replace_documents_with_options(
        &self,
        namespace: NamespaceId,
        items: Vec<(Document, Vec<String>)>,
        if_exists: bool,
    ) -> Result<(usize, Vec<kosha_core::WriteItemResult>), KoshaError> {
        if items.is_empty() {
            return Ok((0, Vec::new()));
        }

        let _trace = self.trace_write(&namespace, write_stats::WriteKind::Patch);
        let handle = self.ns_handle(&namespace);
        // The stored copies this write merges onto, fetched and held before
        // the write locks (see `prefetch_merge_bases`); held to the end.
        let mut held = HeldBases::default();
        let mut attempt = 0;
        let (_writes, _compact, _mutation, lookups) = loop {
            attempt += 1;
            self.ensure_id_index(&namespace, &handle)?;
            let wanted =
                self.flushed_base_locations(&handle, &namespace, items.iter().map(|(d, _)| &d.id));
            self.prefetch_merge_bases(&namespace, wanted, &mut held)?;
            let writes = Self::lock_writes(&handle);
            Self::refuse_sharded_root(&handle, &namespace)?;
            if self.needs_recovery_hydration(&namespace) {
                let _instr = instr::flush_trigger_if_unset(instr::FlushTrigger::Recovery);
                self.flush_namespace(&namespace)?;
            }
            let compact = write_stats::lock_timed(&handle.compact);
            let mutation = write_stats::lock_timed(&handle.mutation);
            let state = handle.state.lock().unwrap();
            if state.id_index.is_some() {
                // Old locations and merge bases of each distinct id, read
                // under this lock hold instead of from a copy of the whole
                // state (see `upsert_documents_with_hook`).
                let params = self.segment_params_in(&state);
                let buffered =
                    Self::newest_buffered(state.buffer.as_ref(), items.iter().map(|(d, _)| &d.id));
                let mut locations: Vec<(SegmentId, u32)> = Vec::new();
                let mut bases: HashMap<DocumentId, MergeBase> = HashMap::new();
                for (doc, _) in &items {
                    if bases.contains_key(&doc.id) {
                        continue;
                    }
                    let from = locations.len();
                    locations.extend(
                        Self::live_upsert_locations(&state, &doc.id)
                            .map(|(seg, seq)| (seg.clone(), seq)),
                    );
                    let base = self.merge_base_in(
                        &state,
                        &namespace,
                        buffered.get(&doc.id).copied(),
                        locations[from..].last().map(|(seg, seq)| (seg, *seq)),
                    );
                    bases.insert(doc.id.clone(), base);
                }
                drop(buffered);
                drop(state);
                // A base that moved since the prefetch (a flush, compaction
                // or rebase in between) is not fetched here, under the
                // locks: let go of them and fetch it first.
                if let Some(moved) = self.uncovered_base(&held, bases.values()) {
                    drop((mutation, compact, writes));
                    if attempt >= MERGE_BASE_ATTEMPTS {
                        return Err(Self::merge_bases_moved(&moved));
                    }
                    write_stats::note_resolve_retry();
                    continue;
                }
                break (writes, compact, mutation, (params, locations, bases));
            }
        };
        let (params, locations, mut bases) = lookups;
        // Same seam as the merge upsert's: old locations and merge bases are
        // read, no segment opened yet.
        fail::fail_point!("upsert.before_io");
        self.read_flushed_bases(&namespace, bases.values_mut())?;

        let mut in_batch: HashMap<DocumentId, Vec<kosha_core::Field>> = HashMap::new();
        let mut applied_order: Vec<DocumentId> = Vec::new();
        let mut results: Vec<kosha_core::WriteItemResult> = Vec::with_capacity(items.len());

        for (doc, remove_fields) in items {
            let doc_id = doc.id.clone();
            let base_fields = if let Some(prev) = in_batch.get(&doc_id) {
                Some(prev.clone())
            } else {
                // A repeat of an id lands here only when its first
                // occurrence found no copy (an applied one is in
                // `in_batch`), so a repeat merges onto nothing as well.
                match bases.remove(&doc_id).unwrap_or(MergeBase::Absent) {
                    MergeBase::Buffered(fields) => Some(fields),
                    MergeBase::Flushed(path, seq) => Some(Self::flushed_fields(path, seq)?),
                    MergeBase::Absent => None,
                }
            };

            let merged_fields = match base_fields {
                Some(base) => merge_fields_with_removals(base, doc.fields, &remove_fields),
                None if if_exists => {
                    results.push(kosha_core::WriteItemResult {
                        id: doc_id.0,
                        status: kosha_core::WriteDecision::Skipped.as_str().into(),
                    });
                    continue;
                }
                None => merge_fields_with_removals(Vec::new(), doc.fields, &remove_fields),
            };

            if !in_batch.contains_key(&doc_id) {
                applied_order.push(doc_id.clone());
            }
            in_batch.insert(doc_id.clone(), merged_fields);
            results.push(kosha_core::WriteItemResult {
                id: doc_id.0,
                status: kosha_core::WriteDecision::Applied.as_str().into(),
            });
        }

        let mut replacements: Vec<Document> = applied_order
            .into_iter()
            .filter_map(|id| in_batch.remove(&id).map(|fields| Document { id, fields }))
            .collect();
        // G2 phase B: a clustered namespace's segment is written in key
        // order (no-op with the switch off).
        {
            // G2 phase B sort reads the manifest under a short state hold
            // (main no longer copies the state for a write; `writes`,
            // `compact` and `mutation` are still held, so the layout key
            // cannot change before the segment is written).
            let state = handle.state.lock().unwrap();
            layout_compaction::sort_flush_docs(
                &state.manifest,
                self.compaction_policy
                    .layout
                    .active(&namespace.0, &state.manifest),
                &mut replacements,
                None,
            );
        }

        if replacements.is_empty() {
            return Ok((0, results));
        }

        self.check_vector_dims(&namespace, &handle, &replacements)?;
        self.check_total_fields_limit(&namespace, &handle, &replacements)?;

        let count = replacements.len();
        let instr_stage = write_stats::hold_stage(write_stats::HoldStage::WalAppend);
        let sequence = if self.wal_enabled {
            self.wal.append(&namespace, &replacements)?
        } else {
            params.wal_sequence
        };
        drop(instr_stage);
        let _instr_stage = write_stats::hold_stage(write_stats::HoldStage::SegmentWrite);
        let seg_id = SegmentId(format!(
            "{}-upsert-{}",
            namespace.0.replace('/', "_"),
            uuid::Uuid::new_v4().simple()
        ));
        let time_field = params.time_field;
        let seg_dir = self.data_dir.join(&namespace.0).join(&seg_id.0);
        let mut writer = self.apply_segment_format(
            SegmentWriter::new(seg_id.clone(), seg_dir.clone())
                .with_analysis(&params.analysis)
                .with_time_field(&time_field),
        );
        for doc in &replacements {
            writer.add_document(doc.id.clone(), doc.fields.clone());
        }
        let footer = writer.finalize(params.bm25)?;
        let size_bytes = segment_dir_bytes(&seg_dir);
        // instr: a segment this request wrote itself (not a flush pass).
        if let Some(bytes) = size_bytes {
            instr::record_flushed_segment(bytes);
        }
        instr::record_flush_with(instr::FlushTrigger::Patch, 1, replacements.len());
        let _instr_apply = write_stats::hold_stage(write_stats::HoldStage::Apply);
        let origin = self.wal.origin_for(&namespace).to_owned();
        let mut state = handle.state.lock().unwrap();
        let ids: HashSet<_> = replacements.iter().map(|doc| &doc.id).collect();
        Self::drop_buffered_ids(&mut state, &ids);
        for id in &ids {
            state.manifest.versioned_tombstones.remove(&id.0);
            state.recovered_versioned_tombstones.remove(*id);
        }
        state.tail_epoch += 1;
        for (segment, seq) in locations {
            state.tombstones.entry(segment).or_default().insert(seq);
        }
        Self::remember_flushed_ids_in(&mut state, &seg_id, &replacements);
        state.unpublished_flushes.push(UnpublishedFlush {
            segment: seg_id.clone(),
            origin: origin.clone(),
            seqs: vec![
                if self.wal_enabled {
                    sequence
                } else {
                    NOT_IN_WAL
                };
                replacements.len()
            ],
        });
        let entry = ManifestEntry::from_footer(&footer, &time_field)
            .with_key_bounds(&footer, &state.manifest.layout_key_columns())
            .with_size_bytes(size_bytes);
        let entry = layout_compaction::place_flushed(
            entry,
            &state.manifest,
            self.compaction_policy
                .layout
                .active(&namespace.0, &state.manifest),
            &replacements,
        );
        state.manifest.segments.push(entry);
        // Written under an older schema than the one now in force (a
        // flush or merge that began before indexing was enabled for a
        // field): pending for that field (`kosha_core::reindex`).
        state
            .manifest
            .note_segment_indexing(&footer.segment_id, &footer.unindexed_fields);
        state.manifest.remember_segment_footer(footer);
        state.manifest.version += 1;
        state.manifest.tombstones = state.tombstones.clone();
        state.wal_sequence = state.wal_sequence.max(sequence);
        if self.wal_enabled {
            state.native_applied_sequence = state.native_applied_sequence.max(sequence);
        }
        if state.buffer.as_ref().is_none_or(|b| b.documents.is_empty()) {
            state.manifest.record_wal_checkpoint(origin, sequence);
        }
        state.known = true;
        Ok((count, results))
    }

    /// Estimate the complete documents a partial replacement would write.
    /// This is a read-only preflight so a namespace-level quota can check
    /// all shards before the first shard is written.
    pub fn merged_replacement_bytes(
        &self,
        namespace: &NamespaceId,
        documents: Vec<Document>,
    ) -> Result<u64, KoshaError> {
        let items = documents.into_iter().map(|d| (d, Vec::new())).collect();
        self.merged_replacement_bytes_with_options(namespace, items, false)
    }

    /// Variant of [`Self::merged_replacement_bytes`] honoring `remove_fields`
    /// and `if_exists` (#983).
    ///
    /// Takes `compact` + `mutation` but not `writes`: a write can change
    /// the buffer between this estimate and the replacement it sizes, so
    /// the buffered base read here can be stale. Use it for the quota
    /// estimate only, never as the replacement's content.
    pub fn merged_replacement_bytes_with_options(
        &self,
        namespace: &NamespaceId,
        items: Vec<(Document, Vec<String>)>,
        if_exists: bool,
    ) -> Result<u64, KoshaError> {
        let _trace = self.trace_write(namespace, write_stats::WriteKind::Patch);
        let handle = self.ns_handle(namespace);
        // As in `replace_documents_with_options`: the bases are fetched and
        // held before `compact`/`mutation`, never under them.
        let mut held = HeldBases::default();
        let mut attempt = 0;
        let (_compact, _mutation, mut bases) = loop {
            attempt += 1;
            self.ensure_id_index(namespace, &handle)?;
            let wanted =
                self.flushed_base_locations(&handle, namespace, items.iter().map(|(d, _)| &d.id));
            self.prefetch_merge_bases(namespace, wanted, &mut held)?;
            let compact = write_stats::lock_timed(&handle.compact);
            let mutation = write_stats::lock_timed(&handle.mutation);
            self.ensure_id_index(namespace, &handle)?;
            // What each item merges onto, read under the state lock (not a
            // copy of the whole state: its buffer alone can be a flush round
            // of documents).
            let bases: Vec<Option<MergeBase>> = {
                let state = handle.state.lock().unwrap();
                let buffered =
                    Self::newest_buffered(state.buffer.as_ref(), items.iter().map(|(d, _)| &d.id));
                items
                    .iter()
                    .map(|(doc, _)| {
                        let latest = Self::live_upsert_locations(&state, &doc.id)
                            .next_back()
                            .filter(|_| !state.recovered_deletes.contains_key(&doc.id));
                        let buffered = buffered.get(&doc.id).copied();
                        if if_exists && buffered.is_none() && latest.is_none() {
                            return None;
                        }
                        Some(self.merge_base_in(&state, namespace, buffered, latest))
                    })
                    .collect()
            };
            if let Some(moved) = self.uncovered_base(&held, bases.iter().flatten()) {
                drop((mutation, compact));
                if attempt >= MERGE_BASE_ATTEMPTS {
                    return Err(Self::merge_bases_moved(&moved));
                }
                write_stats::note_resolve_retry();
                continue;
            }
            break (compact, mutation, bases);
        };
        self.read_flushed_bases(namespace, bases.iter_mut().flatten())?;
        items
            .into_iter()
            .zip(bases)
            .try_fold(0u64, |bytes, ((mut doc, remove_fields), base)| {
                let Some(base) = base else {
                    return Ok(bytes);
                };
                self.merge_replacement_with_removals(base, &mut doc, &remove_fields)?;
                Ok(bytes.saturating_add(approx_document_bytes(&doc)))
            })
    }

    fn live_upsert_locations<'a>(
        snapshot: &'a NamespaceState,
        id: &DocumentId,
    ) -> impl DoubleEndedIterator<Item = (&'a SegmentId, u32)> {
        snapshot
            .id_index
            .as_ref()
            .unwrap()
            .get(id)
            .filter(|(seg, seq)| {
                !snapshot
                    .tombstones
                    .get(*seg)
                    .is_some_and(|ids| ids.contains(seq))
            })
    }

    /// The newest buffered copy of each of `ids` that is buffered, found
    /// in one pass from the end of the buffer. No pass at all when none
    /// is: `doc_ids` holds exactly the buffered ids (`retain` rebuilds it
    /// whenever it dropped an id a duplicate still holds).
    fn newest_buffered<'a, 'b>(
        buffer: Option<&'a NamespaceBuffer>,
        ids: impl IntoIterator<Item = &'b DocumentId>,
    ) -> HashMap<&'a DocumentId, &'a Document> {
        let mut found = HashMap::new();
        let Some(buffer) = buffer else {
            return found;
        };
        let wanted: HashSet<&DocumentId> = ids
            .into_iter()
            .filter(|id| buffer.doc_ids.contains(*id))
            .collect();
        if wanted.is_empty() {
            return found;
        }
        for doc in buffer.documents.iter().rev() {
            if wanted.contains(&doc.id) {
                found.entry(&doc.id).or_insert(doc);
                if found.len() == wanted.len() {
                    break;
                }
            }
        }
        found
    }

    /// What a partial replacement of an id patches, read under the state
    /// lock: the newest buffered copy's fields, else where the newest live
    /// flushed copy (`latest`) is stored.
    fn merge_base_in(
        &self,
        state: &NamespaceState,
        namespace: &NamespaceId,
        buffered: Option<&Document>,
        latest: Option<(&SegmentId, u32)>,
    ) -> MergeBase {
        match (buffered, latest) {
            (Some(doc), _) => MergeBase::Buffered(doc.fields.clone()),
            (None, Some((seg, seq))) => MergeBase::Flushed(
                state.manifest.segment_dir(&self.data_dir, namespace, seg),
                seq,
            ),
            (None, None) => MergeBase::Absent,
        }
    }

    /// Read every [`MergeBase::Flushed`] of `bases` into
    /// [`MergeBase::Buffered`], each segment opened once. Reads local bytes
    /// only: with a [`SegmentFetcher`] the caller fetched and holds every
    /// base ([`Self::prefetch_merge_bases`], checked under its locks by
    /// [`Self::uncovered_base`]); without one, segments are local. Opens
    /// just the doc store (`doc_store.offsets` + the records), which is all
    /// a fetch of the documents' byte ranges makes local.
    fn read_flushed_bases<'a>(
        &self,
        _namespace: &NamespaceId,
        bases: impl IntoIterator<Item = &'a mut MergeBase>,
    ) -> Result<(), KoshaError> {
        let mut by_segment: HashMap<PathBuf, Vec<&'a mut MergeBase>> = HashMap::new();
        for base in bases {
            if let MergeBase::Flushed(path, _) = base {
                by_segment.entry(path.clone()).or_default().push(base);
            }
        }
        for (path, bases) in by_segment {
            let reader = Self::open_doc_store_reader(path)?;
            for base in bases {
                if let MergeBase::Flushed(_, seq) = *base {
                    let fields = reader
                        .doc_record_full(seq)?
                        .ok_or_else(|| KoshaError::NotFound("replacement document missing".into()))?
                        .fields;
                    *base = MergeBase::Buffered(fields);
                }
            }
        }
        Ok(())
    }

    /// The fields of a flushed copy, read from its segment (a base
    /// [`Self::read_flushed_bases`] has not read).
    fn flushed_fields(path: PathBuf, seq: u32) -> Result<Vec<kosha_core::Field>, KoshaError> {
        let reader = Self::open_doc_store_reader(path)?;
        Ok(reader
            .doc_record_full(seq)?
            .ok_or_else(|| KoshaError::NotFound("replacement document missing".into()))?
            .fields)
    }

    /// A reader of `segment_dir` that opens only its doc store: neither
    /// `inverted.idx` nor vector files, which a merge base never reads.
    fn open_doc_store_reader(
        segment_dir: PathBuf,
    ) -> Result<kosha_segment::SegmentReader, KoshaError> {
        kosha_segment::SegmentReader::open_with_arc_footer_lazy(
            segment_dir,
            false,
            None,
            None,
            false,
            true,
        )
    }

    fn merge_replacement_with_removals(
        &self,
        base: MergeBase,
        doc: &mut Document,
        remove_fields: &[String],
    ) -> Result<(), KoshaError> {
        let fields = match base {
            MergeBase::Buffered(fields) => fields,
            MergeBase::Flushed(path, seq) => Self::flushed_fields(path, seq)?,
            MergeBase::Absent => {
                if !remove_fields.is_empty() {
                    doc.fields = merge_fields_with_removals(
                        Vec::new(),
                        std::mem::take(&mut doc.fields),
                        remove_fields,
                    );
                }
                return Ok(());
            }
        };
        doc.fields =
            merge_fields_with_removals(fields, std::mem::take(&mut doc.fields), remove_fields);
        Ok(())
    }

    /// Drop the buffered copies of `ids`, which a write that built its own
    /// segment replaced. The buffer is not walked when none of them is
    /// buffered (`doc_ids` holds exactly the buffered ids, see
    /// [`Self::newest_buffered`]); `retain` would keep everything then.
    fn drop_buffered_ids(state: &mut NamespaceState, ids: &HashSet<&DocumentId>) {
        if let Some(buffer) = state.buffer.as_mut() {
            if ids.iter().any(|id| buffer.doc_ids.contains(*id)) {
                buffer.retain(|doc, _| !ids.contains(&doc.id));
            }
        }
    }

    /// What a write that builds its own segment needs from the namespace
    /// state after it lets go of the state lock.
    fn segment_params_in(&self, state: &NamespaceState) -> SegmentParams {
        SegmentParams {
            wal_sequence: state.wal_sequence,
            analysis: state.manifest.analysis_config(),
            time_field: state.manifest.effective_time_field().to_string(),
            bm25: state
                .buffer
                .as_ref()
                .map(|b| b.bm25_params.clone())
                .unwrap_or_else(|| self.bm25_params.clone()),
        }
    }

    /// Mark prior copies deleted and write only the incoming documents. When `merge` is true, patch fields onto the latest existing
    /// copy (`/replace`); when false, the incoming document fully replaces it
    /// (`/index` upsert).
    fn upsert_documents(
        &self,
        namespace: NamespaceId,
        documents: Vec<Document>,
        merge: bool,
    ) -> Result<usize, KoshaError> {
        self.upsert_documents_with_hook(namespace, documents, merge, || {})
    }

    fn upsert_documents_with_hook(
        &self,
        namespace: NamespaceId,
        documents: Vec<Document>,
        merge: bool,
        before_io: impl FnOnce(),
    ) -> Result<usize, KoshaError> {
        if documents.is_empty() {
            return Ok(0);
        }

        let documents = dedupe_documents_last_wins(documents);
        let count = documents.len();
        let _trace = self.trace_write(
            &namespace,
            if merge {
                write_stats::WriteKind::Patch
            } else {
                write_stats::WriteKind::Upsert
            },
        );
        let handle = self.ns_handle(&namespace);
        // Catch the id index up before taking `writes` (see
        // `index_documents_deferred`); `compact` then keeps a rebase from
        // setting it aside again, so only a restore can, and that retries.
        // A merge's bases are fetched and held before the write locks (see
        // `prefetch_merge_bases`); held to the end.
        let mut held = HeldBases::default();
        let mut attempt = 0;
        let (_writes, _compact, _mutation, lookups) = loop {
            attempt += 1;
            self.ensure_id_index(&namespace, &handle)?;
            if merge {
                let wanted = self.flushed_base_locations(
                    &handle,
                    &namespace,
                    documents.iter().map(|d| &d.id),
                );
                self.prefetch_merge_bases(&namespace, wanted, &mut held)?;
            }
            let writes = Self::lock_writes(&handle);
            Self::refuse_sharded_root(&handle, &namespace)?;
            // Recovery must be resolved before assigning a new operation order.
            if self.needs_recovery_hydration(&namespace) {
                let _instr = instr::flush_trigger_if_unset(instr::FlushTrigger::Recovery);
                self.flush_namespace(&namespace)?;
            }
            self.check_vector_dims(&namespace, &handle, &documents)?;
            self.check_total_fields_limit(&namespace, &handle, &documents)?;
            let compact = write_stats::lock_timed(&handle.compact);
            let mutation = write_stats::lock_timed(&handle.mutation);
            let state = handle.state.lock().unwrap();
            if state.id_index.is_some() {
                // Read what the write needs under this one lock hold, not a
                // copy of the whole state: that copied every buffered
                // document, both tombstone maps and the manifest, so each
                // write cost (and blocked the namespace's readers for) time
                // proportional to the buffer, not to the write. Every old
                // location and merge base is final here: `writes`,
                // `compact` and `mutation` stay held to the end.
                let params = self.segment_params_in(&state);
                let buffered = if merge {
                    Self::newest_buffered(state.buffer.as_ref(), documents.iter().map(|d| &d.id))
                } else {
                    HashMap::new()
                };
                let mut locations = Vec::new();
                let mut bases = Vec::with_capacity(if merge { count } else { 0 });
                for doc in &documents {
                    let from = locations.len();
                    locations.extend(
                        Self::live_upsert_locations(&state, &doc.id)
                            .map(|(seg, seq)| (seg.clone(), seq)),
                    );
                    if merge {
                        bases.push(self.merge_base_in(
                            &state,
                            &namespace,
                            buffered.get(&doc.id).copied(),
                            locations[from..].last().map(|(seg, seq)| (seg, *seq)),
                        ));
                    }
                }
                drop(buffered);
                drop(state);
                // As in `replace_documents_with_options`.
                if let Some(moved) = self.uncovered_base(&held, &bases) {
                    drop((mutation, compact, writes));
                    if attempt >= MERGE_BASE_ATTEMPTS {
                        return Err(Self::merge_bases_moved(&moved));
                    }
                    write_stats::note_resolve_retry();
                    continue;
                }
                break (writes, compact, mutation, (params, locations, bases));
            }
        };
        let (params, locations, mut bases) = lookups;
        before_io();
        fail::fail_point!("upsert.before_io");
        self.read_flushed_bases(&namespace, bases.iter_mut())?;
        let mut replacements = Vec::with_capacity(count);
        let mut bases = bases.into_iter();
        for mut doc in documents {
            if let Some(base) = bases.next() {
                self.merge_replacement_with_removals(base, &mut doc, &[])?;
            }
            replacements.push(doc);
        }
        {
            // G2 phase B sort reads the manifest under a short state hold
            // (main no longer copies the state for a write; `writes`,
            // `compact` and `mutation` are still held, so the layout key
            // cannot change before the segment is written).
            let state = handle.state.lock().unwrap();
            layout_compaction::sort_flush_docs(
                &state.manifest,
                self.compaction_policy
                    .layout
                    .active(&namespace.0, &state.manifest),
                &mut replacements,
                None,
            );
        }
        // WAL fsync and segment I/O happen with state unlocked. The operation
        // lock orders writes; compaction cannot move the old doc locations.
        let instr_stage = write_stats::hold_stage(write_stats::HoldStage::WalAppend);
        let sequence = if self.wal_enabled {
            self.wal.append(&namespace, &replacements)?
        } else {
            params.wal_sequence
        };
        drop(instr_stage);
        let _instr_stage = write_stats::hold_stage(write_stats::HoldStage::SegmentWrite);
        let seg_id = SegmentId(format!(
            "{}-upsert-{}",
            namespace.0.replace('/', "_"),
            uuid::Uuid::new_v4().simple()
        ));
        let time_field = params.time_field;
        let seg_dir = self.data_dir.join(&namespace.0).join(&seg_id.0);
        let mut writer = self.apply_segment_format(
            SegmentWriter::new(seg_id.clone(), seg_dir.clone())
                .with_analysis(&params.analysis)
                .with_time_field(&time_field),
        );
        for doc in &replacements {
            writer.add_document(doc.id.clone(), doc.fields.clone());
        }
        let footer = writer.finalize(params.bm25)?;
        let size_bytes = segment_dir_bytes(&seg_dir);
        // instr: a segment this request wrote itself (not a flush pass).
        if let Some(bytes) = size_bytes {
            instr::record_flushed_segment(bytes);
        }
        instr::record_flush_with(
            if merge {
                instr::FlushTrigger::Patch
            } else {
                instr::FlushTrigger::UpsertRewrite
            },
            1,
            replacements.len(),
        );
        let _instr_apply = write_stats::hold_stage(write_stats::HoldStage::Apply);
        // Crash-point seam (#257): the replacement segment is on disk; the
        // old copies are not tombstoned yet.
        fail::fail_point!("upsert.segment_written");
        let origin = self.wal.origin_for(&namespace).to_owned();
        let mut state = handle.state.lock().unwrap();
        let ids: HashSet<_> = replacements.iter().map(|doc| &doc.id).collect();
        Self::drop_buffered_ids(&mut state, &ids);
        for id in &ids {
            state.manifest.versioned_tombstones.remove(&id.0);
            state.recovered_versioned_tombstones.remove(*id);
        }
        state.tail_epoch += 1;
        for (segment, seq) in locations {
            state.tombstones.entry(segment).or_default().insert(seq);
        }
        Self::remember_flushed_ids_in(&mut state, &seg_id, &replacements);
        // Built from one WAL record, which an indexer reads too.
        state.unpublished_flushes.push(UnpublishedFlush {
            segment: seg_id.clone(),
            origin: origin.clone(),
            seqs: vec![
                if self.wal_enabled {
                    sequence
                } else {
                    NOT_IN_WAL
                };
                replacements.len()
            ],
        });
        let entry = ManifestEntry::from_footer(&footer, &time_field)
            .with_key_bounds(&footer, &state.manifest.layout_key_columns())
            .with_size_bytes(size_bytes);
        let entry = layout_compaction::place_flushed(
            entry,
            &state.manifest,
            self.compaction_policy
                .layout
                .active(&namespace.0, &state.manifest),
            &replacements,
        );
        state.manifest.segments.push(entry);
        // Written under an older schema than the one now in force (a
        // flush or merge that began before indexing was enabled for a
        // field): pending for that field (`kosha_core::reindex`).
        state
            .manifest
            .note_segment_indexing(&footer.segment_id, &footer.unindexed_fields);
        state.manifest.remember_segment_footer(footer);
        state.manifest.version += 1;
        state.manifest.tombstones = state.tombstones.clone();
        state.wal_sequence = state.wal_sequence.max(sequence);
        // Other buffered records must remain recoverable after publication.
        if state.buffer.as_ref().is_none_or(|b| b.documents.is_empty()) {
            state.manifest.record_wal_checkpoint(origin, sequence);
        }
        state.known = true;
        Ok(count)
    }

    fn prepare_recovery(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
    ) -> Result<Option<HashMap<SegmentId, HashSet<u32>>>, KoshaError> {
        // Copy only the ids and the (shared) id index, not the state: its
        // buffer holds the whole round's documents.
        let (ids, index) = {
            let state = handle.state.lock().unwrap();
            if !state.replay_required
                && state.recovered_deletes.is_empty()
                && state.recovered_versioned_tombstones.is_empty()
            {
                return Ok(None);
            }
            let mut ids: HashSet<DocumentId> = state.recovered_deletes.keys().cloned().collect();
            ids.extend(state.recovered_versioned_tombstones.keys().cloned());
            if state.replay_required {
                if let Some(buffer) = state.buffer.as_ref() {
                    ids.extend(buffer.documents.iter().map(|d| d.id.clone()));
                }
            }
            let index = match state.id_index.as_ref() {
                Some(index) => Ok(Arc::clone(index)),
                // Built as `ensure_id_index_in` would, from local segment
                // files, on copies: the state keeps what it had.
                None => Err((
                    state.id_index_base.clone(),
                    Self::id_index_segments(&state, namespace, &self.data_dir),
                    state.tombstones.clone(),
                )),
            };
            (ids, index)
        };
        let index = match index {
            Ok(index) => index,
            Err((base, segments, tombstones)) => {
                let mut index = base.map(Arc::unwrap_or_clone).unwrap_or_default();
                let missing = Self::id_index_gap(&mut index, &segments);
                Self::index_segments(&mut index, &missing, &tombstones)?;
                Arc::new(index)
            }
        };
        let mut changes: HashMap<SegmentId, HashSet<u32>> = HashMap::new();
        for id in ids {
            for (segment, seq) in index.get(&id) {
                changes.entry(segment.clone()).or_default().insert(seq);
            }
        }
        Ok(Some(changes))
    }

    fn commit_recovery(
        state: &mut NamespaceState,
        changes: Option<HashMap<SegmentId, HashSet<u32>>>,
    ) {
        if let Some(changes) = changes {
            for (segment, ids) in changes {
                state.tombstones.entry(segment).or_default().extend(ids);
            }
            for (id, (_, tomb)) in std::mem::take(&mut state.recovered_versioned_tombstones) {
                merge_versioned_tombstone(&mut state.manifest.versioned_tombstones, &id.0, tomb);
            }
            state.manifest.tombstones = state.tombstones.clone();
            state.manifest.version += 1;
            state.tail_epoch += 1;
            state.recovered_deletes.clear();
            state.replay_required = false;
            state.shared_manifest = None;
        }
    }

    fn has_flushed_ids_in(
        state: &mut NamespaceState,
        namespace: &NamespaceId,
        data_dir: &Path,
        ids: &[DocumentId],
    ) -> Result<bool, KoshaError> {
        if ids.iter().any(|id| state.flushing_ids.contains(id)) {
            return Ok(true);
        }
        if ids.is_empty() {
            return Ok(false);
        }
        Self::ensure_id_index_in(state, namespace, data_dir)?;
        let Some(index) = state.id_index.as_ref() else {
            return Ok(false);
        };
        Ok(ids.iter().any(|id| {
            index.get(id).any(|(seg, seq)| {
                !state
                    .tombstones
                    .get(seg)
                    .is_some_and(|set| set.contains(&seq))
            })
        }))
    }

    /// Flush whatever's buffered for `namespace` into a new segment(s).
    ///
    /// Singleflight-coordinated (`NamespaceHandle::flush_coord`/`flush_done`
    /// — see their doc comments for why this exists on top of
    /// `writer_slots`). Only one caller at a time actually runs a flush pass
    /// (`run_one_flush_pass`); everyone else who calls this while a pass is
    /// running marks `pending` and waits — the running leader, before
    /// declaring itself done, checks `pending` and runs one more pass in
    /// place if it's set. Since each pass's own snapshot picks up
    /// *everything* currently buffered, a `pending` flag set at any point
    /// during a pass is guaranteed to be covered by that pass's own
    /// follow-up, without the waiter needing a dedicated `SegmentWriter`
    /// cycle for what might be a handful of documents.
    ///
    /// A pass itself is no longer strictly single-writer: `run_one_flush_pass`
    /// splits a large-enough snapshot into multiple chunks and writes their
    /// segments concurrently (bounded by `NamespaceHandle::writer_slots`).
    /// This is what raises the sustained-throughput ceiling beyond what
    /// singleflight coalescing alone could — see `writer_slots`'s doc
    /// comment for the live incident (100% `/flush` timeout under sustained
    /// concurrent ingest) that motivated it.
    ///
    /// This is the public entry point (the `/flush` handler and
    /// `index_documents`'s auto-flush-on-threshold both call it).
    pub fn flush_namespace(&self, namespace: &NamespaceId) -> Result<(), KoshaError> {
        let handle = self.ns_handle(namespace);

        // Become the leader for this round, or piggyback on whoever's
        // already running one.
        {
            let mut coord = handle.flush_coord.lock().unwrap();
            if coord.in_progress {
                coord.pending = true;
                let target_gen = coord.generation;
                // Scheduling seam (#257): a piggybacker that registered its
                // request but has not started waiting yet. Waiting on a
                // generation captured above is correct whether or not the
                // leader finishes in between; default builds skip this.
                #[cfg(feature = "failpoints")]
                let coord = {
                    drop(coord);
                    fail::fail_point!("flush.piggyback.registered");
                    handle.flush_coord.lock().unwrap()
                };
                let coord = handle
                    .flush_done
                    .wait_while(coord, |c| c.generation <= target_gen)
                    .unwrap();
                // The round we piggybacked on might have failed -- we can't
                // just claim success on its behalf. KoshaError isn't Clone,
                // so reconstruct an equivalent error from it rather than
                // silently swallowing the failure: a transient store failure
                // stays one (the API's retryable 503), anything else is an
                // I/O error with its message.
                return match &coord.last_round_error {
                    None => Ok(()),
                    Some(KoshaError::StorageUnavailable {
                        message,
                        maybe_applied,
                    }) => Err(KoshaError::storage_unavailable(
                        format!("flush failed for a coalesced round: {message}"),
                        *maybe_applied,
                    )),
                    Some(e) => Err(KoshaError::Io(std::io::Error::other(format!(
                        "flush failed for a coalesced round: {e}"
                    )))),
                };
            }
            coord.in_progress = true;
        }

        // Leader: keep running passes until nobody asked for another one
        // while we worked.
        loop {
            // Scheduling seam (#257): a leader about to start a pass.
            fail::fail_point!("flush.leader.pass");
            let result = self.run_one_flush_pass(namespace, &handle);

            let mut coord = handle.flush_coord.lock().unwrap();
            if result.is_ok() && coord.pending {
                coord.pending = false;
                drop(coord);
                continue;
            }
            coord.finish_round(&result);
            drop(coord);
            handle.flush_done.notify_all();
            return result;
        }
    }

    /// Turn a batch of durable WAL records read via [`WalReader`](crate::wal::WalReader)
    /// into flushed segment(s) and/or tombstones for `namespace`, stamping the
    /// resulting manifest with `(wal_origin, max_lsn)` (#254).
    ///
    /// Designed for `indexer` pods that consume an ingest writer's durable S3
    /// WAL without opening a `WalWriter` on that stream. Records whose LSN is
    /// already at or below `manifest.wal_checkpoint` (when `manifest.wal_origin`
    /// matches `wal_origin`) are skipped so re-running after a partial failure
    /// or lease takeover is idempotent. Returns `Ok(true)` when at least one
    /// record was applied and flushed, or `Ok(false)` when nothing was pending.
    pub fn index_wal_records(
        &self,
        namespace: &NamespaceId,
        wal_origin: &str,
        records: Vec<(u64, kosha_core::WalRecord)>,
    ) -> Result<bool, KoshaError> {
        let handle = self.ns_handle(namespace);
        self.index_wal_records_in(&handle, namespace, wal_origin, None, records)
            .map(|applied| applied.is_some_and(|count| count > 0))
    }

    /// One round of a WAL tail read in rounds: [`Self::index_wal_records`]
    /// for `records`, the namespace's next records past `after`, only if
    /// its checkpoint for `wal_origin` is still `after` -- the checkpoint
    /// the round before it left (or the one the read started from).
    /// Returns the checkpoint this round leaves and how many records it
    /// applied, or `None`, applying nothing, when the checkpoint is not
    /// `after`: the namespace was replaced under the caller (a fenced
    /// writer's state is dropped and the committed manifest installed), so
    /// these records no longer directly follow its state.
    pub fn index_wal_round(
        &self,
        namespace: &NamespaceId,
        wal_origin: &str,
        after: u64,
        records: Vec<(u64, kosha_core::WalRecord)>,
    ) -> Result<Option<(u64, usize)>, KoshaError> {
        let handle = self.ns_handle(namespace);
        let Some(applied) =
            self.index_wal_records_in(&handle, namespace, wal_origin, Some(after), records)?
        else {
            return Ok(None);
        };
        let state = handle.state.lock().unwrap();
        Ok(Some((
            state.manifest.wal_checkpoint_for(wal_origin),
            applied,
        )))
    }

    /// `Some(records applied)`, or `None` when `after` is given and is not
    /// the namespace's checkpoint for `wal_origin`.
    fn index_wal_records_in(
        &self,
        handle: &NamespaceHandle,
        namespace: &NamespaceId,
        wal_origin: &str,
        after: Option<u64>,
        records: Vec<(u64, kosha_core::WalRecord)>,
    ) -> Result<Option<usize>, KoshaError> {
        let _writes = Self::lock_writes(handle);
        Self::refuse_sharded_root(handle, namespace)?;
        let count = {
            let mut state = handle.state.lock().unwrap();
            let checkpoint = state.manifest.wal_checkpoint_for(wal_origin);
            if after.is_some_and(|after| after != checkpoint) {
                return Ok(None);
            }
            let mut through = checkpoint;
            let pending = records
                .into_iter()
                .filter(|(seq, record)| *seq > checkpoint && &record.namespace == namespace)
                .inspect(|(seq, _)| through = through.max(*seq));
            let count = self.apply_recovered_records(&mut state, pending);
            if count == 0 {
                return Ok(Some(0));
            }
            let has_docs = state
                .buffer
                .as_ref()
                .is_some_and(|b| !b.documents.is_empty());
            state.replay_required = has_docs && !state.manifest.segments.is_empty();
            state.known = true;
            (count, through)
        };
        let (count, through) = count;
        // The checkpoint this flush records is the last LSN applied here.
        let _instr = instr::flush_trigger_if_unset(instr::FlushTrigger::WalRound);
        self.run_one_flush_pass_with_origin(namespace, handle, Some((wal_origin, through)))?;
        Ok(Some(count))
    }

    /// Safe shard takeover WAL handoff (sharding v2 P2-4):
    /// 1. Fence `old_store` (claim next epoch + conditional `SEAL` + frontier)
    ///    so the outgoing pod cannot acknowledge further records in that stream.
    /// 2. Read `namespace`'s tail strictly past `manifest.wal_checkpoint_for(old_origin)`.
    /// 3. Replay and flush any uncheckpointed records under `old_origin`,
    ///    advancing `manifest.wal_checkpoints[old_origin]` before this pod
    ///    begins writing under its own WAL origin.
    ///
    /// Returns `Ok(Some((old_origin, max_lsn, replayed_records)))` if `old_store`
    /// had an origin, or `Ok(None)` if `old_store` was never initialized.
    pub fn handoff_replay_namespace(
        &self,
        old_store: Arc<dyn crate::wal::WalStore>,
        namespace: &NamespaceId,
    ) -> Result<Option<(String, u64, usize)>, KoshaError> {
        crate::wal::fence_stream(old_store.as_ref())?;
        let Some(reader) = crate::wal::WalReader::open(old_store)? else {
            return Ok(None);
        };
        let old_origin = reader.origin().to_owned();
        let after = self
            .manifest_shared(namespace)
            .map(|m| m.wal_checkpoint_for(&old_origin))
            .unwrap_or(0);
        let (max_lsn, records) = reader.read_namespace_tail(namespace, after)?;
        let replayed = records.len();
        if !records.is_empty() {
            self.index_wal_records(namespace, &old_origin, records)?;
        }
        Ok(Some((old_origin, max_lsn, replayed)))
    }

    /// Reclaim durable WAL files covered by a remote manifest commit published
    /// by an `indexer` pod (#254). Only applies when `wal_origin` matches this
    /// writer's own WAL stream.
    pub fn reclaim_wal_through(
        &self,
        namespace: &NamespaceId,
        wal_origin: &str,
        checkpoint: u64,
    ) -> Result<(), KoshaError> {
        if self.wal_enabled && wal_origin == self.wal.origin_for(namespace) && checkpoint > 0 {
            self.wal.clear_through(namespace, checkpoint)?;
        }
        Ok(())
    }

    /// Block until every stripe's WAL frontier covers what it resolved, so
    /// a reader of the stream (an indexer pod) sees it. For tests and tools.
    pub fn sync_wal_frontier(&self) -> Result<(), KoshaError> {
        self.wal.sync_frontier()
    }

    /// The origin UUID of this indexer's primary WAL stripe (the sole WAL
    /// origin when `KOSHA_WAL_STRIPES=1`).
    pub fn wal_origin(&self) -> &str {
        self.wal.primary_origin()
    }

    /// The origin UUID of the WAL stripe assigned to `namespace`.
    pub fn wal_origin_for(&self, namespace: &NamespaceId) -> &str {
        self.wal.origin_for(namespace)
    }

    /// One leader's snapshot -> segment-write I/O -> manifest-commit cycle
    /// -- the unit of work `flush_namespace`'s singleflight loop repeats as
    /// needed. Only ever called by the current `flush_coord` leader; not
    /// meant to run concurrently with itself for one namespace.
    ///
    /// Phase 2 (the actual segment write) is where this differs from the
    /// pre-parallel version: the buffered snapshot is split into 1..=
    /// `max_concurrent_flush_writers` chunks (see `take_flush_chunks_in`),
    /// each with its own `SegmentId`, and — when there's more than one --
    /// they're written concurrently instead of one at a time. This is what
    /// actually raises the namespace's write throughput ceiling: coalescing
    /// (#178) reduces how many *rounds* a burst of small flush calls needs,
    /// but every round still only ran one `SegmentWriter` at a time, so a
    /// sustained arrival rate that outpaces one writer thread built an
    /// unbounded backlog no matter how well the arrivals were coalesced --
    /// see `NamespaceHandle::writer_slots`'s doc comment for the live
    /// incident this fixes.
    fn run_one_flush_pass(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
    ) -> Result<(), KoshaError> {
        self.run_one_flush_pass_with_origin(namespace, handle, None)
    }

    /// `wal_through`: the buffer holds another origin's WAL records (an
    /// indexer, or a shard handoff) through this LSN; the flush records
    /// that origin's checkpoint as exactly that. Without it, the pod's own
    /// origin and its own WAL sequence.
    fn run_one_flush_pass_with_origin(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
        wal_through: Option<(&str, u64)>,
    ) -> Result<(), KoshaError> {
        let started = Instant::now();
        let mut planned = (0usize, 0usize);
        let in_progress = instr::FlushInProgress::start();
        let result = self.flush_pass_inner(namespace, handle, wal_through, &mut planned);
        drop(in_progress);
        if result.is_ok() {
            instr::record_flush_by_trigger(planned.0, planned.1);
        }
        if let (Ok(()), Some(observer)) = (&result, self.observer.get()) {
            let (segments, documents) = planned;
            if segments > 0 {
                observer.flush_pass(
                    namespace,
                    &write_stats::FlushPass {
                        segments,
                        documents,
                        elapsed: started.elapsed(),
                    },
                );
            }
        }
        result
    }

    /// One flush pass; `planned` gets the (segments, documents) it set out
    /// to write once the buffer is snapshotted.
    fn flush_pass_inner(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
        wal_through: Option<(&str, u64)>,
        planned: &mut (usize, usize),
    ) -> Result<(), KoshaError> {
        // Lock order is always `compact` -> `mutation` -> `state`. Acquire
        // `compact` whenever recovery OR buffered upserts will tombstone
        // existing flushed locations so compaction cannot move them mid-flush.
        let mut _recovery_compact = if self.needs_recovery_hydration(namespace)
            || handle.state.lock().unwrap().buffered_upserts_pending
        {
            Some(handle.compact.lock().unwrap())
        } else {
            None
        };
        let mut _mutation = handle.mutation.lock().unwrap();
        if _recovery_compact.is_none() && handle.state.lock().unwrap().buffered_upserts_pending {
            drop(_mutation);
            _recovery_compact = Some(handle.compact.lock().unwrap());
            _mutation = handle.mutation.lock().unwrap();
        }
        if _recovery_compact.is_some() {
            // Phase 1 resolves the buffered upserts, and the recovery the
            // ids a WAL replay brought back, against the id index under the
            // state lock: bring it up to date before, without it (through
            // the installed fetcher, so a recovery reads the id files of
            // segments that are not local rather than failing on them).
            self.ensure_id_index(namespace, handle)?;
        }
        let recovery = self.prepare_recovery(namespace, handle)?;
        let origin = wal_through
            .map(|(origin, _)| origin.to_owned())
            .unwrap_or_else(|| self.wal.origin_for(namespace).to_owned());
        // Phase 1 (state locked, cheap): snapshot whatever's buffered and
        // split it into chunks, each with its own reserved SegmentId.
        // Released immediately after — concurrent index_documents calls for
        // this namespace stay unblocked while phase 2 runs. Reserving every
        // chunk's segment_counter value in this one state-locked pass is
        // what keeps concurrent segment IDs collision-free: by the time
        // phase 2 spawns writer threads, every chunk already owns a
        // distinct, already-incremented counter value.
        let (chunks, chunk_seqs, checkpoint, analysis, time_field, upsert_tombstones) = {
            let mut state = handle.state.lock().unwrap();
            // Another origin's records: the last LSN applied into this
            // buffer, never `wal_sequence`, a process-wide counter that can
            // stand past them (records applied before a drop and reload).
            let checkpoint = wal_through.map_or(state.wal_sequence, |(_, through)| through);
            let analysis = state.manifest.analysis_config();
            let time_field = state.manifest.effective_time_field().to_string();
            state.flushing_ids = state
                .buffer
                .as_ref()
                .map(|b| b.doc_ids.clone())
                .unwrap_or_default();
            let mut upsert_tombstones: HashMap<SegmentId, HashSet<u32>> = HashMap::new();
            if state.buffered_upserts_pending {
                upsert_tombstones =
                    Self::buffered_upsert_tombstones_in(&mut state, namespace, &self.data_dir)?;
                state.buffered_upserts_pending = false;
            }
            // Each chunk's WAL sequences stay here: a failed round puts
            // its documents back into the buffer with them.
            let layout_on = self
                .compaction_policy
                .layout
                .active(&namespace.0, &state.manifest);
            let (raw_chunks, taken_docs, taken_bytes) = Self::take_flush_chunks_in(
                &mut state,
                self.max_concurrent_flush_writers,
                self.min_docs_per_flush_writer,
                layout_on,
            );
            let (chunks, chunk_seqs): (Vec<_>, Vec<_>) = raw_chunks
                .into_iter()
                .map(|(docs, seqs, seg_id, params)| ((Arc::new(docs), seg_id, params), seqs))
                .unzip();
            // Still unindexed until phase 3 commits them (#255).
            state.flushing_docs = chunks.iter().map(|(docs, _, _)| Arc::clone(docs)).collect();
            state.flushing_doc_count = taken_docs;
            state.flushing_approx_bytes = taken_bytes;
            state.tail_epoch += 1;
            (
                chunks,
                chunk_seqs,
                checkpoint,
                analysis,
                time_field,
                upsert_tombstones,
            )
        };
        *planned = (
            chunks.len(),
            chunks.iter().map(|(docs, _, _)| docs.len()).sum(),
        );
        // Scheduling seam (#257): the buffer is snapshotted, nothing is
        // written yet.
        fail::fail_point!("flush.snapshot_taken");
        if chunks.is_empty() {
            if recovery.is_some() {
                let mut state = handle.state.lock().unwrap();
                Self::commit_recovery(&mut state, recovery);
                state.manifest.record_wal_checkpoint(origin, checkpoint);
            }
            return Ok(());
        }

        // Phase 2 (state free): write every chunk's segment.
        //
        // A single chunk (the common case under light load -- see
        // take_flush_chunks_in) runs directly on this thread: identical cost
        // to the pre-parallel version, no thread-spawn overhead for work
        // that wouldn't benefit from it. More than one chunk means the
        // backlog crossed min_docs_per_flush_writer, so it's worth paying
        // for real concurrency. `writer_slots` bounds how many
        // `SegmentWriter`s actually run at once -- `chunks.len()` is already
        // <= its capacity by construction, so this is the structural
        // backstop, not the primary bound.
        let ns_dir = self.data_dir.join(&namespace.0);
        let results: Vec<FlushChunkOutcome> = if chunks.len() == 1 {
            let (docs, seg_id, bm25_params) = chunks.into_iter().next().unwrap();
            vec![Self::write_flush_chunk(
                &ns_dir,
                handle,
                self.segment_builds.as_ref(),
                self.segment_format_defaults.as_ref(),
                docs,
                seg_id,
                bm25_params,
                &analysis,
                &time_field,
            )]
        } else {
            std::thread::scope(|scope| {
                let handles: Vec<_> = chunks
                    .into_iter()
                    .map(|(docs, seg_id, bm25_params)| {
                        let ns_dir = &ns_dir;
                        let analysis = &analysis;
                        let time_field = &time_field;
                        let builds = self.segment_builds.as_ref();
                        let seg_fmt = self.segment_format_defaults.as_ref();
                        scope.spawn(move || {
                            Self::write_flush_chunk(
                                ns_dir,
                                handle,
                                builds,
                                seg_fmt,
                                docs,
                                seg_id,
                                bm25_params,
                                analysis,
                                time_field,
                            )
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| h.join().expect("segment-writer thread panicked"))
                    .collect()
            })
        };

        // Every chunk's finalize() outcome is now known. A chunk that failed
        // must have its documents go back into the buffer -- not be
        // silently dropped -- so "every buffered document ends up in
        // exactly one segment" still holds on partial failure, same as it
        // held (trivially, with only one chunk) before this change.
        // Results come back in chunk order, so they zip with `chunk_seqs`.
        let mut failed_docs: Vec<(Arc<Vec<Document>>, Vec<u64>)> = Vec::new();
        let mut first_err: Option<KoshaError> = None;
        let mut succeeded: Vec<FlushedChunk> = Vec::new();
        let mut succeeded_seqs: Vec<Vec<u64>> = Vec::new();
        // instr: per-namespace flushed bytes (prefix-gated, see
        // `instr::record_namespace_flushed`).
        instr::record_namespace_flushed(
            &namespace.0,
            results
                .iter()
                .filter_map(|(_, _, r)| r.as_ref().ok().and_then(|(_, b)| *b))
                .sum(),
        );
        for ((seg_id, docs, result), seqs) in results.into_iter().zip(chunk_seqs) {
            match result {
                Ok((footer, size_bytes)) => {
                    succeeded.push(FlushedChunk {
                        seg_id,
                        docs,
                        footer,
                        size_bytes,
                    });
                    succeeded_seqs.push(seqs);
                }
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                    failed_docs.push((docs, seqs));
                }
            }
        }

        // A failed round publishes no partial snapshot. Keep every input
        // in the WAL and restore it ahead of newer buffered writes.
        if let Some(error) = first_err {
            for (chunk, seqs) in succeeded.into_iter().zip(succeeded_seqs) {
                failed_docs.push((chunk.docs, seqs));
            }
            let mut state = handle.state.lock().unwrap();
            // Released first so the chunks below unwrap without a copy.
            state.flushing_docs.clear();
            state.flushing_doc_count = 0;
            state.flushing_approx_bytes = 0;
            state.tail_epoch += 1;
            let (mut docs, mut seqs) = (Vec::new(), Vec::new());
            for (chunk, chunk_seqs) in failed_docs {
                docs.extend(unshare_docs(chunk));
                seqs.extend(chunk_seqs);
            }
            let committed_through = state.committed_through;
            Self::buffer_mut_in(
                &mut state,
                namespace.clone(),
                &self.data_dir,
                &self.bm25_params,
            )
            .restore(docs, seqs, committed_through);
            if !upsert_tombstones.is_empty() {
                state.buffered_upserts_pending = true;
            }
            state.flushing_ids.clear();
            return Err(error);
        }

        // Crash-point seam (#257): every chunk's segment is on disk, none
        // is in the manifest yet.
        fail::fail_point!("flush.segment_written");

        // Phase 3 (state locked, cheap): commit every chunk's segment (a
        // failed chunk returned above).
        // Order among succeeded chunks doesn't matter for correctness --
        // manifest.segments is an unordered set of live segments -- so
        // committing them all under one lock acquisition (rather than one
        // per chunk) is simpler and no less correct, and still keeps state
        // held only for cheap bookkeeping, never across I/O.
        {
            let mut state = handle.state.lock().unwrap();
            Self::commit_recovery(&mut state, recovery);
            if !upsert_tombstones.is_empty() {
                for (seg, seqs) in upsert_tombstones {
                    state.tombstones.entry(seg).or_default().extend(seqs);
                }
                state.manifest.tombstones = state.tombstones.clone();
            }
            state.flushing_ids.clear();
            state.flushing_docs.clear();
            state.flushing_doc_count = 0;
            state.flushing_approx_bytes = 0;
            state.tail_epoch += 1;
            // A manifest adopted while the segments were being written
            // (state was free) may have committed some of their documents
            // already: those copies are dead on arrival.
            let committed_through = if origin == self.wal.origin_for(namespace) {
                state.committed_through
            } else {
                0
            };
            for (
                FlushedChunk {
                    seg_id,
                    docs,
                    footer,
                    size_bytes,
                },
                seqs,
            ) in succeeded.into_iter().zip(succeeded_seqs)
            {
                let flush = UnpublishedFlush {
                    segment: seg_id.clone(),
                    origin: origin.clone(),
                    seqs,
                };
                let covered: HashSet<u32> = flush.covered(committed_through).collect();
                if !covered.is_empty() {
                    state.tombstones.insert(seg_id.clone(), covered);
                    state.manifest.tombstones = state.tombstones.clone();
                }
                state.unpublished_flushes.push(flush);
                Self::remember_flushed_ids_in(&mut state, &seg_id, &docs);
                if !state.manifest.versioned_tombstones.is_empty() {
                    for doc in docs.iter() {
                        state.manifest.versioned_tombstones.remove(&doc.id.0);
                    }
                }
                state.known = true;
                state.manifest.version += 1;
                let entry = ManifestEntry::from_footer(&footer, &time_field)
                    .with_key_bounds(&footer, &state.manifest.layout_key_columns())
                    .with_size_bytes(size_bytes);
                let entry = layout_compaction::place_flushed(
                    entry,
                    &state.manifest,
                    self.compaction_policy
                        .layout
                        .active(&namespace.0, &state.manifest),
                    &docs,
                );
                state.manifest.segments.push(entry);
                // Written under an older schema than the one now in force (a
                // flush or merge that began before indexing was enabled for a
                // field): pending for that field (`kosha_core::reindex`).
                state
                    .manifest
                    .note_segment_indexing(&footer.segment_id, &footer.unindexed_fields);
                state.manifest.remember_segment_footer(footer);
            }
            state.manifest.record_wal_checkpoint(origin, checkpoint);
        }

        Ok(())
    }

    /// Write one flush chunk's segment to disk. Bounded by `writer_slots` so
    /// at most `max_concurrent_flush_writers` of these run at once for a
    /// namespace, whether called directly (single-chunk fast path) or from
    /// a `thread::scope`-spawned thread (multi-chunk path) in
    /// `run_one_flush_pass`. Returns the outcome rather than propagating an
    /// error so a sibling chunk's failure can't take down chunks that
    /// already succeeded -- the caller decides how to handle a mix of
    /// `Ok`/`Err` results across chunks.
    ///
    /// `builds`: the process-wide bound
    /// ([`Indexer::with_max_concurrent_segment_builds`]), taken after the
    /// namespace's slot and never the other way round, so no build holds
    /// one while waiting for the other in a cycle.
    #[allow(clippy::too_many_arguments)]
    fn write_flush_chunk(
        ns_dir: &Path,
        handle: &NamespaceHandle,
        builds: Option<&WriterSlots>,
        segment_format: Option<&SegmentFormatDefaults>,
        docs: Arc<Vec<Document>>,
        seg_id: SegmentId,
        bm25_params: Bm25Params,
        analysis: &kosha_core::AnalysisConfig,
        time_field: &str,
    ) -> FlushChunkOutcome {
        let _permit = handle.writer_slots.acquire();
        let _build = builds.map(WriterSlots::acquire);
        let seg_dir = ns_dir.join(seg_id.0.as_str());
        let writer = SegmentWriter::new(seg_id.clone(), seg_dir.clone())
            .with_analysis(analysis)
            .with_time_field(time_field);
        let mut writer = match segment_format {
            Some(fmt) => fmt.apply_to(writer),
            None => writer,
        };
        for doc in docs.iter() {
            writer.add_document(doc.id.clone(), doc.fields.clone());
        }
        let result = writer
            .finalize(bm25_params)
            .map(|footer| (footer, segment_dir_bytes(&seg_dir)));
        if let Ok((_, Some(bytes))) = &result {
            instr::record_flushed_segment(*bytes);
        }
        (seg_id, docs, result)
    }

    /// Take whatever's currently buffered for flushing and split it into up
    /// to `max_writers` chunks, each with its own freshly-reserved
    /// `SegmentId` -- the state-locked "phase 1" half of a flush round, kept
    /// separate so phase 2's disk I/O never runs while `state` is held.
    /// Empty (not `Vec` of one empty chunk) if there's nothing buffered,
    /// matching the prior single-function early return.
    ///
    /// Splits into more than one chunk only once there's at least
    /// `min_docs_per_writer` documents *per* writer to give it -- a handful
    /// of buffered docs (the common case under light load) always yields
    /// exactly one chunk, matching pre-parallel behavior exactly.
    #[allow(clippy::type_complexity)]
    fn take_flush_chunks_in(
        state: &mut NamespaceState,
        max_writers: usize,
        min_docs_per_writer: usize,
        layout_enabled: bool,
    ) -> (
        Vec<(Vec<Document>, Vec<u64>, SegmentId, Bm25Params)>,
        usize,
        u64,
    ) {
        let time_partition = state
            .manifest
            .schema
            .as_ref()
            .and_then(|s| s.time_partition.clone());
        let time_field = state.manifest.effective_time_field().to_string();
        // Only the schema is read (cheap: the sort key), never the segments.
        let layout_manifest = kosha_core::Manifest {
            schema: state.manifest.schema.clone().filter(|_| layout_enabled),
            ..Default::default()
        };
        let Some(buf) = state.buffer.as_mut() else {
            return (Vec::new(), 0, 0);
        };
        if buf.documents.is_empty() {
            return (Vec::new(), 0, 0);
        }
        let max_writers = max_writers.max(1);
        let min_docs_per_writer = min_docs_per_writer.max(1);

        let (docs, seqs, taken_bytes) = buf.take_all_with_bytes();
        let layout_order = if time_partition.is_none() {
            layout_compaction::flush_sort_order(&layout_manifest, layout_enabled, &docs)
        } else {
            None
        };
        let taken_docs = docs.len();
        let bm25_params = buf.bm25_params.clone();
        let ns_prefix = buf.segment_prefix.clone();

        if let Some(tp) = time_partition {
            type TimedDoc = (Document, u64, Option<i64>);
            // #709: split late events by time window so out-of-order arrivals
            // never widen fresh segments, and optionally sort chronologically
            // inside each segment so block zone maps prune within segments too.
            let mut groups: std::collections::BTreeMap<Option<i64>, Vec<TimedDoc>> =
                std::collections::BTreeMap::new();
            for (doc, seq) in docs.into_iter().zip(seqs) {
                let ts = kosha_core::extract_doc_epoch_ms(&doc.fields, &time_field);
                let key = if tp.split_late_events {
                    ts.map(|ms| tp.bucket_of(ms))
                } else {
                    Some(0)
                };
                groups.entry(key).or_default().push((doc, seq, ts));
            }
            // Cap distinct buckets per flush so pathological historical
            // backfills do not trigger unbounded segment sprawl. Keep the
            // newest `max_windows_per_flush - 1` timed buckets separate and
            // coalesce older overflow buckets into one catch-all late group.
            let max_groups = tp.max_windows_per_flush.max(1);
            let mut ordered_groups: Vec<Vec<TimedDoc>> = if groups.len() > max_groups {
                let mut timed: Vec<(i64, Vec<TimedDoc>)> = Vec::new();
                let mut overflow: Vec<TimedDoc> = Vec::new();
                for (k, v) in groups {
                    match k {
                        Some(b) => timed.push((b, v)),
                        None => overflow.extend(v),
                    }
                }
                let keep_recent = max_groups.saturating_sub(1);
                let split_at = timed.len().saturating_sub(keep_recent);
                let mut out = Vec::with_capacity(max_groups);
                for (_, v) in timed.drain(..split_at) {
                    overflow.extend(v);
                }
                if !overflow.is_empty() {
                    out.push(overflow);
                }
                for (_, v) in timed {
                    out.push(v);
                }
                out
            } else {
                groups.into_values().collect()
            };

            let mut chunks = Vec::with_capacity(ordered_groups.len());
            for group in &mut ordered_groups {
                if tp.sort_within_segment {
                    group.sort_by(|a, b| {
                        a.2.unwrap_or(i64::MAX)
                            .cmp(&b.2.unwrap_or(i64::MAX))
                            .then_with(|| a.0.id.0.cmp(&b.0.id.0))
                    });
                }
                let group_total = group.len();
                let n_sub = (group_total / min_docs_per_writer).clamp(1, max_writers);
                let sub_size = group_total.div_ceil(n_sub);
                let mut iter = std::mem::take(group).into_iter().peekable();
                while iter.peek().is_some() {
                    let mut piece = Vec::with_capacity(sub_size);
                    let mut piece_seqs = Vec::with_capacity(sub_size);
                    for (doc, seq, _) in (&mut iter).take(sub_size) {
                        piece.push(doc);
                        piece_seqs.push(seq);
                    }
                    let seg_id = SegmentId(format!("{}-{:06x}", ns_prefix, buf.segment_counter));
                    buf.segment_counter += 1;
                    chunks.push((piece, piece_seqs, seg_id, bm25_params.clone()));
                }
            }
            return (chunks, taken_docs, taken_bytes);
        }

        // G2 phase B: a clustered namespace flushes in key order, so its
        // chunks are key-contiguous and the flush is one sorted run.
        let (docs, seqs) = match layout_order {
            Some(order) if seqs.len() == docs.len() => (
                layout_compaction::apply_order(docs, &order),
                layout_compaction::apply_order(seqs, &order),
            ),
            _ => (docs, seqs),
        };
        let total = docs.len();
        let n_chunks = (total / min_docs_per_writer).clamp(1, max_writers);
        let chunk_size = total.div_ceil(n_chunks);
        let mut chunks = Vec::with_capacity(n_chunks);
        let mut iter = docs.into_iter().zip(seqs).peekable();
        while iter.peek().is_some() {
            let (piece, piece_seqs): (Vec<Document>, Vec<u64>) =
                (&mut iter).take(chunk_size).unzip();
            let seg_id = SegmentId(format!("{}-{:06x}", ns_prefix, buf.segment_counter));
            buf.segment_counter += 1;
            chunks.push((piece, piece_seqs, seg_id, bm25_params.clone()));
        }
        (chunks, taken_docs, taken_bytes)
    }

    /// The live flushed locations of every buffered id, which a flush must
    /// tombstone with its segment while buffered upserts are pending
    /// (Phase V.1): the buffered copy replaces them.
    fn buffered_upsert_tombstones_in(
        state: &mut NamespaceState,
        namespace: &NamespaceId,
        data_dir: &Path,
    ) -> Result<HashMap<SegmentId, HashSet<u32>>, KoshaError> {
        Self::ensure_id_index_in(state, namespace, data_dir)?;
        let mut tombstones: HashMap<SegmentId, HashSet<u32>> = HashMap::new();
        let (Some(index), Some(buf)) = (state.id_index.as_ref(), state.buffer.as_ref()) else {
            return Ok(tombstones);
        };
        for doc in &buf.documents {
            for (seg, seq) in index.get(&doc.id) {
                let dead = state
                    .tombstones
                    .get(seg)
                    .is_some_and(|set| set.contains(&seq));
                if !dead {
                    tombstones.entry(seg.clone()).or_default().insert(seq);
                }
            }
        }
        Ok(tombstones)
    }

    /// Synchronous flush used only by callers already holding `state` for
    /// buffered-delete bookkeeping in the same critical section. Unlike
    /// `flush_namespace`, this holds `state` across the segment-write I/O;
    /// not fixed here, tracked as a known follow-up in issue #176.
    fn flush_namespace_in(
        state: &mut NamespaceState,
        namespace: &NamespaceId,
        data_dir: &Path,
        wal_enabled: bool,
        wal: &crate::wal::WalWriter,
        segment_format: Option<&SegmentFormatDefaults>,
        layout: &layout_compaction::LayoutPolicy,
    ) -> Result<(), KoshaError> {
        if state.buffer.as_ref().is_none_or(|b| b.documents.is_empty()) {
            return Ok(());
        }
        // Switch, rollout scope and `layout.disabled` (phase D).
        let layout_enabled = layout.active(&namespace.0, &state.manifest);
        // The same resolution a flush pass makes, in the same critical
        // section as the commit below: without it the buffered copy and the
        // flushed one it replaces both stay live.
        let upsert_tombstones = if state.buffered_upserts_pending {
            Self::buffered_upsert_tombstones_in(state, namespace, data_dir)?
        } else {
            HashMap::new()
        };
        let (docs, seqs, seg_id, bm25_params) = {
            let buf = state.buffer.as_mut().expect("checked above");
            let (docs, seqs) = buf.take_all();
            let seg_id = SegmentId(format!(
                "{}-{:06x}",
                buf.segment_prefix, buf.segment_counter
            ));
            buf.segment_counter += 1;
            let bm25_params = buf.bm25_params.clone();
            (docs, seqs, seg_id, bm25_params)
        };

        let seg_dir = data_dir.join(&namespace.0).join(seg_id.0.as_str());
        let time_field = state.manifest.effective_time_field().to_string();
        let sort_by_time = state
            .manifest
            .schema
            .as_ref()
            .and_then(|s| s.time_partition.as_ref())
            .is_some_and(|tp| tp.sort_within_segment);
        let (docs, seqs) = if sort_by_time {
            let mut paired: Vec<(Document, u64, i64)> = docs
                .into_iter()
                .zip(seqs)
                .map(|(doc, seq)| {
                    let ts = kosha_core::extract_doc_epoch_ms(&doc.fields, &time_field)
                        .unwrap_or(i64::MAX);
                    (doc, seq, ts)
                })
                .collect();
            paired.sort_by(|a, b| a.2.cmp(&b.2).then_with(|| a.0.id.0.cmp(&b.0.id.0)));
            paired.into_iter().map(|(d, s, _)| (d, s)).unzip()
        } else {
            let (mut docs, mut seqs) = (docs, seqs);
            layout_compaction::sort_flush_docs(
                &state.manifest,
                layout_enabled,
                &mut docs,
                Some(&mut seqs),
            );
            (docs, seqs)
        };
        let writer = SegmentWriter::new(seg_id.clone(), seg_dir.clone())
            .with_analysis(&state.manifest.analysis_config())
            .with_time_field(&time_field);
        let mut writer = match segment_format {
            Some(fmt) => fmt.apply_to(writer),
            None => writer,
        };
        for doc in &docs {
            writer.add_document(doc.id.clone(), doc.fields.clone());
        }
        let footer = match writer.finalize(bm25_params) {
            Ok(footer) => footer,
            Err(e) => {
                let committed_through = state.committed_through;
                state
                    .buffer
                    .as_mut()
                    .unwrap()
                    .restore(docs, seqs, committed_through);
                return Err(e);
            }
        };
        let size_bytes = segment_dir_bytes(&seg_dir);
        // instr: a segment this synchronous flush wrote (under the caller's
        // trigger; a delete by filter tags its own).
        if let Some(bytes) = size_bytes {
            instr::record_flushed_segment(bytes);
        }
        instr::record_flush_by_trigger(1, docs.len());

        fail::fail_point!("flush.segment_written");

        // WAL reclamation waits for durable manifest publication.
        let _ = (wal_enabled, wal);
        state.tail_epoch += 1;
        let seq = state.wal_sequence;
        state
            .manifest
            .record_wal_checkpoint(wal.origin().to_owned(), seq);
        if state.buffered_upserts_pending {
            for (seg, seqs) in upsert_tombstones {
                state.tombstones.entry(seg).or_default().extend(seqs);
            }
            state.manifest.tombstones = state.tombstones.clone();
            state.buffered_upserts_pending = false;
        }
        state.unpublished_flushes.push(UnpublishedFlush {
            segment: seg_id.clone(),
            origin: wal.origin().to_owned(),
            seqs,
        });

        Self::remember_flushed_ids_in(state, &seg_id, &docs);
        if !state.manifest.versioned_tombstones.is_empty() {
            for doc in &docs {
                state.manifest.versioned_tombstones.remove(&doc.id.0);
            }
        }

        state.known = true;
        state.manifest.version += 1;
        let entry = ManifestEntry::from_footer(&footer, &time_field)
            .with_key_bounds(&footer, &state.manifest.layout_key_columns())
            .with_size_bytes(size_bytes);
        let entry = layout_compaction::place_flushed(entry, &state.manifest, layout_enabled, &docs);
        state.manifest.segments.push(entry);
        // Written under an older schema than the one now in force (a
        // flush or merge that began before indexing was enabled for a
        // field): pending for that field (`kosha_core::reindex`).
        state
            .manifest
            .note_segment_indexing(&footer.segment_id, &footer.unindexed_fields);
        state.manifest.remember_segment_footer(footer);
        Ok(())
    }

    /// Compact a namespace using the indexer's default tiered policy.
    pub fn compact_namespace(&self, namespace: &NamespaceId) -> Result<CompactResult, KoshaError> {
        self.compact_namespace_with_options(
            namespace,
            CompactOptions::tiered(self.compaction_policy.clone()),
        )
    }

    /// Drop every segment in `namespace` whose `max(field) < now_ms - max_age`
    /// from the manifest in one version bump, with zero tombstones, zero
    /// hydration, and zero compaction rewrites (#708).
    ///
    /// Dropped segments are scheduled for local GC via [`Self::retire_locally`],
    /// and the caller's subsequent publish (`prepare_publication`) records them
    /// in `Manifest::retired` in one atomic CAS so S3 segment GC reclaims their
    /// objects cleanly.
    pub fn expire_segments_by_retention(
        &self,
        namespace: &NamespaceId,
        now_ms: i64,
    ) -> Result<RetentionExpiryOutcome, KoshaError> {
        let handle = self.ns_handle(namespace);
        let _compact = handle.compact.lock().unwrap();
        let _mutation = handle.mutation.lock().unwrap();
        let mut state = handle.state.lock().unwrap();
        if !state.known {
            return Ok(RetentionExpiryOutcome::default());
        }
        let Some(policy) = state
            .manifest
            .schema
            .as_ref()
            .and_then(|s| s.retention.clone())
        else {
            return Ok(RetentionExpiryOutcome::default());
        };
        let cutoff_ms = policy.cutoff_epoch_ms(now_ms);
        let manifest_time_field = state.manifest.effective_time_field().to_string();
        let field = policy.effective_field(&manifest_time_field).to_string();

        let mut expired: Vec<SegmentId> = Vec::new();
        let mut oldest_retained_ms: Option<i64> = None;

        for entry in &state.manifest.segments {
            let bounds = if field == manifest_time_field {
                entry.time_bounds
            } else {
                None
            }
            .or_else(|| {
                state
                    .manifest
                    .segment_footer(&entry.segment_id)
                    .and_then(|f| {
                        if let Some(tb) = f.time_bounds.as_ref().filter(|tb| tb.field == field) {
                            return Some([tb.min_ms, tb.max_ms]);
                        }
                        f.filter_columns.as_deref().and_then(|cols| {
                            cols.iter().find_map(|c| {
                                if c.name == field {
                                    c.stats
                                        .min_epoch_ms
                                        .zip(c.stats.max_epoch_ms)
                                        .map(|(a, b)| [a, b])
                                } else {
                                    None
                                }
                            })
                        })
                    })
            });

            if let Some([min_ms, max_ms]) = bounds {
                if max_ms < cutoff_ms {
                    expired.push(entry.segment_id.clone());
                } else {
                    oldest_retained_ms =
                        Some(oldest_retained_ms.map_or(min_ms, |cur| cur.min(min_ms)));
                }
            }
        }

        if expired.is_empty() {
            return Ok(RetentionExpiryOutcome {
                segments_dropped: 0,
                dropped_ids: Vec::new(),
                oldest_retained_ms,
                cutoff_ms,
            });
        }

        let expired_set: HashSet<SegmentId> = expired.iter().cloned().collect();
        state
            .manifest
            .segments
            .retain(|e| !expired_set.contains(&e.segment_id));
        state.manifest.version += 1;
        for seg_id in &expired {
            state.tombstones.remove(seg_id);
            state.manifest.segment_footers.remove(seg_id);
            state.manifest.deletion_vectors.remove(seg_id);
        }
        state.manifest.tombstones = state.tombstones.clone();
        // Reset cached IdIndex lazily so expired segment IDs are forgotten.
        state.id_index = None;
        let version = state.manifest.version;
        self.retire_locally(
            &mut state,
            namespace,
            version,
            expired.iter().map(|id| (id.clone(), None)).collect(),
        );

        Ok(RetentionExpiryOutcome {
            segments_dropped: expired.len(),
            dropped_ids: expired,
            oldest_retained_ms,
            cutoff_ms,
        })
    }

    /// Compact a namespace under explicit options (tiered vs emergency full).
    ///
    /// Holds the per-namespace `compact` lock for the whole operation, but
    /// releases `state` during merge I/O so other work on this namespace (and
    /// every other namespace) is not blocked on disk reads/writes.
    pub fn compact_namespace_with_options(
        &self,
        namespace: &NamespaceId,
        opts: CompactOptions,
    ) -> Result<CompactResult, KoshaError> {
        self.compact_namespace_with_options_impl(namespace, opts, || {})
    }

    /// Same as `compact_namespace_with_options`, but calls `after_plan` once
    /// the tombstone snapshot below has been taken and `state` released,
    /// immediately before merge I/O starts — the exact window in which a
    /// concurrent `delete_by_query` can land on an input segment. Always
    /// `|| {}` in production; the test-only seam a race regression needs to
    /// land a delete deterministically instead of racing real threads
    /// against merge I/O timing. See
    /// `compact_carries_forward_a_delete_that_lands_mid_merge`.
    fn compact_namespace_with_options_impl(
        &self,
        namespace: &NamespaceId,
        opts: CompactOptions,
        after_plan: impl FnOnce(),
    ) -> Result<CompactResult, KoshaError> {
        // Phase D: out of the layout rollout scope, plan as with the switch
        // off (the selectors check `layout.disabled` themselves).
        let mut opts = opts;
        opts.policy.layout.scope_to(&namespace.0);
        let vector_index = opts.vector_index;
        let select = |manifest: &Manifest, seg_dir: &dyn Fn(&SegmentId) -> PathBuf| {
            select_merge_inputs(
                manifest,
                &opts,
                |seg_id| seg_dir(seg_id).exists(),
                |seg_id| segment_dir_bytes(&seg_dir(seg_id)),
            )
        };
        let first = self.compact_with_selector(namespace, select, vector_index, after_plan)?;
        // Segments with no live document are planned as a group of their
        // own (see `select_merge_inputs`); the live group follows in the
        // same call, as a pass without them would have merged it.
        if !first.merged || first.output.is_some() {
            return Ok(first);
        }
        let live = self.compact_with_selector(namespace, select, vector_index, || {})?;
        if !live.merged {
            return Ok(first);
        }
        let mut merged_inputs = first.merged_inputs;
        merged_inputs.extend(live.merged_inputs);
        Ok(CompactResult {
            merged: true,
            segments_before: first.segments_before,
            segments_after: live.segments_after,
            segments_merged: first.segments_merged + live.segments_merged,
            merged_inputs,
            output: live.output,
            outputs: live.outputs,
            keep_local: live.keep_local,
            vector_seeding: live.vector_seeding,
            vector_build_paths: live.vector_build_paths,
        })
    }

    /// Merge exactly the segments of a plan made beforehand with
    /// [`plan_merge_group`] (#242): the caller planned from remote sizes,
    /// hydrated only these inputs, and now merges them. Re-planning here
    /// from whatever happens to be on local disk could pick a different
    /// group (fresh flushes are local too), so the plan is honored as
    /// given, minus any input that has since left the manifest or is not
    /// on local disk (hydration failed; a fully deleted input is never
    /// read, so it needs no local copy). Fewer than two left is a no-op,
    /// unless they are one tombstone-heavy or fully deleted segment.
    pub fn compact_planned(
        &self,
        namespace: &NamespaceId,
        plan: &MergePlan,
    ) -> Result<CompactResult, KoshaError> {
        let streams = self.merge_streams();
        self.compact_with_selector(
            namespace,
            |manifest, seg_dir| {
                // G2 phase B plans are all-or-nothing: every planned input
                // must still be listed (and, unless the plan only relabels,
                // on local disk). Merging a subset would break a level's
                // non-overlap or join non-neighbours; nothing is merged and
                // the caller retries.
                if let Some(pl) = plan.layout.as_ref() {
                    let relabel = pl.kind == layout_compaction::PlanKind::Move;
                    // Phase G: an input the merge streams needs no local copy.
                    let streams = streams.is_some() && pl.bulk.as_ref().is_some_and(|b| b.streamed);
                    let mut inputs = Vec::with_capacity(plan.inputs.len());
                    for planned in &plan.inputs {
                        let entry = manifest
                            .segments
                            .iter()
                            .find(|e| e.segment_id == planned.segment_id)?;
                        if !relabel
                            && !is_fully_deleted(entry, manifest.tombstones.get(&entry.segment_id))
                            && !seg_dir(&entry.segment_id).exists()
                            && !(streams
                                && stream_merge::streams_input(
                                    &self.compaction_policy,
                                    manifest,
                                    entry,
                                ))
                        {
                            return None;
                        }
                        inputs.push(entry.clone());
                    }
                    return (!inputs.is_empty()).then_some(MergePlan {
                        inputs,
                        layout: plan.layout.clone(),
                    });
                }
                let inputs: Vec<ManifestEntry> = plan
                    .inputs
                    .iter()
                    .filter_map(|planned| {
                        manifest
                            .segments
                            .iter()
                            .find(|e| e.segment_id == planned.segment_id)
                    })
                    .filter(|e| {
                        is_fully_deleted(e, manifest.tombstones.get(&e.segment_id))
                            || seg_dir(&e.segment_id).exists()
                    })
                    .cloned()
                    .collect();
                let (dead, mut live): (Vec<ManifestEntry>, Vec<ManifestEntry>) = inputs
                    .into_iter()
                    .partition(|e| is_fully_deleted(e, manifest.tombstones.get(&e.segment_id)));
                // Live inputs: two or more, or one tombstone-heavy (#464) or
                // reindex-pending (`kosha_core::reindex`) segment; a lone
                // other one is not rewritten for nothing. Inputs with no
                // live document are always dropped.
                if live.len() < 2
                    && !compaction::is_single_rewrite(manifest, &self.compaction_policy, &live)
                {
                    live.clear();
                }
                let mut inputs = dead;
                inputs.extend(live);
                (!inputs.is_empty()).then_some(MergePlan {
                    inputs,
                    layout: plan.layout.clone(),
                })
            },
            None,
            || {},
        )
    }

    fn compact_with_selector(
        &self,
        namespace: &NamespaceId,
        select: impl FnOnce(&Manifest, &dyn Fn(&SegmentId) -> PathBuf) -> Option<MergePlan>,
        // How the merged vector indexes are built (#253); `None` reads
        // `KOSHA_VECTOR_COMPACTION`.
        vector_index: Option<kosha_segment::VectorCompactionMode>,
        after_plan: impl FnOnce(),
    ) -> Result<CompactResult, KoshaError> {
        // Merging without the inputs' deletes would bring deleted
        // documents back in the merged segment.
        self.require_deletes(namespace)?;
        let handle = self.ns_handle(namespace);
        let _compact_guard = handle.compact.lock().unwrap();

        let (
            plan,
            tombstones,
            bm25_params,
            segments_before,
            analysis,
            time_field,
            sort_by_time,
            input_dirs,
            layout_cfg,
        ) = {
            let mut state = handle.state.lock().unwrap();
            if !state.known {
                return Ok(CompactResult::unchanged(0));
            }
            let segments_before = state.manifest.segments.len();
            let manifest = &state.manifest;
            // A branch's inherited segments live under their home
            // namespace's prefix (#208).
            let seg_dir =
                |seg_id: &SegmentId| manifest.segment_dir(&self.data_dir, namespace, seg_id);
            let plan = match select(manifest, &seg_dir) {
                Some(p) => p,
                None => {
                    let pruned = prune_expired_versioned_tombstones_in(
                        &mut state.manifest.versioned_tombstones,
                        unix_now_ms(),
                        self.versioned_tombstone_grace,
                    );
                    if pruned > 0 {
                        state.manifest.version += 1;
                        state.shared_manifest = None;
                    }
                    return Ok(CompactResult::unchanged(segments_before));
                }
            };
            // G4 step 1: a merge copies its inputs' row ids. An input of an
            // opted-in namespace without a span yet (not published, or
            // published by another writer this one has not followed since)
            // would leave the merge without its documents' ids, and a
            // namespace index built over them would lose those documents.
            // Wait for the span instead: it arrives with the next
            // publication this writer makes or adopts.
            if state.manifest.row_ids_wanted() {
                // An empty segment holds no id to lose.
                let unspanned = plan.inputs.iter().find(|e| {
                    e.row_ids.is_none()
                        && e.doc_count > 0
                        && !is_fully_deleted(e, state.tombstones.get(&e.segment_id))
                });
                if let Some(entry) = unspanned {
                    eprintln!(
                        "INFO: compaction of {} deferred: input {} has no row ids yet",
                        namespace.0, entry.segment_id.0
                    );
                    return Ok(CompactResult::unchanged(segments_before));
                }
            }
            let mut tombstones = HashMap::new();
            for entry in &plan.inputs {
                if let Some(ts) = state.tombstones.get(&entry.segment_id) {
                    tombstones.insert(entry.segment_id.clone(), ts.clone());
                }
            }
            let bm25_params = state
                .buffer
                .as_ref()
                .map(|b| b.bm25_params.clone())
                .unwrap_or_else(|| self.bm25_params.clone());
            // Ensure buffer exists so future flushes keep stable params.
            let _ = Self::buffer_mut_in(
                &mut state,
                namespace.clone(),
                &self.data_dir,
                &self.bm25_params,
            );
            // Merged documents are re-analyzed under the namespace's
            // *current* schema (#220): compaction is how segments written
            // with an older analyzer converge on the new one.
            let analysis = state.manifest.analysis_config();
            let time_field = state.manifest.effective_time_field().to_string();
            let sort_by_time = state
                .manifest
                .schema
                .as_ref()
                .and_then(|s| s.time_partition.as_ref())
                .is_some_and(|tp| tp.sort_within_segment);
            // Inputs are read where they live: a branch's inherited inputs
            // stay in the parent's prefix (#208). The output always goes to
            // this namespace's own prefix.
            let input_dirs: HashMap<SegmentId, PathBuf> = plan
                .inputs
                .iter()
                .map(|entry| {
                    let dir =
                        state
                            .manifest
                            .segment_dir(&self.data_dir, namespace, &entry.segment_id);
                    (entry.segment_id.clone(), dir)
                })
                .collect();
            let layout_cfg = state
                .manifest
                .schema
                .as_ref()
                .and_then(|s| s.layout.clone());
            (
                plan,
                tombstones,
                bm25_params,
                segments_before,
                analysis,
                time_field,
                sort_by_time,
                input_dirs,
                layout_cfg,
            )
        };

        // Inputs with no live document under the snapshot are dropped
        // without being read: nothing in them reaches the output, and the
        // caller did not hydrate them. The snapshot is at least what the
        // plan saw, so every input planned as fully deleted is in here.
        let dead_inputs: HashSet<SegmentId> = plan
            .inputs
            .iter()
            .filter(|e| is_fully_deleted(e, tombstones.get(&e.segment_id)))
            .map(|e| e.segment_id.clone())
            .collect();

        after_plan();
        fail::fail_point!("compaction.planned");

        // G2 phase B: a clustered plan (levels, trivial move, rewrite).
        if let Some(pl) = plan
            .layout
            .clone()
            .filter(|l| l.kind != layout_compaction::PlanKind::Arrival)
        {
            return self.compact_clustered(
                namespace,
                &handle,
                &plan,
                pl,
                clustered_merge::Snapshot {
                    tombstones,
                    bm25_params,
                    segments_before,
                    analysis,
                    time_field,
                    input_dirs,
                    dead_inputs,
                    layout: layout_cfg,
                },
                vector_index,
            );
        }
        let _ = layout_cfg;

        // ── Merge I/O with state lock released (DESIGN.md §7.1) ──────────
        let ns_dir = self.data_dir.join(&namespace.0);
        let seg_id = SegmentId(format!(
            "{}-compact-{}",
            namespace.0.replace('/', "_"),
            uuid::Uuid::new_v4().simple()
        ));
        let seg_dir = ns_dir.join(seg_id.0.as_str());
        // Research #388: a merge keeps its inputs' doc-store format unless
        // `KOSHA_DOC_STORE_COMPRESSION` says otherwise. Footers only; an
        // unreadable one is decided by the open below, as before.
        let mut any_input_compressed = false;
        let mut any_input_blocked = false;
        let mut input_vector_metrics: std::collections::BTreeMap<
            String,
            kosha_core::DistanceMetric,
        > = std::collections::BTreeMap::new();
        for entry in &plan.inputs {
            if dead_inputs.contains(&entry.segment_id) {
                continue;
            }
            if let Ok(footer) =
                kosha_segment::SegmentReader::read_footer(&input_dirs[&entry.segment_id])
            {
                if footer.doc_store_compression.is_some() {
                    any_input_compressed = true;
                }
                if footer.inverted_prefix_index {
                    any_input_blocked = true;
                }
                if let Some(ref vector_fields) = footer.vector_fields {
                    for vf in vector_fields {
                        if let Some(&prev) = input_vector_metrics.get(&vf.name) {
                            if prev != vf.distance_metric {
                                return Err(KoshaError::InvalidQuery(format!(
                                    "compaction refused: vector field '{}' has mixed distance metrics ({} vs {})",
                                    vf.name,
                                    prev.as_str(),
                                    vf.distance_metric.as_str()
                                )));
                            }
                        } else {
                            input_vector_metrics.insert(vf.name.clone(), vf.distance_metric);
                        }
                    }
                }
            }
        }
        let mut writer = self.apply_segment_format(
            kosha_segment::SegmentWriter::new(seg_id.clone(), seg_dir)
                .with_analysis(&analysis)
                .with_time_field(&time_field)
                .inherit_doc_store_compression(any_input_compressed)
                .inherit_inverted_prefix_index(any_input_blocked)
                .with_vector_radius_reference(true),
        );
        for (field, metric) in &input_vector_metrics {
            writer = writer.with_distance_metric(field.clone(), *metric);
        }
        let mut any_docs = false;
        let old_segment_ids = plan.input_ids();
        let vector_mode =
            vector_index.unwrap_or_else(kosha_segment::VectorCompactionMode::from_env);
        // `lire` and `centroids` both hand the inputs' postings to the
        // writer: `centroids` falls back to them when the inputs large
        // enough to offer centroids hold under half the column.
        let seed_vectors = vector_mode != kosha_segment::VectorCompactionMode::Rebuild;
        let seed_centroids = vector_mode == kosha_segment::VectorCompactionMode::Centroids;
        // `centroids`: start centroids gathered per input right after it is
        // copied (its remap is final then), bounded per column by 2 x nlist
        // x dim floats; nlist from the planned live docs, re-cut to the
        // actual output size before the build.
        let mut centroid_acc: HashMap<String, OutputCentroids> = HashMap::new();
        let planned_live_docs: usize = plan
            .inputs
            .iter()
            .filter(|e| !dead_inputs.contains(&e.segment_id))
            .map(|e| {
                let dead = tombstones.get(&e.segment_id).map_or(0, |t| t.len());
                (e.doc_count as usize).saturating_sub(dead)
            })
            .sum();
        let vector_profile = if seed_vectors
            && std::env::var("KOSHA_VECTOR_COMPACTION_PROFILE").as_deref() == Ok("1")
        {
            writer = writer.with_vector_compaction_profile();
            Some(writer.vector_index_builds())
        } else {
            None
        };
        // Per plan input (same index as `plan.inputs`): old doc_seq → the
        // doc's doc_seq in the merged output, `u32::MAX` for a doc not
        // copied (excluded by the snapshot below). `SegmentWriter::add_document`
        // assigns doc_seq as `self.doc_records.len()` at call time (strictly
        // in call order), so `next_new_seq` tracks it exactly. Read to seed
        // the merged vector index (#253), to carry a tombstone forward (see
        // the publish block below), and kept until this compaction is
        // published (`CompactionRemap`). 4 bytes per input document,
        // allocated once at the input's size; a dead input gets none.
        let mut input_maps: Vec<Vec<u32>> = plan
            .inputs
            .iter()
            .map(|e| {
                if dead_inputs.contains(&e.segment_id) {
                    Vec::new()
                } else {
                    vec![u32::MAX; e.doc_count as usize]
                }
            })
            .collect();
        fn set_seq(map: &mut Vec<u32>, old: u32, new: u32) {
            let old = old as usize;
            if map.len() <= old {
                map.resize(old + 1, u32::MAX);
            }
            map[old] = new;
        }
        let mut next_new_seq: u32 = 0;
        // G4 step 1: every copied document keeps its row id, so a namespace
        // vector index built over row ids survives this merge. `None` when
        // no input has row ids (the output then gets fresh ones at its
        // first publish, like any segment).
        let mut row_ids = MergedRowIds::for_inputs(&plan.inputs, &input_dirs, &dead_inputs);

        // #385: BP buffers the whole merged output in memory, so it only
        // runs when explicitly opted in for compaction and the merge is
        // small enough; otherwise the streaming path below (input order).
        let bp_compaction = self.doc_reorder == kosha_segment::DocReorder::Bp && {
            let planned_live: u64 = plan
                .inputs
                .iter()
                .map(|e| {
                    let dead = tombstones.get(&e.segment_id).map_or(0, |t| t.len()) as u64;
                    (e.doc_count as u64).saturating_sub(dead)
                })
                .sum();
            let cap = self.doc_reorder_compaction_max_docs;
            if planned_live > cap {
                eprintln!(
                    "WARN: KOSHA_DOC_REORDER=bp but compaction of {} has {planned_live} live docs \
                     > KOSHA_DOC_REORDER_COMPACTION_MAX_DOCS={cap}; merging in input order",
                    namespace.0
                );
            }
            planned_live <= cap
        };
        if bp_compaction {
            // #385: the merged output's doc_seqs follow recursive graph
            // bisection instead of input order. Every live input document
            // is buffered (memory: the whole merged output's stored
            // records, unlike the streaming path below), ordered, then
            // added in that order, so the writer's own doc_seq-keyed
            // structures follow; `input_maps` (vector seeds, carried
            // tombstones) follow the same order. Experimental, off by default.
            let mut readers = Vec::with_capacity(plan.inputs.len());
            type Buffered = (
                usize,
                u32,
                DocumentId,
                Vec<kosha_core::Field>,
                Vec<(usize, Vec<f32>)>,
            );
            let mut buffered: Vec<Buffered> = Vec::new();
            for (input, entry) in plan.inputs.iter().enumerate() {
                if dead_inputs.contains(&entry.segment_id) {
                    continue;
                }
                let reader =
                    kosha_segment::SegmentReader::open(input_dirs[&entry.segment_id].clone())?;
                let ts = tombstones.get(&entry.segment_id);
                // `?`: a doc that fails to read aborts the compaction, as
                // in the streaming path below.
                for raw in reader.iter_doc_records_raw() {
                    let kosha_segment::RawDocRecord {
                        record: doc_rec,
                        vectors,
                    } = raw?;
                    if ts.is_some_and(|set| set.contains(&doc_rec.doc_seq)) {
                        continue;
                    }
                    buffered.push((
                        input,
                        doc_rec.doc_seq,
                        doc_rec.doc_id,
                        doc_rec.fields,
                        vectors,
                    ));
                }
                readers.push((input, reader));
            }
            let order = writer.bp_order(
                buffered.iter().map(|b| b.3.as_slice()),
                &kosha_segment::BpConfig::default(),
            );
            let mut slots: Vec<Option<Buffered>> = buffered.into_iter().map(Some).collect();
            for old in order {
                let (input, old_seq, doc_id, fields, vectors) = slots[old as usize]
                    .take()
                    .expect("bp_order is a permutation");
                set_seq(&mut input_maps[input], old_seq, next_new_seq);
                if let Some(ids) = row_ids.as_mut() {
                    ids.push(&plan.inputs[input].segment_id, old_seq);
                }
                next_new_seq += 1;
                writer.add_document_with_vectors(doc_id, fields, vectors);
                any_docs = true;
            }
            if seed_vectors {
                for (input, reader) in &readers {
                    seed_merged_vector_index(reader, &input_maps[*input], &mut writer);
                    if seed_centroids {
                        collect_output_centroids(
                            reader,
                            &input_maps[*input],
                            0,
                            u32::MAX,
                            planned_live_docs,
                            &mut centroid_acc,
                        );
                    }
                }
            }
        } else if sort_by_time {
            // #709: streaming k-way chronological merge (O(k) memory, k <= 32).
            // Keeps merged time-window segments sorted by timestamp so block
            // zone maps remain effective after compaction.
            let mut live_inputs: Vec<(usize, &ManifestEntry, kosha_segment::SegmentReader)> =
                Vec::with_capacity(plan.inputs.len());
            for (idx, entry) in plan.inputs.iter().enumerate() {
                if dead_inputs.contains(&entry.segment_id) {
                    continue;
                }
                let reader =
                    kosha_segment::SegmentReader::open(input_dirs[&entry.segment_id].clone())?;
                live_inputs.push((idx, entry, reader));
            }
            let mut iters: Vec<_> = live_inputs
                .iter()
                .map(|(_, _, reader)| reader.iter_doc_records_raw())
                .collect();
            let mut heads: Vec<Option<kosha_segment::RawDocRecord>> =
                (0..live_inputs.len()).map(|_| None).collect();
            let mut heap: std::collections::BinaryHeap<std::cmp::Reverse<(i64, String, usize)>> =
                std::collections::BinaryHeap::with_capacity(live_inputs.len());

            fn next_live<I>(
                iter: &mut I,
                ts_set: Option<&HashSet<u32>>,
                time_field: &str,
            ) -> Result<Option<(i64, String, kosha_segment::RawDocRecord)>, KoshaError>
            where
                I: Iterator<Item = Result<kosha_segment::RawDocRecord, KoshaError>>,
            {
                for raw in iter {
                    let rec = raw?;
                    if ts_set.is_some_and(|set| set.contains(&rec.record.doc_seq)) {
                        continue;
                    }
                    let ts = kosha_core::extract_doc_epoch_ms(&rec.record.fields, time_field)
                        .unwrap_or(i64::MAX);
                    let id = rec.record.doc_id.0.clone();
                    return Ok(Some((ts, id, rec)));
                }
                Ok(None)
            }

            for i in 0..live_inputs.len() {
                let ts_set = tombstones.get(&live_inputs[i].1.segment_id);
                if let Some((ts, id, rec)) = next_live(&mut iters[i], ts_set, &time_field)? {
                    heads[i] = Some(rec);
                    heap.push(std::cmp::Reverse((ts, id, i)));
                }
            }

            while let Some(std::cmp::Reverse((_, _, i))) = heap.pop() {
                let kosha_segment::RawDocRecord {
                    record: doc_rec,
                    vectors,
                } = heads[i].take().expect("heap entry has live head record");
                set_seq(
                    &mut input_maps[live_inputs[i].0],
                    doc_rec.doc_seq,
                    next_new_seq,
                );
                if let Some(ids) = row_ids.as_mut() {
                    ids.push(&live_inputs[i].1.segment_id, doc_rec.doc_seq);
                }
                next_new_seq += 1;
                writer.add_document_with_vectors(doc_rec.doc_id, doc_rec.fields, vectors);
                any_docs = true;

                let ts_set = tombstones.get(&live_inputs[i].1.segment_id);
                if let Some((ts, id, rec)) = next_live(&mut iters[i], ts_set, &time_field)? {
                    heads[i] = Some(rec);
                    heap.push(std::cmp::Reverse((ts, id, i)));
                }
            }
            drop(iters);
            if seed_vectors {
                for (input, _, reader) in &live_inputs {
                    seed_merged_vector_index(reader, &input_maps[*input], &mut writer);
                    if seed_centroids {
                        collect_output_centroids(
                            reader,
                            &input_maps[*input],
                            0,
                            u32::MAX,
                            planned_live_docs,
                            &mut centroid_acc,
                        );
                    }
                }
            }
        } else {
            for (input, entry) in plan.inputs.iter().enumerate() {
                if dead_inputs.contains(&entry.segment_id) {
                    continue;
                }
                let reader =
                    kosha_segment::SegmentReader::open(input_dirs[&entry.segment_id].clone())?;
                let ts = tombstones.get(&entry.segment_id);
                // `?` here is deliberate: a doc that fails to read must abort
                // the whole compaction, not just be skipped from the merge
                // output — see `iter_doc_records`'s doc comment for the
                // incident this silent-drop used to cause. `add_document`
                // streams into `seg_dir/.build` (#242), but aborting here drops
                // the writer, and `SegmentWriter`'s `Drop` removes that scratch
                // (and `seg_dir` itself, still empty), so no partial output is
                // left on disk.
                //
                // `iter_doc_records_raw` hands sidecar vectors over as f32, so
                // they pass straight into the output without a JSON round trip
                // (#242); inline-stored vectors stay JSON in their fields.
                for raw in reader.iter_doc_records_raw() {
                    let kosha_segment::RawDocRecord {
                        record: doc_rec,
                        vectors,
                    } = raw?;
                    if ts.is_some_and(|set| set.contains(&doc_rec.doc_seq)) {
                        continue;
                    }
                    set_seq(&mut input_maps[input], doc_rec.doc_seq, next_new_seq);
                    if let Some(ids) = row_ids.as_mut() {
                        ids.push(&entry.segment_id, doc_rec.doc_seq);
                    }
                    next_new_seq += 1;
                    writer.add_document_with_vectors(doc_rec.doc_id, doc_rec.fields, vectors);
                    any_docs = true;
                }
                if seed_vectors {
                    seed_merged_vector_index(&reader, &input_maps[input], &mut writer);
                    if seed_centroids {
                        collect_output_centroids(
                            &reader,
                            &input_maps[input],
                            0,
                            u32::MAX,
                            planned_live_docs,
                            &mut centroid_acc,
                        );
                    }
                }
            }
        }

        // No input held a live document: there is no output segment, and
        // the publish below only drops the inputs from the manifest. The
        // writer's `Drop` removes its empty output directory.
        let mut vector_build_paths = Vec::new();
        let footer = if any_docs {
            let mut centroids_offered: HashMap<String, usize> = HashMap::new();
            for (field, c) in centroid_acc.drain() {
                let (start, covered) = c.finish(next_new_seq as usize);
                centroids_offered.insert(field.clone(), start.len());
                writer.seed_vector_centroids(&field, start, covered);
            }
            let vector_builds = writer.vector_index_builds();
            let footer = writer.finalize(bm25_params)?;
            // One line per vector column: the staleness signals of a seeded
            // column (#464, what a KOSHA_VECTOR_REBUILD_* threshold is tuned
            // from), the build path and the partition-purity proxy.
            for build in vector_builds.lock().unwrap().iter() {
                vector_build_paths.push(build.path());
                eprintln!(
                    "INFO: compaction {}/{} vector field '{}': {build} build_path={} \
                     start_centroids={} centroids_offered={} cohesion={:.4} build_ms={}",
                    namespace.0,
                    seg_id.0,
                    build.field,
                    build.path(),
                    build.start_centroids,
                    centroids_offered.get(&build.field).copied().unwrap_or(0),
                    build.cohesion,
                    build.build_ms,
                );
            }
            Some(footer)
        } else {
            drop(writer);
            None
        };
        let output_segment_id = footer.as_ref().map(|_| seg_id.clone());
        let output_row_ids = match (&footer, row_ids.as_mut()) {
            (Some(_), Some(ids)) => ids.write(&ns_dir.join(&seg_id.0))?,
            _ => None,
        };
        drop(row_ids);
        let output_size_bytes = footer
            .as_ref()
            .and_then(|_| segment_dir_bytes(&ns_dir.join(&seg_id.0)));
        // Crash-point seam (#257): the merged segment is on disk, the
        // manifest still lists its inputs.
        fail::fail_point!("compaction.output_written");

        // ── CAS publish under state lock ─────────────────────────────────
        {
            let mut state = handle.state.lock().unwrap();
            let still_present = old_segment_ids
                .iter()
                .all(|id| state.manifest.segments.iter().any(|e| e.segment_id == *id));
            if !still_present {
                // A concurrent manifest change removed an input — drop the orphan
                // merge output rather than publishing a conflicting manifest.
                if footer.is_some() {
                    let _ = std::fs::remove_dir_all(ns_dir.join(&seg_id.0));
                }
                return Ok(CompactResult {
                    segments_before,
                    ..CompactResult::unchanged(state.manifest.segments.len())
                });
            }

            // Carry forward any tombstone added to an input segment *after*
            // the plan snapshot above but before this publish — a
            // `delete_by_query` landing mid-merge. Without this, the tombstone
            // below is unconditionally dropped with the rest of the input
            // segment's state, and the doc it targeted (already copied into
            // the merge output under the stale snapshot) comes back to life
            // in the merged segment. `input_maps` has no entry for a doc_seq
            // that was already tombstoned at snapshot time — it was excluded
            // from the merge output entirely, so there's nothing to carry.
            let mut carried_tombstones: HashSet<u32> = HashSet::new();
            for (input, old_id) in old_segment_ids.iter().enumerate() {
                let snapshot = tombstones.get(old_id);
                let Some(live) = state.tombstones.get(old_id) else {
                    continue;
                };
                for &old_seq in live {
                    if snapshot.is_some_and(|s| s.contains(&old_seq)) {
                        continue;
                    }
                    if let Some(&new_seq) = input_maps[input]
                        .get(old_seq as usize)
                        .filter(|&&new| new != u32::MAX)
                    {
                        carried_tombstones.insert(new_seq);
                    }
                }
            }

            // Until this compaction is published, a competing writer may
            // still delete documents in its inputs: keep where each copied
            // document went, so a rebase carries those deletes onto the
            // output instead of aborting (see `rebase_onto`).
            Self::record_compaction_remaps_in(
                &mut state,
                &old_segment_ids,
                std::mem::take(&mut input_maps),
                output_segment_id.iter().map(|id| (id.clone(), 0)).collect(),
                next_new_seq,
            );

            state
                .manifest
                .segments
                .retain(|e| !old_segment_ids.contains(&e.segment_id));
            // The inputs are gone, and with them their reindex-pending
            // entries: the output re-derived every column from the stored
            // documents under the current schema.
            state.manifest.retain_listed_reindex_pending();
            prune_expired_versioned_tombstones_in(
                &mut state.manifest.versioned_tombstones,
                unix_now_ms(),
                self.versioned_tombstone_grace,
            );
            state.manifest.version += 1;
            let merged_segment_id = seg_id.clone();
            if let Some(footer) = footer {
                let mut entry = ManifestEntry::from_footer(&footer, &time_field)
                    .with_key_bounds(&footer, &state.manifest.layout_key_columns())
                    .with_size_bytes(output_size_bytes);
                if self
                    .compaction_policy
                    .layout
                    .active(&namespace.0, &state.manifest)
                {
                    entry.arrival = layout_compaction::merged_arrival(&plan.inputs);
                }
                entry.row_ids = output_row_ids;
                state.manifest.segments.push(entry);
                // Written under an older schema than the one now in force (a
                // flush or merge that began before indexing was enabled for a
                // field): pending for that field (`kosha_core::reindex`).
                state
                    .manifest
                    .note_segment_indexing(&footer.segment_id, &footer.unindexed_fields);
                state.manifest.remember_segment_footer(footer);
            }
            state.known = true;
            for seg_id in &old_segment_ids {
                state.tombstones.remove(seg_id);
                state.manifest.segment_footers.remove(seg_id);
            }
            // The inputs stay on disk until no search can still read them
            // (#239): searches holding an older snapshot keep running.
            let version = state.manifest.version;
            self.retire_locally(
                &mut state,
                namespace,
                version,
                old_segment_ids
                    .iter()
                    .map(|id| (id.clone(), None))
                    .collect(),
            );
            if !carried_tombstones.is_empty() {
                state
                    .tombstones
                    .entry(merged_segment_id)
                    .or_default()
                    .extend(carried_tombstones);
            }
            Self::set_id_index_aside(&mut state);
        }

        let segments_after = self
            .manifest_cloned(namespace)
            .map(|m| m.segments.len())
            .unwrap_or(0);

        if let (Some(builds), Some(output_segment_id)) = (vector_profile, &output_segment_id) {
            let mut stderr = std::io::stderr().lock();
            for build in builds.lock().unwrap().iter() {
                if let Some(profile) = &build.rewrite_profile {
                    let event = serde_json::json!({
                        "namespace": namespace.0,
                        "segment": output_segment_id.0,
                        "field": build.field,
                        "lire": build.lire,
                        "rewrite": profile,
                    });
                    let _ = writeln!(stderr, "vector_compaction_profile {event}");
                }
            }
        }

        Ok(CompactResult {
            merged: true,
            segments_before,
            segments_after,
            segments_merged: old_segment_ids.len(),
            merged_inputs: old_segment_ids,
            outputs: output_segment_id.iter().cloned().collect(),
            output: output_segment_id,
            keep_local: Vec::new(),
            vector_seeding: None,
            vector_build_paths,
        })
    }

    /// Whether a scheduler should run a tiered compaction pass on `namespace`.
    pub fn needs_compaction(&self, namespace: &NamespaceId) -> bool {
        match self.manifest_cloned(namespace) {
            Some(m) => {
                needs_compaction(&m, &self.compaction_policy.scoped(&namespace.0))
                    || self.has_expired_versioned_tombstones(&m)
            }
            None => false,
        }
    }

    /// Whether `manifest` holds any versioned delete tombstones older than
    /// `KOSHA_VERSIONED_TOMBSTONE_GRACE` (#948).
    pub fn has_expired_versioned_tombstones(&self, manifest: &Manifest) -> bool {
        has_expired_versioned_tombstones_in(
            &manifest.versioned_tombstones,
            unix_now_ms(),
            self.versioned_tombstone_grace,
        )
    }

    pub fn flush_all(&self) -> Result<(), KoshaError> {
        let namespaces: Vec<NamespaceId> = {
            let map = self.namespaces.read().unwrap();
            map.keys().cloned().collect()
        };
        for ns in namespaces {
            self.flush_namespace(&ns)?;
        }
        Ok(())
    }

    /// Restore a persisted manifest (from the control store) on startup, so a
    /// previously-indexed namespace is searchable again after a restart.
    ///
    /// Also advances the namespace's segment counter past any restored
    /// segment IDs, so future flushes can't collide with segments that exist
    /// in durable storage (e.g. S3) but not on local disk.
    pub fn restore_manifest(&self, namespace: NamespaceId, manifest: Manifest) {
        let handle = self.ns_handle_raw(&namespace);
        let version = manifest.version;
        self.install_manifest(namespace, manifest);
        let state = handle.state.lock().unwrap();
        if state.known && state.manifest.version == version {
            handle
                .deletes_pending
                .store(false, std::sync::atomic::Ordering::Release);
        }
    }

    /// [`Self::restore_manifest`] for a manifest whose `deletion_vectors`
    /// have not been read (#858): boot registers every namespace this way,
    /// and the first access to it loads its deletes
    /// ([`Self::load_deletes`]). Nothing is served from it before then.
    /// A namespace whose deletes are already loaded gets this manifest's
    /// loaded now instead, and only keeps it unloaded if that fails.
    pub fn restore_manifest_unloaded(&self, namespace: NamespaceId, mut manifest: Manifest) {
        let mut pending = !manifest.deletion_vectors.is_empty();
        let handle = self.ns_handle_raw(&namespace);
        if pending
            && handle.state.lock().unwrap().known
            && !handle
                .deletes_pending
                .load(std::sync::atomic::Ordering::Acquire)
        {
            let _load = handle.deletes_load.lock().unwrap();
            match self.run_deletes_loader(&namespace, &mut manifest) {
                Ok(()) => {
                    self.deletes_loads
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    pending = false;
                }
                Err(error) => eprintln!(
                    "ERROR: cannot load the deletion data of {}: {error}",
                    namespace.0
                ),
            }
        }
        let version = manifest.version;
        if pending {
            // Before the unloaded manifest is visible: a reader that sees
            // it must load its deletes, never read it without them.
            handle
                .deletes_pending
                .store(true, std::sync::atomic::Ordering::Release);
        }
        self.install_manifest(namespace, manifest);
        let state = handle.state.lock().unwrap();
        if state.known && state.manifest.version == version {
            handle
                .deletes_pending
                .store(pending, std::sync::atomic::Ordering::Release);
        }
    }

    fn install_manifest(&self, namespace: NamespaceId, mut manifest: Manifest) {
        let handle = self.ns_handle_raw(&namespace);
        let state = handle.state.lock().unwrap();
        if state.known && state.manifest.version > manifest.version {
            return;
        }
        // Relearn vector dimensions from the restored segments on the next
        // write (#204); `vector_dims` is only ever locked before `state`.
        drop(state);
        handle.vector_dims.lock().unwrap().take();
        handle.known_fields.lock().unwrap().take();
        let mut state = handle.state.lock().unwrap();
        if state.known && state.manifest.version > manifest.version {
            return;
        }
        // Persisted manifests no longer carry footers (#241). Keep every
        // footer this process already parsed for a segment the new version
        // still lists, so a manifest refresh costs no footer I/O for
        // unchanged segments.
        manifest.carry_segment_footers_from(&state.manifest);
        let own_cp = self.own_wal_checkpoint(&namespace, &manifest);
        let advance_to = own_cp.unwrap_or(manifest.wal_checkpoint);
        self.wal.advance_past(&namespace, advance_to);
        if let Some(cp) = own_cp {
            // Lets a later reclamation of another namespace delete group
            // files this namespace shares with it.
            self.wal.note_checkpoint(&namespace, cp);
        }
        state.wal_sequence = state.wal_sequence.max(advance_to);
        let max_counter = manifest
            .segments
            .iter()
            .filter_map(|e| segment_flush_counter(&e.segment_id))
            .max();
        if let Some(max) = max_counter {
            let buf = Self::buffer_mut_in(
                &mut state,
                namespace.clone(),
                &self.data_dir,
                &self.bm25_params,
            );
            buf.segment_counter = buf.segment_counter.max(max + 1);
        }
        Self::set_id_index_aside(&mut state);
        let recovering = !state.recovered.is_empty();
        // What this manifest commits, not the highest ever adopted: an
        // admin import (or any restore) of a version with a lower own-stream
        // checkpoint, or none, no longer holds the writes above it.
        state.committed_through = own_cp.unwrap_or(0);
        if let Some(cp) = own_cp {
            Self::forget_committed_in(&mut state, cp);
        }
        // Local segments the restored manifest does not list are gone.
        let listed: HashSet<&SegmentId> = manifest.segments.iter().map(|e| &e.segment_id).collect();
        state
            .unpublished_flushes
            .retain(|flush| listed.contains(&flush.segment));
        drop(listed);
        if recovering {
            // Their documents and deletes are in the buffer: replayed from
            // here on like any buffered write.
            state.recovered.clear();
            let buffered = state
                .buffer
                .as_ref()
                .is_some_and(|b| !b.documents.is_empty());
            state.replay_required = buffered && !manifest.segments.is_empty();
        }
        state.tombstones = manifest.tombstones.clone();
        state.tail_epoch += 1;
        state.published_version = manifest.version;
        state.published_base = PublishedBase::of(&manifest, &manifest.tombstones);
        state.pending_bases.clear();
        // The installed manifest replaces any unpublished local compaction.
        state.compaction_remaps.clear();
        if state.known {
            let mut retired = dropped_segments(&state.manifest, &manifest);
            retired.extend(superseded_generations(&state.committed, &manifest));
            self.retire_locally(&mut state, &namespace, manifest.version, retired);
        }
        state.committed = CommittedRefs::of(&manifest);
        state.manifest = manifest;
        state.shared_manifest = None;
        state.known = true;
    }

    /// Forget a namespace that has been removed from the control store
    /// (branch deletion, #208).
    ///
    /// Waits for in-flight writes, flushes, upserts and compactions, then
    /// refuses with `InvalidQuery` if the namespace holds anything not yet
    /// published (buffered or WAL-recovered documents, deletes, or a
    /// manifest newer than the published one): the caller flushes and
    /// publishes first, and a write that slipped in between must not be
    /// silently dropped. Otherwise runs `while_locked` (the control-store
    /// removal and object reclamation) with every namespace lock held, so
    /// no write, flush or publish can interleave, and only on its success
    /// resets the namespace to unknown. A write that arrives afterwards
    /// starts a new, empty namespace of the same name.
    pub fn drop_branch_namespace(
        &self,
        namespace: &NamespaceId,
        while_locked: impl FnOnce() -> Result<(), KoshaError>,
    ) -> Result<(), KoshaError> {
        let handle = self.ns_handle(namespace);
        // The order every writer takes them: writes -> compact -> mutation
        // -> state.
        let _writes = Self::lock_writes(&handle);
        let _compact = handle.compact.lock().unwrap();
        let _mutation = handle.mutation.lock().unwrap();
        let mut state = handle.state.lock().unwrap();
        let buffered = state.buffer.as_ref().map_or(0, |b| b.documents.len());
        let unpublished_deletes = state.known
            && (PublishedBase::of(&state.manifest, &state.tombstones).tombstones
                != state.published_base.tombstones
                || state.manifest.versioned_tombstones
                    != state.published_base.versioned_tombstones);
        if buffered > 0
            || !state.recovered.is_empty()
            || !state.recovered_deletes.is_empty()
            || !state.recovered_versioned_tombstones.is_empty()
            || (state.known && state.manifest.version != state.published_version)
            || unpublished_deletes
        {
            return Err(KoshaError::InvalidQuery(format!(
                "namespace {} has writes that are not published yet; flush it and retry",
                namespace.0
            )));
        }
        while_locked()?;
        let wal_sequence = state.wal_sequence;
        *state = NamespaceState::new();
        // WAL sequences are process-wide; never hand one out twice.
        state.wal_sequence = wal_sequence;
        drop(state);
        // Everything was published, but WAL files can outlive their
        // checkpoint; with the manifest gone nothing would skip them on
        // replay, so discard the namespace's records (as `drop_namespace`
        // does for `DELETE /v1/namespaces/{ns}`).
        self.wal.discard_namespace(namespace)?;
        Ok(())
    }

    /// Set the namespace schema (#220), creating the namespace if needed.
    /// Every analyzer is resolved first, so an invalid schema is rejected
    /// with nothing changed. Only segments written from now on (flushes,
    /// and compaction outputs) use it; existing segments keep the chains
    /// recorded in their footers and are searched with those. The caller
    /// publishes the manifest.
    ///
    /// Returns whether anything changed (setting the same schema again is
    /// a no-op that does not bump the manifest version).
    pub fn set_schema(
        &self,
        namespace: &NamespaceId,
        schema: kosha_core::NamespaceSchema,
    ) -> Result<bool, KoshaError> {
        self.set_schema_inner(namespace, SchemaUpdate::Replace(Box::new(schema)), false)
    }

    /// Apply `key` as the system-chosen clustering key of `namespace`
    /// (G3 learned keys), through the same schema path an override takes,
    /// with its provenance. `Ok(false)` when an override (a declared key or
    /// `disabled`) is in place or nothing changed. A sharded root's caller
    /// applies it to every shard as the schema route does.
    pub fn apply_learned_layout(
        &self,
        namespace: &NamespaceId,
        key: Vec<String>,
        evidence: Option<String>,
    ) -> Result<bool, KoshaError> {
        // Phase D: never outside the layout rollout scope
        // (`KOSHA_LAYOUT_COMPACTION_NAMESPACES`), whoever asks. `disabled`
        // is an override `with_learned_layout` already refuses to replace.
        if !self.compaction_policy.layout.scope.matches(&namespace.0) {
            return Ok(false);
        }
        let applied_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as i64);
        self.set_schema_inner(
            namespace,
            SchemaUpdate::Learned {
                key,
                applied_at_ms,
                evidence,
            },
            false,
        )
    }

    /// Sets the initial schema of a newly created namespace (allows choosing
    /// any valid `embedding.distance_metric`, which is fixed from creation
    /// onward, #815).
    pub fn set_initial_schema(
        &self,
        namespace: &NamespaceId,
        schema: kosha_core::NamespaceSchema,
    ) -> Result<bool, KoshaError> {
        self.set_schema_inner(namespace, SchemaUpdate::Replace(Box::new(schema)), true)
    }

    fn set_schema_inner(
        &self,
        namespace: &NamespaceId,
        update: SchemaUpdate,
        is_creation: bool,
    ) -> Result<bool, KoshaError> {
        if let SchemaUpdate::Replace(schema) = &update {
            schema
                .resolve()
                .map_err(|e| KoshaError::InvalidQuery(format!("invalid schema: {e}")))?;
        }
        let handle = self.ns_handle(namespace);
        let _mutation = handle.mutation.lock().unwrap();
        let (existing_known, current) = {
            let st = handle.state.lock().unwrap();
            (st.known, st.manifest.schema.clone())
        };
        // The schema to store, decided under `mutation` against the schema
        // in place now, so a learned apply never sends a stale full schema
        // and a concurrent client update never loses the layout (G3).
        let schema = match update {
            SchemaUpdate::Replace(incoming) => {
                let carried = incoming.layout.is_none()
                    && current.as_ref().is_some_and(|c| c.layout.is_some());
                let schema = match current.as_ref() {
                    Some(current) => current.keep_layout(*incoming),
                    None => *incoming,
                };
                // The carried layout is re-validated against the new fields.
                match (carried, schema.resolve()) {
                    (_, Ok(_)) | (false, Err(_)) => schema,
                    (true, Err(e)) => {
                        let learned = schema.layout.as_ref().is_some_and(|l| !l.is_override());
                        if !learned {
                            return Err(KoshaError::InvalidQuery(format!(
                                "invalid schema: the namespace's layout override no longer \
                                 fits it ({e}); send a `layout` with the schema"
                            )));
                        }
                        // A learned key the new schema rules out is dropped;
                        // the system may learn another.
                        kosha_core::NamespaceSchema {
                            layout: None,
                            ..schema
                        }
                    }
                }
            }
            SchemaUpdate::Learned {
                key,
                applied_at_ms,
                evidence,
            } => {
                let base = current.clone().unwrap_or_default();
                match base
                    .with_learned_layout(key, applied_at_ms, evidence)
                    .map_err(|e| KoshaError::InvalidQuery(format!("invalid learned layout: {e}")))?
                {
                    Some(schema) => schema,
                    None => return Ok(false),
                }
            }
        };
        // Distance metric is fixed at namespace creation (#815): any change on
        // an existing namespace is a 400 (even with zero documents).
        if !is_creation && existing_known {
            let old_schema = current.as_ref().cloned().unwrap_or_default();
            if let Some(conflict) = old_schema.distance_metric_conflict(&schema) {
                return Err(KoshaError::InvalidQuery(conflict));
            }
        }
        // Backstop for callers that skipped `embedding_conflict` (the HTTP
        // layer checks first and answers 409); re-checked here, where no
        // flush can land in between.
        if let Some(conflict) = self.embedding_conflict_in(namespace, &handle, &schema) {
            return Err(KoshaError::InvalidQuery(conflict));
        }
        // Schema evolution rules (#347), re-checked here for the same
        // reason: every route that sets a schema comes through this.
        let existing = self.schema_existing_data_in(namespace, &handle);
        if let Err(refused) =
            kosha_core::schema_evolution::check(current.as_ref(), &schema, &existing)
        {
            return Err(KoshaError::InvalidQuery(refused.message));
        }
        let mut state = handle.state.lock().unwrap();
        if state.known && state.manifest.schema.as_ref() == Some(&schema) {
            return Ok(false);
        }
        let prev_time_field = state.manifest.effective_time_field().to_string();
        let next_time_field = schema.effective_time_field().to_string();
        if prev_time_field != next_time_field {
            // Re-pointed time_field invalidates persisted per-segment bounds
            // from the previous field; clear them so pruning never mis-prunes.
            for entry in &mut state.manifest.segments {
                entry.time_bounds = None;
            }
        }
        // A field the old schema stored without indexing and the new one
        // indexes: every segment listed now lacks its column, so searches
        // on it are refused until compaction has rewritten them
        // (`kosha_core::reindex`). One that goes back to store-only stops
        // being pending (queries on it are refused as store-only instead).
        let enabled =
            kosha_core::reindex::indexing_enabled(state.manifest.schema.as_ref(), &schema);
        state.manifest.schema = Some(schema);
        state.manifest.mark_reindex_pending(&enabled);
        state.manifest.retain_listed_reindex_pending();
        state.manifest.version += 1;
        state.known = true;
        drop(state);
        *handle.vector_dims.lock().unwrap() = None;
        *handle.known_fields.lock().unwrap() = None;
        Ok(true)
    }

    /// Why setting `schema` on `namespace` would mix two embedding models in
    /// one vector field (#209), if it would: the current schema declares a
    /// model for a field, `schema` declares a different model or dimension
    /// for it, and the namespace already holds vectors for that field
    /// (a segment whose footer lists the column, or a buffered document
    /// carrying it). A segment that recorded another model than `schema`'s
    /// conflicts the same way. `None` = the change is safe. Changing to a
    /// different model requires a reindex, which is not automatic.
    pub fn embedding_conflict(
        &self,
        namespace: &NamespaceId,
        schema: &kosha_core::NamespaceSchema,
    ) -> Option<String> {
        let handle = self.ns_handle(namespace);
        self.embedding_conflict_in(namespace, &handle, schema)
    }

    /// What `namespace` holds, as the schema evolution rules (#347,
    /// [`kosha_core::schema_evolution`]) need it: whether any document is
    /// stored or buffered, and which vector fields hold vectors (with their
    /// dimension, from the segment footers).
    pub fn schema_existing_data(
        &self,
        namespace: &NamespaceId,
    ) -> kosha_core::schema_evolution::ExistingData {
        let handle = self.ns_handle(namespace);
        self.schema_existing_data_in(namespace, &handle)
    }

    fn schema_existing_data_in(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
    ) -> kosha_core::schema_evolution::ExistingData {
        let state = handle.state.lock().unwrap().clone();
        let mut data = kosha_core::schema_evolution::ExistingData::default();
        let buffered = state
            .buffer
            .iter()
            .flat_map(|buf| buf.documents.iter())
            .chain(state.flushing_docs.iter().flat_map(|docs| docs.iter()));
        // A buffered vector of a field the current schema embeds was
        // embedded with that model (it is recorded when it is flushed).
        let declared = state.manifest.schema.clone().unwrap_or_default();
        for doc in buffered {
            data.has_documents = true;
            for field in &doc.fields {
                if field.field_type == kosha_core::FieldType::Vector {
                    data.vector_fields.entry(field.name.clone()).or_insert(None);
                    if let Some(spec) = declared.embedding_for(&field.name) {
                        data.vector_models
                            .entry(field.name.clone())
                            .or_default()
                            .insert(spec.model.clone());
                    }
                }
            }
        }
        for entry in &state.manifest.segments {
            if entry.doc_count > 0 {
                data.has_documents = true;
            }
            let fields = match state.manifest.segment_footer(&entry.segment_id) {
                Some(footer) => footer.vector_fields.clone(),
                None => {
                    let seg_dir =
                        state
                            .manifest
                            .segment_dir(&self.data_dir, namespace, &entry.segment_id);
                    match kosha_segment::SegmentReader::read_footer(&seg_dir) {
                        Ok(footer) => footer.vector_fields,
                        // Unreadable here: assume it holds documents and
                        // say nothing about its vectors.
                        Err(_) => continue,
                    }
                }
            };
            for meta in fields.into_iter().flatten() {
                if let Some(model) = meta.embedding_model {
                    data.vector_models
                        .entry(meta.name.clone())
                        .or_default()
                        .insert(model);
                }
                data.vector_fields.insert(meta.name, Some(meta.dim));
            }
        }
        data
    }

    fn embedding_conflict_in(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
        schema: &kosha_core::NamespaceSchema,
    ) -> Option<String> {
        let state = {
            let state = handle.state.lock().unwrap();
            let old_declares = state
                .manifest
                .schema
                .as_ref()
                .is_some_and(|old| old.embedded_fields().next().is_some());
            if !old_declares && schema.embedded_fields().next().is_none() {
                // Neither schema embeds anything: nothing to pin.
                return None;
            }
            state.clone()
        };
        // Per vector field: the models its segments recorded, and whether
        // any segment indexes it at all.
        let mut indexed: HashMap<String, Vec<Option<String>>> = HashMap::new();
        for entry in &state.manifest.segments {
            let fields = match state.manifest.segment_footer(&entry.segment_id) {
                Some(footer) => footer.vector_fields.clone(),
                None => {
                    let seg_dir =
                        state
                            .manifest
                            .segment_dir(&self.data_dir, namespace, &entry.segment_id);
                    match kosha_segment::SegmentReader::read_footer(&seg_dir) {
                        Ok(footer) => footer.vector_fields,
                        Err(_) => continue,
                    }
                }
            };
            for meta in fields.into_iter().flatten() {
                indexed
                    .entry(meta.name)
                    .or_default()
                    .push(meta.embedding_model);
            }
        }
        let buffered = |field: &str| {
            state
                .buffer
                .iter()
                .flat_map(|buf| buf.documents.iter())
                .chain(state.flushing_docs.iter().flat_map(|docs| docs.iter()))
                .any(|doc| doc.fields.iter().any(|f| f.name == field))
        };
        let conflict = |field: &str, from: &str, to: &kosha_core::EmbeddingSpec| {
            format!(
                "field {field:?} is indexed with model {from}; changing to {} ({} dims) \
                 requires a reindex (delete and re-ingest the namespace's documents, or use a \
                 new field)",
                to.model, to.dims
            )
        };
        if let Some(old) = state.manifest.schema.as_ref() {
            for (field, old_spec) in old.embedded_fields() {
                let new_spec = schema.embedding_for(field);
                if new_spec.is_some_and(|new| new.same_space(old_spec)) {
                    continue;
                }
                // Dropping the declaration leaves the stored vectors as
                // they are; clients then send their own vectors.
                let Some(new_spec) = new_spec else {
                    continue;
                };
                if indexed.contains_key(field.as_str()) || buffered(field) {
                    let from = format!("{} ({} dims)", old_spec.model, old_spec.dims);
                    return Some(conflict(field, &from, new_spec));
                }
            }
        }
        for (field, new_spec) in schema.embedded_fields() {
            let recorded = indexed.get(field.as_str()).into_iter().flatten().flatten();
            if let Some(model) = recorded.into_iter().find(|m| **m != new_spec.model) {
                return Some(conflict(field, model, new_spec));
            }
        }
        None
    }

    /// Forget everything this writer holds for a deleted namespace: its
    /// manifest, write buffer, deletes, WAL-recovered records and every WAL
    /// record of it on disk, so neither a later flush nor a restart can
    /// bring the deleted documents back.
    ///
    /// Waits for in-flight writes, flushes, upserts and compactions on the
    /// namespace to finish. A write that arrives afterwards starts a new,
    /// empty incarnation (namespaces auto-create on first write) whose
    /// first manifest version is `next_version`, the version the control
    /// store will accept for a re-created namespace (see
    /// `ControlStore::delete_namespace`). The namespace reads as unknown
    /// (`manifest` is `None`) until something is written to it again.
    ///
    /// `while_locked` runs after the state is reset, before the
    /// namespace's locks are released: the place to remove its local
    /// segment files without racing a write to the new incarnation.
    ///
    /// Returns how many WAL files were kept because they also hold another
    /// namespace's records (group-commit files). Recovery skips this
    /// namespace's records in them (see `WalWriter::discard_namespace`).
    pub fn drop_namespace(
        &self,
        namespace: &NamespaceId,
        next_version: u64,
        while_locked: impl FnOnce(),
    ) -> Result<usize, KoshaError> {
        let handle = self.ns_handle(namespace);
        // Same order every writer takes them: writes -> compact -> mutation
        // -> state.
        let _writes = Self::lock_writes(&handle);
        let _compact = handle.compact.lock().unwrap();
        let _mutation = handle.mutation.lock().unwrap();
        let mut state = handle.state.lock().unwrap();
        let mut fresh = NamespaceState::new();
        fresh.manifest.version = next_version;
        fresh.published_version = next_version;
        // WAL sequences are process-wide; never hand one out twice.
        fresh.wal_sequence = state.wal_sequence;
        *state = fresh;
        drop(state);
        // Still under the namespace's locks: no new record can be appended
        // for it until the old ones are gone.
        let shared = self.wal.discard_namespace(namespace);
        while_locked();
        shared
    }

    /// Finish discarding a deleted namespace whose storage reclaim is being
    /// retried (#347), provided nothing was written to it since
    /// [`Self::drop_namespace`]: it is still unknown, with an empty buffer,
    /// no pending deletes and no WAL records awaiting replay.
    ///
    /// Then its WAL records are discarded again (a no-op when the first
    /// discard succeeded) and `while_locked` runs under the namespace's
    /// locks, as in `drop_namespace`: the place to remove its local segment
    /// files. Returns the WAL files kept because other namespaces share
    /// them.
    ///
    /// `Ok(None)` when the namespace holds anything: a new incarnation was
    /// written (or recovered from the WAL) and its files now share the
    /// namespace's directory. Nothing is touched and `while_locked` does
    /// not run.
    pub fn discard_if_untouched(
        &self,
        namespace: &NamespaceId,
        while_locked: impl FnOnce(),
    ) -> Result<Option<usize>, KoshaError> {
        let handle = self.ns_handle(namespace);
        let _writes = Self::lock_writes(&handle);
        let _compact = handle.compact.lock().unwrap();
        let _mutation = handle.mutation.lock().unwrap();
        {
            let state = handle.state.lock().unwrap();
            let buffered = state.buffer.as_ref().map_or(0, |b| b.documents.len());
            if state.known
                || buffered > 0
                || !state.tombstones.is_empty()
                || !state.recovered.is_empty()
                || !state.recovered_deletes.is_empty()
                || !state.recovered_versioned_tombstones.is_empty()
            {
                return Ok(None);
            }
        }
        // Still under the write locks: no record can be appended for the
        // namespace between the check and the discard.
        let shared = self.wal.discard_namespace(namespace)?;
        while_locked();
        Ok(Some(shared))
    }

    /// Run `sweep` while no write, flush, upsert, compaction or drop of
    /// `namespace` is in flight on this node (the locks
    /// [`Self::drop_namespace`] takes), handing it what this node holds for
    /// the namespace at that moment; `None` when it is unknown here.
    ///
    /// For removing local files of a deleted incarnation (#347) without
    /// touching the current one: under these locks every segment directory
    /// this writer has produced for the namespace is listed by the manifest
    /// in [`LocalNamespace`], published or not. A manifest a follower
    /// installs ([`Self::restore_manifest`]) is not held back by them.
    pub fn while_quiesced<R>(
        &self,
        namespace: &NamespaceId,
        sweep: impl FnOnce(Option<LocalNamespace>) -> R,
    ) -> R {
        let handle = self.ns_handle(namespace);
        let _writes = Self::lock_writes(&handle);
        let _compact = handle.compact.lock().unwrap();
        let _mutation = handle.mutation.lock().unwrap();
        let local = {
            let state = handle.state.lock().unwrap();
            state.known.then(|| LocalNamespace {
                unpublished: state.published_version != state.manifest.version
                    || state
                        .buffer
                        .as_ref()
                        .is_some_and(|b| !b.documents.is_empty())
                    || !state.tombstones.is_empty()
                    || !state.recovered.is_empty()
                    || !state.recovered_deletes.is_empty()
                    || !state.recovered_versioned_tombstones.is_empty(),
                manifest: state.manifest.clone(),
            })
        };
        sweep(local)
    }

    /// Flush and quiesce a set of namespaces in deterministic sorted order
    /// (preventing deadlocks), invoke `f` with each namespace's post-flush
    /// manifest while no write, upsert, delete, or compaction can touch any of
    /// them, and atomically install any replacement manifests returned by `f`
    /// before releasing the locks (sharding v2 P3-4 / P4-1).
    pub fn flush_and_quiesce_many<R>(
        &self,
        namespaces: &[NamespaceId],
        f: impl FnOnce(
            &HashMap<NamespaceId, Manifest>,
        ) -> Result<(Vec<(NamespaceId, Manifest)>, R), KoshaError>,
    ) -> Result<R, KoshaError> {
        let mut ordered: Vec<NamespaceId> = namespaces.to_vec();
        ordered.sort_by(|a, b| a.0.cmp(&b.0));
        ordered.dedup();

        // Flush bulk pending buffers before pausing writes so the pause window
        // only flushes stragglers that arrived during precomputation.
        let _instr = instr::flush_trigger_if_unset(instr::FlushTrigger::Quiesce);
        for ns in &ordered {
            self.ensure_deletes(ns);
            self.flush_namespace(ns)?;
        }

        // Acquire per-namespace handles and locks in strict sorted order.
        let handles: Vec<Arc<NamespaceHandle>> =
            ordered.iter().map(|ns| self.ns_handle(ns)).collect();
        let mut write_guards = Vec::with_capacity(handles.len());
        let mut compact_guards = Vec::with_capacity(handles.len());
        let mut mutation_guards = Vec::with_capacity(handles.len());
        for handle in &handles {
            write_guards.push(Self::lock_writes(handle));
            compact_guards.push(handle.compact.lock().unwrap());
            mutation_guards.push(handle.mutation.lock().unwrap());
        }

        let mut snapshots = HashMap::with_capacity(ordered.len());
        for (ns, handle) in ordered.iter().zip(&handles) {
            let mut state = handle.state.lock().unwrap();
            Self::flush_namespace_in(
                &mut state,
                ns,
                &self.data_dir,
                self.wal_enabled,
                self.wal.stripe_for(ns),
                self.segment_format_defaults.as_ref(),
                &self.compaction_policy.layout,
            )?;
            if state.known {
                let mut m = state.manifest.clone();
                m.tombstones = state.tombstones.clone();
                m.rebuild_tombstone_bitmaps();
                snapshots.insert(ns.clone(), m);
            }
        }

        let (replacements, outcome) = f(&snapshots)?;

        let held_positions: HashMap<&NamespaceId, usize> =
            ordered.iter().enumerate().map(|(i, ns)| (ns, i)).collect();
        for (target_ns, mut new_manifest) in replacements {
            new_manifest.rebuild_tombstone_bitmaps();
            if let Some(&idx) = held_positions.get(&target_ns) {
                let handle = &handles[idx];
                handle.vector_dims.lock().unwrap().take();
                handle.known_fields.lock().unwrap().take();
                let mut state = handle.state.lock().unwrap();
                new_manifest.carry_segment_footers_from(&state.manifest);
                Self::set_id_index_aside(&mut state);
                state.tombstones = new_manifest.tombstones.clone();
                state.published_version = new_manifest.version;
                state.published_base = PublishedBase::of(&new_manifest, &state.tombstones);
                state.compaction_remaps.clear();
                state.committed = CommittedRefs::of(&new_manifest);
                state.manifest = new_manifest;
                state.shared_manifest = None;
                state.known = true;
                state.tail_epoch += 1;
                handle
                    .deletes_pending
                    .store(false, std::sync::atomic::Ordering::Release);
            } else {
                self.restore_manifest(target_ns, new_manifest);
            }
        }

        drop(mutation_guards);
        drop(compact_guards);
        drop(write_guards);
        Ok(outcome)
    }

    /// Forget a namespace this node only follows (a query replica's copy
    /// of a namespace deleted elsewhere): it reads as unknown until a
    /// manifest is restored for it again. Leaves the WAL alone, unlike
    /// [`Self::drop_namespace`]. Returns whether it was known.
    pub fn forget_namespace(&self, namespace: &NamespaceId) -> bool {
        self.forget_namespace_keeping(namespace, true)
    }

    /// [`Self::forget_namespace`] on a pod that indexes another pod's WAL
    /// and appends none of its own (an indexer): its `wal_sequence` is the
    /// highest LSN it applied, uncommitted work included, not a sequence it
    /// hands out, so it goes too; the manifest restored next sets it to
    /// the committed checkpoint.
    pub fn forget_indexed_namespace(&self, namespace: &NamespaceId) -> bool {
        self.forget_namespace_keeping(namespace, false)
    }

    fn forget_namespace_keeping(&self, namespace: &NamespaceId, keep_wal_sequence: bool) -> bool {
        let handle = {
            let map = self.namespaces.read().unwrap();
            match map.get(namespace) {
                Some(handle) => handle.clone(),
                None => return false,
            }
        };
        let _writes = Self::lock_writes(&handle);
        let _compact = handle.compact.lock().unwrap();
        let _mutation = handle.mutation.lock().unwrap();
        let mut state = handle.state.lock().unwrap();
        if !state.known {
            return false;
        }
        let mut fresh = NamespaceState::new();
        // Versions never go backwards on this node.
        fresh.manifest.version = state.manifest.version;
        fresh.published_version = state.published_version;
        if keep_wal_sequence {
            fresh.wal_sequence = state.wal_sequence;
        }
        *state = fresh;
        true
    }

    /// Make `namespace` a sharded root with a fixed `shards` count (#207),
    /// creating it if needed. Only a namespace that holds nothing yet — no
    /// segments, no buffered or recovered writes — can be sharded:
    /// documents already written live where unsharded routing put them,
    /// and moving them is resharding, which this does not do. Asking again
    /// for the count it already has is a no-op (`Ok(false)`); asking for a
    /// different one is refused. The caller publishes the manifest.
    pub fn set_shard_count(
        &self,
        namespace: &NamespaceId,
        shards: u32,
    ) -> Result<bool, KoshaError> {
        if !(2..=kosha_core::sharding::MAX_SHARDS).contains(&shards) {
            return Err(KoshaError::InvalidQuery(format!(
                "shards must be between 2 and {}",
                kosha_core::sharding::MAX_SHARDS
            )));
        }
        let handle = self.ns_handle(namespace);
        let _writes = Self::lock_writes(&handle);
        let _mutation = handle.mutation.lock().unwrap();
        let mut state = handle.state.lock().unwrap();
        match state.manifest.shards {
            Some(existing) if existing == shards => return Ok(false),
            Some(existing) => {
                return Err(KoshaError::InvalidQuery(format!(
                    "namespace already has {existing} shards; resharding is not supported"
                )))
            }
            None => {}
        }
        let pending = state.buffer.as_ref().map_or(0, |b| b.documents.len())
            + state.recovered.len()
            + state.recovered_deletes.len()
            + state.recovered_versioned_tombstones.len();
        if !state.manifest.segments.is_empty() || pending > 0 {
            return Err(KoshaError::InvalidQuery(
                "namespace already holds documents; a shard count can only be set \
                 on a new, empty namespace"
                    .into(),
            ));
        }
        state.manifest.shards = Some(shards);
        state.manifest.version += 1;
        state.shared_manifest = None;
        state.known = true;
        Ok(true)
    }

    /// The fixed shard count of a sharded root namespace (#207); `None` for
    /// an ordinary namespace, a shard, or one this indexer does not know.
    pub fn shard_count(&self, namespace: &NamespaceId) -> Option<u32> {
        let handle = self.namespaces.read().unwrap().get(namespace)?.clone();
        let state = handle.state.lock().unwrap();
        if !state.known {
            return None;
        }
        state.manifest.shards.filter(|&n| n > 1)
    }

    /// The fields `namespace`'s schema embeds server-side (#209), with
    /// their models. `None` — no schema, or one declaring no model — costs
    /// one map lookup and no allocation, like [`Self::shard_count`], so the
    /// write path of a namespace that never opted in is unchanged.
    pub fn embedded_fields(
        &self,
        namespace: &NamespaceId,
    ) -> Option<Vec<(String, kosha_core::EmbeddingSpec)>> {
        let handle = self.namespaces.read().unwrap().get(namespace)?.clone();
        let state = handle.state.lock().unwrap();
        let schema = state.manifest.schema.as_ref()?;
        let mut fields = schema.embedded_fields().peekable();
        fields.peek()?;
        Some(
            fields
                .map(|(name, spec)| (name.clone(), spec.clone()))
                .collect(),
        )
    }

    pub fn manifest(&self, namespace: &NamespaceId) -> Option<Manifest> {
        self.manifest_cloned(namespace)
    }

    /// Cache parsed footers on the in-memory manifest for segments it lists
    /// and has no footer for yet (e.g. a query pod that just hydrated
    /// `footer.json` for segments published by another node). Later
    /// snapshots then skip the footer phase for those segments. Returns how
    /// many were cached. Never changes the manifest version or what gets
    /// published: footers are not persisted (#241).
    pub fn remember_segment_footers(
        &self,
        namespace: &NamespaceId,
        footers: impl IntoIterator<Item = std::sync::Arc<kosha_core::Footer>>,
    ) -> usize {
        let Some(handle) = self.namespaces.read().unwrap().get(namespace).cloned() else {
            return 0;
        };
        let mut state = handle.state.lock().unwrap();
        if !state.known {
            return 0;
        }
        footers
            .into_iter()
            .filter(|footer| {
                state
                    .manifest
                    .remember_listed_segment_footer(footer.clone())
            })
            .count()
    }

    pub fn manifest_cloned(&self, namespace: &NamespaceId) -> Option<Manifest> {
        self.publication_snapshot(namespace)
            .map(|(_, manifest)| manifest)
    }

    /// Segments in the namespace's local manifest, without cloning it.
    pub fn segment_count(&self, namespace: &NamespaceId) -> Option<usize> {
        let handle = self.namespaces.read().unwrap().get(namespace)?.clone();
        let state = handle.state.lock().unwrap();
        state.known.then_some(state.manifest.segments.len())
    }

    /// The namespace's manifest version, without cloning the manifest.
    pub fn manifest_version(&self, namespace: &NamespaceId) -> Option<u64> {
        let handle = self.namespaces.read().unwrap().get(namespace)?.clone();
        let state = handle.state.lock().unwrap();
        state.known.then_some(state.manifest.version)
    }

    /// Replace the footers the manifest carries for segments it still
    /// references, and bump the version if any were replaced.
    ///
    /// The manifest's copy of a footer is the one searches prune with, so a
    /// footer rewritten on disk (new blooms) changes nothing until it is
    /// installed here. Each footer comes with the CRC32 of the rewritten
    /// `footer.json`; it is recorded in [`Manifest::footer_crc32`], which is
    /// persisted (footers are not, #241) and tells query replicas to drop
    /// their cached copy and local file. Returns how many were installed.
    pub fn replace_segment_footers(
        &self,
        namespace: &NamespaceId,
        footers: Vec<(kosha_core::Footer, u32)>,
    ) -> usize {
        let handle = self.ns_handle(namespace);
        let mut state = handle.state.lock().unwrap();
        let mut replaced = 0;
        for (footer, crc32) in footers {
            if let Some(entry) = state
                .manifest
                .segments
                .iter_mut()
                .find(|entry| entry.segment_id == footer.segment_id)
            {
                entry.inverted_prefix_index = footer.inverted_prefix_index;
                state
                    .manifest
                    .footer_crc32
                    .insert(footer.segment_id.clone(), crc32);
                state.manifest.remember_segment_footer(footer);
                replaced += 1;
            }
        }
        if replaced > 0 {
            state.manifest.version += 1;
        }
        replaced
    }

    /// The manifest for a search (tombstones included), shared rather than
    /// copied: the same value [`Indexer::manifest_cloned`] returns.
    ///
    /// A manifest carries a footer for every segment, each with its term
    /// and filter blooms, so copying it is megabytes of allocation for a
    /// namespace of a few hundred segments, and every search made that copy
    /// before doing any work. This hands out one shared copy and rebuilds
    /// it only when the namespace changes (see [`ManifestStamp`]).
    pub fn manifest_shared(&self, namespace: &NamespaceId) -> Option<Arc<Manifest>> {
        self.ensure_deletes(namespace);
        let handle = self.namespaces.read().unwrap().get(namespace)?.clone();
        let mut state = handle.state.lock().unwrap();
        if !state.known {
            return None;
        }
        let stamp = ManifestStamp::of(&state);
        if let Some((cached, manifest)) = state.shared_manifest.as_ref() {
            if *cached == stamp {
                return Some(Arc::clone(manifest));
            }
        }
        let mut manifest = state.manifest.clone();
        manifest.tombstones = state.tombstones.clone();
        manifest.rebuild_tombstone_bitmaps();
        manifest.deletion_vectors.retain(|segment, _| {
            manifest
                .segments
                .iter()
                .any(|entry| &entry.segment_id == segment)
        });
        let manifest = Arc::new(manifest);
        state.shared_manifest = Some((stamp, Arc::clone(&manifest)));
        state.snapshots.retain(|s| s.strong_count() > 0);
        state.snapshots.push(Arc::downgrade(&manifest));
        Some(manifest)
    }

    /// The committed version the writer's local manifest is based on.
    pub fn published_version(&self, namespace: &NamespaceId) -> Option<u64> {
        let handle = self.namespaces.read().unwrap().get(namespace).cloned()?;
        let state = handle.state.lock().unwrap();
        state.known.then_some(state.published_version)
    }

    /// A WAL origin whose records `namespace`'s local manifest applied past
    /// its published checkpoint while `remote` also covers records of it
    /// past that checkpoint: both indexed some of the same records, so a
    /// rebase of the local state onto `remote` would hold them twice. `None`
    /// when there is no such origin or the namespace is unknown here.
    pub fn unpublished_wal_overlap(
        &self,
        namespace: &NamespaceId,
        remote: &Manifest,
    ) -> Option<String> {
        let handle = self.namespaces.read().unwrap().get(namespace).cloned()?;
        let state = handle.state.lock().unwrap();
        if !state.known {
            return None;
        }
        let local = &state.manifest;
        let base = &state.published_base.wal_checkpoints;
        let origins: BTreeSet<&String> = local
            .wal_checkpoints
            .keys()
            .chain(&local.wal_origin)
            .collect();
        let overlap = origins.into_iter().find(|origin| {
            let published = base.get(*origin).copied().unwrap_or(0);
            local.wal_checkpoint_for(origin) > published
                && remote.wal_checkpoint_for(origin) > published
        });
        overlap.cloned()
    }

    /// Capture the CAS anchor and candidate under one namespace lock. The
    /// anchor advances only after a successful control-store commit.
    pub fn publication_snapshot(&self, namespace: &NamespaceId) -> Option<(u64, Manifest)> {
        self.ensure_deletes(namespace);
        let handle = self.namespaces.read().unwrap().get(namespace)?.clone();
        let state = handle.state.lock().unwrap();
        if !state.known {
            return None;
        }
        let mut manifest = state.manifest.clone();
        manifest.tombstones = state.tombstones.clone();
        manifest.rebuild_tombstone_bitmaps();
        let listed: std::collections::HashSet<SegmentId> = manifest
            .segments
            .iter()
            .map(|entry| entry.segment_id.clone())
            .collect();
        manifest
            .deletion_vectors
            .retain(|segment, _| listed.contains(segment));
        manifest
            .footer_crc32
            .retain(|segment, _| listed.contains(segment));
        manifest.retain_listed_segment_homes();
        manifest.retain_listed_reindex_pending();
        Some((state.published_version, manifest))
    }

    /// Writes accepted for `namespace` but not yet visible to readers: the
    /// write buffer's documents plus every WAL-recovered record awaiting
    /// replay — its documents *and* its deletes, since a delete-only record
    /// also needs a flush + publish to take effect. `0` for an unknown
    /// namespace (never creates a handle). Used by the server's idle-buffer
    /// flush timer (`KOSHA_FLUSH_MAX_AGE_MS`) to tell which namespaces still
    /// have invisible writes.
    pub fn pending_doc_count(&self, namespace: &NamespaceId) -> usize {
        let Some(handle) = self.namespaces.read().unwrap().get(namespace).cloned() else {
            return 0;
        };
        let state = handle.state.lock().unwrap();
        let buffered = state.buffer.as_ref().map_or(0, |b| b.documents.len());
        let recovered: usize = state
            .recovered
            .iter()
            .map(|(_, record)| record.documents.len() + record.deleted_ids.len())
            .sum();
        buffered + recovered
    }

    /// Documents and approximate bytes ([`approx_document_bytes`]) written
    /// to `namespace` but not yet in a committed segment: the write buffer
    /// plus a flush round in progress. The backlog `KOSHA_MAX_UNINDEXED_*`
    /// caps (#255). `(0, 0)` for an unknown namespace.
    pub fn unindexed_usage(&self, namespace: &NamespaceId) -> (usize, u64) {
        let Some(handle) = self.namespaces.read().unwrap().get(namespace).cloned() else {
            return (0, 0);
        };
        let state = handle.state.lock().unwrap();
        let (buf_docs, buf_bytes) = state
            .buffer
            .as_ref()
            .map_or((0, 0), |b| (b.documents.len(), b.approx_bytes));
        (
            state.flushing_doc_count + buf_docs,
            state.flushing_approx_bytes.saturating_add(buf_bytes),
        )
    }

    /// Approximate bytes not yet represented by a segment, including WAL
    /// records awaiting replay after recovery.
    pub fn pending_storage_bytes(&self, namespace: &NamespaceId) -> u64 {
        let Some(handle) = self.namespaces.read().unwrap().get(namespace).cloned() else {
            return 0;
        };
        let state = handle.state.lock().unwrap();
        let buf_bytes = state.buffer.as_ref().map_or(0, |b| b.approx_bytes);
        let recovered_bytes = state
            .recovered
            .iter()
            .flat_map(|(_, record)| record.documents.iter())
            .map(approx_document_bytes)
            .fold(0u64, u64::saturating_add);
        state
            .flushing_approx_bytes
            .saturating_add(buf_bytes)
            .saturating_add(recovered_bytes)
    }

    /// Whether native writes can return WAL-backed read tokens.
    pub fn supports_read_tokens(&self) -> bool {
        self.wal_enabled
    }

    /// Capture a lower bound after a successful native write. Callers retain
    /// their namespace delete gate until the token has been captured.
    pub fn read_token(&self, namespace: &NamespaceId) -> Option<kosha_core::snapshot::ReadToken> {
        if !self.wal_enabled {
            return None;
        }
        let handle = self.namespaces.read().unwrap().get(namespace).cloned()?;
        let state = handle.state.lock().unwrap();
        if !state.known {
            return None;
        }
        let origin = self.wal.origin_for(namespace).to_owned();
        let sequence = state
            .native_applied_sequence
            .max(state.manifest.wal_checkpoint_for(&origin));
        Some(kosha_core::snapshot::ReadToken {
            version: 1,
            namespace: namespace.clone(),
            manifest_version: state.manifest.version,
            wal_origin: origin,
            wal_sequence: sequence,
        })
    }

    /// The namespace's unindexed tail (#255): every acknowledged write that
    /// is not in a segment of the current local manifest, with the indexed
    /// copies it supersedes. See [`UnindexedTail`].
    ///
    /// `expected_version`: the manifest version the caller searches. When
    /// the local version differs, the result is only a `stale` marker
    /// carrying the local version. `known_fingerprint`: the fingerprint of
    /// a tail the caller already holds; when it is still current the result
    /// is only a `not_modified` marker. Both skip copying the documents.
    ///
    /// `None` for a namespace this writer does not know. Computing the
    /// masks needs the id index (built on the first write anyway); building
    /// it reads every segment's doc metadata and fails if one is not local.
    pub fn unindexed_tail(
        &self,
        namespace: &NamespaceId,
        expected_version: Option<u64>,
        known_fingerprint: Option<&str>,
    ) -> Result<Option<UnindexedTail>, KoshaError> {
        self.unindexed_tail_with(namespace, expected_version, known_fingerprint, false)
    }

    /// [`Self::unindexed_tail`] for a reader on another process, which only
    /// ever holds manifests read from the control store (a query pod, or an
    /// ingest pod that does not own the namespace).
    ///
    /// A local version this writer has not published yet is not the stored
    /// manifest with the same number: an indexer may have published its own
    /// (a compaction, a tombstone prune) under it meanwhile. So when the
    /// expected version equals the local one but the local one is
    /// unpublished, the answer is `stale` with `base_published: false`, and
    /// the reader keeps waiting for the publication as it does for any other
    /// version mismatch.
    ///
    /// Only a request that names a version (`expected_version: Some`) is
    /// refused: without one there is nothing the tail is compared against,
    /// and the answer is the same as [`Self::unindexed_tail`]'s.
    pub fn published_unindexed_tail(
        &self,
        namespace: &NamespaceId,
        expected_version: Option<u64>,
        known_fingerprint: Option<&str>,
    ) -> Result<Option<UnindexedTail>, KoshaError> {
        self.unindexed_tail_with(namespace, expected_version, known_fingerprint, true)
    }

    fn unindexed_tail_with(
        &self,
        namespace: &NamespaceId,
        expected_version: Option<u64>,
        known_fingerprint: Option<&str>,
        require_published: bool,
    ) -> Result<Option<UnindexedTail>, KoshaError> {
        self.ensure_deletes(namespace);
        let Some(handle) = self.namespaces.read().unwrap().get(namespace).cloned() else {
            return Ok(None);
        };
        loop {
            {
                let state = handle.state.lock().unwrap();
                if !state.known {
                    return Ok(None);
                }
                let mut frontier = kosha_core::snapshot::ReadSnapshot::from_manifest(
                    namespace.clone(),
                    &state.manifest,
                )
                .wal_checkpoints;
                if self.wal_enabled {
                    let origin = self.wal.origin_for(namespace).to_owned();
                    let applied = state.native_applied_sequence;
                    let covered = frontier.entry(origin).or_default();
                    *covered = (*covered).max(applied);
                }
                let mut tail = UnindexedTail {
                    wal_frontier: Some(frontier),
                    manifest_version: state.manifest.version,
                    wal_checkpoint: state.manifest.wal_checkpoint,
                    fingerprint: format!(
                        "{}-{}-{}",
                        self.instance, state.manifest.version, state.tail_epoch
                    ),
                    base_published: Some(state.manifest.version == state.published_version),
                    ..UnindexedTail::default()
                };
                if expected_version.is_some_and(|v| v != tail.manifest_version) {
                    tail.stale = true;
                    return Ok(Some(tail));
                }
                if require_published
                    && expected_version.is_some()
                    && tail.base_published == Some(false)
                {
                    tail.stale = true;
                    return Ok(Some(tail));
                }
                if known_fingerprint == Some(tail.fingerprint.as_str()) {
                    tail.not_modified = true;
                    return Ok(Some(tail));
                }
                // Oldest first: a flush round in progress holds older
                // writes than the buffer that kept filling behind it.
                let documents: Vec<Document> = state
                    .flushing_docs
                    .iter()
                    .flat_map(|chunk| chunk.iter())
                    .chain(state.buffer.iter().flat_map(|b| b.documents.iter()))
                    .cloned()
                    .collect();
                let documents = dedupe_documents_last_wins(documents);
                let upserted: HashSet<&DocumentId> = documents.iter().map(|d| &d.id).collect();
                let mut deleted_ids: Vec<DocumentId> = state
                    .recovered_deletes
                    .keys()
                    .filter(|id| !upserted.contains(id))
                    .cloned()
                    .collect();
                deleted_ids.sort_by(|a, b| a.0.cmp(&b.0));
                if documents.is_empty() && deleted_ids.is_empty() {
                    return Ok(Some(tail));
                }
                if let Some(index) = state.id_index.as_ref() {
                    let listed: HashSet<&SegmentId> = state
                        .manifest
                        .segments
                        .iter()
                        .map(|entry| &entry.segment_id)
                        .collect();
                    let mut masked: HashMap<SegmentId, Vec<u32>> = HashMap::new();
                    for id in upserted.iter().copied().chain(deleted_ids.iter()) {
                        for (segment, seq) in index.get(id) {
                            let dead = state
                                .tombstones
                                .get(segment)
                                .is_some_and(|set| set.contains(&seq));
                            if listed.contains(segment) && !dead {
                                masked.entry(segment.clone()).or_default().push(seq);
                            }
                        }
                    }
                    for seqs in masked.values_mut() {
                        seqs.sort_unstable();
                        seqs.dedup();
                    }
                    drop(upserted);
                    tail.documents = documents;
                    tail.deleted_ids = deleted_ids;
                    tail.masked = masked;
                    return Ok(Some(tail));
                }
            }
            self.ensure_id_index(namespace, &handle)?;
        }
    }

    /// Write every bitmap of the manifest being published as one object
    /// (#858) and drop this namespace's other local snapshots: only the
    /// newest is ever uploaded, and readers fall back to the per-segment
    /// bitmaps when one is missing.
    fn write_deletion_snapshot(
        &self,
        namespace: &NamespaceId,
        bitmaps: &std::collections::BTreeMap<String, Vec<u8>>,
    ) -> Result<Option<kosha_core::deletes::DeletionSnapshot>, KoshaError> {
        if bitmaps.is_empty() {
            return Ok(None);
        }
        let (snapshot, bytes) = kosha_core::deletes::DeletionSnapshot::encode(bitmaps);
        let path = self.data_dir.join(snapshot.path(namespace)?);
        let dir = path.parent().unwrap();
        if !path.is_file() {
            std::fs::create_dir_all(dir)?;
            crate::wal::durable_write(&path, &bytes)?;
        }
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                if entry.path() != path {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
        Ok(Some(snapshot))
    }

    /// Materialize immutable sidecars for precisely the snapshot being
    /// published. Sidecar I/O does not hold the namespace state lock.
    pub fn prepare_publication(
        &self,
        namespace: &NamespaceId,
    ) -> Result<Option<(u64, Manifest)>, KoshaError> {
        let Some((expected, mut manifest)) = self.publication_snapshot(namespace) else {
            return Ok(None);
        };
        if self
            .ns_handle(namespace)
            .deletes_pending
            .load(std::sync::atomic::Ordering::Acquire)
        {
            // Publishing a manifest whose deletes were never read would
            // drop them.
            return Err(KoshaError::Io(std::io::Error::other(format!(
                "the deletion data of {} is not loaded",
                namespace.0
            ))));
        }
        {
            let handle = self.ns_handle(namespace);
            let mut state = handle.state.lock().unwrap();
            let base = PublishedBase::of(&manifest, &manifest.tombstones);
            state
                .pending_bases
                .retain(|(version, _)| *version != manifest.version);
            if state.pending_bases.len() >= MAX_PENDING_BASES {
                state.pending_bases.remove(0);
            }
            state.pending_bases.push((manifest.version, base));
        }
        // A no-op retry must keep the exact published representation,
        // including legacy inline tombstones, without a same-version migration.
        if expected == manifest.version && manifest.deletion_vectors.is_empty() {
            manifest.retired = self
                .ns_handle(namespace)
                .state
                .lock()
                .unwrap()
                .committed
                .retired
                .clone();
            return Ok(Some((expected, manifest)));
        }
        // G4 step 1: segments of an opted-in namespace get their row-id
        // spans here, on the snapshot this CAS commits, never on the
        // writer's state: a lost CAS leaves the state without them and the
        // retry assigns from the winner's counter. `acknowledge_manifest`
        // copies them into the state once committed.
        // Only on a real new version: a same-version retry republishes the
        // committed representation unchanged.
        if expected != manifest.version && manifest.row_ids_wanted() {
            manifest.assign_row_ids();
        }
        let previous = std::mem::take(&mut manifest.deletion_vectors);
        let mut bitmaps = std::collections::BTreeMap::new();
        let mut own_bitmaps = false;
        for entry in &manifest.segments {
            if let Some(ids) = manifest
                .tombstones
                .get(&entry.segment_id)
                .filter(|ids| !ids.is_empty())
            {
                let (vector, bytes) = kosha_core::deletes::DeletionVector::encode(ids)?;
                bitmaps.insert(vector.generation.clone(), bytes.clone());
                // A bitmap a branch inherited unchanged stays where it is,
                // in the parent's prefix (#208): never copied, never
                // written to. Any change produces a new generation, which
                // goes to this namespace's own prefix.
                if let Some(inherited) = previous
                    .get(&entry.segment_id)
                    .filter(|old| old.is_inherited(namespace))
                    .filter(|old| old.generation == vector.generation)
                {
                    manifest
                        .deletion_vectors
                        .insert(entry.segment_id.clone(), inherited.clone());
                    continue;
                }
                own_bitmaps = true;
                let path = self
                    .data_dir
                    .join(vector.path(namespace, &entry.segment_id)?);
                std::fs::create_dir_all(path.parent().unwrap())?;
                crate::wal::durable_write(&path, &bytes)?;
                manifest
                    .deletion_vectors
                    .insert(entry.segment_id.clone(), vector);
            }
        }
        // A branch that only inherits bitmaps writes nothing of its own
        // (#208) and reads them one by one.
        manifest.deletion_snapshot = if own_bitmaps {
            self.write_deletion_snapshot(namespace, &bitmaps)?
        } else {
            None
        };
        // Published manifests carry compact references; readers hydrate before
        // installing a snapshot. Legacy inline tombstones remain readable.
        manifest.tombstones.clear();
        {
            // Record what this publish stops referencing (#239), in the same
            // manifest — and so the same compare-and-swap — as the change.
            let handle = self.ns_handle(namespace);
            let mut state = handle.state.lock().unwrap();
            if expected == manifest.version {
                manifest.retired = state.committed.retired.clone();
            } else {
                let now = unix_now_ms();
                let state = &mut *state;
                let stamps = &mut state.retire_stamps;
                kosha_core::gc::record_retirements(&state.committed, &mut manifest, |seg, g| {
                    *stamps
                        .entry((seg.clone(), g.map(str::to_owned)))
                        .or_insert(now)
                });
                let keep: HashSet<(SegmentId, Option<String>)> = manifest
                    .retired
                    .iter()
                    .map(|o| (o.segment_id.clone(), o.deletion_generation.clone()))
                    .collect();
                stamps.retain(|key, _| keep.contains(key));
            }
        }
        Ok(Some((expected, manifest)))
    }

    pub fn needs_recovery_hydration(&self, namespace: &NamespaceId) -> bool {
        let handle = self.ns_handle(namespace);
        let state = handle.state.lock().unwrap();
        state.replay_required
            || !state.recovered_deletes.is_empty()
            || !state.recovered_versioned_tombstones.is_empty()
    }

    /// Checkpoint in `manifest` that applies to this writer's own WAL stream
    /// for `namespace`, consulting `wal_checkpoints` as well as legacy
    /// `(wal_origin, wal_checkpoint)` (sharding v2 P2-4).
    fn own_wal_checkpoint(&self, namespace: &NamespaceId, manifest: &Manifest) -> Option<u64> {
        if manifest.wal_origin.is_none() && manifest.wal_checkpoints.is_empty() {
            return Some(manifest.wal_checkpoint);
        }
        let own = self.wal.origin_for(namespace);
        if manifest.wal_origin.as_deref() == Some(own) || manifest.wal_checkpoints.contains_key(own)
        {
            Some(manifest.wal_checkpoint_for(own))
        } else {
            None
        }
    }

    /// Forget every write a committed manifest covers through `checkpoint`
    /// of this writer's own WAL stream: the buffered documents and the
    /// WAL-recovered records (with their deletes) at or below it are in
    /// its segments and tombstones now. In split mode (#254) an indexer
    /// commits them, not a flush of this writer's: kept, they were counted
    /// as unindexed (the #255 backpressure, the `/unindexed` tail) and the
    /// next flush here wrote them into a second live copy. Where this
    /// writer flushed them itself they are already out of the buffer, so
    /// this drops nothing.
    fn forget_committed_in(state: &mut NamespaceState, checkpoint: u64) {
        let mut changed = false;
        if let Some(buf) = state.buffer.as_mut() {
            buf.retain(|_, seq| {
                let keep = seq > checkpoint;
                if !keep {
                    changed = true;
                }
                keep
            });
            if buf.documents.is_empty() {
                state.replay_required = false;
            } else if buf.oldest_replaced <= checkpoint {
                // An older copy of a buffered id may be in the committed
                // segments now: the next flush tombstones it.
                state.buffered_upserts_pending = true;
            }
        }
        state.recovered.retain(|(seq, _)| *seq > checkpoint);
        let deletes = state.recovered_deletes.len();
        state.recovered_deletes.retain(|_, seq| *seq > checkpoint);
        changed |= state.recovered_deletes.len() != deletes;
        let vt = state.recovered_versioned_tombstones.len();
        state
            .recovered_versioned_tombstones
            .retain(|_, (seq, _)| *seq > checkpoint);
        changed |= state.recovered_versioned_tombstones.len() != vt;
        if changed {
            state.tail_epoch += 1;
        }
    }

    pub fn acknowledge_manifest(
        &self,
        namespace: &NamespaceId,
        manifest: &Manifest,
    ) -> Result<(), KoshaError> {
        self.ensure_deletes(namespace);
        // Advance even if WAL reclamation fails: the remote commit already
        // happened. A retry can then verify the same snapshot idempotently.
        let handle = self.ns_handle(namespace);
        let mut state = handle.state.lock().unwrap();
        if manifest.version >= state.published_version {
            // Without the snapshot's own deletes (the committed manifest
            // only carries sidecar references), an empty delete set is the
            // safe under-estimate: a later rebase then treats more deletes
            // as unpublished, which can only make it abort, never drop one.
            let pending = state
                .pending_bases
                .iter()
                .position(|(version, _)| *version == manifest.version);
            state.published_base = match pending {
                Some(at) => state.pending_bases.remove(at).1,
                None => PublishedBase::of(manifest, &HashMap::new()),
            };
            Self::prune_compaction_remaps_in(&mut state);
            state
                .pending_bases
                .retain(|(version, _)| *version > manifest.version);
            let superseded = superseded_generations(&state.committed, manifest);
            self.retire_locally(&mut state, namespace, manifest.version, superseded);
            state.committed = CommittedRefs::of(manifest);
        }
        state.published_version = state.published_version.max(manifest.version);
        if state.manifest.version == manifest.version {
            state.manifest.deletion_vectors = manifest.deletion_vectors.clone();
            state.manifest.retired = manifest.retired.clone();
        }
        adopt_committed_row_ids(&mut state.manifest, manifest);
        // This writer's flushed segments the commit lists are published; the
        // ones the manifest no longer lists (compacted) are gone.
        let st = &mut *state;
        if !st.unpublished_flushes.is_empty() {
            let published: HashSet<&SegmentId> =
                manifest.segments.iter().map(|e| &e.segment_id).collect();
            let listed: HashSet<&SegmentId> =
                st.manifest.segments.iter().map(|e| &e.segment_id).collect();
            st.unpublished_flushes
                .retain(|f| !published.contains(&f.segment) && listed.contains(&f.segment));
        }
        let own_cp = self.own_wal_checkpoint(namespace, manifest);
        if let Some(cp) = own_cp {
            // WAL records replayed at startup that this commit covers are
            // durable in segments now. Without this, a namespace that had
            // no manifest to restore kept them forever: it reported them
            // as pending (so the idle flusher re-flushed it every tick)
            // and refused to be dropped. Found by the #257 crash harness.
            Self::forget_committed_in(&mut state, cp);
        }
        drop(state);
        if let Some(cp) = own_cp.filter(|_| self.wal_enabled) {
            // The manifest is committed: a reclamation failure (an S3
            // delete timing out) only leaves files a later publish of this
            // or another namespace reclaims, and recovery filters records
            // at or below a published checkpoint. It must not turn a
            // durable write into a client error.
            // Crash-point seam (#257): the manifest is committed, the WAL
            // records it covers are not reclaimed yet.
            fail::fail_point!("wal.truncate.before");
            if let Err(error) = self.wal.clear_through(namespace, cp) {
                eprintln!(
                    "WARN: WAL reclamation through {} for {} failed after a committed \
                     publish (retried on the next publish): {error}",
                    cp, namespace.0
                );
            }
        }
        Ok(())
    }

    /// Advances routing metadata for a committed manifest without reading
    /// offsets from retained segments. Missing checkpoints are bootstrapped
    /// from the immutable offsets; a failed read leaves the old checkpoint
    /// intact, so queries can fall back.
    pub fn update_namespace_centroids(
        &self,
        namespace: &NamespaceId,
        manifest: &Manifest,
        previous: Option<&[u8]>,
        read_metadata: Option<&NamespaceCentroidMetadataReader<'_>>,
    ) -> Result<Option<Vec<u8>>, KoshaError> {
        use kosha_segment::namespace_centroids::{Snapshot, FILE_NAME};

        let path = self.data_dir.join(&namespace.0).join(FILE_NAME);
        let local = std::fs::read(&path).ok();
        let snapshot = [previous, local.as_deref()]
            .into_iter()
            .flatten()
            .filter_map(|bytes| Some((bytes, serde_json::from_slice::<Snapshot>(bytes).ok()?)))
            .filter(|(_, s)| s.directory.validate().is_ok())
            .max_by_key(|(_, s)| s.version);
        let ids = || {
            manifest
                .segments
                .iter()
                .map(|entry| entry.segment_id.0.as_str())
        };
        if let Some((bytes, current)) = &snapshot {
            if current.matches(manifest.version, ids()) {
                // An unchanged checkpoint needs no disk rewrite. Retry an
                // earlier failed upload if it was only saved locally.
                return Ok((previous != Some(*bytes)).then(|| bytes.to_vec()));
            }
        }
        let mut snapshot = snapshot.map(|(_, s)| s).unwrap_or_else(|| Snapshot {
            version: 0,
            directory: Default::default(),
        });
        if snapshot.version > manifest.version {
            return Ok(None);
        }
        let live: HashSet<_> = ids().collect();
        let retired: Vec<_> = snapshot
            .directory
            .segment_ids()
            .filter(|id| !live.contains(id))
            .map(str::to_owned)
            .collect();
        for id in retired {
            snapshot.directory.remove_segment(&id);
        }
        for entry in &manifest.segments {
            let id = &entry.segment_id;
            if snapshot.directory.contains_segment(&id.0) {
                continue;
            }
            let dir = manifest.segment_dir(&self.data_dir, namespace, id);
            let columns = match (
                kosha_segment::SegmentReader::namespace_centroids(&dir),
                read_metadata,
            ) {
                (Err(_), Some(read)) => {
                    let relative = manifest.segment_rel_dir(namespace, id);
                    kosha_segment::SegmentReader::namespace_centroids_from(|file| {
                        read(&format!("{relative}/{file}"))
                    })?
                }
                (local, _) => local?,
            };
            snapshot.directory.insert_segment(&id.0, columns);
        }
        snapshot.version = manifest.version;
        snapshot.directory.validate().map_err(|reason| {
            KoshaError::CorruptSegment(format!("invalid namespace centroid metadata: {reason}"))
        })?;
        let bytes = serde_json::to_vec(&snapshot)?;
        std::fs::create_dir_all(path.parent().unwrap())?;
        kosha_core::atomic_write(&path, &bytes)?;
        Ok(Some(bytes))
    }

    /// Replay this writer's unpublished delta on top of `remote`, the
    /// manifest another writer committed after this writer's
    /// `published_version` (a `ManifestConflict` on publish).
    ///
    /// `remote` must have its deletion vectors hydrated into `tombstones`.
    /// The delta is measured against the last version this writer published
    /// or restored: segments it added (flushes, compaction outputs),
    /// segments it removed (compaction inputs), and deletes. The result is
    /// the remote segment list minus what this writer compacted away, plus
    /// what it added, with deletes merged per segment (segments are
    /// immutable, so a segment's deletes only ever grow and the union is
    /// exact). The WAL checkpoint stays this writer's own when it has one,
    /// so publishing the result clears exactly the WAL records it covers.
    ///
    /// Aborts with `ManifestConflict`, leaving local state untouched, when
    /// the two histories cannot be merged without losing data:
    /// - the remote removed a segment this writer compacted away (two
    ///   compactions of one input would publish its documents twice);
    /// - the remote added deletes to a segment this writer compacted away,
    ///   and the compaction's doc_seq map is gone (the merge output would
    ///   resurrect those documents);
    /// - the remote removed a segment that carries unpublished local
    ///   deletes, and those deletes cannot be re-applied to the segments
    ///   that replaced it (one of them is not on local disk).
    ///
    /// Unpublished local deletes on a segment the remote removed (an
    /// indexer compacted it while this writer's upserts or deletes were
    /// pending) are re-applied by document id to the segments the remote
    /// added: see [`Self::retarget_orphaned_deletes`]. Those segments must
    /// be on local disk; [`Self::rebase_reads`] names them so the caller
    /// can hydrate them first.
    ///
    /// Remote deletes on a segment this writer compacted away (an ingest
    /// writer's deletes or upserts landing in a compaction input while the
    /// merge ran) are carried onto the merge output through the
    /// compaction's doc_seq map: see [`Self::carry_compacted_deletes`].
    ///
    /// The caller then retries the CAS against `remote.version`. Waits for
    /// an in-flight compaction or upsert on the namespace to finish.
    pub fn rebase_onto(
        &self,
        namespace: &NamespaceId,
        mut remote: Manifest,
    ) -> Result<RebaseOutcome, KoshaError> {
        self.ensure_deletes(namespace);
        let own_origin = self.wal.origin_for(namespace).to_owned();
        let handle = self.ns_handle(namespace);
        // Upserts and compactions hold `compact` across their I/O and
        // commit doc locations / merge inputs read before it; swapping the
        // segment list underneath them could strand their tombstones on a
        // segment the rebase just dropped.
        let _compact = handle.compact.lock().unwrap();
        let mut state = handle.state.lock().unwrap();
        let conflict = |state: &NamespaceState, code: instr::RebaseAbortReason, reason: String| {
            instr::record_rebase_abort(code);
            eprintln!(
                "WARN: manifest rebase of namespace {} onto version {} aborted: {reason} \
                 [instr: event=rebase_abort namespace={} reason={} remote_version={} \
                 published_version={}]",
                namespace.0,
                remote.version,
                namespace.0,
                code.as_str(),
                remote.version,
                state.published_version
            );
            KoshaError::ManifestConflict {
                namespace: namespace.clone(),
                expected: state.published_version,
                actual: Some(remote.version),
            }
        };
        if state.known && remote.version < state.published_version {
            let reason = format!(
                "remote version is older than this writer's published version {}",
                state.published_version
            );
            return Err(conflict(
                &state,
                instr::RebaseAbortReason::RemoteOlder,
                reason,
            ));
        }
        let remote_tombstones = std::mem::take(&mut remote.tombstones);
        let remote_ids: HashSet<SegmentId> = remote
            .segments
            .iter()
            .map(|entry| entry.segment_id.clone())
            .collect();
        let local_ids: HashSet<SegmentId> = state
            .manifest
            .segments
            .iter()
            .map(|entry| entry.segment_id.clone())
            .collect();
        // A commit of this writer's whose reply was lost (the CAS landed,
        // the caller saw an error) is this writer's own history: take it as
        // the base rather than as a competing writer's change.
        if remote.wal_origin.as_deref() == Some(own_origin.as_str()) {
            let own = state.pending_bases.iter().position(|(version, base)| {
                *version == remote.version && base.segments == remote_ids
            });
            if let Some(at) = own {
                let (version, base) = state.pending_bases.remove(at);
                state.published_version = version;
                state.published_base = base;
            }
        }
        let local_changed = state.known && state.manifest.version != state.published_version;

        let (manifest, tombstones, outcome) = if local_changed {
            let base = &state.published_base;
            let mut removed = HashSet::new();
            // Remote deletes on segments this writer compacted away, moved
            // onto the doc_seqs their documents have in the merge output.
            let mut carried: HashMap<SegmentId, HashSet<u32>> = HashMap::new();
            let mut carried_count = 0;
            for id in base.segments.difference(&local_ids) {
                if !remote_ids.contains(id) {
                    let reason = format!(
                        "segment {} was compacted away both locally and remotely",
                        id.0
                    );
                    return Err(conflict(
                        &state,
                        instr::RebaseAbortReason::CompactedBothSides,
                        reason,
                    ));
                }
                if base.new_deletes(id, &remote_tombstones) > 0 {
                    match Self::carry_compacted_deletes(
                        &state.compaction_remaps,
                        id,
                        base.tombstones.get(id),
                        &remote_tombstones[id],
                        &local_ids,
                        &mut carried,
                    ) {
                        Ok(moved) => carried_count += moved,
                        Err(reason) => {
                            return Err(conflict(
                                &state,
                                instr::RebaseAbortReason::RemoteDeleteInCompactedSegment,
                                reason,
                            ));
                        }
                    }
                }
                removed.insert(id.clone());
            }
            if carried_count > 0 {
                instr::record_rebase_carry(carried_count as u64);
                println!(
                    "manifest rebase of namespace {} onto version {}: carried {carried_count} \
                     remote delete(s) on locally compacted segment(s) onto {} merge output(s)",
                    namespace.0,
                    remote.version,
                    carried.len()
                );
            }
            // Unpublished local deletes on segments a remote compaction
            // removed are re-applied by id to what the remote added.
            let orphaned: Vec<&SegmentId> = base
                .segments
                .intersection(&local_ids)
                .filter(|id| {
                    !remote_ids.contains(*id) && base.new_deletes(id, &state.tombstones) > 0
                })
                .collect();
            let retargeted = if orphaned.is_empty() {
                HashMap::new()
            } else {
                match Self::retarget_orphaned_deletes(
                    &self.data_dir,
                    namespace,
                    &state,
                    &remote,
                    &remote_ids,
                    &remote_tombstones,
                ) {
                    Ok(retargeted) => {
                        let moved: usize = retargeted.values().map(HashSet::len).sum();
                        println!(
                            "manifest rebase of namespace {} onto version {}: re-applied {moved} \
                             unpublished delete(s) from {} remotely removed segment(s) to {} \
                             remote segment(s)",
                            namespace.0,
                            remote.version,
                            orphaned.len(),
                            retargeted.len()
                        );
                        retargeted
                    }
                    Err(error) => {
                        let reason = format!(
                            "remote removed segment {}, which has unpublished local deletes, \
                             and they could not be re-applied: {error}",
                            orphaned[0].0
                        );
                        return Err(conflict(
                            &state,
                            instr::RebaseAbortReason::RetargetFailed,
                            reason,
                        ));
                    }
                }
            };

            let mut segments: Vec<ManifestEntry> = remote
                .segments
                .iter()
                .filter(|entry| !removed.contains(&entry.segment_id))
                .cloned()
                .collect();
            let added: Vec<ManifestEntry> = state
                .manifest
                .segments
                .iter()
                .filter(|entry| {
                    !base.segments.contains(&entry.segment_id)
                        && !remote_ids.contains(&entry.segment_id)
                })
                .cloned()
                .collect();
            segments.extend(added);
            // G2 phase B: a trivial move only deepens a segment's level
            // (same epoch, same rows), and only the namespace's compactor
            // moves segments, so for a segment both sides list the deeper
            // level is the newer placement: keep this writer's unpublished
            // move across a rebase onto a remote flush.
            let local_levels: HashMap<&SegmentId, &kosha_core::layout::LevelTag> = state
                .manifest
                .segments
                .iter()
                .filter_map(|l| l.level.as_ref().map(|t| (&l.segment_id, t)))
                .collect();
            for entry in &mut segments {
                let Some(local) = local_levels.get(&entry.segment_id) else {
                    continue;
                };
                if let Some(remote_tag) = entry.level.as_mut() {
                    if remote_tag.epoch == local.epoch && local.level > remote_tag.level {
                        remote_tag.level = local.level;
                    }
                }
            }

            let mut tombstones: HashMap<SegmentId, HashSet<u32>> = HashMap::new();
            let mut footer_crc32 = HashMap::new();
            for entry in &segments {
                let id = &entry.segment_id;
                let mut ids = remote_tombstones.get(id).cloned().unwrap_or_default();
                if let Some(local) = state.tombstones.get(id) {
                    ids.extend(local.iter().copied());
                }
                if let Some(moved) = retargeted.get(id) {
                    ids.extend(moved.iter().copied());
                }
                if let Some(moved) = carried.get(id) {
                    ids.extend(moved.iter().copied());
                }
                if !ids.is_empty() {
                    tombstones.insert(id.clone(), ids);
                }
                // A footer rewrite is an admin action on one writer; prefer
                // the remote record for a segment both sides list.
                if let Some(crc) = remote
                    .footer_crc32
                    .get(id)
                    .or_else(|| state.manifest.footer_crc32.get(id))
                {
                    footer_crc32.insert(id.clone(), *crc);
                }
            }

            let (wal_checkpoint, wal_origin) =
                if state.manifest.wal_origin.as_deref() == Some(own_origin.as_str()) {
                    let checkpoint = state
                        .manifest
                        .wal_checkpoint_for(&own_origin)
                        .max(remote.wal_checkpoint_for(&own_origin));
                    (checkpoint, Some(own_origin.clone()))
                } else {
                    (remote.wal_checkpoint, remote.wal_origin.clone())
                };
            let mut merged_wal_checkpoints = state.manifest.wal_checkpoints.clone();
            if let Some(o) = state.manifest.wal_origin.as_ref() {
                if state.manifest.wal_checkpoint > 0 {
                    let entry = merged_wal_checkpoints.entry(o.clone()).or_insert(0);
                    *entry = (*entry).max(state.manifest.wal_checkpoint);
                }
            }
            for (o, &lsn) in &remote.wal_checkpoints {
                let entry = merged_wal_checkpoints.entry(o.clone()).or_insert(0);
                *entry = (*entry).max(lsn);
            }
            if let Some(o) = remote.wal_origin.as_ref() {
                if remote.wal_checkpoint > 0 {
                    let entry = merged_wal_checkpoints.entry(o.clone()).or_insert(0);
                    *entry = (*entry).max(remote.wal_checkpoint);
                }
            }

            let versioned_tombstones = merge_versioned_tombstones_three_way(
                &base.versioned_tombstones,
                &state.manifest.versioned_tombstones,
                &remote.versioned_tombstones,
            );

            let manifest = Manifest {
                version: state.manifest.version.max(remote.version) + 1,
                segments,
                segment_footers: Default::default(),
                footer_crc32,
                wal_checkpoint,
                wal_origin,
                wal_checkpoints: merged_wal_checkpoints,
                tombstones: tombstones.clone(),
                versioned_tombstones,
                // Rebuilt from `tombstones` by `prepare_publication`.
                deletion_vectors: Default::default(),
                deletion_snapshot: None,
                // Lineage is fixed at branch time; segment homes are the
                // union (a segment id has one home wherever it is listed),
                // pruned to the merged segment list below.
                branch: merge_branch_info(remote.branch.as_ref(), state.manifest.branch.as_ref()),
                // A schema set on this writer since its last publication
                // wins (it is the newer admin action); otherwise keep the
                // remote's, which may carry another writer's change.
                // G2 phase B: a user layout change (either side) beats a
                // system one (learned key, rewrite epoch/quantiles), and a
                // system change never overwrites a concurrent user schema;
                // see `NamespaceSchema::merge_on_rebase`.
                schema: kosha_core::NamespaceSchema::merge_on_rebase(
                    base.schema.as_ref(),
                    state.manifest.schema.as_ref(),
                    remote.schema.as_ref(),
                ),
                retired: Default::default(),
                // Fixed once set (#207): whichever side set it.
                shards: state.manifest.shards.or(remote.shards),
                // G4 step 1: the counter only moves forward; the index
                // references are written only by the index builder's CAS,
                // so the remote's are current. Remote entries above carry
                // their row-id spans; this writer's unpublished ones have
                // none yet (spans are assigned on the committed snapshot).
                next_row_id: state.manifest.next_row_id.max(remote.next_row_id),
                vector_indexes: remote.vector_indexes.clone(),
                ..Default::default()
            };
            let mut manifest = manifest;
            // Segments this writer sorted under a layout the merge did not
            // keep (a dropped system change) are no longer sorted under the
            // namespace's layout: they become legacy and are rewritten.
            let local_layout = state
                .manifest
                .schema
                .as_ref()
                .and_then(|s| s.layout.as_ref());
            let kept_layout = manifest.schema.as_ref().and_then(|s| s.layout.as_ref());
            if local_layout != kept_layout {
                for entry in manifest.segments.iter_mut() {
                    if !remote_ids.contains(&entry.segment_id) {
                        entry.level = None;
                    }
                }
            }
            manifest.retain_listed_segment_homes();
            // A segment either side lists as reindex-pending stays pending
            // (`kosha_core::reindex`); one rewritten on either side is no
            // longer listed and drops out.
            manifest.reindex_pending = remote.reindex_pending.clone();
            manifest.merge_reindex_pending_from(&state.manifest);
            (manifest, tombstones, RebaseOutcome::Rebased)
        } else {
            let mut manifest = remote.clone();
            manifest.tombstones = remote_tombstones.clone();
            (manifest, remote_tombstones.clone(), RebaseOutcome::Adopted)
        };

        let mut manifest = manifest;
        manifest.merge_wal_checkpoints(&state.manifest);
        manifest.merge_wal_checkpoints(&remote);
        manifest.carry_segment_footers_from(&state.manifest);
        manifest.carry_segment_footers_from(&remote);
        let own_cp = self.own_wal_checkpoint(namespace, &remote);
        // Set, not raised: see `install_manifest`.
        state.committed_through = own_cp.unwrap_or(0);
        if let Some(cp) = own_cp {
            self.wal.advance_past(namespace, cp);
            state.wal_sequence = state.wal_sequence.max(cp);
            Self::forget_committed_in(&mut state, cp);
        }
        let max_counter = manifest
            .segments
            .iter()
            .filter_map(|e| segment_flush_counter(&e.segment_id))
            .max();
        if let Some(max) = max_counter {
            let buf = Self::buffer_mut_in(
                &mut state,
                namespace.clone(),
                &self.data_dir,
                &self.bm25_params,
            );
            buf.segment_counter = buf.segment_counter.max(max + 1);
        }
        remote.tombstones = remote_tombstones;
        state.published_base = PublishedBase::of(&remote, &remote.tombstones);
        state.pending_bases.clear();
        state.published_version = remote.version;
        state.tombstones = tombstones;
        Self::prune_compaction_remaps_in(&mut state);
        let mut retired = dropped_segments(&state.manifest, &manifest);
        retired.extend(superseded_generations(&state.committed, &remote));
        self.retire_locally(&mut state, namespace, manifest.version, retired);
        state.committed = CommittedRefs::of(&remote);
        state.manifest = manifest;
        Self::drop_committed_unpublished_in(&mut state, &remote, &remote_ids);
        Self::set_id_index_aside(&mut state);
        state.shared_manifest = None;
        state.known = true;
        Ok(outcome)
    }

    /// Keep the doc_seq maps of a compaction of `inputs` into `output`
    /// until it is published (see [`CompactionRemap`]). An earlier
    /// unpublished compaction whose output this one merged (an indexer
    /// compacting on top of state it could not publish yet) is composed
    /// through the new maps, so it points at `output` directly, and the
    /// intermediate output's own map is dropped: no competing writer can
    /// delete in a segment it never saw. One kept unless it is in the
    /// published base (a commit whose reply was lost). Memory stays 4 bytes
    /// per published-base document under an unpublished compaction, however
    /// many passes ran since the last successful publish.
    fn record_compaction_remaps_in(
        state: &mut NamespaceState,
        inputs: &[SegmentId],
        maps: Vec<Vec<u32>>,
        outputs: Vec<(SegmentId, u32)>,
        total: u32,
    ) {
        let fresh: HashMap<&SegmentId, Vec<u32>> = inputs.iter().zip(maps).collect();
        let new_outputs = Arc::new(outputs);
        // Resolve a fresh map's global sequence for (input, local seq).
        let mut intermediates: HashSet<SegmentId> = HashSet::new();
        for remap in state.compaction_remaps.values_mut() {
            if !remap.targets().any(|t| fresh.contains_key(t)) {
                continue;
            }
            // Earlier outputs this merge did not consume keep their
            // documents: append them after the new merge's global range,
            // so one sequence space covers both.
            let mut outputs: Vec<(SegmentId, u32)> = new_outputs.as_ref().clone();
            let mut kept_offset: HashMap<SegmentId, u32> = HashMap::new();
            let mut next = total;
            for (i, (id, start)) in remap.outputs.iter().enumerate() {
                if fresh.contains_key(id) {
                    intermediates.insert(id.clone());
                    continue;
                }
                let end = remap.outputs.get(i + 1).map_or_else(
                    || {
                        remap
                            .seqs
                            .iter()
                            .filter(|&&g| g != u32::MAX)
                            .map(|&g| g + 1)
                            .max()
                            .unwrap_or(*start)
                    },
                    |(_, e)| *e,
                );
                kept_offset.insert(id.clone(), next);
                outputs.push((id.clone(), next));
                next += end.saturating_sub(*start);
            }
            let composed: Vec<u32> = (0..remap.seqs.len() as u32)
                .map(|seq| match remap.get(seq) {
                    None => u32::MAX,
                    Some((out, local)) => match fresh.get(out) {
                        Some(next_map) => next_map.get(local as usize).copied().unwrap_or(u32::MAX),
                        None => kept_offset[out] + local,
                    },
                })
                .collect();
            remap.seqs = Arc::new(composed);
            remap.outputs = Arc::new(outputs);
        }
        for (input, mut seqs) in fresh {
            if intermediates.contains(input) && !state.published_base.segments.contains(input) {
                continue;
            }
            seqs.shrink_to_fit();
            state.compaction_remaps.insert(
                input.clone(),
                CompactionRemap {
                    outputs: Arc::clone(&new_outputs),
                    seqs: Arc::new(seqs),
                },
            );
        }
    }

    /// Drop the compaction doc_seq maps no rebase can need any more: a
    /// map is kept while its input is in the published base (the
    /// compaction is unpublished), or while it continues the chain of one
    /// that is (an unpublished output compacted again before publishing).
    fn prune_compaction_remaps_in(state: &mut NamespaceState) {
        if state.compaction_remaps.is_empty() {
            return;
        }
        let remaps = &state.compaction_remaps;
        let mut keep: HashSet<SegmentId> = HashSet::new();
        let mut next: Vec<&SegmentId> = state
            .published_base
            .segments
            .iter()
            .filter(|id| remaps.contains_key(*id))
            .collect();
        while let Some(id) = next.pop() {
            if !keep.insert(id.clone()) {
                continue;
            }
            for output in remaps[id].targets() {
                if remaps.contains_key(output) {
                    next.push(output);
                }
            }
        }
        state.compaction_remaps.retain(|id, _| keep.contains(id));
    }

    /// After a rebase onto `remote`: this writer's unpublished flushed
    /// segments stay in the manifest, but a document in one whose write
    /// `remote` committed through its WAL stream's checkpoint is in
    /// `remote`'s segments already (in split mode, the indexer read the
    /// same record), at that version or a newer one. Tombstone that copy,
    /// or both are live. A flushed segment `remote` lists was published
    /// (a commit whose reply was lost); one the manifest no longer lists
    /// is gone. Neither is tracked further.
    fn drop_committed_unpublished_in(
        state: &mut NamespaceState,
        remote: &Manifest,
        remote_ids: &HashSet<SegmentId>,
    ) {
        if state.unpublished_flushes.is_empty() {
            return;
        }
        let listed: HashSet<SegmentId> = state
            .manifest
            .segments
            .iter()
            .map(|e| e.segment_id.clone())
            .collect();
        let mut flushes = std::mem::take(&mut state.unpublished_flushes);
        flushes.retain(|flush| {
            listed.contains(&flush.segment) && !remote_ids.contains(&flush.segment)
        });
        let mut changed = false;
        for flush in &flushes {
            let through = remote.wal_checkpoint_for(&flush.origin);
            let mut covered = flush.covered(through).peekable();
            if covered.peek().is_some() {
                state
                    .tombstones
                    .entry(flush.segment.clone())
                    .or_default()
                    .extend(covered);
                changed = true;
            }
        }
        state.unpublished_flushes = flushes;
        if changed {
            state.manifest.tombstones = state.tombstones.clone();
            state.tail_epoch += 1;
        }
    }

    /// The directories of the segments [`Self::rebase_onto`] reads to
    /// rebase onto `remote`, when the remote removed a segment that carries
    /// unpublished local deletes (they are re-applied by document id to
    /// what replaced it): every segment the remote removed from this
    /// writer's published base, then every segment it added. Only their
    /// document ids are read ([`kosha_segment::segment_doc_ids`]), so the
    /// caller makes their id files local ([`kosha_segment::DOC_ID_FILES`]),
    /// not the segments: a writer that built its id index from id files
    /// (a takeover, #832) never had the removed segments' other files.
    /// Empty in the common case. A superset is harmless.
    pub fn rebase_reads(&self, namespace: &NamespaceId, remote: &Manifest) -> Vec<PathBuf> {
        self.ensure_deletes(namespace);
        let Some(handle) = self.namespaces.read().unwrap().get(namespace).cloned() else {
            return Vec::new();
        };
        let state = handle.state.lock().unwrap();
        if !state.known || state.manifest.version == state.published_version {
            return Vec::new();
        }
        let base = &state.published_base;
        let remote_ids: HashSet<&SegmentId> =
            remote.segments.iter().map(|e| &e.segment_id).collect();
        let removed: Vec<&SegmentId> = state
            .manifest
            .segments
            .iter()
            .map(|entry| &entry.segment_id)
            .filter(|id| base.segments.contains(*id) && !remote_ids.contains(*id))
            .collect();
        if !removed
            .iter()
            .any(|id| base.new_deletes(id, &state.tombstones) > 0)
        {
            return Vec::new();
        }
        removed
            .into_iter()
            .map(|id| state.manifest.segment_dir(&self.data_dir, namespace, id))
            .chain(
                remote
                    .segments
                    .iter()
                    .filter(|entry| !base.segments.contains(&entry.segment_id))
                    .map(|entry| remote.segment_dir(&self.data_dir, namespace, &entry.segment_id)),
            )
            .collect()
    }

    /// Carry the deletes `remote` added to `segment`, an input of one of
    /// this writer's unpublished compactions, onto the merge output: each
    /// newly deleted doc_seq is followed through the compaction's doc_seq
    /// map ([`CompactionRemap`]), and through any later local compaction of
    /// that output, to the segment of this writer's manifest that holds
    /// the document now. A document the merge did not copy was already
    /// deleted here, so its delete has nothing to carry. Adds to `carried`
    /// and returns how many deletes it added. Segments are immutable and
    /// their deletes only grow, so a carried delete is exact whatever the
    /// remote delete was (a delete, or an upsert's tombstone of the old
    /// copy; the new copy lives in a remote segment and is untouched).
    ///
    /// Errs (the rebase aborts) when a map on the way is gone: then the
    /// output cannot be masked, and publishing it would resurrect the
    /// remotely deleted documents.
    fn carry_compacted_deletes(
        remaps: &HashMap<SegmentId, CompactionRemap>,
        segment: &SegmentId,
        published: Option<&HashSet<u32>>,
        remote: &HashSet<u32>,
        local_ids: &HashSet<SegmentId>,
        carried: &mut HashMap<SegmentId, HashSet<u32>>,
    ) -> Result<usize, String> {
        let mut moved = 0;
        for &deleted in remote {
            if published.is_some_and(|ids| ids.contains(&deleted)) {
                continue;
            }
            let (mut at, mut seq) = (segment, deleted);
            loop {
                let Some(remap) = remaps.get(at) else {
                    if at != segment && local_ids.contains(at) {
                        if carried.entry(at.clone()).or_default().insert(seq) {
                            moved += 1;
                        }
                        break;
                    }
                    return Err(format!(
                        "remote deleted documents in segment {}, which this writer compacted \
                         away, and the doc_seq map of segment {} is gone",
                        segment.0, at.0
                    ));
                };
                match remap.get(seq) {
                    Some((output, new_seq)) => {
                        at = output;
                        seq = new_seq;
                    }
                    // Not copied: deleted here before the merge.
                    _ => break,
                }
            }
        }
        Ok(moved)
    }

    /// Re-apply, by document id, this writer's unpublished deletes on
    /// segments `remote` removed (typically an indexer's compaction inputs)
    /// to the segments `remote` added (its compaction output), which carry
    /// the deleted documents forward. Returns the deletes to add per
    /// remote segment.
    ///
    /// A document id is re-targeted only if no copy of it in any remotely
    /// removed segment is still live here. Then every copy the remote
    /// carried forward is one this writer has superseded (an upsert, whose
    /// new version lives in this writer's own unpublished segment and is
    /// left alone) or deleted. An id with a live copy among the removed
    /// segments is left untouched, so a delete this writer could not
    /// confirm as published (see `acknowledge_manifest`) never takes down
    /// a later version of the same id that the compaction merged in.
    /// Copies the remote already deleted are skipped.
    ///
    /// Reads only the document ids of the removed and the added segments
    /// ([`kosha_segment::segment_doc_ids`]: their id files, or the segment
    /// when those are absent), from local disk; a segment that is not
    /// there is an error, and the rebase then aborts.
    fn retarget_orphaned_deletes(
        data_dir: &Path,
        namespace: &NamespaceId,
        state: &NamespaceState,
        remote: &Manifest,
        remote_ids: &HashSet<SegmentId>,
        remote_tombstones: &HashMap<SegmentId, HashSet<u32>>,
    ) -> Result<HashMap<SegmentId, HashSet<u32>>, KoshaError> {
        let base = &state.published_base;
        let doc_ids = |manifest: &Manifest, segment: &SegmentId| {
            let dir = manifest.segment_dir(data_dir, namespace, segment);
            if !dir.exists() {
                return Err(KoshaError::SegmentNotFound(segment.clone()));
            }
            kosha_segment::segment_doc_ids(&dir)
        };
        let mut deleted: HashSet<String> = HashSet::new();
        let mut live: HashSet<String> = HashSet::new();
        for entry in &state.manifest.segments {
            let segment = &entry.segment_id;
            if !base.segments.contains(segment) || remote_ids.contains(segment) {
                continue;
            }
            let local = state.tombstones.get(segment);
            let published = base.tombstones.get(segment);
            for (doc_id, doc_seq) in doc_ids(&state.manifest, segment)? {
                if local.is_some_and(|ids| ids.contains(&doc_seq)) {
                    if !published.is_some_and(|ids| ids.contains(&doc_seq)) {
                        deleted.insert(doc_id.into());
                    }
                } else {
                    live.insert(doc_id.into());
                }
            }
        }
        deleted.retain(|id| !live.contains(id));
        let mut retargeted: HashMap<SegmentId, HashSet<u32>> = HashMap::new();
        if deleted.is_empty() {
            return Ok(retargeted);
        }
        let local_ids: HashSet<&SegmentId> = state
            .manifest
            .segments
            .iter()
            .map(|e| &e.segment_id)
            .collect();
        for entry in &remote.segments {
            let segment = &entry.segment_id;
            if base.segments.contains(segment) || local_ids.contains(segment) {
                continue;
            }
            let already = remote_tombstones.get(segment);
            for (doc_id, doc_seq) in doc_ids(remote, segment)? {
                if deleted.contains(&*doc_id) && !already.is_some_and(|ids| ids.contains(&doc_seq))
                {
                    retargeted
                        .entry(segment.clone())
                        .or_default()
                        .insert(doc_seq);
                }
            }
        }
        Ok(retargeted)
    }

    /// Queue `objects` (segment, optional deletion generation) for local
    /// removal once nothing can read them (#239). Every search snapshot
    /// alive right now pins them.
    fn retire_locally(
        &self,
        state: &mut NamespaceState,
        namespace: &NamespaceId,
        after_version: u64,
        objects: Vec<(SegmentId, Option<String>)>,
    ) {
        if objects.is_empty() {
            return;
        }
        // The cached snapshot references the retired segments too; drop it
        // so it does not pin them forever. It is rebuilt on the next search.
        state.shared_manifest = None;
        state.snapshots.retain(|s| s.strong_count() > 0);
        let pins = state.snapshots.clone();
        let now = Instant::now();
        let mut queue = self.local_retired.lock().unwrap();
        for (segment_id, generation) in objects {
            let entry = LocalRetirement {
                namespace: namespace.clone(),
                segment_id,
                generation,
                since: now,
                after_version,
                pins: pins.clone(),
            };
            if !queue.iter().any(|e| e.same_object(&entry)) {
                queue.push(entry);
            }
        }
    }

    /// Remove the local files of retired segments and deletion generations
    /// that no reader can still use (#239).
    ///
    /// An object goes only when all of these hold:
    /// - it was retired at least `grace` ago;
    /// - this node has committed the manifest version that dropped it;
    /// - every search snapshot ([`Indexer::manifest_shared`]) alive when it
    ///   was retired has been dropped;
    /// - the namespace's current manifest does not reference it again;
    /// - for a segment, `in_use(namespace, segment)` is false. The server
    ///   passes the searcher's open-segment check, which also drops the
    ///   segment from its in-memory cache.
    ///
    /// `remove(relative_path)` deletes a segment directory or one deletion
    /// generation file (paths relative to the data dir) and returns the
    /// bytes it freed. Objects that fail stay queued for the next pass.
    pub fn reclaim_local(
        &self,
        grace: Duration,
        in_use: impl Fn(&NamespaceId, &SegmentId) -> bool,
        remove: impl Fn(&str) -> Result<u64, KoshaError>,
    ) -> LocalReclaimReport {
        self.reclaim_local_shared(grace, in_use, |_| false, remove)
    }

    /// [`Indexer::reclaim_local`], keeping (queued, not done) any object
    /// for which `shared(relative_path)` is true: a copy-on-write branch
    /// (#208) still lists it under the namespace that retired it.
    pub fn reclaim_local_shared(
        &self,
        grace: Duration,
        in_use: impl Fn(&NamespaceId, &SegmentId) -> bool,
        shared: impl Fn(&str) -> bool,
        remove: impl Fn(&str) -> Result<u64, KoshaError>,
    ) -> LocalReclaimReport {
        let queued: Vec<LocalRetirement> = self.local_retired.lock().unwrap().clone();
        let mut report = LocalReclaimReport::default();
        let mut done: Vec<LocalRetirement> = Vec::new();
        for entry in queued {
            if entry.since.elapsed() < grace || entry.pins.iter().any(|p| p.strong_count() > 0) {
                report.pending += 1;
                continue;
            }
            let (referenced, committed) = {
                let handle = self
                    .namespaces
                    .read()
                    .unwrap()
                    .get(&entry.namespace)
                    .cloned();
                handle.map_or((false, true), |handle| {
                    let state = handle.state.lock().unwrap();
                    let committed = state.published_version >= entry.after_version;
                    let listed = state
                        .manifest
                        .segments
                        .iter()
                        .any(|e| e.segment_id == entry.segment_id);
                    let referenced = match &entry.generation {
                        None => listed,
                        Some(g) => {
                            listed
                                && [
                                    &state.manifest.deletion_vectors,
                                    &state.committed.deletion_vectors,
                                ]
                                .iter()
                                .any(|dvs| {
                                    dvs.get(&entry.segment_id)
                                        .is_some_and(|v| &v.generation == g)
                                })
                        }
                    };
                    (referenced, committed)
                })
            };
            if !committed {
                report.pending += 1;
                continue;
            }
            if referenced {
                done.push(entry);
                continue;
            }
            if entry.generation.is_none() && in_use(&entry.namespace, &entry.segment_id) {
                report.pending += 1;
                continue;
            }
            let rel = entry.relative_path();
            if !self.data_dir.join(&rel).exists() {
                done.push(entry);
                continue;
            }
            if shared(&rel) {
                report.pending += 1;
                continue;
            }
            match remove(&rel) {
                Ok(bytes) => {
                    report.bytes_removed += bytes;
                    if entry.generation.is_none() {
                        report.segments_removed += 1;
                    } else {
                        report.deletion_vectors_removed += 1;
                    }
                    done.push(entry);
                }
                Err(e) => {
                    eprintln!("WARN: local GC could not remove {rel}: {e}");
                    report.pending += 1;
                }
            }
        }
        if !done.is_empty() {
            self.local_retired
                .lock()
                .unwrap()
                .retain(|e| !done.iter().any(|d| d.same_object(e)));
        }
        report
    }

    /// Retired objects whose local files are still waiting for
    /// [`Indexer::reclaim_local`].
    pub fn local_retired_count(&self) -> usize {
        self.local_retired.lock().unwrap().len()
    }

    /// Whole segments the committed manifests of every namespace list as
    /// retired, waiting for object-store GC (`kosha_retired_segments`).
    pub fn retired_segment_count(&self) -> usize {
        let handles: Vec<Arc<NamespaceHandle>> =
            self.namespaces.read().unwrap().values().cloned().collect();
        handles
            .iter()
            .map(|h| {
                h.state
                    .lock()
                    .unwrap()
                    .committed
                    .retired
                    .iter()
                    .filter(|o| o.deletion_generation.is_none())
                    .count()
            })
            .sum()
    }

    pub fn namespaces(&self) -> Vec<NamespaceId> {
        let entries: Vec<(NamespaceId, Arc<NamespaceHandle>)> = self
            .namespaces
            .read()
            .unwrap()
            .iter()
            .map(|(id, handle)| (id.clone(), Arc::clone(handle)))
            .collect();
        entries
            .into_iter()
            .filter_map(|(id, handle)| handle.state.lock().unwrap().known.then_some(id))
            .collect()
    }
}

/// Segments `old` lists that `new` does not.
fn dropped_segments(old: &Manifest, new: &Manifest) -> Vec<(SegmentId, Option<String>)> {
    let listed: HashSet<&SegmentId> = new.segments.iter().map(|e| &e.segment_id).collect();
    old.segments
        .iter()
        .filter(|e| !listed.contains(&e.segment_id))
        .map(|e| (e.segment_id.clone(), None))
        .collect()
}

/// Deletion generations `old` committed for segments `new` still lists
/// under a different generation.
fn superseded_generations(old: &CommittedRefs, new: &Manifest) -> Vec<(SegmentId, Option<String>)> {
    old.deletion_vectors
        .iter()
        .filter(|(seg, vector)| {
            new.segments.iter().any(|e| &e.segment_id == *seg)
                && new
                    .deletion_vectors
                    .get(*seg)
                    .is_none_or(|v| v.generation != vector.generation)
        })
        .map(|(seg, vector)| (seg.clone(), Some(vector.generation.clone())))
        .collect()
}

/// Parse the flush counter from a segment ID of the form `{ns}-{counter:06x}`
/// produced by `flush_namespace`. Returns `None` for IDs from other sources
/// (e.g. compaction segments, which embed a timestamp instead of a counter).
fn merge_fields(
    mut base: Vec<kosha_core::Field>,
    patch: Vec<kosha_core::Field>,
) -> Vec<kosha_core::Field> {
    for field in patch {
        if let Some(existing) = base
            .iter_mut()
            .find(|candidate| candidate.name == field.name)
        {
            *existing = field;
        } else {
            base.push(field);
        }
    }
    base
}

fn merge_fields_with_removals(
    mut base: Vec<kosha_core::Field>,
    patch: Vec<kosha_core::Field>,
    remove_fields: &[String],
) -> Vec<kosha_core::Field> {
    if !remove_fields.is_empty() {
        base.retain(|candidate| !remove_fields.iter().any(|r| r == &candidate.name));
    }
    merge_fields(base, patch)
}

/// One finalized flush chunk ready to be committed to the manifest.
struct FlushedChunk {
    seg_id: SegmentId,
    docs: Arc<Vec<Document>>,
    footer: kosha_core::Footer,
    size_bytes: Option<u64>,
}

/// One flush chunk's segment id, documents and `finalize` outcome (footer + measured byte size).
type FlushChunkOutcome = (
    SegmentId,
    Arc<Vec<Document>>,
    Result<(kosha_core::Footer, Option<u64>), KoshaError>,
);

/// A flush chunk's documents back as an owned list: moved out when this is
/// the last reference (the usual case), copied otherwise.
fn unshare_docs(docs: Arc<Vec<Document>>) -> Vec<Document> {
    Arc::try_unwrap(docs).unwrap_or_else(|shared| (*shared).clone())
}

/// [`dedupe_documents_last_wins`] for a write buffer: `seqs[i]` is
/// `documents[i]`'s WAL sequence, and a kept document takes the highest
/// sequence of its id, so a committed checkpoint that covers only an older
/// copy does not drop the newer one.
fn dedupe_buffered_last_wins(
    documents: Vec<Document>,
    seqs: Vec<u64>,
) -> (Vec<Document>, Vec<u64>) {
    debug_assert_eq!(documents.len(), seqs.len());
    let mut at: HashMap<DocumentId, usize> = HashMap::with_capacity(documents.len());
    let mut kept: Vec<Document> = Vec::with_capacity(documents.len());
    let mut kept_seqs: Vec<u64> = Vec::with_capacity(documents.len());
    for (document, seq) in documents.into_iter().zip(seqs) {
        match at.get(&document.id) {
            Some(&i) => {
                kept[i] = document;
                kept_seqs[i] = kept_seqs[i].max(seq);
            }
            None => {
                at.insert(document.id.clone(), kept.len());
                kept.push(document);
                kept_seqs.push(seq);
            }
        }
    }
    (kept, kept_seqs)
}

/// Last occurrence of each `doc_id` wins (OpenSearch bulk last-write-wins).
fn dedupe_documents_last_wins(documents: Vec<Document>) -> Vec<Document> {
    let mut last_by_id: HashMap<String, Document> = HashMap::new();
    let mut order: Vec<String> = Vec::new();
    for document in documents {
        let id = document.id.0.clone();
        if last_by_id.insert(id.clone(), document).is_none() {
            order.push(id);
        }
    }
    order
        .into_iter()
        .filter_map(|id| last_by_id.remove(&id))
        .collect()
}

/// Hands one compaction input's vector postings to the merged segment's
/// writer (#253), so the merged index is seeded from them and repaired
/// with LIRE instead of re-clustering every vector. `remap[old_doc_seq]`
/// is the doc's merged doc_seq, `u32::MAX` (or out of range) when it was
/// not copied (deleted or tombstoned) — those members are dropped here.
///
/// Columns too small to have useful postings (fewer than
/// [`kosha_segment::LIRE_ADOPT_MIN_VECTORS`] vectors), without a clustered
/// index (legacy flat format, missing sidecar) or that fail to read are
/// skipped: the writer then absorbs their vectors one by one, or
/// clusters the column from scratch when most of it is uncovered. A
/// legacy footer, which does not name its vector column, is skipped too.
fn seed_merged_vector_index(
    reader: &kosha_segment::SegmentReader,
    remap: &[u32],
    writer: &mut kosha_segment::SegmentWriter,
) {
    let Some(fields) = reader.footer().vector_fields.clone() else {
        return;
    };
    for meta in fields {
        if !meta.offsets || (meta.count as usize) < kosha_segment::LIRE_ADOPT_MIN_VECTORS {
            continue;
        }
        let layout = match reader.vector_posting_layout(&meta.name) {
            Ok(Some(layout)) => layout,
            Ok(None) => continue,
            Err(e) => {
                eprintln!(
                    "WARN: compaction: cannot read the vector postings of {} field '{}' ({e}) \
                     — its vectors are re-clustered instead",
                    reader.segment_dir().display(),
                    meta.name
                );
                continue;
            }
        };
        let seeds = layout.postings.into_iter().map(|p| {
            let before = p.doc_seqs.len();
            let doc_seqs: Vec<u32> = p
                .doc_seqs
                .into_iter()
                .filter_map(|old| remap.get(old as usize).copied())
                .filter(|&new| new != u32::MAX)
                .collect();
            kosha_segment::VectorSeedPosting {
                centroid: p.centroid,
                dropped: before - doc_seqs.len(),
                doc_seqs,
            }
        });
        writer.seed_vector_postings_with_reference(&meta.name, seeds, meta.radius_reference);
    }
}

/// A compaction input contributes start centroids
/// (`KOSHA_VECTOR_COMPACTION=centroids`) only when its vector column holds
/// at least this many vectors (8 x
/// [`kosha_segment::LIRE_ADOPT_MIN_VECTORS`], >= ~64 postings). A
/// flush-sized input's postings each mix many of the data's clusters, so
/// its centroids are poor starts (harness, 100K, 256 clusters: L0 -> L1
/// from 1-1.5K-vector flushes seeded by their centroids 0.53 recall@5%,
/// from scratch 0.68; diag-layout-knn-recall / G2 phase E 64fb67ba). An
/// output mostly fed by such inputs keeps the `lire` build.
pub(crate) const CENTROID_SEED_MIN_SOURCE_VECTORS: u64 =
    8 * kosha_segment::LIRE_ADOPT_MIN_VECTORS as u64;

/// Start centroids for one vector column of one merge output, gathered
/// over its inputs ([`collect_output_centroids`]).
#[derive(Debug, Default)]
pub(crate) struct OutputCentroids {
    /// (members of the posting in this output, its centroid), pruned to
    /// the `nlist` heaviest.
    candidates: Vec<(usize, Vec<f32>)>,
    nlist: usize,
    /// The column's target posting size (members per posting).
    target: usize,
    /// Vectors of this output held by the contributing (large enough)
    /// inputs' postings.
    covered: usize,
}

impl OutputCentroids {
    fn prune(&mut self) {
        self.candidates
            .sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.len().cmp(&b.1.len())));
        self.candidates.truncate(self.nlist);
    }

    /// The start centroids (heaviest first, `ceil(output_docs / target
    /// posting size)` of them at most) and the covered count.
    pub(crate) fn finish(mut self, output_docs: usize) -> (Vec<Vec<f32>>, usize) {
        self.nlist = output_docs.div_ceil(self.target).max(1);
        self.prune();
        (
            self.candidates.into_iter().map(|(_, c)| c).collect(),
            self.covered,
        )
    }
}

/// Start centroids for one merge output from one input
/// (`KOSHA_VECTOR_COMPACTION=centroids`). `global[old_doc_seq]` is the
/// doc's position in the merge's output sequence (`u32::MAX` = not
/// copied); the output holds `start..end`, about `output_docs` documents.
///
/// Each of the input's postings with members in this output offers its
/// centroid, weighted by those members; per column only the `nlist =
/// ceil(output_docs / target_posting_size)` heaviest are kept (bounded:
/// at most 2 x nlist x dim floats held while gathering). The writer then
/// assigns every output vector to its exact nearest start centroid and
/// refines ([`kosha_segment::SegmentWriter::seed_vector_centroids`]).
/// Inputs under [`CENTROID_SEED_MIN_SOURCE_VECTORS`] offer nothing.
pub(crate) fn collect_output_centroids(
    reader: &kosha_segment::SegmentReader,
    global: &[u32],
    start: u32,
    end: u32,
    output_docs: usize,
    acc: &mut HashMap<String, OutputCentroids>,
) {
    let Some(fields) = reader.footer().vector_fields.clone() else {
        return;
    };
    for meta in fields {
        if !offers_centroids(&meta) {
            continue;
        }
        let layout = match reader.vector_posting_layout(&meta.name) {
            Ok(Some(layout)) => layout,
            Ok(None) => continue,
            Err(e) => {
                eprintln!(
                    "WARN: compaction: cannot read the vector postings of {} field '{}' ({e}) \
                     — its centroids are not used",
                    reader.segment_dir().display(),
                    meta.name
                );
                continue;
            }
        };
        add_layout_centroids(&meta.name, &layout, global, start, end, output_docs, acc);
    }
}

/// Whether an input's column offers its centroids to a merge output
/// ([`collect_output_centroids`]).
pub(crate) fn offers_centroids(meta: &kosha_core::VectorFieldMeta) -> bool {
    meta.offsets && (meta.count as u64) >= CENTROID_SEED_MIN_SOURCE_VECTORS
}

/// The body of [`collect_output_centroids`] for one column's `layout`
/// (phase G: a streamed input's layout is read once and kept).
pub(crate) fn add_layout_centroids(
    field: &str,
    layout: &kosha_segment::VectorPostingLayout,
    global: &[u32],
    start: u32,
    end: u32,
    // About how many documents the output holds: `end - start` for a
    // clustered output cut by key; the planned live docs for a plain merge
    // (re-cut to the actual size in [`OutputCentroids::finish`]).
    output_docs: usize,
    acc: &mut HashMap<String, OutputCentroids>,
) {
    let target = kosha_segment::vector_target_posting_size(layout.dim).max(1);
    let slot = acc
        .entry(field.to_string())
        .or_insert_with(|| OutputCentroids {
            nlist: output_docs.div_ceil(target).max(1),
            target,
            ..OutputCentroids::default()
        });
    for p in &layout.postings {
        let inside = p
            .doc_seqs
            .iter()
            .filter_map(|&old| global.get(old as usize).copied())
            .filter(|&g| g != u32::MAX && g >= start && g < end)
            .count();
        if inside == 0 {
            continue;
        }
        slot.covered += inside;
        slot.candidates.push((inside, p.centroid.clone()));
        if slot.candidates.len() >= 2 * slot.nlist {
            slot.prune();
        }
    }
}

/// Row ids of one compaction's output, in output `doc_seq` order (G4
/// step 1). Built from each input's span: implicit (`lo + doc_seq`), or
/// its [`kosha_core::row_ids::ROW_IDS_FILE`]. A document from an input
/// without a span (one this writer has not seen committed with one) gets
/// [`kosha_core::row_ids::NO_ROW_ID`] and stays out of every index.
///
/// Memory: 8 bytes per input document (file inputs decoded whole) plus 8
/// per output document, for the merge's duration — against the ~1.5 KB
/// per document of vectors the merge already streams at 384-d.
struct MergedRowIds {
    sources: HashMap<SegmentId, RowIdSource>,
    out: Vec<u64>,
}

enum RowIdSource {
    Implicit(u64),
    File(Vec<u64>),
}

impl MergedRowIds {
    fn for_inputs(
        inputs: &[ManifestEntry],
        input_dirs: &HashMap<SegmentId, PathBuf>,
        dead: &HashSet<SegmentId>,
    ) -> Option<Self> {
        if inputs.iter().all(|e| e.row_ids.is_none()) {
            return None;
        }
        let mut sources = HashMap::new();
        for entry in inputs {
            let Some(span) = entry.row_ids else { continue };
            if dead.contains(&entry.segment_id) {
                continue;
            }
            let source = if span.f {
                let path = input_dirs[&entry.segment_id].join(kosha_core::row_ids::ROW_IDS_FILE);
                // A row-id file that cannot be read never fails the merge:
                // its documents lose their row ids (an index then misses
                // them until it is rebuilt), which costs recall in an
                // index, never a wrong document.
                match std::fs::read(&path)
                    .map_err(KoshaError::Io)
                    .and_then(|b| kosha_core::row_ids::decode_row_ids(&b))
                {
                    Ok(ids) => RowIdSource::File(ids),
                    Err(e) => {
                        eprintln!(
                            "WARN: compaction: row ids of {} unreadable ({e}); its documents \
                             leave this merge without row ids",
                            path.display()
                        );
                        continue;
                    }
                }
            } else {
                RowIdSource::Implicit(span.lo)
            };
            sources.insert(entry.segment_id.clone(), source);
        }
        Some(Self {
            sources,
            out: Vec::new(),
        })
    }

    fn push(&mut self, segment: &SegmentId, doc_seq: u32) {
        let id = match self.sources.get(segment) {
            Some(RowIdSource::Implicit(lo)) => lo + doc_seq as u64,
            Some(RowIdSource::File(ids)) => ids
                .get(doc_seq as usize)
                .copied()
                .unwrap_or(kosha_core::row_ids::NO_ROW_ID),
            None => kosha_core::row_ids::NO_ROW_ID,
        };
        self.out.push(id);
    }

    /// Write the output's row-id file into `seg_dir` and return its span.
    /// `None` (and no file) when any copied document has no row id (an
    /// input without a span, or one whose row-id file could not be read,
    /// e.g. after a rollback): the output is then published without a span
    /// and gets fresh ids for all its documents, so no live document is
    /// ever without one. The index built before then misses those
    /// documents (they count as uncovered) until it is rebuilt.
    fn write(
        &mut self,
        seg_dir: &Path,
    ) -> Result<Option<kosha_core::row_ids::RowIdSpan>, KoshaError> {
        if self.out.is_empty() {
            return Ok(None);
        }
        let holes = self
            .out
            .iter()
            .filter(|&&id| id == kosha_core::row_ids::NO_ROW_ID)
            .count();
        if holes > 0 {
            eprintln!(
                "INFO: compaction output {} gets fresh row ids: {holes} of its {} documents \
                 had none",
                seg_dir.display(),
                self.out.len()
            );
            return Ok(None);
        }
        let lo = *self.out.iter().min().unwrap();
        let hi = *self.out.iter().max().unwrap();
        let bytes = kosha_core::row_ids::encode_row_ids(&self.out);
        kosha_core::atomic_write(&seg_dir.join(kosha_core::row_ids::ROW_IDS_FILE), &bytes)?;
        Ok(Some(kosha_core::row_ids::RowIdSpan { lo, hi, f: true }))
    }
}

/// After `committed` (a manifest this writer published, or adopted) is
/// durable: copy the row-id spans `prepare_publication` assigned on the
/// committed snapshot into the writer's state, by segment id, and raise
/// the state's counter (G4 step 1). Spans never change once committed, so
/// only entries still without one take it.
fn adopt_committed_row_ids(state: &mut Manifest, committed: &Manifest) {
    state.next_row_id = state.next_row_id.max(committed.next_row_id);
    if committed.segments.iter().all(|e| e.row_ids.is_none()) {
        return;
    }
    let spans: HashMap<&SegmentId, kosha_core::row_ids::RowIdSpan> = committed
        .segments
        .iter()
        .filter_map(|e| e.row_ids.map(|span| (&e.segment_id, span)))
        .collect();
    for entry in &mut state.segments {
        if entry.row_ids.is_none() {
            entry.row_ids = spans.get(&entry.segment_id).copied();
        }
    }
}

fn segment_flush_counter(segment_id: &SegmentId) -> Option<u64> {
    let suffix = segment_id.0.rsplit('-').next()?;
    if suffix.len() == 6 && suffix.bytes().all(|b| b.is_ascii_hexdigit()) {
        u64::from_str_radix(suffix, 16).ok()
    } else {
        None
    }
}

/// Sum of segment file sizes under a segment dir (recursively), skipping
/// dotfiles, `.tmp.` staging files, `_COMMIT` markers, and deletion-vector
/// files so the byte count matches the immutable segment files uploaded by
/// `S3Storage::list_segment_files`. Returns `None` when the dir is unreadable.
fn segment_dir_bytes(dir: &std::path::Path) -> Option<u64> {
    fn walk(dir: &std::path::Path, total: &mut u64) -> Option<()> {
        let entries = std::fs::read_dir(dir).ok()?;
        for entry in entries.flatten() {
            let Ok(md) = entry.metadata() else {
                continue;
            };
            let name = entry.file_name();
            let name_str = name.to_str();
            if name_str.is_some_and(|n| {
                n == "_COMMIT"
                    || n.starts_with('.')
                    || n.contains(".tmp.")
                    || kosha_core::gc::deletion_generation_of(n).is_some()
            }) {
                continue;
            }
            if md.is_dir() {
                walk(&entry.path(), total);
            } else if md.is_file() {
                *total = total.saturating_add(md.len());
            }
        }
        Some(())
    }
    let mut total = 0u64;
    walk(dir, &mut total)?;
    Some(total)
}

/// The branch lineage of a rebased manifest: either side's lineage (they
/// agree: it is fixed when the branch is created), with both sides' segment
/// homes.
fn merge_branch_info(
    remote: Option<&kosha_core::branch::BranchInfo>,
    local: Option<&kosha_core::branch::BranchInfo>,
) -> Option<kosha_core::branch::BranchInfo> {
    let mut merged = remote.or(local)?.clone();
    if let (Some(_), Some(local)) = (remote, local) {
        for (segment, home) in &local.segment_homes {
            merged
                .segment_homes
                .entry(segment.clone())
                .or_insert_with(|| home.clone());
        }
    }
    Some(merged)
}

/// Standalone filter applier for delete operations (no Searcher dependency).
pub fn apply_filter_delete(
    filter: &FilterClause,
    store: &FilterStore,
    candidates: &HashSet<u32>,
) -> Result<HashSet<u32>, KoshaError> {
    // The one filter implementation, shared with search (kosha-core's
    // `docset`), so a delete matches exactly the documents a search with
    // the same filter returns.
    // A clause this segment cannot answer (a `prefix` on a numeric field)
    // fails the whole delete before anything is tombstoned.
    kosha_core::check_filter(filter, store).map_err(KoshaError::InvalidQuery)?;
    let doc_count = candidates.iter().max().map_or(0, |max| max + 1);
    let passing = kosha_core::evaluate_filter(filter, store, doc_count);
    Ok(candidates
        .iter()
        .copied()
        .filter(|doc_seq| passing.contains(*doc_seq))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `centroids` mode: the gathered start centroids are the heaviest
    /// (most members in the output), cut to `ceil(output docs / target
    /// posting size)` at the end; `covered` counts every member offered.
    #[test]
    fn output_centroids_keep_the_heaviest_nlist() {
        let mut c = OutputCentroids {
            nlist: 2,
            target: 64,
            ..OutputCentroids::default()
        };
        for (w, x) in [(5usize, 1.0f32), (50, 2.0), (7, 3.0), (40, 4.0), (1, 5.0)] {
            c.covered += w;
            c.candidates.push((w, vec![x]));
            if c.candidates.len() >= 2 * c.nlist {
                c.prune();
            }
        }
        // Pruned at 2 x nlist while gathering: (50, 40) survive the first
        // cut, then (1) joins. 100 output docs / 64 -> 2 kept, heaviest
        // first.
        let (start, covered) = c.finish(100);
        assert_eq!(start, vec![vec![2.0], vec![4.0]]);
        assert_eq!(covered, 103);
    }
    use kosha_core::{DocumentId, Field, FilterClause};

    fn live_records(
        dir: &Path,
        ns: &NamespaceId,
        manifest: &Manifest,
    ) -> Vec<kosha_core::DocRecord> {
        // A published manifest carries its deletes as deletion vectors.
        let mut manifest = manifest.clone();
        kosha_core::deletes::hydrate(&mut manifest, |segment, vector| {
            Ok(std::fs::read(dir.join(vector.path(ns, segment)?))?)
        })
        .unwrap();
        let manifest = &manifest;
        manifest
            .segments
            .iter()
            .flat_map(|entry| {
                kosha_segment::SegmentReader::open(manifest.segment_dir(dir, ns, &entry.segment_id))
                    .unwrap()
                    .iter_doc_records()
                    .map(|r| r.unwrap())
                    .filter(|record| {
                        !manifest
                            .tombstones
                            .get(&entry.segment_id)
                            .is_some_and(|ids| ids.contains(&record.doc_seq))
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Every file under `root`, with its bytes.
    fn tree_bytes(root: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
        let mut out = std::collections::BTreeMap::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    stack.push(path);
                } else {
                    out.insert(path.clone(), std::fs::read(&path).unwrap());
                }
            }
        }
        out
    }

    /// The per-record apply `apply_recovered_records` replaced, verbatim:
    /// the reference its batch must reproduce.
    fn apply_recovered_record_per_record(
        idx: &Indexer,
        state: &mut NamespaceState,
        seq: u64,
        record: &kosha_core::WalRecord,
    ) {
        let deleted: HashSet<_> = record.deleted_ids.iter().cloned().collect();
        state.tail_epoch += 1;
        state
            .recovered_deletes
            .extend(deleted.iter().map(|id| (id.clone(), seq)));
        for doc in &record.documents {
            state.recovered_deletes.remove(&doc.id);
        }
        let buf = Indexer::buffer_mut_in(
            state,
            record.namespace.clone(),
            &idx.data_dir,
            &idx.bm25_params,
        );
        buf.retain(|doc, _| !deleted.contains(&doc.id));
        buf.push_write(seq, record.documents.iter().cloned());
        (buf.documents, buf.seqs) = dedupe_buffered_last_wins(
            std::mem::take(&mut buf.documents),
            std::mem::take(&mut buf.seqs),
        );
        buf.rebuild_metadata();
        state.wal_sequence = state.wal_sequence.max(seq);
    }

    /// What the buffer-and-recovery part of a namespace state holds, for
    /// comparing two applies.
    type ApplyOutcome = (
        Option<(Vec<String>, Vec<u64>, u64)>,
        Vec<(DocumentId, u64)>,
        u64,
        u64,
    );

    fn apply_outcome(state: &NamespaceState) -> ApplyOutcome {
        let mut deletes: Vec<_> = state
            .recovered_deletes
            .iter()
            .map(|(id, seq)| (id.clone(), *seq))
            .collect();
        deletes.sort_by(|a, b| a.0 .0.cmp(&b.0 .0));
        (
            state.buffer.as_ref().map(|b| {
                (
                    b.documents.iter().map(|d| format!("{d:?}")).collect(),
                    b.seqs.clone(),
                    b.approx_bytes,
                )
            }),
            deletes,
            state.tail_epoch,
            state.wal_sequence,
        )
    }

    /// (id, version) -> a document whose content says which write it is.
    fn versioned_doc(id: u8, version: usize) -> Document {
        Document {
            id: DocumentId(format!("d{id}")),
            fields: vec![Field::text("v", format!("{version}"))],
        }
    }

    type GenRecord = (u64, Vec<u8>, Vec<u8>);

    /// Run the per-record reference and the batch on the same starting
    /// state; the outcomes must be identical.
    fn assert_batch_matches_per_record(
        initial: Option<Vec<(u8, u64)>>,
        initial_deletes: Vec<(u8, u64)>,
        records: Vec<GenRecord>,
    ) {
        let dir = std::env::temp_dir().join(format!("kosha-apply-batch-{}", uuid::Uuid::new_v4()));
        let idx = Indexer::new(dir.clone());
        let ns = NamespaceId("ns".into());
        let mut version = 0usize;
        let mut next = || {
            version += 1;
            version
        };
        let mut start = idx.ns_handle(&ns).state.lock().unwrap().clone();
        if let Some(initial) = initial {
            let buf =
                Indexer::buffer_mut_in(&mut start, ns.clone(), &idx.data_dir, &idx.bm25_params);
            for (id, seq) in initial {
                buf.push_write(seq, [versioned_doc(id, next())]);
            }
        }
        for (id, seq) in initial_deletes {
            start
                .recovered_deletes
                .insert(DocumentId(format!("d{id}")), seq);
        }
        let records: Vec<(u64, kosha_core::WalRecord)> = records
            .into_iter()
            .map(|(seq, docs, deletes)| {
                let mut record = kosha_core::WalRecord::new(
                    ns.clone(),
                    docs.into_iter()
                        .map(|id| versioned_doc(id, next()))
                        .collect(),
                );
                record.deleted_ids = deletes
                    .into_iter()
                    .map(|id| DocumentId(format!("d{id}")))
                    .collect();
                (seq, record)
            })
            .collect();

        let mut reference = start.clone();
        for (seq, record) in &records {
            apply_recovered_record_per_record(&idx, &mut reference, *seq, record);
        }
        let mut batched = start;
        let count = idx.apply_recovered_records(&mut batched, records.clone());
        assert_eq!(count, records.len());
        assert_eq!(apply_outcome(&batched), apply_outcome(&reference));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A materialized upsert and a replace of a flushed id extend the
    /// state's id index in place (same `Arc` allocation): no snapshot still
    /// shares it when `remember_flushed_ids_in` calls `Arc::make_mut`, so
    /// the index is not deep-copied per write.
    #[test]
    fn upsert_and_replace_keep_the_id_index_allocation() {
        let dir = std::env::temp_dir().join(format!("kosha-id-index-cow-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone()).with_flush_threshold(usize::MAX);
        let doc = |id: &str, t: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", t)],
        };
        idx.index_documents(
            ns.clone(),
            vec![doc("a", "x"), doc("b", "x"), doc("c", "x")],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let handle = idx.ns_handle(&ns);
        idx.ensure_id_index(&ns, &handle).unwrap();
        let ptr = || {
            let state = handle.state.lock().unwrap();
            Arc::as_ptr(state.id_index.as_ref().expect("index built")) as usize
        };
        let before = ptr();
        idx.index_documents(ns.clone(), vec![doc("a", "y")])
            .unwrap();
        assert_eq!(ptr(), before, "upsert deep-copied the id index");
        idx.replace_documents_with_options(
            ns.clone(),
            vec![(doc("b", "z"), vec!["text".into()])],
            true,
        )
        .unwrap();
        assert_eq!(ptr(), before, "replace deep-copied the id index");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `prepare_recovery` without a built id index builds one from the
    /// local segments on copies, finding the same flushed copies as with
    /// the index built, and leaves the state's index untouched.
    #[test]
    fn prepare_recovery_without_id_index_matches_built_index() {
        let dir =
            std::env::temp_dir().join(format!("kosha-prep-recovery-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", id)],
        };
        idx.index_documents(ns.clone(), vec![doc("a"), doc("b"), doc("c")])
            .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let handle = idx.ns_handle(&ns);
        {
            let mut state = handle.state.lock().unwrap();
            let buf =
                Indexer::buffer_mut_in(&mut state, ns.clone(), &idx.data_dir, &idx.bm25_params);
            buf.push_write(7, [doc("a"), doc("z")]);
            state.recovered_deletes.insert(DocumentId("c".into()), 8);
            state.replay_required = true;
            state.id_index = None;
            state.id_index_base = None;
        }
        let cold = idx.prepare_recovery(&ns, &handle).unwrap().unwrap();
        assert!(handle.state.lock().unwrap().id_index.is_none());
        idx.ensure_id_index(&ns, &handle).unwrap();
        let built = idx.prepare_recovery(&ns, &handle).unwrap().unwrap();
        assert_eq!(cold, built);
        let segment = idx.manifest(&ns).unwrap().segments[0].segment_id.clone();
        assert_eq!(built.get(&segment).map(|seqs| seqs.len()), Some(2));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn apply_batch_matches_per_record_on_interleaved_deletes() {
        // Upsert, delete, re-upsert of one id across records; a record that
        // deletes and writes the same id; a duplicate id inside a record;
        // a pre-buffered copy deleted later; sequences out of order.
        assert_batch_matches_per_record(
            Some(vec![(1, 3), (2, NOT_IN_WAL), (1, 4)]),
            vec![(5, 2)],
            vec![
                (10, vec![3, 1, 3], vec![]),
                (11, vec![], vec![1, 4]),
                (9, vec![1, 5], vec![2]),
                (12, vec![4, 3], vec![3]),
                (13, vec![], vec![5]),
                (14, vec![2, 2], vec![2]),
            ],
        );
        // No records: nothing changes, no buffer is created.
        assert_batch_matches_per_record(None, vec![], vec![]);
        // A delete-only round still creates (and dedupes) the buffer.
        assert_batch_matches_per_record(None, vec![], vec![(1, vec![], vec![1])]);
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(512))]

        /// Random rounds of upserts and deletes (a delete-by-query reaches
        /// the WAL as deleted ids) on a few overlapping ids: the batch
        /// apply ends in exactly the per-record apply's state.
        #[test]
        fn apply_batch_matches_per_record(
            initial in proptest::option::of(proptest::collection::vec((0u8..6, 0u64..40), 0..8)),
            initial_deletes in proptest::collection::vec((0u8..6, 0u64..40), 0..3),
            records in proptest::collection::vec(
                (
                    0u64..40,
                    proptest::collection::vec(0u8..6, 0..5),
                    proptest::collection::vec(0u8..6, 0..3),
                ),
                0..12,
            ),
        ) {
            assert_batch_matches_per_record(initial, initial_deletes, records);
        }
    }

    fn publish(idx: &Indexer, ns: &NamespaceId) -> Manifest {
        let (_, manifest) = idx.prepare_publication(ns).unwrap().unwrap();
        idx.acknowledge_manifest(ns, &manifest).unwrap();
        manifest
    }

    fn live_ids(dir: &Path, ns: &NamespaceId, manifest: &Manifest) -> Vec<(String, String)> {
        let mut ids: Vec<_> = live_records(dir, ns, manifest)
            .into_iter()
            .map(|r| (r.doc_id.0, r.fields[0].value.clone()))
            .collect();
        ids.sort();
        ids
    }

    /// #208: a branch references its parent's segments and bitmaps in
    /// place; its writes, deletes, upserts and compactions go to its own
    /// prefix and leave every parent byte and the parent manifest as they
    /// were.
    /// #785: the write observer sees every write's lock wait and WAL
    /// append, the flush a write crosses the threshold into, and each WAL
    /// group commit.
    #[test]
    fn the_write_observer_sees_stages_flushes_and_wal_groups() {
        use crate::write_stats::{FlushPass, WalGroup, WriteObserver, WriteStage};

        #[derive(Default)]
        struct Seen {
            stages: Mutex<Vec<WriteStage>>,
            flushes: Mutex<Vec<(usize, usize)>>,
            groups: Mutex<Vec<(usize, bool)>>,
        }
        impl WriteObserver for Seen {
            fn stage(&self, _: &NamespaceId, stage: WriteStage, _: Duration) {
                self.stages.lock().unwrap().push(stage);
            }
            fn wal_group(&self, group: &WalGroup) {
                self.groups.lock().unwrap().push((group.records, group.ok));
            }
            fn flush_pass(&self, _: &NamespaceId, pass: &FlushPass) {
                self.flushes
                    .lock()
                    .unwrap()
                    .push((pass.segments, pass.documents));
            }
        }

        let dir = std::env::temp_dir().join(format!("kosha-observer-{}", uuid::Uuid::new_v4()));
        let idx = Indexer::new(dir.clone()).with_flush_threshold(3);
        let seen = Arc::new(Seen::default());
        idx.set_write_observer(seen.clone());
        let ns = NamespaceId("t/obs".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", id)],
        };
        idx.index_documents(ns.clone(), vec![doc("a"), doc("b")])
            .unwrap();
        // Crosses the threshold: this write runs the flush.
        idx.index_documents(ns.clone(), vec![doc("c"), doc("d")])
            .unwrap();
        // An explicit flush with nothing buffered writes no segment.
        idx.flush_namespace(&ns).unwrap();

        let stages = seen.stages.lock().unwrap().clone();
        assert_eq!(
            stages,
            vec![
                WriteStage::LockWait,
                // The first write builds the (empty) id index.
                WriteStage::IdIndex,
                WriteStage::WalAppend,
                WriteStage::LockWait,
                WriteStage::WalAppend,
                WriteStage::Flush,
            ]
        );
        assert_eq!(*seen.flushes.lock().unwrap(), vec![(1, 4)]);
        assert_eq!(*seen.groups.lock().unwrap(), vec![(1, true), (1, true)]);
        // Installed once: a second observer is ignored.
        idx.set_write_observer(Arc::new(Seen::default()));
        idx.index_documents(ns.clone(), vec![doc("e")]).unwrap();
        assert_eq!(seen.groups.lock().unwrap().len(), 3);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A manifest adopted from elsewhere names segments this pod never
    /// wrote, or only partly hydrated for a search. Each id index build (an
    /// existence check, a write, the unindexed tail) that has to read such a
    /// segment asks the fetcher for its id files, concurrent builds of one
    /// namespace fetch and build once, and a segment the fetcher cannot
    /// supply is `SegmentNotFound`, as with no fetcher. Each adoption here
    /// also forgets the index (a pod that never built one), so the build
    /// has to read the segment; with the index only set aside, re-adopting
    /// segments it already holds reads nothing (checked last).
    #[test]
    fn an_id_index_build_fetches_segments_that_are_not_local() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        struct Fetcher {
            stash: PathBuf,
            serving: AtomicBool,
            calls: AtomicUsize,
            delay: Mutex<Duration>,
        }
        impl DocIdFetcher for Fetcher {
            fn fetch_doc_ids(
                &self,
                _namespace: &NamespaceId,
                dirs: &[PathBuf],
            ) -> Result<(), KoshaError> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(*self.delay.lock().unwrap());
                for dir in dirs {
                    let stashed = self.stash.join(dir.file_name().unwrap());
                    if self.serving.load(Ordering::SeqCst) && stashed.exists() {
                        let _ = std::fs::remove_dir_all(dir);
                        std::fs::rename(stashed, dir).unwrap();
                    }
                }
                Ok(())
            }
        }

        let dir = std::env::temp_dir().join(format!("kosha-fetch-{}", uuid::Uuid::new_v4()));
        let stash = dir.join("stash");
        std::fs::create_dir_all(&stash).unwrap();
        let idx = Indexer::new(dir.join("data"));
        let ns = NamespaceId("t/fetch".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", id)],
        };
        let ids = |list: &[&str]| -> Vec<DocumentId> {
            list.iter().map(|id| DocumentId((*id).into())).collect()
        };
        idx.index_documents(ns.clone(), vec![doc("a"), doc("b")])
            .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let manifest = idx.manifest_cloned(&ns).unwrap();
        let segment = manifest.segments[0].segment_id.clone();
        let segment_dir = manifest.segment_dir(&dir.join("data"), &ns, &segment);
        // Adopt the manifest (dropping the id index) with its segment remote.
        let adopt_remote = || {
            idx.restore_manifest(ns.clone(), manifest.clone());
            idx.forget_id_index(&ns);
            std::fs::rename(&segment_dir, stash.join(segment_dir.file_name().unwrap())).unwrap();
        };
        let fetcher = Arc::new(Fetcher {
            stash: stash.clone(),
            serving: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            delay: Mutex::new(Duration::ZERO),
        });

        adopt_remote();
        assert!(matches!(
            idx.existing_ids(&ns, &ids(&["a"])),
            Err(KoshaError::SegmentNotFound(ref s)) if *s == segment
        ));
        idx.set_doc_id_fetcher(fetcher.clone());
        assert!(matches!(
            idx.existing_ids(&ns, &ids(&["a"])),
            Err(KoshaError::SegmentNotFound(ref s)) if *s == segment
        ));
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 1);

        fetcher.serving.store(true, Ordering::SeqCst);
        let found = idx.existing_ids(&ns, &ids(&["a", "b", "x"])).unwrap();
        assert_eq!(found, ids(&["a", "b"]).into_iter().collect::<HashSet<_>>());
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 2);
        // Built and local: no more fetches.
        idx.existing_ids(&ns, &ids(&["a"])).unwrap();
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 2);

        adopt_remote();
        assert_eq!(
            idx.index_documents_deferred(ns.clone(), vec![doc("c")])
                .unwrap()
                .0,
            1
        );
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 3);

        adopt_remote();
        let tail = idx.unindexed_tail(&ns, None, None).unwrap().unwrap();
        assert_eq!(tail.documents.len(), 1);
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 4);

        // A search hydrated the segment partly: the directory exists, with
        // the scoring files but no footer.json or doc_store.bin.
        adopt_remote();
        let stashed = stash.join(segment_dir.file_name().unwrap());
        std::fs::create_dir_all(&segment_dir).unwrap();
        for file in ["inverted.idx", "doc_store.offsets"] {
            if stashed.join(file).exists() {
                std::fs::copy(stashed.join(file), segment_dir.join(file)).unwrap();
            }
        }
        assert!(!kosha_segment::doc_ids_readable(&segment_dir));
        let found = idx.existing_ids(&ns, &ids(&["a", "b"])).unwrap();
        assert_eq!(found.len(), 2);
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 5);

        // Concurrent callers that find the index missing: one fetch, one
        // build; the others wait for it.
        adopt_remote();
        *fetcher.delay.lock().unwrap() = Duration::from_millis(200);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    assert_eq!(idx.existing_ids(&ns, &ids(&["a", "b"])).unwrap().len(), 2);
                });
            }
        });
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 6);

        // An adoption that only sets the index aside: the segment it lists
        // is already in the index, so the catch-up reads and fetches
        // nothing, even with the segment remote.
        idx.restore_manifest(ns.clone(), manifest.clone());
        std::fs::rename(&segment_dir, stash.join(segment_dir.file_name().unwrap())).unwrap();
        assert_eq!(idx.existing_ids(&ns, &ids(&["a", "b"])).unwrap().len(), 2);
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 6);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_branch_writes_deletes_and_compacts_without_touching_its_parent() {
        let dir = std::env::temp_dir().join(format!("kosha-branch-{}", uuid::Uuid::new_v4()));
        let parent = NamespaceId("t/prod".into());
        let child = NamespaceId("t/test".into());
        let idx = Indexer::new(dir.clone());
        let doc = |id: &str, text: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", text), Field::keyword("id", id)],
        };
        idx.index_documents(parent.clone(), vec![doc("d1", "one"), doc("d2", "two")])
            .unwrap();
        idx.flush_namespace(&parent).unwrap();
        idx.index_documents(parent.clone(), vec![doc("d3", "three"), doc("d4", "four")])
            .unwrap();
        idx.flush_namespace(&parent).unwrap();
        let filter: FilterClause = serde_json::from_str(r#"{"term": {"id": "d2"}}"#).unwrap();
        let m = idx.manifest(&parent).unwrap();
        assert_eq!(idx.delete_by_query(&parent, &m, &filter).unwrap(), 1);
        let published = publish(&idx, &parent);
        assert_eq!(published.deletion_vectors.len(), 1);
        let parent_files = tree_bytes(&dir.join(&parent.0));
        let parent_manifest = idx.manifest(&parent).unwrap();

        // Branch: the stored manifest references the parent's objects.
        let mut branch = published.branch_from(&parent, 1);
        kosha_core::deletes::hydrate(&mut branch, |segment, vector| {
            Ok(std::fs::read(dir.join(vector.path(&child, segment)?))?)
        })
        .unwrap();
        idx.restore_manifest(child.clone(), branch);
        assert!(
            !dir.join(&child.0).exists(),
            "branching must not write a byte"
        );
        let child_manifest = idx.manifest(&child).unwrap();
        assert_eq!(
            live_ids(&dir, &child, &child_manifest),
            live_ids(&dir, &parent, &parent_manifest)
        );
        // Publishing the untouched branch keeps the inherited bitmap.
        let republished = publish(&idx, &child);
        let vector = republished.deletion_vectors.values().next().unwrap();
        assert_eq!(vector.namespace.as_ref(), Some(&parent));
        assert!(!dir.join(&child.0).exists());

        // Write, delete from an inherited segment, upsert an inherited doc.
        idx.index_documents(child.clone(), vec![doc("d5", "five")])
            .unwrap();
        idx.flush_namespace(&child).unwrap();
        let filter: FilterClause = serde_json::from_str(r#"{"term": {"id": "d1"}}"#).unwrap();
        let m = idx.manifest(&child).unwrap();
        assert_eq!(idx.delete_by_query(&child, &m, &filter).unwrap(), 1);
        idx.replace_documents(child.clone(), vec![doc("d3", "THREE")])
            .unwrap();
        idx.flush_namespace(&child).unwrap();
        let published_child = publish(&idx, &child);
        for (segment, vector) in &published_child.deletion_vectors {
            if !vector.is_inherited(&child) {
                let path = vector.path(&child, segment).unwrap();
                assert!(path.starts_with("t/test/"), "{path}");
            }
        }
        for entry in &published_child.segments {
            let home = published_child.segment_home(&child, &entry.segment_id);
            assert!(
                home == &parent || entry.segment_id.0.starts_with("t_test-"),
                "{entry:?} in {home:?}"
            );
        }

        // Full compaction merges inherited and own segments into the
        // branch's prefix.
        let result = idx
            .compact_namespace_with_options(&child, CompactOptions::full())
            .unwrap();
        assert!(result.merged);
        let compacted = publish(&idx, &child);
        assert_eq!(compacted.segments.len(), 1);
        assert!(!compacted.is_inherited_segment(&child, &compacted.segments[0].segment_id));
        assert!(
            compacted.branch.as_ref().unwrap().segment_homes.is_empty(),
            "homes of compacted-away segments are pruned"
        );
        let expected_child = vec![
            ("d3".to_string(), "THREE".to_string()),
            ("d4".to_string(), "four".to_string()),
            ("d5".to_string(), "five".to_string()),
        ];
        assert_eq!(
            live_ids(&dir, &child, &idx.manifest(&child).unwrap()),
            expected_child
        );

        // The parent: same bytes, same manifest, same documents.
        assert_eq!(tree_bytes(&dir.join(&parent.0)), parent_files);
        assert!(idx
            .manifest(&parent)
            .unwrap()
            .same_contents(&parent_manifest));
        assert_eq!(
            live_ids(&dir, &parent, &idx.manifest(&parent).unwrap()),
            vec![
                ("d1".to_string(), "one".to_string()),
                ("d3".to_string(), "three".to_string()),
                ("d4".to_string(), "four".to_string()),
            ]
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// #347: the purge reads a namespace under the writer's locks.
    #[test]
    fn while_quiesced_reports_unknown_published_and_unpublished_namespaces() {
        let dir = std::env::temp_dir().join(format!("kosha-quiesced-{}", uuid::Uuid::new_v4()));
        let idx = Indexer::new(dir.clone());
        let ns = NamespaceId("t/quiesced".into());
        assert!(idx.while_quiesced(&ns, |local| local.is_none()));
        // Asking does not make the namespace known.
        assert!(idx.manifest_version(&ns).is_none());
        assert!(!idx.namespaces().contains(&ns));

        idx.restore_manifest(ns.clone(), Manifest::empty(4));
        let local = idx.while_quiesced(&ns, |local| local).unwrap();
        assert_eq!(local.manifest.version, 4);
        assert!(!local.unpublished, "a followed manifest is published");

        let doc = Document {
            id: DocumentId("a".into()),
            fields: vec![Field::text("text", "hello")],
        };
        idx.index_documents(ns.clone(), vec![doc]).unwrap();
        assert!(
            idx.while_quiesced(&ns, |local| local).unwrap().unpublished,
            "a buffered write"
        );
        idx.flush_namespace(&ns).unwrap();
        let local = idx.while_quiesced(&ns, |local| local).unwrap();
        assert!(local.unpublished, "a flushed, unpublished segment");
        assert_eq!(local.manifest.segments.len(), 1);
        publish(&idx, &ns);
        assert!(!idx.while_quiesced(&ns, |local| local).unwrap().unpublished);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn drop_namespace_refuses_unpublished_writes_and_forgets_published_ones() {
        let dir = std::env::temp_dir().join(format!("kosha-drop-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("t/branch".into());
        let idx = Indexer::new(dir.clone());
        let doc = Document {
            id: DocumentId("a".into()),
            fields: vec![Field::text("text", "hello")],
        };
        idx.index_documents(ns.clone(), vec![doc.clone()]).unwrap();
        let mut ran = false;
        let refused = idx.drop_branch_namespace(&ns, || {
            ran = true;
            Ok(())
        });
        assert!(matches!(refused, Err(KoshaError::InvalidQuery(_))));
        assert!(!ran, "nothing is removed while writes are unpublished");
        idx.flush_namespace(&ns).unwrap();
        publish(&idx, &ns);
        // A failing removal leaves the namespace as it was.
        assert!(idx
            .drop_branch_namespace(&ns, || Err(KoshaError::ControlPlane("down".into())))
            .is_err());
        assert!(idx.manifest(&ns).is_some());
        idx.drop_branch_namespace(&ns, || Ok(())).unwrap();
        assert!(idx.manifest(&ns).is_none());
        assert!(!idx.namespaces().contains(&ns));
        // A restart has nothing to replay: the WAL was cleared on publish.
        drop(idx);
        let restarted = Indexer::new(dir.clone());
        assert_eq!(restarted.pending_doc_count(&ns), 0);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn dropped_namespace_loses_its_buffer_and_wal_but_not_its_neighbours() {
        let dir = std::env::temp_dir().join(format!("kosha-drop-ns-{}", uuid::Uuid::new_v4()));
        let gone = NamespaceId("t/gone".into());
        let kept = NamespaceId("t/kept".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", "hello")],
        };
        let idx = Indexer::new(dir.clone());
        idx.index_documents(gone.clone(), vec![doc("a")]).unwrap();
        idx.flush_namespace(&gone).unwrap();
        idx.index_documents(gone.clone(), vec![doc("b")]).unwrap();
        idx.index_documents(kept.clone(), vec![doc("c")]).unwrap();
        assert_eq!(idx.pending_doc_count(&gone), 1);
        let published = idx.manifest(&gone).unwrap().version;

        assert_eq!(idx.drop_namespace(&gone, published + 1, || {}).unwrap(), 0);
        assert!(
            idx.manifest(&gone).is_none(),
            "a dropped namespace is unknown"
        );
        assert_eq!(idx.pending_doc_count(&gone), 0);
        assert!(!idx.namespaces().contains(&gone));
        assert_eq!(idx.pending_doc_count(&kept), 1);

        // A restart replays only the surviving namespace's WAL.
        drop(idx);
        let restart = Indexer::new(dir.clone());
        assert!(
            restart.manifest(&gone).is_none(),
            "WAL must not resurrect it"
        );
        // (Counted once buffered and once as a record awaiting replay.)
        assert!(
            restart.pending_doc_count(&kept) > 0,
            "other WAL records survive"
        );
        assert_eq!(restart.pending_doc_count(&gone), 0);
        drop(restart);

        // Writing again starts a new, empty incarnation above the old
        // versions.
        let idx = Indexer::new(dir.clone());
        idx.drop_namespace(&gone, published + 1, || {}).unwrap();
        idx.index_documents(gone.clone(), vec![doc("d")]).unwrap();
        idx.flush_namespace(&gone).unwrap();
        let manifest = idx.manifest(&gone).unwrap();
        assert_eq!(manifest.version, published + 2);
        let (expected, _) = idx.publication_snapshot(&gone).unwrap();
        assert_eq!(expected, published + 1);
        let live = live_records(&dir, &gone, &manifest);
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].doc_id.0, "d");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// #347: retrying a deleted namespace's cleanup must never touch a new
    /// incarnation that was written in the meantime.
    #[test]
    fn discard_if_untouched_runs_only_while_nothing_was_written_since_the_drop() {
        let dir = std::env::temp_dir().join(format!("kosha-discard-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("t/gone".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", "hello")],
        };
        let idx = Indexer::new(dir.clone());
        idx.index_documents(ns.clone(), vec![doc("a")]).unwrap();
        idx.flush_namespace(&ns).unwrap();
        let published = idx.manifest(&ns).unwrap().version;

        // Live namespace: refused, the callback never runs.
        let mut ran = 0;
        assert_eq!(idx.discard_if_untouched(&ns, || ran += 1).unwrap(), None);
        assert_eq!(ran, 0);
        assert!(idx.manifest(&ns).is_some());

        // Dropped and not written since: the retry goes through, twice.
        idx.drop_namespace(&ns, published + 1, || {}).unwrap();
        assert_eq!(idx.discard_if_untouched(&ns, || ran += 1).unwrap(), Some(0));
        assert_eq!(idx.discard_if_untouched(&ns, || ran += 1).unwrap(), Some(0));
        assert_eq!(ran, 2);
        assert!(idx.manifest(&ns).is_none());

        // A buffered write to the new incarnation: refused, and the write
        // survives, in memory and in the WAL.
        idx.index_documents(ns.clone(), vec![doc("b")]).unwrap();
        assert_eq!(idx.discard_if_untouched(&ns, || ran += 1).unwrap(), None);
        assert_eq!(ran, 2);
        assert_eq!(idx.pending_doc_count(&ns), 1);
        drop(idx);
        let restarted = Indexer::new(dir.clone());
        assert!(restarted.pending_doc_count(&ns) > 0, "WAL record kept");
        // Recovered records count as written too.
        assert_eq!(
            restarted.discard_if_untouched(&ns, || ran += 1).unwrap(),
            None
        );
        assert_eq!(ran, 2);
        drop(restarted);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn upsert_racing_a_flush_does_not_leave_two_live_versions() {
        let dir = std::env::temp_dir().join(format!("kosha-upsert-flush-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("ns".into());
        let idx = Arc::new(Indexer::new(dir.clone()).with_max_concurrent_flush_writers(1));
        let doc = |value: &str| Document {
            id: DocumentId("same".into()),
            fields: vec![Field::text("text", value)],
        };
        idx.index_documents(ns.clone(), vec![doc("old")]).unwrap();
        let handle = idx.ns_handle(&ns);
        let permit = handle.writer_slots.acquire();
        std::thread::scope(|scope| {
            let flush = scope.spawn(|| idx.flush_namespace(&ns).unwrap());
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while handle.state.lock().unwrap().flushing_ids.is_empty() {
                assert!(std::time::Instant::now() < deadline);
                std::thread::yield_now();
            }
            let replacement =
                scope.spawn(|| idx.index_documents(ns.clone(), vec![doc("new")]).unwrap());
            drop(permit);
            flush.join().unwrap();
            replacement.join().unwrap();
        });
        idx.flush_namespace(&ns).unwrap();
        let live = live_records(&dir, &ns, &idx.manifest(&ns).unwrap());
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].fields[0].value, "new");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn upsert_is_atomic_without_state_lock_io_and_preserves_buffer_checkpoint() {
        let dir =
            std::env::temp_dir().join(format!("kosha-upsert-atomic-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        let doc = |id: &str, value: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", value)],
        };
        idx.index_documents(
            ns.clone(),
            vec![doc("old", "first"), doc("untouched", "keep")],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let committed = idx.manifest(&ns).unwrap();
        idx.acknowledge_manifest(&ns, &committed).unwrap();
        let old_path = dir
            .join(&ns.0)
            .join(&committed.segments[0].segment_id.0)
            .join("doc_store.bin");
        let old_bytes = std::fs::read(&old_path).unwrap();
        idx.index_documents(ns.clone(), vec![doc("pending", "buffered")])
            .unwrap();
        idx.upsert_documents_with_hook(ns.clone(), vec![doc("old", "new")], false, || {
            let handle = idx.ns_handle(&ns);
            let state = handle
                .state
                .try_lock()
                .expect("disk I/O must not hold namespace state");
            assert_eq!(state.manifest.version, committed.version);
            assert!(state.tombstones.is_empty());
        })
        .unwrap();
        let manifest = idx.manifest(&ns).unwrap();
        assert_eq!(manifest.segments.len(), 2);
        assert_eq!(manifest.segments[1].doc_count, 1);
        assert_eq!(std::fs::read(old_path).unwrap(), old_bytes);
        assert_eq!(
            manifest.wal_checkpoint, committed.wal_checkpoint,
            "pending buffer is not covered by the upsert publication"
        );
        idx.acknowledge_manifest(&ns, &manifest).unwrap();
        let restart = Indexer::new(dir.clone());
        restart.restore_manifest(ns.clone(), manifest);
        restart.flush_namespace(&ns).unwrap();
        let records = live_records(&dir, &ns, &restart.manifest(&ns).unwrap());
        assert_eq!(records.len(), 3);
        assert!(records.iter().any(|r| r.doc_id.0 == "pending"));
        assert_eq!(
            records.iter().find(|r| r.doc_id.0 == "old").unwrap().fields[0].value,
            "new"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn independent_writers_never_reuse_segment_object_keys() {
        let base_guard = tempfile::Builder::new()
            .prefix("kosha-independent-writer-ids-")
            .tempdir()
            .unwrap();
        let base = base_guard.path().to_path_buf();
        let ns = NamespaceId("ns".into());
        let mut ids = HashSet::new();
        for writer in ["a", "b"] {
            let idx = Indexer::new(base.join(writer));
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(writer.into()),
                    fields: vec![Field::text("text", writer)],
                }],
            )
            .unwrap();
            idx.flush_namespace(&ns).unwrap();
            assert!(
                ids.insert(idx.manifest(&ns).unwrap().segments[0].segment_id.clone()),
                "independent writers must not overwrite the same S3 keys"
            );
        }
        std::fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn regression_delete_survives_manifest_restore_and_covers_buffer() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-regression-delete-durable-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let idx = Indexer::new(dir.clone());
        let ns = NamespaceId("ns".into());
        for id in ["flushed", "buffered"] {
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(id.into()),
                    fields: vec![Field::keyword("status", "remove")],
                }],
            )
            .unwrap();
            if id == "flushed" {
                idx.flush_namespace(&ns).unwrap();
            }
        }
        let before = idx.manifest(&ns).unwrap();
        let filter = FilterClause::Term {
            term: HashMap::from([("status".into(), "remove".into())]),
        };
        let deleted = idx.delete_by_query(&ns, &before, &filter).unwrap();
        assert_eq!(deleted, 2, "deletion must include buffered documents");
        let published = idx.manifest(&ns).unwrap();
        assert!(published.version > before.version);
        let restored = Indexer::new(dir.clone());
        restored.restore_manifest(ns.clone(), published);
        assert!(restored
            .existing_ids(
                &ns,
                &[DocumentId("flushed".into()), DocumentId("buffered".into())]
            )
            .unwrap()
            .is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn delete_before_publication_survives_crash_and_later_reinsert() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-delete-wal-recovery-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("ns".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::keyword("status", "remove")],
        };
        let idx = Indexer::new(dir.clone());
        idx.index_documents(ns.clone(), vec![doc("published")])
            .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let committed = idx.manifest(&ns).unwrap();
        idx.acknowledge_manifest(&ns, &committed).unwrap();
        idx.index_documents(ns.clone(), vec![doc("buffered")])
            .unwrap();
        let filter = FilterClause::Term {
            term: HashMap::from([("status".into(), "remove".into())]),
        };
        assert_eq!(idx.delete_by_query(&ns, &committed, &filter).unwrap(), 2);
        drop(idx); // no publication of the delete
        let restart = Indexer::new(dir.clone());
        restart.restore_manifest(ns.clone(), committed);
        restart.flush_namespace(&ns).unwrap();
        assert!(restart
            .existing_ids(
                &ns,
                &[
                    DocumentId("published".into()),
                    DocumentId("buffered".into())
                ]
            )
            .unwrap()
            .is_empty());
        restart
            .index_documents(ns.clone(), vec![doc("buffered")])
            .unwrap();
        restart.flush_namespace(&ns).unwrap();
        assert!(restart
            .existing_ids(&ns, &[DocumentId("buffered".into())])
            .unwrap()
            .contains(&DocumentId("buffered".into())));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Times one materialized upsert (`KOSHA_BUFFERED_UPSERTS` off, the
    /// ingest default) of an id already flushed into a namespace of
    /// `KOSHA_BENCH_IDS` ids: what each re-sent document costs the write
    /// path, measured as prod's conditional writes are. Run with
    /// `cargo test --release -p kosha-write --lib -- --ignored
    /// upsert_cost_by_namespace_size --nocapture`.
    #[test]
    #[ignore = "benchmark: prints timings"]
    fn upsert_cost_by_namespace_size() {
        let n: usize = std::env::var("KOSHA_BENCH_IDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1_000_000);
        let dir = std::env::temp_dir().join(format!("kosha-upsert-bench-{}", uuid::Uuid::new_v4()));
        let idx = Indexer::new(dir.clone()).with_flush_threshold(usize::MAX);
        let ns = NamespaceId("ns".into());
        let doc = |i: usize| Document {
            id: DocumentId(format!("chunk-{i:032x}")),
            fields: vec![Field::text("text", "w")],
        };
        for start in (0..n).step_by(100_000) {
            idx.index_documents(
                ns.clone(),
                (start..(start + 100_000).min(n)).map(doc).collect(),
            )
            .unwrap();
        }
        idx.flush_namespace(&ns).unwrap();
        let mut took = Vec::new();
        for round in 0..7 {
            let started = Instant::now();
            idx.index_documents(ns.clone(), vec![doc(round * 7)])
                .unwrap();
            took.push(started.elapsed());
        }
        took.sort();
        eprintln!(
            "upsert of 1 flushed id in a namespace of {n} ids: median {:?}, min {:?}, max {:?}",
            took[3], took[0], took[6]
        );
        drop(idx);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// `known_vector_dims` skips parsing a buffered vector whose key is
    /// already found by its shape alone: that is only sound if a value
    /// parses to a `Flat` only when shaped flat and to a `Bag` /
    /// `RaggedBag` only when shaped as a bag.
    #[test]
    fn vector_shape_agrees_with_parsed_dimension() {
        for value in [
            "[1,2,3]",
            " [ 1.5 , 2 ]",
            "\n[\t[1,2],[3,4]]",
            "[[1,2],[3]]",
            "[[]]",
            "[]",
            "[ ]",
            "[1,[2]]",
            "[[1],2]",
            "[\u{a0}[1]]",
            "\u{a0}[1]",
            "1",
            "",
            "[",
            "[[",
            "[null]",
            "[\"a\"]",
        ] {
            let parsed = vector_value_dim(value);
            let shape = vector_value_is_bag(value);
            match parsed {
                Some(VectorValueDim::Flat(_)) => assert_eq!(shape, Some(false), "{value:?}"),
                Some(VectorValueDim::Bag(_) | VectorValueDim::RaggedBag) => {
                    assert_eq!(shape, Some(true), "{value:?}")
                }
                None => {}
            }
        }
    }

    #[test]
    fn known_vector_dims_reads_the_buffer_first_copy_wins() {
        let dir = std::env::temp_dir().join(format!("kosha-dims-{}", uuid::Uuid::new_v4()));
        let idx = Indexer::new(dir.clone()).with_flush_threshold(usize::MAX);
        let ns = NamespaceId("ns".into());
        let doc = |id: &str, fields: Vec<Field>| Document {
            id: DocumentId(id.into()),
            fields,
        };
        idx.index_documents(
            ns.clone(),
            vec![
                doc("a", vec![Field::vector("emb", vec![1.0, 2.0, 3.0])]),
                doc("b", vec![Field::vector("other", vec![1.0, 2.0])]),
            ],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let tokens = Field {
            name: "tok".into(),
            field_type: kosha_core::FieldType::Vector,
            value: "[[1,2],[3,4]]".into(),
        };
        idx.index_documents(
            ns.clone(),
            vec![
                doc("c", vec![tokens, Field::vector("late", vec![1.0])]),
                doc("d", vec![Field::vector("emb", vec![1.0, 2.0, 3.0])]),
            ],
        )
        .unwrap();
        let handle = idx.ns_handle(&ns);
        let (dims, unread) = idx.known_vector_dims(&ns, &handle);
        assert_eq!(unread, 0);
        let mut dims: Vec<_> = dims.into_iter().collect();
        dims.sort();
        assert_eq!(
            dims,
            vec![
                (("emb".to_string(), false), 3),
                (("late".to_string(), false), 1),
                (("other".to_string(), false), 2),
                (("tok".to_string(), true), 2),
            ]
        );
        drop(idx);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Per-write time and the longest state-lock hold a reader sees for
    /// segment-building writes (a materialized upsert and a partial
    /// replacement of 100 flushed ids each), in a namespace of
    /// `KOSHA_BENCH_IDS` flushed ids with `KOSHA_BENCH_BUFFER` ~1 KiB
    /// documents in the write buffer. Run with `cargo test --release -p
    /// kosha-write --lib -- --ignored write_cost_by_buffer_and_ids
    /// --nocapture`.
    #[test]
    #[ignore = "benchmark: prints timings"]
    fn write_cost_by_buffer_and_ids() {
        let env = |name: &str, default: usize| {
            std::env::var(name)
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(default)
        };
        let (n, buffered) = (
            env("KOSHA_BENCH_IDS", 1_000_000),
            env("KOSHA_BENCH_BUFFER", 1_000),
        );
        let dir = std::env::temp_dir().join(format!("kosha-write-bench-{}", uuid::Uuid::new_v4()));
        let idx = Arc::new(Indexer::new(dir.clone()).with_flush_threshold(usize::MAX));
        let ns = NamespaceId("ns".into());
        let doc = |i: usize| Document {
            id: DocumentId(format!("chunk-{i:032x}")),
            fields: vec![Field::text("text", "w"), Field::keyword("grp", "a")],
        };
        for start in (0..n).step_by(100_000) {
            idx.index_documents(
                ns.clone(),
                (start..(start + 100_000).min(n)).map(doc).collect(),
            )
            .unwrap();
        }
        idx.flush_namespace(&ns).unwrap();
        for start in (0..buffered).step_by(10_000) {
            idx.index_documents(
                ns.clone(),
                (start..(start + 10_000).min(buffered))
                    .map(|i| Document {
                        id: DocumentId(format!("buffered-{i:010}")),
                        fields: vec![Field::text("text", "x".repeat(1000))],
                    })
                    .collect(),
            )
            .unwrap();
        }
        // Warm the id index and the per-namespace caches.
        idx.index_documents(ns.clone(), vec![doc(n - 1)]).unwrap();
        let handle = idx.ns_handle(&ns);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let longest = Arc::new(Mutex::new(Duration::ZERO));
        let prober = {
            let (handle, stop, longest) = (handle.clone(), stop.clone(), longest.clone());
            std::thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let started = Instant::now();
                    drop(handle.state.lock().unwrap());
                    let waited = started.elapsed();
                    let mut l = longest.lock().unwrap();
                    *l = (*l).max(waited);
                    drop(l);
                    std::thread::sleep(Duration::from_micros(200));
                }
            })
        };
        let mut report = Vec::new();
        for op in ["upsert", "replace"] {
            let (mut took, mut held) = (Vec::new(), Vec::new());
            for round in 0..7 {
                let ids = (0..100).map(|k| (round * 100 + k) * 7 % (n - 1));
                *longest.lock().unwrap() = Duration::ZERO;
                let started = Instant::now();
                if op == "upsert" {
                    idx.index_documents(ns.clone(), ids.map(doc).collect())
                        .unwrap();
                } else {
                    let items = ids
                        .map(|i| {
                            let mut d = doc(i);
                            d.fields = vec![Field::keyword("grp", "b")];
                            (d, Vec::new())
                        })
                        .collect();
                    idx.replace_documents_with_options(ns.clone(), items, false)
                        .unwrap();
                }
                took.push(started.elapsed());
                held.push(*longest.lock().unwrap());
            }
            took.sort();
            held.sort();
            report.push(format!(
                "{op} of 100 flushed ids, {n} ids, {buffered} buffered: write median {:?} \
                 (min {:?}, max {:?}); longest reader wait on state median {:?} (max {:?})",
                took[3], took[0], took[6], held[3], held[6]
            ));
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        prober.join().unwrap();
        for line in report {
            eprintln!("BENCH {line}");
        }
        drop(handle);
        drop(idx);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn read_snapshot_covers_buffered_and_materialized_upserts_after_restart() {
        for buffered in [false, true] {
            let dir = std::env::temp_dir()
                .join(format!("kosha-snapshot-upsert-{}", uuid::Uuid::new_v4()));
            let ns = NamespaceId("ns".into());
            let doc = |text: &str| Document {
                id: DocumentId("a".into()),
                fields: vec![Field::text("text", text)],
            };
            let idx = Indexer::new(dir.clone()).with_buffered_upserts(buffered);
            idx.index_documents(ns.clone(), vec![doc("before")])
                .unwrap();
            idx.flush_namespace(&ns).unwrap();
            let before = idx.read_token(&ns).unwrap();
            idx.index_documents(ns.clone(), vec![doc("after")]).unwrap();
            let after = idx.read_token(&ns).unwrap();
            assert!(after.wal_sequence > before.wal_sequence);
            let tail = idx.unindexed_tail(&ns, None, None).unwrap().unwrap();
            assert!(tail.wal_frontier.unwrap()[&after.wal_origin] >= after.wal_sequence);
            idx.flush_namespace(&ns).unwrap();
            let manifest = idx.manifest(&ns).unwrap();
            idx.acknowledge_manifest(&ns, &manifest).unwrap();
            drop(idx);
            let restarted = Indexer::new(dir.clone());
            restarted.restore_manifest(ns.clone(), manifest);
            let current = restarted.manifest(&ns).unwrap();
            assert!(
                kosha_core::snapshot::ReadSnapshot::from_manifest(ns.clone(), &current)
                    .covers(&after)
            );
            assert_eq!(live_records(&dir, &ns, &current).len(), 1);
            drop(restarted);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn read_snapshot_does_not_relabel_replay_or_inflight_sequences() {
        let dir = std::env::temp_dir().join(format!("kosha-snapshot-{}", uuid::Uuid::new_v4()));
        let idx = Indexer::new(dir.clone()).with_flush_threshold(100);
        let ns = NamespaceId("ns".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", "hello")],
        };
        idx.index_wal_records(
            &ns,
            "previous-writer",
            vec![(
                100,
                kosha_core::WalRecord::new(ns.clone(), vec![doc("old")]),
            )],
        )
        .unwrap();
        idx.index_documents(ns.clone(), vec![doc("new")]).unwrap();
        let token = idx.read_token(&ns).unwrap();
        assert!(token.wal_sequence > 0 && token.wal_sequence < 100);
        let handle = idx.ns_handle(&ns);
        {
            let mut state = handle.state.lock().unwrap();
            state.wal_sequence = 1000;
            state.inflight.insert(1000);
        }
        let tail = idx.unindexed_tail(&ns, None, None).unwrap().unwrap();
        assert_eq!(
            tail.wal_frontier.as_ref().unwrap()[&token.wal_origin],
            token.wal_sequence
        );
        assert_eq!(tail.wal_frontier.as_ref().unwrap()["previous-writer"], 100);
        assert_eq!(idx.read_token(&ns).unwrap(), token);
        handle.state.lock().unwrap().inflight.clear();
        idx.flush_namespace(&ns).unwrap();
        let manifest = idx.manifest(&ns).unwrap();
        assert!(
            kosha_core::snapshot::ReadSnapshot::from_manifest(ns.clone(), &manifest).covers(&token)
        );
        idx.drop_namespace(&ns, manifest.version + 1, || {})
            .unwrap();
        assert!(idx.read_token(&ns).is_none());
        drop(idx);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// #255: the unindexed tail is the buffer, relative to the local
    /// manifest version, with a fingerprint that changes with it.
    #[test]
    fn unindexed_tail_follows_buffer_and_flushes() {
        let dir = std::env::temp_dir().join(format!("kosha-tail-buffer-{}", uuid::Uuid::new_v4()));
        let idx = Indexer::new(dir.clone()).with_flush_threshold(100);
        let ns = NamespaceId("ns".into());
        let doc = |id: &str, text: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", text)],
        };
        assert!(idx.unindexed_tail(&ns, None, None).unwrap().is_none());
        idx.index_documents(ns.clone(), vec![doc("a", "one"), doc("b", "two")])
            .unwrap();
        idx.index_documents(ns.clone(), vec![doc("a", "three")])
            .unwrap();
        let tail = idx.unindexed_tail(&ns, None, None).unwrap().unwrap();
        assert_eq!(tail.manifest_version, 0);
        let ids: Vec<_> = tail.documents.iter().map(|d| d.id.0.as_str()).collect();
        assert_eq!(ids, ["b", "a"], "newest version of each id, oldest first");
        assert_eq!(tail.documents[1].fields[0].value, "three");
        assert!(tail.masked.is_empty() && tail.deleted_ids.is_empty());
        assert_eq!(idx.unindexed_usage(&ns).0, 2);
        assert!(idx.unindexed_usage(&ns).1 > 0);

        // Same state: the caller's copy is still current.
        let same = idx
            .unindexed_tail(&ns, Some(0), Some(&tail.fingerprint))
            .unwrap()
            .unwrap();
        assert!(same.not_modified && same.documents.is_empty());
        // Another manifest version: only a stale marker.
        let stale = idx.unindexed_tail(&ns, Some(7), None).unwrap().unwrap();
        assert!(stale.stale && stale.documents.is_empty());
        assert_eq!(stale.manifest_version, 0);

        idx.index_documents(ns.clone(), vec![doc("c", "four")])
            .unwrap();
        let grown = idx.unindexed_tail(&ns, None, None).unwrap().unwrap();
        assert_ne!(grown.fingerprint, tail.fingerprint);
        assert_eq!(grown.documents.len(), 3);

        idx.flush_namespace(&ns).unwrap();
        let flushed = idx.unindexed_tail(&ns, None, None).unwrap().unwrap();
        assert!(flushed.is_empty());
        assert_eq!(flushed.manifest_version, idx.manifest_version(&ns).unwrap());
        assert_eq!(idx.unindexed_usage(&ns), (0, 0));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A reader on another pod holds only stored manifests: a local version
    /// the writer has not published is answered `stale` there even when the
    /// numbers match (an indexer may have published a different manifest
    /// under it), while the same-process reader still gets the tail.
    #[test]
    fn published_unindexed_tail_refuses_an_unpublished_local_version() {
        let dir =
            std::env::temp_dir().join(format!("kosha-tail-published-{}", uuid::Uuid::new_v4()));
        let idx = Indexer::new(dir.clone()).with_flush_threshold(100);
        let ns = NamespaceId("ns".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", "words")],
        };
        idx.index_documents(ns.clone(), vec![doc("a")]).unwrap();
        idx.flush_namespace(&ns).unwrap();
        idx.index_documents(ns.clone(), vec![doc("b")]).unwrap();
        let local = idx.manifest_version(&ns).unwrap();
        assert_ne!(Some(local), idx.published_version(&ns));

        let own = idx.unindexed_tail(&ns, Some(local), None).unwrap().unwrap();
        assert!(!own.stale && own.documents.len() == 1);
        assert_eq!(own.base_published, Some(false));
        let remote = idx
            .published_unindexed_tail(&ns, Some(local), None)
            .unwrap()
            .unwrap();
        assert!(remote.stale && remote.documents.is_empty() && remote.masked.is_empty());
        assert_eq!(remote.base_published, Some(false));
        assert_eq!(remote.manifest_version, local);
        // A fingerprint the reader holds does not get past the check.
        let known = idx
            .published_unindexed_tail(&ns, Some(local), Some(&own.fingerprint))
            .unwrap()
            .unwrap();
        assert!(known.stale && !known.not_modified);

        let (_, manifest) = idx.prepare_publication(&ns).unwrap().unwrap();
        idx.acknowledge_manifest(&ns, &manifest).unwrap();
        assert_eq!(idx.published_version(&ns), Some(local));
        let remote = idx
            .published_unindexed_tail(&ns, Some(local), None)
            .unwrap()
            .unwrap();
        assert!(!remote.stale);
        assert_eq!(remote.base_published, Some(true));
        let ids: Vec<_> = remote.documents.iter().map(|d| d.id.0.as_str()).collect();
        assert_eq!(ids, ["b"]);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The wire field is additive: a tail from an older writer (no
    /// `base_published`) parses as `None`, and `None` is not serialized.
    #[test]
    fn unindexed_tail_base_published_is_optional_on_the_wire() {
        let old: UnindexedTail =
            serde_json::from_str(r#"{"manifest_version":3,"fingerprint":"f"}"#).unwrap();
        assert_eq!(old.base_published, None);
        assert!(!serde_json::to_string(&old)
            .unwrap()
            .contains("base_published"));
        let new = UnindexedTail {
            base_published: Some(false),
            stale: true,
            ..UnindexedTail::default()
        };
        let json = serde_json::to_string(&new).unwrap();
        assert!(json.contains(r#""base_published":false"#), "{json}");
    }

    #[test]
    fn unindexed_usage_tracks_exact_bytes_across_upserts_and_flushes() {
        let dir = std::env::temp_dir().join(format!("kosha-unindexed-o1-{}", uuid::Uuid::new_v4()));
        let idx = Indexer::new(dir.clone()).with_flush_threshold(100);
        let ns = NamespaceId("ns".into());
        let doc = |id: &str, text: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", text)],
        };
        let d1 = doc("a", "short");
        let d2 = doc("b", "medium-sized-payload");
        let d1_v2 = doc("a", "much-longer-replacement-payload-for-a");
        let d3 = doc("c", "third-doc");

        idx.index_documents(ns.clone(), vec![d1.clone(), d2.clone()])
            .unwrap();
        let expected_1 = approx_document_bytes(&d1) + approx_document_bytes(&d2);
        assert_eq!(idx.unindexed_usage(&ns), (2, expected_1));
        assert_eq!(idx.pending_storage_bytes(&ns), expected_1);

        // Overwriting an already-buffered doc replaces its bytes cleanly.
        idx.index_documents(ns.clone(), vec![d1_v2.clone(), d3.clone()])
            .unwrap();
        let expected_2 =
            approx_document_bytes(&d2) + approx_document_bytes(&d1_v2) + approx_document_bytes(&d3);
        assert_eq!(idx.unindexed_usage(&ns), (3, expected_2));
        assert_eq!(idx.pending_storage_bytes(&ns), expected_2);

        idx.flush_namespace(&ns).unwrap();
        assert_eq!(idx.unindexed_usage(&ns), (0, 0));
        assert_eq!(idx.pending_storage_bytes(&ns), 0);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// #255: WAL-recovered writes awaiting replay are in the tail, with
    /// masks for the indexed copies they replace or delete.
    #[test]
    fn unindexed_tail_masks_replayed_upserts_and_deletes() {
        let dir = std::env::temp_dir().join(format!("kosha-tail-replay-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("ns".into());
        let doc = |id: &str, text: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![
                Field::text("text", text),
                Field::keyword("status", "remove"),
            ],
        };
        let idx = Indexer::new(dir.clone());
        idx.index_documents(ns.clone(), vec![doc("same", "old"), doc("gone", "x")])
            .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let committed = idx.manifest(&ns).unwrap();
        idx.acknowledge_manifest(&ns, &committed).unwrap();
        // Crash after WAL appends that never reached a segment.
        idx.wal.append(&ns, &[doc("same", "new")]).unwrap();
        idx.wal
            .append_delete(&ns, vec![DocumentId("gone".into())])
            .unwrap();
        drop(idx);
        let restart = Indexer::new(dir.clone());
        restart.restore_manifest(ns.clone(), committed.clone());
        let tail = restart.unindexed_tail(&ns, None, None).unwrap().unwrap();
        assert_eq!(tail.manifest_version, committed.version);
        assert_eq!(tail.documents.len(), 1);
        assert_eq!(tail.documents[0].fields[0].value, "new");
        assert_eq!(tail.deleted_ids, vec![DocumentId("gone".into())]);
        let segment = &committed.segments[0].segment_id;
        assert_eq!(tail.masked.get(segment), Some(&vec![0, 1]));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn regression_recovered_upsert_replaces_committed_version() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-regression-replay-upsert-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let idx = Indexer::new(dir.clone());
        let ns = NamespaceId("ns".into());
        let doc = |text: &str| Document {
            id: DocumentId("same".into()),
            fields: vec![Field::text("text", text)],
        };
        idx.index_documents(ns.clone(), vec![doc("old")]).unwrap();
        idx.flush_namespace(&ns).unwrap();
        let committed = idx.manifest(&ns).unwrap();
        idx.acknowledge_manifest(&ns, &committed).unwrap();
        // Crash after a new upsert's WAL append, before its segment commit.
        idx.wal.append(&ns, &[doc("new")]).unwrap();
        let restart = Indexer::new(dir.clone());
        restart.restore_manifest(ns.clone(), committed);
        restart.flush_namespace(&ns).unwrap();
        let manifest = restart.manifest(&ns).unwrap();
        let records = live_records(&dir, &ns, &manifest);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].fields[0].value, "new");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// #241: persisted manifests carry no footers. A reader that installs a
    /// newer version must keep the footers it already parsed for segments
    /// that version still lists (zero footer I/O on refresh), and the search
    /// path can cache footers it hydrated for new segments.
    #[test]
    fn restore_manifest_carries_parsed_footers_across_versions() {
        let dir = std::env::temp_dir().join(format!("kosha-footer-carry-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let writer = Indexer::new(dir.join("writer"));
        let ns = NamespaceId("a".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", id)],
        };
        writer
            .index_documents(ns.clone(), vec![doc("one")])
            .unwrap();
        writer.flush_namespace(&ns).unwrap();
        let v1 = writer.manifest(&ns).unwrap();
        let seg1 = v1.segments[0].segment_id.clone();
        assert!(
            v1.segment_footer(&seg1).is_some(),
            "writer keeps footers in memory"
        );

        // Round-trip through the persisted form, as a query pod sees it.
        let persisted = |m: &Manifest| -> Manifest {
            serde_json::from_str(&serde_json::to_string(m).unwrap()).unwrap()
        };
        let reader = Indexer::new(dir.join("reader"));
        reader.restore_manifest(ns.clone(), persisted(&v1));
        assert!(reader.manifest(&ns).unwrap().segment_footers.is_empty());

        // The search path hydrated footer.json and caches the parse.
        let footer = Arc::new(v1.segment_footer(&seg1).unwrap().clone());
        assert_eq!(reader.remember_segment_footers(&ns, [footer.clone()]), 1);
        assert_eq!(reader.remember_segment_footers(&ns, [footer.clone()]), 0);

        writer
            .index_documents(ns.clone(), vec![doc("two")])
            .unwrap();
        writer.flush_namespace(&ns).unwrap();
        let v2 = writer.manifest(&ns).unwrap();
        assert!(v2.version > v1.version);
        reader.restore_manifest(ns.clone(), persisted(&v2));
        let installed = reader.manifest(&ns).unwrap();
        assert_eq!(installed.version, v2.version);
        assert!(
            Arc::ptr_eq(&installed.segment_footers[&seg1], &footer),
            "surviving segment's parsed footer is reused, not re-read"
        );
        assert_eq!(
            installed.segment_footers.len(),
            1,
            "new segment not cached yet"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// #243: compaction reads every input doc through `iter_doc_records_raw`,
    /// which must hand sidecar vectors over, or the merged segment would
    /// lose them. The merged segment stores them in a sidecar again, and
    /// they are bit-identical (no JSON round trip since #242).
    #[test]
    fn compaction_preserves_sidecar_vectors() {
        let dir = std::env::temp_dir().join(format!("kosha-compact-docvec-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let idx = Indexer::new(dir.clone());
        let ns = NamespaceId("v".into());
        let vector = |i: usize| -> Vec<f32> { vec![i as f32 + 0.1, -(i as f32), 0.5, 1.0e-3] };
        for i in 0..3 {
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(format!("d{i}")),
                    fields: vec![
                        Field::text("text", format!("doc {i}")),
                        Field {
                            name: "emb".into(),
                            field_type: kosha_core::FieldType::Vector,
                            value: serde_json::to_string(&vector(i)).unwrap(),
                        },
                    ],
                }],
            )
            .unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        let before = idx.manifest(&ns).unwrap();
        assert_eq!(before.segments.len(), 3);
        assert!(before
            .segments
            .iter()
            .all(|e| before.segment_footer(&e.segment_id).unwrap().doc_vectors));

        let result = idx
            .compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        assert!(result.merged);
        let after = idx.manifest(&ns).unwrap();
        assert_eq!(after.segments.len(), 1);
        let seg_dir = dir.join(&ns.0).join(&after.segments[0].segment_id.0);
        let reader = kosha_segment::SegmentReader::open(seg_dir).unwrap();
        assert!(
            reader.footer().doc_vectors,
            "merged segment uses the sidecar"
        );
        let mut seen = 0;
        for record in reader.iter_doc_records() {
            let record = record.unwrap();
            let i: usize = record.doc_id.0[1..].parse().unwrap();
            let emb = record.fields.iter().find(|f| f.name == "emb").unwrap();
            let got: Vec<f32> = serde_json::from_str(&emb.value).unwrap();
            let bits = |v: &[f32]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
            assert_eq!(bits(&got), bits(&vector(i)), "doc {i}");
            seen += 1;
        }
        assert_eq!(seen, 3);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Research #388: a namespace mixing raw and compressed doc stores
    /// compacts into a compressed one (with `KOSHA_DOC_STORE_COMPRESSION`
    /// unset, a merge keeps its inputs' format), every record and sidecar
    /// vector survives bit-identical, and the output keeps vectors out of
    /// the doc store.
    #[test]
    fn compaction_of_mixed_doc_store_formats_keeps_compression() {
        if kosha_segment::DocStoreCompressionMode::from_env()
            != kosha_segment::DocStoreCompressionMode::Auto
        {
            eprintln!("skipped: KOSHA_DOC_STORE_COMPRESSION is set in this environment");
            return;
        }
        let dir = std::env::temp_dir().join(format!("kosha-compact-zstd-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let idx = Indexer::new(dir.clone());
        let ns = NamespaceId("z".into());
        let vector = |i: usize| -> Vec<f32> { vec![i as f32 + 0.25, -(i as f32), 0.5, 1.0e-3] };
        let text = |i: usize| format!("passage {i} about compressed document stores and zstd");
        for seg in 0..3 {
            let docs = (0..40)
                .map(|j| {
                    let i = seg * 40 + j;
                    Document {
                        id: DocumentId(format!("d{i}")),
                        fields: vec![
                            Field::text("text", text(i)),
                            Field {
                                name: "emb".into(),
                                field_type: kosha_core::FieldType::Vector,
                                value: serde_json::to_string(&vector(i)).unwrap(),
                            },
                        ],
                    }
                })
                .collect();
            idx.index_documents(ns.clone(), docs).unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        let before = idx.manifest(&ns).unwrap();
        assert_eq!(before.segments.len(), 3);

        // Rewrite the first segment in place with a compressed doc store:
        // same documents in the same order, so every other file agrees.
        let first = before.segments[0].segment_id.clone();
        let first_dir = dir.join(&ns.0).join(&first.0);
        let rebuilt = dir.join("rebuilt");
        {
            let reader = kosha_segment::SegmentReader::open(first_dir.clone()).unwrap();
            assert!(!reader.doc_store_compressed());
            let mut w = kosha_segment::SegmentWriter::new(first.clone(), rebuilt.clone())
                .with_doc_store_zstd(Some(kosha_segment::DocStoreZstdConfig::default()));
            for raw in reader.iter_doc_records_raw() {
                let raw = raw.unwrap();
                w.add_document_with_vectors(raw.record.doc_id, raw.record.fields, raw.vectors);
            }
            let footer = w.finalize(kosha_core::Bm25Params::default()).unwrap();
            assert!(footer.doc_store_compression.is_some());
        }
        for entry in std::fs::read_dir(&rebuilt).unwrap().flatten() {
            std::fs::copy(entry.path(), first_dir.join(entry.file_name())).unwrap();
        }
        let mixed: Vec<bool> = before
            .segments
            .iter()
            .map(|e| {
                kosha_segment::SegmentReader::open(dir.join(&ns.0).join(&e.segment_id.0))
                    .unwrap()
                    .doc_store_compressed()
            })
            .collect();
        assert_eq!(mixed, vec![true, false, false], "a mixed-format namespace");

        let result = idx
            .compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        assert!(result.merged);
        let after = idx.manifest(&ns).unwrap();
        assert_eq!(after.segments.len(), 1);
        let seg_dir = dir.join(&ns.0).join(&after.segments[0].segment_id.0);
        let reader = kosha_segment::SegmentReader::open(seg_dir).unwrap();
        assert!(reader.doc_store_compressed(), "compaction kept compression");
        assert!(reader.footer().doc_vectors, "vectors stay in the sidecar");
        let mut seen = 0;
        for record in reader.iter_doc_records() {
            let record = record.unwrap();
            let i: usize = record.doc_id.0[1..].parse().unwrap();
            let t = record.fields.iter().find(|f| f.name == "text").unwrap();
            assert_eq!(t.value, text(i));
            let emb = record.fields.iter().find(|f| f.name == "emb").unwrap();
            let got: Vec<f32> = serde_json::from_str(&emb.value).unwrap();
            let bits = |v: &[f32]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
            assert_eq!(bits(&got), bits(&vector(i)), "doc {i}");
            seen += 1;
        }
        assert_eq!(seen, 120);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// #253: `lire` compaction seeds the merged vector index from the
    /// inputs' postings (remapped to merged doc_seqs, tombstoned members
    /// dropped); `rebuild` clusters from scratch. Both stay searchable by
    /// the current reader and hold every live vector exactly once.
    #[test]
    fn lire_compaction_reuses_input_postings_and_remaps_doc_seqs() {
        use kosha_segment::VectorCompactionMode;
        fn vector(i: u64) -> Vec<f32> {
            let mut s = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut next = || {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                (s >> 40) as f32 / (1u64 << 23) as f32 - 1.0
            };
            let c = (i % 16) as f32;
            (0..16)
                .map(|d| if d as f32 == c { 3.0 } else { 0.0 } + next() * 0.5)
                .collect()
        }
        fn layout(
            dir: &std::path::Path,
            ns: &NamespaceId,
            seg: &SegmentId,
        ) -> Vec<(Vec<f32>, Vec<u32>)> {
            let reader = kosha_segment::SegmentReader::open(dir.join(&ns.0).join(&seg.0)).unwrap();
            reader
                .vector_posting_layout("emb")
                .unwrap()
                .unwrap()
                .postings
                .into_iter()
                .map(|p| (p.centroid, p.doc_seqs))
                .collect()
        }
        // `centroids` with a 2,000-vector input (< CENTROID_SEED_MIN_SOURCE_VECTORS)
        // offers no centroid and keeps the `lire` build.
        for mode in [
            VectorCompactionMode::Lire,
            VectorCompactionMode::Rebuild,
            VectorCompactionMode::Centroids,
        ] {
            let dir = std::env::temp_dir().join(format!(
                "kosha-lire-compact-{mode:?}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            // One 2,000-doc input: big enough to have its postings adopted.
            let idx = Indexer::new(dir.clone())
                .with_flush_threshold(10_000)
                .with_max_concurrent_flush_writers(1);
            let ns = NamespaceId("lire".into());
            let doc = |id: u64, v: Vec<f32>| Document {
                id: DocumentId(format!("d{id}")),
                fields: vec![
                    Field::text("text", format!("doc {id}")),
                    Field::vector("emb", v),
                ],
            };
            idx.index_documents(ns.clone(), (0..2_000).map(|i| doc(i, vector(i))).collect())
                .unwrap();
            idx.flush_namespace(&ns).unwrap();
            let big = idx.manifest(&ns).unwrap().segments[0].segment_id.clone();
            let input = layout(&dir, &ns, &big);
            // Update 4 docs (tombstones in `big`) with new vectors: at most
            // 8 of the input's postings change.
            let updated: Vec<u64> = (0..4).map(|k| k * 397).collect();
            idx.index_documents(
                ns.clone(),
                updated
                    .iter()
                    .map(|&i| doc(i, vector(10_000 + i)))
                    .collect(),
            )
            .unwrap();
            idx.flush_namespace(&ns).unwrap();

            let result = idx
                .compact_namespace_with_options(&ns, CompactOptions::full().with_vector_index(mode))
                .unwrap();
            assert!(result.merged);
            let manifest = idx.manifest(&ns).unwrap();
            assert_eq!(manifest.segments.len(), 1);
            let merged_id = manifest.segments[0].segment_id.clone();
            let merged = layout(&dir, &ns, &merged_id);

            let mut seqs: Vec<u32> = merged.iter().flat_map(|(_, s)| s.iter().copied()).collect();
            seqs.sort_unstable();
            assert_eq!(seqs, (0..2_000).collect::<Vec<u32>>(), "{mode:?}");

            // Re-normalizing a stored (unit) centroid may move its last bit.
            let same = |a: &[f32], b: &[f32]| a.iter().zip(b).all(|(x, y)| (x - y).abs() < 1e-6);
            let reused = input
                .iter()
                .filter(|(c, _)| merged.iter().any(|(m, _)| same(m, c)))
                .count();
            let expected_path = match mode {
                VectorCompactionMode::Rebuild => "scratch",
                _ => "lire",
            };
            assert_eq!(result.vector_build_paths, vec![expected_path], "{mode:?}");
            match mode {
                VectorCompactionMode::Lire | VectorCompactionMode::Centroids => assert!(
                    reused * 2 >= input.len(),
                    "lire reused only {reused} of {} input postings",
                    input.len()
                ),
                // A from-scratch build re-clusters everything. Its
                // refinement (#253) converges to cluster means, so a posting
                // that is exactly one of these 16 well-separated clusters
                // in both builds can come out with the same centroid; the
                // postings the updates touched cannot.
                VectorCompactionMode::Rebuild => assert!(
                    reused < input.len(),
                    "rebuild kept all {reused} input postings"
                ),
            }

            // doc_seqs were remapped right: each doc's (current) vector
            // finds that doc.
            let reader =
                kosha_segment::SegmentReader::open(dir.join(&ns.0).join(&merged_id.0)).unwrap();
            for i in (0..2_000u64).step_by(41).chain(updated.iter().copied()) {
                let v = if updated.contains(&i) {
                    vector(10_000 + i)
                } else {
                    vector(i)
                };
                let hits = reader.knn_search(&v, 1, 1_000).unwrap().unwrap();
                let rec = reader.doc_record_full(hits[0].0).unwrap().unwrap();
                assert_eq!(rec.doc_id.0, format!("d{i}"), "{mode:?}");
            }
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    /// #204: each vector column keeps its own index across a compaction,
    /// which re-adds every document through `SegmentWriter`.
    #[test]
    fn compaction_preserves_vector_columns() {
        let dir =
            std::env::temp_dir().join(format!("kosha-compact-columns-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let idx = Indexer::new(dir.clone());
        let ns = NamespaceId("cols".into());
        let title = |i: usize| vec![i as f32 + 1.0, 0.5, -(i as f32), 0.25];
        let body = |i: usize| -> Vec<f32> { (0..8).map(|d| (d * i) as f32 * 0.1 + 0.3).collect() };
        for i in 0..4 {
            let mut fields = vec![Field::text("text", format!("doc {i}"))];
            if i != 1 {
                fields.push(Field::vector("title_emb", title(i)));
            }
            if i != 2 {
                fields.push(Field::vector("body_emb", body(i)));
            }
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(format!("d{i}")),
                    fields,
                }],
            )
            .unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        let result = idx
            .compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        assert!(result.merged);
        let after = idx.manifest(&ns).unwrap();
        assert_eq!(after.segments.len(), 1);
        let seg_dir = dir.join(&ns.0).join(&after.segments[0].segment_id.0);
        let reader = kosha_segment::SegmentReader::open(seg_dir).unwrap();
        let columns: Vec<(String, u32, u32)> = reader
            .footer()
            .vector_fields
            .clone()
            .unwrap()
            .into_iter()
            .map(|m| (m.name, m.dim, m.count))
            .collect();
        assert_eq!(
            columns,
            vec![("title_emb".into(), 4, 3), ("body_emb".into(), 8, 3)]
        );
        for (field, query, missing) in [("title_emb", title(3), "d1"), ("body_emb", body(3), "d2")]
        {
            let hits = reader
                .knn_search_filtered(field, &query, 10, 100, None)
                .unwrap()
                .unwrap();
            let ids: Vec<String> = hits
                .iter()
                .map(|(seq, _)| reader.doc_meta(*seq).unwrap().doc_id.to_owned())
                .collect();
            assert_eq!(ids.len(), 3, "{field}: {ids:?}");
            assert_eq!(ids[0], "d3", "{field}: exact match first");
            assert!(!ids.iter().any(|id| id == missing), "{field}: {ids:?}");
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Finding 29: a query-path hydration leaves a segment on disk without
    /// its vector index files (`vector*.idx` / `vector*.offsets` are only
    /// fetched when a caller needs vectors). If compaction then merges that
    /// segment, the vectors must survive: they are read from the doc store
    /// / `doc_vectors.bin`, never from the index, and the merged index is
    /// rebuilt from them. Both vector-index modes are checked.
    ///
    /// The second half pins the loud failure: an input whose
    /// `doc_vectors.bin` is missing aborts the compaction with an error and
    /// leaves the manifest untouched, rather than writing a merged segment
    /// without the vectors.
    #[test]
    fn compaction_of_inputs_without_local_vector_index_keeps_every_vector() {
        use kosha_segment::VectorCompactionMode;
        fn vector(i: u64) -> Vec<f32> {
            let mut s = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut next = || {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                (s >> 40) as f32 / (1u64 << 23) as f32 - 1.0
            };
            let c = (i % 16) as f32;
            (0..16)
                .map(|d| if d as f32 == c { 3.0 } else { 0.0 } + next() * 0.5)
                .collect()
        }
        let doc = |id: u64| Document {
            id: DocumentId(format!("d{id}")),
            fields: vec![
                Field::text("text", format!("doc {id}")),
                Field::vector("emb", vector(id)),
            ],
        };
        // Two inputs; the first is big enough (>= LIRE_ADOPT_MIN_VECTORS)
        // that `lire` would try to seed from its (missing) postings.
        let build = |dir: &std::path::Path| {
            let idx = Indexer::new(dir.to_path_buf())
                .with_flush_threshold(10_000)
                .with_max_concurrent_flush_writers(1);
            let ns = NamespaceId("vecidx".into());
            idx.index_documents(ns.clone(), (0..1_200).map(doc).collect())
                .unwrap();
            idx.flush_namespace(&ns).unwrap();
            idx.index_documents(ns.clone(), (1_200..1_250).map(doc).collect())
                .unwrap();
            idx.flush_namespace(&ns).unwrap();
            let manifest = idx.manifest(&ns).unwrap();
            assert_eq!(manifest.segments.len(), 2);
            let seg_dirs: Vec<std::path::PathBuf> = manifest
                .segments
                .iter()
                .map(|e| dir.join(&ns.0).join(&e.segment_id.0))
                .collect();
            (idx, ns, seg_dirs)
        };
        let remove_matching = |seg_dir: &std::path::Path, pred: &dyn Fn(&str) -> bool| {
            let mut removed = 0;
            for entry in std::fs::read_dir(seg_dir).unwrap().flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if pred(&name) {
                    std::fs::remove_file(entry.path()).unwrap();
                    removed += 1;
                }
            }
            removed
        };

        for mode in [VectorCompactionMode::Lire, VectorCompactionMode::Rebuild] {
            let dir = std::env::temp_dir().join(format!(
                "kosha-compact-no-vecidx-{mode:?}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let (idx, ns, seg_dirs) = build(&dir);
            for seg_dir in &seg_dirs {
                assert!(
                    remove_matching(seg_dir, &kosha_core::is_vector_index_file) > 0,
                    "{mode:?}: input had vector index files to drop"
                );
            }

            let result = idx
                .compact_namespace_with_options(&ns, CompactOptions::full().with_vector_index(mode))
                .unwrap();
            assert!(result.merged, "{mode:?}");
            let manifest = idx.manifest(&ns).unwrap();
            assert_eq!(manifest.segments.len(), 1);
            let reader = kosha_segment::SegmentReader::open(
                dir.join(&ns.0).join(&manifest.segments[0].segment_id.0),
            )
            .unwrap();
            let columns: Vec<(String, u32)> = reader
                .footer()
                .vector_fields
                .clone()
                .unwrap()
                .into_iter()
                .map(|m| (m.name, m.count))
                .collect();
            assert_eq!(columns, vec![("emb".into(), 1_250)], "{mode:?}");
            for i in (0..1_250u64).step_by(37) {
                let hits = reader.knn_search(&vector(i), 1, 1_000).unwrap().unwrap();
                let rec = reader.doc_record_full(hits[0].0).unwrap().unwrap();
                assert_eq!(rec.doc_id.0, format!("d{i}"), "{mode:?}");
                let emb = rec.fields.iter().find(|f| f.name == "emb").unwrap();
                let got: Vec<f32> = serde_json::from_str(&emb.value).unwrap();
                let bits = |v: &[f32]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
                assert_eq!(bits(&got), bits(&vector(i)), "{mode:?} doc {i}");
            }
            std::fs::remove_dir_all(dir).unwrap();
        }

        // Vectors stored in a sidecar that is not local: refuse to merge.
        let dir =
            std::env::temp_dir().join(format!("kosha-compact-no-docvec-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (idx, ns, seg_dirs) = build(&dir);
        let before = idx.manifest(&ns).unwrap();
        assert!(before
            .segments
            .iter()
            .all(|e| before.segment_footer(&e.segment_id).unwrap().doc_vectors));
        assert_eq!(
            remove_matching(&seg_dirs[1], &|n| n == kosha_segment::DOC_VECTORS_FILE),
            1
        );
        let err = idx
            .compact_namespace_with_options(&ns, CompactOptions::full())
            .expect_err("a merge without the input's vectors must fail");
        assert!(
            err.to_string().contains(kosha_segment::DOC_VECTORS_FILE),
            "{err}"
        );
        let after = idx.manifest(&ns).unwrap();
        assert_eq!(after.version, before.version, "manifest unchanged");
        let ids = |m: &Manifest| -> Vec<SegmentId> {
            m.segments.iter().map(|e| e.segment_id.clone()).collect()
        };
        assert_eq!(ids(&after), ids(&before));
        let dirs = std::fs::read_dir(dir.join(&ns.0))
            .unwrap()
            .flatten()
            .filter(|e| e.path().is_dir())
            .count();
        assert_eq!(dirs, 2, "no merged output left on disk");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// #204: a vector whose dimension differs from its field's is rejected
    /// at the write API, whether the field's dimension was fixed by a
    /// flushed segment, by buffered documents, or earlier in the batch.
    #[test]
    fn vector_of_the_wrong_dimension_is_rejected_at_write() {
        let dir = std::env::temp_dir().join(format!("kosha-vector-dims-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let ns = NamespaceId("dims".into());
        let doc = |id: &str, field: &str, dim: usize| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::vector(field, vec![0.5; dim])],
        };
        let rejected = |r: Result<usize, KoshaError>| matches!(r, Err(KoshaError::InvalidQuery(ref m)) if m.contains("dimensions"));

        let idx = Indexer::new(dir.clone());
        idx.index_documents(ns.clone(), vec![doc("a", "emb", 4)])
            .unwrap();
        // Fixed by the buffered document.
        assert!(rejected(
            idx.index_documents(ns.clone(), vec![doc("b", "emb", 3)])
        ));
        // Within one batch.
        assert!(rejected(idx.index_documents(
            ns.clone(),
            vec![doc("c", "other", 2), doc("d", "other", 5)]
        )));
        // A different field has its own dimension.
        idx.index_documents(ns.clone(), vec![doc("e", "other", 8)])
            .unwrap();
        idx.flush_namespace(&ns).unwrap();
        assert!(rejected(
            idx.replace_documents(ns.clone(), vec![doc("a", "emb", 2)])
        ));

        // Fixed by a flushed segment's footer, for a fresh process.
        let manifest = idx.manifest(&ns).unwrap();
        let restarted = Indexer::new(dir.clone());
        restarted.restore_manifest(ns.clone(), manifest);
        assert!(rejected(
            restarted.index_documents(ns.clone(), vec![doc("f", "other", 4)])
        ));
        restarted
            .index_documents(ns.clone(), vec![doc("g", "other", 8), doc("h", "emb", 4)])
            .unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// #205: a late-interaction bag is held to its field's token
    /// dimension at write time like a flat vector, and a ragged bag is
    /// rejected. A wrong-dimension bag used to be accepted and, first in a
    /// flush, made that segment drop every correct bag from its index.
    #[test]
    fn late_interaction_bag_of_the_wrong_dimension_is_rejected_at_write() {
        let dir = std::env::temp_dir().join(format!("kosha-bag-dims-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("bags".into());
        let bag = |id: &str, field: &str, dims: &[usize]| Document {
            id: DocumentId(id.into()),
            fields: vec![Field {
                name: field.into(),
                field_type: kosha_core::FieldType::Vector,
                value: serde_json::to_string(
                    &dims.iter().map(|&d| vec![0.5f32; d]).collect::<Vec<_>>(),
                )
                .unwrap(),
            }],
        };
        let rejected = |r: Result<usize, KoshaError>, what: &str| matches!(r, Err(KoshaError::InvalidQuery(ref m)) if m.contains(what));

        let idx = Indexer::new(dir.clone());
        idx.index_documents(ns.clone(), vec![bag("a", "tokens", &[4, 4, 4])])
            .unwrap();
        // Fixed by the buffered bag; within one batch; ragged.
        assert!(rejected(
            idx.index_documents(ns.clone(), vec![bag("b", "tokens", &[3, 3])]),
            "token vectors"
        ));
        assert!(rejected(
            idx.index_documents(
                ns.clone(),
                vec![bag("c", "other", &[2]), bag("d", "other", &[5])]
            ),
            "token vectors"
        ));
        assert!(rejected(
            idx.index_documents(ns.clone(), vec![bag("e", "tokens", &[4, 3])]),
            "different dimensions"
        ));
        // A flat vector field of the same name is tracked apart from bags.
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("f".into()),
                fields: vec![Field::vector("emb", vec![0.5; 6])],
            }],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();

        // Fixed by a flushed segment's footer, for a fresh process.
        let manifest = idx.manifest(&ns).unwrap();
        let restarted = Indexer::new(dir.clone());
        restarted.restore_manifest(ns.clone(), manifest);
        assert!(rejected(
            restarted.index_documents(ns.clone(), vec![bag("g", "tokens", &[8])]),
            "token vectors"
        ));
        restarted
            .index_documents(ns.clone(), vec![bag("h", "tokens", &[4, 4])])
            .unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn failed_wal_reclamation_after_a_committed_publish_is_not_an_error() {
        use crate::object_wal::{MemoryObjectBackend, ObjectWalStore};
        let backend = MemoryObjectBackend::new();
        let store: Arc<dyn wal::WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(backend.clone()), "ingest-0").unwrap());
        let dir = std::env::temp_dir().join(format!("kosha-ack-reclaim-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("t/ns".into());
        let idx = Indexer::with_wal_store(dir.clone(), store).unwrap();
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("a".into()),
                fields: vec![Field::text("text", "durable")],
            }],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let published = idx.manifest(&ns).unwrap();
        // Reclamation first persists the `sequence` high-water mark; make
        // that object-store put fail.
        backend.fail_next_puts(1);
        idx.acknowledge_manifest(&ns, &published).unwrap();
        assert!(
            backend
                .keys()
                .iter()
                .any(|k| crate::object_wal::is_group_object(k)),
            "the WAL object is kept for a later reclamation"
        );
        // The next publish reclaims it.
        idx.acknowledge_manifest(&ns, &published).unwrap();
        assert!(!backend
            .keys()
            .iter()
            .any(|k| crate::object_wal::is_group_object(k)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn object_wal_recovers_acked_writes_after_losing_the_data_dir() {
        use crate::object_wal::{MemoryObjectBackend, ObjectWalStore, WalObjectBackend};
        let backend = MemoryObjectBackend::new();
        let store = || -> Arc<dyn wal::WalStore> {
            Arc::new(ObjectWalStore::new(Arc::new(backend.clone()), "ingest-0").unwrap())
        };
        let temp = || std::env::temp_dir().join(format!("kosha-s3-wal-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("t/ns".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", "durable")],
        };

        // Publish a segment first, so recovery has a checkpoint to honor.
        let first = temp();
        let idx = Indexer::with_wal_store(first.clone(), store()).unwrap();
        idx.index_documents(ns.clone(), vec![doc("flushed")])
            .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let published = idx.manifest(&ns).unwrap();
        idx.acknowledge_manifest(&ns, &published).unwrap();
        idx.index_documents(ns.clone(), vec![doc("a"), doc("b")])
            .unwrap();
        // Node loss: no shutdown flush, the whole data_dir is gone. Only
        // the published segment survives (in S3; copied here the way the
        // server hydrates it before a write).
        std::mem::forget(idx);
        let second = temp();
        let copy = |from: &Path, to: &Path| {
            for segment in std::fs::read_dir(from).unwrap() {
                let segment = segment.unwrap().path();
                let target = to.join(segment.file_name().unwrap());
                std::fs::create_dir_all(&target).unwrap();
                for file in std::fs::read_dir(&segment).unwrap() {
                    let file = file.unwrap().path();
                    std::fs::copy(&file, target.join(file.file_name().unwrap())).unwrap();
                }
            }
        };
        copy(&first.join(&ns.0), &second.join(&ns.0));
        std::fs::remove_dir_all(&first).unwrap();

        let idx = Indexer::with_wal_store(second.clone(), store()).unwrap();
        idx.restore_manifest(ns.clone(), published.clone());
        assert_eq!(
            idx.pending_doc_count(&ns),
            2,
            "only unflushed writes replay"
        );
        idx.flush_namespace(&ns).unwrap();
        let manifest = idx.manifest(&ns).unwrap();
        assert_eq!(manifest.wal_origin, published.wal_origin);
        assert!(manifest.wal_checkpoint > published.wal_checkpoint);
        let docs: u32 = manifest.segments.iter().map(|s| s.doc_count).sum();
        assert_eq!(docs, 3);
        idx.acknowledge_manifest(&ns, &manifest).unwrap();
        // Every object with records is reclaimed. What is left is the
        // record-less seal the restarted writer put above everything it
        // listed (`WalWriter::open`); a later checkpoint past it reclaims it.
        let left: Vec<String> = backend
            .keys()
            .into_iter()
            .filter(|k| crate::object_wal::is_group_object(k))
            .collect();
        assert_eq!(left.len(), 1, "{:?}", backend.keys());
        let seal = backend.get(&left[0]).unwrap().unwrap();
        assert!(
            wal::decode_wal_file(&seal, 0).unwrap().0.is_empty(),
            "objects at or below the published checkpoint are reclaimed: {:?}",
            backend.keys()
        );
        std::fs::remove_dir_all(second).unwrap();
    }

    #[test]
    fn regression_fresh_disk_advances_wal_past_remote_checkpoint() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-regression-fresh-wal-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let idx = Indexer::new(dir.clone());
        let ns = NamespaceId("a".into());
        let mut manifest = NamespaceState::new().manifest;
        manifest.wal_checkpoint = 100;
        manifest.version = 5;
        idx.restore_manifest(ns.clone(), manifest);
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("new".into()),
                fields: vec![Field::text("text", "new")],
            }],
        )
        .unwrap();
        let records = wal::WalWriter::recover_sequenced(&dir.join("_wal")).unwrap();
        assert!(records[0].0 > 100);
        idx.flush_namespace(&ns).unwrap();
        assert!(idx.manifest(&ns).unwrap().wal_checkpoint > 100);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn regression_published_checkpoint_preserves_later_writes_and_replay() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-regression-checkpoint-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let idx = Indexer::new(dir.clone());
        let ns = NamespaceId("a".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", id)],
        };
        idx.index_documents(ns.clone(), vec![doc("published")])
            .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let manifest = idx.manifest(&ns).unwrap();
        idx.index_documents(ns.clone(), vec![doc("later")]).unwrap();
        idx.index_documents(NamespaceId("b".into()), vec![doc("other")])
            .unwrap();
        // Crash after publishing, before reclamation: checkpoint prevents replay
        // of already committed records without dropping later writes.
        let restart = Indexer::new(dir.clone());
        restart.restore_manifest(ns.clone(), manifest.clone());
        restart.flush_namespace(&ns).unwrap();
        assert_eq!(
            restart
                .manifest(&ns)
                .unwrap()
                .segments
                .iter()
                .map(|e| e.doc_count)
                .sum::<u32>(),
            2
        );
        idx.acknowledge_manifest(&ns, &manifest).unwrap();
        let records = wal::WalWriter::recover(&dir.join("_wal")).unwrap();
        let ids: HashSet<_> = records
            .iter()
            .flat_map(|r| r.documents.iter().map(|d| d.id.0.as_str()))
            .collect();
        assert_eq!(ids, HashSet::from(["later", "other"]));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn regression_flush_preserves_other_namespace_wal() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-regression-wal-isolation-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let idx = Indexer::new(dir.clone());
        for ns in ["a", "b"] {
            idx.index_documents(
                NamespaceId(ns.into()),
                vec![Document {
                    id: DocumentId(ns.into()),
                    fields: vec![Field::text("text", ns)],
                }],
            )
            .unwrap();
        }
        idx.flush_namespace(&NamespaceId("a".into())).unwrap();
        let recovered = wal::WalWriter::recover(&dir.join("_wal")).unwrap();
        assert!(recovered.iter().any(|r| r.namespace.0 == "b"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn flush_of_one_namespace_keeps_a_shared_group_file_until_both_checkpoint() {
        let dir = std::env::temp_dir().join(format!("kosha-wal-shared-{}", uuid::Uuid::new_v4()));
        let (a, b) = (NamespaceId("a".into()), NamespaceId("b".into()));
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", id)],
        };
        let wal_files = || {
            std::fs::read_dir(dir.join("_wal"))
                .unwrap()
                .filter(|e| {
                    e.as_ref()
                        .unwrap()
                        .path()
                        .extension()
                        .is_some_and(|x| x == "wal")
                })
                .count()
        };
        // One group commit holding both namespaces' records, then a crash.
        wal::WalWriter::new(dir.join("_wal"))
            .append_records(&[
                kosha_core::WalRecord::new(a.clone(), vec![doc("a1")]),
                kosha_core::WalRecord::new(b.clone(), vec![doc("b1")]),
            ])
            .unwrap();
        assert_eq!(wal_files(), 1);

        let idx = Indexer::new(dir.clone());
        idx.flush_namespace(&a).unwrap();
        let published_a = idx.manifest(&a).unwrap();
        idx.acknowledge_manifest(&a, &published_a).unwrap();
        assert_eq!(wal_files(), 1, "B's record still needs the shared file");
        drop(idx);

        let restart = Indexer::new(dir.clone());
        restart.restore_manifest(a.clone(), published_a);
        restart.flush_namespace(&a).unwrap();
        restart.flush_namespace(&b).unwrap();
        let count = |ns: &NamespaceId| {
            restart
                .manifest(ns)
                .unwrap()
                .segments
                .iter()
                .map(|e| e.doc_count)
                .sum::<u32>()
        };
        assert_eq!(count(&a), 1, "A's checkpointed record is not replayed");
        assert_eq!(count(&b), 1, "B is recovered after A's flush");
        let published_b = restart.manifest(&b).unwrap();
        restart.acknowledge_manifest(&b, &published_b).unwrap();
        assert_eq!(wal_files(), 0, "reclaimed once both namespaces checkpoint");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn regression_failed_wal_append_rejects_write() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-regression-wal-error-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let idx = Indexer::new(dir.clone());
        std::fs::remove_dir_all(dir.join("_wal")).unwrap();
        std::fs::write(dir.join("_wal"), b"blocked").unwrap();
        assert!(idx
            .index_documents(
                NamespaceId("a".into()),
                vec![Document {
                    id: DocumentId("a".into()),
                    fields: vec![Field::text("text", "a")],
                }]
            )
            .is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn delete_by_query_with_token_filters() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-delete-token-filter-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone());
        let doc = |id: &str, title: &str, status: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![
                Field::text("title", title),
                Field::keyword("status", status),
            ],
        };
        idx.index_documents(
            ns.clone(),
            vec![
                doc("d1", "hello world", "active"),
                doc("d2", "world hello", "active"),
                doc("d3", "hello world", "archived"),
            ],
        )
        .unwrap();
        // Buffered, not flushed: delete-by-query must see them too.
        let manifest = idx.manifest(&ns).unwrap().clone();
        let filter: FilterClause = serde_json::from_str(
            r#"{"bool": {"must": [
                {"contains_token_sequence": {"field": "title", "tokens": ["hello", "world"]}},
                {"term": {"status": "active"}}
            ]}}"#,
        )
        .unwrap();
        assert_eq!(idx.delete_by_query(&ns, &manifest, &filter).unwrap(), 1);
        let deleted: Vec<u32> = idx
            .get_tombstones(&ns)
            .unwrap()
            .values()
            .flat_map(|seqs| seqs.iter().copied())
            .collect();
        assert_eq!(
            deleted,
            vec![0],
            "only d1: d2 has the words reversed, d3 is archived"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delete_by_query_tombstones() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-delete-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();

        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone());
        idx.index_documents(
            ns.clone(),
            vec![
                Document {
                    id: DocumentId("d1".into()),
                    fields: vec![
                        Field::text("title", "hello world"),
                        Field::keyword("status", "active"),
                    ],
                },
                Document {
                    id: DocumentId("d2".into()),
                    fields: vec![
                        Field::text("title", "goodbye world"),
                        Field::keyword("status", "deleted"),
                    ],
                },
                Document {
                    id: DocumentId("d3".into()),
                    fields: vec![
                        Field::text("title", "hello again"),
                        Field::keyword("status", "active"),
                    ],
                },
            ],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();

        let manifest = idx.manifest(&ns).unwrap().clone();

        // Delete docs with status=deleted.
        let filter: FilterClause =
            serde_json::from_str(r#"{"term": {"status": "deleted"}}"#).unwrap();
        let count = idx.delete_by_query(&ns, &manifest, &filter).unwrap();
        assert_eq!(count, 1);

        // Check tombstone.
        let tombstones = idx.get_tombstones(&ns).unwrap();
        assert_eq!(tombstones.len(), 1);
        for seqs in tombstones.values() {
            // d2 has doc_seq=1
            assert!(seqs.contains(&1));
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Delete-by-query prunes on column stats only (#702): a row-format
    /// segment is always opened, even when its blooms rule the term out,
    /// since blooms of older segments miss list elements.
    #[test]
    fn delete_by_query_opens_row_format_segments() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-delete-row-format-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone());
        for (id, status) in [("d1", "active"), ("d2", "active"), ("d3", "deleted")] {
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(id.into()),
                    fields: vec![
                        Field::text("title", "hello world"),
                        Field::keyword("status", status),
                    ],
                }],
            )
            .unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        let manifest = idx.manifest(&ns).unwrap().clone();
        assert_eq!(manifest.segments.len(), 3);
        let filter: FilterClause =
            serde_json::from_str(r#"{"term": {"status": "deleted"}}"#).unwrap();
        let outcome = idx
            .delete_by_query_measured(&ns, &manifest, &filter)
            .unwrap();
        assert_eq!(outcome.documents, 1);
        assert_eq!(outcome.segments_pruned, 0);
        let tombstones = idx.get_tombstones(&ns).unwrap();
        assert_eq!(tombstones.values().map(HashSet::len).sum::<usize>(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #702: delete-by-query prunes 99 of 100 daily segments via persisted
    /// `ManifestEntry::time_bounds` without reading their `footer.json` or
    /// hydrating them.
    #[test]
    fn delete_by_query_prunes_via_manifest_time_bounds_without_footers() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-delete-manifest-bounds-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let ns = NamespaceId("logs".into());
        let idx = Indexer::new(dir.clone()).with_wal(false);
        let base_ms = kosha_core::datetime::parse_epoch_millis("2026-01-01T00:00:00.000Z").unwrap();
        let day_ms = 86_400_000i64;
        for d in 0..100i64 {
            let ts = kosha_core::datetime::format_epoch_millis(base_ms + d * day_ms + 1_000);
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(format!("doc-{d}")),
                    fields: vec![
                        Field::date_val("@timestamp", ts),
                        Field::keyword("level", "error"),
                    ],
                }],
            )
            .unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        let mut manifest = idx.manifest(&ns).unwrap().clone();
        assert_eq!(manifest.segments.len(), 100);
        assert!(manifest.segments.iter().all(|e| e.time_bounds.is_some()));

        let target = 50usize;
        let target_id = manifest.segments[target].segment_id.clone();
        // Drop cached footers and remove the other 99 segment directories on disk.
        manifest.segment_footers.clear();
        idx.restore_manifest(ns.clone(), manifest.clone());
        for entry in &manifest.segments {
            if entry.segment_id != target_id {
                std::fs::remove_dir_all(dir.join(&ns.0).join(&entry.segment_id.0)).unwrap();
            }
        }
        let start = kosha_core::datetime::format_epoch_millis(base_ms + (target as i64) * day_ms);
        let end =
            kosha_core::datetime::format_epoch_millis(base_ms + ((target as i64) + 1) * day_ms);
        let filter: FilterClause = serde_json::from_value(serde_json::json!({
            "range": {"@timestamp": {"gte": start, "lt": end}}
        }))
        .unwrap();
        let outcome = idx
            .delete_by_query_measured(&ns, &manifest, &filter)
            .unwrap();
        assert_eq!(outcome.documents, 1);
        assert_eq!(outcome.segments_pruned, 99);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #709: time-window flush splitting + intra-segment timestamp sorting +
    /// TWCS compaction with realistic out-of-order late events keeps every
    /// segment within one window, keeps rows sorted inside compacted segments,
    /// and maintains >90% time-range pruning effectiveness.
    #[test]
    fn time_partitioned_flush_and_twcs_compaction_keep_late_events_within_one_window_and_sorted() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-709-twcs-late-events-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let ns = NamespaceId("logs-twcs".into());
        let idx = Indexer::new(dir.clone())
            .with_wal(false)
            .with_flush_threshold(usize::MAX);
        idx.set_schema(
            &ns,
            kosha_core::NamespaceSchema {
                time_partition: Some(kosha_core::TimePartitionConfig {
                    field: None,
                    window_secs: 3600,
                    sort_within_segment: true,
                    split_late_events: true,
                    max_windows_per_flush: 8,
                }),
                ..Default::default()
            },
        )
        .unwrap();

        let base_ms = kosha_core::datetime::parse_epoch_millis("2026-12-01T00:00:00.000Z").unwrap();
        let hour_ms = 3_600_000i64;
        let num_hours = 15i64;

        // 2 flushes per hour (30 flushes total), each batch containing on-time
        // events plus ~10% late events from 1..=4 hours earlier (out of order).
        for h in 0..num_hours {
            for sub in 0..2i64 {
                let mut batch = Vec::new();
                for i in 0..20i64 {
                    let event_h = if i % 10 == 0 && h > 0 {
                        (h - 1 - (i / 10 % 4)).max(0)
                    } else {
                        h
                    };
                    // Reverse order inside batch to prove intra-segment sort works.
                    let offset = (19 - i) * 60_000 + sub * 1_500_000;
                    let ts = kosha_core::datetime::format_epoch_millis(
                        base_ms + event_h * hour_ms + offset,
                    );
                    batch.push(Document {
                        id: DocumentId(format!("h{h}-s{sub}-i{i}")),
                        fields: vec![
                            Field::date_val("@timestamp", ts),
                            Field::keyword("service", "edge"),
                            Field::integer("status", 200),
                        ],
                    });
                }
                idx.index_documents(ns.clone(), batch).unwrap();
                idx.flush_namespace(&ns).unwrap();
            }
        }

        // Run TWCS compaction until all sealed windows settle to 1 segment each.
        let mut passes = 0;
        loop {
            let m = idx.manifest(&ns).unwrap().clone();
            if !crate::compaction::needs_compaction(
                &m,
                &crate::compaction::CompactionPolicy::default(),
            ) {
                break;
            }
            let res = idx.compact_namespace(&ns).unwrap();
            assert!(res.merged, "needs_compaction was true so pass must merge");
            passes += 1;
            assert!(passes < 100, "TWCS compaction must converge");
        }

        let manifest = idx.manifest(&ns).unwrap().clone();
        // 14 sealed windows (1 seg each) + 1 active window (<= 2 segs).
        assert!(
            manifest.segments.len() <= (num_hours as usize) + 1,
            "expected <= {} segments after TWCS, got {}",
            num_hours + 1,
            manifest.segments.len()
        );

        let mut spans_ms: Vec<i64> = Vec::new();
        for entry in &manifest.segments {
            let [lo, hi] = entry.time_bounds.expect("time_bounds present");
            let span = hi - lo;
            assert!(
                span < hour_ms,
                "segment {} span {}ms exceeded 1h window",
                entry.segment_id.0,
                span
            );
            spans_ms.push(span);

            // Verify intra-segment chronological order after k-way merge.
            let seg_dir = dir.join(&ns.0).join(&entry.segment_id.0);
            let reader = kosha_segment::SegmentReader::open(seg_dir).unwrap();
            let mut prev_ts = i64::MIN;
            for raw in reader.iter_doc_records_raw() {
                let rec = raw.unwrap();
                let ts =
                    kosha_core::extract_doc_epoch_ms(&rec.record.fields, "@timestamp").unwrap();
                assert!(
                    ts >= prev_ts,
                    "segment {} not sorted chronologically ({ts} < {prev_ts})",
                    entry.segment_id.0
                );
                prev_ts = ts;
            }
        }
        spans_ms.sort();
        let median_span = spans_ms[spans_ms.len() / 2];
        assert!(median_span < hour_ms);

        // Single-hour query must prune >= 14 of the segments (>90% pruning effectiveness).
        let q_start = kosha_core::datetime::format_epoch_millis(base_ms + 7 * hour_ms);
        let q_end = kosha_core::datetime::format_epoch_millis(base_ms + 8 * hour_ms);
        let filter: FilterClause = serde_json::from_value(serde_json::json!({
            "range": {"@timestamp": {"gte": q_start, "lt": q_end}}
        }))
        .unwrap();
        let pruned = manifest
            .segments
            .iter()
            .filter(|e| {
                e.time_bounds.is_some_and(|b| {
                    !kosha_core::manifest_entry_may_match_range(&filter, "@timestamp", b)
                })
            })
            .count();
        assert!(
            pruned >= (num_hours as usize) - 1,
            "expected >= {} segments pruned, got {pruned}/{}",
            num_hours - 1,
            manifest.segments.len()
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn existing_ids_sees_buffer_and_flushed_docs() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-exists-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();

        let ns = NamespaceId("exists".into());
        let idx = Indexer::new(dir.clone()).with_wal(false);
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("flushed".into()),
                fields: vec![Field::text("title", "a")],
            }],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("buffered".into()),
                fields: vec![Field::text("title", "b")],
            }],
        )
        .unwrap();

        let found = idx
            .existing_ids(
                &ns,
                &[
                    DocumentId("flushed".into()),
                    DocumentId("buffered".into()),
                    DocumentId("missing".into()),
                ],
            )
            .unwrap();
        assert!(found.contains(&DocumentId("flushed".into())));
        assert!(found.contains(&DocumentId("buffered".into())));
        assert!(!found.contains(&DocumentId("missing".into())));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn restore_manifest_recovers_namespace_without_segment_collisions() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-restore-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();

        // Index + flush, producing one persisted segment.
        let ns = NamespaceId("tenant/idx".into());
        let idx = Indexer::new(dir.clone());
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d1".into()),
                fields: vec![Field::text("title", "hello world")],
            }],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let persisted = idx.manifest(&ns).unwrap().clone();
        assert_eq!(persisted.segments.len(), 1);

        let saved_dir = dir.join(&ns.0).join(&persisted.segments[0].segment_id.0);
        let saved_files: Vec<_> = std::fs::read_dir(&saved_dir)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (entry.file_name(), std::fs::read(entry.path()).unwrap())
            })
            .collect();
        // Simulate a restart on ephemeral storage: local segment files are
        // gone, but the control store still holds the manifest.
        let _ = std::fs::remove_dir_all(&dir);
        let idx2 = Indexer::new(dir.clone());
        assert!(idx2.manifest(&ns).is_none());

        idx2.restore_manifest(ns.clone(), persisted);
        assert_eq!(idx2.manifest(&ns).unwrap().segments.len(), 1);

        assert!(
            idx2.existing_ids(&ns, &[DocumentId("d1".into())]).is_err(),
            "missing segments cannot silently lose IDs"
        );
        // The server hydrates referenced S3 files before accepting writes.
        std::fs::create_dir_all(&saved_dir).unwrap();
        for (name, bytes) in saved_files {
            std::fs::write(saved_dir.join(name), bytes).unwrap();
        }

        // The next flush must not reuse the restored segment ID.
        idx2.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d2".into()),
                fields: vec![Field::text("title", "fresh doc")],
            }],
        )
        .unwrap();
        idx2.flush_namespace(&ns).unwrap();
        let m = idx2.manifest(&ns).unwrap();
        assert_eq!(m.segments.len(), 2);
        assert_ne!(m.segments[0].segment_id, m.segments[1].segment_id);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn index_documents_upserts_by_id_without_duplicates() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-index-upsert-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone()).with_wal(false);
        idx.index_documents(
            ns.clone(),
            vec![
                Document {
                    id: DocumentId("d1".into()),
                    fields: vec![Field::text("title", "old"), Field::keyword("keep", "stale")],
                },
                Document {
                    id: DocumentId("d2".into()),
                    fields: vec![Field::text("title", "preserved")],
                },
            ],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();

        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d1".into()),
                fields: vec![Field::text("title", "new")],
            }],
        )
        .unwrap();

        let manifest = idx.manifest(&ns).unwrap().clone();
        assert_eq!(manifest.segments.len(), 2);
        assert_eq!(
            manifest.segments[1].doc_count, 1,
            "upsert writes only the replacement"
        );
        let records = live_records(&dir, &ns, &manifest);
        assert_eq!(records.len(), 2);
        let by_id: HashMap<_, _> = records
            .iter()
            .map(|record| (record.doc_id.0.as_str(), &record.fields))
            .collect();
        let d1: HashMap<_, _> = by_id["d1"]
            .iter()
            .map(|field| (field.name.as_str(), field.value.as_str()))
            .collect();
        // Full replace — old fields not present on the new doc are dropped.
        assert_eq!(d1.get("title"), Some(&"new"));
        assert!(!d1.contains_key("keep"));
        assert_eq!(by_id["d2"][0].value, "preserved");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn index_documents_dedupes_buffer_before_flush() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-index-buffer-dedupe-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone()).with_wal(false);
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d1".into()),
                fields: vec![Field::text("title", "first")],
            }],
        )
        .unwrap();
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d1".into()),
                fields: vec![Field::text("title", "second")],
            }],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();

        let manifest = idx.manifest(&ns).unwrap().clone();
        assert_eq!(manifest.segments.len(), 1);
        assert_eq!(manifest.segments[0].doc_count, 1);
        let reader = kosha_segment::SegmentReader::open(
            dir.join(&ns.0).join(&manifest.segments[0].segment_id.0),
        )
        .unwrap();
        let records: Vec<_> = reader
            .iter_doc_records()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].fields[0].value, "second");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Regression test for issue #176: `flush_namespace` used to hold
    /// `state` for the entire segment-write I/O duration, so
    /// `index_documents` (cheap bookkeeping — buffer append, WAL append,
    /// upsert checks) for the same namespace queued up behind whatever
    /// flush's disk I/O currently held the lock. Under bursty small-batch
    /// writes (confirmed live: the identical `/flush` call took anywhere
    /// from 0.7s to >20s back-to-back with no other change) this produced
    /// unbounded tail latency.
    ///
    /// `writer_slots` (formerly a single `flush_io: Mutex<()>`) is what
    /// carries that I/O cost instead of `state`. Assert directly, not by
    /// timing (flaky): holding *every* writer slot — simulating every
    /// concurrent segment write this namespace is allowed to have in
    /// flight at once — must not block a concurrent `index_documents` call
    /// for the same namespace.
    #[test]
    fn writer_slots_fully_occupied_does_not_block_concurrent_state_access() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-flush-io-independent-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let idx =
            std::sync::Arc::new(Indexer::new(dir.clone()).with_max_concurrent_flush_writers(3));

        let handle = idx.ns_handle(&ns);
        let _permits: Vec<_> = (0..3).map(|_| handle.writer_slots.acquire()).collect();

        let (tx, rx) = std::sync::mpsc::channel();
        let idx2 = idx.clone();
        let ns2 = ns.clone();
        std::thread::spawn(move || {
            idx2.index_documents(
                ns2,
                vec![Document {
                    id: DocumentId("d1".into()),
                    fields: vec![Field::text("title", "hello")],
                }],
            )
            .unwrap();
            tx.send(()).unwrap();
        });

        // If index_documents were blocked on writer_slots (the pre-fix
        // behavior, when it was flush_io), this would hang until the test
        // harness's own timeout — 2s is generous slack for a call that
        // should complete in microseconds when the locks are actually
        // independent.
        rx.recv_timeout(std::time::Duration::from_secs(2)).expect(
            "index_documents blocked on writer_slots — state and writer_slots \
             must be independent locks, see issue #176",
        );

        drop(_permits);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Regression test for the follow-up to #176/#177: `flush_io` (now
    /// `writer_slots`) alone stops one flush's I/O from blocking `state`,
    /// but doesn't stop N concurrent `flush_namespace` calls from each
    /// paying their own full `SegmentWriter` I/O cost, serialized one after
    /// another —
    /// `kosha_client.bulk()` calls `/flush` after every single `bulk()`
    /// call, so this is exactly the pattern real bursty small-batch writes
    /// produce. Confirmed live even after #177: 14 flush timeouts in 2
    /// minutes under sustained concurrent writes to one namespace.
    ///
    /// Proves the singleflight coordinator actually coalesces: many threads
    /// each add one document and call `flush_namespace` concurrently
    /// (barrier-synchronized to maximize overlap) — asserts (a) every
    /// document is durably present afterward (coalescing must not lose
    /// data) and (b) the number of segments created is far smaller than the
    /// number of flush calls (coalescing must actually reduce I/O, not just
    /// avoid blocking `state`).
    #[test]
    fn concurrent_flush_calls_coalesce_into_fewer_segment_writes() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-flush-coalescing-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let idx = std::sync::Arc::new(Indexer::new(dir.clone()));

        const N: usize = 40;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(N));
        let handles: Vec<_> = (0..N)
            .map(|i| {
                let idx = idx.clone();
                let ns = ns.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    idx.index_documents(
                        ns.clone(),
                        vec![Document {
                            id: DocumentId(format!("d{i}")),
                            fields: vec![Field::text("title", "hello")],
                        }],
                    )
                    .unwrap();
                    barrier.wait(); // maximize concurrent flush_namespace overlap
                    idx.flush_namespace(&ns).unwrap();
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }

        let manifest = idx.manifest(&ns).unwrap().clone();
        let total_docs: u32 = manifest.segments.iter().map(|s| s.doc_count).sum();
        assert_eq!(
            total_docs,
            N as u32,
            "coalescing must not lose documents — expected {N}, found {total_docs} \
             across {} segment(s)",
            manifest.segments.len()
        );
        assert!(
            manifest.segments.len() < N / 2,
            "expected coalescing to produce far fewer than {N} segments for {N} \
             concurrent flush calls, got {} — singleflight isn't actually \
             coalescing overlapping requests",
            manifest.segments.len()
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A `flush_namespace` call that piggybacks on another thread's
    /// in-flight round (rather than becoming the leader itself) must still
    /// only return once its own data is durable — not the instant it
    /// observes `in_progress`. Exercises the actual piggyback branch
    /// directly (deterministic, not relying on scheduler timing) by holding
    /// `flush_coord` in the "in progress" state on the test thread while a
    /// second thread calls `flush_namespace`, then completing that round
    /// from the test thread and confirming the waiter unblocks with the
    /// data committed.
    #[test]
    fn piggybacked_flush_waits_for_the_leaders_round_to_actually_finish() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-flush-piggyback-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let idx = std::sync::Arc::new(Indexer::new(dir.clone()));

        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d1".into()),
                fields: vec![Field::text("title", "hello")],
            }],
        )
        .unwrap();

        let handle = idx.ns_handle(&ns);
        {
            let mut coord = handle.flush_coord.lock().unwrap();
            coord.in_progress = true;
        }

        let (tx, rx) = std::sync::mpsc::channel();
        let idx2 = idx.clone();
        let ns2 = ns.clone();
        std::thread::spawn(move || {
            idx2.flush_namespace(&ns2).unwrap();
            tx.send(()).unwrap();
        });

        // The waiter should be blocked (piggybacking), not returned yet —
        // give it a moment to reach the wait, then confirm it hasn't
        // finished prematurely.
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(
            rx.try_recv().is_err(),
            "flush_namespace returned before the round it piggybacked on \
             actually completed"
        );

        // Now finish the "leader" round the test thread was simulating.
        {
            let mut coord = handle.flush_coord.lock().unwrap();
            coord.in_progress = false;
            coord.generation += 1;
        }
        handle.flush_done.notify_all();

        rx.recv_timeout(std::time::Duration::from_secs(2))
            .expect("piggybacked flush_namespace never returned after its round finished");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A waiter on a round that failed transiently in the object store
    /// fails the same way ([`KoshaError::StorageUnavailable`], the API's
    /// retryable 503), outcome included; any other failure stays an I/O
    /// error.
    #[test]
    fn a_coalesced_flush_waiter_keeps_a_transient_store_failure() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-flush-piggyback-transient-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let ns = NamespaceId("test".into());
        let idx = std::sync::Arc::new(Indexer::new(dir.clone()));
        let handle = idx.ns_handle(&ns);
        for (failure, transient) in [
            (
                KoshaError::storage_unavailable("S3 put_object: SlowDown", false),
                true,
            ),
            (std::io::Error::other("disk full").into(), false),
        ] {
            handle.flush_coord.lock().unwrap().in_progress = true;
            let waiter = {
                let (idx, ns) = (idx.clone(), ns.clone());
                std::thread::spawn(move || idx.flush_namespace(&ns))
            };
            // Wait until the waiter has registered on the round.
            while !handle.flush_coord.lock().unwrap().pending {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            handle
                .flush_coord
                .lock()
                .unwrap()
                .finish_round(&Err(failure));
            handle.flush_done.notify_all();
            let err = waiter.join().unwrap().unwrap_err();
            assert_eq!(
                matches!(
                    err,
                    KoshaError::StorageUnavailable {
                        maybe_applied: false,
                        ..
                    }
                ),
                transient,
                "{err:?}"
            );
            assert!(err.to_string().contains("coalesced round"), "{err}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn replace_documents_rewrites_old_versions_durably() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-replace-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone());
        idx.index_documents(
            ns.clone(),
            vec![
                Document {
                    id: DocumentId("d1".into()),
                    fields: vec![Field::text("title", "old")],
                },
                Document {
                    id: DocumentId("d2".into()),
                    fields: vec![Field::text("title", "preserved")],
                },
            ],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let old_segment = idx.manifest(&ns).unwrap().segments[0].segment_id.clone();

        idx.replace_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d1".into()),
                fields: vec![Field::text("title", "new")],
            }],
        )
        .unwrap();

        let manifest = idx.manifest(&ns).unwrap().clone();
        assert_eq!(manifest.segments.len(), 2);
        assert_eq!(
            manifest.segments[1].doc_count, 1,
            "upsert writes only the replacement"
        );
        assert_eq!(manifest.segments[0].segment_id, old_segment);
        assert!(
            dir.join(&ns.0).join(&old_segment.0).exists(),
            "older readers retain access until cache reclamation"
        );

        let records = live_records(&dir, &ns, &manifest);
        assert_eq!(records.len(), 2);
        let values: HashMap<_, _> = records
            .iter()
            .map(|record| (record.doc_id.0.as_str(), record.fields[0].value.as_str()))
            .collect();
        assert_eq!(values.get("d1"), Some(&"new"));
        assert_eq!(values.get("d2"), Some(&"preserved"));
        assert_eq!(idx.get_tombstones(&ns).unwrap()[&old_segment].len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn replace_documents_merges_partial_field_patches() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-replace-merge-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone());
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d1".into()),
                fields: vec![
                    Field::text("title", "hello"),
                    Field::keyword("sentAt", "old"),
                ],
            }],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();

        idx.replace_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d1".into()),
                fields: vec![Field::keyword("sentAt", "new")],
            }],
        )
        .unwrap();

        let manifest = idx.manifest(&ns).unwrap().clone();
        let records = live_records(&dir, &ns, &manifest);
        assert_eq!(records.len(), 1);
        let fields: HashMap<_, _> = records[0]
            .fields
            .iter()
            .map(|field| (field.name.as_str(), field.value.as_str()))
            .collect();
        assert_eq!(fields.get("title"), Some(&"hello"));
        assert_eq!(fields.get("sentAt"), Some(&"new"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compact_merges_segments() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-compact-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();

        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone()).with_flush_threshold(2);

        // Index 4 docs in batches of 2 → creates 2 segments.
        for i in 0..4 {
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(format!("d{}", i + 1)),
                    fields: vec![Field::text("title", format!("doc number {}", i + 1))],
                }],
            )
            .unwrap();
        }

        // 2 flushes → 2 segments.
        assert_eq!(idx.manifest(&ns).unwrap().segments.len(), 2);

        // Compact (full) → should merge into 1 segment.
        let result = idx
            .compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        assert!(result.merged);
        assert_eq!(idx.manifest(&ns).unwrap().segments.len(), 1);

        // Verify all 4 docs are in the merged segment.
        let seg_id = idx.manifest(&ns).unwrap().segments[0].segment_id.clone();
        let seg_dir = dir.join("test").join(&seg_id.0);
        assert!(seg_dir.exists());
        let reader = kosha_segment::SegmentReader::open(seg_dir).unwrap();
        assert_eq!(reader.doc_count(), 4);

        // Old segment directories should be deleted.
        assert_eq!(idx.manifest(&ns).unwrap().segments.len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #242: `compact_planned` merges exactly the planned group, even when
    /// other segments are also on local disk (re-planning from local disk
    /// would grab them too), skips a planned input that is not local, and
    /// reports the consumed inputs and the output for eviction.
    #[test]
    fn compact_planned_merges_only_the_planned_group() {
        let dir =
            std::env::temp_dir().join(format!("kosha-test-compact-planned-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone()).with_flush_threshold(1);
        for i in 0..5 {
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(format!("d{i}")),
                    fields: vec![Field::text("title", format!("doc number {i}"))],
                }],
            )
            .unwrap();
        }
        let before = idx.manifest_cloned(&ns).unwrap();
        assert_eq!(before.segments.len(), 5);
        let ids: Vec<SegmentId> = before
            .segments
            .iter()
            .map(|e| e.segment_id.clone())
            .collect();
        // Plan s0, s1, s2; s2 is "not hydrated" (its dir is gone).
        std::fs::remove_dir_all(dir.join("test").join(&ids[2].0)).unwrap();
        let plan = MergePlan {
            inputs: before.segments[..3].to_vec(),
            layout: None,
        };
        let result = idx.compact_planned(&ns, &plan).unwrap();
        assert!(result.merged);
        assert_eq!(result.merged_inputs, vec![ids[0].clone(), ids[1].clone()]);
        let output = result.output.clone().expect("output id");
        let after = idx.manifest_cloned(&ns).unwrap();
        let after_ids: Vec<&SegmentId> = after.segments.iter().map(|e| &e.segment_id).collect();
        assert_eq!(after.segments.len(), 4);
        for kept in [&ids[2], &ids[3], &ids[4], &output] {
            assert!(after_ids.contains(&kept), "{kept:?} missing: {after_ids:?}");
        }

        // A plan with one usable input is a no-op.
        let lone = MergePlan {
            inputs: vec![after
                .segments
                .iter()
                .find(|e| e.segment_id == ids[3])
                .unwrap()
                .clone()],
            layout: None,
        };
        let noop = idx.compact_planned(&ns, &lone).unwrap();
        assert!(!noop.merged);
        assert!(noop.merged_inputs.is_empty());
        assert_eq!(idx.manifest_cloned(&ns).unwrap().segments.len(), 4);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_keeps_nested_attribute_columns() {
        // #206: dotted-path columns are derived from the stored container
        // at every segment build, so a merged segment has them too and its
        // stored document is still the original JSON.
        let dir =
            std::env::temp_dir().join(format!("kosha-test-compact-nested-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone()).with_flush_threshold(1);
        let authors = [
            r#"[{"name":"Ada","n":1},{"name":"Bob","n":2}]"#,
            r#"{"name":"Cy","n":3}"#,
        ];
        for (i, value) in authors.iter().enumerate() {
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(format!("d{i}")),
                    fields: vec![Field::keyword("authors", *value)],
                }],
            )
            .unwrap();
        }
        assert_eq!(idx.manifest(&ns).unwrap().segments.len(), 2);
        assert!(
            idx.compact_namespace_with_options(&ns, CompactOptions::full())
                .unwrap()
                .merged
        );
        let seg_id = idx.manifest(&ns).unwrap().segments[0].segment_id.clone();
        let reader = kosha_segment::SegmentReader::open(dir.join("test").join(&seg_id.0)).unwrap();
        let store = reader.try_filter_store().unwrap();
        // Merge order is not index order: key everything by document id.
        let records: Vec<_> = reader.iter_doc_records().map(|r| r.unwrap()).collect();
        let id_of = |seq: u32| records[seq as usize].doc_id.0.clone();
        let mut names: Vec<(String, String)> = store.string_fields["authors.name"]
            .iter()
            .map(|(seq, v)| (id_of(*seq), v.clone()))
            .collect();
        names.sort();
        assert_eq!(
            names,
            vec![
                ("d0".to_string(), r#"["Ada","Bob"]"#.to_string()),
                ("d1".to_string(), "Cy".to_string())
            ]
        );
        let mut numbers: Vec<(String, f64)> = store.float_fields["authors.n"]
            .iter()
            .map(|(seq, v)| (id_of(*seq), *v))
            .collect();
        numbers.sort_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(
            numbers,
            vec![("d0".into(), 1.0), ("d0".into(), 2.0), ("d1".into(), 3.0)]
        );
        let mut stored: Vec<(String, String)> = records
            .iter()
            .map(|r| (r.doc_id.0.clone(), r.fields[0].value.clone()))
            .collect();
        stored.sort();
        assert_eq!(
            stored,
            vec![
                ("d0".to_string(), authors[0].to_string()),
                ("d1".to_string(), authors[1].to_string())
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Regression for the production incident this fixes: tiered compaction
    /// silently lost ~0.24% of a 10M-doc corpus across several rounds, with
    /// every round reporting success — traced to `iter_doc_records`
    /// silently dropping any doc whose read failed instead of surfacing an
    /// error (see that method's doc comment). A doc read failure mid-merge
    /// must now abort the whole compaction attempt instead of quietly
    /// publishing a smaller merged segment.
    #[test]
    fn compact_aborts_instead_of_silently_losing_docs_on_read_failure() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-compact-read-failure-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();

        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone()).with_flush_threshold(2);

        for i in 0..4 {
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(format!("d{}", i + 1)),
                    fields: vec![Field::text("title", format!("doc number {}", i + 1))],
                }],
            )
            .unwrap();
        }
        assert_eq!(idx.manifest(&ns).unwrap().segments.len(), 2);

        // Corrupt one input segment's doc_store.bin (truncate out the last
        // record's bytes, same technique as kosha-segment's
        // iter_doc_records_surfaces_read_failures_instead_of_dropping_them)
        // so a read fails partway through the merge.
        let seg_id = idx.manifest(&ns).unwrap().segments[0].segment_id.clone();
        let doc_store_path = dir.join("test").join(&seg_id.0).join("doc_store.bin");
        let full = std::fs::read(&doc_store_path).unwrap();
        std::fs::write(&doc_store_path, &full[..full.len() - 5]).unwrap();

        let result = idx.compact_namespace_with_options(&ns, CompactOptions::full());
        assert!(
            result.is_err(),
            "a doc read failure mid-merge must abort compaction loudly, not publish a smaller \
             merged segment: {result:?}"
        );

        // Nothing published: the namespace's segment list is untouched.
        assert_eq!(idx.manifest(&ns).unwrap().segments.len(), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Regression for a race distinct from the read-failure one above: a
    /// `delete_by_query` landing *after* compaction snapshots tombstones but
    /// *before* it publishes (the window where `state` is unlocked for merge
    /// I/O — see `compact_namespace_with_options_impl`'s doc comment). The
    /// merge loop only ever consults the stale snapshot, so it copies the
    /// doc the concurrent delete just tombstoned; unless that tombstone is
    /// carried forward onto the merged segment at publish, the delete is
    /// silently discarded and the doc comes back to life the moment the
    /// merged segment replaces its inputs. `after_plan` (the test-only hook)
    /// lands the delete deterministically instead of racing real threads
    /// against merge I/O timing that's too fast in a test fixture to hit
    /// reliably.
    /// G2/G3 phase F: a bulk sort (cold key range, every level-0 run into
    /// one new generation) while deletes land on its inputs: each delete
    /// follows its document into the output it was copied to, and every
    /// other document stays live exactly once. (An in-process upsert waits
    /// for the job on the namespace's compact lock; upserts from the ingest
    /// writer while the indexer runs the job are
    /// `bulk_planned_job_publishes_through_rebase_under_upserts_and_deletes`.)
    #[test]
    fn bulk_sort_carries_mid_job_deletes() {
        let dir =
            std::env::temp_dir().join(format!("kosha-test-bulk-carry-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let ns = NamespaceId("bk".into());
        let policy = CompactionPolicy {
            max_mergeable_docs: 0,
            max_segments_per_merge: 32,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: 8,
            max_merged_segment_bytes: 0,
            tombstone_ratio_bp: None,
            layout: crate::layout_compaction::LayoutPolicy::bulk_on(),
        };
        let idx = Indexer::new(dir.clone())
            .with_wal(false)
            .with_compaction_policy(policy.clone());
        idx.set_initial_schema(
            &ns,
            kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    key: vec!["k".into()],
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .unwrap();
        let docs = |flush: i64, version: &str| -> Vec<Document> {
            (0..25i64)
                .map(|i| Document {
                    id: DocumentId(format!("d{flush}-{i}")),
                    fields: vec![
                        Field::text("title", "hello"),
                        Field::integer("k", i * 6 + flush),
                        Field::keyword("odd", if (i * 6 + flush) % 7 == 0 { "y" } else { "n" }),
                        Field::keyword("v", version),
                    ],
                })
                .collect()
        };
        // Six flushes, each spanning the whole key range: one key range.
        for flush in 0..6i64 {
            idx.index_documents(ns.clone(), docs(flush, "1")).unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        let before = idx.manifest(&ns).unwrap();
        assert!(before
            .segments
            .iter()
            .all(|e| e.level.as_ref().is_some_and(|t| t.level == 0)));
        // Cap a third of the data (not a small namespace; ~3 outputs);
        // everything flushed before now is cold.
        let total: u64 = before.segments.iter().filter_map(|e| e.size_bytes).sum();
        let mut policy = CompactionPolicy {
            max_merged_segment_bytes: total / 3,
            ..policy
        };
        policy.layout.bulk.cold_before_version = Some(before.version + 1);
        let plan = crate::compaction::plan_merge_group(
            &before,
            &CompactOptions::tiered(policy.clone()),
            |id| {
                before
                    .segments
                    .iter()
                    .find(|e| &e.segment_id == id)
                    .and_then(|e| e.size_bytes)
            },
        )
        .unwrap();
        let job = plan.layout.as_ref().unwrap().bulk.clone().unwrap();
        assert_eq!(
            (job.kind, job.trigger),
            (
                crate::layout_bulk::BulkKind::Bulk,
                crate::layout_bulk::BulkTrigger::Cold
            )
        );
        assert_eq!(plan.inputs.len(), 6);
        let filter: FilterClause = serde_json::from_str(r#"{"term": {"odd": "y"}}"#).unwrap();
        let deleted = std::cell::Cell::new(0usize);
        let result = idx
            .compact_namespace_with_options_impl(&ns, CompactOptions::tiered(policy), || {
                deleted.set(idx.delete_by_query(&ns, &before, &filter).unwrap());
            })
            .unwrap();
        assert_eq!(deleted.get(), 22, "k in 0..150 divisible by 7");
        assert!(result.merged);
        assert!(result.outputs.len() >= 2, "{:?}", result.outputs);
        let after = idx.manifest(&ns).unwrap();
        assert_eq!(after.segments.len(), result.outputs.len());
        let tombstones = idx.ns_handle(&ns).state.lock().unwrap().tombstones.clone();
        let mut live = Vec::new();
        let mut dead = Vec::new();
        let mut prev_hi: Option<Vec<u8>> = None;
        let mut outs: Vec<&ManifestEntry> = after.segments.iter().collect();
        outs.sort_by(|a, b| {
            a.level
                .as_ref()
                .unwrap()
                .lo
                .cmp(&b.level.as_ref().unwrap().lo)
        });
        for e in outs {
            let tag = e.level.as_ref().unwrap();
            assert_eq!(tag.level, 1, "one new generation");
            if let Some(h) = &prev_hi {
                assert!(*h < tag.lo, "outputs of a generation do not overlap");
            }
            prev_hi = Some(tag.hi.clone());
            let reader =
                kosha_segment::SegmentReader::open(dir.join("bk").join(&e.segment_id.0)).unwrap();
            for rec in reader.iter_doc_records_raw() {
                let rec = rec.unwrap().record;
                let k: i64 = rec
                    .fields
                    .iter()
                    .find(|f| f.name == "k")
                    .unwrap()
                    .value
                    .parse()
                    .unwrap();
                if tombstones
                    .get(&e.segment_id)
                    .is_some_and(|t| t.contains(&rec.doc_seq))
                {
                    dead.push(k);
                } else {
                    live.push(k);
                }
            }
        }
        dead.sort();
        assert_eq!(dead, (0..150).filter(|k| k % 7 == 0).collect::<Vec<_>>());
        live.sort();
        assert_eq!(live, (0..150).filter(|k| k % 7 != 0).collect::<Vec<_>>());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// G2 phase B: a clustered merge cuts several outputs; a delete that
    /// lands mid-merge must follow each document into the output it was
    /// copied to (the global-sequence map partitioned by output), and every
    /// other document must stay live exactly once.
    #[test]
    fn clustered_merge_carries_a_mid_merge_delete_into_the_right_output() {
        let dir =
            std::env::temp_dir().join(format!("kosha-test-clustered-carry-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let ns = NamespaceId("cl".into());
        let policy = CompactionPolicy {
            max_mergeable_docs: 0,
            max_segments_per_merge: 32,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: 4,
            max_merged_segment_bytes: 0,
            tombstone_ratio_bp: None,
            layout: crate::layout_compaction::LayoutPolicy::on(),
        };
        let idx = Indexer::new(dir.clone())
            .with_wal(false)
            .with_compaction_policy(policy.clone());
        idx.set_initial_schema(
            &ns,
            kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    key: vec!["k".into()],
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .unwrap();
        for flush in 0..4i64 {
            let docs = (0..25i64)
                .map(|i| Document {
                    id: DocumentId(format!("d{flush}-{i}")),
                    fields: vec![
                        Field::text("title", "hello"),
                        Field::integer("k", i * 4 + flush),
                        Field::keyword("odd", if (i * 4 + flush) % 7 == 0 { "y" } else { "n" }),
                    ],
                })
                .collect();
            idx.index_documents(ns.clone(), docs).unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        let before = idx.manifest(&ns).unwrap();
        assert!(before
            .segments
            .iter()
            .all(|e| e.level.as_ref().is_some_and(|t| t.level == 0)));
        // About three outputs: the cap is a third of the inputs' bytes.
        let total: u64 = before.segments.iter().filter_map(|e| e.size_bytes).sum();
        let policy = CompactionPolicy {
            max_merged_segment_bytes: total / 3,
            ..policy
        };
        let filter: FilterClause = serde_json::from_str(r#"{"term": {"odd": "y"}}"#).unwrap();
        let deleted = std::cell::Cell::new(0usize);
        let result = idx
            .compact_namespace_with_options_impl(&ns, CompactOptions::tiered(policy), || {
                deleted.set(idx.delete_by_query(&ns, &before, &filter).unwrap());
            })
            .unwrap();
        assert_eq!(deleted.get(), 15, "k in 0..100 divisible by 7");
        assert!(result.merged);
        assert!(result.outputs.len() >= 2, "{:?}", result.outputs);
        assert_eq!(result.output.as_ref(), result.outputs.first());
        let after = idx.manifest(&ns).unwrap();
        assert_eq!(after.segments.len(), result.outputs.len());
        let tombstones = idx.ns_handle(&ns).state.lock().unwrap().tombstones.clone();
        let mut live = Vec::new();
        let mut dead = Vec::new();
        for e in &after.segments {
            let tag = e.level.as_ref().unwrap();
            assert_eq!(tag.level, 1);
            let reader =
                kosha_segment::SegmentReader::open(dir.join("cl").join(&e.segment_id.0)).unwrap();
            for rec in reader.iter_doc_records_raw() {
                let rec = rec.unwrap().record;
                let k: i64 = rec
                    .fields
                    .iter()
                    .find(|f| f.name == "k")
                    .unwrap()
                    .value
                    .parse()
                    .unwrap();
                let is_dead = tombstones
                    .get(&e.segment_id)
                    .is_some_and(|t| t.contains(&rec.doc_seq));
                if is_dead {
                    dead.push(k);
                } else {
                    live.push(k);
                }
            }
        }
        dead.sort();
        assert_eq!(dead, (0..100).filter(|k| k % 7 == 0).collect::<Vec<_>>());
        live.sort();
        assert_eq!(live, (0..100).filter(|k| k % 7 != 0).collect::<Vec<_>>());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compact_carries_forward_a_delete_that_lands_mid_merge() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-compact-tombstone-race-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();

        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone()).with_flush_threshold(2);

        idx.index_documents(
            ns.clone(),
            vec![
                Document {
                    id: DocumentId("d1".into()),
                    fields: vec![
                        Field::text("title", "hello world"),
                        Field::keyword("status", "active"),
                    ],
                },
                Document {
                    id: DocumentId("d2".into()),
                    fields: vec![
                        Field::text("title", "goodbye world"),
                        Field::keyword("status", "active"),
                    ],
                },
            ],
        )
        .unwrap();
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d3".into()),
                fields: vec![
                    Field::text("title", "hello again"),
                    Field::keyword("status", "active"),
                ],
            }],
        )
        .unwrap();
        // A lone 3rd doc doesn't reach `with_flush_threshold(2)` on its own —
        // flush it explicitly so it lands in its own (2nd) segment instead
        // of staying buffered.
        idx.flush_namespace(&ns).unwrap();
        assert_eq!(idx.manifest(&ns).unwrap().segments.len(), 2);

        let manifest_before = idx.manifest(&ns).unwrap();
        let filter: FilterClause =
            serde_json::from_str(r#"{"term": {"status": "active"}}"#).unwrap();

        // The hook fires once merge planning has snapshotted tombstones and
        // released `state`, exactly reproducing a delete that lands in that
        // window in production — deleting *all three* docs so the merge
        // output (had the race not been fixed) would end up with none of
        // its docs live.
        let ns_hook = ns.clone();
        let deleted = std::cell::Cell::new(0usize);
        let result = idx
            .compact_namespace_with_options_impl(&ns, CompactOptions::full(), || {
                let count = idx
                    .delete_by_query(&ns_hook, &manifest_before, &filter)
                    .unwrap();
                deleted.set(count);
            })
            .unwrap();
        assert_eq!(deleted.get(), 3, "the mid-merge delete itself must land");
        assert!(result.merged);

        // The merge output still physically contains all 3 docs (copied
        // under the stale pre-delete snapshot) — that's expected and fine,
        // the same way an already-known-tombstoned doc stays on disk in any
        // segment. What must NOT happen is the delete being lost: every doc
        // must still read back as deleted through the tombstone-aware path.
        let seg_id = idx.manifest(&ns).unwrap().segments[0].segment_id.clone();
        let reader = kosha_segment::SegmentReader::open(dir.join("test").join(&seg_id.0)).unwrap();
        assert_eq!(
            reader.doc_count(),
            3,
            "merge output should still contain all 3 docs pre-tombstone"
        );

        let tombstones = idx.get_tombstones(&ns).unwrap();
        let live_tombstones: HashSet<u32> = tombstones.get(&seg_id).cloned().unwrap_or_default();
        assert_eq!(
            live_tombstones.len(),
            3,
            "a delete landing mid-merge must be carried forward onto the merged segment, \
             not silently discarded: {live_tombstones:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #385: with BP reordering on, the merged output's doc_seqs are not in
    /// input order, so a delete landing mid-merge must still be carried
    /// forward onto the right merged doc_seqs (the same `input_maps` the
    /// reordered adds used), and pre-merge tombstones must still exclude
    /// their documents.
    #[test]
    fn bp_compaction_remaps_tombstones_to_reordered_doc_seqs() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-compact-bp-tombstones-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone())
            .with_flush_threshold(40)
            .with_doc_reorder(kosha_segment::DocReorder::Bp)
            .with_doc_reorder_compaction_max_docs(u64::MAX);
        // Two topics, interleaved, so BP really moves documents.
        let docs: Vec<Document> = (0..120)
            .map(|i| Document {
                id: DocumentId(format!("d{i:03}")),
                fields: vec![
                    Field::text(
                        "title",
                        if i % 2 == 0 {
                            "alpha beta gamma delta"
                        } else {
                            "omega sigma kappa lambda"
                        },
                    ),
                    Field::keyword("bucket", format!("b{}", i % 7)),
                ],
            })
            .collect();
        let mut docs = docs.into_iter();
        for _ in 0..3 {
            idx.index_documents(ns.clone(), docs.by_ref().take(40).collect())
                .unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        assert_eq!(idx.manifest(&ns).unwrap().segments.len(), 3);
        let m = idx.manifest(&ns).unwrap();
        let pre: FilterClause = serde_json::from_str(r#"{"term": {"bucket": "b0"}}"#).unwrap();
        assert_eq!(idx.delete_by_query(&ns, &m, &pre).unwrap(), 18);

        let mid: FilterClause = serde_json::from_str(r#"{"term": {"bucket": "b3"}}"#).unwrap();
        let ns_hook = ns.clone();
        let result = idx
            .compact_namespace_with_options_impl(&ns, CompactOptions::full(), || {
                assert_eq!(idx.delete_by_query(&ns_hook, &m, &mid).unwrap(), 17);
            })
            .unwrap();
        assert!(result.merged);

        let m = idx.manifest(&ns).unwrap();
        assert_eq!(m.segments.len(), 1);
        let seg_id = m.segments[0].segment_id.clone();
        let reader = kosha_segment::SegmentReader::open(dir.join("test").join(&seg_id.0)).unwrap();
        assert_eq!(
            reader.doc_count(),
            120 - 18,
            "pre-merge deletes are dropped"
        );
        let ids: Vec<String> = (0..reader.doc_count())
            .map(|s| reader.doc_record_full(s).unwrap().unwrap().doc_id.0)
            .collect();
        let input_order: Vec<String> = (0..120)
            .filter(|i| i % 7 != 0)
            .map(|i| format!("d{i:03}"))
            .collect();
        assert_ne!(ids, input_order, "BP should have reordered the documents");
        let tombstones = idx.get_tombstones(&ns).unwrap();
        let mut deleted: Vec<String> = tombstones[&seg_id]
            .iter()
            .map(|&s| ids[s as usize].clone())
            .collect();
        deleted.sort();
        let want: Vec<String> = (0..120)
            .filter(|i| i % 7 == 3)
            .map(|i| format!("d{i:03}"))
            .collect();
        assert_eq!(deleted, want);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #385: BP compaction buffers the whole merged output, so it only runs
    /// when the planned live doc count (input docs minus pre-merge
    /// tombstones) is within `KOSHA_DOC_REORDER_COMPACTION_MAX_DOCS`; above
    /// it, and by default (cap 0), compaction streams in input order.
    #[test]
    fn bp_compaction_falls_back_to_input_order_above_the_doc_cap() {
        let run = |cap: Option<u64>| -> Vec<String> {
            let dir = std::env::temp_dir().join(format!(
                "kosha-test-compact-bp-cap-{}-{}",
                cap.map_or("default".to_string(), |c| c.to_string()),
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let ns = NamespaceId("test".into());
            let mut idx = Indexer::new(dir.clone())
                .with_flush_threshold(40)
                .with_doc_reorder(kosha_segment::DocReorder::Bp);
            if let Some(cap) = cap {
                idx = idx.with_doc_reorder_compaction_max_docs(cap);
            }
            let mut docs = (0..120).map(|i| Document {
                id: DocumentId(format!("d{i:03}")),
                fields: vec![
                    Field::text(
                        "title",
                        if i % 2 == 0 {
                            "alpha beta gamma delta"
                        } else {
                            "omega sigma kappa lambda"
                        },
                    ),
                    Field::keyword("bucket", format!("b{}", i % 7)),
                ],
            });
            for _ in 0..3 {
                idx.index_documents(ns.clone(), docs.by_ref().take(40).collect())
                    .unwrap();
                idx.flush_namespace(&ns).unwrap();
            }
            let m = idx.manifest(&ns).unwrap();
            let pre: FilterClause = serde_json::from_str(r#"{"term": {"bucket": "b0"}}"#).unwrap();
            assert_eq!(idx.delete_by_query(&ns, &m, &pre).unwrap(), 18);
            assert!(
                idx.compact_namespace_with_options_impl(&ns, CompactOptions::full(), || {})
                    .unwrap()
                    .merged
            );
            let m = idx.manifest(&ns).unwrap();
            let seg = &m.segments[0].segment_id;
            let reader = kosha_segment::SegmentReader::open(dir.join("test").join(&seg.0)).unwrap();
            let ids = (0..reader.doc_count())
                .map(|s| reader.doc_record_full(s).unwrap().unwrap().doc_id.0)
                .collect();
            let _ = std::fs::remove_dir_all(&dir);
            ids
        };
        let input_order: Vec<String> = (0..120)
            .filter(|i| i % 7 != 0)
            .map(|i| format!("d{i:03}"))
            .collect();
        // 120 docs - 18 pre-merge deletes = 102 live.
        assert_eq!(run(Some(101)), input_order, "over the cap: streams");
        assert_eq!(run(Some(0)), input_order, "cap 0: never reorders");
        assert_ne!(run(Some(102)), input_order, "at the cap: reorders");
    }

    #[test]
    fn compact_one_namespace_does_not_block_writes_to_another() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::thread;
        use std::time::{Duration, Instant};

        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-compact-isolation-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();

        let idx = std::sync::Arc::new(Indexer::new(dir.clone()).with_flush_threshold(2));
        let ns_a = NamespaceId("ns-a".into());
        let ns_b = NamespaceId("ns-b".into());

        // Give A enough tiny segments that a full compact does real I/O.
        for i in 0..40 {
            idx.index_documents(
                ns_a.clone(),
                vec![Document {
                    id: DocumentId(format!("a-{i}")),
                    fields: vec![Field::text("title", format!("doc a {i}"))],
                }],
            )
            .unwrap();
        }
        assert!(idx.manifest(&ns_a).unwrap().segments.len() >= 10);

        let started_compact = std::sync::Arc::new(AtomicBool::new(false));
        let finished_compact = std::sync::Arc::new(AtomicBool::new(false));
        let idx_c = idx.clone();
        let ns_a_c = ns_a.clone();
        let started_c = started_compact.clone();
        let finished_c = finished_compact.clone();
        let compact_thread = thread::spawn(move || {
            started_c.store(true, Ordering::SeqCst);
            idx_c
                .compact_namespace_with_options(&ns_a_c, CompactOptions::full())
                .unwrap();
            finished_c.store(true, Ordering::SeqCst);
        });

        while !started_compact.load(Ordering::SeqCst) {
            thread::yield_now();
        }
        // While A is compacting, a write to B must complete promptly.
        let t0 = Instant::now();
        idx.index_documents(
            ns_b.clone(),
            vec![Document {
                id: DocumentId("b-1".into()),
                fields: vec![Field::text("title", "other namespace")],
            }],
        )
        .unwrap();
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_millis(500),
            "write to ns-b blocked for {elapsed:?} while ns-a compacted"
        );
        assert!(
            !finished_compact.load(Ordering::SeqCst) || elapsed < Duration::from_millis(500),
            "isolation check raced past compact completion"
        );

        compact_thread.join().unwrap();
        assert_eq!(idx.manifest(&ns_a).unwrap().segments.len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Publish-wedge repro (12-03, finding 4): an update workload leaves
    /// whole segments with every document superseded. A tiered group made
    /// only of such segments has no live document, and the pass returned
    /// `unchanged` without removing them: the next pass selects the same
    /// smallest-first group again, so compaction never shrinks the
    /// namespace (indexer log: `merged=false segments 283→283`).
    #[test]
    fn compact_tiered_drops_a_group_with_no_live_document() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-compact-all-dead-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let policy = CompactionPolicy {
            max_segments_per_merge: 2,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: 2,
            ..CompactionPolicy::default()
        };
        let idx = Indexer::new(dir.clone());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("title", "v")],
        };
        idx.index_documents(ns.clone(), vec![doc("a")]).unwrap();
        idx.flush_namespace(&ns).unwrap();
        idx.index_documents(ns.clone(), vec![doc("b")]).unwrap();
        idx.flush_namespace(&ns).unwrap();
        // Rewrites both ids into a third segment: the first two are dead.
        idx.index_documents(ns.clone(), vec![doc("a"), doc("b")])
            .unwrap();
        idx.flush_namespace(&ns).unwrap();
        assert_eq!(idx.manifest(&ns).unwrap().segments.len(), 3);

        let result = idx
            .compact_namespace_with_options(&ns, CompactOptions::tiered(policy))
            .unwrap();
        let after = idx.manifest(&ns).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(
            after.segments.len(),
            1,
            "two segments with no live document survived a tiered pass ({result:?})"
        );
    }

    /// 4b, full mode: a pass whose every input document was deleted
    /// dropped nothing (`unchanged`), so a namespace emptied by deletes
    /// kept all of its segments through any number of full passes.
    #[test]
    fn compact_full_drops_segments_whose_documents_were_all_deleted() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-compact-full-all-deleted-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone());
        for id in ["a", "b"] {
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(id.into()),
                    fields: vec![Field::keyword("status", "remove")],
                }],
            )
            .unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        let before = idx.manifest(&ns).unwrap();
        let filter = FilterClause::Term {
            term: HashMap::from([("status".into(), "remove".into())]),
        };
        assert_eq!(idx.delete_by_query(&ns, &before, &filter).unwrap(), 2);

        let result = idx
            .compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        let after = idx.manifest(&ns).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(result.merged, "{result:?}");
        assert_eq!(result.output, None);
        assert_eq!(result.segments_merged, 2);
        assert!(after.segments.is_empty(), "{:?}", after.segments);
        assert!(after.version > before.version);
    }

    /// 4b, planner: a fully superseded segment at or above the tiered doc
    /// tier was never a tiered input, so it stayed forever. It is dropped
    /// alongside (not instead of) the ordinary small-segment group.
    #[test]
    fn compact_tiered_drops_a_fully_superseded_segment_above_the_doc_tier() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-compact-tiered-dead-large-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let ns = NamespaceId("test".into());
        let policy = CompactionPolicy {
            max_mergeable_docs: 2,
            min_mergeable_segments: 2,
            ..CompactionPolicy::default()
        };
        let idx = Indexer::new(dir.clone());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("title", "v")],
        };
        // A two-document segment (above the tier), then both rewritten
        // into small ones: the large one is dead, the small ones merge.
        idx.index_documents(ns.clone(), vec![doc("a"), doc("b")])
            .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let large = idx.manifest(&ns).unwrap().segments[0].segment_id.clone();
        for id in ["a", "b"] {
            idx.index_documents(ns.clone(), vec![doc(id)]).unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        assert_eq!(idx.manifest(&ns).unwrap().segments.len(), 3);

        let result = idx
            .compact_namespace_with_options(&ns, CompactOptions::tiered(policy))
            .unwrap();
        let after = idx.manifest(&ns).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(result.merged_inputs.contains(&large), "{result:?}");
        assert_eq!(after.segments.len(), 1, "{:?}", after.segments);
        assert_eq!(after.segments[0].doc_count, 2);
        assert!(after.segments[0].segment_id.0.contains("-compact-"));
    }

    /// 4b, indexer path: a planned input with no live document is dropped
    /// even though it is not on local disk (the indexer does not hydrate
    /// it), instead of being treated as a failed hydration.
    #[test]
    fn compact_planned_drops_a_fully_superseded_input_that_is_not_local() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-compact-planned-dead-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("title", "v")],
        };
        idx.index_documents(ns.clone(), vec![doc("a")]).unwrap();
        idx.flush_namespace(&ns).unwrap();
        idx.index_documents(ns.clone(), vec![doc("a")]).unwrap();
        idx.flush_namespace(&ns).unwrap();
        let before = idx.manifest_cloned(&ns).unwrap();
        let dead = before.segments[0].clone();
        std::fs::remove_dir_all(dir.join("test").join(&dead.segment_id.0)).unwrap();

        let opts = CompactOptions::tiered(CompactionPolicy::default());
        let plan = plan_merge_group(&before, &opts, |_| Some(1)).expect("plan");
        assert_eq!(plan.input_ids(), vec![dead.segment_id.clone()]);
        // A plan that also lists one live input (its partner failed to
        // hydrate) drops the dead one and does not rewrite the live one.
        let mixed = MergePlan {
            inputs: before.segments.clone(),
            layout: None,
        };
        let result = idx.compact_planned(&ns, &mixed).unwrap();
        let after = idx.manifest_cloned(&ns).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(result.merged, "{result:?}");
        assert_eq!(result.merged_inputs, vec![dead.segment_id.clone()]);
        assert_eq!(result.output, None);
        let ids = |m: &Manifest| -> Vec<SegmentId> {
            m.segments.iter().map(|e| e.segment_id.clone()).collect()
        };
        assert_eq!(ids(&after), ids(&before)[1..].to_vec());
    }

    #[test]
    fn compact_tiered_leaves_large_segments_untouched() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-compact-tiered-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();

        let ns = NamespaceId("test".into());
        let policy = CompactionPolicy {
            max_mergeable_docs: 3,
            max_segments_per_merge: 32,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: 2,
            ..CompactionPolicy::default()
        };
        let idx = Indexer::new(dir.clone())
            .with_flush_threshold(2)
            .with_compaction_policy(policy.clone());

        // Two tiny segments (2 docs each) + one larger segment (4 docs).
        for i in 0..4 {
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(format!("small-{i}")),
                    fields: vec![Field::text("title", format!("small {i}"))],
                }],
            )
            .unwrap();
        }
        assert_eq!(idx.manifest(&ns).unwrap().segments.len(), 2);

        // Force a third segment above the mergeable doc threshold.
        idx.index_documents(
            ns.clone(),
            vec![
                Document {
                    id: DocumentId("big-1".into()),
                    fields: vec![Field::text("title", "big one")],
                },
                Document {
                    id: DocumentId("big-2".into()),
                    fields: vec![Field::text("title", "big two")],
                },
                Document {
                    id: DocumentId("big-3".into()),
                    fields: vec![Field::text("title", "big three")],
                },
                Document {
                    id: DocumentId("big-4".into()),
                    fields: vec![Field::text("title", "big four")],
                },
            ],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let before = idx.manifest(&ns).unwrap();
        assert_eq!(before.segments.len(), 3);
        assert!(before.segments.iter().any(|e| e.doc_count >= 3));

        let result = idx
            .compact_namespace_with_options(&ns, CompactOptions::tiered(policy))
            .unwrap();
        assert!(result.merged);
        let after = idx.manifest(&ns).unwrap();
        // Two small segments merge into one; the large segment remains.
        assert_eq!(after.segments.len(), 2);
        assert!(after.segments.iter().any(|e| e.doc_count >= 3));
        assert!(
            !idx.needs_compaction(&ns)
                || after.segments.iter().filter(|e| e.doc_count < 3).count() < 2
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #464: one large segment with half its documents deleted. With the
    /// tombstone-ratio trigger off, tiered compaction leaves it alone, as
    /// before; with it on, the scheduler is told to compact and the pass
    /// rewrites the segment on its own, expunging the deleted documents.
    #[test]
    fn tombstone_ratio_trigger_rewrites_a_large_deleted_segment() {
        for trigger in [None, Some(3_000u32)] {
            let dir_guard = tempfile::Builder::new()
                .prefix(&format!(
                    "kosha-test-compact-tombstone-ratio-{}-",
                    trigger.is_some()
                ))
                .tempdir()
                .unwrap();
            let dir = dir_guard.path().to_path_buf();
            let ns = NamespaceId("test".into());
            let policy = CompactionPolicy {
                max_mergeable_docs: 3,
                trigger_mergeable_segments: 2,
                tombstone_ratio_bp: trigger,
                ..CompactionPolicy::default()
            };
            let idx = Indexer::new(dir.clone()).with_compaction_policy(policy.clone());
            idx.index_documents(
                ns.clone(),
                (0..6)
                    .map(|i| Document {
                        id: DocumentId(format!("d{i}")),
                        fields: vec![
                            Field::text("title", format!("doc {i}")),
                            Field::keyword("id", format!("d{i}")),
                        ],
                    })
                    .collect(),
            )
            .unwrap();
            idx.flush_namespace(&ns).unwrap();
            for i in 0..3 {
                let m = idx.manifest(&ns).unwrap();
                let filter: FilterClause =
                    serde_json::from_str(&format!(r#"{{"term": {{"id": "d{i}"}}}}"#)).unwrap();
                assert_eq!(idx.delete_by_query(&ns, &m, &filter).unwrap(), 1);
            }
            let before = idx.manifest(&ns).unwrap();
            assert_eq!(before.segments.len(), 1);
            assert_eq!(before.segments[0].doc_count, 6);
            assert_eq!(tombstone_ratio(&before, &before.segments[0]), 0.5);

            assert_eq!(idx.needs_compaction(&ns), trigger.is_some());
            let result = idx
                .compact_namespace_with_options(&ns, CompactOptions::tiered(policy))
                .unwrap();
            assert_eq!(result.merged, trigger.is_some());
            let after = idx.manifest(&ns).unwrap();
            assert_eq!(after.segments.len(), 1);
            if trigger.is_some() {
                assert_eq!(after.segments[0].doc_count, 3, "deleted docs expunged");
                assert!(after
                    .tombstones
                    .get(&after.segments[0].segment_id)
                    .is_none_or(|t| t.is_empty()));
                assert!(!idx.needs_compaction(&ns), "nothing left over the ratio");
            } else {
                assert_eq!(after.segments[0].segment_id, before.segments[0].segment_id);
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// Proves genuine multi-writer parallelism, not just coalescing: a
    /// single `flush_namespace` call on a namespace with a large enough
    /// buffered backlog produces MULTIPLE segments from that ONE call, each
    /// written by its own concurrent `SegmentWriter`. This is the opposite
    /// direction from `concurrent_flush_calls_coalesce_into_fewer_segment_writes`
    /// (many calls -> fewer segments); together they cover both halves of
    /// the design: light bursts stay cheap (one writer, well-coalesced),
    /// sustained backlogs actually use the configured writer pool instead
    /// of draining it one segment at a time — see issue #176's follow-up
    /// discussion for the live incident (100% `/flush` timeout under
    /// sustained concurrent ingest) neither #177 nor #178 alone fixed.
    #[test]
    fn large_backlog_flush_uses_multiple_concurrent_segment_writers() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-parallel-writer-backlog-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone())
            .with_flush_threshold(10_000) // avoid auto-flush interfering
            .with_max_concurrent_flush_writers(4)
            .with_min_docs_per_flush_writer(10);

        let docs: Vec<Document> = (0..100)
            .map(|i| Document {
                id: DocumentId(format!("d{i}")),
                fields: vec![Field::text("title", format!("doc {i}"))],
            })
            .collect();
        idx.index_documents(ns.clone(), docs).unwrap();

        idx.flush_namespace(&ns).unwrap();

        let manifest = idx.manifest(&ns).unwrap().clone();
        assert_eq!(
            manifest.segments.len(),
            4,
            "100 docs / 10 min-docs-per-writer, capped at 4 writers, should \
             produce exactly 4 concurrently-written segments from one flush \
             call, got {}",
            manifest.segments.len()
        );
        let total: u32 = manifest.segments.iter().map(|e| e.doc_count).sum();
        assert_eq!(
            total, 100,
            "no documents lost across concurrent chunk writers"
        );
        let seg_ids: HashSet<&SegmentId> =
            manifest.segments.iter().map(|e| &e.segment_id).collect();
        assert_eq!(
            seg_ids.len(),
            4,
            "segment IDs must stay collision-free across concurrent writers"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The process-wide segment-build bound holds across namespaces: with
    /// every build slot taken, no namespace's flush writes a segment; once
    /// one is free, each flush still splits across its own writers.
    #[test]
    fn segment_builds_wait_for_the_process_wide_bound_across_namespaces() {
        struct RemoveOnDrop(PathBuf);
        impl Drop for RemoveOnDrop {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-segment-build-bound-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let _cleanup = RemoveOnDrop(dir.clone());
        let idx = Arc::new(
            Indexer::new(dir.clone())
                .with_flush_threshold(10_000)
                .with_max_concurrent_flush_writers(4)
                .with_min_docs_per_flush_writer(10)
                .with_max_concurrent_segment_builds(1),
        );
        let names: Vec<NamespaceId> = (0..3).map(|n| NamespaceId(format!("bound-{n}"))).collect();
        for ns in &names {
            let docs: Vec<Document> = (0..40)
                .map(|i| Document {
                    id: DocumentId(format!("d{i}")),
                    fields: vec![Field::text("title", format!("doc {i}"))],
                })
                .collect();
            idx.index_documents(ns.clone(), docs).unwrap();
        }
        let held = idx.segment_builds.as_ref().unwrap().acquire();
        let flushes: Vec<_> = names
            .iter()
            .map(|ns| {
                let (idx, ns) = (Arc::clone(&idx), ns.clone());
                std::thread::spawn(move || idx.flush_namespace(&ns))
            })
            .collect();
        std::thread::sleep(std::time::Duration::from_millis(200));
        for ns in &names {
            assert!(
                idx.manifest(ns).unwrap().segments.is_empty(),
                "a segment was built while every build slot was taken"
            );
        }
        drop(held);
        for flush in flushes {
            flush.join().unwrap().unwrap();
        }
        for ns in &names {
            assert_eq!(idx.manifest(ns).unwrap().segments.len(), 4);
        }
    }

    /// Regression/design test for the WAL-safety tradeoff documented on
    /// `run_one_flush_pass`: a chunk that fails inside a multi-writer flush
    /// round must not lose its documents, and must not have its WAL backing
    /// wiped without a fresh replacement. Forces the 2nd of 3 concurrent
    /// chunks to fail deterministically by pre-occupying the exact path its
    /// `SegmentWriter` needs to create as a directory with a plain file, so
    /// `create_dir_all` inside `finalize()` errors for that chunk only.
    #[test]
    fn partial_writer_failure_preserves_documents_and_wal_safety() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-parallel-writer-partial-failure-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone())
            .with_flush_threshold(10_000)
            .with_max_concurrent_flush_writers(3)
            .with_min_docs_per_flush_writer(2);

        let docs: Vec<Document> = (0..6)
            .map(|i| Document {
                id: DocumentId(format!("d{i}")),
                fields: vec![Field::text("title", format!("doc {i}"))],
            })
            .collect();
        idx.index_documents(ns.clone(), docs).unwrap();

        // 6 docs / 2 min-per-writer, capped at 3 writers -> 3 chunks of 2
        // docs, segment IDs "test-000000".."test-000002" (fresh namespace,
        // counter starts at 0 -- the ns dir doesn't exist yet when
        // index_documents above initializes the buffer). Block the middle
        // chunk by occupying its segment directory path with a plain file
        // before it ever calls finalize().
        let ns_dir = dir.join(&ns.0);
        std::fs::create_dir_all(&ns_dir).unwrap();
        let prefix = idx
            .ns_handle(&ns)
            .state
            .lock()
            .unwrap()
            .buffer
            .as_ref()
            .unwrap()
            .segment_prefix
            .clone();
        let blocked_seg_dir = ns_dir.join(format!("{prefix}-000001"));
        std::fs::write(&blocked_seg_dir, b"not a directory").unwrap();

        let result = idx.flush_namespace(&ns);
        assert!(
            result.is_err(),
            "a chunk whose segment dir collides with an existing file must fail the round"
        );

        assert!(
            idx.manifest(&ns).unwrap().segments.is_empty(),
            "a failed round must not expose partial segments"
        );
        let all_ids: Vec<DocumentId> = (0..6).map(|i| DocumentId(format!("d{i}"))).collect();
        assert_eq!(idx.existing_ids(&ns, &all_ids).unwrap().len(), 6);
        let records = crate::wal::WalWriter::recover(&dir.join("_wal")).unwrap();
        assert_eq!(
            records.iter().map(|r| r.documents.len()).sum::<usize>(),
            6,
            "all records remain recoverable until publication"
        );

        // Clear the blocker and retry: the restored documents must flush
        // successfully and the namespace end up with all 6 docs.
        std::fs::remove_file(&blocked_seg_dir).unwrap();
        idx.flush_namespace(&ns).unwrap();
        let manifest = idx.manifest(&ns).unwrap().clone();
        let total: u32 = manifest.segments.iter().map(|e| e.doc_count).sum();
        assert_eq!(total, 6, "all 6 documents durable after retry");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The core correctness proof for this change: many threads sustain
    /// concurrent index+flush against ONE namespace over several
    /// overlapping rounds — the actual shape of the production incident
    /// this fixes (`decover-tech/backend`'s shadow-write mechanism mirrors
    /// every real write from multiple concurrent workers onto Kosha,
    /// sustained over minutes, not one short burst). Every document indexed
    /// must be durably present exactly once afterward: no data loss, no
    /// duplication, no segment ID collision under real concurrent
    /// parallel-writer execution — not just coalescing, which
    /// `concurrent_flush_calls_coalesce_into_fewer_segment_writes` already
    /// covers.
    #[test]
    fn concurrent_writes_to_one_namespace_no_data_loss_under_sustained_load() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-parallel-writer-stress-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let ns = NamespaceId("test".into());
        let idx = std::sync::Arc::new(
            Indexer::new(dir.clone())
                .with_max_concurrent_flush_writers(3)
                .with_min_docs_per_flush_writer(4),
        );

        const THREADS: usize = 8;
        const ROUNDS: usize = 15;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
        let handles: Vec<_> = (0..THREADS)
            .map(|t| {
                let idx = idx.clone();
                let ns = ns.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    for round in 0..ROUNDS {
                        idx.index_documents(
                            ns.clone(),
                            vec![Document {
                                id: DocumentId(format!("t{t}-r{round}")),
                                fields: vec![Field::text(
                                    "title",
                                    format!("thread {t} round {round}"),
                                )],
                            }],
                        )
                        .unwrap();
                        // maximize concurrent flush_namespace overlap each round
                        barrier.wait();
                        idx.flush_namespace(&ns).unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }

        let manifest = idx.manifest(&ns).unwrap().clone();

        // No segment ID collisions.
        let seg_ids: HashSet<&SegmentId> =
            manifest.segments.iter().map(|e| &e.segment_id).collect();
        assert_eq!(
            seg_ids.len(),
            manifest.segments.len(),
            "duplicate segment IDs in manifest — concurrent writers collided \
             on segment_counter"
        );

        // No data loss / no duplication: read back every doc_id from every
        // segment and compare against the exact expected set.
        let mut found_ids: HashSet<String> = HashSet::new();
        for entry in &manifest.segments {
            let reader =
                kosha_segment::SegmentReader::open(dir.join(&ns.0).join(&entry.segment_id.0))
                    .unwrap();
            for record in reader.iter_doc_records() {
                let record = record.unwrap();
                assert!(
                    found_ids.insert(record.doc_id.0.clone()),
                    "doc {} appears in more than one segment — duplicate write",
                    record.doc_id.0
                );
            }
        }
        let expected: HashSet<String> = (0..THREADS)
            .flat_map(|t| (0..ROUNDS).map(move |r| format!("t{t}-r{r}")))
            .collect();
        assert_eq!(
            found_ids, expected,
            "every indexed document must be durably present exactly once"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── Manifest rebase (#230) ───────────────────────────────────────────

    fn rebase_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "kosha-rebase-{name}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn write_docs(idx: &Indexer, ns: &NamespaceId, ids: &[&str]) {
        idx.index_documents(
            ns.clone(),
            ids.iter()
                .map(|id| Document {
                    id: DocumentId((*id).into()),
                    fields: vec![Field::keyword("id", *id)],
                })
                .collect(),
        )
        .unwrap();
        idx.flush_namespace(ns).unwrap();
    }

    /// Commit the current snapshot as if the control-store CAS succeeded,
    /// and return the committed manifest with its deletes hydrated (what a
    /// competing writer would read back from the control store).
    fn commit(idx: &Indexer, ns: &NamespaceId) -> Manifest {
        let (_, hydrated) = idx.publication_snapshot(ns).unwrap();
        let (_, prepared) = idx.prepare_publication(ns).unwrap().unwrap();
        idx.acknowledge_manifest(ns, &prepared).unwrap();
        hydrated
    }

    fn delete_id(idx: &Indexer, ns: &NamespaceId, id: &str) {
        let filter: FilterClause =
            serde_json::from_value(serde_json::json!({"term": {"id": id}})).unwrap();
        let manifest = idx.manifest(ns).unwrap();
        assert_eq!(idx.delete_by_query(ns, &manifest, &filter).unwrap(), 1);
    }

    fn segment_ids(manifest: &Manifest) -> HashSet<SegmentId> {
        manifest
            .segments
            .iter()
            .map(|entry| entry.segment_id.clone())
            .collect()
    }

    /// A segment another writer published: only its manifest entry matters
    /// to a rebase, which never opens segments.
    fn foreign(remote: &mut Manifest, id: &str, doc_count: u32) -> SegmentId {
        let segment = SegmentId(id.into());
        remote.segments.push(ManifestEntry {
            segment_id: segment.clone(),
            doc_count,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        });
        segment
    }

    // ── Row ids (G4 step 1) ──────────────────────────────────────────────

    /// Serializes the tests that flip the process-wide row-id switch.
    static ROW_ID_SWITCH: Mutex<()> = Mutex::new(());

    fn opt_in_row_ids(idx: &Indexer, ns: &NamespaceId) {
        idx.set_schema(
            ns,
            kosha_core::NamespaceSchema {
                vector_index: Some(kosha_core::row_ids::VectorIndexSetting {
                    mode: kosha_core::row_ids::VectorIndexMode::Shadow,
                }),
                ..Default::default()
            },
        )
        .unwrap();
    }

    /// Every live document of a published `manifest` → its row id, read
    /// the way a reader resolves them (implicit span or `row_ids.bin`).
    fn row_ids_of(
        dir: &Path,
        ns: &NamespaceId,
        manifest: &Manifest,
    ) -> std::collections::BTreeMap<String, u64> {
        let mut hydrated = manifest.clone();
        kosha_core::deletes::hydrate(&mut hydrated, |segment, vector| {
            Ok(std::fs::read(dir.join(vector.path(ns, segment)?))?)
        })
        .unwrap();
        let mut out = std::collections::BTreeMap::new();
        for entry in &hydrated.segments {
            let seg_dir = hydrated.segment_dir(dir, ns, &entry.segment_id);
            let span = entry
                .row_ids
                .unwrap_or_else(|| panic!("{} has no row ids", entry.segment_id.0));
            let file = span.f.then(|| {
                kosha_core::row_ids::decode_row_ids(
                    &std::fs::read(seg_dir.join(kosha_core::row_ids::ROW_IDS_FILE)).unwrap(),
                )
                .unwrap()
            });
            for record in kosha_segment::SegmentReader::open(seg_dir)
                .unwrap()
                .iter_doc_records()
            {
                let record = record.unwrap();
                if hydrated
                    .tombstones
                    .get(&entry.segment_id)
                    .is_some_and(|t| t.contains(&record.doc_seq))
                {
                    continue;
                }
                let id = match &file {
                    Some(ids) => ids[record.doc_seq as usize],
                    None => span.lo + record.doc_seq as u64,
                };
                assert!(span.may_contain(id), "{id} outside {span:?}");
                assert!(id < hydrated.next_row_id, "{id} not below the counter");
                assert!(
                    out.insert(record.doc_id.0.clone(), id).is_none(),
                    "{} live twice",
                    record.doc_id.0
                );
            }
        }
        let distinct: HashSet<u64> = out.values().copied().collect();
        assert_eq!(distinct.len(), out.len(), "a row id names two documents");
        out
    }

    #[test]
    fn row_ids_survive_compaction_deletes_and_upserts() {
        let _switch = ROW_ID_SWITCH.lock().unwrap_or_else(|e| e.into_inner());
        kosha_core::row_ids::set_namespace_ivf_enabled_for_tests(Some(true));
        let dir = rebase_dir("rowids");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        opt_in_row_ids(&idx, &ns);
        write_docs(&idx, &ns, &["a", "b", "c"]);
        write_docs(&idx, &ns, &["d", "e"]);
        write_docs(&idx, &ns, &["f"]);
        let first = publish(&idx, &ns);
        assert!(first
            .segments
            .iter()
            .all(|e| e.row_ids.is_some_and(|s| !s.f)));
        let before = row_ids_of(&dir, &ns, &first);
        assert_eq!(before.len(), 6);
        assert_eq!(first.next_row_id, 6);
        // The writer's own state took the committed spans: a second
        // publish with nothing new keeps them.
        let again = publish(&idx, &ns);
        assert_eq!(row_ids_of(&dir, &ns, &again), before);

        // A delete, then a merge of everything: survivors keep their ids,
        // the deleted one is gone, nothing is reissued.
        delete_id(&idx, &ns, "b");
        publish(&idx, &ns);
        assert!(idx.compact_namespace(&ns).unwrap().merged);
        let merged = publish(&idx, &ns);
        assert_eq!(merged.segments.len(), 1);
        assert!(
            merged.segments[0].row_ids.unwrap().f,
            "a merge writes row_ids.bin"
        );
        let after = row_ids_of(&dir, &ns, &merged);
        let mut expected = before.clone();
        expected.remove("b");
        assert_eq!(after, expected);
        assert_eq!(merged.next_row_id, 6, "a merge hands out no new ids");

        // An upsert: the old version's id dies, the new version gets a
        // fresh one. Then a merge of a file-span input with an implicit one.
        write_docs(&idx, &ns, &["a", "g"]);
        let upserted = publish(&idx, &ns);
        let ids = row_ids_of(&dir, &ns, &upserted);
        assert!(ids["a"] >= 6 && ids["g"] >= 6 && ids["a"] != ids["g"]);
        assert_eq!(ids["c"], before["c"]);
        assert!(idx.compact_namespace(&ns).unwrap().merged);
        let remerged = publish(&idx, &ns);
        assert_eq!(remerged.segments.len(), 1);
        assert_eq!(row_ids_of(&dir, &ns, &remerged), ids);
        kosha_core::row_ids::set_namespace_ivf_enabled_for_tests(None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A merge whose input row ids cannot be read (a hole, e.g. after a
    /// rollback) publishes its output without a span: every document gets
    /// a fresh id, none is left without one, none is reused.
    #[test]
    fn a_merge_with_a_hole_gives_its_output_fresh_row_ids() {
        let _switch = ROW_ID_SWITCH.lock().unwrap_or_else(|e| e.into_inner());
        kosha_core::row_ids::set_namespace_ivf_enabled_for_tests(Some(true));
        let dir = rebase_dir("rowids-hole");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        opt_in_row_ids(&idx, &ns);
        write_docs(&idx, &ns, &["a", "b"]);
        write_docs(&idx, &ns, &["c"]);
        publish(&idx, &ns);
        assert!(idx.compact_namespace(&ns).unwrap().merged);
        let merged = publish(&idx, &ns);
        let before = row_ids_of(&dir, &ns, &merged);
        let counter = merged.next_row_id;
        // Lose the merged segment's row-id file, then merge it again.
        let seg = merged.segment_dir(&dir, &ns, &merged.segments[0].segment_id);
        std::fs::remove_file(seg.join(kosha_core::row_ids::ROW_IDS_FILE)).unwrap();
        write_docs(&idx, &ns, &["d"]);
        publish(&idx, &ns);
        assert!(idx.compact_namespace(&ns).unwrap().merged);
        let remerged = publish(&idx, &ns);
        assert_eq!(remerged.segments.len(), 1);
        assert!(
            !remerged.segments[0].row_ids.unwrap().f,
            "fresh implicit span"
        );
        let after = row_ids_of(&dir, &ns, &remerged);
        assert_eq!(after.len(), 4);
        assert!(
            after.values().all(|&id| id >= counter),
            "{after:?} vs {before:?}"
        );
        kosha_core::row_ids::set_namespace_ivf_enabled_for_tests(None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_merge_waits_for_its_inputs_row_ids() {
        let _switch = ROW_ID_SWITCH.lock().unwrap_or_else(|e| e.into_inner());
        kosha_core::row_ids::set_namespace_ivf_enabled_for_tests(Some(true));
        let dir = rebase_dir("rowids-defer");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        opt_in_row_ids(&idx, &ns);
        write_docs(&idx, &ns, &["a", "b"]);
        write_docs(&idx, &ns, &["c"]);
        // Nothing published yet: no input has a span, so no merge.
        let deferred = idx.compact_namespace(&ns).unwrap();
        assert!(!deferred.merged);
        assert_eq!(idx.manifest(&ns).unwrap().segments.len(), 2);
        let published = publish(&idx, &ns);
        let before = row_ids_of(&dir, &ns, &published);
        assert!(idx.compact_namespace(&ns).unwrap().merged);
        let merged = publish(&idx, &ns);
        assert_eq!(row_ids_of(&dir, &ns, &merged), before);
        kosha_core::row_ids::set_namespace_ivf_enabled_for_tests(None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_writer_that_loses_the_cas_reassigns_row_ids_from_the_winner() {
        let _switch = ROW_ID_SWITCH.lock().unwrap_or_else(|e| e.into_inner());
        kosha_core::row_ids::set_namespace_ivf_enabled_for_tests(Some(true));
        let dir = rebase_dir("rowids-cas");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        opt_in_row_ids(&idx, &ns);
        write_docs(&idx, &ns, &["a", "b"]);
        let base = commit(&idx, &ns);
        assert_eq!(
            base.next_row_id, 0,
            "commit() returns the pre-assignment snapshot"
        );
        let committed = idx.manifest(&ns).unwrap();
        assert_eq!(committed.next_row_id, 2);

        // This writer's next publication assigns 2..5 on its snapshot...
        write_docs(&idx, &ns, &["c", "d", "e"]);
        let (_, lost) = idx.prepare_publication(&ns).unwrap().unwrap();
        let lost_span = lost.segments.last().unwrap().row_ids.unwrap();
        assert_eq!(lost_span.lo, 2);
        // ...but another writer's commit won the CAS with ids 2..11.
        let mut remote = committed.clone();
        remote.version = lost.version + 5;
        let other = foreign(&mut remote, "other-writer-000001", 10);
        remote.assign_row_ids();
        let other_span = remote
            .segments
            .iter()
            .find(|e| e.segment_id == other)
            .unwrap()
            .row_ids
            .unwrap();
        assert_eq!((other_span.lo, other_span.hi), (2, 11));
        // The winner also published a namespace index: a rebase keeps it.
        let reference = kosha_core::row_ids::VectorIndexRef {
            generation: 7,
            prefix: "ns/ivf/v/g7".into(),
            dim: 4,
            metric: kosha_core::DistanceMetric::Cosine,
            cells: 1,
            clusters: 1,
            docs: 12,
            covered_below: 12,
            built_from_version: remote.version,
            bytes: 1,
            built_at_ms: 7,
        };
        remote.vector_indexes.insert("v".into(), reference.clone());
        assert_eq!(
            idx.rebase_onto(&ns, remote).unwrap(),
            RebaseOutcome::Rebased
        );
        // The retry assigns after the winner's ids, never inside them.
        let (_, retry) = idx.prepare_publication(&ns).unwrap().unwrap();
        idx.acknowledge_manifest(&ns, &retry).unwrap();
        let mine = retry
            .segments
            .iter()
            .find(|e| e.segment_id == lost.segments.last().unwrap().segment_id)
            .unwrap()
            .row_ids
            .unwrap();
        assert_eq!((mine.lo, mine.hi), (12, 14));
        assert_eq!(retry.next_row_id, 15);
        assert_eq!(retry.vector_indexes.get("v"), Some(&reference));
        kosha_core::row_ids::set_namespace_ivf_enabled_for_tests(None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_namespace_that_does_not_opt_in_gets_no_row_ids() {
        let _switch = ROW_ID_SWITCH.lock().unwrap_or_else(|e| e.into_inner());
        for switch in [Some(true), Some(false)] {
            kosha_core::row_ids::set_namespace_ivf_enabled_for_tests(switch);
            let dir = rebase_dir("rowids-off");
            let ns = NamespaceId("ns".into());
            let idx = Indexer::new(dir.clone());
            if switch == Some(false) {
                // Opted in, but the process switch is off.
                opt_in_row_ids(&idx, &ns);
            }
            write_docs(&idx, &ns, &["a", "b"]);
            write_docs(&idx, &ns, &["c"]);
            publish(&idx, &ns);
            assert!(idx.compact_namespace(&ns).unwrap().merged);
            let m = publish(&idx, &ns);
            assert!(m.segments.iter().all(|e| e.row_ids.is_none()));
            assert_eq!(m.next_row_id, 0);
            let json = serde_json::to_string(&m).unwrap();
            assert!(
                !json.contains("\"rid\"") && !json.contains("next_row_id"),
                "{json}"
            );
            let seg = m.segment_dir(&dir, &ns, &m.segments[0].segment_id);
            assert!(!seg.join(kosha_core::row_ids::ROW_IDS_FILE).exists());
            let _ = std::fs::remove_dir_all(&dir);
        }
        kosha_core::row_ids::set_namespace_ivf_enabled_for_tests(None);
    }

    #[test]
    fn rebase_replays_unpublished_segments_and_deletes_onto_a_newer_remote() {
        let dir = rebase_dir("replay");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        write_docs(&idx, &ns, &["a", "b"]);
        let base = commit(&idx, &ns);
        let s1 = base.segments[0].segment_id.clone();

        // Unpublished local work: a new segment and a delete in s1.
        write_docs(&idx, &ns, &["c"]);
        delete_id(&idx, &ns, "a");
        let local = idx.publication_snapshot(&ns).unwrap().1;
        let a_seq = *local.tombstones[&s1].iter().next().unwrap();

        // Meanwhile another writer published a segment and deleted "b".
        let mut remote = base.clone();
        remote.version = base.version + 1;
        let other = foreign(&mut remote, "other-writer-000001", 3);
        remote
            .tombstones
            .insert(s1.clone(), HashSet::from([1 - a_seq]));
        remote.tombstones.insert(other.clone(), HashSet::from([2]));
        remote.wal_origin = Some("other-writer".into());
        remote.wal_checkpoint = 77;

        assert_eq!(
            idx.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        let (expected, rebased) = idx.publication_snapshot(&ns).unwrap();
        assert_eq!(
            expected, remote.version,
            "CAS must target the remote version"
        );
        assert!(rebased.version > remote.version);
        assert_eq!(
            segment_ids(&rebased),
            segment_ids(&local)
                .union(&HashSet::from([other.clone()]))
                .cloned()
                .collect::<HashSet<_>>()
        );
        assert_eq!(rebased.tombstones[&s1], HashSet::from([0, 1]));
        assert_eq!(rebased.tombstones[&other], HashSet::from([2]));
        assert_eq!(
            rebased.wal_origin, local.wal_origin,
            "checkpoint stays this writer's"
        );
        assert_eq!(rebased.wal_checkpoint, local.wal_checkpoint);

        // Publishing the rebase makes it the base; nothing left to rebase.
        commit(&idx, &ns);
        let mut newer = idx.publication_snapshot(&ns).unwrap().1;
        newer.version += 1;
        assert_eq!(
            idx.rebase_onto(&ns, newer.clone()).unwrap(),
            RebaseOutcome::Adopted
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    fn copy_dir(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_dir(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }

    /// #254: a compaction-only writer (the `indexer` role) has no WAL
    /// records. Its compaction keeps the ingest writer's WAL checkpoint and
    /// origin, and so does its rebase onto a newer ingest publish: the
    /// published manifest must keep telling the ingest writer which of its
    /// WAL records are covered, or a restart would replay (or keep) them
    /// wrongly.
    #[test]
    fn compaction_writer_rebase_keeps_the_remote_wal_checkpoint_and_origin() {
        let ingest_dir = rebase_dir("wal-ingest");
        let compactor_dir = rebase_dir("wal-compactor");
        let ns = NamespaceId("ns".into());
        let ingest = Indexer::new(ingest_dir.clone());
        write_docs(&ingest, &ns, &["a"]);
        write_docs(&ingest, &ns, &["b"]);
        write_docs(&ingest, &ns, &["c"]);
        let base = commit(&ingest, &ns);
        let ingest_origin = base.wal_origin.clone();
        assert!(ingest_origin.is_some() && base.wal_checkpoint > 0);

        // The compactor installs the committed manifest (segments come from
        // object storage; here, a copy of the ingest's directory).
        copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
        let compactor = Indexer::new(compactor_dir.clone());
        assert_ne!(
            Some(compactor.wal.primary_origin().to_owned()),
            ingest_origin
        );
        compactor.restore_manifest(ns.clone(), base.clone());
        let result = compactor
            .compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        assert!(result.merged);
        let compacted = compactor.publication_snapshot(&ns).unwrap().1;
        assert_eq!(compacted.wal_origin, ingest_origin);
        assert_eq!(compacted.wal_checkpoint, base.wal_checkpoint);

        // Meanwhile the ingest writer flushed and published again.
        write_docs(&ingest, &ns, &["d"]);
        let remote = commit(&ingest, &ns);
        assert!(remote.wal_checkpoint > base.wal_checkpoint);

        assert_eq!(
            compactor.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        let (expected, rebased) = compactor.publication_snapshot(&ns).unwrap();
        assert_eq!(expected, remote.version);
        assert_eq!(
            rebased.wal_origin, remote.wal_origin,
            "origin stays the ingest's"
        );
        assert_eq!(
            rebased.wal_checkpoint, remote.wal_checkpoint,
            "checkpoint stays the ingest's"
        );
        // The merge output replaced the three inputs; the ingest's new
        // segment is kept.
        let base_ids = segment_ids(&base);
        let ids = segment_ids(&rebased);
        assert!(ids.is_disjoint(&base_ids));
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&remote.segments.last().unwrap().segment_id));
        let docs: u32 = rebased.segments.iter().map(|e| e.doc_count).sum();
        assert_eq!(docs, 4);
        let _ = std::fs::remove_dir_all(ingest_dir);
        let _ = std::fs::remove_dir_all(compactor_dir);
    }

    #[test]
    fn rebase_without_local_changes_adopts_the_remote_manifest() {
        let dir = rebase_dir("adopt");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        write_docs(&idx, &ns, &["a"]);
        let mut remote = commit(&idx, &ns);
        remote.version += 3;
        foreign(&mut remote, "other-000001", 1);
        assert_eq!(
            idx.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Adopted
        );
        let (expected, adopted) = idx.publication_snapshot(&ns).unwrap();
        assert_eq!(
            (expected, adopted.version),
            (remote.version, remote.version)
        );
        assert_eq!(segment_ids(&adopted), segment_ids(&remote));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn rebase_keeps_a_local_schema_change_and_otherwise_the_remote_schema() {
        let schema = |analyzer: &str| kosha_core::NamespaceSchema {
            default_analyzer: vec![analyzer.to_owned()],
            ..Default::default()
        };
        let dir = rebase_dir("schema");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        write_docs(&idx, &ns, &["a"]);
        let base = commit(&idx, &ns);

        // Unpublished local data, while another writer set a schema: the
        // rebase must not drop the remote's schema.
        write_docs(&idx, &ns, &["b"]);
        let mut remote = base.clone();
        remote.version = base.version + 1;
        remote.schema = Some(schema("standard@2"));
        remote.wal_origin = Some("other-writer".into());
        assert_eq!(
            idx.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        let rebased = idx.publication_snapshot(&ns).unwrap().1;
        assert_eq!(rebased.schema, Some(schema("standard@2")));
        let published = commit(&idx, &ns);

        // A schema set locally since the last publication wins over the
        // remote's (it is the newer admin action).
        assert!(idx.set_schema(&ns, schema("whitespace")).unwrap());
        let mut remote = published.clone();
        remote.version = published.version + 1;
        remote.schema = Some(schema("keyword"));
        remote.wal_origin = Some("other-writer".into());
        assert_eq!(
            idx.rebase_onto(&ns, remote).unwrap(),
            RebaseOutcome::Rebased
        );
        let rebased = idx.publication_snapshot(&ns).unwrap().1;
        assert_eq!(rebased.schema, Some(schema("whitespace")));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A namespace schema with `meta` store-only (`indexed: false`), or
    /// with `meta` indexed again.
    fn meta_schema(store_only: bool) -> kosha_core::NamespaceSchema {
        let mut schema = kosha_core::NamespaceSchema {
            honours_indexed: true,
            ..Default::default()
        };
        schema.fields.insert(
            "meta".into(),
            kosha_core::FieldSchema {
                indexed: Some(!store_only),
                ..Default::default()
            },
        );
        schema
    }

    fn write_meta(idx: &Indexer, ns: &NamespaceId, ids: &[&str]) {
        idx.index_documents(
            ns.clone(),
            ids.iter()
                .map(|id| Document {
                    id: DocumentId((*id).into()),
                    fields: vec![Field::keyword("id", *id), Field::keyword("meta", "x")],
                })
                .collect(),
        )
        .unwrap();
        idx.flush_namespace(ns).unwrap();
    }

    fn meta_filter() -> FilterClause {
        serde_json::from_value(serde_json::json!({"term": {"meta": "x"}})).unwrap()
    }

    /// Enabling indexing on a store-only field lists every segment written
    /// before as reindex-pending: a delete-by-query on the field is refused
    /// (it would leave their documents), documents written afterwards are
    /// indexed, and once compaction has rewritten the old segments the
    /// list is empty and the delete reaches every document.
    #[test]
    fn enabling_indexing_lists_old_segments_until_compaction_rewrites_them() {
        let dir = rebase_dir("reindex-pending");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        idx.set_schema(&ns, meta_schema(true)).unwrap();
        write_meta(&idx, &ns, &["a"]);
        write_meta(&idx, &ns, &["b"]);
        let before = idx.manifest_cloned(&ns).unwrap();
        assert!(before.reindex_pending.is_empty());
        let old: BTreeSet<SegmentId> = segment_ids(&before).into_iter().collect();
        assert_eq!(old.len(), 2);
        // Footers record what they hold store-only.
        for id in &old {
            let footer = before.segment_footer(id).expect("footer");
            assert!(footer.unindexed_fields.contains("meta"), "{footer:?}");
        }

        idx.set_schema(&ns, meta_schema(false)).unwrap();
        let flipped = idx.manifest_cloned(&ns).unwrap();
        assert_eq!(flipped.reindex_pending.get("meta"), Some(&old));
        assert_eq!(
            flipped.min_reader_version,
            Some(kosha_core::reindex::REINDEX_PENDING_READER_VERSION)
        );
        let err = idx
            .delete_by_query(&ns, &flipped, &meta_filter())
            .unwrap_err();
        assert!(
            matches!(&err, KoshaError::ReindexPending { field, segments: 2 } if field == "meta"),
            "{err}"
        );

        // Written after the flip: indexed, not pending.
        write_meta(&idx, &ns, &["c"]);
        let after = idx.manifest_cloned(&ns).unwrap();
        assert_eq!(after.segments.len(), 3);
        assert_eq!(after.reindex_pending.get("meta"), Some(&old));

        let result = idx.compact_namespace(&ns).unwrap();
        assert!(result.merged);
        let compacted = idx.manifest_cloned(&ns).unwrap();
        assert!(compacted.reindex_pending.is_empty(), "{compacted:?}");
        assert_eq!(compacted.min_reader_version, None);
        assert_eq!(compacted.reindex_pending_counts().len(), 0);
        assert_eq!(
            idx.delete_by_query(&ns, &compacted, &meta_filter())
                .unwrap(),
            3
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Setting `indexed: false` again clears the field's pending segments,
    /// and a segment whose flush wrote the field store-only but published
    /// after indexing was enabled is listed by its footer.
    #[test]
    fn pending_segments_follow_the_schema_and_footers() {
        let dir = rebase_dir("reindex-flip-back");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        idx.set_schema(&ns, meta_schema(true)).unwrap();
        write_meta(&idx, &ns, &["a"]);
        idx.set_schema(&ns, meta_schema(false)).unwrap();
        assert_eq!(idx.manifest_cloned(&ns).unwrap().reindex_pending.len(), 1);
        idx.set_schema(&ns, meta_schema(true)).unwrap();
        let back = idx.manifest_cloned(&ns).unwrap();
        assert!(back.reindex_pending.is_empty());
        assert_eq!(back.min_reader_version, None);

        // The publish hook: a footer naming `meta` store-only, published
        // while the schema indexes it, is listed.
        idx.set_schema(&ns, meta_schema(false)).unwrap();
        let mut manifest = idx.manifest_cloned(&ns).unwrap();
        manifest.reindex_pending.clear();
        let id = manifest.segments[0].segment_id.clone();
        manifest.note_segment_indexing(&id, &["meta".to_string()].into());
        assert_eq!(manifest.reindex_pending_for("meta"), Some(("meta", 1)));
        // A field the schema leaves out is indexed (the default): listed.
        manifest.note_segment_indexing(&id, &["other".to_string()].into());
        assert_eq!(manifest.reindex_pending_for("other"), Some(("other", 1)));
        // A field the schema still holds store-only: not listed.
        manifest.schema = Some(meta_schema(true));
        manifest.reindex_pending.clear();
        manifest.note_segment_indexing(&id, &["meta".to_string()].into());
        assert!(manifest.reindex_pending.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A rebase keeps the remote's pending segments and this writer's, and
    /// drops those no longer listed.
    #[test]
    fn rebase_unions_reindex_pending_segments() {
        let dir = rebase_dir("reindex-rebase");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        idx.set_schema(&ns, meta_schema(true)).unwrap();
        write_meta(&idx, &ns, &["a"]);
        let base = commit(&idx, &ns);
        let local_segment = base.segments[0].segment_id.clone();

        // Unpublished local flip; the other writer published a segment and
        // listed it (with a stale id that it no longer lists).
        idx.set_schema(&ns, meta_schema(false)).unwrap();
        let mut remote = base.clone();
        remote.version = base.version + 1;
        remote.wal_origin = Some("other-writer".into());
        remote.schema = Some(meta_schema(false));
        let theirs = foreign(&mut remote, "ns-remote-seg", 1);
        remote.reindex_pending.insert(
            "meta".into(),
            [theirs.clone(), SegmentId("gone".into())].into(),
        );
        assert_eq!(
            idx.rebase_onto(&ns, remote).unwrap(),
            RebaseOutcome::Rebased
        );
        let rebased = idx.publication_snapshot(&ns).unwrap().1;
        let want: BTreeSet<SegmentId> = [local_segment, theirs].into();
        assert_eq!(rebased.reindex_pending.get("meta"), Some(&want));
        assert_eq!(
            rebased.min_reader_version,
            Some(kosha_core::reindex::REINDEX_PENDING_READER_VERSION)
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn rebase_aborts_when_a_remote_compaction_removed_a_locally_deleted_segment() {
        let dir = rebase_dir("remote-compaction");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        write_docs(&idx, &ns, &["a", "b"]);
        let base = commit(&idx, &ns);
        delete_id(&idx, &ns, "a");
        let before = idx.publication_snapshot(&ns).unwrap();

        // The other writer compacted s1 away before seeing the delete, and
        // its output is not on this writer's disk: the delete cannot be
        // re-applied to it.
        let mut remote = base.clone();
        remote.version += 1;
        remote.segments.clear();
        foreign(&mut remote, "ns-compact-remote", 2);

        let err = idx.rebase_onto(&ns, remote).unwrap_err();
        assert!(matches!(err, KoshaError::ManifestConflict { .. }), "{err}");
        let after = idx.publication_snapshot(&ns).unwrap();
        assert_eq!(after.0, before.0, "abort must leave the CAS anchor alone");
        assert!(
            after.1.same_contents(&before.1),
            "abort must not touch local state"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Live `(segment, doc id)` pairs of `manifest`, read from `dir`.
    fn live_docs(dir: &Path, ns: &NamespaceId, manifest: &Manifest) -> Vec<(SegmentId, String)> {
        let mut live = Vec::new();
        for entry in &manifest.segments {
            let reader = kosha_segment::SegmentReader::open_with_options(
                manifest.segment_dir(dir, ns, &entry.segment_id),
                false,
            )
            .unwrap();
            let dead = manifest.tombstones.get(&entry.segment_id);
            for meta in reader.iter_doc_meta() {
                if !dead.is_some_and(|ids| ids.contains(&meta.doc_seq)) {
                    live.push((entry.segment_id.clone(), meta.doc_id.to_owned()));
                }
            }
        }
        live.sort_by(|a, b| a.1.cmp(&b.1));
        live
    }

    /// The live sequence: the ingest writer upserts an id whose old copy
    /// is in a published segment (an unpublished delete on it) while the
    /// indexer compacts that segment away and publishes first. The rebase
    /// must re-apply the delete to the compaction output instead of
    /// aborting (every retry aborted identically, a 409 loop that survived
    /// restarts), keep the new version, and resurrect nothing.
    #[test]
    fn rebase_reapplies_unpublished_deletes_onto_a_remote_compaction_output() {
        let ingest_dir = rebase_dir("retarget-ingest");
        let compactor_dir = rebase_dir("retarget-compactor");
        let ns = NamespaceId("ns".into());
        let ingest = Indexer::new(ingest_dir.clone());
        write_docs(&ingest, &ns, &["a", "b"]);
        write_docs(&ingest, &ns, &["c", "d"]);
        delete_id(&ingest, &ns, "d");
        let base = commit(&ingest, &ns);

        // The indexer compacts both published segments.
        copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
        let compactor = Indexer::new(compactor_dir.clone());
        compactor.restore_manifest(ns.clone(), base.clone());
        assert!(
            compactor
                .compact_namespace_with_options(&ns, CompactOptions::full())
                .unwrap()
                .merged
        );
        let remote = commit(&compactor, &ns);
        assert!(segment_ids(&remote).is_disjoint(&segment_ids(&base)));

        // Meanwhile the ingest writer replaced "a" and deleted "c": both
        // are unpublished deletes on the segments the indexer retired.
        write_docs(&ingest, &ns, &["a"]);
        delete_id(&ingest, &ns, "c");
        let local = ingest.publication_snapshot(&ns).unwrap().1;
        let upsert = segment_ids(&local)
            .difference(&segment_ids(&base))
            .next()
            .unwrap()
            .clone();

        // The rebase reads the ids of the removed segments, then of the
        // compaction output, which is fetched first.
        assert_eq!(
            ingest.rebase_reads(&ns, &remote),
            base.segments
                .iter()
                .map(|e| base.segment_dir(&ingest_dir, &ns, &e.segment_id))
                .chain(remote.segments.iter().map(|e| remote.segment_dir(
                    &ingest_dir,
                    &ns,
                    &e.segment_id
                )))
                .collect::<Vec<_>>()
        );
        for entry in &remote.segments {
            copy_dir(
                &remote.segment_dir(&compactor_dir, &ns, &entry.segment_id),
                &remote.segment_dir(&ingest_dir, &ns, &entry.segment_id),
            );
        }
        assert_eq!(
            ingest.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        let (expected, rebased) = ingest.publication_snapshot(&ns).unwrap();
        assert_eq!(expected, remote.version);
        let output = remote.segments[0].segment_id.clone();
        assert_eq!(
            live_docs(&ingest_dir, &ns, &rebased),
            vec![(upsert.clone(), "a".into()), (output.clone(), "b".into())],
            "the new \"a\" survives, the old \"a\" and \"c\" stay deleted, \"d\" is not resurrected"
        );
        commit(&ingest, &ns);
        assert_eq!(ingest.rebase_reads(&ns, &remote), Vec::<PathBuf>::new());
        let _ = std::fs::remove_dir_all(ingest_dir);
        let _ = std::fs::remove_dir_all(compactor_dir);
    }

    /// Keep only a segment's id files ([`kosha_segment::DOC_ID_FILES`]) in
    /// `dir`: what a writer that built its id index from id files (#832, a
    /// WAL-indexer takeover) has of a segment it never read whole.
    fn strip_to_id_files(dir: &Path) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if !kosha_segment::DOC_ID_FILES.contains(&name.as_str()) {
                if path.is_dir() {
                    std::fs::remove_dir_all(&path).unwrap();
                } else {
                    std::fs::remove_file(&path).unwrap();
                }
            }
        }
    }

    /// A rebase onto a remote compaction that lands while a delete by
    /// filter is reading its segments (`rebase_onto` takes `compact` and
    /// `state`, not `mutation`, so the scan does not exclude it). The
    /// delete must neither tombstone the retired inputs nor lose a match:
    /// it scans again, and only what the rebase changed (the merge output),
    /// keeping its result for the local segment the rebase kept.
    #[test]
    fn a_rebase_mid_delete_scan_rescans_only_the_segments_it_changed() {
        struct Hook {
            held: Mutex<Vec<PathBuf>>,
            first: Mutex<Option<Box<dyn FnOnce() + Send>>>,
        }
        impl SegmentFetcher for Hook {
            fn hold_segment(
                &self,
                _namespace: &NamespaceId,
                segment_dir: &Path,
            ) -> Result<SegmentHold, KoshaError> {
                self.held.lock().unwrap().push(segment_dir.to_path_buf());
                let first = self.first.lock().unwrap().take();
                if let Some(first) = first {
                    first();
                }
                Ok(Box::new(()))
            }
        }

        let ingest_dir = rebase_dir("delete-scan-ingest");
        let compactor_dir = rebase_dir("delete-scan-compactor");
        let ns = NamespaceId("ns".into());
        let ingest = Arc::new(Indexer::new(ingest_dir.clone()));
        write_docs(&ingest, &ns, &["a"]);
        write_docs(&ingest, &ns, &["b"]);
        write_docs(&ingest, &ns, &["c"]);
        let base = commit(&ingest, &ns);
        copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
        let compactor = Indexer::new(compactor_dir.clone());
        compactor.restore_manifest(ns.clone(), base.clone());
        assert!(
            compactor
                .compact_namespace_with_options(&ns, CompactOptions::full())
                .unwrap()
                .merged
        );
        let remote = commit(&compactor, &ns);
        for entry in &remote.segments {
            copy_dir(
                &remote.segment_dir(&compactor_dir, &ns, &entry.segment_id),
                &remote.segment_dir(&ingest_dir, &ns, &entry.segment_id),
            );
        }
        // Local and unpublished: the rebase keeps it.
        write_docs(&ingest, &ns, &["d"]);
        let local = ingest.publication_snapshot(&ns).unwrap().1;
        let kept = segment_ids(&local)
            .difference(&segment_ids(&base))
            .next()
            .unwrap()
            .clone();
        let kept_dir = local.segment_dir(&ingest_dir, &ns, &kept);

        let hook = Arc::new(Hook {
            held: Mutex::new(Vec::new()),
            first: Mutex::new(None),
        });
        let weak = Arc::downgrade(&ingest);
        let (rebase_ns, rebase_to) = (ns.clone(), remote.clone());
        *hook.first.lock().unwrap() = Some(Box::new(move || {
            let ingest = weak.upgrade().unwrap();
            assert_eq!(
                ingest.rebase_onto(&rebase_ns, rebase_to).unwrap(),
                RebaseOutcome::Rebased
            );
        }));
        ingest.set_segment_fetcher(hook.clone());

        let filter: FilterClause =
            serde_json::from_value(serde_json::json!({"terms": {"id": ["b", "d"]}})).unwrap();
        let manifest = ingest.manifest(&ns).unwrap();
        assert_eq!(ingest.delete_by_query(&ns, &manifest, &filter).unwrap(), 2);

        assert!(hook.first.lock().unwrap().is_none(), "the rebase ran");
        let held = hook.held.lock().unwrap().clone();
        let output_dir = remote.segment_dir(&ingest_dir, &ns, &remote.segments[0].segment_id);
        assert_eq!(
            held.iter().filter(|dir| **dir == kept_dir).count(),
            1,
            "the kept segment is scanned once: {held:?}"
        );
        assert_eq!(
            held.iter().filter(|dir| **dir == output_dir).count(),
            1,
            "the merge output is scanned on the rescan: {held:?}"
        );
        let rebased = ingest.publication_snapshot(&ns).unwrap().1;
        let mut live: Vec<String> = live_docs(&ingest_dir, &ns, &rebased)
            .into_iter()
            .map(|(_, id)| id)
            .collect();
        live.sort();
        assert_eq!(live, vec!["a".to_string(), "c".to_string()]);
        let _ = std::fs::remove_dir_all(ingest_dir);
        let _ = std::fs::remove_dir_all(compactor_dir);
    }

    /// A [`SegmentFetcher`] that records every fetch, whether it ran under a
    /// namespace write lock, and runs `on_fetch` (with the fetch's call
    /// number) at each `hold_documents`, the way a concurrent write would
    /// land between a partial replacement's lookup and its locks. Its
    /// segments are local; `hold_segment_if_local` says they are not, so a
    /// lookup that is not given held records would fetch.
    struct MovingBases {
        documents: Mutex<Vec<Vec<PathBuf>>>,
        segments: Mutex<Vec<PathBuf>>,
        under_lock: std::sync::atomic::AtomicU32,
        on_fetch: Mutex<Option<FetchHook>>,
    }

    /// What [`MovingBases`] runs at each `hold_documents`.
    type FetchHook = Box<dyn FnMut(usize) + Send>;

    impl MovingBases {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                documents: Mutex::new(Vec::new()),
                segments: Mutex::new(Vec::new()),
                under_lock: std::sync::atomic::AtomicU32::new(0),
                on_fetch: Mutex::new(None),
            })
        }

        fn note_lock(&self) {
            if write_stats::holds_write_lock() {
                self.under_lock
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }

    impl SegmentFetcher for MovingBases {
        fn hold_segment(
            &self,
            _namespace: &NamespaceId,
            segment_dir: &Path,
        ) -> Result<SegmentHold, KoshaError> {
            self.note_lock();
            self.segments
                .lock()
                .unwrap()
                .push(segment_dir.to_path_buf());
            Ok(Box::new(()))
        }

        fn hold_documents(
            &self,
            _namespace: &NamespaceId,
            segments: &[(PathBuf, Vec<u32>)],
        ) -> Result<SegmentHold, KoshaError> {
            self.note_lock();
            let call = {
                let mut documents = self.documents.lock().unwrap();
                documents.push(segments.iter().map(|(dir, _)| dir.clone()).collect());
                documents.len()
            };
            // Taken out while it runs: it writes through the indexer.
            let hook = self.on_fetch.lock().unwrap().take();
            if let Some(mut hook) = hook {
                hook(call);
                *self.on_fetch.lock().unwrap() = Some(hook);
            }
            Ok(Box::new(()))
        }
    }

    /// Collects every write request's [`write_stats::WriteTrace`].
    #[derive(Default)]
    struct Traces(Mutex<Vec<(write_stats::WriteKind, write_stats::WriteTrace)>>);

    impl write_stats::WriteObserver for Traces {
        fn write_request(
            &self,
            _namespace: &NamespaceId,
            kind: write_stats::WriteKind,
            trace: &write_stats::WriteTrace,
        ) {
            self.0.lock().unwrap().push((kind, trace.clone()));
        }
    }

    fn upsert_extra(idx: &Indexer, ns: &NamespaceId, id: &str, extra: &str) {
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId(id.into()),
                fields: vec![Field::keyword("id", id), Field::keyword("extra", extra)],
            }],
        )
        .unwrap();
        idx.flush_namespace(ns).unwrap();
    }

    fn patch_tag(id: &str) -> (Document, Vec<String>) {
        (
            Document {
                id: DocumentId(id.into()),
                fields: vec![Field::keyword("tag", "patched")],
            },
            Vec::new(),
        )
    }

    fn field_of(fields: &[kosha_core::Field], name: &str) -> Option<String> {
        fields
            .iter()
            .rev()
            .find(|f| f.name == name)
            .map(|f| f.value.clone())
    }

    /// instr: a delete by ids reports what it did under its namespace
    /// write locks: the segments it opened for the deleted copies' bytes,
    /// and stage times that never add up to more than the hold.
    #[test]
    fn a_delete_by_ids_trace_splits_its_lock_hold_into_stages() {
        let dir = rebase_dir("delete-hold-stages");
        let ns = NamespaceId("ns".into());
        let idx = Arc::new(Indexer::new(dir.clone()));
        write_docs(&idx, &ns, &["a", "b"]);
        write_docs(&idx, &ns, &["c"]);
        write_docs(&idx, &ns, &["d"]);
        let traces = Arc::new(Traces::default());
        idx.set_write_observer(traces.clone());
        let ids: Vec<DocumentId> = ["a", "c", "d"]
            .iter()
            .map(|id| DocumentId((*id).into()))
            .collect();
        let deleted = idx.delete_by_ids_measured(&ns, &ids, Vec::new()).unwrap();
        assert_eq!(deleted.documents, 3);
        let traces = traces.0.lock().unwrap().clone();
        let (_, trace) = traces
            .iter()
            .find(|(kind, _)| *kind == write_stats::WriteKind::Delete)
            .expect("a delete trace");
        assert_eq!(
            trace.hold_segments, 3,
            "one open per segment holding a target"
        );
        let staged: std::time::Duration = trace.hold_stages.iter().sum();
        assert!(staged <= trace.lock_hold, "{trace:?}");
        assert!(
            !trace.hold_stages[write_stats::HoldStage::SegmentScan as usize].is_zero(),
            "{trace:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A partial replacement fetches its merge bases with no namespace
    /// lock held, then checks under the locks that they are still the
    /// newest copies. A concurrent upsert that lands in between (here,
    /// flushed to a new segment from inside the fetch) moves the base: the
    /// patch lets go of the locks, fetches the new copy, and merges onto
    /// it, keeping the concurrent upsert's fields. Nothing is fetched under
    /// a lock, and the trace counts the one re-resolution.
    #[test]
    fn a_patch_base_that_moves_after_its_fetch_is_fetched_again_before_the_locks() {
        let dir = rebase_dir("moving-base");
        let ns = NamespaceId("ns".into());
        let idx = Arc::new(Indexer::new(dir.clone()));
        write_docs(&idx, &ns, &["a"]);
        write_docs(&idx, &ns, &["b"]);
        let fetcher = MovingBases::new();
        let weak = Arc::downgrade(&idx);
        let hook_ns = ns.clone();
        *fetcher.on_fetch.lock().unwrap() = Some(Box::new(move |call| {
            if call == 1 {
                upsert_extra(&weak.upgrade().unwrap(), &hook_ns, "a", "concurrent");
            }
        }));
        idx.set_segment_fetcher(fetcher.clone());
        let traces = Arc::new(Traces::default());
        idx.set_write_observer(traces.clone());
        let before = idx.manifest(&ns).unwrap();

        let (written, _) = idx
            .replace_documents_with_options(ns.clone(), vec![patch_tag("a")], false)
            .unwrap();
        assert_eq!(written, 1);

        let fetches = fetcher.documents.lock().unwrap().clone();
        assert_eq!(
            fetches.len(),
            2,
            "fetched again after the move: {fetches:?}"
        );
        let old_dir = before.segment_dir(&dir, &ns, &before.segments[0].segment_id);
        assert_eq!(fetches[0], vec![old_dir.clone()]);
        assert_ne!(
            fetches[1],
            vec![old_dir],
            "the second fetch is the new copy"
        );
        assert_eq!(
            fetcher.under_lock.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a fetch ran under a namespace write lock"
        );
        let latest = idx
            .latest_fields_for(&ns, &[DocumentId("a".into())], None)
            .unwrap();
        let fields = &latest[&DocumentId("a".into())];
        assert_eq!(field_of(fields, "tag").as_deref(), Some("patched"));
        assert_eq!(
            field_of(fields, "extra").as_deref(),
            Some("concurrent"),
            "merged onto the copy that landed between the fetch and the locks"
        );
        let traces = traces.0.lock().unwrap().clone();
        let patch = traces
            .iter()
            .find(|(kind, _)| *kind == write_stats::WriteKind::Patch)
            .map(|(_, trace)| trace.clone())
            .unwrap();
        assert_eq!(patch.resolve_retries, 1, "{patch:?}");
        assert_eq!(patch.fetches_locked, 0, "{patch:?}");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A partial replacement whose base moves at every attempt gives up
    /// after [`MERGE_BASE_ATTEMPTS`] with a retryable `SegmentNotFound`
    /// (409 `segment_retired`), applying nothing, rather than fetch under
    /// its locks or merge onto a stale copy.
    #[test]
    fn a_patch_whose_base_keeps_moving_gives_up_retryably() {
        let dir = rebase_dir("moving-base-forever");
        let ns = NamespaceId("ns".into());
        let idx = Arc::new(Indexer::new(dir.clone()));
        write_docs(&idx, &ns, &["a"]);
        let fetcher = MovingBases::new();
        let weak = Arc::downgrade(&idx);
        let hook_ns = ns.clone();
        *fetcher.on_fetch.lock().unwrap() = Some(Box::new(move |call| {
            upsert_extra(&weak.upgrade().unwrap(), &hook_ns, "a", &format!("v{call}"));
        }));
        idx.set_segment_fetcher(fetcher.clone());

        let error = idx
            .replace_documents_with_options(ns.clone(), vec![patch_tag("a")], false)
            .unwrap_err();
        assert!(matches!(error, KoshaError::SegmentNotFound(_)), "{error:?}");
        assert_eq!(
            fetcher.documents.lock().unwrap().len(),
            MERGE_BASE_ATTEMPTS as usize
        );
        *fetcher.on_fetch.lock().unwrap() = None;
        let latest = idx
            .latest_fields_for(&ns, &[DocumentId("a".into())], None)
            .unwrap();
        let fields = &latest[&DocumentId("a".into())];
        assert_eq!(field_of(fields, "tag"), None, "nothing applied");
        assert_eq!(
            field_of(fields, "extra"),
            Some(format!("v{MERGE_BASE_ATTEMPTS}"))
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A conditional write's lookup reads the records the write fetched
    /// and holds before its lock ([`Indexer::hold_latest_documents`]),
    /// without fetching the segment ([`Indexer::latest_fields_for_held`]),
    /// and returns what the plain lookup returns. A copy that moves after
    /// the hold is detected ([`Indexer::latest_documents_held`]), and a
    /// lookup over it fetches the segment rather than read a stale copy.
    #[test]
    fn a_conditional_lookup_reads_held_records_and_detects_a_moved_copy() {
        let dir = rebase_dir("held-lookup");
        let ns = NamespaceId("ns".into());
        let idx = Arc::new(Indexer::new(dir.clone()));
        write_docs(&idx, &ns, &["a", "b"]);
        upsert_extra(&idx, &ns, "c", "x");
        let ids: Vec<DocumentId> = ["a", "b", "c"]
            .iter()
            .map(|id| DocumentId((*id).into()))
            .collect();
        let expected = idx.latest_fields_for(&ns, &ids, Some("id")).unwrap();
        let fetcher = MovingBases::new();
        idx.set_segment_fetcher(fetcher.clone());

        let mut held = HeldDocuments::default();
        idx.hold_latest_documents(&ns, &ids, &mut held).unwrap();
        assert_eq!(fetcher.documents.lock().unwrap().len(), 1);
        assert!(idx.latest_documents_held(&ns, &ids, &held));
        let got = idx
            .latest_fields_for_held(&ns, &ids, Some("id"), Some(&held))
            .unwrap();
        let values = |found: &HashMap<DocumentId, Vec<kosha_core::Field>>| {
            let mut values: Vec<(String, Option<String>)> = found
                .iter()
                .map(|(id, fields)| (id.0.clone(), field_of(fields, "id")))
                .collect();
            values.sort();
            values
        };
        assert_eq!(values(&got), values(&expected));
        assert_eq!(values(&got).len(), 3);
        assert!(
            fetcher.segments.lock().unwrap().is_empty(),
            "the lookup fetched a segment it held the records of"
        );

        // A concurrent upsert moves "a": no longer held, and the lookup
        // over it fetches (here: holds) its new segment.
        upsert_extra(&idx, &ns, "a", "moved");
        assert!(!idx.latest_documents_held(&ns, &ids, &held));
        let got = idx
            .latest_fields_for_held(&ns, &ids, Some("extra"), Some(&held))
            .unwrap();
        assert_eq!(
            field_of(&got[&DocumentId("a".into())], "extra").as_deref(),
            Some("moved")
        );
        assert_eq!(fetcher.segments.lock().unwrap().len(), 1);
        // Holding again covers it.
        idx.hold_latest_documents(&ns, &ids, &mut held).unwrap();
        assert!(idx.latest_documents_held(&ns, &ids, &held));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The rebase above when this writer holds only the id files of the
    /// segments the remote compaction removed, and fetched only the id
    /// files of its output: a writer that took the namespace over from id
    /// files. Re-targeting needs only document ids and positions, so it
    /// rebases exactly as with whole segments. Opening the removed
    /// segments whole (`inverted.idx` …) aborted it with a conflict.
    #[test]
    fn rebase_onto_a_remote_compaction_reads_only_id_files() {
        let ingest_dir = rebase_dir("retarget-ids-ingest");
        let compactor_dir = rebase_dir("retarget-ids-compactor");
        let ns = NamespaceId("ns".into());
        let ingest = Indexer::new(ingest_dir.clone());
        write_docs(&ingest, &ns, &["a", "b"]);
        write_docs(&ingest, &ns, &["c", "d"]);
        delete_id(&ingest, &ns, "d");
        let base = commit(&ingest, &ns);

        copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
        let compactor = Indexer::new(compactor_dir.clone());
        compactor.restore_manifest(ns.clone(), base.clone());
        assert!(
            compactor
                .compact_namespace_with_options(&ns, CompactOptions::full())
                .unwrap()
                .merged
        );
        let remote = commit(&compactor, &ns);

        write_docs(&ingest, &ns, &["a"]);
        delete_id(&ingest, &ns, "c");
        let local = ingest.publication_snapshot(&ns).unwrap().1;
        let upsert = segment_ids(&local)
            .difference(&segment_ids(&base))
            .next()
            .unwrap()
            .clone();

        for entry in &base.segments {
            strip_to_id_files(&base.segment_dir(&ingest_dir, &ns, &entry.segment_id));
        }
        for entry in &remote.segments {
            let to = remote.segment_dir(&ingest_dir, &ns, &entry.segment_id);
            copy_dir(
                &remote.segment_dir(&compactor_dir, &ns, &entry.segment_id),
                &to,
            );
            strip_to_id_files(&to);
        }
        assert_eq!(
            ingest.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        // The whole output, to search what the rebase produced.
        for entry in &remote.segments {
            copy_dir(
                &remote.segment_dir(&compactor_dir, &ns, &entry.segment_id),
                &remote.segment_dir(&ingest_dir, &ns, &entry.segment_id),
            );
        }
        let rebased = ingest.publication_snapshot(&ns).unwrap().1;
        let output = remote.segments[0].segment_id.clone();
        assert_eq!(
            live_docs(&ingest_dir, &ns, &rebased),
            vec![(upsert, "a".into()), (output, "b".into())],
        );
        let _ = std::fs::remove_dir_all(ingest_dir);
        let _ = std::fs::remove_dir_all(compactor_dir);
    }

    /// A delete this writer cannot confirm as published (its CAS reply was
    /// lost, so the base under-counts deletes) must not take down a later
    /// copy of the same id that the remote compaction merged in.
    #[test]
    fn rebase_does_not_retarget_an_id_still_live_in_a_removed_segment() {
        let ingest_dir = rebase_dir("retarget-live-ingest");
        let compactor_dir = rebase_dir("retarget-live-compactor");
        let ns = NamespaceId("ns".into());
        let ingest = Indexer::new(ingest_dir.clone());
        write_docs(&ingest, &ns, &["a", "b"]);
        commit(&ingest, &ns);
        // "a" re-written into a second segment and published, but the
        // base forgets the delete (as after acknowledging a snapshot whose
        // deletes it does not know), so it looks unpublished.
        write_docs(&ingest, &ns, &["a"]);
        let base = commit(&ingest, &ns);
        ingest
            .ns_handle(&ns)
            .state
            .lock()
            .unwrap()
            .published_base
            .tombstones
            .clear();
        // A write is pending so the rebase has a local delta.
        write_docs(&ingest, &ns, &["e"]);

        copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
        let compactor = Indexer::new(compactor_dir.clone());
        compactor.restore_manifest(ns.clone(), base.clone());
        assert!(
            compactor
                .compact_namespace_with_options(&ns, CompactOptions::full())
                .unwrap()
                .merged
        );
        let remote = commit(&compactor, &ns);
        // Both removed segments, then the compaction output.
        assert_eq!(ingest.rebase_reads(&ns, &remote).len(), 3);
        for entry in &remote.segments {
            copy_dir(
                &remote.segment_dir(&compactor_dir, &ns, &entry.segment_id),
                &remote.segment_dir(&ingest_dir, &ns, &entry.segment_id),
            );
        }
        assert_eq!(
            ingest.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        let rebased = ingest.publication_snapshot(&ns).unwrap().1;
        let ids: Vec<String> = live_docs(&ingest_dir, &ns, &rebased)
            .into_iter()
            .map(|(_, id)| id)
            .collect();
        assert_eq!(ids, ["a", "b", "e"], "the compacted later \"a\" stays live");
        let _ = std::fs::remove_dir_all(ingest_dir);
        let _ = std::fs::remove_dir_all(compactor_dir);
    }

    // ── Id index catch-up after an adopted compaction ────────────────────

    /// A [`DocIdFetcher`] standing in for the server's: copies a segment's
    /// id files (nothing else) from the compactor's directory into the
    /// writer's, records which segments it was asked for, and runs
    /// `on_fetch` first (to land a manifest change mid-build).
    struct CopyIdFiles {
        from: PathBuf,
        to: PathBuf,
        calls: Mutex<Vec<Vec<String>>>,
        on_fetch: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    impl DocIdFetcher for CopyIdFiles {
        fn fetch_doc_ids(
            &self,
            _namespace: &NamespaceId,
            segment_dirs: &[PathBuf],
        ) -> Result<(), KoshaError> {
            if let Some(hook) = self.on_fetch.lock().unwrap().take() {
                hook();
            }
            let mut names = Vec::new();
            for dir in segment_dirs {
                let rel = dir.strip_prefix(&self.to).unwrap();
                std::fs::create_dir_all(dir).unwrap();
                for file in kosha_segment::DOC_ID_FILES {
                    std::fs::copy(self.from.join(rel).join(file), dir.join(file)).unwrap();
                }
                names.push(dir.file_name().unwrap().to_string_lossy().into_owned());
            }
            self.calls.lock().unwrap().push(names);
            Ok(())
        }
    }

    fn doc_id(id: &str) -> DocumentId {
        DocumentId(id.into())
    }

    /// Live `(segment, id)` pairs of `manifest`, read from each segment's
    /// id files alone (the writer holds no more of the compaction outputs).
    fn live_ids_from_id_files(
        dir: &Path,
        ns: &NamespaceId,
        manifest: &Manifest,
    ) -> Vec<(SegmentId, String)> {
        let mut live: Vec<(SegmentId, String)> = Vec::new();
        for entry in &manifest.segments {
            let ids =
                kosha_segment::segment_doc_ids(&manifest.segment_dir(dir, ns, &entry.segment_id))
                    .unwrap();
            let dead = manifest.tombstones.get(&entry.segment_id);
            for (id, seq) in ids {
                if !dead.is_some_and(|d| d.contains(&seq)) {
                    live.push((entry.segment_id.clone(), id.into()));
                }
            }
        }
        live.sort_by(|a, b| a.1.cmp(&b.1));
        live
    }

    /// The production stall: an ingest writer whose namespace an indexer
    /// keeps compacting. After adopting a compaction, the writer used to
    /// drop its id index and rebuild it from every segment, with the
    /// compaction output downloaded whole first. Now it keeps the index,
    /// drops the merged-away segments from it, and reads the ids of just
    /// the merged segment, from its id files. An upsert of an id that now
    /// lives only in the merged segment still deletes that copy.
    #[test]
    fn an_adopted_compaction_is_absorbed_from_its_id_files_alone() {
        let ingest_dir = rebase_dir("absorb-ingest");
        let compactor_dir = rebase_dir("absorb-compactor");
        let ns = NamespaceId("ns".into());
        let ingest = Indexer::new(ingest_dir.clone());
        write_docs(&ingest, &ns, &["a", "b"]);
        write_docs(&ingest, &ns, &["c", "d"]);
        let base = commit(&ingest, &ns);
        // The writer's id index is built (any write does this).
        assert_eq!(ingest.existing_ids(&ns, &[doc_id("a")]).unwrap().len(), 1);
        // An unpublished local segment the compaction does not touch.
        write_docs(&ingest, &ns, &["e"]);
        let local_only = ingest
            .manifest(&ns)
            .unwrap()
            .segments
            .iter()
            .map(|e| e.segment_id.clone())
            .find(|s| !segment_ids(&base).contains(s))
            .unwrap();

        copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
        let compactor = Indexer::new(compactor_dir.clone());
        compactor.restore_manifest(ns.clone(), base.clone());
        assert!(
            compactor
                .compact_namespace_with_options(&ns, CompactOptions::full())
                .unwrap()
                .merged
        );
        let remote = commit(&compactor, &ns);
        let merged = remote.segments[0].segment_id.clone();

        let fetcher = Arc::new(CopyIdFiles {
            from: compactor_dir.clone(),
            to: ingest_dir.clone(),
            calls: Mutex::default(),
            on_fetch: Mutex::default(),
        });
        ingest.set_doc_id_fetcher(fetcher.clone());
        assert_eq!(
            ingest.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        assert!(
            ingest.append_ready(&ns),
            "a set-aside index needs no full hydration before a write"
        );

        // Hide the untouched segment's id files: catching up must not
        // re-read a segment the index already holds.
        let kept = ingest
            .manifest(&ns)
            .unwrap()
            .segment_dir(&ingest_dir, &ns, &local_only);
        let hidden = ingest_dir.join("hidden");
        copy_dir(&kept, &hidden);
        for file in kosha_segment::DOC_ID_FILES {
            std::fs::remove_file(kept.join(file)).unwrap();
        }
        assert_eq!(
            ingest
                .existing_ids(&ns, &[doc_id("a"), doc_id("e"), doc_id("zz")])
                .unwrap(),
            HashSet::from([doc_id("a"), doc_id("e")])
        );
        for file in kosha_segment::DOC_ID_FILES {
            std::fs::copy(hidden.join(file), kept.join(file)).unwrap();
        }
        assert_eq!(*fetcher.calls.lock().unwrap(), vec![vec![merged.0.clone()]]);
        let merged_dir = remote.segment_dir(&ingest_dir, &ns, &merged);
        let mut local_files: Vec<String> = std::fs::read_dir(&merged_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        local_files.sort();
        assert_eq!(
            local_files,
            ["doc_store.offsets", "footer.json"],
            "only the id files of the compaction output were fetched"
        );

        // Upsert "a", whose only copy is in the merged segment.
        write_docs(&ingest, &ns, &["a"]);
        let snapshot = ingest.publication_snapshot(&ns).unwrap().1;
        let live = live_ids_from_id_files(&ingest_dir, &ns, &snapshot);
        let a_copies: Vec<&SegmentId> = live
            .iter()
            .filter(|(_, id)| id == "a")
            .map(|(seg, _)| seg)
            .collect();
        assert_eq!(a_copies.len(), 1, "one live \"a\": {live:?}");
        assert_ne!(a_copies[0], &merged, "the merged copy was deleted");
        let ids: Vec<&str> = live.iter().map(|(_, id)| id.as_str()).collect();
        assert_eq!(ids, ["a", "b", "c", "d", "e"]);
        let _ = std::fs::remove_dir_all(ingest_dir);
        let _ = std::fs::remove_dir_all(compactor_dir);
    }

    /// The first writes after a restart (#785's gate): a writer that
    /// restored a namespace whose segments are not local becomes append
    /// ready from the segments' id files and footers alone, fetched once
    /// for all of the concurrent first writes. The vector dimensions are
    /// learned from the fetched footers (a mismatched vector is still
    /// rejected), and an upsert of an id that lives in a segment that is
    /// not local deletes that copy.
    #[test]
    fn a_restarted_writer_prepares_appends_from_id_files_once() {
        let origin_dir = rebase_dir("prep-origin");
        let restarted_dir = rebase_dir("prep-restarted");
        let ns = NamespaceId("ns".into());
        let origin = Indexer::new(origin_dir.clone());
        let vdoc = |id: &str, v: f32| Document {
            id: doc_id(id),
            fields: vec![
                Field::keyword("id", id),
                Field::vector("emb", vec![v, 1.0, 0.5]),
            ],
        };
        for batch in [["a", "b"], ["c", "d"]] {
            origin
                .index_documents(ns.clone(), batch.iter().map(|id| vdoc(id, 1.0)).collect())
                .unwrap();
            origin.flush_namespace(&ns).unwrap();
        }
        // What the control store holds: no cached footers.
        let base: Manifest =
            serde_json::from_str(&serde_json::to_string(&commit(&origin, &ns)).unwrap()).unwrap();
        assert!(base.segment_footers.is_empty());
        let segment_of_a = origin
            .existing_ids(&ns, &[doc_id("a")])
            .map(|_| {
                base.segments
                    .iter()
                    .find(|entry| {
                        kosha_segment::segment_doc_ids(&base.segment_dir(
                            &origin_dir,
                            &ns,
                            &entry.segment_id,
                        ))
                        .unwrap()
                        .iter()
                        .any(|(id, _)| &**id == "a")
                    })
                    .unwrap()
                    .segment_id
                    .clone()
            })
            .unwrap();

        // The restarted writer: nothing of the namespace is local.
        let restarted = Arc::new(Indexer::new(restarted_dir.clone()));
        restarted.restore_manifest(ns.clone(), base.clone());
        let fetcher = Arc::new(CopyIdFiles {
            from: origin_dir.clone(),
            to: restarted_dir.clone(),
            calls: Mutex::default(),
            // Hold the first fetch open so every first write overlaps it.
            on_fetch: Mutex::new(Some(Box::new(|| {
                std::thread::sleep(Duration::from_millis(200))
            }))),
        });
        restarted.set_doc_id_fetcher(fetcher.clone());
        assert!(!restarted.append_ready(&ns));

        let barrier = Arc::new(std::sync::Barrier::new(4));
        let ready: Vec<bool> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    let (restarted, ns, barrier) =
                        (Arc::clone(&restarted), ns.clone(), Arc::clone(&barrier));
                    scope.spawn(move || {
                        barrier.wait();
                        restarted.prepare_append(&ns).unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(ready, [true; 4]);
        assert!(restarted.append_ready(&ns));
        let calls = fetcher.calls.lock().unwrap().clone();
        assert_eq!(
            calls.len(),
            1,
            "one preparation for every first write: {calls:?}"
        );
        assert_eq!(calls[0].len(), base.segments.len());
        for entry in &base.segments {
            let dir = base.segment_dir(&restarted_dir, &ns, &entry.segment_id);
            let mut files: Vec<String> = std::fs::read_dir(&dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            files.sort();
            assert_eq!(files, ["doc_store.offsets", "footer.json"]);
        }

        // The dimensions came from the footers: a 2-d "emb" is refused.
        let wrong = restarted.index_documents(
            ns.clone(),
            vec![Document {
                id: doc_id("x"),
                fields: vec![Field::vector("emb", vec![1.0, 2.0])],
            }],
        );
        assert!(
            matches!(wrong, Err(KoshaError::InvalidQuery(_))),
            "{wrong:?}"
        );

        // Upsert "a" (its copy is in a segment that is not local) plus a
        // new id, then flush: one live "a", in the new segment.
        restarted
            .index_documents(ns.clone(), vec![vdoc("a", 2.0), vdoc("e", 2.0)])
            .unwrap();
        restarted.flush_namespace(&ns).unwrap();
        let snapshot = restarted.publication_snapshot(&ns).unwrap().1;
        let live = live_ids_from_id_files(&restarted_dir, &ns, &snapshot);
        let ids: Vec<&str> = live.iter().map(|(_, id)| id.as_str()).collect();
        assert_eq!(ids, ["a", "b", "c", "d", "e"]);
        let a_copy = &live.iter().find(|(_, id)| id == "a").unwrap().0;
        assert_ne!(a_copy, &segment_of_a, "the old copy of \"a\" was deleted");
        assert!(snapshot.tombstones.contains_key(&segment_of_a));
        assert_eq!(fetcher.calls.lock().unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(origin_dir);
        let _ = std::fs::remove_dir_all(restarted_dir);
    }

    /// A restart with WAL records past the published checkpoint: the
    /// replayed upsert must delete the flushed copy of its id before the
    /// namespace takes appends. That needs only the id index, so
    /// [`Indexer::prepare_append`] resolves it from the id files of
    /// segments that are not local instead of leaving the caller to make
    /// them all local.
    #[test]
    fn prepare_append_resolves_a_wal_recovery_from_id_files() {
        let origin_dir = rebase_dir("prep-wal-origin");
        let restarted_dir = rebase_dir("prep-wal-restarted");
        let ns = NamespaceId("ns".into());
        let origin = Indexer::new(origin_dir.clone());
        write_docs(&origin, &ns, &["a", "b"]);
        write_docs(&origin, &ns, &["c", "d"]);
        let base: Manifest =
            serde_json::from_str(&serde_json::to_string(&commit(&origin, &ns)).unwrap()).unwrap();
        // Acknowledged after the checkpoint, never flushed: an upsert of
        // "a" and a new id.
        origin
            .wal
            .append(
                &ns,
                &[
                    Document {
                        id: doc_id("a"),
                        fields: vec![Field::keyword("id", "a2")],
                    },
                    Document {
                        id: doc_id("z"),
                        fields: vec![Field::keyword("id", "z")],
                    },
                ],
            )
            .unwrap();

        // The restarted writer keeps its WAL, not the segments.
        copy_dir(&origin_dir.join("_wal"), &restarted_dir.join("_wal"));
        let restarted = Indexer::new(restarted_dir.clone());
        restarted.restore_manifest(ns.clone(), base.clone());
        assert!(restarted.needs_recovery_hydration(&ns));
        let fetcher = Arc::new(CopyIdFiles {
            from: origin_dir.clone(),
            to: restarted_dir.clone(),
            calls: Mutex::default(),
            on_fetch: Mutex::default(),
        });
        restarted.set_doc_id_fetcher(fetcher.clone());

        assert!(restarted.prepare_append(&ns).unwrap());
        assert!(!restarted.needs_recovery_hydration(&ns));
        assert!(restarted.append_ready(&ns));
        for entry in &base.segments {
            let dir = base.segment_dir(&restarted_dir, &ns, &entry.segment_id);
            let mut files: Vec<String> = std::fs::read_dir(&dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            files.sort();
            assert_eq!(files, ["doc_store.offsets", "footer.json"]);
        }
        let snapshot = restarted.publication_snapshot(&ns).unwrap().1;
        let live = live_ids_from_id_files(&restarted_dir, &ns, &snapshot);
        let ids: Vec<&str> = live.iter().map(|(_, id)| id.as_str()).collect();
        assert_eq!(ids, ["a", "b", "c", "d", "z"]);
        let a_copy = &live.iter().find(|(_, id)| id == "a").unwrap().0;
        assert!(
            !base.segments.iter().any(|e| &e.segment_id == a_copy),
            "the replayed \"a\" replaced the flushed one"
        );
        let _ = std::fs::remove_dir_all(origin_dir);
        let _ = std::fs::remove_dir_all(restarted_dir);
    }

    /// A compaction that publishes while a write is catching its id index
    /// up (here: while the writer fetches the previous compaction's id
    /// files) removes a segment the build just absorbed. The build drops
    /// it again, absorbs the new output, and only then installs the index;
    /// the write's upsert still deletes the old copy, now in the newest
    /// compaction output.
    #[test]
    fn a_compaction_published_during_the_catch_up_is_absorbed_before_the_write() {
        let ingest_dir = rebase_dir("race-ingest");
        let compactor_dir = rebase_dir("race-compactor");
        let ns = NamespaceId("ns".into());
        let ingest = Arc::new(Indexer::new(ingest_dir.clone()));
        write_docs(&ingest, &ns, &["a", "b"]);
        write_docs(&ingest, &ns, &["c", "d"]);
        let base0 = commit(&ingest, &ns);
        assert_eq!(ingest.existing_ids(&ns, &[doc_id("a")]).unwrap().len(), 1);

        // First compaction: both segments.
        copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
        let compactor = Indexer::new(compactor_dir.clone());
        compactor.restore_manifest(ns.clone(), base0.clone());
        assert!(
            compactor
                .compact_namespace_with_options(&ns, CompactOptions::full())
                .unwrap()
                .merged
        );
        let remote1 = commit(&compactor, &ns);
        let merged1 = remote1.segments[0].segment_id.clone();

        // The writer, holding one more segment it has not published yet,
        // adopts it and publishes that segment on top.
        write_docs(&ingest, &ns, &["e"]);
        ingest.rebase_onto(&ns, remote1.clone()).unwrap();
        let base1 = commit(&ingest, &ns);
        assert_eq!(base1.segments.len(), 2);
        // Second compaction: the first output plus the new segment.
        for entry in &base1.segments {
            let to = base1.segment_dir(&compactor_dir, &ns, &entry.segment_id);
            if !to.exists() {
                copy_dir(&base1.segment_dir(&ingest_dir, &ns, &entry.segment_id), &to);
            }
        }
        compactor.restore_manifest(ns.clone(), base1.clone());
        assert!(
            compactor
                .compact_namespace_with_options(&ns, CompactOptions::full())
                .unwrap()
                .merged
        );
        let remote2 = commit(&compactor, &ns);
        let merged2 = remote2.segments[0].segment_id.clone();
        assert_eq!(remote2.segments.len(), 1);

        // The write catches the index up; while it fetches the first
        // output's id files, the second compaction lands.
        let fetcher = Arc::new(CopyIdFiles {
            from: compactor_dir.clone(),
            to: ingest_dir.clone(),
            calls: Mutex::default(),
            on_fetch: Mutex::default(),
        });
        let (writer, ns2, landing) = (Arc::downgrade(&ingest), ns.clone(), remote2.clone());
        *fetcher.on_fetch.lock().unwrap() = Some(Box::new(move || {
            let writer = writer.upgrade().unwrap();
            assert!(matches!(
                writer.rebase_onto(&ns2, landing).unwrap(),
                RebaseOutcome::Rebased | RebaseOutcome::Adopted
            ));
        }));
        ingest.set_doc_id_fetcher(fetcher.clone());
        write_docs(&ingest, &ns, &["a", "e"]);

        assert_eq!(
            *fetcher.calls.lock().unwrap(),
            vec![vec![merged1.0.clone()], vec![merged2.0.clone()]],
            "the first output is read, dropped again, and the second read"
        );
        let snapshot = ingest.publication_snapshot(&ns).unwrap().1;
        assert!(!segment_ids(&snapshot).contains(&merged1));
        let live = live_ids_from_id_files(&ingest_dir, &ns, &snapshot);
        for id in ["a", "e"] {
            let copies: Vec<&SegmentId> = live
                .iter()
                .filter(|(_, i)| i == id)
                .map(|(seg, _)| seg)
                .collect();
            assert_eq!(copies.len(), 1, "one live {id:?}: {live:?}");
            assert_ne!(copies[0], &merged2, "the merged copy of {id:?} was deleted");
        }
        let ids: Vec<&str> = live.iter().map(|(_, id)| id.as_str()).collect();
        assert_eq!(ids, ["a", "b", "c", "d", "e"]);
        let _ = std::fs::remove_dir_all(ingest_dir);
        let _ = std::fs::remove_dir_all(compactor_dir);
    }

    /// A segment written before `doc_store.offsets` existed has no id file:
    /// its ids come from opening it, as before.
    #[test]
    fn segment_doc_ids_falls_back_without_the_offsets_sidecar() {
        let dir = rebase_dir("no-sidecar");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        write_docs(&idx, &ns, &["x", "y", "z"]);
        let manifest = idx.manifest(&ns).unwrap();
        let seg_dir = manifest.segment_dir(&dir, &ns, &manifest.segments[0].segment_id);
        let with = kosha_segment::segment_doc_ids(&seg_dir).unwrap();
        assert!(kosha_segment::doc_ids_readable(&seg_dir));
        std::fs::remove_file(seg_dir.join("doc_store.offsets")).unwrap();
        assert!(!kosha_segment::doc_ids_readable(&seg_dir));
        assert_eq!(kosha_segment::segment_doc_ids(&seg_dir).unwrap(), with);
        let ids: Vec<&str> = with.iter().map(|(id, _)| &**id).collect();
        assert_eq!(ids, ["x", "y", "z"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn rebase_drops_a_segment_a_remote_compaction_subsumed_when_no_local_delete_targets_it() {
        let dir = rebase_dir("subsumed");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        write_docs(&idx, &ns, &["a"]);
        let base = commit(&idx, &ns);
        write_docs(&idx, &ns, &["b"]);
        let mut remote = base.clone();
        remote.version += 1;
        remote.segments.clear();
        let merged = foreign(&mut remote, "ns-compact-remote", 1);
        assert_eq!(
            idx.rebase_onto(&ns, remote).unwrap(),
            RebaseOutcome::Rebased
        );
        let rebased = idx.publication_snapshot(&ns).unwrap().1;
        assert!(!segment_ids(&rebased).contains(&base.segments[0].segment_id));
        assert!(segment_ids(&rebased).contains(&merged));
        assert_eq!(rebased.segments.len(), 2);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn rebase_keeps_a_local_compaction_only_while_its_inputs_are_untouched_remotely() {
        let dir = rebase_dir("local-compaction");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        write_docs(&idx, &ns, &["a"]);
        write_docs(&idx, &ns, &["b"]);
        let base = commit(&idx, &ns);
        assert!(
            idx.compact_namespace_with_options(&ns, CompactOptions::full())
                .unwrap()
                .merged
        );
        let local = idx.publication_snapshot(&ns).unwrap();

        // Remote compacted the same inputs: publishing both would double
        // every document.
        let mut conflicting = base.clone();
        conflicting.version += 1;
        conflicting.segments.clear();
        foreign(&mut conflicting, "ns-compact-remote", 2);
        assert!(matches!(
            idx.rebase_onto(&ns, conflicting).unwrap_err(),
            KoshaError::ManifestConflict { .. }
        ));
        // A remote delete inside an input is carried onto the output
        // (`compaction_writer_rebase_carries_*` below), not refused.
        assert!(idx
            .publication_snapshot(&ns)
            .unwrap()
            .1
            .same_contents(&local.1));

        // Remote only added a segment: the compaction rebases cleanly.
        let mut appended = base.clone();
        appended.version += 1;
        let other = foreign(&mut appended, "other-000001", 1);
        assert_eq!(
            idx.rebase_onto(&ns, appended).unwrap(),
            RebaseOutcome::Rebased
        );
        let rebased = idx.publication_snapshot(&ns).unwrap().1;
        assert_eq!(
            segment_ids(&rebased),
            segment_ids(&local.1)
                .union(&HashSet::from([other]))
                .cloned()
                .collect::<HashSet<_>>()
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    // ── RC3: remote deletes on a local compaction's inputs ──────────────

    /// One document per id, versioned in its `v` field.
    fn write_versioned(idx: &Indexer, ns: &NamespaceId, docs: &[(String, u32)]) {
        idx.index_documents(
            ns.clone(),
            docs.iter()
                .map(|(id, v)| Document {
                    id: DocumentId(id.clone()),
                    fields: vec![
                        Field::keyword("id", id.as_str()),
                        Field::keyword("v", v.to_string()),
                    ],
                })
                .collect(),
        )
        .unwrap();
        idx.flush_namespace(ns).unwrap();
    }

    /// Every live (id, v) of a hydrated manifest, read from `dir`, sorted.
    /// A duplicate id is kept, so a resurrected copy shows up.
    fn live_versions(dir: &Path, ns: &NamespaceId, manifest: &Manifest) -> Vec<(String, String)> {
        let mut live = Vec::new();
        for entry in &manifest.segments {
            let dead = manifest.tombstones.get(&entry.segment_id);
            let reader = kosha_segment::SegmentReader::open(manifest.segment_dir(
                dir,
                ns,
                &entry.segment_id,
            ))
            .unwrap();
            for record in reader.iter_doc_records() {
                let record = record.unwrap();
                if dead.is_some_and(|d| d.contains(&record.doc_seq)) {
                    continue;
                }
                let v = record
                    .fields
                    .iter()
                    .find(|f| f.name == "v")
                    .map(|f| f.value.clone())
                    .unwrap_or_default();
                live.push((record.doc_id.0, v));
            }
        }
        live.sort();
        live
    }

    /// What object storage would give the compactor: the remote's segments
    /// it does not have locally.
    fn hydrate_from(from: &Path, to: &Path, ns: &NamespaceId, remote: &Manifest) {
        for entry in &remote.segments {
            let target = remote.segment_dir(to, ns, &entry.segment_id);
            if !target.exists() {
                copy_dir(&remote.segment_dir(from, ns, &entry.segment_id), &target);
            }
        }
    }

    /// RC3: an indexer merges segments while the ingest writer deletes a
    /// document and upserts another inside the merge inputs, and publishes
    /// first. The indexer's publish conflicts; its rebase must carry the
    /// ingest's deletes and upsert tombstones onto its merge output (not
    /// abort, which left continuously upserted namespaces uncompacted),
    /// with no resurrected or lost document.
    #[test]
    fn compaction_writer_rebase_carries_remote_deletes_and_upserts_onto_its_merge_output() {
        let ingest_dir = rebase_dir("carry-ingest");
        let compactor_dir = rebase_dir("carry-compactor");
        let ns = NamespaceId("ns".into());
        let ingest = Indexer::new(ingest_dir.clone());
        let docs = |ids: &[&str], v: u32| -> Vec<(String, u32)> {
            ids.iter().map(|id| (id.to_string(), v)).collect()
        };
        write_versioned(&ingest, &ns, &docs(&["a", "b"], 1));
        write_versioned(&ingest, &ns, &docs(&["c", "d"], 1));
        let base = commit(&ingest, &ns);

        copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
        let compactor = Indexer::new(compactor_dir.clone());
        compactor.restore_manifest(ns.clone(), base.clone());
        assert!(
            compactor
                .compact_namespace_with_options(&ns, CompactOptions::full())
                .unwrap()
                .merged
        );

        // Meanwhile the ingest deletes `a`, upserts `c` and adds `e`.
        delete_id(&ingest, &ns, "a");
        write_versioned(&ingest, &ns, &[("c".into(), 2), ("e".into(), 1)]);
        let remote = commit(&ingest, &ns);
        let expected = live_versions(&ingest_dir, &ns, &remote);
        assert_eq!(
            expected,
            [("b", "1"), ("c", "2"), ("d", "1"), ("e", "1")]
                .map(|(id, v)| (id.to_string(), v.to_string()))
        );

        assert_eq!(
            compactor.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        hydrate_from(&ingest_dir, &compactor_dir, &ns, &remote);
        let (target, rebased) = compactor.publication_snapshot(&ns).unwrap();
        assert_eq!(target, remote.version);
        // The merge output replaced both inputs; the ingest's new segment
        // is kept.
        assert!(segment_ids(&rebased).is_disjoint(&segment_ids(&base)));
        assert_eq!(rebased.segments.len(), 2);
        assert_eq!(live_versions(&compactor_dir, &ns, &rebased), expected);
        let published = commit(&compactor, &ns);
        assert_eq!(live_versions(&compactor_dir, &ns, &published), expected);
        let _ = std::fs::remove_dir_all(ingest_dir);
        let _ = std::fs::remove_dir_all(compactor_dir);
    }

    /// G2/G3 phase F on the production path: the indexer plans a bulk sort
    /// of a cold key range from remote sizes, merges it with
    /// `compact_planned` into several outputs of one new generation, and
    /// loses the CAS to the ingest writer, which meanwhile upserted
    /// documents inside the job's inputs, deleted one, and flushed new rows.
    /// The rebase carries every remote delete and upsert tombstone onto the
    /// output that holds the document; nothing is lost or resurrected.
    #[test]
    fn bulk_planned_job_publishes_through_rebase_under_upserts_and_deletes() {
        let ingest_dir = rebase_dir("bk-ingest");
        let compactor_dir = rebase_dir("bk-compactor");
        let ns = NamespaceId("ns".into());
        let policy = |cap: u64, cold: Option<u64>| {
            let mut p = CompactionPolicy {
                max_mergeable_docs: 0,
                max_segments_per_merge: 32,
                min_mergeable_segments: 2,
                trigger_mergeable_segments: 8,
                max_merged_segment_bytes: cap,
                tombstone_ratio_bp: None,
                layout: crate::layout_compaction::LayoutPolicy::bulk_on(),
            };
            p.layout.bulk.cold_before_version = cold;
            p
        };
        let ingest = Indexer::new(ingest_dir.clone()).with_compaction_policy(policy(0, None));
        ingest
            .set_initial_schema(
                &ns,
                kosha_core::NamespaceSchema {
                    layout: Some(kosha_core::LayoutConfig {
                        key: vec!["id".into()],
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .unwrap();
        let ids = |r: std::ops::Range<u32>, step: u32, off: u32| -> Vec<(String, u32)> {
            r.map(|i| (format!("k{:03}", i * step + off), 1)).collect()
        };
        for f in 0..6 {
            write_versioned(&ingest, &ns, &ids(0..20, 6, f));
        }
        let base = commit(&ingest, &ns);
        assert!(base
            .segments
            .iter()
            .all(|e| e.level.as_ref().is_some_and(|t| t.level == 0)));
        let total: u64 = base.segments.iter().filter_map(|e| e.size_bytes).sum();

        copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
        let cold = policy(total / 3, Some(base.version + 1));
        let compactor = Indexer::new(compactor_dir.clone()).with_compaction_policy(cold.clone());
        compactor.restore_manifest(ns.clone(), base.clone());
        let m = compactor.manifest(&ns).unwrap();
        let sz: HashMap<SegmentId, u64> = m
            .segments
            .iter()
            .map(|e| (e.segment_id.clone(), e.size_bytes.unwrap()))
            .collect();
        // Not cold yet: nothing (6 runs, under every trigger).
        assert!(
            plan_merge_group(&m, &CompactOptions::tiered(policy(total / 3, None)), |id| {
                sz.get(id).copied()
            })
            .is_none()
        );
        let plan =
            plan_merge_group(&m, &CompactOptions::tiered(cold), |id| sz.get(id).copied()).unwrap();
        let l = plan.layout.as_ref().unwrap();
        assert_eq!(
            (l.kind, l.target_level),
            (crate::layout_compaction::PlanKind::Merge, 1)
        );
        assert_eq!(
            l.bulk.as_ref().map(|b| b.kind),
            Some(crate::layout_bulk::BulkKind::Bulk)
        );
        assert_eq!(plan.inputs.len(), 6);
        let r = compactor.compact_planned(&ns, &plan).unwrap();
        assert!(r.merged && r.outputs.len() >= 2, "{r:?}");

        write_versioned(
            &ingest,
            &ns,
            &(0..12)
                .map(|i| (format!("k{:03}", i * 10), 2))
                .collect::<Vec<_>>(),
        );
        delete_id(&ingest, &ns, "k055");
        write_versioned(&ingest, &ns, &ids(0..5, 1, 500));
        let remote = commit(&ingest, &ns);
        let expected = live_versions(&ingest_dir, &ns, &remote);
        assert_eq!(expected.len(), 124, "120 + 5 new - 1 deleted");

        assert_eq!(
            compactor.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        hydrate_from(&ingest_dir, &compactor_dir, &ns, &remote);
        let published = commit(&compactor, &ns);
        assert_eq!(live_versions(&compactor_dir, &ns, &published), expected);
        for o in &r.outputs {
            let e = published
                .segments
                .iter()
                .find(|e| &e.segment_id == o)
                .expect("output published");
            assert_eq!(e.level.as_ref().unwrap().level, 1);
        }
        let _ = std::fs::remove_dir_all(ingest_dir);
        let _ = std::fs::remove_dir_all(compactor_dir);
    }

    /// G2 phase B on the production path: the indexer plans a clustered
    /// job from remote sizes (`plan_merge_group`), merges it with
    /// `compact_planned` into several outputs, and loses the CAS to the
    /// ingest writer, which meanwhile upserted documents inside the job's
    /// inputs, deleted one, and flushed new rows. The rebase carries every
    /// remote delete and upsert tombstone onto the output that holds the
    /// document (multi-output RC3 remap); nothing is lost or resurrected.
    /// Then, on the published state: a one-segment trivial move publishes
    /// without reading any segment (inputs absent from local disk), and a
    /// lone legacy segment is rewritten by a one-input plan.
    #[test]
    fn clustered_planned_merge_publishes_through_rebase_under_upserts_and_deletes() {
        let ingest_dir = rebase_dir("cl-ingest");
        let compactor_dir = rebase_dir("cl-compactor");
        let ns = NamespaceId("ns".into());
        let policy = |cap: u64| CompactionPolicy {
            max_mergeable_docs: 0,
            max_segments_per_merge: 32,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: 4,
            max_merged_segment_bytes: cap,
            tombstone_ratio_bp: None,
            layout: crate::layout_compaction::LayoutPolicy::on(),
        };
        let ingest = Indexer::new(ingest_dir.clone()).with_compaction_policy(policy(0));
        ingest
            .set_initial_schema(
                &ns,
                kosha_core::NamespaceSchema {
                    layout: Some(kosha_core::LayoutConfig {
                        key: vec!["id".into()],
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .unwrap();
        let ids = |r: std::ops::Range<u32>, step: u32, off: u32| -> Vec<(String, u32)> {
            r.map(|i| (format!("k{:03}", i * step + off), 1)).collect()
        };
        for f in 0..4 {
            write_versioned(&ingest, &ns, &ids(0..25, 4, f));
        }
        let base = commit(&ingest, &ns);
        assert!(base
            .segments
            .iter()
            .all(|e| e.level.as_ref().is_some_and(|t| t.level == 0)));
        let total: u64 = base.segments.iter().filter_map(|e| e.size_bytes).sum();

        copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
        let compactor =
            Indexer::new(compactor_dir.clone()).with_compaction_policy(policy(total / 3));
        compactor.restore_manifest(ns.clone(), base.clone());
        let opts = CompactOptions::tiered(policy(total / 3));
        let sizes = |m: &Manifest| -> HashMap<SegmentId, u64> {
            m.segments
                .iter()
                .map(|e| (e.segment_id.clone(), e.size_bytes.unwrap()))
                .collect()
        };
        let m = compactor.manifest(&ns).unwrap();
        let sz = sizes(&m);
        let plan = plan_merge_group(&m, &opts, |id| sz.get(id).copied()).unwrap();
        assert_eq!(
            plan.layout.as_ref().map(|l| (l.kind, l.target_level)),
            Some((crate::layout_compaction::PlanKind::Merge, 1))
        );
        // An input that did not hydrate: nothing merges, never a subset.
        let missing = m.segment_dir(&compactor_dir, &ns, &plan.inputs[1].segment_id);
        let aside = missing.with_extension("aside");
        std::fs::rename(&missing, &aside).unwrap();
        let skipped = compactor.compact_planned(&ns, &plan).unwrap();
        assert!(!skipped.merged, "merged a subset of a clustered plan");
        std::fs::rename(&aside, &missing).unwrap();
        let r = compactor.compact_planned(&ns, &plan).unwrap();
        assert!(r.merged && r.outputs.len() >= 2, "{r:?}");

        // Meanwhile the ingest upserts ids spread over every input and
        // output, deletes one, and flushes new rows.
        write_versioned(
            &ingest,
            &ns,
            &(0..10)
                .map(|i| (format!("k{:03}", i * 9), 2))
                .collect::<Vec<_>>(),
        );
        delete_id(&ingest, &ns, "k050");
        write_versioned(&ingest, &ns, &ids(0..5, 1, 500));
        let remote = commit(&ingest, &ns);
        let expected = live_versions(&ingest_dir, &ns, &remote);
        assert_eq!(expected.len(), 104, "100 + 5 new - 1 deleted");

        assert_eq!(
            compactor.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        hydrate_from(&ingest_dir, &compactor_dir, &ns, &remote);
        let published = commit(&compactor, &ns);
        assert_eq!(live_versions(&compactor_dir, &ns, &published), expected);
        for o in &r.outputs {
            assert!(published.segments.iter().any(|e| &e.segment_id == o));
        }

        // A one-segment trivial move: level 1 over a tiny capacity (T=2,
        // S=1 byte) with nothing below. The inputs are not on local disk:
        // a move reads nothing.
        let tiny = CompactOptions::tiered(CompactionPolicy {
            max_merged_segment_bytes: 1,
            trigger_mergeable_segments: 100,
            ..policy(1)
        });
        let m = compactor.manifest(&ns).unwrap();
        let mut schema_t2 = m.schema.clone().unwrap();
        schema_t2.layout.as_mut().unwrap().size_ratio = Some(2);
        let m_t2 = Manifest {
            schema: Some(schema_t2),
            ..m.clone()
        };
        let sz = sizes(&m);
        let mv = plan_merge_group(&m_t2, &tiny, |id| sz.get(id).copied()).unwrap();
        assert_eq!(
            mv.layout.as_ref().map(|l| l.kind),
            Some(crate::layout_compaction::PlanKind::Move)
        );
        let one = MergePlan {
            inputs: vec![mv.inputs[0].clone()],
            layout: mv.layout.clone(),
        };
        let moved_dir = m.segment_dir(&compactor_dir, &ns, &one.inputs[0].segment_id);
        let parked = moved_dir.with_extension("parked");
        std::fs::rename(&moved_dir, &parked).unwrap();
        let r = compactor.compact_planned(&ns, &one).unwrap();
        assert!(r.merged && r.merged_inputs.is_empty() && r.outputs.is_empty());
        let after = compactor.manifest(&ns).unwrap();
        let tag = after
            .segments
            .iter()
            .find(|e| e.segment_id == one.inputs[0].segment_id)
            .and_then(|e| e.level.clone())
            .unwrap();
        assert_eq!(tag.level, one.layout.as_ref().unwrap().target_level);
        std::fs::rename(&parked, &moved_dir).unwrap();
        let published = commit(&compactor, &ns);
        assert_eq!(live_versions(&compactor_dir, &ns, &published), expected);

        // A lone legacy segment (no level) is rewritten by a one-input plan.
        let lone_dir = rebase_dir("cl-lone");
        let lone = Indexer::new(lone_dir.clone()).with_compaction_policy(policy(0));
        write_versioned(&lone, &ns, &ids(0..20, 1, 0));
        lone.apply_learned_layout(&ns, vec!["id".into()], None)
            .unwrap();
        let m = lone.manifest(&ns).unwrap();
        assert!(m.segments.len() == 1 && m.segments[0].level.is_none());
        let sz = sizes(&m);
        let plan = plan_merge_group(&m, &CompactOptions::tiered(policy(0)), |id| {
            sz.get(id).copied()
        })
        .unwrap();
        assert_eq!(plan.inputs.len(), 1);
        let r = lone.compact_planned(&ns, &plan).unwrap();
        assert!(r.merged, "a lone legacy rewrite must publish");
        let m = lone.manifest(&ns).unwrap();
        assert!(m.segments.iter().all(|e| e.level.is_some()));

        let _ = std::fs::remove_dir_all(lone_dir);
        let _ = std::fs::remove_dir_all(ingest_dir);
        let _ = std::fs::remove_dir_all(compactor_dir);
    }

    /// G2 phase B: the indexer applies a learned key and rewrites the
    /// namespace under it while a user disables the layout on the ingest
    /// writer. The rebase keeps the user's `disabled` (a system change
    /// never overwrites a user one) and the indexer's outputs, sorted under
    /// a layout that was not kept, lose their level tag (legacy again).
    #[test]
    fn rebase_keeps_a_user_layout_over_a_concurrent_learned_key() {
        let ingest_dir = rebase_dir("lay-ingest");
        let compactor_dir = rebase_dir("lay-compactor");
        let ns = NamespaceId("ns".into());
        let on = CompactionPolicy {
            layout: crate::layout_compaction::LayoutPolicy::on(),
            ..CompactionPolicy::default()
        };
        let ingest = Indexer::new(ingest_dir.clone());
        write_versioned(&ingest, &ns, &[("a".into(), 1), ("b".into(), 1)]);
        write_versioned(&ingest, &ns, &[("c".into(), 1)]);
        let base = commit(&ingest, &ns);
        copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
        let compactor = Indexer::new(compactor_dir.clone()).with_compaction_policy(on.clone());
        compactor.restore_manifest(ns.clone(), base.clone());
        assert!(compactor
            .apply_learned_layout(&ns, vec!["id".into()], None)
            .unwrap());
        let r = compactor
            .compact_namespace_with_options(&ns, CompactOptions::tiered(on))
            .unwrap();
        assert!(r.merged);
        assert!(compactor
            .manifest(&ns)
            .unwrap()
            .segments
            .iter()
            .all(|e| e.level.is_some()));

        let mut user = base.schema.clone().unwrap_or_default();
        user.layout = Some(kosha_core::LayoutConfig {
            disabled: true,
            ..Default::default()
        });
        ingest.set_schema(&ns, user).unwrap();
        let remote = commit(&ingest, &ns);
        let expected = live_versions(&ingest_dir, &ns, &remote);
        assert_eq!(
            compactor.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        let m = compactor.manifest(&ns).unwrap();
        assert!(m.schema.as_ref().unwrap().layout.as_ref().unwrap().disabled);
        assert!(m.segments.iter().all(|e| e.level.is_none()));
        hydrate_from(&ingest_dir, &compactor_dir, &ns, &remote);
        let published = commit(&compactor, &ns);
        assert_eq!(live_versions(&compactor_dir, &ns, &published), expected);
        let _ = std::fs::remove_dir_all(ingest_dir);
        let _ = std::fs::remove_dir_all(compactor_dir);
    }

    /// RC3 review: an indexer that keeps compacting on top of a compaction
    /// it could not publish keeps one map per published input, composed to
    /// the newest output, not one per pass; deletes in an original input
    /// still land on the newest output; acknowledging the publish frees
    /// them.
    #[test]
    fn compaction_remaps_compose_through_an_unpublished_recompaction() {
        let ingest_dir = rebase_dir("compose-ingest");
        let compactor_dir = rebase_dir("compose-compactor");
        let ns = NamespaceId("ns".into());
        let ingest = Indexer::new(ingest_dir.clone());
        let docs = |ids: &[&str]| -> Vec<(String, u32)> {
            ids.iter().map(|id| (id.to_string(), 1)).collect()
        };
        write_versioned(&ingest, &ns, &docs(&["a", "b"]));
        write_versioned(&ingest, &ns, &docs(&["c", "d"]));
        let base = commit(&ingest, &ns);
        copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
        let compactor = Indexer::new(compactor_dir.clone());
        compactor.restore_manifest(ns.clone(), base.clone());
        let first = compactor
            .compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        let m1 = first.output.clone().unwrap();

        // The ingest adds a segment; the compactor rebases (CAS lost) and
        // merges its unpublished output with it.
        write_versioned(&ingest, &ns, &docs(&["e"]));
        let remote = commit(&ingest, &ns);
        assert_eq!(
            compactor.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        hydrate_from(&ingest_dir, &compactor_dir, &ns, &remote);
        let second = compactor
            .compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        assert!(second.merged_inputs.contains(&m1));
        let m2 = second.output.clone().unwrap();
        let keys: HashSet<SegmentId> = {
            let handle = compactor.ns_handle(&ns);
            let state = handle.state.lock().unwrap();
            assert!(
                state
                    .compaction_remaps
                    .values()
                    .all(|r| r.targets().eq([&m2])),
                "every map points at the newest output"
            );
            state.compaction_remaps.keys().cloned().collect()
        };
        assert!(
            !keys.contains(&m1),
            "the intermediate output's map is dropped"
        );
        assert_eq!(keys, segment_ids(&remote), "one map per published input");

        // Deletes in an original input land on the newest output.
        delete_id(&ingest, &ns, "a");
        write_versioned(&ingest, &ns, &[("c".into(), 2)]);
        let remote = commit(&ingest, &ns);
        let expected_live = live_versions(&ingest_dir, &ns, &remote);
        assert_eq!(
            compactor.rebase_onto(&ns, remote.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        hydrate_from(&ingest_dir, &compactor_dir, &ns, &remote);
        let published = commit(&compactor, &ns);
        assert_eq!(
            live_versions(&compactor_dir, &ns, &published),
            expected_live
        );
        let handle = compactor.ns_handle(&ns);
        assert!(
            handle.state.lock().unwrap().compaction_remaps.is_empty(),
            "acknowledging the publish frees the maps"
        );
        let _ = std::fs::remove_dir_all(ingest_dir);
        let _ = std::fs::remove_dir_all(compactor_dir);
    }

    /// splitmix64: a deterministic stream for the interleaving test below.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    /// RC3, randomized: the ingest writer deletes, upserts and inserts in
    /// rounds, publishing each; the compactor compacts (again, after a
    /// rebase: an unpublished output compacted a second time, composing
    /// the maps), loses the CAS to every round and rebases onto it, and
    /// sometimes publishes first (the ingest adopts that; maps pruned on
    /// acknowledge). Its final publish must equal applying the ingest's
    /// operations serially: every id once, at its newest version. Seeds
    /// rotate through the streaming, BP-reordered and time-sorted merges.
    #[test]
    fn compaction_writer_rebase_matches_serial_ops_under_random_interleavings() {
        for seed in 0..24u64 {
            let mut rng = Rng(seed);
            let ingest_dir = rebase_dir(&format!("carry-prop-ingest-{seed}"));
            let compactor_dir = rebase_dir(&format!("carry-prop-compactor-{seed}"));
            let ns = NamespaceId("ns".into());
            let ingest = Indexer::new(ingest_dir.clone());
            let mut model: std::collections::BTreeMap<String, u32> = Default::default();
            let mut next_id = 0usize;
            for _ in 0..2 + rng.below(3) {
                let batch: Vec<(String, u32)> = (0..1 + rng.below(5))
                    .map(|_| {
                        next_id += 1;
                        (format!("d{next_id}"), 1)
                    })
                    .collect();
                model.extend(batch.iter().cloned());
                write_versioned(&ingest, &ns, &batch);
            }
            let base = commit(&ingest, &ns);
            copy_dir(&ingest_dir.join(&ns.0), &compactor_dir.join(&ns.0));
            let mode = seed % 3;
            let compactor = if mode == 1 {
                Indexer::new(compactor_dir.clone())
                    .with_doc_reorder(kosha_segment::DocReorder::Bp)
                    .with_doc_reorder_compaction_max_docs(u64::MAX)
            } else {
                Indexer::new(compactor_dir.clone())
            };
            compactor.restore_manifest(ns.clone(), base);
            if mode == 2 {
                // Time-sorted merge (#709): no doc has the time field, so
                // the k-way merge orders by id, not input order.
                compactor
                    .set_schema(
                        &ns,
                        kosha_core::NamespaceSchema {
                            time_partition: Some(kosha_core::TimePartitionConfig {
                                field: None,
                                window_secs: 3600,
                                sort_within_segment: true,
                                split_late_events: false,
                                max_windows_per_flush: 8,
                            }),
                            ..Default::default()
                        },
                    )
                    .unwrap();
            }
            assert!(
                compactor
                    .compact_namespace_with_options(&ns, CompactOptions::full())
                    .unwrap()
                    .merged,
                "seed {seed}"
            );

            for round in 0..1 + rng.below(3) {
                // Sometimes the compactor wins the CAS: the ingest adopts
                // its publish, and it compacts again on top. (Not with the
                // time-partitioned schema, which the ingest would adopt.)
                if mode != 2 && rng.below(3) == 0 {
                    let published = commit(&compactor, &ns);
                    hydrate_from(&compactor_dir, &ingest_dir, &ns, &published);
                    assert_eq!(
                        ingest.rebase_onto(&ns, published).unwrap(),
                        RebaseOutcome::Adopted,
                        "seed {seed} round {round}"
                    );
                    compactor
                        .compact_namespace_with_options(&ns, CompactOptions::full())
                        .unwrap();
                }
                let mut upserts: Vec<(String, u32)> = Vec::new();
                for _ in 0..1 + rng.below(4) {
                    let ids: Vec<String> = model.keys().cloned().collect();
                    match rng.below(3) {
                        0 if !ids.is_empty() => {
                            let id = ids[rng.below(ids.len())].clone();
                            if !upserts.iter().any(|(u, _)| *u == id) {
                                delete_id(&ingest, &ns, &id);
                                model.remove(&id);
                            }
                        }
                        1 if !ids.is_empty() => {
                            let id = ids[rng.below(ids.len())].clone();
                            if !upserts.iter().any(|(u, _)| *u == id) {
                                let v = model[&id] + 1;
                                model.insert(id.clone(), v);
                                upserts.push((id, v));
                            }
                        }
                        _ => {
                            next_id += 1;
                            let id = format!("d{next_id}");
                            model.insert(id.clone(), 1);
                            upserts.push((id, 1));
                        }
                    }
                }
                if !upserts.is_empty() {
                    write_versioned(&ingest, &ns, &upserts);
                }
                let remote = commit(&ingest, &ns);
                // Adopted when the compactor published and its compaction
                // since merged nothing.
                compactor.rebase_onto(&ns, remote.clone()).unwrap();
                hydrate_from(&ingest_dir, &compactor_dir, &ns, &remote);
                // Sometimes compact the rebased (still unpublished) state
                // again before the next conflict.
                if rng.below(2) == 0 {
                    compactor
                        .compact_namespace_with_options(&ns, CompactOptions::full())
                        .unwrap();
                }
            }

            let expected: Vec<(String, String)> = model
                .iter()
                .map(|(id, v)| (id.clone(), v.to_string()))
                .collect();
            let published = commit(&compactor, &ns);
            assert_eq!(
                live_versions(&compactor_dir, &ns, &published),
                expected,
                "seed {seed}"
            );
            let _ = std::fs::remove_dir_all(ingest_dir);
            let _ = std::fs::remove_dir_all(compactor_dir);
        }
    }

    #[test]
    fn a_namespace_restored_without_deletes_loads_them_once_on_first_use() {
        let dir = rebase_dir("lazy-deletes");
        let ns = NamespaceId("ns".into());
        let writer = Indexer::new(dir.clone());
        write_docs(&writer, &ns, &["a", "b", "c"]);
        delete_id(&writer, &ns, "b");
        let (_, published) = writer.prepare_publication(&ns).unwrap().unwrap();
        writer.acknowledge_manifest(&ns, &published).unwrap();
        assert!(published.tombstones.is_empty());
        let snapshot = published.deletion_snapshot.clone().expect("snapshot");
        assert_eq!(snapshot.vectors, published.deletion_vectors.len() as u64);
        assert!(dir.join(snapshot.path(&ns).unwrap()).is_file());
        let expected = writer.get_tombstones(&ns).unwrap();
        assert_eq!(expected.values().map(HashSet::len).sum::<usize>(), 1);

        let reader = Arc::new(Indexer::new(dir.clone()));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let loader_calls = calls.clone();
        let loader_dir = dir.clone();
        reader.set_deletes_loader(Arc::new(move |ns: &NamespaceId, m: &mut Manifest| {
            loader_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(50));
            kosha_core::deletes::hydrate(m, |segment, vector| {
                Ok(std::fs::read(loader_dir.join(vector.path(ns, segment)?))?)
            })
        }));
        reader.restore_manifest_unloaded(ns.clone(), published.clone());
        assert_eq!(reader.namespaces_with_deletes_unloaded(), 1);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        let seen: Vec<_> = (0..8)
            .map(|_| {
                let reader = reader.clone();
                let ns = ns.clone();
                std::thread::spawn(move || reader.get_tombstones(&ns).unwrap())
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|t| t.join().unwrap())
            .collect();
        assert!(seen.iter().all(|t| *t == expected));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(reader.namespaces_with_deletes_unloaded(), 0);
        assert_eq!(reader.deletes_loads(), 1);

        // Until its deletes load, a namespace never publishes.
        let failing = Indexer::new(dir.clone());
        failing.set_deletes_loader(Arc::new(|_: &NamespaceId, _: &mut Manifest| {
            Err(KoshaError::Io(std::io::Error::other("unavailable")))
        }));
        failing.restore_manifest_unloaded(ns.clone(), published);
        assert!(failing.load_deletes(&ns).is_err());
        assert!(failing.prepare_publication(&ns).is_err());
        // Nor answers from, or merges, segments without their deletes.
        assert!(failing
            .existing_ids(&ns, &[DocumentId("d0".into())])
            .is_err());
        assert!(failing.compact_namespace(&ns).is_err());
        assert_eq!(failing.namespaces_with_deletes_unloaded(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn rebase_recognizes_its_own_commit_whose_reply_was_lost() {
        let dir = rebase_dir("lost-reply");
        let ns = NamespaceId("ns".into());
        let idx = Indexer::new(dir.clone());
        write_docs(&idx, &ns, &["a"]);
        commit(&idx, &ns);
        write_docs(&idx, &ns, &["b"]);
        write_docs(&idx, &ns, &["c"]);
        // The CAS of this compaction landed but its reply was lost.
        idx.compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        let (_, landed) = idx.publication_snapshot(&ns).unwrap();
        idx.prepare_publication(&ns).unwrap();
        write_docs(&idx, &ns, &["d"]);
        assert_eq!(
            idx.rebase_onto(&ns, landed.clone()).unwrap(),
            RebaseOutcome::Rebased
        );
        let (expected, rebased) = idx.publication_snapshot(&ns).unwrap();
        assert_eq!(expected, landed.version);
        assert_eq!(rebased.segments.len(), landed.segments.len() + 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    // ── Segment GC (#239) ───────────────────────────────────────────────

    fn gc_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("kosha-test-gc-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn remove_path(dir: &Path) -> impl Fn(&str) -> Result<u64, KoshaError> + '_ {
        move |rel: &str| {
            let path = dir.join(rel);
            if path.is_dir() {
                std::fs::remove_dir_all(&path)?;
            } else {
                std::fs::remove_file(&path)?;
            }
            Ok(1)
        }
    }

    fn text_search(
        searcher: &kosha_query::Searcher,
        ns: &NamespaceId,
        manifest: &Manifest,
    ) -> usize {
        let query: kosha_core::SearchQuery =
            serde_json::from_value(serde_json::json!({"query_text": "doc", "max_results": 50}))
                .unwrap();
        searcher
            .search(ns, manifest, &query, Some(&manifest.tombstones))
            .unwrap()
            .results
            .len()
    }

    #[test]
    fn search_started_before_compaction_survives_compaction_and_local_gc() {
        let dir = gc_dir("inflight");
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone()).with_flush_threshold(2);
        for i in 0..4 {
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(format!("d{i}")),
                    fields: vec![Field::text("title", format!("doc number {i}"))],
                }],
            )
            .unwrap();
        }
        commit(&idx, &ns);
        let searcher = kosha_query::Searcher::new(dir.clone());

        // A search takes its snapshot (and opens the segments) before the
        // compaction, and is still running after it publishes.
        let snapshot = idx.manifest_shared(&ns).unwrap();
        let inputs: Vec<SegmentId> = segment_ids(&snapshot).into_iter().collect();
        assert_eq!(inputs.len(), 2);
        assert_eq!(text_search(&searcher, &ns, &snapshot), 4);
        // A reader the search holds directly (the lazily-read doc store).
        let reader = Arc::new(
            kosha_segment::SegmentReader::open(dir.join("test").join(&inputs[0].0)).unwrap(),
        );
        let reader_alive = Arc::downgrade(&reader);
        let in_use = |ns: &NamespaceId, seg: &SegmentId| {
            let held = seg == &inputs[0] && reader_alive.strong_count() > 0;
            searcher.release_segment(&ns.0, &seg.0) || held
        };

        assert!(
            idx.compact_namespace_with_options(&ns, CompactOptions::full())
                .unwrap()
                .merged
        );
        let (_, published) = idx.prepare_publication(&ns).unwrap().unwrap();
        idx.acknowledge_manifest(&ns, &published).unwrap();
        let mut retired: Vec<&SegmentId> =
            published.retired.iter().map(|o| &o.segment_id).collect();
        retired.sort_by(|a, b| a.0.cmp(&b.0));
        let mut expected: Vec<&SegmentId> = inputs.iter().collect();
        expected.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(retired, expected);
        assert!(published
            .retired
            .iter()
            .all(|o| o.retired_in_version == published.version && o.retired_at_ms > 0));

        // GC with zero grace while the snapshot is held: nothing goes.
        let pass = idx.reclaim_local(Duration::ZERO, in_use, remove_path(&dir));
        assert_eq!(pass.segments_removed, 0);
        assert_eq!(pass.pending, 2);
        assert_eq!(text_search(&searcher, &ns, &snapshot), 4);
        for id in &inputs {
            assert!(dir.join("test").join(&id.0).exists());
        }

        // The search finishes; the direct reader is still held.
        drop(snapshot);
        let pass = idx.reclaim_local(Duration::ZERO, in_use, remove_path(&dir));
        assert_eq!((pass.segments_removed, pass.pending), (1, 1));
        assert!(dir.join("test").join(&inputs[0].0).exists());
        assert_eq!(reader.doc_count(), 2);
        assert_eq!(reader.iter_doc_records().filter(|r| r.is_ok()).count(), 2);

        drop(reader);
        let pass = idx.reclaim_local(Duration::ZERO, in_use, remove_path(&dir));
        assert_eq!((pass.segments_removed, pass.pending), (1, 0));
        for id in &inputs {
            assert!(!dir.join("test").join(&id.0).exists());
        }
        assert_eq!(idx.local_retired_count(), 0);
        // New searches use the merged segment.
        let fresh = idx.manifest_shared(&ns).unwrap();
        assert_eq!(text_search(&searcher, &ns, &fresh), 4);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn local_gc_waits_for_the_grace_window() {
        let dir = gc_dir("grace");
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone()).with_flush_threshold(1);
        write_docs(&idx, &ns, &["a"]);
        write_docs(&idx, &ns, &["b"]);
        commit(&idx, &ns);
        idx.compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        // Not committed yet: the control store still lists the inputs.
        let pass = idx.reclaim_local(Duration::ZERO, |_, _| false, remove_path(&dir));
        assert_eq!((pass.segments_removed, pass.pending), (0, 2));
        commit(&idx, &ns);
        let pass = idx.reclaim_local(Duration::from_secs(3600), |_, _| false, remove_path(&dir));
        assert_eq!((pass.segments_removed, pass.pending), (0, 2));
        let pass = idx.reclaim_local(Duration::ZERO, |_, _| false, remove_path(&dir));
        assert_eq!((pass.segments_removed, pass.pending), (2, 0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn superseded_deletion_generations_are_recorded_and_reclaimed() {
        let dir = gc_dir("dv");
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone());
        write_docs(&idx, &ns, &["a", "b", "c"]);
        commit(&idx, &ns);
        delete_id(&idx, &ns, "a");
        let (_, first) = idx.prepare_publication(&ns).unwrap().unwrap();
        idx.acknowledge_manifest(&ns, &first).unwrap();
        let (seg, old) = first.deletion_vectors.iter().next().unwrap();
        let old_path = dir.join(old.path(&ns, seg).unwrap());
        assert!(old_path.exists());
        assert!(first.retired.is_empty());

        delete_id(&idx, &ns, "b");
        let (_, second) = idx.prepare_publication(&ns).unwrap().unwrap();
        // A retried prepare of the same candidate is byte-identical.
        let (_, again) = idx.prepare_publication(&ns).unwrap().unwrap();
        assert!(second.same_contents(&again));
        idx.acknowledge_manifest(&ns, &second).unwrap();
        let new = &second.deletion_vectors[seg];
        assert_ne!(new.generation, old.generation);
        assert_eq!(second.retired.len(), 1);
        assert_eq!(second.retired[0].segment_id, *seg);
        assert_eq!(
            second.retired[0].deletion_generation.as_deref(),
            Some(old.generation.as_str())
        );

        let pass = idx.reclaim_local(Duration::ZERO, |_, _| false, remove_path(&dir));
        assert_eq!(pass.deletion_vectors_removed, 1);
        assert!(!old_path.exists());
        assert!(dir.join(new.path(&ns, seg).unwrap()).exists());
        assert!(dir.join("test").join(&seg.0).join("doc_store.bin").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retirement_records_carry_forward_until_the_committed_manifest_drops_them() {
        let dir = gc_dir("carry");
        let ns = NamespaceId("test".into());
        let idx = Indexer::new(dir.clone()).with_flush_threshold(1);
        write_docs(&idx, &ns, &["a"]);
        write_docs(&idx, &ns, &["b"]);
        commit(&idx, &ns);
        idx.compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        let (_, compacted) = idx.prepare_publication(&ns).unwrap().unwrap();
        idx.acknowledge_manifest(&ns, &compacted).unwrap();
        assert_eq!(compacted.retired.len(), 2);
        assert_eq!(idx.retired_segment_count(), 2);

        // Later publishes keep the records, with their original stamps.
        write_docs(&idx, &ns, &["c"]);
        let (_, later) = idx.prepare_publication(&ns).unwrap().unwrap();
        assert_eq!(later.retired, compacted.retired);
        idx.acknowledge_manifest(&ns, &later).unwrap();

        // GC dropped them in a newer committed version: the writer adopts it
        // on restore and stops carrying them.
        let mut pruned = later.clone();
        pruned.retired.clear();
        pruned.version += 1;
        idx.restore_manifest(ns.clone(), pruned);
        write_docs(&idx, &ns, &["d"]);
        let (_, next) = idx.prepare_publication(&ns).unwrap().unwrap();
        assert!(next.retired.is_empty());
        assert_eq!(idx.retired_segment_count(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn latest_fields_for_columnar_matches_doc_record_full() {
        let dir = std::env::temp_dir().join(format!("kosha-col-cond-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let ns = NamespaceId("t/col".into());
        let idx = Indexer::new(dir.clone()).with_flush_threshold(100);
        idx.index_documents(
            ns.clone(),
            vec![
                Document {
                    id: DocumentId("d1".into()),
                    fields: vec![
                        Field::text("body", "hello world"),
                        Field::integer("version", 42),
                        Field::float_val("score", 3.5),
                        Field::keyword("tag", "alpha"),
                        Field::vector("emb", vec![0.1, 0.2, 0.3, 0.4]),
                    ],
                },
                Document {
                    id: DocumentId("d2".into()),
                    fields: vec![
                        Field::text("body", "second doc"),
                        Field::integer("version", 99),
                        Field::keyword("tag", "beta"),
                    ],
                },
            ],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();

        let ids = vec![
            DocumentId("d1".into()),
            DocumentId("d2".into()),
            DocumentId("missing".into()),
        ];
        for field in ["version", "score", "tag", "body"] {
            let full = idx.latest_fields(&ns, &ids).unwrap();
            let fast = idx.latest_fields_for(&ns, &ids, Some(field)).unwrap();
            assert_eq!(fast.len(), full.len(), "field={field}");
            for id in [&ids[0], &ids[1]] {
                let expected_val = full[id]
                    .iter()
                    .rev()
                    .find(|f| f.name == field)
                    .map(|f| &f.value);
                let got_val = fast[id]
                    .iter()
                    .rev()
                    .find(|f| f.name == field)
                    .map(|f| &f.value);
                assert_eq!(got_val, expected_val, "field={field} id={}", id.0);
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn buffered_upserts_mask_old_copies_in_tail_and_tombstone_on_flush() {
        let dir = std::env::temp_dir().join(format!("kosha-buf-upsert-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let ns = NamespaceId("t/buf-upsert".into());
        let idx = Indexer::new(dir.clone())
            .with_flush_threshold(100)
            .with_buffered_upserts(true);

        // Initial flushed segment with d1 (v=1) and d2 (v=1).
        idx.index_documents(
            ns.clone(),
            vec![
                Document {
                    id: DocumentId("d1".into()),
                    fields: vec![Field::integer("version", 1), Field::text("body", "old")],
                },
                Document {
                    id: DocumentId("d2".into()),
                    fields: vec![Field::integer("version", 1), Field::text("body", "keep")],
                },
            ],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let segs_before = idx.manifest_cloned(&ns).unwrap().segments.len();
        assert_eq!(segs_before, 1);

        // Upsert d1 (v=2) and insert d3 (v=1): must stay buffered (no extra segment yet).
        idx.index_documents(
            ns.clone(),
            vec![
                Document {
                    id: DocumentId("d1".into()),
                    fields: vec![Field::integer("version", 2), Field::text("body", "new")],
                },
                Document {
                    id: DocumentId("d3".into()),
                    fields: vec![Field::integer("version", 1), Field::text("body", "fresh")],
                },
            ],
        )
        .unwrap();
        assert_eq!(
            idx.manifest_cloned(&ns).unwrap().segments.len(),
            1,
            "buffered upsert must not build a synchronous -upsert- segment"
        );

        // Unindexed tail must mask d1's old location in segment 0.
        let tail = idx.unindexed_tail(&ns, None, None).unwrap().unwrap();
        assert_eq!(tail.documents.len(), 2);
        assert_eq!(
            tail.masked.values().map(Vec::len).sum::<usize>(),
            1,
            "old flushed copy of d1 must be masked in unindexed tail"
        );

        // latest_fields_for must immediately observe v=2 from the buffer.
        let latest = idx
            .latest_fields_for(&ns, &[DocumentId("d1".into())], Some("version"))
            .unwrap();
        assert_eq!(latest[&DocumentId("d1".into())][0].value, "2");

        // Flush commits the new segment AND tombstones the old d1 copy atomically.
        idx.flush_namespace(&ns).unwrap();
        let manifest = idx.manifest_cloned(&ns).unwrap();
        assert_eq!(manifest.segments.len(), 2);
        let old_seg = &manifest.segments[0].segment_id;
        assert_eq!(
            manifest.tombstones.get(old_seg).map(HashSet::len),
            Some(1),
            "old copy of d1 must be tombstoned on flush"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Split mode (#254) in one process: an indexer at its own data dir
    /// reads the ingest's WAL records through `through` and commits them
    /// stamped with the ingest's origin. The committed manifest.
    fn commit_by_indexer(
        ingest_dir: &Path,
        indexer: &Indexer,
        ns: &NamespaceId,
        origin: &str,
        through: u64,
    ) -> Manifest {
        let records: Vec<_> = wal::WalWriter::recover_sequenced(&ingest_dir.join("_wal"))
            .unwrap()
            .into_iter()
            .filter(|(seq, record)| *seq <= through && &record.namespace == ns)
            .collect();
        assert!(indexer.index_wal_records(ns, origin, records).unwrap());
        let committed = publish(indexer, ns);
        assert_eq!(committed.wal_checkpoint, through);
        // What a hydration from object storage would do.
        for (path, bytes) in tree_bytes(&indexer.data_dir.join(&ns.0)) {
            let rel = path.strip_prefix(&indexer.data_dir).unwrap();
            let to = ingest_dir.join(rel);
            std::fs::create_dir_all(to.parent().unwrap()).unwrap();
            std::fs::write(to, bytes).unwrap();
        }
        committed
    }

    fn wal_sequence(idx: &Indexer, ns: &NamespaceId) -> u64 {
        idx.ns_handle(ns).state.lock().unwrap().wal_sequence
    }

    /// The (id, first field) of every unindexed document, oldest first.
    fn unindexed(idx: &Indexer, ns: &NamespaceId) -> Vec<(String, String)> {
        let tail = idx.unindexed_tail(ns, None, None).unwrap().unwrap();
        tail.documents
            .iter()
            .map(|d| (d.id.0.clone(), d.fields[0].value.clone()))
            .collect()
    }

    /// Split mode: once an indexer commits the ingest's writes through a
    /// checkpoint, the ingest's adoption of that manifest (a refresh's
    /// restore, a rebase) drops every buffered document at or below it
    /// and keeps the rest. A copy of an id written after the checkpoint
    /// replaced an older buffered copy and keeps its own, higher position:
    /// live, and after a restart rebuilt the buffer from the WAL.
    #[test]
    fn committed_checkpoint_drops_covered_buffered_writes_and_keeps_newer_copies() {
        let dir = std::env::temp_dir().join(format!("kosha-trim-ingest-{}", uuid::Uuid::new_v4()));
        let indexer_dir =
            std::env::temp_dir().join(format!("kosha-trim-indexer-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("ns".into());
        let doc = |id: &str, text: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", text)],
        };
        let ingest = Indexer::new(dir.clone()).with_flush_threshold(1000);
        let origin = ingest.wal_origin_for(&ns).to_owned();
        ingest
            .index_documents(ns.clone(), vec![doc("a", "one")])
            .unwrap();
        ingest
            .index_documents(ns.clone(), vec![doc("b", "two")])
            .unwrap();
        let through = wal_sequence(&ingest, &ns);
        ingest
            .index_documents(ns.clone(), vec![doc("a", "three")])
            .unwrap();
        let indexer = Indexer::new(indexer_dir.clone());
        let committed = commit_by_indexer(&dir, &indexer, &ns, &origin, through);
        let newest = vec![("a".to_string(), "three".to_string())];

        assert_eq!(ingest.unindexed_usage(&ns).0, 2);
        ingest.restore_manifest(ns.clone(), committed.clone());
        assert_eq!(unindexed(&ingest, &ns), newest, "live buffer, restore");
        assert_eq!(ingest.unindexed_usage(&ns).0, 1);
        assert_eq!(ingest.pending_doc_count(&ns), 1);
        drop(ingest);

        let restarted = Indexer::new(dir.clone()).with_flush_threshold(1000);
        assert_eq!(restarted.pending_doc_count(&ns), 3 + 2, "buffer + records");
        restarted.restore_manifest(ns.clone(), committed.clone());
        assert_eq!(unindexed(&restarted, &ns), newest, "recovered, restore");
        assert_eq!(restarted.pending_doc_count(&ns), 1);
        drop(restarted);

        let restarted = Indexer::new(dir.clone()).with_flush_threshold(1000);
        assert_eq!(
            restarted.rebase_onto(&ns, committed.clone()).unwrap(),
            RebaseOutcome::Adopted
        );
        assert_eq!(unindexed(&restarted, &ns), newest, "recovered, rebase");
        assert_eq!(restarted.unindexed_usage(&ns).0, 1);
        drop(restarted);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&indexer_dir);
    }

    /// A WAL-recovered delete the committed checkpoint covers is applied
    /// already: adopting that manifest forgets it, so no later flush
    /// tombstones the id again (which would hit a copy written after it).
    #[test]
    fn committed_checkpoint_drops_covered_recovered_deletes() {
        let dir = std::env::temp_dir().join(format!("kosha-trim-delete-{}", uuid::Uuid::new_v4()));
        let indexer_dir =
            std::env::temp_dir().join(format!("kosha-trim-delete-idx-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("ns".into());
        let ingest = Indexer::new(dir.clone());
        let origin = ingest.wal_origin_for(&ns).to_owned();
        ingest
            .index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId("x".into()),
                    fields: vec![Field::text("text", "x")],
                }],
            )
            .unwrap();
        let delete = ingest
            .wal
            .append_delete(&ns, vec![DocumentId("x".into())])
            .unwrap();
        drop(ingest);
        let indexer = Indexer::new(indexer_dir.clone());
        let committed = commit_by_indexer(&dir, &indexer, &ns, &origin, delete);

        let restarted = Indexer::new(dir.clone());
        assert!(restarted.needs_recovery_hydration(&ns));
        assert_eq!(
            restarted.rebase_onto(&ns, committed.clone()).unwrap(),
            RebaseOutcome::Adopted
        );
        assert!(
            !restarted.needs_recovery_hydration(&ns),
            "the committed delete is still pending"
        );
        let tail = restarted.unindexed_tail(&ns, None, None).unwrap().unwrap();
        assert!(tail.deleted_ids.is_empty() && tail.documents.is_empty());
        assert_eq!(restarted.pending_doc_count(&ns), 0);
        drop(restarted);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&indexer_dir);
    }

    /// Local mode: the writer's own publication covers only what its flush
    /// took. Writes buffered after the flush stay buffered through the
    /// acknowledgement and a restore of the same manifest, and the next
    /// flush writes each document exactly once.
    #[test]
    fn own_publication_keeps_writes_buffered_after_its_flush() {
        let dir = std::env::temp_dir().join(format!("kosha-trim-local-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("ns".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", id)],
        };
        let idx = Indexer::new(dir.clone()).with_flush_threshold(1000);
        idx.index_documents(ns.clone(), vec![doc("a")]).unwrap();
        idx.flush_namespace(&ns).unwrap();
        idx.index_documents(ns.clone(), vec![doc("b")]).unwrap();
        let first = publish(&idx, &ns);
        assert!(first.wal_checkpoint > 0);
        let b = vec![("b".to_string(), "b".to_string())];
        assert_eq!(unindexed(&idx, &ns), b);
        idx.restore_manifest(ns.clone(), first);
        assert_eq!(unindexed(&idx, &ns), b);
        idx.flush_namespace(&ns).unwrap();
        let second = publish(&idx, &ns);
        let mut live: Vec<_> = live_records(&dir, &ns, &second)
            .into_iter()
            .map(|r| r.doc_id.0)
            .collect();
        live.sort();
        assert_eq!(live, ["a", "b"]);
        assert_eq!(idx.unindexed_usage(&ns).0, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Split mode: the ingest flushed `a` and `b` into a segment of its own
    /// and has not published it when an indexer commits the same writes.
    /// The rebase onto that commit keeps the ingest's segment (it is
    /// unpublished local work) but must not keep its copies live: the
    /// indexer's segment already holds them.
    #[test]
    fn rebase_drops_unpublished_flushed_copies_the_remote_committed() {
        let dir = std::env::temp_dir().join(format!("kosha-split-cas-{}", uuid::Uuid::new_v4()));
        let indexer_dir =
            std::env::temp_dir().join(format!("kosha-split-cas-idx-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("ns".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", id)],
        };
        let ingest = Indexer::new(dir.clone()).with_flush_threshold(1000);
        let origin = ingest.wal_origin_for(&ns).to_owned();
        ingest.index_documents(ns.clone(), vec![doc("a")]).unwrap();
        ingest.index_documents(ns.clone(), vec![doc("b")]).unwrap();
        let through = wal_sequence(&ingest, &ns);
        ingest.flush_namespace(&ns).unwrap();
        let indexer = Indexer::new(indexer_dir.clone());
        let committed = commit_by_indexer(&dir, &indexer, &ns, &origin, through);
        assert_eq!(
            ingest.rebase_onto(&ns, committed).unwrap(),
            RebaseOutcome::Rebased
        );
        let published = publish(&ingest, &ns);
        let a_b = vec![("a".into(), "a".into()), ("b".into(), "b".into())];
        assert_eq!(live_ids(&dir, &ns, &published), a_b);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&indexer_dir);
    }

    /// The same through the synchronous upsert path (buffered upserts off):
    /// its replacement segment holds a write the indexer also reads.
    #[test]
    fn rebase_drops_unpublished_upsert_copies_the_remote_committed() {
        let dir = std::env::temp_dir().join(format!("kosha-split-ups-{}", uuid::Uuid::new_v4()));
        let indexer_dir =
            std::env::temp_dir().join(format!("kosha-split-ups-idx-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("ns".into());
        let doc = |text: &str| Document {
            id: DocumentId("a".into()),
            fields: vec![Field::text("text", text)],
        };
        let ingest = Indexer::new(dir.clone()).with_flush_threshold(1000);
        let origin = ingest.wal_origin_for(&ns).to_owned();
        let indexer = Indexer::new(indexer_dir.clone());
        ingest
            .index_documents(ns.clone(), vec![doc("one")])
            .unwrap();
        let first = wal_sequence(&ingest, &ns);
        let committed = commit_by_indexer(&dir, &indexer, &ns, &origin, first);
        ingest.rebase_onto(&ns, committed).unwrap();
        // Collides with the indexer's flushed copy: a replacement segment.
        ingest
            .index_documents(ns.clone(), vec![doc("two")])
            .unwrap();
        let second = wal_sequence(&ingest, &ns);
        assert!(second > first);
        let committed = commit_by_indexer(&dir, &indexer, &ns, &origin, second);
        assert_eq!(
            ingest.rebase_onto(&ns, committed).unwrap(),
            RebaseOutcome::Rebased
        );
        let published = publish(&ingest, &ns);
        assert_eq!(
            live_ids(&dir, &ns, &published),
            vec![("a".into(), "two".into())]
        );
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&indexer_dir);
    }

    /// Split mode: `x` is written twice; the indexer commits the first
    /// write only, after the second replaced the first in the ingest's
    /// buffer. Whatever flushes the buffer next (a flush, or the flush a
    /// delete-by-query starts with) must tombstone the committed older copy,
    /// or both copies of `x` stay live.
    #[test]
    fn flush_after_adopting_an_older_copy_tombstones_it() {
        for via_delete in [false, true] {
            let dir =
                std::env::temp_dir().join(format!("kosha-split-older-{}", uuid::Uuid::new_v4()));
            let indexer_dir = std::env::temp_dir()
                .join(format!("kosha-split-older-idx-{}", uuid::Uuid::new_v4()));
            let ns = NamespaceId("ns".into());
            let doc = |text: &str| Document {
                id: DocumentId("x".into()),
                fields: vec![Field::text("text", text), Field::keyword("k", "v")],
            };
            let ingest = Indexer::new(dir.clone()).with_flush_threshold(1000);
            let origin = ingest.wal_origin_for(&ns).to_owned();
            ingest
                .index_documents(ns.clone(), vec![doc("one")])
                .unwrap();
            let through = wal_sequence(&ingest, &ns);
            ingest
                .index_documents(ns.clone(), vec![doc("two")])
                .unwrap();
            let indexer = Indexer::new(indexer_dir.clone());
            let committed = commit_by_indexer(&dir, &indexer, &ns, &origin, through);
            assert_eq!(
                ingest.rebase_onto(&ns, committed.clone()).unwrap(),
                RebaseOutcome::Adopted
            );
            if via_delete {
                let filter = FilterClause::Term {
                    term: HashMap::from([("k".into(), "no-such-value".into())]),
                };
                assert_eq!(ingest.delete_by_query(&ns, &committed, &filter).unwrap(), 0);
            } else {
                ingest.flush_namespace(&ns).unwrap();
            }
            let published = publish(&ingest, &ns);
            assert_eq!(
                live_ids(&dir, &ns, &published),
                vec![("x".into(), "two".into())],
                "via_delete={via_delete}"
            );
            let _ = std::fs::remove_dir_all(&dir);
            let _ = std::fs::remove_dir_all(&indexer_dir);
        }
    }

    /// Buffered upserts (any mode): a delete-by-query flushes the buffer
    /// first. A buffered copy of an id that also lives in a flushed segment
    /// must tombstone that copy in the same flush, as a flush pass does.
    #[test]
    fn delete_flush_resolves_buffered_upserts() {
        let dir =
            std::env::temp_dir().join(format!("kosha-delete-upsert-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("ns".into());
        let doc = |text: &str| Document {
            id: DocumentId("x".into()),
            fields: vec![Field::text("text", text), Field::keyword("k", "v")],
        };
        let idx = Indexer::new(dir.clone())
            .with_flush_threshold(1000)
            .with_buffered_upserts(true);
        idx.index_documents(ns.clone(), vec![doc("one")]).unwrap();
        idx.flush_namespace(&ns).unwrap();
        idx.index_documents(ns.clone(), vec![doc("two")]).unwrap();
        let before = idx.manifest_cloned(&ns).unwrap();
        let filter = FilterClause::Term {
            term: HashMap::from([("k".into(), "no-such-value".into())]),
        };
        assert_eq!(idx.delete_by_query(&ns, &before, &filter).unwrap(), 0);
        let published = publish(&idx, &ns);
        assert_eq!(
            live_ids(&dir, &ns, &published),
            vec![("x".into(), "two".into())]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn handoff_after_holder_crash_replays_wal_tail() {
        use crate::object_wal::{MemoryObjectBackend, ObjectWalStore};

        let backend = MemoryObjectBackend::new();
        let store_a: Arc<dyn wal::WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(backend.clone()), "ingest-a").unwrap());
        let store_b: Arc<dyn wal::WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(backend.clone()), "ingest-b").unwrap());
        let dir =
            std::env::temp_dir().join(format!("kosha-handoff-crash-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("acme/docs/_shard-0001".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", id)],
        };

        // Pod A writes and flushes batch 1, then writes batch 2 to its S3 WAL
        // without flushing and crashes (never flushes batch 2).
        let pod_a = Indexer::with_wal_store(dir.clone(), Arc::clone(&store_a))
            .unwrap()
            .with_flush_threshold(1000);
        let origin_a = pod_a.wal_origin_for(&ns).to_owned();
        pod_a
            .index_documents(ns.clone(), vec![doc("batch1")])
            .unwrap();
        pod_a.flush_namespace(&ns).unwrap();
        let m1 = pod_a.manifest(&ns).unwrap();
        pod_a.acknowledge_manifest(&ns, &m1).unwrap();
        pod_a
            .index_documents(ns.clone(), vec![doc("batch2-unflushed")])
            .unwrap();
        pod_a.sync_wal_frontier().unwrap();

        // Pod B takes over from m1, fences Pod A's WAL stream and replays
        // Pod A's uncheckpointed tail under origin_a before writing batch 3
        // under origin_b.
        let pod_b = Indexer::with_wal_store(dir.clone(), Arc::clone(&store_b))
            .unwrap()
            .with_flush_threshold(1000);
        let origin_b = pod_b.wal_origin_for(&ns).to_owned();
        pod_b.restore_manifest(ns.clone(), m1);
        let (replayed_origin, max_lsn, replayed_count) = pod_b
            .handoff_replay_namespace(Arc::clone(&store_a), &ns)
            .unwrap()
            .expect("old WAL stream had an origin");
        assert_eq!(replayed_origin, origin_a);
        assert_eq!(replayed_count, 1);
        assert!(max_lsn > 0);

        // Pod A's old WAL writer is now fenced and cannot commit new writes.
        let stale_write = pod_a.index_documents(ns.clone(), vec![doc("stale-from-a")]);
        assert!(
            stale_write.is_err(),
            "old WAL stream must be fenced after handoff: {stale_write:?}"
        );

        // Pod B accepts batch 3 under its own WAL origin and flushes.
        pod_b
            .index_documents(ns.clone(), vec![doc("batch3-from-b")])
            .unwrap();
        pod_b.flush_namespace(&ns).unwrap();
        let final_manifest = pod_b.manifest(&ns).unwrap();
        assert_eq!(final_manifest.wal_checkpoint_for(&origin_a), max_lsn);
        assert!(final_manifest.wal_checkpoint_for(&origin_b) > 0);
        assert!(final_manifest.wal_checkpoints.contains_key(&origin_a));
        assert!(final_manifest.wal_checkpoints.contains_key(&origin_b));

        let mut live: Vec<_> = live_records(&dir, &ns, &final_manifest)
            .into_iter()
            .map(|r| r.doc_id.0)
            .collect();
        live.sort();
        assert_eq!(live, ["batch1", "batch2-unflushed", "batch3-from-b"]);
        drop(pod_a);
        drop(pod_b);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ack_after_takeover_is_refused() {
        use crate::object_wal::{MemoryObjectBackend, ObjectWalStore};

        let backend = MemoryObjectBackend::new();
        let store: Arc<dyn wal::WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(backend.clone()), "ingest-a").unwrap());
        let dir = std::env::temp_dir().join(format!("kosha-ack-refused-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("acme/docs/_shard-0002".into());
        let idx = Indexer::with_wal_store(dir.clone(), store)
            .unwrap()
            .with_flush_threshold(1000);
        // Simulate losing the writer lease while `wal.wait_durable` was in flight.
        let lease_lost = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let lease_lost_hook = Arc::clone(&lease_lost);
        idx.set_post_durable_lease_check(Arc::new(move |namespace| {
            if lease_lost_hook.load(std::sync::atomic::Ordering::SeqCst) {
                Err(KoshaError::Fenced {
                    namespace: namespace.clone(),
                    token: 1,
                    current: 2,
                })
            } else {
                Ok(())
            }
        }));

        let err = idx
            .index_documents_deferred(
                ns.clone(),
                vec![Document {
                    id: DocumentId("lost-ack".into()),
                    fields: vec![Field::text("text", "must not ack")],
                }],
            )
            .expect_err("write must be refused after post-durable lease takeover");
        assert!(
            matches!(err, KoshaError::Fenced { .. }),
            "expected Fenced error, got {err:?}"
        );
        assert_eq!(
            idx.pending_doc_count(&ns),
            0,
            "refused write must not be applied into the local memtable"
        );
        drop(idx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn shard_returning_to_old_pod_replays_nothing_stale() {
        use crate::object_wal::{MemoryObjectBackend, ObjectWalStore};

        let backend = MemoryObjectBackend::new();
        let store_a: Arc<dyn wal::WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(backend.clone()), "ingest-a").unwrap());
        let store_b: Arc<dyn wal::WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(backend.clone()), "ingest-b").unwrap());
        let dir = std::env::temp_dir().join(format!("kosha-aba-handoff-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("acme/docs/_shard-0003".into());
        let doc = |id: &str, text: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", text)],
        };

        // 1. Shard lives on Pod A: write doc1 & doc2, flush, commit manifest m1
        //    (deliberately do NOT clear Pod A's WAL objects, simulating retained
        //    WAL files on S3).
        let pod_a = Indexer::with_wal_store(dir.clone(), Arc::clone(&store_a))
            .unwrap()
            .with_flush_threshold(1000);
        let origin_a = pod_a.wal_origin_for(&ns).to_owned();
        pod_a
            .index_documents(
                ns.clone(),
                vec![doc("d1", "delete me"), doc("d2", "keep me")],
            )
            .unwrap();
        pod_a.flush_namespace(&ns).unwrap();
        pod_a.sync_wal_frontier().unwrap();
        let m1 = pod_a.manifest(&ns).unwrap();
        let cp_a = m1.wal_checkpoint_for(&origin_a);
        assert!(cp_a > 0);
        drop(pod_a);

        // 2. Shard moves to Pod B: Pod B deletes d1 and writes d3, flushing m2
        //    (manifest.wal_origin is now origin_b, while wal_checkpoints retains
        //    origin_a -> cp_a!).
        let pod_b = Indexer::with_wal_store(dir.clone(), Arc::clone(&store_b))
            .unwrap()
            .with_flush_threshold(1000);
        let origin_b = pod_b.wal_origin_for(&ns).to_owned();
        pod_b.restore_manifest(ns.clone(), m1);
        pod_b
            .handoff_replay_namespace(Arc::clone(&store_a), &ns)
            .unwrap();
        let cur_manifest = pod_b.manifest(&ns).unwrap();
        let delete_filter: kosha_core::FilterClause = serde_json::from_value(
            serde_json::json!({"contains_tokens": {"field": "text", "text": "delete"}}),
        )
        .unwrap();
        pod_b
            .delete_by_query(&ns, &cur_manifest, &delete_filter)
            .unwrap();
        pod_b
            .index_documents(ns.clone(), vec![doc("d3", "added on b")])
            .unwrap();
        pod_b.flush_namespace(&ns).unwrap();
        pod_b.sync_wal_frontier().unwrap();
        let m2 = pod_b.manifest(&ns).unwrap();
        assert_eq!(m2.wal_origin.as_deref(), Some(origin_b.as_str()));
        assert_eq!(m2.wal_checkpoint_for(&origin_a), cp_a);
        drop(pod_b);

        // 3. Shard returns to Pod A (reopening Pod A's retained WAL stream!):
        //    restoring m2 must respect `wal_checkpoints[origin_a] == cp_a` and
        //    replay NOTHING stale from Pod A's old WAL — d1 stays deleted!
        let pod_a_reopened = Indexer::with_wal_store(dir.clone(), Arc::clone(&store_a))
            .unwrap()
            .with_flush_threshold(1000);
        pod_a_reopened.restore_manifest(ns.clone(), m2.clone());
        assert_eq!(
            pod_a_reopened.pending_doc_count(&ns),
            0,
            "returning shard must forget already-checkpointed records of origin_a"
        );
        let (_, _, replayed_from_a) = pod_a_reopened
            .handoff_replay_namespace(Arc::clone(&store_a), &ns)
            .unwrap()
            .unwrap();
        assert_eq!(
            replayed_from_a, 0,
            "nothing stale should be replayed from Pod A's old WAL"
        );
        let m3 = pod_a_reopened.manifest(&ns).unwrap();
        let mut live: Vec<_> = live_records(&dir, &ns, &m3)
            .into_iter()
            .map(|r| r.doc_id.0)
            .collect();
        live.sort();
        assert_eq!(live, ["d2", "d3"], "d1 must remain deleted after A->B->A");
        drop(pod_a_reopened);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn id_index_excludes_masked_docs_in_shared_segments() {
        let dir = std::env::temp_dir().join(format!("kosha-m2-idindex-{}", uuid::Uuid::new_v4()));
        let root = NamespaceId("acme/shared".into());
        let idx = Indexer::new(dir.clone()).with_flush_threshold(1000);
        let docs: Vec<Document> = (0..200)
            .map(|i| Document {
                id: DocumentId(format!("doc-{i:04}")),
                fields: vec![Field::text("title", format!("item {i}"))],
            })
            .collect();
        idx.index_documents(root.clone(), docs).unwrap();
        idx.flush_namespace(&root).unwrap();
        let root_m = idx.manifest(&root).unwrap();
        let seg = root_m.segments[0].clone();
        let seg_dir = root_m.segment_dir(&dir, &root, &seg.segment_id);

        // Build 4 shard manifests referencing the shared segment with route masks.
        let masks =
            route_masks_for_segment_dir(&seg_dir, seg.doc_count, None, &[0, 1, 2, 3], 4).unwrap();
        let mut total_indexed_across_shards = 0usize;
        for s in 0..4u32 {
            let shard_ns = kosha_core::sharding::shard_namespace(&root, s);
            let dead: HashSet<u32> = masks[&s].iter().collect();
            let expected_live = (seg.doc_count as usize) - dead.len();
            let shard_manifest = Manifest {
                version: 1,
                segments: vec![seg.clone()],
                tombstones: HashMap::from([(seg.segment_id.clone(), dead)]),
                branch: Some(kosha_core::branch::BranchInfo {
                    parent: root.clone(),
                    parent_version: root_m.version,
                    segment_homes: HashMap::from([(seg.segment_id.clone(), root.clone())]),
                }),
                ..Default::default()
            };
            idx.restore_manifest(shard_ns.clone(), shard_manifest);
            // Trigger IdIndex build via `existing_ids`.
            let _ = idx
                .existing_ids(&shard_ns, &[DocumentId("doc-0000".into())])
                .unwrap();
            let indexed = idx.id_index_len(&shard_ns).expect("id index built");
            assert_eq!(
                indexed, expected_live,
                "shard {s} IdIndex must hold only its {expected_live} live docs, not all {}",
                seg.doc_count
            );
            total_indexed_across_shards += indexed;
        }
        assert_eq!(total_indexed_across_shards, 200);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_moves_live_docs_out_of_shared_segments() {
        let dir =
            std::env::temp_dir().join(format!("kosha-shared-compact-{}", uuid::Uuid::new_v4()));
        let root = NamespaceId("acme/compact-shared".into());
        let shard0 = kosha_core::sharding::shard_namespace(&root, 0);
        let idx = Indexer::new(dir.clone()).with_flush_threshold(1000);
        let docs: Vec<Document> = (0..80)
            .map(|i| Document {
                id: DocumentId(format!("doc-{i:04}")),
                fields: vec![Field::text("title", format!("shared doc {i}"))],
            })
            .collect();
        idx.index_documents(root.clone(), docs).unwrap();
        idx.flush_namespace(&root).unwrap();
        let root_m = idx.manifest(&root).unwrap();
        let seg = root_m.segments[0].clone();
        let seg_dir = root_m.segment_dir(&dir, &root, &seg.segment_id);
        let masks =
            route_masks_for_segment_dir(&seg_dir, seg.doc_count, None, &[0, 1, 2, 3], 4).unwrap();
        let dead: HashSet<u32> = masks[&0].iter().collect();
        let expected_live: Vec<String> = (0..80)
            .map(|i| format!("doc-{i:04}"))
            .filter(|id| kosha_core::sharding::shard_for_document(id, 4) == 0)
            .collect();

        let shard_manifest = Manifest {
            version: 1,
            segments: vec![seg.clone()],
            tombstones: HashMap::from([(seg.segment_id.clone(), dead)]),
            branch: Some(kosha_core::branch::BranchInfo {
                parent: root.clone(),
                parent_version: root_m.version,
                segment_homes: HashMap::from([(seg.segment_id.clone(), root.clone())]),
            }),
            ..Default::default()
        };
        idx.restore_manifest(shard0.clone(), shard_manifest);

        // Even with a single shared segment and default CompactionPolicy
        // (tombstone_ratio_bp = None), tiered compaction recognizes the masked
        // shared segment and rewrites shard 0's live docs into a shard-owned segment!
        let m_before = idx.manifest(&shard0).unwrap();
        let policy = crate::compaction::CompactionPolicy {
            tombstone_ratio_bp: None,
            ..Default::default()
        };
        assert!(
            crate::compaction::needs_compaction(&m_before, &policy),
            "masked shared segment must trigger tiered compaction"
        );
        let res = idx
            .compact_namespace_with_options(
                &shard0,
                crate::compaction::CompactOptions::tiered(policy),
            )
            .unwrap();
        assert!(res.merged, "shared segment must be rewritten");
        assert!(res.output.is_some());

        let m_after = idx.manifest(&shard0).unwrap();
        assert_eq!(m_after.segments.len(), 1);
        let owned = &m_after.segments[0];
        assert_ne!(owned.segment_id, seg.segment_id);
        assert!(
            !m_after.is_inherited_segment(&shard0, &owned.segment_id),
            "compacted output must be shard-owned, not inherited"
        );
        assert_eq!(owned.doc_count as usize, expected_live.len());
        assert!(m_after.tombstones.is_empty());
        let mut actual_live: Vec<String> = live_records(&dir, &shard0, &m_after)
            .into_iter()
            .map(|r| r.doc_id.0)
            .collect();
        actual_live.sort();
        let mut expected_sorted = expected_live;
        expected_sorted.sort();
        assert_eq!(actual_live, expected_sorted);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn total_fields_limit_enforced_from_schema_and_default() {
        let dir =
            std::env::temp_dir().join(format!("kosha-total-fields-limit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let idx = Indexer::new(dir.clone())
            .with_wal(false)
            .with_default_total_fields_limit(Some(3));
        let ns = NamespaceId("logs".into());

        // First write adds 3 distinct fields -> accepted.
        let doc1 = Document {
            id: DocumentId("d1".into()),
            fields: vec![
                Field::keyword("a", "1"),
                Field::keyword("b", "2"),
                Field::integer("c", 3),
            ],
        };
        idx.index_documents(ns.clone(), vec![doc1]).unwrap();
        idx.flush_namespace(&ns).unwrap();

        // Repeat of existing fields -> still 3 distinct -> accepted.
        let doc2 = Document {
            id: DocumentId("d2".into()),
            fields: vec![Field::keyword("a", "x"), Field::integer("c", 9)],
        };
        idx.index_documents(ns.clone(), vec![doc2]).unwrap();

        // New 4th field -> rejected with InvalidQuery mentioning the limit.
        let doc3 = Document {
            id: DocumentId("d3".into()),
            fields: vec![Field::keyword("d", "overflow")],
        };
        let err = idx.index_documents(ns.clone(), vec![doc3]).unwrap_err();
        assert!(
            matches!(&err, KoshaError::InvalidQuery(msg) if msg.contains("Limit of total fields [3]")),
            "expected field-limit error, got {err:?}"
        );

        // Raising the namespace's schema cap overrides the server default.
        idx.set_schema(
            &ns,
            kosha_core::NamespaceSchema {
                total_fields_limit: Some(5),
                ..Default::default()
            },
        )
        .unwrap();
        let doc4 = Document {
            id: DocumentId("d4".into()),
            fields: vec![Field::keyword("d", "ok"), Field::keyword("e", "ok")],
        };
        idx.index_documents(ns.clone(), vec![doc4]).unwrap();

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn packed_v3_wide_segment_round_trips_and_filters() {
        let dir = std::env::temp_dir().join(format!("kosha-packed-v3-wide-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let seg_dir = dir.join("seg-v3");
        std::fs::create_dir_all(&seg_dir).unwrap();
        let mut w = kosha_segment::SegmentWriter::new(SegmentId("seg-v3".into()), seg_dir.clone())
            .with_filters_write_version(3);
        for d in 0..20u32 {
            let mut fields = vec![
                Field::date_val("@timestamp", format!("2026-12-01T00:00:{:02}Z", d)),
                Field::keyword("service", format!("svc-{}", d % 4)),
            ];
            for f in 0..100usize {
                fields.push(Field::keyword(
                    format!("attr.{f:03}"),
                    format!("v{}", d % 5),
                ));
            }
            w.add_document(DocumentId(format!("d{d}")), fields);
        }
        let footer = w.finalize(kosha_core::Bm25Params::default()).unwrap();
        // Packed v3 emits filters.pack + filters.toc, zero filters-NNN.col files.
        assert!(seg_dir.join(kosha_core::FILTERS_TOC_FILE).is_file());
        assert!(seg_dir.join(kosha_core::FILTERS_PACK_FILE).is_file());
        let col_files: usize = std::fs::read_dir(&seg_dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".col"))
            .count();
        assert_eq!(
            col_files, 0,
            "v3 packed mode must not emit per-column .col files"
        );

        // Wide footer (>64 columns) uses compact JSON (no pretty newlines).
        let raw_footer = std::fs::read_to_string(seg_dir.join("footer.json")).unwrap();
        assert!(
            !raw_footer.contains('\n'),
            "wide footer should be compact JSON"
        );

        // Deduplicated filter_files_for lists filters.pack only once.
        assert_eq!(
            footer.filter_files_for(None),
            vec![
                kosha_core::FILTERS_TOC_FILE.to_string(),
                kosha_core::FILTERS_PACK_FILE.to_string()
            ]
        );

        let reader = kosha_segment::SegmentReader::open_with_arc_footer(
            seg_dir.clone(),
            false,
            Some(std::sync::Arc::new(footer)),
            None,
        )
        .unwrap();
        let clause: kosha_core::FilterClause =
            serde_json::from_str(r#"{"term": {"attr.042": "v2"}}"#).unwrap();
        let matched: Vec<u32> = reader.evaluate_filter(&clause).unwrap().iter().collect();
        assert_eq!(matched, vec![2, 7, 12, 17]);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn append_only_and_adaptive_flush_reduce_segment_sprawl() {
        let dir =
            std::env::temp_dir().join(format!("kosha-adaptive-flush-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let idx = Indexer::new(dir.clone())
            .with_wal(false)
            .with_flush_threshold(100)
            .with_adaptive_flush(true, 5_000);
        let ns = NamespaceId("logs".into());

        // Write 3,000 events rapidly in batches of 100 via append-only fast path.
        // Without adaptive flush, threshold=100 would flush 30 tiny segments;
        // with adaptive flush, the effective threshold scales up immediately.
        for b in 0..30usize {
            let batch: Vec<Document> = (0..100usize)
                .map(|i| Document {
                    id: DocumentId(format!("e-{b}-{i}")),
                    fields: vec![
                        Field::date_val("@timestamp", "2026-12-01T00:00:00Z"),
                        Field::keyword("service", "api"),
                    ],
                })
                .collect();
            idx.index_documents_append_only(ns.clone(), batch).unwrap();
        }
        idx.flush_namespace(&ns).unwrap();
        let manifest = idx.manifest(&ns).unwrap();
        let total_docs: u64 = manifest
            .segments
            .iter()
            .map(|s| u64::from(s.doc_count))
            .sum();
        assert_eq!(total_docs, 3_000);
        assert!(
            manifest.segments.len() <= 5,
            "adaptive flush should avoid 30 tiny segments, got {}",
            manifest.segments.len()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The overlap a takeover after a failed commit leaves: this writer
    /// applied WAL records past its published checkpoint, and a remote
    /// commit covers records past that checkpoint too, all of them or some.
    /// A remote that did not index past it (a compaction), or indexed
    /// another origin, is no overlap.
    #[test]
    fn unpublished_wal_overlap_is_any_remote_progress_past_the_published_checkpoint() {
        let dir = std::env::temp_dir().join(format!("kosha-wal-overlap-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("docs".into());
        let record = |id: &str| {
            kosha_core::WalRecord::new(
                ns.clone(),
                vec![Document {
                    id: DocumentId(id.into()),
                    fields: vec![Field::text("text", id)],
                }],
            )
        };
        let idx = Indexer::new(dir.clone());
        assert!(idx
            .index_wal_records(&ns, "ingest-0", vec![(1, record("a")), (2, record("b"))])
            .unwrap());
        let published = publish(&idx, &ns);
        assert_eq!(published.wal_checkpoint_for("ingest-0"), 2);
        let remote = |origin: &str, through: u64| {
            let mut remote = published.clone();
            remote.version += 1;
            remote.record_wal_checkpoint(origin, through);
            remote
        };
        assert_eq!(
            idx.unpublished_wal_overlap(&ns, &remote("ingest-0", 4)),
            None,
            "nothing unpublished"
        );

        assert!(idx
            .index_wal_records(
                &ns,
                "ingest-0",
                vec![(3, record("c")), (4, record("d")), (5, record("e"))]
            )
            .unwrap());
        let overlap = |remote: &Manifest| idx.unpublished_wal_overlap(&ns, remote);
        assert_eq!(
            overlap(&remote("ingest-0", 2)),
            None,
            "the remote indexed nothing new"
        );
        assert_eq!(overlap(&remote("ingest-1", 9)), None, "another origin");
        for through in [3, 5, 7] {
            assert_eq!(
                overlap(&remote("ingest-0", through)).as_deref(),
                Some("ingest-0"),
                "{through}"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A round after a drop and reload: the namespace's `wal_sequence` can
    /// stand past the reloaded checkpoint (records applied before the
    /// drop, never committed). The round's checkpoint is the last LSN it
    /// applied, not that counter, so the records between stay to be read.
    #[test]
    fn a_round_checkpoints_the_last_lsn_it_applied_not_a_stale_wal_sequence() {
        let dir = std::env::temp_dir().join(format!("kosha-wal-through-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("docs".into());
        let record = |id: &str| {
            kosha_core::WalRecord::new(
                ns.clone(),
                vec![Document {
                    id: DocumentId(id.into()),
                    fields: vec![Field::text("text", id)],
                }],
            )
        };
        let idx = Indexer::new(dir.clone());
        assert!(idx
            .index_wal_records(&ns, "ingest-0", vec![(1, record("a")), (2, record("b"))])
            .unwrap());
        let committed = publish(&idx, &ns);
        assert!(idx
            .index_wal_records(&ns, "ingest-0", vec![(3, record("c")), (4, record("d"))])
            .unwrap());
        assert_eq!(wal_sequence(&idx, &ns), 4);

        // An ingest writer's forget keeps its sequence; a round applied on
        // the reloaded state must still checkpoint only what it applied.
        assert!(idx.forget_namespace(&ns));
        idx.restore_manifest(ns.clone(), committed.clone());
        assert_eq!(
            wal_sequence(&idx, &ns),
            4,
            "the stale counter this guards against"
        );
        let round = idx
            .index_wal_round(&ns, "ingest-0", 2, vec![(3, record("c"))])
            .unwrap();
        assert_eq!(
            round,
            Some((3, 1)),
            "checkpoint 3, not 4: record 4 is still to read"
        );

        // An indexer's forget drops it: the reload sets it to the checkpoint.
        assert!(idx.forget_indexed_namespace(&ns));
        idx.restore_manifest(ns.clone(), committed);
        assert_eq!(wal_sequence(&idx, &ns), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A pass after a drop and reload: the namespace's `wal_sequence` can
    /// stand past the reloaded checkpoint (records applied before the
    /// drop, never committed). Records applied from part of the tail
    /// checkpoint the last LSN applied, not that counter, so the records
    /// past it stay to be read.
    #[test]
    fn wal_records_checkpoint_the_last_lsn_applied_not_a_stale_wal_sequence() {
        let dir = std::env::temp_dir().join(format!("kosha-wal-through-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("docs".into());
        let record = |id: &str| {
            kosha_core::WalRecord::new(
                ns.clone(),
                vec![Document {
                    id: DocumentId(id.into()),
                    fields: vec![Field::text("text", id)],
                }],
            )
        };
        let idx = Indexer::new(dir.clone());
        assert!(idx
            .index_wal_records(&ns, "ingest-0", vec![(1, record("a")), (2, record("b"))])
            .unwrap());
        let committed = publish(&idx, &ns);
        assert!(idx
            .index_wal_records(&ns, "ingest-0", vec![(3, record("c")), (4, record("d"))])
            .unwrap());
        assert_eq!(wal_sequence(&idx, &ns), 4);

        // An ingest writer's forget keeps its sequence; records applied on
        // the reloaded state must still checkpoint only what was applied.
        assert!(idx.forget_namespace(&ns));
        idx.restore_manifest(ns.clone(), committed.clone());
        assert_eq!(
            wal_sequence(&idx, &ns),
            4,
            "the stale counter this guards against"
        );
        assert!(idx
            .index_wal_records(&ns, "ingest-0", vec![(3, record("c"))])
            .unwrap());
        let manifest = idx.manifest(&ns).unwrap();
        assert_eq!(
            manifest.wal_checkpoint_for("ingest-0"),
            3,
            "record 4 is still to read"
        );

        // An indexer's forget drops it: the reload sets it to the checkpoint.
        assert!(idx.forget_indexed_namespace(&ns));
        idx.restore_manifest(ns.clone(), committed);
        assert_eq!(wal_sequence(&idx, &ns), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delete_by_ids_keeps_unflushed_buffer_recoverable_in_wal() {
        let dir = std::env::temp_dir().join(format!("kosha-vdel-wal-cp-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("docs".into());
        let doc = |id: &str| Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("text", id)],
        };

        let published_manifest = {
            let idx = Indexer::new(dir.clone()).with_flush_threshold(100);
            idx.index_documents(ns.clone(), vec![doc("flushed")])
                .unwrap();
            idx.flush_namespace(&ns).unwrap();
            let _ = publish(&idx, &ns);

            // Buffer `kept` (unflushed) and `victim` (unflushed), then delete `victim`
            // with a versioned tombstone and publish the manifest WITHOUT flushing `kept`.
            idx.index_documents(ns.clone(), vec![doc("kept"), doc("victim")])
                .unwrap();
            let tomb = kosha_core::VersionedTombstone {
                field: "version".into(),
                version: "5".into(),
                deleted_at_ms: unix_now_ms(),
            };
            let out = idx
                .delete_by_ids_measured(
                    &ns,
                    &[DocumentId("victim".into())],
                    vec![(DocumentId("victim".into()), tomb)],
                )
                .unwrap();
            assert_eq!(out.documents, 1);
            publish(&idx, &ns)
        };

        // Restart from disk + published manifest: `kept` MUST still be recovered from WAL
        // (because `delete_by_ids_measured` did not advance `wal_checkpoint` past it),
        // while `victim` remains deleted with its versioned tombstone intact.
        let recovered = Indexer::new(dir.clone()).with_flush_threshold(100);
        recovered.restore_manifest(ns.clone(), published_manifest);
        let ids = [
            DocumentId("flushed".into()),
            DocumentId("kept".into()),
            DocumentId("victim".into()),
        ];
        let alive = recovered.existing_ids(&ns, &ids).unwrap();
        assert!(alive.contains(&DocumentId("flushed".into())));
        assert!(alive.contains(&DocumentId("kept".into())));
        assert!(!alive.contains(&DocumentId("victim".into())));
        let tombs = recovered.versioned_tombstones_for(&ns, &ids);
        assert_eq!(tombs[&DocumentId("victim".into())].version, "5");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rebase_merges_versioned_tombstones_three_way() {
        let dir = std::env::temp_dir().join(format!("kosha-vdel-rebase-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("docs".into());
        let tomb = |v: &str| kosha_core::VersionedTombstone {
            field: "version".into(),
            version: v.into(),
            deleted_at_ms: 1_800_000_000_000,
        };

        let idx = Indexer::new(dir.clone()).with_flush_threshold(100);
        // Base published manifest holds tombstone `shared` at v5 and `remote_cleared` at v3.
        idx.delete_by_ids_measured(
            &ns,
            &[],
            vec![
                (DocumentId("shared".into()), tomb("5")),
                (DocumentId("remote_cleared".into()), tomb("3")),
            ],
        )
        .unwrap();
        let base_manifest = publish(&idx, &ns);

        // Local writer adds `local_only` at v9 and raises `shared` to v8.
        idx.delete_by_ids_measured(
            &ns,
            &[],
            vec![
                (DocumentId("local_only".into()), tomb("9")),
                (DocumentId("shared".into()), tomb("8")),
            ],
        )
        .unwrap();

        // Remote writer (from base) clears `remote_cleared`, adds `remote_only` at v4,
        // and sets `shared` to v6 (lower than local v8).
        let mut remote = base_manifest.clone();
        remote.version += 1;
        remote.versioned_tombstones.remove("remote_cleared");
        remote
            .versioned_tombstones
            .insert("remote_only".into(), tomb("4"));
        remote
            .versioned_tombstones
            .insert("shared".into(), tomb("6"));

        let outcome = idx.rebase_onto(&ns, remote).unwrap();
        assert_eq!(outcome, RebaseOutcome::Rebased);
        let merged = idx.manifest(&ns).unwrap();
        assert_eq!(merged.versioned_tombstones["shared"].version, "8");
        assert_eq!(merged.versioned_tombstones["local_only"].version, "9");
        assert_eq!(merged.versioned_tombstones["remote_only"].version, "4");
        assert!(!merged.versioned_tombstones.contains_key("remote_cleared"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn unconditional_id_delete_clears_superseded_versioned_tombstone_of_buffered_doc() {
        let dir =
            std::env::temp_dir().join(format!("kosha-vdel-uncond-buf-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("docs".into());
        let id = DocumentId("doc-1".into());
        let tomb7 = kosha_core::VersionedTombstone {
            field: "version".into(),
            version: "7".into(),
            deleted_at_ms: unix_now_ms(),
        };

        let idx = Indexer::new(dir.clone()).with_flush_threshold(100);
        // 1. Versioned delete at v7 records tombstone in manifest.
        idx.delete_by_ids_measured(&ns, &[], vec![(id.clone(), tomb7)])
            .unwrap();
        assert_eq!(
            idx.versioned_tombstones_for(&ns, std::slice::from_ref(&id))
                .get(&id)
                .map(|t| t.version.as_str()),
            Some("7")
        );

        // 2. Newer v8 upsert lands in the unflushed buffer (manifest tombstone not flushed yet).
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: id.clone(),
                fields: vec![Field::integer("version", 8), Field::text("text", "alive")],
            }],
        )
        .unwrap();
        assert!(idx
            .versioned_tombstones_for(&ns, std::slice::from_ref(&id))
            .is_empty());

        // 3. Unconditional delete by ID removes the buffered doc and MUST NOT resurrect stale v7 tombstone.
        let out = idx
            .delete_by_ids_measured(&ns, std::slice::from_ref(&id), Vec::new())
            .unwrap();
        assert_eq!(out.documents, 1);
        assert!(idx
            .existing_ids(&ns, std::slice::from_ref(&id))
            .unwrap()
            .is_empty());
        assert!(
            idx.versioned_tombstones_for(&ns, std::slice::from_ref(&id))
                .is_empty(),
            "stale pre-upsert versioned tombstone must not resurface after unconditional delete"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn replace_documents_if_exists_skips_missing_and_removes_fields() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-replace-if-exists-983-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let idx = Indexer::new(dir.clone());
        let ns = NamespaceId("replace-983".into());

        // 1. Seed one flushed doc and one buffered doc.
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d1".into()),
                fields: vec![
                    Field::keyword("tag", "alpha"),
                    Field::keyword("keep", "yes"),
                    Field::text("body", "flushed document"),
                ],
            }],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();
        idx.index_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d2".into()),
                fields: vec![
                    Field::keyword("tag", "beta"),
                    Field::text("body", "buffered document"),
                ],
            }],
        )
        .unwrap();
        let ver_before_skip = idx.manifest_version(&ns).unwrap();

        // 2. Patch ONLY missing doc with if_exists=true: must not write or bump version.
        let (written, results) = idx
            .replace_documents_with_options(
                ns.clone(),
                vec![(
                    Document {
                        id: DocumentId("ghost".into()),
                        fields: vec![Field::keyword("tag", "phantom")],
                    },
                    Vec::new(),
                )],
                true,
            )
            .unwrap();
        assert_eq!(written, 0);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].id, "ghost");
        assert_eq!(results[0].status, "skipped");
        assert_eq!(idx.manifest_version(&ns).unwrap(), ver_before_skip);
        assert!(idx
            .existing_ids(&ns, &[DocumentId("ghost".into())])
            .unwrap()
            .is_empty());

        // 3. Mixed batch: update flushed d1 (removing `tag`), update buffered d2, skip `ghost`.
        let (written, results) = idx
            .replace_documents_with_options(
                ns.clone(),
                vec![
                    (
                        Document {
                            id: DocumentId("d1".into()),
                            fields: vec![Field::keyword("status", "reviewed")],
                        },
                        vec!["tag".into()],
                    ),
                    (
                        Document {
                            id: DocumentId("ghost".into()),
                            fields: vec![Field::keyword("status", "nope")],
                        },
                        Vec::new(),
                    ),
                    (
                        Document {
                            id: DocumentId("d2".into()),
                            fields: vec![],
                        },
                        vec!["tag".into()],
                    ),
                ],
                true,
            )
            .unwrap();
        assert_eq!(written, 2);
        assert_eq!(
            results
                .iter()
                .map(|r| (r.id.as_str(), r.status.as_str()))
                .collect::<Vec<_>>(),
            vec![("d1", "applied"), ("ghost", "skipped"), ("d2", "applied")]
        );
        assert!(idx
            .existing_ids(&ns, &[DocumentId("ghost".into())])
            .unwrap()
            .is_empty());

        let fields = idx
            .latest_fields_for(
                &ns,
                &[DocumentId("d1".into()), DocumentId("d2".into())],
                None,
            )
            .unwrap();
        let d1_names: Vec<&str> = fields[&DocumentId("d1".into())]
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        assert!(
            !d1_names.contains(&"tag"),
            "tag should be removed: {d1_names:?}"
        );
        assert!(d1_names.contains(&"keep"));
        assert!(d1_names.contains(&"status"));
        let d2_names: Vec<&str> = fields[&DocumentId("d2".into())]
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        assert!(
            !d2_names.contains(&"tag"),
            "tag should be removed on d2: {d2_names:?}"
        );
        assert!(d2_names.contains(&"body"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn segment_format_defaults_shrink_vectors_doc_store_and_posting_shards() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-seg-format-985-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let defaults = SegmentFormatDefaults::from_lookup(|_| None);
        assert!(defaults.sized_posting_shards);
        assert_eq!(
            defaults.vector_quantization.default,
            kosha_core::VectorQuantization::I8
        );
        assert!(defaults.doc_store_zstd.is_some());

        let idx = Indexer::new(dir.clone()).with_segment_format_defaults(defaults);
        let ns = NamespaceId("fmt-985".into());
        let dim = 64;
        let docs: Vec<Document> = (0..120)
            .map(|i| {
                let mut v = vec![0.0f32; dim];
                v[i % dim] = 1.0;
                v[(i + 7) % dim] = 0.5;
                let vec_str = serde_json::to_string(&v).unwrap();
                Document {
                    id: DocumentId(format!("d{i}")),
                    fields: vec![
                        Field::text(
                            "content",
                            format!("indemnification legal clause {i} fiduciary duty contract"),
                        ),
                        Field {
                            name: "vector".into(),
                            field_type: kosha_core::FieldType::Vector,
                            value: vec_str,
                        },
                    ],
                }
            })
            .collect();
        idx.index_documents(ns.clone(), docs).unwrap();
        idx.flush_namespace(&ns).unwrap();

        let manifest = idx.manifest_shared(&ns).unwrap();
        assert_eq!(manifest.segments.len(), 1);
        let seg_dir = manifest.segment_dir(&dir, &ns, &manifest.segments[0].segment_id);
        let reader = kosha_segment::SegmentReader::open(seg_dir.clone()).unwrap();
        let footer = reader.footer();
        assert!(
            footer.doc_store_compression.is_some(),
            "doc_store.bin should be zstd compressed"
        );
        assert!(
            footer.posting_blob_shards.is_some_and(|s| s <= 4),
            "sized posting shards should avoid 256-file sprawl, got {:?}",
            footer.posting_blob_shards
        );
        assert_eq!(
            footer.vector_fields.as_ref().unwrap()[0].quantization,
            kosha_core::VectorQuantization::I8
        );

        let posting_files = std::fs::read_dir(&seg_dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with("postings-"))
            .count();
        assert!(
            posting_files <= 4,
            "expected <= 4 posting shard files, found {posting_files}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_preserves_euclidean_metric_and_rejects_mixed_metrics() {
        let dir =
            std::env::temp_dir().join(format!("kosha-euclid-compact-{}", uuid::Uuid::new_v4()));
        let ns = NamespaceId("euclid".into());
        let idx = Indexer::new(dir.clone()).with_flush_threshold(100);
        let schema: kosha_core::NamespaceSchema = serde_json::from_value(serde_json::json!({
            "embedding": {"distance_metric": "euclidean_squared"},
            "fields": {"emb": {"type": "vector"}}
        }))
        .unwrap();
        idx.set_initial_schema(&ns, schema).unwrap();

        // Write two segments under euclidean_squared.
        for batch in 0..2u32 {
            let docs: Vec<Document> = (0..10u32)
                .map(|i| {
                    let scale = 1.0 + (batch * 10 + i) as f32;
                    Document {
                        id: DocumentId(format!("b{batch}-d{i}")),
                        fields: vec![Field::vector("emb", vec![scale, 0.0, 0.0, 0.0])],
                    }
                })
                .collect();
            idx.index_documents(ns.clone(), docs).unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        let manifest_before = idx.manifest(&ns).unwrap();
        assert_eq!(manifest_before.segments.len(), 2);

        // Compaction merges both segments and preserves `euclidean_squared` in footer.
        let merged = idx
            .compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        let merged_id = merged
            .output
            .expect("compaction should produce a merged segment");
        let merged_footer =
            kosha_segment::SegmentReader::read_footer(&dir.join(&ns.0).join(&merged_id.0)).unwrap();
        assert_eq!(
            merged_footer.vector_fields.as_ref().unwrap()[0].distance_metric,
            kosha_core::DistanceMetric::EuclideanSquared
        );

        // Now inject a cosine segment alongside the euclidean segment and verify
        // compaction refuses the mixed-metric merge.
        let mixed_ns = NamespaceId("mixed".into());
        let s_euclid = SegmentId("seg-euclid".into());
        let mut w1 = kosha_segment::SegmentWriter::new(
            s_euclid.clone(),
            dir.join(&mixed_ns.0).join(&s_euclid.0),
        )
        .with_default_distance_metric(kosha_core::DistanceMetric::EuclideanSquared);
        w1.add_document(
            DocumentId("e1".into()),
            vec![Field::vector("emb", vec![1.0, 0.0, 0.0, 0.0])],
        );
        w1.finalize(kosha_core::Bm25Params::default()).unwrap();

        let s_cos = SegmentId("seg-cosine".into());
        let mut w2 =
            kosha_segment::SegmentWriter::new(s_cos.clone(), dir.join(&mixed_ns.0).join(&s_cos.0))
                .with_default_distance_metric(kosha_core::DistanceMetric::Cosine);
        w2.add_document(
            DocumentId("c1".into()),
            vec![Field::vector("emb", vec![2.0, 0.0, 0.0, 0.0])],
        );
        w2.finalize(kosha_core::Bm25Params::default()).unwrap();

        let mut mixed_manifest = kosha_core::Manifest::empty(1);
        mixed_manifest.segments.push(kosha_core::ManifestEntry {
            segment_id: s_euclid,
            doc_count: 1,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        });
        mixed_manifest.segments.push(kosha_core::ManifestEntry {
            segment_id: s_cos,
            doc_count: 1,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        });
        idx.restore_manifest(mixed_ns.clone(), mixed_manifest);
        let err = idx
            .compact_namespace_with_options(&mixed_ns, CompactOptions::full())
            .unwrap_err();
        assert!(
            err.to_string().contains("mixed distance metrics"),
            "expected mixed distance metrics refusal, got: {err}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn manifest_entry_records_size_bytes_on_flush_replace_and_compaction() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-size-bytes-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let idx = Indexer::new(dir.clone());
        let ns = NamespaceId("acme/sized".into());

        // 1. Normal flush records exact segment directory byte size.
        idx.index_documents(
            ns.clone(),
            vec![
                Document {
                    id: DocumentId("d1".into()),
                    fields: vec![Field::text(
                        "body",
                        "quick brown fox jumps over the lazy dog",
                    )],
                },
                Document {
                    id: DocumentId("d2".into()),
                    fields: vec![Field::text("body", "another document with search terms")],
                },
            ],
        )
        .unwrap();
        idx.flush_namespace(&ns).unwrap();
        let m1 = idx.manifest_cloned(&ns).unwrap();
        assert_eq!(m1.segments.len(), 1);
        let seg1_disk = segment_dir_bytes(&dir.join(&ns.0).join(&m1.segments[0].segment_id.0))
            .expect("seg1 on disk");
        assert!(seg1_disk > 0);
        assert_eq!(m1.segments[0].size_bytes, Some(seg1_disk));

        // 2. Replacement upsert (creates a new replacement segment directly) records size_bytes.
        idx.replace_documents(
            ns.clone(),
            vec![Document {
                id: DocumentId("d1".into()),
                fields: vec![Field::text(
                    "body",
                    "updated quick brown fox with additional terms for replacement",
                )],
            }],
        )
        .unwrap();
        let m2 = idx.manifest_cloned(&ns).unwrap();
        assert_eq!(m2.segments.len(), 2);
        for entry in &m2.segments {
            let on_disk = segment_dir_bytes(&dir.join(&ns.0).join(&entry.segment_id.0))
                .expect("segment on disk");
            assert_eq!(entry.size_bytes, Some(on_disk));
        }

        // 3. Compaction records merged segment's byte size and persists it in manifest JSON.
        let compact = idx
            .compact_namespace_with_options(&ns, CompactOptions::full())
            .unwrap();
        assert!(compact.merged);
        let m3 = idx.manifest_cloned(&ns).unwrap();
        assert_eq!(m3.segments.len(), 1);
        let merged_disk = segment_dir_bytes(&dir.join(&ns.0).join(&m3.segments[0].segment_id.0))
            .expect("merged segment on disk");
        assert!(merged_disk > 0);
        assert_eq!(m3.segments[0].size_bytes, Some(merged_disk));
        let json = serde_json::to_string(&m3).unwrap();
        assert!(
            json.contains(&format!(r#""size_bytes":{merged_disk}"#)),
            "manifest JSON should persist size_bytes: {json}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn segment_paths_for_ids_returns_only_matching_flushed_segments() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-seg-paths-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let idx = Indexer::new(dir.clone());
        let ns = NamespaceId("acme/targeted".into());

        // Flush 3 distinct segments so each id lives in a different segment.
        for (doc_id, text) in [("d1", "seg one"), ("d2", "seg two"), ("d3", "seg three")] {
            idx.index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId(doc_id.into()),
                    fields: vec![Field::text("body", text)],
                }],
            )
            .unwrap();
            idx.flush_namespace(&ns).unwrap();
        }
        // Leave one document buffered (not flushed).
        idx.index_documents_deferred(
            ns.clone(),
            vec![Document {
                id: DocumentId("buffered".into()),
                fields: vec![Field::text("body", "in memory only")],
            }],
        )
        .unwrap();

        let manifest = idx.manifest_cloned(&ns).unwrap();
        assert_eq!(manifest.segments.len(), 3);
        let seg2_dir = manifest.segment_dir(&dir, &ns, &manifest.segments[1].segment_id);

        // Unknown id and buffered id require zero flushed segments.
        assert!(idx
            .segment_paths_for_ids(&ns, &[DocumentId("missing".into())])
            .unwrap()
            .is_empty());
        assert!(idx
            .segment_paths_for_ids(&ns, &[DocumentId("buffered".into())])
            .unwrap()
            .is_empty());

        // Matching a flushed id returns only the single segment holding it.
        let paths = idx
            .segment_paths_for_ids(
                &ns,
                &[
                    DocumentId("missing".into()),
                    DocumentId("buffered".into()),
                    DocumentId("d2".into()),
                ],
            )
            .unwrap();
        assert_eq!(paths, vec![seg2_dir]);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
