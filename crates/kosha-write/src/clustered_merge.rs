//! G2 phase B step 2: the clustered merge kernel.
//!
//! A clustered plan ([`crate::layout_compaction::PlanLayout`]) either
//! relabels segments to a deeper level (trivial move, manifest only) or
//! merges its inputs in sort-key order into key-contiguous outputs, cut at
//! the target size on a key boundary, published in one CAS that replaces
//! the N inputs with the M outputs.
//!
//! Inputs sorted under the current epoch stream record by record (O(k)
//! records in flight). Any other input is read through a *sorted view*:
//! one pass computes every live document's sort key into one arena
//! (4 B offset + 4 B doc_seq + the key per document, no record kept), the
//! permutation is sorted, and records are then read one at a time by
//! doc_seq ([`kosha_segment::SegmentReader::doc_record_raw`]).
//!
//! Every input document's position in the merged output is kept as one
//! global sequence per input document (`Vec<u32>`, 4 B/doc: RC3's
//! representation); an output covers a contiguous range of global
//! sequences, so (output, doc_seq) = partition by the outputs' starts.
//! A delete that lands mid-merge is carried through it; vector postings
//! are seeded per output from the same map.

//!
//! **Coordination (phase B step 4).**
//! - RC3 carry-deletes (#1018, merged into this branch) keeps one
//!   `CompactionRemap` per input for `rebase_onto`; it is multi-output:
//!   each input's global map (`Input::remap`) plus every output's `start`,
//!   recorded by the publish below, so a remote delete or upsert tombstone
//!   on an input lands on the output that holds the document. Trivial moves
//!   change no segment and need no remap.
//! - C3 memory admission (`fix/compaction-memory-admission`, not in this
//!   base) estimates one writer holding every input doc. A clustered job
//!   holds one output's writer at a time; its bound is
//!   `writer_est(min(target_bytes, sum of inputs)) + sum over inputs of
//!   (reader_base + 4 B x docs [+ (8 + key) B x live docs when the input is
//!   read through a sorted view]) + fixed` (`outputs_bound`).

use std::collections::{BinaryHeap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use kosha_core::layout::{LevelTag, QuantileSampler, SortKeySpec};
use kosha_core::{Bm25Params, KoshaError, ManifestEntry, NamespaceId, SegmentId};

use crate::layout_compaction::{self, PlanKind, PlanLayout};
use crate::{CompactResult, MergePlan, NamespaceHandle};

/// What `compact_with_selector` snapshotted under the state lock.
pub(crate) struct Snapshot {
    pub tombstones: HashMap<SegmentId, HashSet<u32>>,
    pub bm25_params: Bm25Params,
    pub segments_before: usize,
    pub analysis: kosha_core::AnalysisConfig,
    pub time_field: String,
    pub input_dirs: HashMap<SegmentId, PathBuf>,
    pub dead_inputs: HashSet<SegmentId>,
    /// The namespace layout when the plan was made.
    pub layout: Option<kosha_core::LayoutConfig>,
}

/// Where an input's records come from.
enum Records {
    /// The local segment (hydrated, or local-only storage).
    Local(Box<kosha_segment::SegmentReader>),
    /// Phase G: ranged reads, front to back ([`crate::stream_merge`]).
    Streamed(Box<Streamed>),
}

/// A streamed input and its vector posting layouts, read once on first
/// use (a hydrated reader keeps its centroids resident the same way).
struct Streamed {
    segment: kosha_segment::stream_input::StreamedSegment,
    layouts: std::cell::RefCell<HashMap<String, Option<kosha_segment::VectorPostingLayout>>>,
}

impl Records {
    fn footer(&self) -> &kosha_core::Footer {
        match self {
            Records::Local(r) => r.footer(),
            Records::Streamed(s) => s.segment.footer(),
        }
    }

    fn doc_count(&self) -> u32 {
        match self {
            Records::Local(r) => r.doc_count(),
            Records::Streamed(s) => s.segment.doc_count(),
        }
    }

    fn doc_record_raw(&mut self, seq: u32) -> Result<kosha_segment::RawDocRecord, KoshaError> {
        match self {
            Records::Local(r) => r.doc_record_raw(seq),
            Records::Streamed(s) => s.segment.record(seq),
        }
    }

    fn local(&self) -> Result<&kosha_segment::SegmentReader, KoshaError> {
        match self {
            Records::Local(r) => Ok(r),
            Records::Streamed(s) => Err(KoshaError::Io(std::io::Error::other(format!(
                "compaction: streamed input {} would be read out of order (only sorted inputs \
                 stream); nothing published",
                s.segment.describe()
            )))),
        }
    }

    /// [`crate::collect_output_centroids`] for this input.
    fn offer_centroids(
        &self,
        global: &[u32],
        start: u32,
        end: u32,
        acc: &mut HashMap<String, crate::OutputCentroids>,
    ) {
        let s = match self {
            Records::Local(r) => {
                return crate::collect_output_centroids(
                    r,
                    global,
                    start,
                    end,
                    (end - start) as usize,
                    acc,
                )
            }
            Records::Streamed(s) => s,
        };
        for meta in s.segment.footer().vector_fields.iter().flatten() {
            if !crate::offers_centroids(meta) {
                continue;
            }
            let mut layouts = s.layouts.borrow_mut();
            let layout = layouts.entry(meta.name.clone()).or_insert_with(|| {
                s.segment
                    .vector_posting_layout(&meta.name)
                    .unwrap_or_else(|e| {
                        eprintln!(
                            "WARN: compaction: cannot read the vector postings of {} field '{}' \
                             ({e}) — its centroids are not used",
                            s.segment.describe(),
                            meta.name
                        );
                        None
                    })
            });
            if let Some(layout) = layout {
                crate::add_layout_centroids(
                    &meta.name,
                    layout,
                    global,
                    start,
                    end,
                    (end - start) as usize,
                    acc,
                );
            }
        }
    }
}

/// One live input being merged.
struct Input {
    entry: ManifestEntry,
    reader: Records,
    /// `Some`: the live doc_seqs in key order (sorted view). `None`: the
    /// input is already sorted under the epoch and streams in doc_seq order.
    order: Option<Vec<u32>>,
    /// Next position (in `order`, or the next doc_seq).
    pos: usize,
    /// Old doc_seq -> global output sequence (`u32::MAX`: not copied).
    remap: Vec<u32>,
    /// Last key streamed from a sorted input (order check).
    last_key: Option<Vec<u8>>,
}

/// The output being written: id, writer, first global sequence, first and
/// last key.
type OpenOutput = (
    SegmentId,
    kosha_segment::SegmentWriter,
    u32,
    Vec<u8>,
    Vec<u8>,
);

struct Output {
    seg_id: SegmentId,
    start: u32,
    count: u32,
    first_key: Vec<u8>,
    last_key: Vec<u8>,
    footer: kosha_core::Footer,
    size_bytes: Option<u64>,
}

/// The key of `fields` under `spec`, reusing `buf`.
fn key_of(spec: &SortKeySpec, fields: &[kosha_core::Field]) -> Vec<u8> {
    spec.sort_key(fields)
}

impl Input {
    /// The next live record and its key, or `None` at the end.
    fn next(
        &mut self,
        spec: &SortKeySpec,
        dead: Option<&HashSet<u32>>,
    ) -> Result<Option<(Vec<u8>, kosha_segment::RawDocRecord)>, KoshaError> {
        match &self.order {
            Some(order) => {
                let Some(&seq) = order.get(self.pos) else {
                    return Ok(None);
                };
                self.pos += 1;
                let rec = self.reader.doc_record_raw(seq)?;
                let key = key_of(spec, &rec.record.fields);
                Ok(Some((key, rec)))
            }
            None => loop {
                let seq = self.pos as u32;
                if seq >= self.reader.doc_count() {
                    return Ok(None);
                }
                self.pos += 1;
                if dead.is_some_and(|d| d.contains(&seq)) {
                    continue;
                }
                let rec = self.reader.doc_record_raw(seq)?;
                let key = key_of(spec, &rec.record.fields);
                if self.last_key.as_ref().is_some_and(|k| *k > key) {
                    // Tagged sorted but is not: abort the job (nothing is
                    // published) rather than write overlapping outputs.
                    return Err(KoshaError::CorruptSegment(format!(
                        "clustered merge: segment {} is tagged sorted (epoch {}) but doc_seq \
                         {seq} breaks key order",
                        self.entry.segment_id.0, spec.epoch
                    )));
                }
                self.last_key = Some(key.clone());
                return Ok(Some((key, rec)));
            },
        }
    }
}

/// One unsorted input's live documents with their key column images,
/// read once (fields only, no vectors): `blobs` holds each document's
/// [`SortKeySpec::column_images_into`] blob at `offs[i]..offs[i + 1]`.
struct Images {
    seqs: Vec<u32>,
    offs: Vec<u32>,
    blobs: Vec<u8>,
}

fn read_images(
    reader: &kosha_segment::SegmentReader,
    spec: &SortKeySpec,
    dead: Option<&HashSet<u32>>,
) -> Result<Images, KoshaError> {
    let n = reader.doc_count();
    let mut out = Images {
        seqs: Vec::with_capacity(n as usize),
        offs: Vec::with_capacity(n as usize + 1),
        blobs: Vec::new(),
    };
    let mut blob = Vec::new();
    for seq in 0..n {
        if dead.is_some_and(|d| d.contains(&seq)) {
            continue;
        }
        let rec = reader.doc_record_fields(seq)?;
        spec.column_images_into(&rec.fields, &mut blob);
        out.offs.push(out.blobs.len() as u32);
        out.blobs.extend_from_slice(&blob);
        out.seqs.push(seq);
    }
    out.offs.push(out.blobs.len() as u32);
    Ok(out)
}

impl Images {
    fn blob(&self, i: usize) -> &[u8] {
        &self.blobs[self.offs[i] as usize..self.offs[i + 1] as usize]
    }

    /// The live doc_seqs in key order under `spec` (sorted view). The keys
    /// go into one arena (4 B offset + the key per document) and the
    /// images are dropped with `self`.
    fn order(self, spec: &SortKeySpec) -> Vec<u32> {
        let mut arena: Vec<u8> = Vec::new();
        let mut offs: Vec<u32> = Vec::with_capacity(self.seqs.len() + 1);
        let mut key = Vec::new();
        for i in 0..self.seqs.len() {
            spec.key_from_images(self.blob(i), &mut key);
            offs.push(arena.len() as u32);
            arena.extend_from_slice(&key);
        }
        offs.push(arena.len() as u32);
        let seqs = self.seqs;
        drop(self.blobs);
        let mut idx: Vec<u32> = (0..seqs.len() as u32).collect();
        let at = |i: u32| &arena[offs[i as usize] as usize..offs[i as usize + 1] as usize];
        idx.sort_by(|&a, &b| {
            at(a)
                .cmp(at(b))
                .then(seqs[a as usize].cmp(&seqs[b as usize]))
        });
        idx.into_iter().map(|i| seqs[i as usize]).collect()
    }
}

impl crate::Indexer {
    /// Run a clustered plan. Called by `compact_with_selector` with the
    /// namespace's `compact` lock held and `state` released.
    pub(crate) fn compact_clustered(
        &self,
        namespace: &NamespaceId,
        handle: &NamespaceHandle,
        plan: &MergePlan,
        pl: PlanLayout,
        snap: Snapshot,
        vector_index: Option<kosha_segment::VectorCompactionMode>,
    ) -> Result<CompactResult, KoshaError> {
        if pl.kind == PlanKind::Move {
            return Ok(self.publish_move(handle, plan, &pl, snap.segments_before));
        }
        let Some(mut spec) = snap.layout.as_ref().and_then(SortKeySpec::from_layout) else {
            return Ok(CompactResult::unchanged(snap.segments_before));
        };
        if spec.epoch != pl.epoch {
            return Ok(CompactResult::unchanged(snap.segments_before));
        }

        // Phase G: a bulk job streams every input sorted under this epoch
        // (the inputs it would not re-sort) when streams are set.
        let streams = pl
            .bulk
            .as_ref()
            .is_some_and(|b| b.streamed)
            .then(|| self.merge_streams())
            .flatten();
        let stream_stats = Arc::new(kosha_segment::stream_input::StreamStats::default());
        let stream_started = std::time::Instant::now();
        let resampling = self.compaction_policy.layout.quantiles && spec.wants_quantiles();
        let mut inputs: Vec<Input> = Vec::new();
        for entry in &plan.inputs {
            if snap.dead_inputs.contains(&entry.segment_id) {
                continue;
            }
            let dir = snap.input_dirs[&entry.segment_id].clone();
            let sorted = !resampling && entry.level.as_ref().is_some_and(|t| t.epoch == spec.epoch);
            let mut streamed = None;
            if let Some(streams) = streams.as_ref().filter(|_| sorted) {
                let source = streams.source(namespace, &entry.segment_id, &dir);
                streamed = kosha_segment::stream_input::StreamedSegment::open_with_window(
                    source,
                    Arc::clone(&stream_stats),
                    streams.window_bytes(),
                )?;
                if streamed.is_none() {
                    // No usable doc_store.offsets: read it hydrated.
                    eprintln!(
                        "INFO: compaction {}: input {} cannot stream (no usable \
                         doc_store.offsets); hydrating it",
                        namespace.0, entry.segment_id.0
                    );
                    streams.hydrate(namespace, &dir)?;
                }
            }
            let reader = match streamed {
                Some(segment) => Records::Streamed(Box::new(Streamed {
                    segment,
                    layouts: Default::default(),
                })),
                None => Records::Local(Box::new(kosha_segment::SegmentReader::open(dir)?)),
            };
            inputs.push(Input {
                remap: vec![u32::MAX; reader.doc_count() as usize],
                entry: entry.clone(),
                reader,
                order: None,
                pos: 0,
                last_key: None,
            });
        }

        // Quantiles for a Z-order key are sampled from the data being
        // rewritten; the outputs are sorted under the next epoch, which
        // the publish records together with the quantiles.
        let mut new_layout: Option<kosha_core::LayoutConfig> = None;
        // Sampled once per key: the first clustered job of an epoch that
        // wants quantiles samples its inputs, and the next epoch carries
        // them; the current epoch's other segments are then rewritten
        // like any legacy segment.
        // One read of every input that is not already sorted under this
        // epoch (fields only): its key column images. With a Z-order key
        // still wanting quantiles, every input is re-sorted under the next
        // epoch, and the quantiles are sampled from these same images.
        let sampling = self.compaction_policy.layout.quantiles && spec.wants_quantiles();
        let mut images: Vec<Option<Images>> = Vec::with_capacity(inputs.len());
        for input in &inputs {
            let sorted = !sampling
                && input
                    .entry
                    .level
                    .as_ref()
                    .is_some_and(|t| t.epoch == spec.epoch);
            images.push(if sorted {
                None
            } else {
                Some(read_images(
                    input.reader.local()?,
                    &spec,
                    snap.tombstones.get(&input.entry.segment_id),
                )?)
            });
        }
        if sampling {
            let mut sampler = QuantileSampler::new(spec.columns.len());
            for im in images.iter().flatten() {
                for i in 0..im.seqs.len() {
                    sampler.offer_images(im.blob(i));
                }
            }
            let mut layout = snap.layout.clone().expect("spec came from it");
            layout.quantiles = Some(sampler.quantiles(&spec));
            layout.epoch = layout.epoch.saturating_add(1);
            spec = SortKeySpec::from_layout(&layout).expect("same key");
            new_layout = Some(layout);
        }
        for (input, im) in inputs.iter_mut().zip(images) {
            if let Some(im) = im {
                input.order = Some(im.order(&spec));
            }
        }

        // Output writers share today's single-output settings.
        let mut any_input_compressed = false;
        let mut any_input_blocked = false;
        let mut metrics: std::collections::BTreeMap<String, kosha_core::DistanceMetric> =
            Default::default();
        let mut input_bytes = 0u64;
        let mut live_docs = 0u64;
        let mut all_docs = 0u64;
        for input in &inputs {
            let footer = input.reader.footer();
            any_input_compressed |= footer.doc_store_compression.is_some();
            any_input_blocked |= footer.inverted_prefix_index;
            for vf in footer.vector_fields.iter().flatten() {
                if let Some(&prev) = metrics.get(&vf.name) {
                    if prev != vf.distance_metric {
                        return Err(KoshaError::InvalidQuery(format!(
                            "compaction refused: vector field '{}' has mixed distance metrics",
                            vf.name
                        )));
                    }
                } else {
                    metrics.insert(vf.name.clone(), vf.distance_metric);
                }
            }
            let local = || crate::segment_dir_bytes(&snap.input_dirs[&input.entry.segment_id]);
            input_bytes += match input.reader {
                // Phase G: a streamed input's local directory is absent or
                // partial; the manifest has its whole size.
                Records::Streamed(_) => input.entry.size_bytes.or_else(local),
                Records::Local(_) => local().or(input.entry.size_bytes),
            }
            .unwrap_or(0);
            let dead = snap
                .tombstones
                .get(&input.entry.segment_id)
                .map_or(0, |d| d.len()) as u64;
            live_docs += (input.reader.doc_count() as u64).saturating_sub(dead);
            all_docs += input.reader.doc_count() as u64;
        }
        // Docs per output: the target bytes at the inputs' bytes per stored
        // document (dead documents occupy input bytes too, so they count in
        // the divisor; counting only live ones would cut small outputs).
        let target_docs: u64 = if pl.target_bytes >= u64::MAX / 8 || input_bytes == 0 {
            u64::MAX
        } else {
            ((pl.target_bytes as u128 * all_docs as u128 / input_bytes as u128) as u64).max(1)
        };
        let _ = live_docs;
        let seed_vectors = vector_index
            .unwrap_or_else(kosha_segment::VectorCompactionMode::from_env)
            != kosha_segment::VectorCompactionMode::Rebuild;
        let ns_dir = self.data_dir.join(&namespace.0);
        let new_writer = |seg_id: &SegmentId| {
            let mut w = self.apply_segment_format(
                kosha_segment::SegmentWriter::new(seg_id.clone(), ns_dir.join(&seg_id.0))
                    .with_analysis(&snap.analysis)
                    .with_time_field(&snap.time_field)
                    .inherit_doc_store_compression(any_input_compressed)
                    .inherit_inverted_prefix_index(any_input_blocked)
                    .with_vector_radius_reference(true),
            );
            for (field, metric) in &metrics {
                w = w.with_distance_metric(field.clone(), *metric);
            }
            w
        };
        let new_id = || {
            SegmentId(format!(
                "{}-compact-{}",
                namespace.0.replace('/', "_"),
                uuid::Uuid::new_v4().simple()
            ))
        };

        // Every finalized output's directory is removed again if the job
        // fails before its publish.
        struct Cleanup(Vec<PathBuf>);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                for dir in &self.0 {
                    let _ = std::fs::remove_dir_all(dir);
                }
            }
        }
        let mut cleanup = Cleanup(Vec::new());
        // Outputs uploaded before the publish (phase G): reported as
        // orphans unless the publish lands.
        let uploads = Uploads::new(namespace);

        let mut outputs: Vec<Output> = Vec::new();
        let mut heap: BinaryHeap<std::cmp::Reverse<(Vec<u8>, usize)>> = BinaryHeap::new();
        let mut heads: Vec<Option<kosha_segment::RawDocRecord>> =
            (0..inputs.len()).map(|_| None).collect();
        for (i, input) in inputs.iter_mut().enumerate() {
            let dead = snap.tombstones.get(&input.entry.segment_id);
            if let Some((key, rec)) = input.next(&spec, dead)? {
                heads[i] = Some(rec);
                heap.push(std::cmp::Reverse((key, i)));
            }
        }
        let mut global: u32 = 0;
        let mut cur: Option<OpenOutput> = None;
        let mut contributors: HashSet<usize> = HashSet::new();
        let mut seeding = crate::VectorSeeding::default();

        let finalize = |cur: OpenOutput,
                        end: u32,
                        contributors: &HashSet<usize>,
                        inputs: &[Input],
                        outputs: &mut Vec<Output>,
                        cleanup: &mut Cleanup,
                        seeding: &mut crate::VectorSeeding|
         -> Result<(), KoshaError> {
            let (seg_id, mut writer, start, first_key, last_key) = cur;
            // Phase E: start centroids from the contributors (see
            // `collect_output_centroids`), never membership seeds.
            let mut offered = 0usize;
            if seed_vectors {
                let mut acc: HashMap<String, crate::OutputCentroids> = HashMap::new();
                // In input order: equal-weight candidates then keep the same
                // order on every run (a HashSet's order is per process).
                let mut order: Vec<usize> = contributors.iter().copied().collect();
                order.sort_unstable();
                for i in order {
                    inputs[i]
                        .reader
                        .offer_centroids(&inputs[i].remap, start, end, &mut acc);
                }
                for (field, c) in acc {
                    let (start_centroids, covered) = c.finish((end - start) as usize);
                    offered += start_centroids.len();
                    writer.seed_vector_centroids(&field, start_centroids, covered);
                }
            }
            let vector_builds = writer.vector_index_builds();
            let dir = ns_dir.join(&seg_id.0);
            let started = std::time::Instant::now();
            let footer = writer.finalize(snap.bm25_params.clone())?;
            let finalize_ms = started.elapsed().as_millis();
            // The plain merge's line (one per column), for every column of
            // a clustered output, plus its build path and purity proxy.
            for build in vector_builds.lock().unwrap().iter() {
                match build.path() {
                    "centroids" => seeding.centroids += 1,
                    "scratch" => seeding.scratch += 1,
                    _ => seeding.other += 1,
                }
                eprintln!(
                    "INFO: compaction {}/{} vector field '{}': {build} clustered_output=1 \
                     build_path={} start_centroids={} centroids_offered={} postings={} \
                     cohesion={:.4} contributors={} finalize_ms={}",
                    namespace.0,
                    seg_id.0,
                    build.field,
                    build.path(),
                    build.start_centroids,
                    offered,
                    build.postings,
                    build.cohesion,
                    contributors.len(),
                    finalize_ms
                );
            }
            cleanup.0.push(dir.clone());
            let size_bytes = crate::segment_dir_bytes(&dir);
            // Phase G: upload the finished output and drop its local copy
            // now, not after the publish (one output on local disk at a
            // time). Until the publish it is an orphan in object storage.
            if let Some(streams) = &streams {
                if streams.output_finished(namespace, &seg_id, &dir)? {
                    uploads.note(&seg_id, size_bytes.unwrap_or(0));
                    fail::fail_point!("compaction.stream.output_uploaded", |_| {
                        Err(KoshaError::Io(std::io::Error::other(
                            "failpoint compaction.stream.output_uploaded",
                        )))
                    });
                }
            }
            outputs.push(Output {
                seg_id,
                start,
                count: end - start,
                first_key,
                last_key,
                footer,
                size_bytes,
            });
            Ok(())
        };

        while let Some(std::cmp::Reverse((key, i))) = heap.pop() {
            let rotate = cur.as_ref().is_some_and(|(_, _, start, _, last)| {
                let n = (global - start) as u64;
                (n >= target_docs && *last != key) || n >= target_docs.saturating_mul(2)
            });
            if rotate {
                let done = cur.take().expect("checked");
                finalize(
                    done,
                    global,
                    &contributors,
                    &inputs,
                    &mut outputs,
                    &mut cleanup,
                    &mut seeding,
                )?;
                contributors.clear();
            }
            let (_, writer, _, _, last) = cur.get_or_insert_with(|| {
                let id = new_id();
                let w = new_writer(&id);
                (id, w, global, key.clone(), key.clone())
            });
            let kosha_segment::RawDocRecord {
                record: doc_rec,
                vectors,
            } = heads[i].take().expect("heap entry has a head");
            inputs[i].remap[doc_rec.doc_seq as usize] = global;
            contributors.insert(i);
            global += 1;
            writer.add_document_with_vectors(doc_rec.doc_id, doc_rec.fields, vectors);
            *last = key;
            let dead = snap.tombstones.get(&inputs[i].entry.segment_id);
            if let Some((key, rec)) = inputs[i].next(&spec, dead)? {
                heads[i] = Some(rec);
                heap.push(std::cmp::Reverse((key, i)));
            }
        }
        if let Some(done) = cur.take() {
            finalize(
                done,
                global,
                &contributors,
                &inputs,
                &mut outputs,
                &mut cleanup,
                &mut seeding,
            )?;
        }
        fail::fail_point!("compaction.output_written");
        // Crash seam for the rewrite: every output is on disk, nothing is
        // published. An error here drops `cleanup`, as any failed job does.
        fail::fail_point!("compaction.clustered.before_publish", |_| {
            Err(KoshaError::Io(std::io::Error::other(
                "failpoint compaction.clustered.before_publish",
            )))
        });

        // Phase G: an output uploaded longer ago than the deadline may be
        // deleted by segment GC as an orphan any moment now; publishing a
        // manifest that names it could lose it. The job is redone instead.
        if let (Some(limit), Some(age)) = (
            streams.as_ref().and_then(|s| s.publish_deadline()),
            uploads.age(),
        ) {
            if age > limit {
                return Err(KoshaError::storage_unavailable(
                    format!(
                        "compaction {}: streamed job ran {} s past its first upload, over the \
                         {} s publish deadline (half of KOSHA_GC_ORPHAN_GRACE); nothing published",
                        namespace.0,
                        age.as_secs(),
                        limit.as_secs()
                    ),
                    false,
                ));
            }
        }
        if streams.is_some() {
            let st = &stream_stats;
            use std::sync::atomic::Ordering::Relaxed;
            eprintln!(
                "INFO: compaction {}: streamed bulk inputs={} bytes_read={} reads={} retries={} \
                 peak_window_bytes={} uploaded_outputs={} elapsed_ms={} read_mb_per_s={:.1}",
                namespace.0,
                inputs
                    .iter()
                    .filter(|i| matches!(i.reader, Records::Streamed(_)))
                    .count(),
                st.bytes_read.load(Relaxed),
                st.reads.load(Relaxed),
                st.retries.load(Relaxed),
                st.peak_resident_bytes.load(Relaxed),
                uploads.count(),
                stream_started.elapsed().as_millis(),
                st.bytes_read.load(Relaxed) as f64
                    / 1e6
                    / stream_started.elapsed().as_secs_f64().max(1e-3),
            );
        }

        // ── CAS publish under state lock ─────────────────────────────────
        let old_ids = plan.input_ids();
        let mut state = handle.state.lock().unwrap();
        let still_present = old_ids
            .iter()
            .all(|id| state.manifest.segments.iter().any(|e| e.segment_id == *id));
        let layout_now = state
            .manifest
            .schema
            .as_ref()
            .and_then(|s| s.layout.clone());
        if !still_present || (new_layout.is_some() && layout_now != snap.layout) {
            // Cleanup removes the outputs.
            return Ok(CompactResult {
                segments_before: snap.segments_before,
                ..CompactResult::unchanged(state.manifest.segments.len())
            });
        }
        let starts: Vec<u32> = outputs.iter().map(|o| o.start).collect();
        let mut carried: HashMap<usize, HashSet<u32>> = HashMap::new();
        for input in &inputs {
            let id = &input.entry.segment_id;
            let snapshot = snap.tombstones.get(id);
            let Some(live) = state.tombstones.get(id) else {
                continue;
            };
            for &old in live {
                if snapshot.is_some_and(|s| s.contains(&old)) {
                    continue;
                }
                let Some(&g) = input.remap.get(old as usize) else {
                    continue;
                };
                if g == u32::MAX {
                    continue;
                }
                let o = starts.partition_point(|&s| s <= g) - 1;
                carried.entry(o).or_default().insert(g - outputs[o].start);
            }
        }
        // RC3 (#1018), multi-output: until this merge is published, a
        // competing writer may delete in its inputs; keep each input's
        // global map and the outputs' starts so a rebase carries those
        // deletes onto the output that holds each document.
        let maps: Vec<Vec<u32>> = old_ids
            .iter()
            .map(|id| {
                inputs
                    .iter_mut()
                    .find(|i| &i.entry.segment_id == id)
                    .map(|i| std::mem::take(&mut i.remap))
                    .unwrap_or_default()
            })
            .collect();
        Self::record_compaction_remaps_in(
            &mut state,
            &old_ids,
            maps,
            outputs
                .iter()
                .map(|o| (o.seg_id.clone(), o.start))
                .collect(),
            global,
        );
        state
            .manifest
            .segments
            .retain(|e| !old_ids.contains(&e.segment_id));
        crate::prune_expired_versioned_tombstones_in(
            &mut state.manifest.versioned_tombstones,
            crate::unix_now_ms(),
            self.versioned_tombstone_grace,
        );
        state.manifest.version += 1;
        if let Some(layout) = new_layout {
            if let Some(schema) = state.manifest.schema.as_mut() {
                schema.layout = Some(layout);
            }
        }
        let key_columns = state.manifest.layout_key_columns();
        let arrival = if self
            .compaction_policy
            .layout
            .active(&namespace.0, &state.manifest)
        {
            layout_compaction::merged_arrival(&plan.inputs)
        } else {
            None
        };
        let mut produced = Vec::with_capacity(outputs.len());
        for o in &outputs {
            debug_assert!(o.count > 0);
            let mut entry = ManifestEntry::from_footer(&o.footer, &snap.time_field)
                .with_key_bounds(&o.footer, &key_columns)
                .with_size_bytes(o.size_bytes);
            entry.arrival = arrival;
            entry.level = Some(LevelTag {
                epoch: spec.epoch,
                level: pl.target_level,
                lo: o.first_key.clone(),
                hi: o.last_key.clone(),
            });
            state.manifest.segments.push(entry);
            state.manifest.remember_segment_footer(o.footer.clone());
            produced.push(o.seg_id.clone());
        }
        state.known = true;
        for id in &old_ids {
            state.tombstones.remove(id);
            state.manifest.segment_footers.remove(id);
        }
        let version = state.manifest.version;
        self.retire_locally(
            &mut state,
            namespace,
            version,
            old_ids.iter().map(|id| (id.clone(), None)).collect(),
        );
        for (o, seqs) in carried {
            state
                .tombstones
                .entry(outputs[o].seg_id.clone())
                .or_default()
                .extend(seqs);
        }
        Self::set_id_index_aside(&mut state);
        let deepest = state
            .manifest
            .segments
            .iter()
            .filter_map(|e| e.level.as_ref().filter(|t| t.epoch == spec.epoch))
            .map(|t| t.level)
            .max()
            .unwrap_or(0);
        let segments_after = state.manifest.segments.len();
        drop(state);
        cleanup.0.clear();
        uploads.published();
        // Phase F (bulk mode): a generation is not the next job's input the
        // way an upper level is; only a level-0 tier output waits for its
        // bulk, so only that one stays local.
        let keeps = match pl.bulk {
            Some(_) => pl.target_level == 0,
            None => pl.target_level < deepest,
        };
        // An uploaded output (phase G) is no longer local.
        let keep_local = if keeps && uploads.count() == 0 {
            produced.clone()
        } else {
            Vec::new()
        };
        Ok(CompactResult {
            merged: true,
            segments_before: snap.segments_before,
            segments_after,
            segments_merged: old_ids.len(),
            merged_inputs: old_ids,
            output: produced.first().cloned(),
            outputs: produced,
            keep_local,
            vector_seeding: seed_vectors.then_some(seeding),
            // Clustered outputs report their builds through `vector_seeding`.
            vector_build_paths: Vec::new(),
        })
    }

    /// A trivial move: relabel `plan.inputs` to the target level, in one
    /// manifest change. Nothing is read or written. Skipped when any input
    /// left the manifest or changed placement since the plan.
    fn publish_move(
        &self,
        handle: &NamespaceHandle,
        plan: &MergePlan,
        pl: &PlanLayout,
        segments_before: usize,
    ) -> CompactResult {
        let mut state = handle.state.lock().unwrap();
        let ok = plan.inputs.iter().all(|planned| {
            state.manifest.segments.iter().any(|e| {
                e.segment_id == planned.segment_id
                    && e.level.as_ref().is_some_and(|t| t.epoch == pl.epoch)
                    && e.level == planned.level
            })
        });
        if !ok {
            return CompactResult {
                segments_before,
                ..CompactResult::unchanged(state.manifest.segments.len())
            };
        }
        for e in state.manifest.segments.iter_mut() {
            if plan.inputs.iter().any(|p| p.segment_id == e.segment_id) {
                if let Some(tag) = e.level.as_mut() {
                    tag.level = pl.target_level;
                }
            }
        }
        state.manifest.version += 1;
        state.shared_manifest = None;
        let segments_after = state.manifest.segments.len();
        CompactResult {
            merged: true,
            segments_before,
            segments_after,
            segments_merged: 0,
            merged_inputs: Vec::new(),
            output: None,
            outputs: Vec::new(),
            keep_local: Vec::new(),
            vector_seeding: None,
            vector_build_paths: Vec::new(),
        }
    }
}

/// The outputs of one job uploaded before its publish (phase G), and when
/// the first one went. Dropped unpublished (a failed or abandoned job), it
/// logs them: unreferenced objects that segment GC removes after
/// `KOSHA_GC_ORPHAN_GRACE`.
struct Uploads<'a> {
    namespace: &'a NamespaceId,
    ids: std::cell::RefCell<Vec<SegmentId>>,
    bytes: std::cell::Cell<u64>,
    first: std::cell::Cell<Option<std::time::Instant>>,
    published: std::cell::Cell<bool>,
}

impl<'a> Uploads<'a> {
    fn new(namespace: &'a NamespaceId) -> Self {
        Self {
            namespace,
            ids: Default::default(),
            bytes: Default::default(),
            first: Default::default(),
            published: Default::default(),
        }
    }

    fn note(&self, id: &SegmentId, bytes: u64) {
        self.bytes.set(self.bytes.get() + bytes);
        if self.first.get().is_none() {
            self.first.set(Some(std::time::Instant::now()));
        }
        self.ids.borrow_mut().push(id.clone());
    }

    fn count(&self) -> usize {
        self.ids.borrow().len()
    }

    fn age(&self) -> Option<std::time::Duration> {
        self.first.get().map(|t| t.elapsed())
    }

    fn published(&self) {
        self.published.set(true);
    }
}

impl Drop for Uploads<'_> {
    fn drop(&mut self) {
        let ids = self.ids.borrow();
        if !self.published.get() && !ids.is_empty() {
            eprintln!(
                "WARN: compaction {}: {} uploaded output(s) left unpublished, orphan_bytes={} \
                 ({}); segment GC removes them after KOSHA_GC_ORPHAN_GRACE",
                self.namespace.0,
                ids.len(),
                self.bytes.get(),
                ids.iter()
                    .map(|i| i.0.as_str())
                    .collect::<Vec<_>>()
                    .join(",")
            );
        }
    }
}
