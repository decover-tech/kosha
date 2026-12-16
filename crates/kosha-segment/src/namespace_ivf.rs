//! Namespace-wide IVF over stable row ids (G4 step 1,
//! `work/handoffs/design-g4-namespace-ivf.md` §3, §8, §14).
//!
//! One index per namespace and vector field, built offline from the
//! segments' full-precision vectors (`doc_vectors.bin`):
//!
//! - **L1 cells**: a spherical k-means over a strided sample, one cell per
//!   ~[`CELL_TARGET_DOCS`] vectors. The cell centroids are resident
//!   ([`TOP_FILE`]).
//! - **Fine clusters**: inside each cell, today's segment clustering
//!   ([`crate::vector_cluster_config`], `ClusterIndex::build_owned`), so a
//!   cluster is built exactly like a segment posting — only the grouping
//!   of documents differs (namespace-level cells instead of arrival-order
//!   segments). This is the prototype's `glob` mode.
//! - **Cell files**: `cell-NNNNNN.bin` = cluster table (centroid f32,
//!   radius, entry range) + entries `[row_id u64][scale f32][i8 x dim]`;
//!   `cell-NNNNNN.f32` = the same entries' unit vectors as f32, same order:
//!   the rescore copy, read by range, so rescoring opens no segment (D6).
//!
//! The probe ranks L1 cells, takes cells until they hold
//! [`CELL_CLUSTER_FACTOR`] x the posting budget in clusters, ranks those
//! cells' clusters by today's posting score (`1 - cos`, radius alpha 0),
//! scans the best `budget` clusters' i8 entries, and rescores the best
//! `k x` [`RESCORE_FACTOR`] from the f32 copy (design §8). A filter widens
//! the budget by its selectivity exactly like today's planner (`x
//! min(1/s, 8)`), and the cells with it (design §6, the 300K fix).
//!
//! Cosine only in step 1 (the metric every measured corpus uses); a build
//! over another metric is refused.

use std::collections::{BinaryHeap, HashMap, HashSet};
use std::fs;
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use kosha_core::row_ids::{RowIdSpan, NO_ROW_ID, ROW_IDS_FILE};
use kosha_core::{DistanceMetric, KoshaError, Manifest};
use kosha_vector_spfresh::{dot, dot_i8, normalize_in_place, quantize_i8, ClusterIndex};

use crate::{DocVectors, SegmentReader, DOC_VECTORS_FILE};

/// Resident top level: L1 centroids and the per-cell directory.
pub const TOP_FILE: &str = "top.bin";
const TOP_MAGIC: u32 = u32::from_le_bytes(*b"KIT1");
const CELL_MAGIC: u32 = u32::from_le_bytes(*b"KIC1");
const FORMAT_VERSION: u32 = 1;

/// Vectors per L1 cell. The design's (and the prototype's measured) cell
/// size: ~8K documents = ~100 fine clusters of today's 64-128 postings,
/// and a 3-13 MB cell file at 384-1536 dims, inside the 4-16 MiB block
/// size the design picks for ranged reads (§3).
pub const CELL_TARGET_DOCS: usize = 8192;

/// The k-means sample: 256 vectors per cell, at least 50,000. The
/// prototype's rule, under which its recall was measured (§14.1).
const SAMPLE_PER_CELL: usize = 256;
const MIN_SAMPLE: usize = 50_000;
/// Lloyd rounds of the L1 k-means (prototype, §14.1).
const LLOYD_ROUNDS: usize = 20;

/// Cells probed = cells until they hold this many times the posting
/// budget in fine clusters. 8 reproduces the prototype's measured
/// `hier:8` configuration at budget 100 (8 cells x ~99 clusters = 7.9 x
/// 100), the one whose recall was >= today's at 1M/2M (§14.3). It is a
/// starting point the shadow numbers check, not a tuned value.
pub const CELL_CLUSTER_FACTOR: usize = 8;

/// Candidates rescored from the f32 copy: `k x 4`, today's
/// `DEFAULT_VECTOR_RESCORE_FACTOR` (kosha-segment) for quantized columns.
pub const RESCORE_FACTOR: usize = 4;

/// Documents read from one segment's `doc_vectors.bin` per visit: bounds
/// the read buffer (a dense run is read in one piece) to 4096 x 4 x dim
/// bytes (6 MiB at 384-d, 24 MiB at 1536-d) instead of the whole file.
const VISIT_BATCH: usize = 4096;

pub fn cell_file(cell: u32) -> String {
    format!("cell-{cell:06}.bin")
}

pub fn cell_f32_file(cell: u32) -> String {
    format!("cell-{cell:06}.f32")
}

fn corrupt(what: &str) -> KoshaError {
    KoshaError::CorruptSegment(format!("namespace ivf: {what}"))
}

// ─── Build ─────────────────────────────────────────────────────────────────

/// One segment the build reads.
#[derive(Debug, Clone)]
pub struct BuildSegment {
    pub dir: PathBuf,
    pub doc_count: u32,
    pub span: RowIdSpan,
    /// Deleted `doc_seq`s (tombstones at the manifest version built from).
    pub dead: HashSet<u32>,
}

/// Where the build reads each segment's `doc_vectors.bin` from. The build
/// visits the segments in two passes (sample, assign), one segment at a
/// time, and releases each before the next: an implementation that has to
/// fetch a file (a writer pod without the segment) holds one segment's
/// vectors on disk at a time and deletes them on release.
pub trait VectorSource: Sync {
    /// A local path of segment `seg`'s vectors, named `doc_vectors.bin`
    /// (`DocVectors` reads that name in the returned path's directory).
    fn acquire(&self, seg: usize) -> Result<PathBuf, KoshaError>;
    /// The pass is done with segment `seg`.
    fn release(&self, _seg: usize) {}
}

/// [`VectorSource`] over segment directories that are already local.
pub struct LocalVectors<'a>(pub &'a [BuildSegment]);

impl VectorSource for LocalVectors<'_> {
    fn acquire(&self, seg: usize) -> Result<PathBuf, KoshaError> {
        Ok(self.0[seg].dir.join(DOC_VECTORS_FILE))
    }
}

/// Build limits.
#[derive(Debug, Clone, Copy)]
pub struct BuildParams {
    /// Vectors per L1 cell ([`CELL_TARGET_DOCS`]).
    pub cell_target: usize,
    /// Threads of the build's own pool (never the process-wide one).
    pub threads: usize,
    /// Refuse a build whose projected scratch + output disk exceeds this.
    pub max_disk_bytes: u64,
}

impl Default for BuildParams {
    fn default() -> Self {
        Self {
            cell_target: CELL_TARGET_DOCS,
            threads: 2,
            max_disk_bytes: 64 << 30,
        }
    }
}

/// What a build wrote and what it cost.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct BuildReport {
    pub dim: u32,
    pub cells: u32,
    pub clusters: u32,
    /// Coarse cells of a two-level build (0 = one level).
    pub coarse_cells: u32,
    /// Vectors indexed.
    pub docs: u64,
    /// Live documents left out: no row id (a merge of an input without
    /// one) or no vector for the field.
    pub skipped: u64,
    /// Vectors in the largest k-means sample held (top level or one coarse cell).
    pub sample: usize,
    /// `(file name, bytes)` of every object written, `top.bin` last.
    pub files: Vec<(String, u64)>,
    pub bytes: u64,
    /// Bytes of the i8 entry files, the f32 rescore files and the cluster
    /// tables (part of the `.bin` files).
    pub entry_bytes: u64,
    pub rescore_bytes: u64,
    pub table_bytes: u64,
    /// The disk the build projected before starting (spills + output).
    pub projected_disk_bytes: u64,
    /// Largest scratch (spill) bytes on disk at once, measured.
    pub peak_spill_bytes: u64,
    /// Spill files open at once, at most.
    pub max_open_spills: usize,
    pub threads: usize,
    pub sample_ms: f64,
    pub kmeans_ms: f64,
    pub assign_ms: f64,
    pub cells_ms: f64,
}

/// Most spill files a build holds open, and so the most cells one
/// assignment fans out to: a two-level build splits the corpus into
/// `ceil(cells / MAX_FANOUT)` coarse cells first, then each coarse cell
/// into its fine cells. 256 keeps a build far under the default 1,024
/// open-file soft limit; a one-level build (<= 256 cells = 2.1M vectors)
/// is unchanged.
const MAX_FANOUT: usize = 256;

/// Most bytes one k-means sample may hold (top level, or one coarse cell
/// at a time): 50K vectors at 384-d (the prototype's measured sample) fit;
/// at 1536-d it is 21.8K vectors, still >= 85 per centroid of a 256-way
/// split.
const SAMPLE_MAX_BYTES: usize = 128 << 20;

/// A segment's row id per `doc_seq` (implicit or from its file).
pub enum SegmentRowIds {
    Implicit(u64),
    File(Vec<u64>),
}

impl SegmentRowIds {
    /// Load `span`'s ids; a file span reads `dir/row_ids.bin`.
    pub fn load(span: &RowIdSpan, dir: &Path) -> Result<Self, KoshaError> {
        if span.f {
            let bytes = fs::read(dir.join(ROW_IDS_FILE))?;
            Ok(Self::File(kosha_core::row_ids::decode_row_ids(&bytes)?))
        } else {
            Ok(Self::Implicit(span.lo))
        }
    }

    pub fn get(&self, doc_seq: u32) -> u64 {
        match self {
            Self::Implicit(lo) => lo + doc_seq as u64,
            Self::File(ids) => ids.get(doc_seq as usize).copied().unwrap_or(NO_ROW_ID),
        }
    }
}

/// The vector column's metadata in a segment footer.
fn field_meta(dir: &Path, field: &str) -> Result<Option<(u32, DistanceMetric)>, KoshaError> {
    let footer = SegmentReader::read_footer(dir)?;
    Ok(footer
        .vector_fields
        .as_ref()
        .and_then(|fields| fields.iter().find(|m| m.name == field))
        .map(|m| (m.dim, m.distance_metric)))
}

/// Calls `on_batch(row_ids, unit vectors flat)` for the live,
/// row-id-bearing documents of segment `si` with a `field` vector, in
/// `doc_seq` order, [`VISIT_BATCH`] documents at a time (so one batch of
/// vectors is in memory, never the segment's). Returns `(considered,
/// visited)`: documents with a row id, and those of them with a vector.
fn visit_segment(
    si: usize,
    seg: &BuildSegment,
    src: &dyn VectorSource,
    field: &str,
    d: usize,
    mut on_batch: impl FnMut(&[u64], &[f32]) -> Result<(), KoshaError>,
) -> Result<(usize, usize), KoshaError> {
    let ids = SegmentRowIds::load(&seg.span, &seg.dir)?;
    let path = src.acquire(si)?;
    if !path.is_file() {
        src.release(si);
        return Err(KoshaError::InvalidQuery(format!(
            "namespace ivf build: {} has no {DOC_VECTORS_FILE} (inline vectors are not supported)",
            seg.dir.display()
        )));
    }
    let result = (|| {
        let vectors = DocVectors::open(path)?;
        let mut considered = 0usize;
        let mut visited = 0usize;
        let mut seqs = Vec::with_capacity(VISIT_BATCH);
        let mut rids = Vec::with_capacity(VISIT_BATCH);
        let mut flat = Vec::with_capacity(VISIT_BATCH * d);
        let mut run = |seqs: &mut Vec<u32>| -> Result<(), KoshaError> {
            rids.clear();
            flat.clear();
            let mut bad_dim = false;
            visited += vectors.visit_field_vectors(field, seqs, |seq, v| {
                if v.len() != d {
                    bad_dim = true;
                    return;
                }
                rids.push(ids.get(seq));
                let at = flat.len();
                flat.extend_from_slice(v);
                normalize_in_place(&mut flat[at..]);
            })?;
            if bad_dim {
                return Err(KoshaError::InvalidQuery(format!(
                    "namespace ivf build: a '{field}' vector of {} is not {d}-d",
                    seg.dir.display()
                )));
            }
            seqs.clear();
            on_batch(&rids, &flat)
        };
        for seq in 0..seg.doc_count {
            if seg.dead.contains(&seq) || ids.get(seq) == NO_ROW_ID {
                continue;
            }
            considered += 1;
            seqs.push(seq);
            if seqs.len() == VISIT_BATCH {
                run(&mut seqs)?;
            }
        }
        if !seqs.is_empty() {
            run(&mut seqs)?;
        }
        Ok((considered, visited))
    })();
    src.release(si);
    result
}

fn nearest(v: &[f32], centroids: &[f32], dim: usize) -> u32 {
    let mut best = (f32::MIN, 0u32);
    for (c, cv) in centroids.chunks_exact(dim).enumerate() {
        let d = dot(v, cv);
        if d > best.0 {
            best = (d, c as u32);
        }
    }
    best.1
}

/// Spherical k-means over `sample` (unit rows): deterministic init (evenly
/// strided rows), [`LLOYD_ROUNDS`] rounds, an empty cell keeps its
/// centroid. Assignment runs in parallel (on the build's pool); sums are
/// accumulated in row order, so the result does not depend on the thread
/// count.
fn spherical_kmeans(sample: &[f32], dim: usize, k: usize) -> Vec<f32> {
    use rayon::prelude::*;
    let n = sample.len() / dim;
    let mut cents = Vec::with_capacity(k * dim);
    for c in 0..k {
        let r = c * n / k;
        cents.extend_from_slice(&sample[r * dim..(r + 1) * dim]);
    }
    for _ in 0..LLOYD_ROUNDS {
        let assign: Vec<u32> = sample
            .par_chunks_exact(dim)
            .map(|v| nearest(v, &cents, dim))
            .collect();
        let mut sums = vec![0f32; k * dim];
        let mut counts = vec![0usize; k];
        for (row, &c) in sample.chunks_exact(dim).zip(&assign) {
            let c = c as usize;
            counts[c] += 1;
            for (s, x) in sums[c * dim..(c + 1) * dim].iter_mut().zip(row) {
                *s += x;
            }
        }
        for c in 0..k {
            if counts[c] > 0 {
                let sum = &mut sums[c * dim..(c + 1) * dim];
                normalize_in_place(sum);
                cents[c * dim..(c + 1) * dim].copy_from_slice(sum);
            }
        }
    }
    cents
}

/// The sample size for `n` vectors split into `k` cells: 256 per cell, at
/// least 50K, at most [`SAMPLE_MAX_BYTES`], never more than `n`.
fn sample_size(n: usize, k: usize, d: usize) -> usize {
    n.min((k * SAMPLE_PER_CELL).max(MIN_SAMPLE))
        .min((SAMPLE_MAX_BYTES / (4 * d)).max(k))
}

/// Spill files of one fan-out, created lazily, each a buffered writer of
/// `[row_id u64][f32 x d]` records.
struct Spills {
    dir: PathBuf,
    prefix: String,
    writers: Vec<BufWriter<fs::File>>,
    counts: Vec<u64>,
}

impl Spills {
    fn new(dir: &Path, prefix: &str, n: usize) -> Result<Self, KoshaError> {
        let writers = (0..n)
            .map(|c| {
                fs::File::create(dir.join(format!("{prefix}-{c:06}")))
                    .map(|f| BufWriter::with_capacity(16 * 1024, f))
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            dir: dir.to_path_buf(),
            prefix: prefix.to_string(),
            writers,
            counts: vec![0; n],
        })
    }

    fn path(dir: &Path, prefix: &str, c: usize) -> PathBuf {
        dir.join(format!("{prefix}-{c:06}"))
    }

    /// Assign each row of `flat` to its nearest of `cents` (offset by
    /// `first`: only cells `first..first + writers` are written) and append.
    fn write(
        &mut self,
        rids: &[u64],
        flat: &[f32],
        cents: &[f32],
        d: usize,
        first: usize,
    ) -> Result<(), KoshaError> {
        use rayon::prelude::*;
        let cells: Vec<u32> = flat
            .par_chunks_exact(d)
            .map(|v| nearest(v, cents, d))
            .collect();
        for ((rid, v), c) in rids.iter().zip(flat.chunks_exact(d)).zip(cells) {
            let c = c as usize;
            if c < first || c >= first + self.writers.len() {
                continue;
            }
            let w = &mut self.writers[c - first];
            w.write_all(&rid.to_le_bytes())?;
            for x in v {
                w.write_all(&x.to_le_bytes())?;
            }
            self.counts[c - first] += 1;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<(PathBuf, String, Vec<u64>), KoshaError> {
        for w in &mut self.writers {
            w.flush()?;
        }
        Ok((self.dir, self.prefix, self.counts))
    }
}

/// Stream a spill file in [`VISIT_BATCH`]-record chunks.
fn read_spill(
    path: &Path,
    d: usize,
    mut on_batch: impl FnMut(&[u64], &[f32]) -> Result<(), KoshaError>,
) -> Result<(), KoshaError> {
    let rec = 8 + 4 * d;
    let mut f = std::io::BufReader::with_capacity(1 << 20, fs::File::open(path)?);
    let mut buf = vec![0u8; rec * VISIT_BATCH];
    let mut rids = Vec::with_capacity(VISIT_BATCH);
    let mut flat = Vec::with_capacity(VISIT_BATCH * d);
    loop {
        let mut got = 0;
        while got < buf.len() {
            let n = f.read(&mut buf[got..])?;
            if n == 0 {
                break;
            }
            got += n;
        }
        if !got.is_multiple_of(rec) {
            return Err(corrupt("torn spill"));
        }
        if got == 0 {
            return Ok(());
        }
        rids.clear();
        flat.clear();
        for r in buf[..got].chunks_exact(rec) {
            rids.push(u64::from_le_bytes(r[..8].try_into().unwrap()));
            flat.extend(le_f32s(&r[8..]));
        }
        on_batch(&rids, &flat)?;
        if got < buf.len() {
            return Ok(());
        }
    }
}

fn dir_bytes(dir: &Path) -> u64 {
    fs::read_dir(dir)
        .map(|it| {
            it.flatten()
                .filter_map(|e| e.metadata().ok())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0)
}

/// Build the index over `segments` (in the given order, which must be
/// deterministic: the caller sorts them by row-id span) into `out`,
/// spilling to `scratch`, on a pool of `params.threads` threads of its
/// own. Same input, same bytes out.
///
/// Bounded whatever N is:
/// - **memory**: one k-means sample (<= [`SAMPLE_MAX_BYTES`]), one visit
///   batch, <= [`MAX_FANOUT`] x 16 KiB spill buffers, and per cell being
///   built (<= `threads` at once) its vectors twice plus the clustering's
///   working set;
/// - **open files**: <= [`MAX_FANOUT`] spills; above 256 cells the build
///   is two-level (coarse k-means, then each coarse cell's fine k-means);
/// - **CPU**: its own `threads`-wide pool; assignment costs N x (cells
///   one level, or coarse + fine-per-coarse two level) dot products;
/// - **disk**: refused up front when `2 x N x (8 + 4d)` (spills; a coarse
///   cell and its fine spills coexist) `+ N x (12 + 5d)` (output) exceeds
///   `params.max_disk_bytes`; each segment's vectors are acquired and
///   released one at a time through `src`.
pub fn build(
    field: &str,
    segments: &[BuildSegment],
    src: &dyn VectorSource,
    scratch: &Path,
    out: &Path,
    params: &BuildParams,
) -> Result<BuildReport, KoshaError> {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(params.threads.max(1))
        .thread_name(|i| format!("kosha-ivf-build-{i}"))
        .build()
        .map_err(|e| KoshaError::Io(std::io::Error::other(e.to_string())))?;
    let result = pool.install(|| build_in_pool(field, segments, src, scratch, out, params));
    let _ = fs::remove_dir_all(scratch);
    result.map(|mut r| {
        r.threads = params.threads.max(1);
        r
    })
}

fn build_in_pool(
    field: &str,
    segments: &[BuildSegment],
    src: &dyn VectorSource,
    scratch: &Path,
    out: &Path,
    params: &BuildParams,
) -> Result<BuildReport, KoshaError> {
    let mut report = BuildReport::default();
    let mut dim: Option<u32> = None;
    // Which segments hold the field (a footer read each, once).
    let mut has_field = Vec::with_capacity(segments.len());
    for seg in segments {
        let meta = field_meta(&seg.dir, field)?;
        if let Some((d, metric)) = meta {
            if metric != DistanceMetric::Cosine {
                return Err(KoshaError::InvalidQuery(format!(
                    "namespace ivf build: field '{field}' uses {}, only cosine is supported",
                    metric.as_str()
                )));
            }
            if dim.is_some_and(|known| known != d) {
                return Err(KoshaError::InvalidQuery(format!(
                    "namespace ivf build: field '{field}' has mixed dimensions"
                )));
            }
            dim = Some(d);
        }
        has_field.push(meta.is_some());
    }
    let Some(dim) = dim else {
        return Err(KoshaError::InvalidQuery(format!(
            "namespace ivf build: no segment has an indexed vector field '{field}'"
        )));
    };
    let d = dim as usize;
    report.dim = dim;

    // Live, row-id-bearing documents of the field's segments: the ordinal
    // space the sample strides over.
    let mut total = 0usize;
    for (seg, _) in segments.iter().zip(&has_field).filter(|(_, has)| **has) {
        let ids = SegmentRowIds::load(&seg.span, &seg.dir)?;
        total += (0..seg.doc_count)
            .filter(|q| !seg.dead.contains(q) && ids.get(*q) != NO_ROW_ID)
            .count();
    }
    if total == 0 {
        return Err(KoshaError::InvalidQuery(
            "namespace ivf build: no live document has a row id".into(),
        ));
    }
    let spill_bytes = total as u64 * (8 + 4 * d as u64);
    report.projected_disk_bytes = 2 * spill_bytes + total as u64 * (12 + 5 * d as u64);
    if report.projected_disk_bytes > params.max_disk_bytes {
        return Err(KoshaError::InvalidQuery(format!(
            "namespace ivf build: needs ~{} MB of local disk (spills 2 x N x (8+4d) + output \
             N x (12+5d), N={total}, d={d}), over the limit of {} MB",
            report.projected_disk_bytes >> 20,
            params.max_disk_bytes >> 20
        )));
    }
    fs::create_dir_all(scratch)?;
    fs::create_dir_all(out)?;
    let cells = total.div_ceil(params.cell_target).max(1);
    let coarse = cells.div_ceil(MAX_FANOUT);
    // The top level: the cells themselves (one level), or the coarse cells.
    let k_top = if coarse > 1 { coarse } else { cells };
    if k_top > MAX_FANOUT {
        return Err(KoshaError::InvalidQuery(format!(
            "namespace ivf build: {cells} cells need a third level (more than {} vectors)",
            MAX_FANOUT * MAX_FANOUT * params.cell_target
        )));
    }
    let sample_n = sample_size(total, k_top, d);
    let stride = (total / sample_n).max(1);

    // Pass 1: strided sample of unit vectors.
    let started = Instant::now();
    let mut sample: Vec<f32> = Vec::with_capacity(sample_n * d);
    let mut ordinal = 0usize;
    for (si, seg) in segments.iter().enumerate().filter(|(i, _)| has_field[*i]) {
        visit_segment(si, seg, src, field, d, |rids, flat| {
            for v in flat.chunks_exact(d).take(rids.len()) {
                if ordinal.is_multiple_of(stride) && sample.len() < sample_n * d {
                    sample.extend_from_slice(v);
                }
                ordinal += 1;
            }
            Ok(())
        })?;
    }
    report.sample = sample.len() / d;
    report.sample_ms = started.elapsed().as_secs_f64() * 1e3;
    let k_top = k_top.min(report.sample.max(1));

    let started = Instant::now();
    let top_cents = spherical_kmeans(&sample, d, k_top);
    drop(sample);
    report.kmeans_ms = started.elapsed().as_secs_f64() * 1e3;

    // Pass 2: assign every vector to its top-level cell and spill it.
    let started = Instant::now();
    let mut spills = Spills::new(scratch, "top", k_top)?;
    report.max_open_spills = k_top;
    let mut skipped = 0u64;
    for (si, seg) in segments.iter().enumerate() {
        let live = seg.doc_count as u64 - seg.dead.len() as u64;
        if !has_field[si] {
            skipped += live;
            continue;
        }
        let (_, visited) = visit_segment(si, seg, src, field, d, |rids, flat| {
            spills.write(rids, flat, &top_cents, d, 0)
        })?;
        skipped += live - visited as u64;
    }
    let (sdir, sprefix, top_counts) = spills.finish()?;
    report.skipped = skipped;
    report.peak_spill_bytes = dir_bytes(scratch);
    report.assign_ms = started.elapsed().as_secs_f64() * 1e3;

    // Pass 3: cells. One level: each top spill is a cell. Two level: each
    // coarse spill is split by its own k-means into its fine cells, which
    // are built, then the coarse spill is deleted.
    let started = Instant::now();
    let mut centroids: Vec<f32> = Vec::new();
    let mut cell_dir: Vec<(u32, u32)> = Vec::new();
    let mut next_cell = 0u32;
    let mut add_cells = |built: Vec<(u32, u32, u64, u64, u64)>,
                         first: u32,
                         report: &mut BuildReport|
     -> Result<(), KoshaError> {
        for (i, (clusters, docs, entry_bytes, rescore_bytes, table_bytes)) in
            built.into_iter().enumerate()
        {
            let c = first + i as u32;
            cell_dir.push((clusters, docs));
            report.clusters += clusters;
            report.docs += docs as u64;
            report.entry_bytes += entry_bytes;
            report.rescore_bytes += rescore_bytes;
            report.table_bytes += table_bytes;
            for name in [cell_file(c), cell_f32_file(c)] {
                let len = fs::metadata(out.join(&name))?.len();
                report.bytes += len;
                report.files.push((name, len));
            }
        }
        Ok(())
    };
    use rayon::prelude::*;
    if coarse <= 1 {
        let built: Vec<_> = (0..k_top)
            .into_par_iter()
            .map(|c| build_cell(c as u32, &Spills::path(&sdir, &sprefix, c), d, out))
            .collect::<Result<_, _>>()?;
        add_cells(built, 0, &mut report)?;
        centroids = top_cents;
        next_cell = k_top as u32;
    } else {
        report.coarse_cells = k_top as u32;
        for (c, &n) in top_counts.iter().enumerate() {
            let coarse_path = Spills::path(&sdir, &sprefix, c);
            let n = n as usize;
            if n == 0 {
                let _ = fs::remove_file(&coarse_path);
                continue;
            }
            let k_fine = n.div_ceil(params.cell_target).max(1);
            let s_n = sample_size(n, k_fine.min(MAX_FANOUT), d);
            let s_stride = (n / s_n).max(1);
            let mut s: Vec<f32> = Vec::with_capacity(s_n * d);
            let mut ord = 0usize;
            read_spill(&coarse_path, d, |rids, flat| {
                for v in flat.chunks_exact(d).take(rids.len()) {
                    if ord.is_multiple_of(s_stride) && s.len() < s_n * d {
                        s.extend_from_slice(v);
                    }
                    ord += 1;
                }
                Ok(())
            })?;
            report.sample = report.sample.max(s.len() / d);
            let k_fine = k_fine.min((s.len() / d).max(1));
            let fine_cents = spherical_kmeans(&s, d, k_fine);
            drop(s);
            // Fan out at most MAX_FANOUT fine cells per pass over the coarse spill.
            let mut first = 0usize;
            while first < k_fine {
                let width = MAX_FANOUT.min(k_fine - first);
                let mut fine = Spills::new(scratch, &format!("fine-{c:06}"), width)?;
                read_spill(&coarse_path, d, |rids, flat| {
                    fine.write(rids, flat, &fine_cents, d, first)
                })?;
                let (fdir, fprefix, _) = fine.finish()?;
                report.peak_spill_bytes = report.peak_spill_bytes.max(dir_bytes(scratch));
                let base = next_cell;
                let built: Vec<_> = (0..width)
                    .into_par_iter()
                    .map(|j| build_cell(base + j as u32, &Spills::path(&fdir, &fprefix, j), d, out))
                    .collect::<Result<_, _>>()?;
                add_cells(built, base, &mut report)?;
                centroids.extend_from_slice(&fine_cents[first * d..(first + width) * d]);
                next_cell += width as u32;
                first += width;
            }
            let _ = fs::remove_file(&coarse_path);
        }
    }
    let k = next_cell as usize;
    report.cells = k as u32;
    report.cells_ms = started.elapsed().as_secs_f64() * 1e3;

    let mut top = Vec::with_capacity(32 + k * (d * 4 + 8));
    top.extend_from_slice(&TOP_MAGIC.to_le_bytes());
    top.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    top.extend_from_slice(&dim.to_le_bytes());
    top.extend_from_slice(&(k as u32).to_le_bytes());
    top.extend_from_slice(&report.clusters.to_le_bytes());
    top.extend_from_slice(&report.docs.to_le_bytes());
    for x in &centroids {
        top.extend_from_slice(&x.to_le_bytes());
    }
    for (clusters, docs) in &cell_dir {
        top.extend_from_slice(&clusters.to_le_bytes());
        top.extend_from_slice(&docs.to_le_bytes());
    }
    kosha_core::atomic_write(&out.join(TOP_FILE), &top)?;
    report.bytes += top.len() as u64;
    report.files.push((TOP_FILE.to_string(), top.len() as u64));
    Ok(report)
}

/// Build one cell from its spill (deleted after): `(clusters, docs, entry
/// bytes, rescore bytes, table bytes)`.
fn build_cell(
    cell: u32,
    spill: &Path,
    d: usize,
    out: &Path,
) -> Result<(u32, u32, u64, u64, u64), KoshaError> {
    let mut raw = Vec::new();
    fs::File::open(spill)?.read_to_end(&mut raw)?;
    let rec = 8 + d * 4;
    if !raw.len().is_multiple_of(rec) {
        return Err(corrupt("torn spill"));
    }
    let n = raw.len() / rec;
    let mut rids = Vec::with_capacity(n);
    let mut input: Vec<(u32, Vec<f32>)> = Vec::with_capacity(n);
    for (i, r) in raw.chunks_exact(rec).enumerate() {
        rids.push(u64::from_le_bytes(r[..8].try_into().unwrap()));
        input.push((i as u32, le_f32s(&r[8..])));
    }
    drop(raw);
    let postings = if n == 0 {
        Vec::new()
    } else {
        let config = crate::vector_cluster_config(d);
        ClusterIndex::build_owned(input, config)
            .map_err(|e| KoshaError::InvalidQuery(format!("namespace ivf cell {cell}: {e}")))?
            .into_snapshot()
    };
    let clusters = postings.len();
    let table_bytes = 16 + clusters * (d * 4 + 12);
    let mut bin = Vec::with_capacity(table_bytes + n * (12 + d));
    bin.extend_from_slice(&CELL_MAGIC.to_le_bytes());
    bin.extend_from_slice(&(d as u32).to_le_bytes());
    bin.extend_from_slice(&(clusters as u32).to_le_bytes());
    bin.extend_from_slice(&(n as u32).to_le_bytes());
    let mut start = 0u32;
    for p in &postings {
        for x in &p.centroid {
            bin.extend_from_slice(&x.to_le_bytes());
        }
        bin.extend_from_slice(&p.radius.to_le_bytes());
        bin.extend_from_slice(&start.to_le_bytes());
        bin.extend_from_slice(&(p.entries.len() as u32).to_le_bytes());
        start += p.entries.len() as u32;
    }
    if start as usize != n {
        return Err(corrupt("clustering lost or duplicated vectors"));
    }
    let mut f32s = Vec::with_capacity(n * d * 4);
    let mut codes = Vec::with_capacity(d);
    for p in &postings {
        for (local, v) in &p.entries {
            let scale = quantize_i8(v, &mut codes);
            bin.extend_from_slice(&rids[*local as usize].to_le_bytes());
            bin.extend_from_slice(&scale.to_le_bytes());
            bin.extend(codes.iter().map(|&c| c as u8));
            for x in v {
                f32s.extend_from_slice(&x.to_le_bytes());
            }
        }
    }
    kosha_core::atomic_write(&out.join(cell_file(cell)), &bin)?;
    kosha_core::atomic_write(&out.join(cell_f32_file(cell)), &f32s)?;
    let _ = fs::remove_file(spill);
    Ok((
        clusters as u32,
        n as u32,
        (n * (12 + d)) as u64,
        f32s.len() as u64,
        table_bytes as u64,
    ))
}

// ─── Read and probe ────────────────────────────────────────────────────────

fn le_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

fn le_f32s(b: &[u8]) -> Vec<f32> {
    b.as_chunks::<4>()
        .0
        .iter()
        .map(|c| f32::from_le_bytes(*c))
        .collect()
}

/// The resident top level ([`TOP_FILE`]).
#[derive(Debug)]
pub struct NamespaceIvf {
    pub dim: usize,
    pub cells: usize,
    pub clusters: u64,
    pub docs: u64,
    centroids: Vec<f32>,
    cell_clusters: Vec<u32>,
    cell_docs: Vec<u32>,
}

impl NamespaceIvf {
    pub fn parse(bytes: &[u8]) -> Result<Self, KoshaError> {
        if bytes.len() < 28 || le_u32(bytes, 0) != TOP_MAGIC {
            return Err(corrupt("bad top.bin header"));
        }
        if le_u32(bytes, 4) != FORMAT_VERSION {
            return Err(corrupt("unknown top.bin version"));
        }
        let dim = le_u32(bytes, 8) as usize;
        let cells = le_u32(bytes, 12) as usize;
        let clusters = le_u32(bytes, 16) as u64;
        let docs = u64::from_le_bytes(bytes[20..28].try_into().unwrap());
        let cents_end = 28 + cells * dim * 4;
        if dim == 0 || bytes.len() != cents_end + cells * 8 {
            return Err(corrupt("top.bin length"));
        }
        let centroids = le_f32s(&bytes[28..cents_end]);
        let cell_clusters = (0..cells)
            .map(|c| le_u32(bytes, cents_end + c * 8))
            .collect();
        let cell_docs = (0..cells)
            .map(|c| le_u32(bytes, cents_end + c * 8 + 4))
            .collect();
        Ok(Self {
            dim,
            cells,
            clusters,
            docs,
            centroids,
            cell_clusters,
            cell_docs,
        })
    }

    /// Bytes this structure holds resident.
    pub fn resident_bytes(&self) -> usize {
        self.centroids.len() * 4 + self.cell_clusters.len() * 8
    }

    /// Exact byte sizes of a cell's two files, `(cell-N.bin, cell-N.f32)`,
    /// from the resident directory alone (the layout [`build_cell`]
    /// writes): table `16 + clusters x (4d + 12)` + entries `docs x (12 +
    /// d)`, and `docs x 4d`. What fetching the cell costs, known before
    /// fetching it.
    pub fn cell_file_bytes(&self, cell: u32) -> (u64, u64) {
        let d = self.dim as u64;
        let clusters = self.cell_clusters[cell as usize] as u64;
        let docs = self.cell_docs[cell as usize] as u64;
        (16 + clusters * (4 * d + 12) + docs * (12 + d), docs * 4 * d)
    }
}

/// What a probe will touch, decided from the resident top level only: the
/// widened posting budget and the L1 cells, best first. [`probe`] runs
/// exactly this plan, so its cost (cell files, entries) is known before
/// any cell is read.
#[derive(Debug, Clone)]
pub struct ProbePlan {
    /// The query, unit length.
    pub query: Vec<f32>,
    /// Fine clusters to scan: `max(budget, k) x filter_scale`.
    pub budget: usize,
    pub cells: Vec<u32>,
    /// L1 centroids scored to choose the cells.
    pub centroids_scored: usize,
}

impl ProbePlan {
    /// Entries the probe will scan, at most: `budget` clusters of the
    /// index's mean size, never more than the chosen cells hold.
    pub fn entries(&self, ivf: &NamespaceIvf) -> u64 {
        let held: u64 = self
            .cells
            .iter()
            .map(|&c| ivf.cell_docs[c as usize] as u64)
            .sum();
        let mean = ivf.docs as f64 / ivf.clusters.max(1) as f64;
        ((self.budget as f64 * mean).ceil() as u64).min(held)
    }

    /// Bytes the probe reads: every scanned i8 entry (`12 + d`) plus the
    /// `k x RESCORE_FACTOR` f32 rescore vectors (`4d`).
    pub fn read_bytes(&self, ivf: &NamespaceIvf, k: usize) -> u64 {
        let d = ivf.dim as u64;
        let entries = self.entries(ivf);
        entries * (12 + d) + entries.min((k * RESCORE_FACTOR) as u64) * 4 * d
    }
}

/// Whether scoring `matched` filtered documents exactly reads fewer bytes
/// than the probe `plan` would: `matched x 4d` (one f32 vector each)
/// against [`ProbePlan::read_bytes`]. Below that count the probe can at
/// best find what the exact scan finds, and pays more for it — and at a
/// selective filter it finds much less, because widening the budget only
/// adds clusters where few entries pass. Arithmetic, not a tuned knob.
pub fn exact_is_cheaper(ivf: &NamespaceIvf, plan: &ProbePlan, k: usize, matched: u64) -> bool {
    matched * 4 * ivf.dim as u64 <= plan.read_bytes(ivf, k)
}

/// The cells and budget a probe with `params` would use for `query`.
pub fn plan(
    ivf: &NamespaceIvf,
    query: &[f32],
    params: &ProbeParams,
) -> Result<ProbePlan, KoshaError> {
    let d = ivf.dim;
    if query.len() != d {
        return Err(KoshaError::InvalidQuery(format!(
            "namespace ivf: query has {} dims, index {d}",
            query.len()
        )));
    }
    let mut q = query.to_vec();
    normalize_in_place(&mut q);
    let scale = params.filter_scale.clamp(1.0, f64::MAX);
    let budget = ((params.budget.max(params.k) as f64) * scale).ceil() as usize;
    // L1: best cells until they hold CELL_CLUSTER_FACTOR x budget clusters.
    let mut cells: Vec<(f32, u32)> = ivf
        .centroids
        .chunks_exact(d)
        .enumerate()
        .map(|(c, cv)| (dot(&q, cv), c as u32))
        .collect();
    let centroids_scored = cells.len();
    cells.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    let want = budget.saturating_mul(CELL_CLUSTER_FACTOR);
    let mut held = 0usize;
    let mut chosen = Vec::new();
    for (_, c) in cells {
        if held >= want {
            break;
        }
        held += ivf.cell_clusters[c as usize] as usize;
        chosen.push(c);
    }
    Ok(ProbePlan {
        query: q,
        budget,
        cells: chosen,
        centroids_scored,
    })
}

/// One cell's cluster table.
#[derive(Debug)]
pub struct CellHeader {
    centroids: Vec<f32>,
    radius: Vec<f32>,
    start: Vec<u32>,
    count: Vec<u32>,
    entries_offset: u64,
}

impl CellHeader {
    /// Bytes of the table prefix of a cell file with `clusters` clusters.
    pub fn len_for(dim: usize, clusters: usize) -> usize {
        16 + clusters * (dim * 4 + 12)
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, KoshaError> {
        if bytes.len() < 16 || le_u32(bytes, 0) != CELL_MAGIC {
            return Err(corrupt("bad cell header"));
        }
        let dim = le_u32(bytes, 4) as usize;
        let clusters = le_u32(bytes, 8) as usize;
        let len = Self::len_for(dim, clusters);
        if bytes.len() < len {
            return Err(corrupt("truncated cell header"));
        }
        let rec = dim * 4 + 12;
        let mut header = Self {
            centroids: Vec::with_capacity(clusters * dim),
            radius: Vec::with_capacity(clusters),
            start: Vec::with_capacity(clusters),
            count: Vec::with_capacity(clusters),
            entries_offset: len as u64,
        };
        for c in 0..clusters {
            let r = &bytes[16 + c * rec..16 + (c + 1) * rec];
            header.centroids.extend(le_f32s(&r[..dim * 4]));
            header.radius.push(f32::from_le_bytes(
                r[dim * 4..dim * 4 + 4].try_into().unwrap(),
            ));
            header.start.push(le_u32(r, dim * 4 + 4));
            header.count.push(le_u32(r, dim * 4 + 8));
        }
        Ok(header)
    }

    pub fn clusters(&self) -> usize {
        self.radius.len()
    }

    pub fn resident_bytes(&self) -> usize {
        self.centroids.len() * 4 + self.radius.len() * 16
    }
}

/// Where the probe reads cell files from.
pub trait CellSource: Sync {
    /// The cell's cluster table.
    fn header(&self, cell: u32) -> Result<Arc<CellHeader>, KoshaError>;
    /// `len` bytes at `offset` of the cell's `.bin` (`f32 = false`) or
    /// `.f32` file.
    fn read(&self, cell: u32, f32: bool, offset: u64, len: usize) -> Result<Vec<u8>, KoshaError>;
    /// [`Self::read`] of several `(offset, len)` ranges of one file, in the
    /// order given. A source holding files opens the file once.
    fn read_many(
        &self,
        cell: u32,
        f32: bool,
        ranges: &[(u64, usize)],
    ) -> Result<Vec<Vec<u8>>, KoshaError> {
        ranges
            .iter()
            .map(|&(offset, len)| self.read(cell, f32, offset, len))
            .collect()
    }
}

/// Makes one index file (by name) local before it is read.
pub type EnsureLocal = Box<dyn Fn(&str) -> Result<(), KoshaError> + Send + Sync>;

/// File spans' row ids by segment index: sorted `(row_id, doc_seq)`.
type FileRowIds = Mutex<HashMap<usize, Arc<Vec<(u64, u32)>>>>;

/// [`CellSource`] over a local directory of index files, with a bounded
/// header cache. `ensure` makes a file local first (a fetch from object
/// storage on a query node); `None` reads the directory as it is.
pub struct LocalCells {
    dir: PathBuf,
    dim: usize,
    clusters_per_cell: Vec<u32>,
    ensure: Option<EnsureLocal>,
    headers: Mutex<HeaderCache>,
    /// Header cache budget in bytes.
    max_header_bytes: usize,
    /// Bytes of cell files made local by `ensure` (the object-store cost).
    pub fetched_bytes: std::sync::atomic::AtomicU64,
}

#[derive(Default)]
struct HeaderCache {
    map: HashMap<u32, Arc<CellHeader>>,
    order: std::collections::VecDeque<u32>,
    bytes: usize,
}

impl LocalCells {
    pub fn new(
        dir: PathBuf,
        ivf: &NamespaceIvf,
        max_header_bytes: usize,
        ensure: Option<EnsureLocal>,
    ) -> Self {
        Self {
            dir,
            dim: ivf.dim,
            clusters_per_cell: ivf.cell_clusters.clone(),
            ensure,
            headers: Mutex::new(HeaderCache::default()),
            max_header_bytes,
            fetched_bytes: Default::default(),
        }
    }

    fn path(&self, name: &str) -> Result<PathBuf, KoshaError> {
        let path = self.dir.join(name);
        if !path.is_file() {
            if let Some(ensure) = &self.ensure {
                ensure(name)?;
                if let Ok(m) = fs::metadata(&path) {
                    self.fetched_bytes
                        .fetch_add(m.len(), std::sync::atomic::Ordering::Relaxed);
                }
            }
        }
        Ok(path)
    }

    /// Header bytes cached now.
    pub fn cached_header_bytes(&self) -> usize {
        self.headers.lock().unwrap().bytes
    }
}

fn read_at(path: &Path, offset: u64, len: usize) -> Result<Vec<u8>, KoshaError> {
    use std::io::{Seek, SeekFrom};
    let mut f = fs::File::open(path)?;
    f.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; len];
    f.read_exact(&mut buf)?;
    Ok(buf)
}

impl CellSource for LocalCells {
    fn header(&self, cell: u32) -> Result<Arc<CellHeader>, KoshaError> {
        if let Some(h) = self.headers.lock().unwrap().map.get(&cell) {
            return Ok(Arc::clone(h));
        }
        let clusters = *self
            .clusters_per_cell
            .get(cell as usize)
            .ok_or_else(|| corrupt("cell out of range"))? as usize;
        let len = CellHeader::len_for(self.dim, clusters);
        let header = Arc::new(CellHeader::parse(&read_at(
            &self.path(&cell_file(cell))?,
            0,
            len,
        )?)?);
        let mut cache = self.headers.lock().unwrap();
        if !cache.map.contains_key(&cell) {
            cache.bytes += header.resident_bytes();
            cache.map.insert(cell, Arc::clone(&header));
            cache.order.push_back(cell);
            while cache.bytes > self.max_header_bytes && cache.order.len() > 1 {
                let old = cache.order.pop_front().unwrap();
                if let Some(h) = cache.map.remove(&old) {
                    cache.bytes -= h.resident_bytes();
                }
            }
        }
        Ok(header)
    }

    fn read(&self, cell: u32, f32: bool, offset: u64, len: usize) -> Result<Vec<u8>, KoshaError> {
        let name = if f32 {
            cell_f32_file(cell)
        } else {
            cell_file(cell)
        };
        read_at(&self.path(&name)?, offset, len)
    }

    fn read_many(
        &self,
        cell: u32,
        f32: bool,
        ranges: &[(u64, usize)],
    ) -> Result<Vec<Vec<u8>>, KoshaError> {
        use std::io::{Seek, SeekFrom};
        let name = if f32 {
            cell_f32_file(cell)
        } else {
            cell_file(cell)
        };
        let mut file = fs::File::open(self.path(&name)?)?;
        ranges
            .iter()
            .map(|&(offset, len)| {
                file.seek(SeekFrom::Start(offset))?;
                let mut buf = vec![0u8; len];
                file.read_exact(&mut buf)?;
                Ok(buf)
            })
            .collect()
    }
}

/// Probe knobs.
#[derive(Debug, Clone, Copy)]
pub struct ProbeParams {
    pub k: usize,
    /// Postings (fine clusters) to scan before the filter widening:
    /// `num_candidates`, no 5 % floor (design D8).
    pub budget: usize,
    /// `min(1/s, 8)` for a filter passing `s` of the live documents (1 =
    /// no filter): today's `filtered_knn_budget` rule, applied to the
    /// cells as well as the clusters.
    pub filter_scale: f64,
}

/// What one probe did.
#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub struct ProbeStats {
    pub cells_probed: usize,
    /// L1 centroids + fine centroids of the probed cells.
    pub centroids_scored: usize,
    pub clusters_probed: usize,
    pub entries_scanned: usize,
    /// Entries the filter let through.
    pub entries_accepted: usize,
    pub rescored: usize,
    /// i8 entry bytes + f32 rescore bytes read.
    pub bytes_scanned: u64,
    pub budget: usize,
}

#[derive(PartialEq)]
struct Cand {
    sim: f32,
    cell: u32,
    entry: u32,
    rid: u64,
}
impl Eq for Cand {}
impl PartialOrd for Cand {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Cand {
    // Min-heap by similarity (worst on top), ties by row id.
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .sim
            .total_cmp(&self.sim)
            .then_with(|| self.rid.cmp(&other.rid))
    }
}

/// Probe `ivf` for `query`: `(row_id, cosine similarity)` of the best
/// `k x RESCORE_FACTOR` candidates by exact (f32) similarity, best first.
/// `accept(row_id)` restricts the candidates (a filter).
pub fn probe(
    ivf: &NamespaceIvf,
    src: &dyn CellSource,
    query: &[f32],
    params: &ProbeParams,
    accept: Option<&(dyn Fn(u64) -> bool + Sync)>,
) -> Result<(Vec<(u64, f32)>, ProbeStats), KoshaError> {
    let planned = plan(ivf, query, params)?;
    probe_planned(ivf, src, &planned, params.k, accept)
}

/// [`probe`] of a [`plan`] made earlier: reads only `plan.cells`' files.
pub fn probe_planned(
    ivf: &NamespaceIvf,
    src: &dyn CellSource,
    plan: &ProbePlan,
    k: usize,
    accept: Option<&(dyn Fn(u64) -> bool + Sync)>,
) -> Result<(Vec<(u64, f32)>, ProbeStats), KoshaError> {
    let d = ivf.dim;
    let q = &plan.query;
    let budget = plan.budget;
    let chosen = &plan.cells;
    let mut stats = ProbeStats {
        budget,
        centroids_scored: plan.centroids_scored,
        cells_probed: chosen.len(),
        ..Default::default()
    };

    // Fine clusters of the chosen cells, by today's posting score.
    let mut ranked: Vec<(f32, u32, u32)> = Vec::new();
    let mut headers = HashMap::new();
    for &c in chosen {
        let h = src.header(c)?;
        for (i, cv) in h.centroids.chunks_exact(d).enumerate() {
            // `max(0, d(q,c) - alpha * radius)`, alpha = 0 (today's
            // DEFAULT_KNN_PROBE_RADIUS_ALPHA): the cosine distance.
            ranked.push(((1.0 - dot(q, cv)).max(0.0), c, i as u32));
        }
        stats.centroids_scored += h.clusters();
        headers.insert(c, h);
    }
    let take = budget.min(ranked.len());
    if take < ranked.len() {
        ranked.select_nth_unstable_by(take, |a, b| {
            a.0.total_cmp(&b.0).then((a.1, a.2).cmp(&(b.1, b.2)))
        });
        ranked.truncate(take);
    }
    ranked.sort_by(|a, b| a.0.total_cmp(&b.0).then((a.1, a.2).cmp(&(b.1, b.2))));
    stats.clusters_probed = ranked.len();

    // Scan i8 entries; keep the best k x R.
    let keep = k * RESCORE_FACTOR;
    let rec = 12 + d;
    let mut heap: BinaryHeap<Cand> = BinaryHeap::with_capacity(keep + 1);
    // One file open per cell, its clusters read in file order. The result
    // does not depend on the order (the heap breaks ties by row id).
    let mut by_cell: std::collections::BTreeMap<u32, Vec<(u32, usize)>> = Default::default();
    for &(_, c, i) in &ranked {
        let h = &headers[&c];
        let (start, count) = (h.start[i as usize], h.count[i as usize] as usize);
        if count > 0 {
            by_cell.entry(c).or_default().push((start, count));
        }
    }
    for (c, mut clusters) in by_cell {
        clusters.sort_unstable();
        let h = &headers[&c];
        let ranges: Vec<(u64, usize)> = clusters
            .iter()
            .map(|&(start, count)| (h.entries_offset + start as u64 * rec as u64, count * rec))
            .collect();
        for ((start, _), bytes) in clusters.iter().zip(src.read_many(c, false, &ranges)?) {
            let start = *start;
            stats.bytes_scanned += bytes.len() as u64;
            scan_entries(
                &bytes, rec, c, start, q, accept, keep, &mut heap, &mut stats,
            );
        }
    }

    // Rescore from the f32 copy, one file open per cell.
    let mut out: Vec<(u64, f32)> = Vec::with_capacity(heap.len());
    let mut by_cell: std::collections::BTreeMap<u32, Vec<(u32, u64)>> = Default::default();
    for cand in heap.into_vec() {
        by_cell
            .entry(cand.cell)
            .or_default()
            .push((cand.entry, cand.rid));
    }
    for (c, mut cands) in by_cell {
        cands.sort_unstable();
        let ranges: Vec<(u64, usize)> = cands
            .iter()
            .map(|&(entry, _)| (entry as u64 * d as u64 * 4, d * 4))
            .collect();
        for ((_, rid), bytes) in cands.iter().zip(src.read_many(c, true, &ranges)?) {
            stats.bytes_scanned += bytes.len() as u64;
            stats.rescored += 1;
            out.push((*rid, dot(q, &le_f32s(&bytes))));
        }
    }
    out.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    Ok((out, stats))
}

/// Score one cluster's i8 entries into the best-`keep` heap.
#[allow(clippy::too_many_arguments)]
fn scan_entries(
    bytes: &[u8],
    rec: usize,
    c: u32,
    start: u32,
    q: &[f32],
    accept: Option<&(dyn Fn(u64) -> bool + Sync)>,
    keep: usize,
    heap: &mut BinaryHeap<Cand>,
    stats: &mut ProbeStats,
) {
    for (j, e) in bytes.chunks_exact(rec).enumerate() {
        stats.entries_scanned += 1;
        let rid = u64::from_le_bytes(e[..8].try_into().unwrap());
        if accept.is_some_and(|f| !f(rid)) {
            continue;
        }
        stats.entries_accepted += 1;
        let s = f32::from_le_bytes(e[8..12].try_into().unwrap());
        let codes: &[i8] = bytemuck::cast_slice(&e[12..]);
        let sim = dot_i8(q, codes, s);
        let cand = Cand {
            sim,
            cell: c,
            entry: start + j as u32,
            rid,
        };
        if heap.len() < keep {
            heap.push(cand);
        } else if heap
            .peek()
            .is_some_and(|w| cand.cmp(w) == std::cmp::Ordering::Less)
        {
            heap.pop();
            heap.push(cand);
        }
    }
}

// ─── Row id → (segment, doc_seq) ───────────────────────────────────────────

/// Resolves row ids against one manifest version's segments.
pub struct RowIdResolver {
    /// `(lo, hi, segment index, file span)`, by `lo`.
    spans: Vec<(u64, u64, usize, bool)>,
    /// File spans' ids, sorted `(row_id, doc_seq)`, loaded on first use.
    files: FileRowIds,
}

impl RowIdResolver {
    pub fn new(manifest: &Manifest) -> Self {
        let mut spans: Vec<_> = manifest
            .segments
            .iter()
            .enumerate()
            .filter_map(|(i, e)| e.row_ids.map(|s| (s.lo, s.hi, i, s.f)))
            .collect();
        spans.sort_unstable();
        Self {
            spans,
            files: Mutex::new(HashMap::new()),
        }
    }

    /// `(segment index in the manifest, doc_seq)` holding `row_id`, if any
    /// listed segment does. `load(segment index)` reads a file span's ids.
    pub fn resolve(
        &self,
        manifest: &Manifest,
        row_id: u64,
        load: &dyn Fn(usize) -> Result<Vec<u64>, KoshaError>,
    ) -> Result<Option<(usize, u32)>, KoshaError> {
        let end = self.spans.partition_point(|s| s.0 <= row_id);
        for &(lo, hi, seg, file) in &self.spans[..end] {
            if row_id > hi {
                continue;
            }
            if !file {
                let seq = (row_id - lo) as u32;
                if seq < manifest.segments[seg].doc_count {
                    return Ok(Some((seg, seq)));
                }
                continue;
            }
            let ids = {
                let cached = self.files.lock().unwrap().get(&seg).cloned();
                match cached {
                    Some(ids) => ids,
                    None => {
                        let mut pairs: Vec<(u64, u32)> = load(seg)?
                            .into_iter()
                            .enumerate()
                            .filter(|(_, id)| *id != NO_ROW_ID)
                            .map(|(seq, id)| (id, seq as u32))
                            .collect();
                        pairs.sort_unstable();
                        let pairs = Arc::new(pairs);
                        self.files.lock().unwrap().insert(seg, Arc::clone(&pairs));
                        pairs
                    }
                }
            };
            if let Ok(at) = ids.binary_search_by_key(&row_id, |p| p.0) {
                return Ok(Some((seg, ids[at].1)));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SegmentWriter;
    use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};

    const DIM: usize = 32;

    /// Deterministic structured vectors: 48 centres, small noise.
    fn vector(i: u64) -> Vec<f32> {
        let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 11) as f32 / (1u64 << 53) as f32 - 0.5
        };
        let centre = i % 48;
        (0..DIM)
            .map(|j| {
                let c = if (centre as usize + j).is_multiple_of(6) {
                    1.0
                } else {
                    0.0
                };
                c + 0.25 * next()
            })
            .collect()
    }

    struct Corpus {
        root: PathBuf,
        segments: Vec<BuildSegment>,
        /// row id -> vector, live documents only.
        live: Vec<(u64, Vec<f32>)>,
    }

    /// Three segments: two implicit spans and one "compacted" file span
    /// with shuffled ids, plus some deleted documents.
    fn corpus(name: &str) -> Corpus {
        let root = std::env::temp_dir().join(format!(
            "kosha-nsivf-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut segments = Vec::new();
        let mut live = Vec::new();
        let mut next_doc = 0u64;
        for (s, n) in [(0usize, 1500u32), (1, 1200), (2, 1300)] {
            let dir = root.join(format!("seg{s}"));
            fs::create_dir_all(&dir).unwrap();
            let mut w = SegmentWriter::new(SegmentId(format!("seg{s}")), dir.clone());
            let mut ids = Vec::new();
            for q in 0..n {
                let doc = next_doc;
                next_doc += 1;
                w.add_document(
                    DocumentId(format!("d{doc}")),
                    vec![Field::vector("v", vector(doc))],
                );
                // Segment 2 is a "merge": its ids are a permutation.
                ids.push(if s == 2 {
                    10_000 + (q as u64 * 7919) % n as u64
                } else {
                    doc
                });
            }
            w.finalize(Bm25Params::default()).unwrap();
            let span = if s == 2 {
                fs::write(
                    dir.join(ROW_IDS_FILE),
                    kosha_core::row_ids::encode_row_ids(&ids),
                )
                .unwrap();
                RowIdSpan {
                    lo: *ids.iter().min().unwrap(),
                    hi: *ids.iter().max().unwrap(),
                    f: true,
                }
            } else {
                RowIdSpan::implicit(ids[0], n).unwrap()
            };
            let dead: HashSet<u32> = (0..n).filter(|q| q % 17 == 3).collect();
            for (q, &rid) in ids.iter().enumerate() {
                if !dead.contains(&(q as u32)) {
                    let mut v = vector(rid_doc(s, q as u64, &ids));
                    normalize_in_place(&mut v);
                    live.push((rid, v));
                }
            }
            segments.push(BuildSegment {
                dir,
                doc_count: n,
                span,
                dead,
            });
        }
        Corpus {
            root,
            segments,
            live,
        }
    }

    /// The document number stored at `(segment, doc_seq)`.
    fn rid_doc(segment: usize, q: u64, _ids: &[u64]) -> u64 {
        match segment {
            0 => q,
            1 => 1500 + q,
            _ => 2700 + q,
        }
    }

    fn exact(
        live: &[(u64, Vec<f32>)],
        q: &[f32],
        k: usize,
        accept: impl Fn(u64) -> bool,
    ) -> Vec<u64> {
        let mut qn = q.to_vec();
        normalize_in_place(&mut qn);
        let mut all: Vec<(f32, u64)> = live
            .iter()
            .filter(|(r, _)| accept(*r))
            .map(|(r, v)| (dot(&qn, v), *r))
            .collect();
        all.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        all.into_iter().take(k).map(|(_, r)| r).collect()
    }

    fn files(dir: &Path) -> Vec<(String, Vec<u8>)> {
        let mut out: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (
                    e.file_name().into_string().unwrap(),
                    fs::read(e.path()).unwrap(),
                )
            })
            .collect();
        out.sort();
        out
    }

    fn build_with(
        field: &str,
        segs: &[BuildSegment],
        scratch: &Path,
        out: &Path,
        cell_target: usize,
    ) -> Result<BuildReport, KoshaError> {
        let params = BuildParams {
            cell_target,
            ..BuildParams::default()
        };
        build(field, segs, &LocalVectors(segs), scratch, out, &params)
    }

    fn all_row_ids(dir: &Path) -> Vec<u64> {
        let ivf = NamespaceIvf::parse(&fs::read(dir.join(TOP_FILE)).unwrap()).unwrap();
        let src = LocalCells::new(dir.to_path_buf(), &ivf, usize::MAX, None);
        let mut seen = Vec::new();
        for cell in 0..ivf.cells as u32 {
            let h = src.header(cell).unwrap();
            let n: u32 = h.count.iter().sum();
            let rec = 12 + DIM;
            let bytes = src
                .read(cell, false, h.entries_offset, n as usize * rec)
                .unwrap();
            seen.extend(
                bytes
                    .chunks_exact(rec)
                    .map(|e| u64::from_le_bytes(e[..8].try_into().unwrap())),
            );
        }
        seen.sort_unstable();
        seen
    }

    /// Above MAX_FANOUT cells the build is two-level: never more than
    /// MAX_FANOUT spills open, every live vector still indexed once, the
    /// same bytes twice, and probes still find the neighbours.
    #[test]
    fn a_two_level_build_bounds_open_files_and_keeps_every_vector() {
        let c = corpus("twolevel");
        // 3,764 live vectors / 12 per cell = 314 cells > 256: two coarse cells.
        let a = build_with("v", &c.segments, &c.root.join("s1"), &c.root.join("a"), 12).unwrap();
        build_with("v", &c.segments, &c.root.join("s2"), &c.root.join("b"), 12).unwrap();
        assert_eq!(files(&c.root.join("a")), files(&c.root.join("b")));
        assert_eq!(a.coarse_cells, 2, "{a:?}");
        assert!(a.cells as usize > MAX_FANOUT, "{a:?}");
        assert!(a.max_open_spills <= MAX_FANOUT);
        assert!(a.peak_spill_bytes > 0);
        let mut want: Vec<u64> = c.live.iter().map(|(r, _)| *r).collect();
        want.sort_unstable();
        assert_eq!(all_row_ids(&c.root.join("a")), want);
        let ivf = NamespaceIvf::parse(&fs::read(c.root.join("a").join(TOP_FILE)).unwrap()).unwrap();
        assert_eq!(ivf.cells, a.cells as usize);
        let src = LocalCells::new(c.root.join("a"), &ivf, usize::MAX, None);
        let (mut hit, mut total) = (0, 0);
        for qi in 0..20u64 {
            let q = vector(200_000 + qi);
            // Tiny 12-vector cells hold one cluster each: a budget of 40
            // clusters is ~13 % of the corpus.
            let params = ProbeParams {
                k: 10,
                budget: 40,
                filter_scale: 1.0,
            };
            let got: HashSet<u64> = probe(&ivf, &src, &q, &params, None)
                .unwrap()
                .0
                .iter()
                .take(10)
                .map(|(r, _)| *r)
                .collect();
            let truth = exact(&c.live, &q, 10, |_| true);
            hit += truth.iter().filter(|r| got.contains(r)).count();
            total += truth.len();
        }
        assert!(hit as f64 / total as f64 >= 0.9, "{hit}/{total}");
        let _ = fs::remove_dir_all(&c.root);
    }

    #[test]
    fn a_build_over_its_disk_limit_is_refused_before_writing() {
        let c = corpus("disklimit");
        let params = BuildParams {
            max_disk_bytes: 1 << 20,
            ..BuildParams::default()
        };
        let out = c.root.join("out");
        let err = build(
            "v",
            &c.segments,
            &LocalVectors(&c.segments),
            &c.root.join("s"),
            &out,
            &params,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("local disk"), "{err}");
        assert!(!out.exists() && !c.root.join("s").exists());
        let _ = fs::remove_dir_all(&c.root);
    }

    #[test]
    fn the_build_is_deterministic_and_indexes_every_live_vector_once() {
        let c = corpus("determinism");
        let a = build_with("v", &c.segments, &c.root.join("s1"), &c.root.join("a"), 500).unwrap();
        build_with("v", &c.segments, &c.root.join("s2"), &c.root.join("b"), 500).unwrap();
        assert_eq!(files(&c.root.join("a")), files(&c.root.join("b")));
        assert_eq!(a.docs, c.live.len() as u64);
        assert_eq!(a.skipped, 0);
        assert_eq!(a.cells, 8, "4000 - 236 dead docs / 500 per cell");
        assert!(a.clusters as usize >= a.cells as usize);
        assert!(!c.root.join("s1").exists(), "scratch removed");
        // Every live row id appears exactly once across the cells.
        let ivf = NamespaceIvf::parse(&fs::read(c.root.join("a").join(TOP_FILE)).unwrap()).unwrap();
        let src = LocalCells::new(c.root.join("a"), &ivf, usize::MAX, None);
        let mut seen = Vec::new();
        for cell in 0..ivf.cells as u32 {
            let h = src.header(cell).unwrap();
            let n: u32 = h.count.iter().sum();
            let rec = 12 + DIM;
            let bytes = src
                .read(cell, false, h.entries_offset, n as usize * rec)
                .unwrap();
            seen.extend(
                bytes
                    .chunks_exact(rec)
                    .map(|e| u64::from_le_bytes(e[..8].try_into().unwrap())),
            );
        }
        seen.sort_unstable();
        let mut want: Vec<u64> = c.live.iter().map(|(r, _)| *r).collect();
        want.sort_unstable();
        assert_eq!(seen, want);
        let _ = fs::remove_dir_all(&c.root);
    }

    #[test]
    fn probes_find_the_exact_neighbours_and_a_filter_widens_the_cells() {
        let c = corpus("probe");
        let out = c.root.join("idx");
        build_with("v", &c.segments, &c.root.join("s"), &out, 500).unwrap();
        let ivf = NamespaceIvf::parse(&fs::read(out.join(TOP_FILE)).unwrap()).unwrap();
        let src = LocalCells::new(out.clone(), &ivf, usize::MAX, None);
        let k = 10;
        let (mut hit, mut total) = (0, 0);
        let (mut fhit, mut ftotal) = (0, 0);
        let (mut narrow_cells, mut wide_cells) = (0, 0);
        let accept = |r: u64| r % 8 == 1;
        for qi in 0..40u64 {
            let q = vector(100_000 + qi);
            let params = ProbeParams {
                k,
                budget: 8,
                filter_scale: 1.0,
            };
            let (got, stats) = probe(&ivf, &src, &q, &params, None).unwrap();
            // Scores are exact cosine similarities of the stored vectors.
            for (rid, sim) in &got {
                let v = &c.live.iter().find(|(r, _)| r == rid).unwrap().1;
                let mut qn = q.clone();
                normalize_in_place(&mut qn);
                assert!((dot(&qn, v) - sim).abs() < 1e-5);
            }
            assert!(stats.rescored <= k * RESCORE_FACTOR);
            let truth = exact(&c.live, &q, k, |_| true);
            let got: HashSet<u64> = got.iter().take(k).map(|(r, _)| *r).collect();
            hit += truth.iter().filter(|r| got.contains(r)).count();
            total += truth.len();

            // Few clusters per cell here, so the widening shows at a small
            // budget: 2 x 8 clusters is ~2 cells, x8 for the filter is all.
            let small = ProbeParams {
                budget: 2,
                k: 2,
                filter_scale: 1.0,
            };
            let narrow = probe(&ivf, &src, &q, &small, Some(&accept)).unwrap().1;
            let widened = ProbeParams {
                filter_scale: 8.0,
                ..small
            };
            wide_cells += probe(&ivf, &src, &q, &widened, Some(&accept))
                .unwrap()
                .1
                .cells_probed;
            let wide_params = ProbeParams {
                filter_scale: 8.0,
                ..params
            };
            let (fgot, _) = probe(&ivf, &src, &q, &wide_params, Some(&accept)).unwrap();
            assert!(fgot.iter().all(|(r, _)| accept(*r)));
            narrow_cells += narrow.cells_probed;
            let ftruth = exact(&c.live, &q, k, accept);
            let fgot: HashSet<u64> = fgot.iter().take(k).map(|(r, _)| *r).collect();
            fhit += ftruth.iter().filter(|r| fgot.contains(r)).count();
            ftotal += ftruth.len();
        }
        let recall = hit as f64 / total as f64;
        let frecall = fhit as f64 / ftotal as f64;
        assert!(recall >= 0.9, "unfiltered recall {recall}");
        assert!(frecall >= 0.9, "filtered recall {frecall}");
        assert!(wide_cells > narrow_cells, "{wide_cells} vs {narrow_cells}");
        let _ = fs::remove_dir_all(&c.root);
    }

    #[test]
    fn row_ids_resolve_through_implicit_and_file_spans() {
        let mut m = Manifest::empty(1);
        let mut a = kosha_core::ManifestEntry::new(SegmentId("a".into()), 5);
        a.row_ids = RowIdSpan::implicit(100, 5);
        let mut b = kosha_core::ManifestEntry::new(SegmentId("b".into()), 3);
        b.row_ids = Some(RowIdSpan {
            lo: 98,
            hi: 300,
            f: true,
        });
        let c = kosha_core::ManifestEntry::new(SegmentId("c".into()), 3);
        m.segments = vec![a, b, c];
        let r = RowIdResolver::new(&m);
        let load = |seg: usize| -> Result<Vec<u64>, KoshaError> {
            assert_eq!(seg, 1, "only the file span is loaded");
            Ok(vec![300, NO_ROW_ID, 98])
        };
        assert_eq!(r.resolve(&m, 100, &load).unwrap(), Some((0, 0)));
        assert_eq!(r.resolve(&m, 104, &load).unwrap(), Some((0, 4)));
        assert_eq!(r.resolve(&m, 98, &load).unwrap(), Some((1, 2)));
        assert_eq!(r.resolve(&m, 300, &load).unwrap(), Some((1, 0)));
        assert_eq!(r.resolve(&m, 105, &load).unwrap(), None);
        assert_eq!(r.resolve(&m, 5, &load).unwrap(), None);
    }

    #[test]
    fn corrupt_index_files_are_refused() {
        assert!(NamespaceIvf::parse(b"nope").is_err());
        let c = corpus("corrupt");
        let out = c.root.join("idx");
        build_with("v", &c.segments, &c.root.join("s"), &out, 2000).unwrap();
        let top = fs::read(out.join(TOP_FILE)).unwrap();
        assert!(NamespaceIvf::parse(&top[..top.len() - 1]).is_err());
        let cell = fs::read(out.join(cell_file(0))).unwrap();
        assert!(CellHeader::parse(&cell[..20]).is_err());
        let _ = fs::remove_dir_all(&c.root);
    }

    /// Records which cell files a probe opened, delegating the reads.
    struct Recording<'a> {
        inner: &'a LocalCells,
        opened: Mutex<HashSet<u32>>,
    }
    impl CellSource for Recording<'_> {
        fn header(&self, cell: u32) -> Result<Arc<CellHeader>, KoshaError> {
            self.opened.lock().unwrap().insert(cell);
            self.inner.header(cell)
        }
        fn read(
            &self,
            cell: u32,
            f32: bool,
            offset: u64,
            len: usize,
        ) -> Result<Vec<u8>, KoshaError> {
            self.opened.lock().unwrap().insert(cell);
            self.inner.read(cell, f32, offset, len)
        }
    }

    #[test]
    fn a_plan_prices_the_probe_before_any_cell_is_read() {
        let c = corpus("plan");
        let out = c.root.join("idx");
        build_with("v", &c.segments, &c.root.join("s"), &out, 500).unwrap();
        let ivf = NamespaceIvf::parse(&fs::read(out.join(TOP_FILE)).unwrap()).unwrap();
        // File sizes from the resident directory = the files on disk.
        let mut total = fs::metadata(out.join(TOP_FILE)).unwrap().len();
        for cell in 0..ivf.cells as u32 {
            let (bin, f32s) = ivf.cell_file_bytes(cell);
            assert_eq!(bin, fs::metadata(out.join(cell_file(cell))).unwrap().len());
            assert_eq!(
                f32s,
                fs::metadata(out.join(cell_f32_file(cell))).unwrap().len()
            );
            total += bin + f32s;
        }
        let on_disk: u64 = fs::read_dir(&out)
            .unwrap()
            .map(|e| e.unwrap().metadata().unwrap().len())
            .sum();
        assert_eq!(total, on_disk);

        // The probe opens exactly the planned cells (a subset of them can
        // be skipped only if they hold no chosen cluster), and gives the
        // same answer as a probe that plans for itself.
        let src = LocalCells::new(out.clone(), &ivf, usize::MAX, None);
        for qi in 0..10u64 {
            let q = vector(200_000 + qi);
            for scale in [1.0, 8.0] {
                let params = ProbeParams {
                    k: 5,
                    budget: 2,
                    filter_scale: scale,
                };
                let planned = plan(&ivf, &q, &params).unwrap();
                let rec = Recording {
                    inner: &src,
                    opened: Mutex::new(HashSet::new()),
                };
                let (a, sa) = probe_planned(&ivf, &rec, &planned, 5, None).unwrap();
                let (b, sb) = probe(&ivf, &src, &q, &params, None).unwrap();
                assert_eq!(a, b);
                assert_eq!(sa.cells_probed, sb.cells_probed);
                assert_eq!(sa.budget, sb.budget);
                let opened = rec.opened.into_inner().unwrap();
                let cells: HashSet<u32> = planned.cells.iter().copied().collect();
                assert!(opened.is_subset(&cells), "{opened:?} vs {cells:?}");
                // The entry estimate bounds what was scanned within the
                // spread of cluster sizes (mean x budget, capped by cells).
                let est = planned.entries(&ivf);
                assert!(est > 0);
                assert!(
                    sa.entries_scanned as u64 <= est * 3,
                    "{} vs {est}",
                    sa.entries_scanned
                );
            }
        }

        // Exact vs probe: the crossover is matched x 4d = the plan's bytes.
        let q = vector(300_000);
        let wide = plan(
            &ivf,
            &q,
            &ProbeParams {
                k: 10,
                budget: 8,
                filter_scale: 8.0,
            },
        )
        .unwrap();
        let bytes = wide.read_bytes(&ivf, 10);
        let crossover = bytes / (4 * DIM as u64);
        assert!(exact_is_cheaper(&ivf, &wide, 10, crossover));
        assert!(!exact_is_cheaper(&ivf, &wide, 10, crossover + 1));
        assert!(exact_is_cheaper(&ivf, &wide, 10, 1));
        let _ = fs::remove_dir_all(&c.root);
    }
}
