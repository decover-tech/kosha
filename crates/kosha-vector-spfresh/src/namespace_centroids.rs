use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};

use serde::{Deserialize, Serialize};

use crate::{cosine_distance, dot, normalize_in_place};

const ROUTING_AXES: usize = 8;
const FORMAT: u32 = 1;
const MAX_UNIT_NORM_SQUARED: f64 = 1.0001;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Centroid {
    pub vector: Vec<f32>,
    pub radius: f32,
    pub unit_norm: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Column {
    pub field: String,
    pub dim: usize,
    pub centroids: Vec<Centroid>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Entry {
    posting: u32,
    centroid: Centroid,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
struct Cell {
    segments: BTreeMap<String, Vec<Entry>>,
    radii: BTreeMap<u32, usize>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
struct FieldDirectory {
    cells: BTreeMap<u8, Cell>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Segment {
    cells: BTreeMap<String, Vec<u8>>,
    counts: BTreeMap<String, usize>,
}

/// A namespace-wide routing directory. Each field and dimension has a
/// sparse orthant index. Segment commits insert and remove only the rows
/// owned by changed segments; cell boundaries never need retraining.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Directory {
    format: u32,
    segments: BTreeMap<String, Segment>,
    fields: BTreeMap<String, FieldDirectory>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Snapshot {
    pub version: u64,
    pub directory: Directory,
}

impl Snapshot {
    /// Approximate heap bytes for the routing directory, including spare
    /// B-tree slots and node overhead. The snapshot itself is inline.
    pub fn estimated_heap_bytes(&self) -> usize {
        fn tree<K, V>(map: &BTreeMap<K, V>) -> usize {
            // std's BTreeMap nodes allocate all 11 key/value slots up front.
            // Non-root nodes hold at least five entries. Internal nodes also
            // allocate 12 child pointers and have at least six children below the root.
            const NODE_SLOTS: usize = 11;
            const MIN_NON_ROOT_ENTRIES: usize = 5;
            const NODE_OVERHEAD: usize = 64;
            if map.is_empty() {
                return 0;
            }
            let nodes = 1 + (map.len() - 1) / MIN_NON_ROOT_ENTRIES;
            let internal = (nodes + 3) / (MIN_NON_ROOT_ENTRIES + 1);
            let nodes = if internal == 0 { 1 } else { nodes };
            nodes * (NODE_SLOTS * size_of::<(K, V)>() + NODE_OVERHEAD)
                + internal * (NODE_SLOTS + 1) * size_of::<usize>()
        }

        let directory = &self.directory;
        let mut bytes = tree(&directory.segments) + tree(&directory.fields);
        for (id, segment) in &directory.segments {
            bytes += id.capacity() + tree(&segment.cells) + tree(&segment.counts);
            bytes += segment
                .cells
                .iter()
                .map(|(key, cells)| key.capacity() + cells.capacity())
                .sum::<usize>();
            bytes += segment.counts.keys().map(String::capacity).sum::<usize>();
        }
        for (name, field) in &directory.fields {
            bytes += name.capacity() + tree(&field.cells);
            for cell in field.cells.values() {
                bytes += tree(&cell.segments) + tree(&cell.radii);
                for (id, entries) in &cell.segments {
                    bytes += id.capacity() + entries.capacity() * size_of::<Entry>();
                    bytes += entries
                        .iter()
                        .map(|entry| entry.centroid.vector.capacity() * size_of::<f32>())
                        .sum::<usize>();
                }
            }
        }
        bytes
    }

    pub fn matches<'a>(
        &self,
        version: u64,
        segments: impl ExactSizeIterator<Item = &'a str>,
    ) -> bool {
        self.version == version
            && self.directory.is_supported()
            && self.directory.segments.len() == segments.len()
            && segments
                .into_iter()
                .all(|id| self.directory.contains_segment(id))
    }
}

pub const FILE_NAME: &str = "namespace-centroids.v1.json";

pub fn enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        enabled_value(
            std::env::var("KOSHA_KNN_NAMESPACE_CENTROIDS")
                .ok()
                .as_deref(),
        )
    })
}

/// Metadata production remains opt-in: it currently rewrites the full directory
/// on publication. Query consumption can be enabled independently by default.
pub fn maintenance_enabled() -> bool {
    maintenance_enabled_value(
        std::env::var("KOSHA_KNN_NAMESPACE_CENTROIDS")
            .ok()
            .as_deref(),
    )
}

fn maintenance_enabled_value(value: Option<&str>) -> bool {
    value.is_some() && enabled_value(value)
}

/// Routing defaults on. Explicit false values retain the per-segment planner;
/// unknown values fail closed instead of accidentally enabling a typo.
pub fn enabled_value(value: Option<&str>) -> bool {
    match value.map(str::trim) {
        None => true,
        Some(value) => matches!(value, "1" | "true" | "on"),
    }
}

// Account for the measured query norm and the validator's accepted centroid
// normalization error, then round outward with a margin for f32 dot/radius
// arithmetic. Summing in f64 avoids cancellation near an orthant boundary.
fn conservative_cell_bound(
    unit: &[f32],
    query_norm_sq: f64,
    opposite: u8,
    alpha: f32,
    max_radius: f32,
) -> f32 {
    let opposite_norm_sq = unit
        .iter()
        .take(ROUTING_AXES)
        .enumerate()
        .filter(|(axis, _)| opposite & (1 << axis) != 0)
        .map(|(_, x)| f64::from(*x).powi(2))
        .sum::<f64>();
    let max_similarity =
        ((query_norm_sq.max(1.0) - opposite_norm_sq).max(0.0) * MAX_UNIT_NORM_SQUARED).sqrt();
    (1.0 - max_similarity - f64::from(alpha) * f64::from(max_radius) - 0.001).max(0.0) as f32
}

fn retain_best<T: Ord>(heap: &mut BinaryHeap<T>, value: T, limit: usize) {
    if heap.len() < limit {
        heap.push(value);
    } else if heap.peek().is_some_and(|worst| value < *worst) {
        heap.pop();
        heap.push(value);
    }
}

impl Default for Directory {
    fn default() -> Self {
        Self {
            format: FORMAT,
            segments: BTreeMap::new(),
            fields: BTreeMap::new(),
        }
    }
}

fn field_key(field: &str, dim: usize) -> String {
    format!("{dim}:{field}")
}

fn cell_key(v: &[f32]) -> u8 {
    v.iter()
        .take(ROUTING_AXES)
        .enumerate()
        .fold(0, |key, (axis, &value)| {
            key | (u8::from(value < 0.0) << axis)
        })
}

impl Directory {
    pub fn is_supported(&self) -> bool {
        self.format == FORMAT
    }

    /// Validate the redundant routing indexes once at the storage boundary.
    /// A matching manifest version alone cannot establish that a serialized
    /// directory has every posting or conservative cell bounds. Never use an
    /// invalid directory to exclude a posting; callers rebuild or fall back.
    pub fn validate(&self) -> Result<(), &'static str> {
        if !self.is_supported() {
            return Err("unsupported directory format");
        }
        let mut expected: BTreeMap<&str, Segment> = self
            .segments
            .keys()
            .map(|id| {
                (
                    id.as_str(),
                    Segment {
                        cells: BTreeMap::new(),
                        counts: BTreeMap::new(),
                    },
                )
            })
            .collect();
        let mut postings: BTreeMap<(&str, &str), Vec<u32>> = BTreeMap::new();
        for (key, field) in &self.fields {
            let (dimension, _) = key.split_once(':').ok_or("invalid field key")?;
            let dim: usize = dimension.parse().map_err(|_| "invalid dimension")?;
            if dim == 0 || dim.to_string() != dimension || field.cells.is_empty() {
                return Err("invalid field directory");
            }
            for (&cell_key_value, cell) in &field.cells {
                if cell.segments.is_empty() {
                    return Err("empty routing cell");
                }
                let mut radii = BTreeMap::<u32, usize>::new();
                for (id, entries) in &cell.segments {
                    let segment = expected.get_mut(id.as_str()).ok_or("unknown segment")?;
                    if entries.is_empty() {
                        return Err("empty posting list");
                    }
                    segment
                        .cells
                        .entry(key.clone())
                        .or_default()
                        .push(cell_key_value);
                    *segment.counts.entry(key.clone()).or_default() += entries.len();
                    let seen = postings.entry((id.as_str(), key.as_str())).or_default();
                    for entry in entries {
                        let centroid = &entry.centroid;
                        if centroid.vector.len() != dim
                            || !centroid.radius.is_finite()
                            || centroid.radius < 0.0
                            || centroid.vector.iter().any(|v| !v.is_finite())
                            || !dot(&centroid.vector, &centroid.vector).is_finite()
                            || cell_key(&centroid.vector) != cell_key_value
                        {
                            return Err("invalid centroid or cell assignment");
                        }
                        // Unit-norm offsets score with a dot product. Zero
                        // centroids are valid, but a norm above one makes the
                        // orthant similarity bound non-conservative.
                        if centroid.unit_norm
                            && centroid
                                .vector
                                .iter()
                                .map(|v| f64::from(*v).powi(2))
                                .sum::<f64>()
                                > MAX_UNIT_NORM_SQUARED
                        {
                            return Err("invalid unit-norm centroid");
                        }
                        *radii.entry(centroid.radius.max(0.0).to_bits()).or_default() += 1;
                        seen.push(entry.posting);
                    }
                }
                if radii != cell.radii {
                    return Err("inconsistent radius bounds");
                }
            }
        }
        for (id, segment) in expected {
            if self.segments.get(id) != Some(&segment) {
                return Err("incomplete segment membership");
            }
        }
        for seen in postings.values_mut() {
            seen.sort_unstable();
            if seen
                .iter()
                .enumerate()
                .any(|(index, posting)| index != *posting as usize)
            {
                return Err("duplicate or missing posting id");
            }
        }
        Ok(())
    }

    pub fn contains_segment(&self, id: &str) -> bool {
        self.segments.contains_key(id)
    }

    pub fn segment_ids(&self) -> impl Iterator<Item = &str> {
        self.segments.keys().map(String::as_str)
    }

    pub fn posting_count(&self, id: &str, field: &str, dim: usize) -> usize {
        self.segments
            .get(id)
            .and_then(|s| s.counts.get(&field_key(field, dim)))
            .copied()
            .unwrap_or(0)
    }

    pub fn insert_segment(&mut self, id: &str, columns: Vec<Column>) {
        self.remove_segment(id);
        let mut segment = Segment {
            cells: BTreeMap::new(),
            counts: BTreeMap::new(),
        };
        for col in columns {
            if col.centroids.is_empty() {
                continue;
            }
            let key = field_key(&col.field, col.dim);
            segment.counts.insert(key.clone(), col.centroids.len());
            let field = self.fields.entry(key.clone()).or_default();
            let mut cells = BTreeMap::<u8, Vec<Entry>>::new();
            for (posting, centroid) in col.centroids.into_iter().enumerate() {
                cells
                    .entry(cell_key(&centroid.vector))
                    .or_default()
                    .push(Entry {
                        posting: posting as u32,
                        centroid,
                    });
            }
            for (cell, entries) in cells {
                let bucket = field.cells.entry(cell).or_default();
                for entry in &entries {
                    *bucket
                        .radii
                        .entry(entry.centroid.radius.max(0.0).to_bits())
                        .or_default() += 1;
                }
                bucket.segments.insert(id.to_owned(), entries);
                segment.cells.entry(key.clone()).or_default().push(cell);
            }
        }
        self.segments.insert(id.to_owned(), segment);
    }

    pub fn remove_segment(&mut self, id: &str) {
        let Some(segment) = self.segments.remove(id) else {
            return;
        };
        for (key, cells) in segment.cells {
            let Some(field) = self.fields.get_mut(&key) else {
                continue;
            };
            for cell in cells {
                if let Some(bucket) = field.cells.get_mut(&cell) {
                    if let Some(entries) = bucket.segments.remove(id) {
                        for entry in entries {
                            let radius = entry.centroid.radius.max(0.0).to_bits();
                            if let Some(count) = bucket.radii.get_mut(&radius) {
                                *count -= 1;
                                if *count == 0 {
                                    bucket.radii.remove(&radius);
                                }
                            }
                        }
                    }
                    if bucket.segments.is_empty() {
                        field.cells.remove(&cell);
                    }
                }
            }
            if field.cells.is_empty() {
                self.fields.remove(&key);
            }
        }
    }

    /// Rank under the global `limit`th score, preserving boundary ties up
    /// to `limit` postings per segment, as the ordinary planner does. Results
    /// are ordered by score, segment id and posting id. Candidate heaps are
    /// bounded per segment even when every centroid has the same score.
    pub fn lookup<'a>(
        &'a self,
        field: &str,
        query: &[f32],
        alpha: f32,
        limit: usize,
        eligible: impl Fn(&str) -> bool,
    ) -> (Vec<Hit<'a>>, usize) {
        let Some(field) = self.fields.get(&field_key(field, query.len())) else {
            return (Vec::new(), 0);
        };
        if limit == 0 {
            return (Vec::new(), 0);
        }
        let mut unit = query.to_vec();
        normalize_in_place(&mut unit);
        // Coordinates with opposite signs cannot contribute positive dot
        // product. Cauchy-Schwarz on the remaining axes bounds similarity.
        let query_cell = cell_key(&unit);
        let query_norm_sq = unit.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>();
        let cell_bound = |key: u8, max_radius: f32| {
            conservative_cell_bound(&unit, query_norm_sq, query_cell ^ key, alpha, max_radius)
        };
        let mut cells: Vec<_> = field
            .cells
            .iter()
            .map(|(&k, c)| {
                let max_radius = c
                    .radii
                    .last_key_value()
                    .map_or(0.0, |(&r, _)| f32::from_bits(r));
                (cell_bound(k, max_radius), c)
            })
            .collect();
        cells.sort_by(|a, b| a.0.total_cmp(&b.0));
        let mut hits = BinaryHeap::<Hit<'a>>::new();
        let mut candidates = BTreeMap::<&str, BinaryHeap<Hit<'a>>>::new();
        let mut scored = 0;
        for (bound, cell) in cells {
            if hits.len() == limit && hits.peek().is_some_and(|hit| hit.score < bound) {
                break;
            }
            for (id, entries) in &cell.segments {
                if !eligible(id) {
                    continue;
                }
                for entry in entries {
                    let c = &entry.centroid;
                    let distance = if c.unit_norm {
                        1.0 - dot(&unit, &c.vector).clamp(-1.0, 1.0)
                    } else {
                        cosine_distance(query, &c.vector)
                    };
                    scored += 1;
                    let hit = Hit {
                        segment: id,
                        posting: entry.posting,
                        score: (distance - alpha * c.radius).max(0.0),
                    };
                    if hits.len() == limit
                        && hits.peek().is_some_and(|worst| hit.score > worst.score)
                    {
                        continue;
                    }
                    retain_best(&mut hits, hit, limit);
                    retain_best(candidates.entry(id).or_default(), hit, limit);
                }
            }
        }
        let cutoff = hits.peek().map_or(f32::NEG_INFINITY, |hit| hit.score);
        let mut selected: Vec<_> = candidates
            .into_values()
            .flatten()
            .filter(|hit| hit.score <= cutoff)
            .collect();
        selected.sort_unstable();
        (selected, scored)
    }

    /// Jointly query several shard directories under one shared `limit` and
    /// cell lower-bound heap, so shards with fewer than `limit` postings in a
    /// hot orthant still prune distant orthants globally (sharding v2 P1-4).
    pub fn lookup_many<'a>(
        shards: &[(u32, &'a Directory)],
        field: &str,
        query: &[f32],
        alpha: f32,
        limit: usize,
        eligible: impl Fn(u32, &str) -> bool,
    ) -> (Vec<(u32, Hit<'a>)>, usize) {
        if limit == 0 || shards.is_empty() {
            return (Vec::new(), 0);
        }
        let fkey = field_key(field, query.len());
        let mut unit = query.to_vec();
        normalize_in_place(&mut unit);
        let query_cell = cell_key(&unit);
        let query_norm_sq = unit.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>();
        let cell_bound = |key: u8, max_radius: f32| {
            conservative_cell_bound(&unit, query_norm_sq, query_cell ^ key, alpha, max_radius)
        };
        let mut cells: Vec<(f32, u32, &'a Cell)> = Vec::new();
        for &(shard_idx, dir) in shards {
            if let Some(fdir) = dir.fields.get(&fkey) {
                for (&k, c) in &fdir.cells {
                    let max_radius = c
                        .radii
                        .last_key_value()
                        .map_or(0.0, |(&r, _)| f32::from_bits(r));
                    cells.push((cell_bound(k, max_radius), shard_idx, c));
                }
            }
        }
        cells.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        #[derive(Clone, Copy)]
        struct ShardedHit<'a> {
            shard: u32,
            hit: Hit<'a>,
        }
        impl Eq for ShardedHit<'_> {}
        impl PartialEq for ShardedHit<'_> {
            fn eq(&self, other: &Self) -> bool {
                self.cmp(other).is_eq()
            }
        }
        impl PartialOrd for ShardedHit<'_> {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }
        impl Ord for ShardedHit<'_> {
            fn cmp(&self, other: &Self) -> Ordering {
                self.hit
                    .score
                    .total_cmp(&other.hit.score)
                    .then_with(|| self.shard.cmp(&other.shard))
                    .then_with(|| self.hit.segment.cmp(other.hit.segment))
                    .then_with(|| self.hit.posting.cmp(&other.hit.posting))
            }
        }
        let mut hits = BinaryHeap::<ShardedHit<'a>>::new();
        let mut candidates = BTreeMap::<(u32, &str), BinaryHeap<ShardedHit<'a>>>::new();
        let mut scored = 0;
        for (bound, shard_idx, cell) in cells {
            if hits.len() == limit && hits.peek().is_some_and(|h| h.hit.score < bound) {
                break;
            }
            for (id, entries) in &cell.segments {
                if !eligible(shard_idx, id) {
                    continue;
                }
                for entry in entries {
                    let c = &entry.centroid;
                    let distance = if c.unit_norm {
                        1.0 - dot(&unit, &c.vector).clamp(-1.0, 1.0)
                    } else {
                        cosine_distance(query, &c.vector)
                    };
                    scored += 1;
                    let cand = ShardedHit {
                        shard: shard_idx,
                        hit: Hit {
                            segment: id,
                            posting: entry.posting,
                            score: (distance - alpha * c.radius).max(0.0),
                        },
                    };
                    if hits.len() == limit
                        && hits
                            .peek()
                            .is_some_and(|worst| cand.hit.score > worst.hit.score)
                    {
                        continue;
                    }
                    retain_best(&mut hits, cand, limit);
                    retain_best(candidates.entry((shard_idx, id)).or_default(), cand, limit);
                }
            }
        }
        let cutoff = hits.peek().map_or(f32::NEG_INFINITY, |hit| hit.hit.score);
        let mut selected: Vec<_> = candidates
            .into_values()
            .flatten()
            .filter(|hit| hit.hit.score <= cutoff)
            .collect();
        selected.sort_unstable();
        let out = selected
            .into_iter()
            .map(|hit| (hit.shard, hit.hit))
            .collect();
        (out, scored)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Hit<'a> {
    pub segment: &'a str,
    pub posting: u32,
    pub score: f32,
}

impl Eq for Hit<'_> {}

impl PartialEq for Hit<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl PartialOrd for Hit<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Hit<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.score
            .total_cmp(&other.score)
            .then_with(|| self.segment.cmp(other.segment))
            .then_with(|| self.posting.cmp(&other.posting))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(x: f32, radius: f32) -> Column {
        Column {
            field: "emb".into(),
            dim: 2,
            centroids: vec![Centroid {
                vector: vec![x, 0.0],
                radius,
                unit_norm: true,
            }],
        }
    }

    #[test]
    fn snapshot_heap_estimate_counts_small_segment_map_allocations() {
        let mut snapshot = Snapshot {
            version: 1,
            directory: Directory::default(),
        };
        let segments = 100;
        for i in 0..segments {
            snapshot
                .directory
                .insert_segment(&i.to_string(), Vec::new());
        }
        let without_vectors = snapshot.estimated_heap_bytes();
        for i in 0..segments {
            snapshot
                .directory
                .insert_segment(&i.to_string(), vec![column(1.0, 0.0)]);
        }
        let segment_map_slots =
            11 * (size_of::<(String, Vec<u8>)>() + size_of::<(String, usize)>());
        assert!(snapshot.estimated_heap_bytes() >= without_vectors + segments * segment_map_slots);
    }

    #[test]
    fn eligibility_is_applied_before_the_global_limit() {
        let mut directory = Directory::default();
        directory.insert_segment("a", vec![column(1.0, 0.0)]);
        directory.insert_segment("b", vec![column(-1.0, 0.3)]);
        directory.insert_segment("c", vec![column(-1.0, 0.5)]);
        let (hits, _) = directory.lookup("emb", &[1.0, 0.0], 1.0, 1, |id| id != "a");
        assert_eq!(hits.len(), 1);
        assert_eq!(
            (hits[0].segment, hits[0].posting, hits[0].score),
            ("c", 0, 1.5)
        );
    }
    #[test]
    fn default_enablement_retains_explicit_rollback() {
        assert!(enabled_value(None));
        assert!(!maintenance_enabled_value(None));
        for value in ["1", "true", "on", " on "] {
            assert!(enabled_value(Some(value)));
            assert!(maintenance_enabled_value(Some(value)));
        }
        for value in ["0", "false", "off", "", "typo"] {
            assert!(!enabled_value(Some(value)));
            assert!(!maintenance_enabled_value(Some(value)));
        }
    }

    #[test]
    fn boundary_ties_keep_the_baseline_per_segment_cap() {
        let mut directory = Directory::default();
        let repeated = || Column {
            field: "emb".into(),
            dim: 2,
            centroids: vec![
                Centroid {
                    vector: vec![1.0, 0.0],
                    radius: 0.0,
                    unit_norm: true
                };
                5
            ],
        };
        directory.insert_segment("a", vec![repeated()]);
        directory.insert_segment("b", vec![repeated()]);
        let (hits, _) = directory.lookup("emb", &[1.0, 0.0], 1.0, 2, |_| true);
        assert_eq!(
            hits.iter()
                .map(|h| (h.segment, h.posting))
                .collect::<Vec<_>>(),
            vec![("a", 0), ("a", 1), ("b", 0), ("b", 1)]
        );
        let (hits, _) = Directory::lookup_many(
            &[(0, &directory), (1, &directory)],
            "emb",
            &[1.0, 0.0],
            1.0,
            2,
            |_, _| true,
        );
        assert_eq!(hits.len(), 8);
        assert!(hits.iter().all(|(_, hit)| hit.posting < 2));
    }

    #[test]
    fn validates_membership_postings_cells_and_radius_bounds() {
        let mut valid = Directory::default();
        valid.insert_segment("a", vec![column(1.0, 0.25)]);
        assert_eq!(valid.validate(), Ok(()));
        let corruptions: Vec<fn(&mut Directory)> = vec![
            |d| {
                d.fields
                    .get_mut("2:emb")
                    .unwrap()
                    .cells
                    .get_mut(&0)
                    .unwrap()
                    .radii
                    .clear()
            },
            |d| {
                d.segments
                    .get_mut("a")
                    .unwrap()
                    .counts
                    .insert("2:emb".into(), 2)
                    .map(|_| ())
                    .unwrap()
            },
            |d| {
                d.fields
                    .get_mut("2:emb")
                    .unwrap()
                    .cells
                    .get_mut(&0)
                    .unwrap()
                    .segments
                    .get_mut("a")
                    .unwrap()[0]
                    .posting = 1
            },
            |d| {
                d.fields
                    .get_mut("2:emb")
                    .unwrap()
                    .cells
                    .get_mut(&0)
                    .unwrap()
                    .segments
                    .get_mut("a")
                    .unwrap()[0]
                    .centroid
                    .vector
                    .pop()
                    .map(|_| ())
                    .unwrap()
            },
            |d| {
                d.fields
                    .get_mut("2:emb")
                    .unwrap()
                    .cells
                    .get_mut(&0)
                    .unwrap()
                    .segments
                    .get_mut("a")
                    .unwrap()[0]
                    .centroid
                    .vector[0] = -1.0
            },
            |d| {
                d.fields
                    .get_mut("2:emb")
                    .unwrap()
                    .cells
                    .get_mut(&0)
                    .unwrap()
                    .segments
                    .get_mut("a")
                    .unwrap()[0]
                    .centroid
                    .vector[0] = 2.0
            },
            |d| {
                d.fields
                    .get_mut("2:emb")
                    .unwrap()
                    .cells
                    .get_mut(&0)
                    .unwrap()
                    .segments
                    .get_mut("a")
                    .unwrap()[0]
                    .centroid
                    .radius = f32::NAN
            },
            |d| d.format += 1,
        ];
        for corrupt in corruptions {
            let mut broken = valid.clone();
            corrupt(&mut broken);
            assert!(broken.validate().is_err());
        }
    }

    #[test]
    fn round_trip_directory_matches_full_ranking_including_ties() {
        let mut directory = Directory::default();
        let mut all = Vec::new();
        for segment in 0..9 {
            let id = format!("segment-{segment}");
            let centroids: Vec<_> = (0..12)
                .map(|posting| {
                    let angle = ((segment * 7 + posting * 3) % 13) as f32 * 0.4;
                    let unit_norm = posting % 2 == 0;
                    let scale = if unit_norm { 1.0 } else { 2.0 };
                    Centroid {
                        vector: vec![angle.cos() * scale, angle.sin() * scale],
                        radius: (posting % 3) as f32 * 0.1,
                        unit_norm,
                    }
                })
                .collect();
            for (posting, centroid) in centroids.iter().enumerate() {
                all.push((id.clone(), posting as u32, centroid.clone()));
            }
            directory.insert_segment(
                &id,
                vec![Column {
                    field: "emb".into(),
                    dim: 2,
                    centroids,
                }],
            );
        }
        let bytes = serde_json::to_vec(&directory).unwrap();
        let directory: Directory = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(directory.validate(), Ok(()));
        for query in [
            vec![1.0, 0.0],
            vec![-0.1, 1.0],
            vec![-1.0, -0.01],
            vec![0.0, 0.0],
        ] {
            let mut unit = query.clone();
            normalize_in_place(&mut unit);
            for alpha in [0.0, 0.5, 1.0] {
                let mut full: Vec<_> = all
                    .iter()
                    .map(|(segment, posting, c)| Hit {
                        segment,
                        posting: *posting,
                        score: ((if c.unit_norm {
                            1.0 - dot(&unit, &c.vector).clamp(-1.0, 1.0)
                        } else {
                            cosine_distance(&query, &c.vector)
                        }) - alpha * c.radius)
                            .max(0.0),
                    })
                    .filter(|hit| hit.segment != "segment-3")
                    .collect();
                full.sort_unstable();
                for limit in [1, 3, 17, 200] {
                    let cutoff = full[limit.min(full.len()) - 1].score;
                    let mut per_segment = BTreeMap::<&str, usize>::new();
                    let expected: Vec<_> = full
                        .iter()
                        .copied()
                        .filter(|hit| {
                            let count = per_segment.entry(hit.segment).or_default();
                            *count += 1;
                            hit.score <= cutoff && *count <= limit
                        })
                        .collect();
                    let (actual, _) = directory.lookup("emb", &query, alpha, limit, |segment| {
                        segment != "segment-3"
                    });
                    assert_eq!(
                        actual, expected,
                        "query={query:?}, alpha={alpha}, limit={limit}"
                    );
                    let (sharded, _) = Directory::lookup_many(
                        &[(4, &directory)],
                        "emb",
                        &query,
                        alpha,
                        limit,
                        |_, segment| segment != "segment-3",
                    );
                    assert_eq!(
                        sharded.into_iter().map(|(_, hit)| hit).collect::<Vec<_>>(),
                        expected
                    );
                }
            }
        }
    }
    #[test]
    fn finite_coordinates_with_overflowing_cosine_norm_are_rejected() {
        for value in [f32::MAX, -f32::MAX] {
            let mut directory = Directory::default();
            directory.insert_segment(
                "overflow",
                vec![Column {
                    field: "emb".into(),
                    dim: 2,
                    centroids: vec![Centroid {
                        vector: vec![value, value],
                        radius: 0.0,
                        unit_norm: false,
                    }],
                }],
            );
            assert!(directory.validate().is_err());
        }
    }

    #[test]
    fn round_trip_bounds_are_conservative_at_float_boundaries() {
        for dim in [8, 33, 768] {
            let mut directory = Directory::default();
            let mut all = Vec::new();
            for segment in 0..6 {
                let id = format!("s{segment}");
                let centroids: Vec<_> = (0..17)
                    .map(|posting| {
                        let mut vector: Vec<_> = (0..dim)
                            .map(|axis| {
                                (((segment * 127 + posting * 31 + axis * 13) % 47) as f32 - 23.0)
                                    / 23.0
                            })
                            .collect();
                        normalize_in_place(&mut vector);
                        // Accepted normalization error is below the outward cell
                        // bound margin; JSON round trips must not shrink radii.
                        if posting % 3 == 0 {
                            for value in &mut vector {
                                *value *= 1.00004;
                            }
                        }
                        Centroid {
                            vector,
                            radius: f32::from_bits(0.01f32.to_bits() + posting as u32),
                            unit_norm: true,
                        }
                    })
                    .collect();
                for (posting, c) in centroids.iter().enumerate() {
                    all.push((id.clone(), posting as u32, c.clone()));
                }
                directory.insert_segment(
                    &id,
                    vec![Column {
                        field: "emb".into(),
                        dim,
                        centroids,
                    }],
                );
            }
            let directory: Directory =
                serde_json::from_slice(&serde_json::to_vec(&directory).unwrap()).unwrap();
            assert_eq!(directory.validate(), Ok(()));
            for sign in [-1.0, 1.0] {
                let mut query = vec![0.0; dim];
                query[0] = sign;
                let mut full: Vec<_> = all
                    .iter()
                    .map(|(id, posting, c)| Hit {
                        segment: id,
                        posting: *posting,
                        score: (1.0 - dot(&query, &c.vector).clamp(-1.0, 1.0) - c.radius).max(0.0),
                    })
                    .collect();
                full.sort_unstable();
                let limit = 5;
                let cutoff = full[limit - 1].score;
                let mut counts = BTreeMap::<&str, usize>::new();
                let expected: Vec<_> = full
                    .into_iter()
                    .filter(|hit| {
                        let count = counts.entry(hit.segment).or_default();
                        *count += 1;
                        hit.score <= cutoff && *count <= limit
                    })
                    .collect();
                assert_eq!(
                    directory.lookup("emb", &query, 1.0, limit, |_| true).0,
                    expected
                );
            }
        }
    }
}
