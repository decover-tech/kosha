//! Namespace sharding (#207): a namespace created with a fixed shard count
//! `N > 1` keeps no segments of its own. Every document is routed by id to
//! one of `N` shard namespaces, each an ordinary namespace with its own
//! manifest, segment set, WAL checkpoint and compaction — so flush,
//! publish, S3 sync, compaction and manifest following need no special
//! case. Reads scatter over the shards and gather into one result.
//!
//! Layout, on disk, in S3 and in the control store:
//!
//! ```text
//! {root}                 manifest with `shards: Some(N)`, no segments
//! {root}/_shard-0000     shard 0's manifest and segments
//! ...
//! {root}/_shard-{N-1}
//! ```
//!
//! Shard namespaces nest under the root's prefix, so a shard segment's
//! path relative to the root is `_shard-XXXX/{segment_id}`. That is what
//! lets [`merge_shard_manifests`] present all shards as one manifest whose
//! entries use those relative ids: every reader resolves a segment as
//! `{data_dir or S3 prefix}/{namespace}/{segment_id}`, so the merged view
//! reads exactly the files the shard wrote, and the searcher scores the
//! union with namespace-wide BM25 statistics, one top-K, one `search_after`
//! order and one capped total-hit count — the same result as one shard
//! holding the same documents.
//!
//! A user namespace name cannot contain `/` (the server rejects it), so a
//! shard namespace can never collide with one a client names.

use std::collections::HashMap;
use std::sync::Arc;

use crate::{Manifest, ManifestEntry, NamespaceId, SegmentId};

/// Largest shard count a namespace can be created with.
pub const MAX_SHARDS: u32 = 256;

/// Path component a shard namespace adds under its root.
const SHARD_COMPONENT_PREFIX: &str = "_shard-";

/// The `/`-joined name component of shard `index`, e.g. `_shard-0003`.
pub fn shard_component(index: u32) -> String {
    format!("{SHARD_COMPONENT_PREFIX}{index:04}")
}

/// The namespace holding shard `index` of `root`.
pub fn shard_namespace(root: &NamespaceId, index: u32) -> NamespaceId {
    NamespaceId(format!("{}/{}", root.0, shard_component(index)))
}

/// Every shard namespace of `root`, in shard order.
pub fn shard_namespaces(root: &NamespaceId, shards: u32) -> Vec<NamespaceId> {
    (0..shards).map(|i| shard_namespace(root, i)).collect()
}

/// True for internal shard/split/reshard component names reserved by sharding
/// v2 (P1-6) so user namespaces and branches cannot collide with them.
pub fn is_shard_internal_name(component: &str) -> bool {
    matches!(component, "_shard" | "_split" | "_reshard")
        || component.starts_with("_shard-")
        || component.starts_with("_shard_")
        || component.starts_with("_split-")
        || component.starts_with("_split_")
        || component.starts_with("_reshard-")
        || component.starts_with("_reshard_")
}

/// `Some(index)` when `ns` is a shard namespace (`.../_shard-XXXX`).
pub fn shard_index_of(ns: &NamespaceId) -> Option<u32> {
    let (_, last) = ns.0.rsplit_once('/')?;
    parse_component(last)
}

fn parse_component(component: &str) -> Option<u32> {
    let digits = component.strip_prefix(SHARD_COMPONENT_PREFIX)?;
    (digits.len() == 4 && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse().ok())
        .flatten()
}

/// 64-bit FNV-1a. Fixed here rather than borrowed from `std` because
/// routing must never change across Rust releases, platforms or restarts:
/// a document's shard is where its earlier versions live.
fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Jump consistent hash (Lamping & Veach, 2014). Growing the bucket count
/// from `n` to `n + 1` moves only ~1/(n+1) of the keys, which keeps a later
/// manual reshard cheap.
fn jump_consistent_hash(mut key: u64, buckets: u32) -> u32 {
    let mut b: i64 = -1;
    let mut j: i64 = 0;
    while j < i64::from(buckets) {
        b = j;
        key = key.wrapping_mul(2_862_933_555_777_941_757).wrapping_add(1);
        j = ((b + 1) as f64 * ((1u64 << 31) as f64 / ((key >> 33) + 1) as f64)) as i64;
    }
    b as u32
}

/// The shard document `doc_id` lives in, for a namespace of `shards`
/// shards. Stable: depends only on the id bytes and the shard count.
pub fn shard_for_document(doc_id: &str, shards: u32) -> u32 {
    if shards <= 1 {
        return 0;
    }
    jump_consistent_hash(fnv1a64(doc_id.as_bytes()), shards)
}

/// The merged-view id of shard `index`'s segment `segment`.
pub fn merged_segment_id(index: u32, segment: &SegmentId) -> SegmentId {
    SegmentId(format!("{}/{}", shard_component(index), segment.0))
}

/// Inverse of [`merged_segment_id`].
pub fn split_merged_segment_id(segment: &SegmentId) -> Option<(u32, SegmentId)> {
    let (component, rest) = segment.0.split_once('/')?;
    Some((parse_component(component)?, SegmentId(rest.to_string())))
}

/// One read-only manifest over every shard of `root` (see the module
/// docs). `shards[i]` is shard `i`'s current manifest, `None` when that
/// shard has never been written. The merged version is the root's version
/// plus every shard's: it moves whenever any of them publishes, which is
/// what the version-keyed caches (hydration verdicts, result cache) need.
pub fn merge_shard_manifests(root: &Manifest, shards: &[Option<Arc<Manifest>>]) -> Manifest {
    merge_shard_manifests_for(None, root, shards)
}

/// Like [`merge_shard_manifests`], aware of `root_ns` so shared/inherited
/// segments referenced by multiple shards (after split, grow, or branching,
/// sharding v2 P3-1) are listed **once** by their physical `(home, segment_id)`
/// and their merged tombstone set is the **intersection** of the listing
/// shards' tombstones (a position is alive in the merged view iff it is alive
/// in at least one listing shard).
pub fn merge_shard_manifests_for(
    root_ns: Option<&NamespaceId>,
    root: &Manifest,
    shards: &[Option<Arc<Manifest>>],
) -> Manifest {
    use std::collections::HashSet;

    struct SharedEntry {
        merged_id: SegmentId,
        doc_count: u32,
        size_bytes: Option<u64>,
        time_bounds: Option<[i64; 2]>,
        inverted_prefix_index: bool,
        key_bounds: Option<Vec<crate::KeyColumnBounds>>,
        external_home: Option<NamespaceId>,
        footer: Option<Arc<crate::Footer>>,
        footer_crc32: Option<u32>,
        listing_count: usize,
        /// `None` means at least one listing shard has zero tombstones for
        /// this segment, so the intersection is guaranteed empty.
        tombstones: Option<Arc<roaring::RoaringBitmap>>,
        /// Retained only when `listing_count == 1` (single unshared owner).
        single_deletion_vector: Option<crate::deletes::DeletionVector>,
    }

    let segment_count = shards.iter().flatten().map(|m| m.segments.len()).sum();
    let mut merged = Manifest {
        version: root.version,
        segments: Vec::with_capacity(segment_count),
        segment_footers: HashMap::new(),
        footer_crc32: HashMap::new(),
        wal_checkpoint: 0,
        wal_origin: None,
        tombstones: HashMap::new(),
        deletion_vectors: HashMap::new(),
        deletion_snapshot: None,
        schema: root.schema.clone(),
        shards: root.shards,
        retired: Default::default(),
        branch: None,
        min_reader_version: root.min_reader_version,
        shard_manifest_versions: HashMap::new(),
        ..Default::default()
    };

    let mut order: Vec<(String, SegmentId)> = Vec::with_capacity(segment_count);
    let mut by_physical: HashMap<(String, SegmentId), SharedEntry> =
        HashMap::with_capacity(segment_count);

    for (index, shard) in shards.iter().enumerate() {
        let Some(shard) = shard else { continue };
        let index = index as u32;
        merged.version += shard.version;
        merged.shard_manifest_versions.insert(index, shard.version);
        if let Some(v) = shard.min_reader_version {
            merged.min_reader_version = Some(merged.min_reader_version.map_or(v, |cur| cur.max(v)));
        }

        let shard_ns = root_ns.map(|r| shard_namespace(r, index));
        for entry in &shard.segments {
            let explicit_home = shard
                .branch
                .as_ref()
                .and_then(|b| b.segment_homes.get(&entry.segment_id));

            let physical_home = match explicit_home {
                Some(home) => home.0.clone(),
                None => shard_ns
                    .as_ref()
                    .map_or_else(|| shard_component(index), |ns| ns.0.clone()),
            };
            let physical_key = (physical_home, entry.segment_id.clone());

            let (merged_id, external_home) = match explicit_home {
                Some(home) => {
                    // If the inherited segment actually lives under one of
                    // `root_ns`'s own shards (e.g. after grow N -> N'), keep
                    // its canonical `_shard-XXXX/{id}` merged id so both the
                    // home shard and new inheriting shards map identically.
                    let own_shard_owner = root_ns.and_then(|r| {
                        let owner_idx = shard_index_of(home)?;
                        (shard_namespace(r, owner_idx) == *home).then_some(owner_idx)
                    });
                    match own_shard_owner {
                        Some(owner_idx) => (merged_segment_id(owner_idx, &entry.segment_id), None),
                        None => (entry.segment_id.clone(), Some(home.clone())),
                    }
                }
                None => (merged_segment_id(index, &entry.segment_id), None),
            };
            // A shard's pending segments (see `crate::reindex`) under the
            // ids the merged view lists them by.
            for (field, ids) in &shard.reindex_pending {
                if ids.contains(&entry.segment_id) {
                    merged
                        .reindex_pending
                        .entry(field.clone())
                        .or_default()
                        .insert(merged_id.clone());
                }
            }

            let shard_bm = shard.tombstone_bitmap(&entry.segment_id);
            let shard_footer = shard.segment_footers.get(&entry.segment_id).cloned();
            let shard_crc = shard.footer_crc32.get(&entry.segment_id).copied();
            let shard_dv = shard.deletion_vectors.get(&entry.segment_id).cloned();

            match by_physical.get_mut(&physical_key) {
                None => {
                    order.push(physical_key.clone());
                    by_physical.insert(
                        physical_key,
                        SharedEntry {
                            merged_id,
                            doc_count: entry.doc_count,
                            size_bytes: entry.size_bytes,
                            time_bounds: entry.time_bounds,
                            inverted_prefix_index: entry.inverted_prefix_index,
                            key_bounds: entry.key_bounds.clone(),
                            external_home,
                            footer: shard_footer,
                            footer_crc32: shard_crc,
                            listing_count: 1,
                            tombstones: shard_bm,
                            single_deletion_vector: shard_dv,
                        },
                    );
                }
                Some(existing) => {
                    existing.listing_count += 1;
                    existing.single_deletion_vector = None;
                    if existing.footer.is_none() {
                        existing.footer = shard_footer;
                    }
                    if existing.footer_crc32.is_none() {
                        existing.footer_crc32 = shard_crc;
                    }
                    if existing.size_bytes.is_none() {
                        existing.size_bytes = entry.size_bytes;
                    }
                    if existing.time_bounds.is_none() {
                        existing.time_bounds = entry.time_bounds;
                    }
                    existing.inverted_prefix_index |= entry.inverted_prefix_index;
                    if existing.key_bounds.is_none() {
                        existing.key_bounds = entry.key_bounds.clone();
                    }
                    // Intersect tombstones: a doc is dead in the merged view
                    // iff it is dead in EVERY shard that lists this segment.
                    existing.tombstones = match (existing.tombstones.take(), shard_bm) {
                        (Some(acc), Some(next)) => {
                            let intersected = acc.as_ref() & next.as_ref();
                            (!intersected.is_empty()).then(|| Arc::new(intersected))
                        }
                        _ => None,
                    };
                }
            }
        }
    }

    let mut segment_homes: HashMap<SegmentId, NamespaceId> = HashMap::new();
    for key in order {
        let Some(item) = by_physical.remove(&key) else {
            continue;
        };
        merged.segments.push(ManifestEntry {
            segment_id: item.merged_id.clone(),
            doc_count: item.doc_count,
            size_bytes: item.size_bytes,
            time_bounds: item.time_bounds,
            inverted_prefix_index: item.inverted_prefix_index,
            key_bounds: item.key_bounds,
            // Placement (arrival / level) only steers a shard's own
            // compaction; this merged view is read-only.
            arrival: None,
            level: None,
            row_ids: None,
        });
        if let Some(home) = item.external_home {
            segment_homes.insert(item.merged_id.clone(), home);
        }
        if let Some(footer) = item.footer {
            merged
                .segment_footers
                .insert(item.merged_id.clone(), footer);
        }
        if let Some(crc) = item.footer_crc32 {
            merged.footer_crc32.insert(item.merged_id.clone(), crc);
        }
        if let Some(bm) = item.tombstones {
            if !bm.is_empty() {
                let set: HashSet<u32> = bm.iter().collect();
                merged.tombstone_bitmaps.insert(item.merged_id.clone(), bm);
                merged.tombstones.insert(item.merged_id.clone(), set);
            }
        }
        if item.listing_count == 1 {
            if let Some(dv) = item.single_deletion_vector {
                merged.deletion_vectors.insert(item.merged_id, dv);
            }
        }
    }
    if !segment_homes.is_empty() {
        let parent = root
            .branch
            .as_ref()
            .map(|b| b.parent.clone())
            .or_else(|| root_ns.cloned())
            .unwrap_or_else(|| NamespaceId(String::new()));
        let parent_version = root
            .branch
            .as_ref()
            .map(|b| b.parent_version)
            .unwrap_or(root.version);
        merged.branch = Some(crate::branch::BranchInfo {
            parent,
            parent_version,
            segment_homes,
        });
    }
    merged
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routing_is_stable_and_spreads_documents() {
        // Pinned values: changing the hash would strand every existing
        // document in a shard its id no longer routes to.
        assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
        let pinned: Vec<u32> = ["doc-0", "doc-1", "doc-2", "doc-3", "doc-4"]
            .iter()
            .map(|id| shard_for_document(id, 8))
            .collect();
        assert_eq!(pinned, vec![0, 6, 4, 2, 2]);
        let mut counts = [0usize; 8];
        for i in 0..8000 {
            let shard = shard_for_document(&format!("doc-{i}"), 8);
            assert!(shard < 8);
            counts[shard as usize] += 1;
        }
        for count in counts {
            assert!((700..1300).contains(&count), "unbalanced: {counts:?}");
        }
        assert_eq!(shard_for_document("anything", 1), 0);
        assert_eq!(shard_for_document("anything", 0), 0);
    }

    #[test]
    fn jump_hash_moves_few_keys_when_growing() {
        let moved = (0..10_000)
            .filter(|i| {
                let id = format!("k{i}");
                shard_for_document(&id, 4) != shard_for_document(&id, 5)
            })
            .count();
        // Ideal is 1/5 of the keys.
        assert!((1500..2500).contains(&moved), "moved {moved}");
    }

    #[test]
    fn shard_names_round_trip() {
        let root = NamespaceId("acme/docs".into());
        let shard = shard_namespace(&root, 3);
        assert_eq!(shard.0, "acme/docs/_shard-0003");
        assert_eq!(shard_index_of(&shard), Some(3));
        assert_eq!(shard_index_of(&root), None);
        assert_eq!(shard_index_of(&NamespaceId("x/_shard-12".into())), None);
        let seg = SegmentId("acme_docs-abc-000001".into());
        let merged = merged_segment_id(3, &seg);
        assert_eq!(merged.0, "_shard-0003/acme_docs-abc-000001");
        assert_eq!(split_merged_segment_id(&merged), Some((3, seg.clone())));
        assert_eq!(split_merged_segment_id(&seg), None);
    }

    #[test]
    fn merge_rekeys_everything_and_sums_versions() {
        let root = Manifest {
            version: 1,
            segments: vec![],
            segment_footers: Default::default(),
            footer_crc32: Default::default(),
            wal_checkpoint: 0,
            wal_origin: None,
            tombstones: Default::default(),
            deletion_vectors: Default::default(),
            deletion_snapshot: None,
            schema: None,
            shards: Some(2),
            retired: Default::default(),
            branch: None,
            ..Default::default()
        };
        let mut shard = root.clone();
        shard.shards = None;
        shard.version = 5;
        shard.segments = vec![ManifestEntry {
            segment_id: SegmentId("s".into()),
            doc_count: 3,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        }];
        shard
            .tombstones
            .insert(SegmentId("s".into()), [1u32].into_iter().collect());
        shard.footer_crc32.insert(SegmentId("s".into()), 9);
        let merged = merge_shard_manifests(&root, &[None, Some(Arc::new(shard))]);
        assert_eq!(merged.version, 6);
        assert_eq!(merged.shards, Some(2));
        assert_eq!(merged.segments.len(), 1);
        let id = SegmentId("_shard-0001/s".into());
        assert_eq!(merged.segments[0].segment_id, id);
        assert!(merged.tombstones[&id].contains(&1));
        assert_eq!(merged.footer_crc32[&id], 9);
    }

    #[test]
    fn shared_segment_listed_once() {
        let root_ns = NamespaceId("acme/big".into());
        let root = Manifest {
            version: 2,
            shards: Some(4),
            ..Default::default()
        };
        let shared_seg = SegmentId("seg-shared-000001".into());
        let mut shards: Vec<Option<Arc<Manifest>>> = Vec::new();
        for i in 0..4u32 {
            let mut m = Manifest {
                version: 1,
                segments: vec![ManifestEntry {
                    segment_id: shared_seg.clone(),
                    doc_count: 100,
                    size_bytes: None,
                    time_bounds: None,
                    inverted_prefix_index: false,
                    key_bounds: None,
                    arrival: None,
                    level: None,
                    row_ids: None,
                }],
                branch: Some(crate::branch::BranchInfo {
                    parent: root_ns.clone(),
                    parent_version: 1,
                    segment_homes: HashMap::from([(shared_seg.clone(), root_ns.clone())]),
                }),
                ..Default::default()
            };
            // Each shard owns positions where pos % 4 == i; masks out the rest.
            let mask: std::collections::HashSet<u32> = (0..100).filter(|p| p % 4 != i).collect();
            m.tombstones.insert(shared_seg.clone(), mask);
            m.rebuild_tombstone_bitmaps();
            shards.push(Some(Arc::new(m)));
        }

        let merged = merge_shard_manifests_for(Some(&root_ns), &root, &shards);
        assert_eq!(
            merged.segments.len(),
            1,
            "shared segment must be listed exactly once"
        );
        assert_eq!(merged.segments[0].segment_id, shared_seg);
        assert_eq!(
            merged.segment_home(&root_ns, &shared_seg),
            &root_ns,
            "shared segment resolves to its original home prefix"
        );
        assert!(
            merged.tombstones.is_empty() && merged.tombstone_bitmaps.is_empty(),
            "partitioned route masks intersect to empty tombstones"
        );

        // Also test grow case: shard 0 owns seg-s0 natively, shard 4 inherits
        // seg-s0 via segment_homes = root/_shard-0000 -> listed once under _shard-0000/seg-s0.
        let seg_s0 = SegmentId("seg-s0".into());
        let shard0_ns = shard_namespace(&root_ns, 0);
        let mut s0 = Manifest {
            version: 3,
            segments: vec![ManifestEntry {
                segment_id: seg_s0.clone(),
                doc_count: 10,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
                key_bounds: None,
                arrival: None,
                level: None,
                row_ids: None,
            }],
            ..Default::default()
        };
        s0.tombstones
            .insert(seg_s0.clone(), [5, 6, 7, 8, 9].into_iter().collect());
        s0.rebuild_tombstone_bitmaps();
        let mut s4 = Manifest {
            version: 1,
            segments: vec![ManifestEntry {
                segment_id: seg_s0.clone(),
                doc_count: 10,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
                key_bounds: None,
                arrival: None,
                level: None,
                row_ids: None,
            }],
            branch: Some(crate::branch::BranchInfo {
                parent: shard0_ns.clone(),
                parent_version: 2,
                segment_homes: HashMap::from([(seg_s0.clone(), shard0_ns.clone())]),
            }),
            ..Default::default()
        };
        s4.tombstones
            .insert(seg_s0.clone(), [0, 1, 2, 3, 4, 9].into_iter().collect());
        s4.rebuild_tombstone_bitmaps();
        let grow_root = Manifest {
            version: 3,
            shards: Some(5),
            ..Default::default()
        };
        let grow_merged = merge_shard_manifests_for(
            Some(&root_ns),
            &grow_root,
            &[Some(Arc::new(s0)), None, None, None, Some(Arc::new(s4))],
        );
        assert_eq!(grow_merged.segments.len(), 1);
        let expected_id = merged_segment_id(0, &seg_s0);
        assert_eq!(grow_merged.segments[0].segment_id, expected_id);
        assert_eq!(
            grow_merged.tombstones.get(&expected_id),
            Some(&[9u32].into_iter().collect())
        );
    }

    #[test]
    fn merged_alive_is_union_of_shard_alive() {
        let root_ns = NamespaceId("acme/corpus".into());
        let root = Manifest {
            version: 1,
            shards: Some(3),
            ..Default::default()
        };
        let seg = SegmentId("shared-seg".into());
        // Positions 0..12:
        //   - doc 2 and doc 7 were already deleted before split (dead in ALL shards)
        //   - doc 5 was deleted in shard 2 after split (already masked in shards 0 & 1 -> now dead in ALL shards)
        //   - all other positions live in exactly one shard.
        let mut shards = Vec::new();
        for s in 0..3u32 {
            let mut m = Manifest {
                version: 1,
                segments: vec![ManifestEntry {
                    segment_id: seg.clone(),
                    doc_count: 12,
                    size_bytes: None,
                    time_bounds: None,
                    inverted_prefix_index: false,
                    key_bounds: None,
                    arrival: None,
                    level: None,
                    row_ids: None,
                }],
                branch: Some(crate::branch::BranchInfo {
                    parent: root_ns.clone(),
                    parent_version: 1,
                    segment_homes: HashMap::from([(seg.clone(), root_ns.clone())]),
                }),
                ..Default::default()
            };
            let mut dead: std::collections::HashSet<u32> = (0..12).filter(|p| p % 3 != s).collect();
            dead.extend([2, 7, 5]);
            m.tombstones.insert(seg.clone(), dead);
            m.rebuild_tombstone_bitmaps();
            shards.push(Some(Arc::new(m)));
        }

        let merged = merge_shard_manifests_for(Some(&root_ns), &root, &shards);
        let merged_dead = merged.tombstones.get(&seg).expect("merged tombstones");
        let merged_alive: std::collections::BTreeSet<u32> =
            (0..12).filter(|p| !merged_dead.contains(p)).collect();
        // Union of each shard's alive set.
        let mut expected_alive = std::collections::BTreeSet::new();
        for shard in shards.iter().flatten() {
            let dead = shard.tombstones.get(&seg).unwrap();
            for p in 0..12 {
                if !dead.contains(&p) {
                    expected_alive.insert(p);
                }
            }
        }
        assert_eq!(merged_alive, expected_alive);
        assert_eq!(
            merged_dead,
            &[2u32, 5, 7].into_iter().collect(),
            "merged dead must be exact intersection"
        );
        assert_eq!(
            merged.tombstone_bitmaps.get(&seg).map(|bm| bm.len()),
            Some(3)
        );
    }

    #[test]
    fn merge_shard_manifests_preserves_size_bytes() {
        let root_ns = NamespaceId("acme/docs".into());
        let root = Manifest {
            version: 1,
            shards: Some(2),
            ..Default::default()
        };
        let s0 = Arc::new(Manifest {
            version: 2,
            segments: vec![
                ManifestEntry::new(SegmentId("seg-a".into()), 10).with_size_bytes(Some(4_096))
            ],
            ..Default::default()
        });
        let s1 = Arc::new(Manifest {
            version: 3,
            segments: vec![
                ManifestEntry::new(SegmentId("seg-b".into()), 20).with_size_bytes(Some(8_192))
            ],
            ..Default::default()
        });
        let merged = merge_shard_manifests_for(Some(&root_ns), &root, &[Some(s0), Some(s1)]);
        let sizes: Vec<Option<u64>> = merged.segments.iter().map(|e| e.size_bytes).collect();
        assert_eq!(sizes, vec![Some(4_096), Some(8_192)]);
    }
}
