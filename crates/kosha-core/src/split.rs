//! Online namespace split and shard-count growth mask computation
//! (sharding v2 P3-2 / P4-1).
//!
//! Splitting an unsharded namespace (or growing `N -> N'`) turns existing
//! immutable segments into shared segments referenced by the destination
//! shards via [`crate::branch::BranchInfo::segment_homes`]. Each destination
//! shard receives an ordinary deletion bitmap masking out every document
//! position that does not route to that shard under
//! [`crate::sharding::shard_for_document`], plus any positions that were
//! already tombstoned in the source segment.

use std::collections::{HashMap, HashSet};

pub use roaring::RoaringBitmap;

use crate::sharding::shard_for_document;

/// Compute per-target-shard deletion masks for a single segment.
///
/// - `doc_ids`: `(doc_id, position)` pairs read from the segment's ID index
///   (`kosha_segment::segment_doc_ids`).
/// - `doc_count`: total number of document positions `0..doc_count` in the
///   segment.
/// - `existing_tombstones`: positions already dead in the source manifest
///   (masked in every target shard).
/// - `targets`: destination shard indices that may own documents from this
///   segment (e.g. `0..N` for split, or `[old_shard] ∪ (N..N')` for grow).
/// - `new_shard_count`: target shard count `N` (or `N'`).
///
/// For each `target` in `targets`, returns the [`RoaringBitmap`] of positions
/// in `0..doc_count` that are **deleted** (masked out) for `target`. Every
/// live position whose document ID routes to a shard in `targets` is unmasked
/// in **exactly one** target shard and masked in every other target shard.
/// Every already-tombstoned position is masked in every target shard.
pub fn compute_route_masks<I, S>(
    doc_ids: I,
    doc_count: u32,
    existing_tombstones: Option<&HashSet<u32>>,
    targets: &[u32],
    new_shard_count: u32,
) -> HashMap<u32, RoaringBitmap>
where
    I: IntoIterator<Item = (S, u32)>,
    S: AsRef<str>,
{
    let target_set: HashSet<u32> = targets.iter().copied().collect();
    let mut live_by_target: HashMap<u32, RoaringBitmap> = target_set
        .iter()
        .map(|&t| (t, RoaringBitmap::new()))
        .collect();

    for (doc_id, pos) in doc_ids {
        if pos >= doc_count {
            continue;
        }
        if existing_tombstones.is_some_and(|dead| dead.contains(&pos)) {
            continue;
        }
        let dest = shard_for_document(doc_id.as_ref(), new_shard_count);
        if let Some(bm) = live_by_target.get_mut(&dest) {
            bm.insert(pos);
        }
    }

    let mut full = RoaringBitmap::new();
    if doc_count > 0 {
        full.insert_range(0..doc_count);
    }

    let mut masks = HashMap::with_capacity(live_by_target.len());
    for (target, live) in live_by_target {
        let mask = &full - &live;
        masks.insert(target, mask);
    }
    masks
}

/// Destination shard indices that an old shard `old_shard` (out of `old_shards`)
/// can send documents to when growing to `new_shards` (`new_shards > old_shards`).
///
/// By jump consistent hashing, keys from `old_shard` either stay in `old_shard`
/// or move strictly to one of the newly added shards `old_shards..new_shards`.
pub fn grow_targets_for_old_shard(old_shard: u32, old_shards: u32, new_shards: u32) -> Vec<u32> {
    debug_assert!(old_shard < old_shards && new_shards > old_shards);
    let mut targets = Vec::with_capacity(1 + (new_shards - old_shards) as usize);
    targets.push(old_shard);
    targets.extend(old_shards..new_shards);
    targets
}

/// True when `mask` leaves at least one live document in a segment of
/// `doc_count` documents.
pub fn has_live_docs(mask: &RoaringBitmap, doc_count: u32) -> bool {
    mask.len() < u64::from(doc_count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_masks_partition_live_positions_and_preserve_tombstones() {
        let doc_count = 64u32;
        let docs: Vec<(String, u32)> = (0..doc_count).map(|p| (format!("doc-{p}"), p)).collect();
        let existing_dead: HashSet<u32> = [3, 17, 42, 63].into_iter().collect();
        let targets: Vec<u32> = (0..4).collect();

        let masks = compute_route_masks(
            docs.iter().map(|(id, p)| (id.as_str(), *p)),
            doc_count,
            Some(&existing_dead),
            &targets,
            4,
        );
        assert_eq!(masks.len(), 4);

        for pos in 0..doc_count {
            let owners: Vec<u32> = targets
                .iter()
                .copied()
                .filter(|t| !masks[t].contains(pos))
                .collect();
            if existing_dead.contains(&pos) {
                assert!(
                    owners.is_empty(),
                    "pre-existing tombstone pos {pos} must be masked in every shard, alive in {owners:?}"
                );
            } else {
                let expected = shard_for_document(&format!("doc-{pos}"), 4);
                assert_eq!(
                    owners,
                    vec![expected],
                    "live pos {pos} must be unmasked in exactly shard {expected}"
                );
            }
        }
    }

    #[test]
    fn grow_targets_preserve_jump_hash_invariant() {
        // Every key in old shard 1 (out of 4) must map into {1, 4, 5, 6, 7} when grown to 8.
        let targets = grow_targets_for_old_shard(1, 4, 8);
        assert_eq!(targets, vec![1, 4, 5, 6, 7]);
        let docs: Vec<(String, u32)> = (0..500)
            .map(|i| format!("key-{i}"))
            .filter(|id| shard_for_document(id, 4) == 1)
            .enumerate()
            .map(|(pos, id)| (id, pos as u32))
            .collect();
        let doc_count = docs.len() as u32;
        let masks = compute_route_masks(
            docs.iter().map(|(id, p)| (id.as_str(), *p)),
            doc_count,
            None,
            &targets,
            8,
        );
        for (id, pos) in &docs {
            let unmasked: Vec<u32> = targets
                .iter()
                .copied()
                .filter(|t| !masks[t].contains(*pos))
                .collect();
            assert_eq!(unmasked, vec![shard_for_document(id, 8)]);
        }
    }
}
