//! Property-based tests for route mask generation from real segment ID files
//! (sharding v2 P3-2).

use std::collections::HashSet;

use kosha_core::sharding::shard_for_document;
use kosha_core::split::{compute_route_masks, grow_targets_for_old_shard};
use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};
use kosha_segment::SegmentWriter;
use proptest::prelude::*;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn masks_partition_every_position_exactly_once(
        doc_ids in prop::collection::vec("[a-zA-Z0-9_-]{1,24}", 1..120),
        shards in 2u32..=16,
        dead_mask in prop::collection::vec(any::<bool>(), 1..120),
    ) {
        let doc_count = doc_ids.len() as u32;
        let existing_dead: HashSet<u32> = (0..doc_count)
            .filter(|&p| dead_mask.get(p as usize).copied().unwrap_or(false))
            .collect();
        let targets: Vec<u32> = (0..shards).collect();

        // Write a real segment and compute route masks from its on-disk ID files.
        let dir = std::env::temp_dir().join(format!("kosha-p3-2-prop-{}", uuid::Uuid::new_v4()));
        let seg_dir = dir.join("seg-000001");
        let mut writer = SegmentWriter::new(SegmentId("seg-000001".into()), seg_dir.clone());
        for id in &doc_ids {
            writer.add_document(
                DocumentId(id.clone()),
                vec![Field::text("title", id.clone())],
            );
        }
        let footer = writer.finalize(Bm25Params::default()).unwrap();
        prop_assert_eq!(footer.doc_count, doc_count);

        let masks = kosha_write::route_masks_for_segment_dir(
            &seg_dir,
            doc_count,
            Some(&existing_dead),
            &targets,
            shards,
        )
        .unwrap();
        let _ = std::fs::remove_dir_all(&dir);

        prop_assert_eq!(masks.len(), targets.len());

        // Every live position must be unmasked in EXACTLY ONE shard (matching
        // shard_for_document); every pre-existing tombstone must be masked in ALL.
        for (pos_usize, id) in doc_ids.iter().enumerate() {
            let pos = pos_usize as u32;
            let unmasked: Vec<u32> = targets
                .iter()
                .copied()
                .filter(|t| !masks[t].contains(pos))
                .collect();
            if existing_dead.contains(&pos) {
                prop_assert!(
                    unmasked.is_empty(),
                    "dead pos {} must be masked in every shard, got {:?}",
                    pos,
                    unmasked
                );
            } else {
                let expected = shard_for_document(id, shards);
                prop_assert_eq!(
                    unmasked,
                    vec![expected],
                    "live pos {} (id={:?}) must be unmasked only in shard {}",
                    pos,
                    id,
                    expected
                );
            }
        }
    }

    #[test]
    fn grow_masks_partition_old_shard_exactly_once(
        doc_ids in prop::collection::vec("[a-zA-Z0-9_-]{1,24}", 1..150),
        old_shards in 2u32..=8,
        extra in 1u32..=8,
    ) {
        let new_shards = old_shards + extra;
        // Partition documents by old shard, then grow each old shard into
        // `{old_shard} U (old_shards..new_shards)`.
        for old_s in 0..old_shards {
            let shard_docs: Vec<(String, u32)> = doc_ids
                .iter()
                .filter(|id| shard_for_document(id, old_shards) == old_s)
                .enumerate()
                .map(|(p, id)| (id.clone(), p as u32))
                .collect();
            let doc_count = shard_docs.len() as u32;
            let targets = grow_targets_for_old_shard(old_s, old_shards, new_shards);
            let masks = compute_route_masks(
                shard_docs.iter().map(|(id, p)| (id.as_str(), *p)),
                doc_count,
                None,
                &targets,
                new_shards,
            );
            for (id, pos) in &shard_docs {
                let unmasked: Vec<u32> = targets
                    .iter()
                    .copied()
                    .filter(|t| !masks[t].contains(*pos))
                    .collect();
                let dest = shard_for_document(id, new_shards);
                prop_assert_eq!(unmasked, vec![dest]);
            }
        }
    }
}
