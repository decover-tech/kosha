//! Physical order of cosine postings. The offsets table retains the original
//! slot numbers, including the order used to break ties during probe planning.
use kosha_vector_spfresh::{l2_squared, PostingSnapshot};
use std::sync::OnceLock;

#[cfg(test)]
thread_local! {
    pub(super) static TEST_PACKING: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

pub(super) fn enabled() -> bool {
    #[cfg(test)]
    if let Some(value) = TEST_PACKING.get() {
        return value;
    }
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        let value = std::env::var("KOSHA_VECTOR_PACKING").unwrap_or_default();
        match value.trim().to_ascii_lowercase().as_str() {
            "" | "off" => false,
            "semantic" => true,
            other => {
                eprintln!("WARN: unknown KOSHA_VECTOR_PACKING={other}, using off");
                false
            }
        }
    })
}

/// Recursively bisect along the line from an anchor to its farthest
/// neighbour. For unit centroids squared L2 and cosine induce the same
/// ordering. Median splits bound work to O(dim * n log n) even for skewed
/// data. Only slot numbers and their projections move, never vector data.
pub(super) fn order(postings: &[PostingSnapshot]) -> Vec<usize> {
    let mut slots: Vec<_> = (0..postings.len()).collect();
    let mut scores = vec![0.0; slots.len()];
    bisect(postings, &mut slots, &mut scores);
    slots
}

fn bisect(postings: &[PostingSnapshot], slots: &mut [usize], scores: &mut [f32]) {
    if slots.len() <= 2 {
        slots.sort_unstable();
        return;
    }
    // Pick by logical slot so the selection algorithm's partition order
    // cannot affect the next split.
    let first = *slots.iter().min().unwrap();
    let a = &postings[first].centroid;
    let mut far = first;
    scores[first] = 0.0;
    for &i in slots.iter() {
        scores[i] = l2_squared(a, &postings[i].centroid);
        if scores[i] > scores[far] || (scores[i] == scores[far] && i < far) {
            far = i;
        }
    }
    if scores[far] == 0.0 {
        slots.sort_unstable();
        return;
    }
    let b = &postings[far].centroid;
    for &i in slots.iter() {
        // Difference of squared distances is affine in the projection.
        scores[i] -= l2_squared(b, &postings[i].centroid);
    }
    let mid = slots.len() / 2;
    slots.select_nth_unstable_by(mid, |&i, &j| {
        scores[i].total_cmp(&scores[j]).then(i.cmp(&j))
    });
    let (left, right) = slots.split_at_mut(mid);
    bisect(postings, left, scores);
    bisect(postings, right, scores);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::*;

    fn interleaved(n: usize, dim: usize, entries: usize) -> Vec<PostingSnapshot> {
        (0..n)
            .map(|i| {
                let mut centroid = vec![0.0; dim];
                centroid[i % 2] = 1.0;
                PostingSnapshot {
                    entries: (0..entries)
                        .map(|j| ((i * entries + j) as u32, centroid.clone()))
                        .collect(),
                    centroid,
                    radius: 0.0,
                }
            })
            .collect()
    }

    fn encode(
        postings: &[PostingSnapshot],
        version: u32,
        pack: bool,
    ) -> (Vec<u8>, Vec<VectorPostingIndex>) {
        let dim = postings[0].centroid.len() as u32;
        let mut bytes = Vec::new();
        let (len, offsets) = write_vector_index_v2(
            dim,
            postings,
            version,
            DistanceMetric::Cosine,
            pack,
            &mut bytes,
        )
        .unwrap();
        assert_eq!(len, bytes.len());
        (bytes, parse_vector_offsets(&offsets, dim, version).unwrap())
    }

    #[test]
    fn packed_slots_keep_metadata_and_payload_for_all_unit_formats() {
        let mut postings = interleaved(11, 16, 3);
        for (i, p) in postings.iter_mut().enumerate() {
            p.entries.truncate(1 + i % 3);
        }
        for version in [
            UNIT_NORM_VECTOR_INDEX_VERSION,
            RADIUS_AWARE_VECTOR_INDEX_VERSION,
            I8_VECTOR_INDEX_VERSION,
            RABITQ_VECTOR_INDEX_VERSION,
            F16_VECTOR_INDEX_VERSION,
            QUANTILE_VECTOR_INDEX_VERSION,
            I8_QUANTILE_VECTOR_INDEX_VERSION,
            RABITQ_QUANTILE_VECTOR_INDEX_VERSION,
            F16_QUANTILE_VECTOR_INDEX_VERSION,
        ] {
            let (before, old) = encode(&postings, version, false);
            let (after, new) = encode(&postings, version, true);
            assert_ne!(before, after);
            assert_eq!(before.len(), after.len());
            assert_eq!(new.len(), postings.len());
            let range =
                |p: &VectorPostingIndex| p.offset as usize..p.offset as usize + p.length as usize;
            for (a, b) in old.iter().zip(&new) {
                assert_eq!(a.centroid, b.centroid);
                assert_eq!(a.radius, b.radius);
                assert_eq!(a.radius_quantiles, b.radius_quantiles);
                assert_eq!(before[range(a)], after[range(b)]);
            }
        }
    }

    #[test]
    fn localized_probes_merge_with_the_default_gap_and_cap() {
        // Each skipped 128 x 256-d f32 posting exceeds the 64 KiB gap.
        let postings = interleaved(16, 256, 128);
        let reads = |pack| {
            let (_, index) = encode(&postings, RADIUS_AWARE_VECTOR_INDEX_VERSION, pack);
            let ranges = index
                .iter()
                .filter(|p| p.centroid[0] == 1.0)
                .map(|p| (p.offset, p.offset + u64::from(p.length)))
                .collect();
            span_cache::coalesce_capped(ranges, 64 << 10, 16 << 20)
        };
        let before = reads(false);
        let after = reads(true);
        assert_eq!((before.len(), after.len()), (8, 1));
        assert_eq!(
            after[0].1 - after[0].0,
            before.iter().map(|(a, b)| b - a).sum::<u64>()
        );
    }
}
