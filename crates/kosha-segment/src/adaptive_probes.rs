//! Elide warm postings only when the existing global candidate pass
//! would discard every entry. This leaves the planner's recall budget,
//! filtered refills and candidate tie order unchanged.

use super::*;

/// Computed lazily from the actual cached payload and its immutable centroid.
/// An unsupported posting remembers that decision too.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Envelope {
    whole: OnceLock<Option<(f32, f32)>>,
    pub(super) blocks: OnceLock<Box<[block_pruning::Block]>>,
}

pub(super) fn eligible(
    vi: &LazyVectorIndex,
    postings: &[u32],
    k: usize,
    unit: Option<&[f32]>,
) -> bool {
    // Only cached hits in the tail can ultimately be skipped.
    k > 0
        && vi.unit_norm
        && !vi.rabitq
        && vi.version >= RADIUS_AWARE_VECTOR_INDEX_VERSION
        && (32..=4096).contains(&vi.dim)
        && postings.len() >= 2 * KNN_PARALLEL_MIN_POSTINGS
        && unit.is_some_and(|q| kosha_vector_spfresh::dot(q, q) <= 2.0)
        // A tiny number of tight clusters cannot justify a serial prefix.
        && postings[KNN_PARALLEL_MIN_POSTINGS..]
            .iter()
            .filter(|&&i| vi.radii[i as usize] < 0.5)
            .nth(KNN_PARALLEL_MIN_POSTINGS / 2 - 1)
            .is_some()
}

/// A prefix with k accepted entries is sufficient. Its kth lower bound
/// cannot decrease when more candidates are appended. For a float posting,
/// the running top k already has its exact threshold.
pub(super) fn floor(sink: &CandidateSink) -> Option<f64> {
    if sink.k == 0 || sink.count < sink.k {
        return None;
    }
    if sink.top.is_some() {
        return sink.kth_lower().filter(|v| v.is_finite());
    }
    let mut lower: Vec<_> = sink
        .scored
        .iter()
        .zip(&sink.errors)
        .map(|((_, s), err)| s - f64::from(*err))
        .collect();
    if lower.len() < sink.k || lower.iter().any(|v| !v.is_finite()) {
        return None;
    }
    Some(
        *lower
            .select_nth_unstable_by(sink.k - 1, |a, b| b.total_cmp(a))
            .1,
    )
}

/// Bound the *computed* estimate against this same centroid. The stored
/// radius only screens out unpromising work. It never certifies a skip.
/// This is important for quantization, outliers and rounded zero radii.
pub(super) fn below_floor(
    posting: &VectorPosting,
    centroid: &[f32],
    radius: f32,
    centroid_score: f32,
    error_per_scale: f32,
    floor: f64,
) -> bool {
    let gap = floor - f64::from(centroid_score);
    can_check(gap, radius) && margin(posting, centroid, error_per_scale).is_some_and(|m| gap > m)
}

pub(super) fn can_check(gap: f64, radius: f32) -> bool {
    gap.is_finite() && gap > 0.0 && gap * gap > 2.0 * f64::from(radius)
}

pub(super) fn margin(
    posting: &VectorPosting,
    centroid: &[f32],
    error_per_scale: f32,
) -> Option<f64> {
    if !error_per_scale.is_finite() || error_per_scale < 0.0 {
        return None;
    }
    let cache = match posting {
        VectorPosting::F32 { envelope, .. } | VectorPosting::I8 { envelope, .. } => envelope,
        _ => return None,
    };
    let &(max_distance, max_scale) = cache
        .whole
        .get_or_init(|| measure(posting, centroid))
        .as_ref()?;
    // |clamp(q·x) - clamp(q·c)| <= ||q|| ||x-c||. Use ||q|| < 1.5
    // from eligible, plus a conservative absolute roundoff allowance.
    // Both dot products have at most 4096 terms. Even a serial f32 dot
    // has gamma_(4096+2) < 0.00025, ||c|| <= 2 and ||x|| <= 3.
    // Combined error < 0.002, including i8's final scale multiply and
    // the f64 residual computation rounded once to f32. Keep ties.
    let error = max_scale * error_per_scale;
    Some(1.5 * f64::from(max_distance) + 0.003 + f64::from(error))
}

fn measure(posting: &VectorPosting, centroid: &[f32]) -> Option<(f32, f32)> {
    let n = centroid.len();
    let norm_sq = centroid.iter().map(|&c| f64::from(c).powi(2)).sum::<f64>();
    if n == 0 || !norm_sq.is_finite() || norm_sq > 4.0 {
        return None;
    }
    let mut max_sq = 0.0f64;
    let mut max_scale = 0.0f32;
    let mut record = |sq: f64| {
        if !sq.is_finite() || sq > 1.0 {
            return None;
        }
        max_sq = max_sq.max(sq);
        Some(())
    };
    match posting {
        VectorPosting::F32 { vectors, .. } => {
            for v in vectors.chunks_exact(n) {
                record(
                    v.iter()
                        .zip(centroid)
                        .map(|(&x, &c)| (f64::from(x) - f64::from(c)).powi(2))
                        .sum(),
                )?;
            }
        }
        VectorPosting::I8 { codes, scales, .. } => {
            for (v, &s) in codes.chunks_exact(n).zip(scales) {
                if !s.is_finite() || !(0.0..=1.0).contains(&s) {
                    return None;
                }
                max_scale = max_scale.max(s);
                record(
                    v.iter()
                        .zip(centroid)
                        .map(|(&x, &c)| (f64::from(s) * f64::from(x) - f64::from(c)).powi(2))
                        .sum(),
                )?;
            }
        }
        _ => return None,
    }
    Some((max_sq.sqrt() as f32, max_scale))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certificates_cover_rounding_ties_outliers_and_i8_error() {
        let f32 = |vectors: Vec<f32>| VectorPosting::F32 {
            dim: 2,
            ids: vec![1, 2],
            vectors,
            envelope: Default::default(),
        };
        let c = [1.0, 0.0];
        let tight = f32(vec![1.0, 0.0, 1.0, 0.0001]);
        assert!(below_floor(&tight, &c, 0.0, 0.0, 0.0, 0.1));
        assert!(!below_floor(&tight, &c, 0.0, 0.0, 0.0, 0.0001));
        // A bad or quantile radius of zero cannot hide a distant member.
        let outlier = f32(vec![1.0, 0.0, 0.0, 1.0]);
        assert!(!below_floor(&outlier, &c, 0.0, 0.0, 0.0, 0.9));
        let invalid = f32(vec![1.0, 0.0, 0.0, f32::NAN]);
        assert!(!below_floor(&invalid, &c, 0.0, 0.0, 0.0, 0.9));
        let i8 = VectorPosting::I8 {
            dim: 2,
            ids: vec![1],
            codes: vec![10, 0],
            scales: vec![0.1],
            norm_sqs: None,
            envelope: Default::default(),
        };
        assert!(!below_floor(&i8, &c, 0.0, 0.0, 1.0, 0.1));
        assert!(below_floor(&i8, &c, 0.0, 0.0, 1.0, 0.11));
    }

    #[test]
    fn certificate_cannot_exclude_a_tied_computed_upper_bound() {
        // No assumptions about exact normalization, powers of two or signs.
        // Use an artificially tiny metadata radius to force the lazy check.
        for dim in [32, 65, 257, 1536, 4096] {
            let make = |seed: usize| -> Vec<f32> {
                let mut v: Vec<_> = (0..dim).map(|i| ((i * seed + 11) as f32).sin()).collect();
                kosha_vector_spfresh::normalize_in_place(&mut v);
                v
            };
            let c = make(17);
            let v: Vec<f32> = c
                .iter()
                .zip(make(23))
                .map(|(a, b)| 0.8 * a + 0.3 * b)
                .collect();
            let mut codes = Vec::new();
            let scale = kosha_vector_spfresh::quantize_i8(&v, &mut codes);
            let i8 = VectorPosting::I8 {
                dim,
                ids: vec![0],
                scales: vec![scale],
                codes: codes.clone(),
                norm_sqs: None,
                envelope: Default::default(),
            };
            let f32 = VectorPosting::F32 {
                dim,
                ids: vec![0],
                vectors: v.clone(),
                envelope: Default::default(),
            };
            for mut q in [make(17), make(23), make(29), make(31)] {
                for factor in [-1.2, -1.0] {
                    q.iter_mut().for_each(|x| *x *= factor);
                    let err = i8_error_per_scale(&q);
                    for lanes in [
                        DotLanes::Eight,
                        DotLanes::Sixteen,
                        DotLanes::ThirtyTwo,
                        DotLanes::SixtyFour,
                    ] {
                        let center = lanes.dot(&q, &c).clamp(-1.0, 1.0);
                        let actual = lanes.dot(&q, &v).clamp(-1.0, 1.0);
                        assert!(!below_floor(&f32, &c, 0.0, center, 0.0, f64::from(actual)));
                        let estimate =
                            kosha_vector_spfresh::dot_i8(&q, &codes, scale).clamp(-1.0, 1.0);
                        assert!(!below_floor(
                            &i8,
                            &c,
                            0.0,
                            center,
                            err,
                            f64::from(estimate) + f64::from(scale * err)
                        ));
                    }
                }
            }
        }
    }

    #[test]
    fn warm_global_candidates_match_uncut_with_filter_and_stable_ties() {
        static COUNTERS: PostingsCacheCounters = PostingsCacheCounters::new();
        for encoding in [
            VectorQuantization::F32,
            VectorQuantization::I8,
            VectorQuantization::F16,
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().join("seg");
            let mut writer = SegmentWriter::new(SegmentId("seg".into()), dir.clone())
                .with_vector_store_mode(VectorStoreMode::Sidecar)
                .with_vector_quantization(VectorQuantizationConfig::all(encoding));
            // Exercise the integer screen as well as the cluster bound.
            let dim = if encoding == VectorQuantization::I8 {
                257
            } else {
                65
            };
            let axis = |i: usize| {
                let mut v = vec![0.0; dim];
                v[i % 64] = 1.0;
                v[64] = (i % 5) as f32 * 0.001;
                v
            };
            for i in 0..6400 {
                writer.add_document(
                    DocumentId(format!("d{i}")),
                    vec![Field::vector("emb", axis(i))],
                );
            }
            writer.finalize(Bm25Params::default()).unwrap();
            let mut reader = SegmentReader::open_with_options(dir.clone(), true).unwrap();
            reader.vector_cache = Arc::new(PostingsCache::new(16 << 20, None, &COUNTERS));
            let index = reader.vector_field("emb").unwrap().unwrap();
            let vi = index.lazy.as_ref().unwrap();
            let query = axis(0);
            let ranking = KnnSegmentRanking::new(
                SegmentReader::centroid_lower_bounds(vi, &query),
                f32::INFINITY,
                usize::MAX,
            );
            let run = |k, fetch| {
                with_knn_scan_stats(|| {
                    reader
                        .knn_candidates_fetching(
                            "emb",
                            &query,
                            k,
                            KnnProbeBudget::Planned {
                                ranking: &ranking,
                                refill: KnnRefill::Always,
                            },
                            Some(&|doc| doc.is_multiple_of(2)),
                            fetch,
                        )
                        .unwrap()
                        .unwrap()
                })
            };
            let (expected, cold) = run(10, None);
            assert_eq!(expected.postings, vi.ranges.len());
            let (second, _) = run(10, None);
            assert_eq!(second.candidates, expected.candidates);
            let (short, uncut) = run(6401, None);
            assert_eq!(uncut.i8_dot_skips, 0);
            if encoding == VectorQuantization::I8 {
                assert!(cold.i8_dot_skips > 0, "{cold:?}");
                // No prefix can meet k=6401. Apply the standard filter
                // to that independent, unscreened list to get the oracle.
                let floor = kth_lower_bound(&short.candidates, 10).unwrap();
                let mut reference = short.candidates.clone();
                reference.retain(|c| c.upper() >= floor);
                assert_eq!(expected.candidates, reference);
            } else {
                assert_eq!(cold.i8_dot_skips, 0);
            }
            // Force the ranged prefetch to pin the warm cache for the tail.
            fs::remove_file(&vi.vector_idx_path).unwrap();
            let no_fetch = |_: &Path, _: &str, _: &[(u64, u64)]| -> span_cache::SpanHolds {
                panic!("unexpected range read")
            };
            for pass in 0..2 {
                let (got, stats) = run(10, Some(&no_fetch));
                assert_eq!(got.candidates, expected.candidates, "{encoding:?}");
                assert_eq!(got.postings + stats.bound_skips, expected.postings);
                assert!(stats.bound_skips > 0, "{encoding:?}: {stats:?}");
                if pass == 1 {
                    eprintln!(
                        "{encoding:?} held {} of {} postings below the cutoff",
                        stats.bound_skips, expected.postings
                    );
                }
            }
            // Same hot payloads, deliberately loose whole-list radii.
            // This forces the second level to prove every skip itself.
            let loose = LazyVectorIndex::from_parsed(
                &vi.vector_idx_path,
                vi.slot,
                dim as u32,
                vi.version,
                vi.ranges
                    .iter()
                    .enumerate()
                    .map(|(i, &(offset, length))| VectorPostingIndex {
                        centroid: vi.centroid(i).to_vec(),
                        offset,
                        length,
                        radius: 1.0,
                        radius_quantiles: None,
                    })
                    .collect(),
                Some("emb".into()),
            );
            for fetch in [None, Some(&no_fetch as VectorSpanFetch<'_>)] {
                let (rows, blocks) = with_knn_scan_stats(|| {
                    reader
                        .probe_candidates(
                            &loose,
                            &query,
                            10,
                            KnnProbeBudget::Planned {
                                ranking: &ranking,
                                refill: KnnRefill::Always,
                            },
                            Some(&|doc| doc.is_multiple_of(2)),
                            fetch,
                            CandidateMode::Global(None),
                        )
                        .unwrap()
                });
                assert_eq!(rows.postings, expected.postings);
                assert_eq!(blocks.bound_skips, 0);
                assert_eq!(
                    blocks.block_skips > 0,
                    block_pruning::enabled(),
                    "{encoding:?} {blocks:?}"
                );
                if vi.quantized {
                    assert_eq!(rows.shortlist(10), expected.candidates);
                } else {
                    let scores: Vec<_> = expected
                        .candidates
                        .iter()
                        .map(|c| (c.doc_seq, c.estimate))
                        .collect();
                    assert_eq!(top_k_by_score(rows.scored, 10), scores);
                }
            }
            let (got, stats) = run(6401, Some(&no_fetch));
            assert_eq!(stats.block_checks, 0);
            assert_eq!(got.candidates, short.candidates);
            assert_eq!(stats.bound_skips, 0);
        }
    }
}
