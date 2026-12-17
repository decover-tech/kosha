//! Initial index construction: recursive balanced bisection until every leaf
//! posting is within `max_posting_size`. Reuses the exact same
//! `balanced_bisect` primitive the runtime `Split` operation uses — the
//! paper treats "split cascades during a rebuild" and "a runtime split" as
//! the same mechanism, and this implementation makes that literal.
//!
//! Bisection's balance pass moves the larger half's *farthest* members into
//! the smaller half to meet `max_cluster_size_ratio`, so a leaf can hold
//! members far from its centroid: loose postings, large radii, and a
//! radius-aware probe (kosha-query ranks postings by `max(0, d - r)`) that
//! cannot rule them out. Unless `build_refine_rounds` is 0, the leaves are
//! then refined: each round assigns every vector to the best centroid among
//! its posting's `build_refine_candidates` nearest postings (found with a
//! `CentroidIndex`, not a scan of all of them) and recomputes centroids;
//! in the first round a stray the candidates may not cover looks up its
//! own nearest posting,
//! and a final `ClusterIndex::rebalance` restores the size bounds with
//! LIRE's own Split/Merge/Reassign.

use std::collections::{HashMap, HashSet};

use crate::centroid_index::CentroidIndex;
use crate::error::VectorIndexError;
use crate::kmeans::balanced_bisect;
use crate::point::{
    dot, elkan_cutoff, elkan_cutoff_for, l2_distance, l2_squared, mean_vector, normalize_in_place,
    DistanceMetric,
};
use crate::posting::{Posting, PostingEntry, PostingId};
use crate::rng::DeterministicRng;
use crate::{validate_config, ClusterIndex, ClusterIndexConfig};

/// Takes the vectors by value: each one moves into the leaf posting that
/// ends up holding it, so the built index is the only copy.
pub(crate) fn build(
    vectors: Vec<(u32, Vec<f32>)>,
    config: ClusterIndexConfig,
) -> Result<ClusterIndex, VectorIndexError> {
    validate(&vectors, &config)?;
    if vectors.is_empty() {
        return Ok(ClusterIndex::empty(config));
    }

    let mut rng = DeterministicRng::new(config.seed);
    let mut stack: Vec<Vec<u32>> = vec![vectors.iter().map(|(id, _)| *id).collect()];
    // Groups on the stack are disjoint, so a vector is read by bisection
    // only until its leaf is emitted, and then moved into it.
    let mut by_id: HashMap<u32, Vec<f32>> = vectors.into_iter().collect();
    let mut postings: Vec<Posting> = Vec::new();

    while let Some(group) = stack.pop() {
        if group.len() <= config.max_posting_size {
            postings.push(leaf_posting(&group, &mut by_id, config.dim));
            continue;
        }

        let members: Vec<(u32, &[f32])> =
            group.iter().map(|id| (*id, by_id[id].as_slice())).collect();
        let result = balanced_bisect(&members, config.dim, &config, &mut rng);
        if result.left_ids.is_empty() || result.right_ids.is_empty() {
            // Degenerate group (e.g. every member numerically identical) —
            // emit as one oversized leaf rather than looping forever trying
            // to bisect something that won't separate.
            postings.push(leaf_posting(&group, &mut by_id, config.dim));
            continue;
        }
        stack.push(result.left_ids);
        stack.push(result.right_ids);
    }

    let refine = config.build_refine_rounds > 0;
    if refine {
        refine_postings(&mut postings, &config);
    }

    let owner_map = postings
        .iter()
        .enumerate()
        .flat_map(|(pid, p)| p.entries.iter().map(move |e| (e.id, pid)))
        .collect();

    let mut index = ClusterIndex {
        config,
        postings: postings.into_iter().map(Some).collect(),
        free_slots: Vec::new(),
        owner_map,
        rng,
        defer_cascade_splits: false,
        #[cfg(test)]
        deferred_reassign: None,
    };

    if refine {
        // Refinement moved vectors without regard to size: Split what grew
        // past `max_posting_size`, Merge what fell under
        // `min_posting_size`, each with LIRE's bounded Reassign.
        index.rebalance();
        return Ok(index);
    }

    // The recursive bisection above only enforces the *upper* bound
    // (max_posting_size); it has no reason to keep every leaf above
    // min_posting_size (a group that was never split, or the smaller side
    // of a split accepted past its balance-ratio cap, can legitimately land
    // below it). Sweep those away here so a freshly built index already
    // satisfies its own configured invariants rather than relying on a
    // later delete() to happen to trigger the merge.
    if index.config.enable_merge {
        for pid in index.active_posting_ids().collect::<Vec<_>>() {
            let Some(p) = index.postings[pid].as_ref() else {
                continue;
            }; // merged away already
            if p.live_count() < index.config.min_posting_size {
                crate::ops::merge::merge_posting(&mut index, pid);
            }
        }
    }

    Ok(index)
}

/// [`ClusterIndex::build_from_centroids`]: one exact assignment of every
/// vector to its nearest start centroid (cosine: highest dot with the unit
/// centroid; other metrics: their own distance), centroids recomputed as
/// member means, `refine_rounds` rounds of [`refine_postings`] (the build's
/// own refinement), then a full [`ClusterIndex::rebalance`].
pub(crate) fn build_from_centroids(
    vectors: Vec<(u32, Vec<f32>)>,
    start: Vec<Vec<f32>>,
    refine_rounds: usize,
    config: ClusterIndexConfig,
) -> Result<ClusterIndex, VectorIndexError> {
    validate(&vectors, &config)?;
    let dim = config.dim;
    let start: Vec<Vec<f32>> = start.into_iter().filter(|c| c.len() == dim).collect();
    if vectors.is_empty() || start.is_empty() {
        return build(vectors, config);
    }
    let cosine = config.metric == DistanceMetric::Cosine;
    let units: Vec<Vec<f32>> = start
        .into_iter()
        .map(|mut c| {
            if cosine {
                normalize_in_place(&mut c);
            }
            c
        })
        .collect();
    let mut groups: Vec<Vec<PostingEntry>> = (0..units.len()).map(|_| Vec::new()).collect();
    for (id, vector) in vectors {
        let mut best = 0usize;
        let mut best_score = f32::NEG_INFINITY;
        for (c, u) in units.iter().enumerate() {
            let score = match config.metric {
                DistanceMetric::Cosine | DistanceMetric::DotProduct => dot(&vector, u),
                DistanceMetric::EuclideanSquared => -l2_squared(&vector, u),
            };
            if score > best_score {
                best_score = score;
                best = c;
            }
        }
        groups[best].push(PostingEntry {
            id,
            vector,
            deleted: false,
            version: 0,
        });
    }
    let mut postings: Vec<Posting> = groups
        .into_iter()
        .filter(|g| !g.is_empty())
        .map(|entries| Posting {
            centroid: mean_vector(entries.iter().map(|e| e.vector.as_slice()), dim),
            entries,
        })
        .collect();
    if refine_rounds > 0 {
        let mut refine_config = config.clone();
        refine_config.build_refine_rounds = refine_rounds;
        refine_postings(&mut postings, &refine_config);
    }
    let owner_map = postings
        .iter()
        .enumerate()
        .flat_map(|(pid, p)| p.entries.iter().map(move |e| (e.id, pid)))
        .collect();
    let rng = DeterministicRng::new(config.seed);
    let mut index = ClusterIndex {
        config,
        postings: postings.into_iter().map(Some).collect(),
        free_slots: Vec::new(),
        owner_map,
        rng,
        defer_cascade_splits: false,
        #[cfg(test)]
        deferred_reassign: None,
    };
    index.rebalance();
    Ok(index)
}

/// The config, then every vector's dimension, then unique ids: what
/// [`build`] rejects, in that order.
pub(crate) fn validate(
    vectors: &[(u32, Vec<f32>)],
    config: &ClusterIndexConfig,
) -> Result<(), VectorIndexError> {
    validate_config(config)?;
    for (_, v) in vectors {
        if v.len() != config.dim {
            return Err(VectorIndexError::DimensionMismatch {
                expected: config.dim,
                got: v.len(),
            });
        }
    }
    let mut seen = HashSet::with_capacity(vectors.len());
    for (id, _) in vectors {
        if !seen.insert(*id) {
            return Err(VectorIndexError::DuplicateId(*id));
        }
    }
    Ok(())
}

/// How far beyond its posting's median best-candidate angle a vector must
/// be before refinement treats it as a possible stray and looks up its own
/// nearest posting. Lower catches more strays at more lookups: on dense,
/// tightly clustered data 1.0 adds ~30% build time at 100k vectors, 1.25
/// about 3%; on overlapping mixtures 1.25 keeps nearly all of the recall
/// gain of looking up every uncovered vector (see `compaction_cost_report`).
const STRAY_FACTOR: f32 = 1.25;

/// Bounded nearest-centroid refinement of freshly bisected leaves: up to
/// `build_refine_rounds` rounds, each moving every vector to the nearest
/// centroid (or the lowest anisotropic loss when opted in) among its
/// posting's `build_refine_candidates` nearest postings
/// (its own included; ties stay put), then recomputing every centroid. In
/// the first round, a stray — far from every candidate, which the
/// candidates cannot be shown to cover (see the triangle-inequality test
/// below) — also looks up its own nearest posting through the
/// `CentroidIndex`.
/// Postings that end a round empty are dropped. Stops early once a round
/// moves nothing. Sizes are not bounded here; the caller rebalances.
fn refine_postings(postings: &mut Vec<Posting>, config: &ClusterIndexConfig) {
    if config.metric != DistanceMetric::Cosine {
        refine_postings_raw_metric(postings, config);
        return;
    }
    let candidates = config.build_refine_candidates.max(1);
    for round in 0..config.build_refine_rounds {
        if postings.len() < 2 {
            return;
        }
        let units: Vec<Vec<f32>> = postings
            .iter()
            .map(|p| {
                let mut u = p.centroid.clone();
                normalize_in_place(&mut u);
                u
            })
            .collect();
        let centroids = CentroidIndex::build(
            DistanceMetric::Cosine,
            postings
                .iter()
                .enumerate()
                .map(|(pid, p)| (pid, p.centroid.as_slice())),
        );
        let mut next: Vec<Vec<PostingEntry>> = (0..postings.len()).map(|_| Vec::new()).collect();
        let mut moved = 0usize;
        let eta = config.build_refine_anisotropic_eta.map(f64::from);
        let prune = config.enable_elkan_pruning && eta.is_none();
        let centroid_norms = (prune || eta.is_some()).then(|| {
            postings
                .iter()
                .map(|p| dot(&p.centroid, &p.centroid))
                .collect::<Vec<_>>()
        });
        for pid in 0..postings.len() {
            let near = centroids.nearest(&units[pid], candidates);
            // Every posting outside `near` is at least `reach` (an angle)
            // from this posting's centroid.
            let reach = match near.last() {
                Some(&far) if near.len() < units.len() => angle(dot(&units[pid], &units[far])),
                _ => f32::INFINITY,
            };
            let cutoff = if let Some(norms) = centroid_norms.as_ref().filter(|_| prune) {
                // Only the actual candidate set must be bounded; the
                // first-round stray lookup still runs as before.
                let nearest = near
                    .iter()
                    .filter(|&&q| q != pid)
                    .map(|&q| {
                        if norms[pid].is_normal() && norms[q].is_normal() {
                            1.0 - dot(&units[pid], &units[q]).clamp(-1.0, 1.0)
                        } else {
                            0.0
                        }
                    })
                    .fold(2.0, f32::min);
                elkan_cutoff(nearest, config.dim)
            } else {
                0.0
            };
            // Pass 1: the best of the candidates, and its angle to `v`.
            let picks: Vec<(PostingId, f32, f32)> = postings[pid]
                .entries
                .iter()
                .map(|entry| {
                    let v = &entry.vector;
                    // For a fixed vector, `dot(v, unit centroid)` orders
                    // centroids exactly as cosine distance does.
                    let own_score = dot(v, &units[pid]);
                    let norm_squared = dot(v, v);
                    let norm = norm_squared.sqrt().max(f32::MIN_POSITIVE);
                    let own_cosine = own_score / norm;
                    let mut best = pid;
                    let mut best_score = own_score;
                    if let (Some(eta), Some(centroid_norms)) = (eta, &centroid_norms) {
                        // Score the same cosine-generated shortlist against
                        // the unnormalized means, not the routing directions.
                        let mut best_loss = anisotropic_loss(
                            v,
                            &postings[pid].centroid,
                            centroid_norms[pid],
                            norm,
                            eta,
                        );
                        for &q in &near {
                            if q != pid {
                                let loss = anisotropic_loss(
                                    v,
                                    &postings[q].centroid,
                                    centroid_norms[q],
                                    norm,
                                    eta,
                                );
                                if loss < best_loss {
                                    best_loss = loss;
                                    best = q;
                                }
                            }
                        }
                        best_score = dot(v, &units[best]);
                    } else if !(cutoff > 0.0
                        && 1.0 - own_cosine < cutoff
                        && norm_squared.is_normal())
                    {
                        for &q in &near {
                            if q != pid {
                                let s = dot(v, &units[q]);
                                if s > best_score {
                                    best_score = s;
                                    best = q;
                                }
                            }
                        }
                    }
                    (best, angle(best_score / norm), angle(own_cosine))
                })
                .collect();
            // A stray (bisection's balance pass can push a member far from
            // its centroid, into an unrelated region) may belong to a
            // posting outside `near`. By the triangle inequality on
            // angles, any such posting is at least `reach - angle(v, own)`
            // from `v`, so only a vector whose best candidate is farther
            // than that can be misplaced. In a dense region that bound is
            // loose for many ordinary members; a stray is also far from
            // every candidate, so only vectors beyond `STRAY_FACTOR` times
            // the posting's median best-candidate angle look up their own
            // nearest posting. Strays come from bisection, so the first
            // round catches them; later rounds only move vectors between
            // neighbours.
            let stray_floor = if round == 0 {
                let mut a: Vec<f32> = picks.iter().map(|p| p.1).collect();
                let mid = a.len() / 2;
                a.select_nth_unstable_by(mid, f32::total_cmp);
                STRAY_FACTOR * a[mid]
            } else {
                f32::INFINITY
            };
            let entries = std::mem::take(&mut postings[pid].entries);
            for (entry, (mut best, best_angle, own_angle)) in entries.into_iter().zip(picks) {
                if best_angle > stray_floor && best_angle > reach - own_angle {
                    if let Some(&q) = centroids.nearest(&entry.vector, 1).first() {
                        let v = &entry.vector;
                        let improves = if let (Some(eta), Some(norms)) = (eta, &centroid_norms) {
                            let norm = dot(v, v).sqrt();
                            anisotropic_loss(v, &postings[q].centroid, norms[q], norm, eta)
                                < anisotropic_loss(
                                    v,
                                    &postings[best].centroid,
                                    norms[best],
                                    norm,
                                    eta,
                                )
                        } else {
                            dot(v, &units[q]) > dot(v, &units[best])
                        };
                        if improves {
                            best = q;
                        }
                    }
                }
                moved += usize::from(best != pid);
                next[best].push(entry);
            }
        }
        *postings = next
            .into_iter()
            .filter(|entries| !entries.is_empty())
            .map(|entries| Posting {
                centroid: mean_vector(entries.iter().map(|e| e.vector.as_slice()), config.dim),
                entries,
            })
            .collect();
        if moved == 0 {
            return;
        }
    }
}

/// [`refine_postings`] for non-cosine metrics (`EuclideanSquared`,
/// `DotProduct`): centroids stay raw (unnormalized), and assignment minimizes
/// squared L2 distance (or maximizes inner product for `DotProduct`).
fn refine_postings_raw_metric(postings: &mut Vec<Posting>, config: &ClusterIndexConfig) {
    let metric = config.metric;
    let candidates = config.build_refine_candidates.max(1);
    for round in 0..config.build_refine_rounds {
        if postings.len() < 2 {
            return;
        }
        let centroids = CentroidIndex::build(
            metric,
            postings
                .iter()
                .enumerate()
                .map(|(pid, p)| (pid, p.centroid.as_slice())),
        );
        let mut next: Vec<Vec<PostingEntry>> = (0..postings.len()).map(|_| Vec::new()).collect();
        let mut moved = 0usize;
        for pid in 0..postings.len() {
            let near = centroids.nearest(&postings[pid].centroid, candidates);
            let reach_l2 = match near.last() {
                Some(&far) if near.len() < postings.len() => {
                    l2_distance(&postings[pid].centroid, &postings[far].centroid)
                }
                _ => f32::INFINITY,
            };
            let cutoff_d2 =
                if config.enable_elkan_pruning && metric == DistanceMetric::EuclideanSquared {
                    let nearest_d2 = near
                        .iter()
                        .filter(|&&q| q != pid)
                        .map(|&q| l2_squared(&postings[pid].centroid, &postings[q].centroid))
                        .fold(f32::INFINITY, f32::min);
                    elkan_cutoff_for(metric, nearest_d2, config.dim)
                } else {
                    0.0
                };
            let picks: Vec<(PostingId, f32, f32)> = postings[pid]
                .entries
                .iter()
                .map(|entry| {
                    let v = &entry.vector;
                    let mut best = pid;
                    match metric {
                        DistanceMetric::EuclideanSquared => {
                            let own_d2 = l2_squared(v, &postings[pid].centroid);
                            let mut best_d2 = own_d2;
                            if !(cutoff_d2 > 0.0 && own_d2 < cutoff_d2) {
                                for &q in &near {
                                    if q != pid {
                                        let d2 = l2_squared(v, &postings[q].centroid);
                                        if d2 < best_d2 {
                                            best_d2 = d2;
                                            best = q;
                                        }
                                    }
                                }
                            }
                            (best, best_d2.sqrt(), own_d2.sqrt())
                        }
                        DistanceMetric::DotProduct => {
                            let mut best_dot = dot(v, &postings[pid].centroid);
                            for &q in &near {
                                if q != pid {
                                    let s = dot(v, &postings[q].centroid);
                                    if s > best_dot {
                                        best_dot = s;
                                        best = q;
                                    }
                                }
                            }
                            (best, 0.0, 0.0)
                        }
                        DistanceMetric::Cosine => unreachable!(),
                    }
                })
                .collect();
            let stray_floor = if round == 0 && metric == DistanceMetric::EuclideanSquared {
                let mut d: Vec<f32> = picks.iter().map(|p| p.1).collect();
                let mid = d.len() / 2;
                d.select_nth_unstable_by(mid, f32::total_cmp);
                STRAY_FACTOR * d[mid]
            } else {
                f32::INFINITY
            };
            let entries = std::mem::take(&mut postings[pid].entries);
            for (entry, (mut best, best_l2, own_l2)) in entries.into_iter().zip(picks) {
                if metric == DistanceMetric::EuclideanSquared
                    && best_l2 > stray_floor
                    && best_l2 > reach_l2 - own_l2
                {
                    if let Some(&q) = centroids.nearest(&entry.vector, 1).first() {
                        if l2_squared(&entry.vector, &postings[q].centroid)
                            < l2_squared(&entry.vector, &postings[best].centroid)
                        {
                            best = q;
                        }
                    }
                }
                moved += usize::from(best != pid);
                next[best].push(entry);
            }
        }
        *postings = next
            .into_iter()
            .filter(|entries| !entries.is_empty())
            .map(|entries| Posting {
                centroid: mean_vector(entries.iter().map(|e| e.vector.as_slice()), config.dim),
                entries,
            })
            .collect();
        if moved == 0 {
            return;
        }
    }
}

/// ScaNN §4: squared residual plus (η - 1) times the squared residual
/// parallel to the input vector. The vector's fixed squared norm is omitted.
fn anisotropic_loss(
    v: &[f32],
    centroid: &[f32],
    centroid_norm_squared: f32,
    norm: f32,
    eta: f64,
) -> f64 {
    let product = f64::from(dot(v, centroid));
    let norm = f64::from(norm);
    let parallel = if norm > 0.0 {
        norm - product / norm
    } else {
        0.0
    };
    f64::from(centroid_norm_squared) - 2.0 * product + (eta - 1.0) * parallel * parallel
}

/// The angle (radians) whose cosine is `cos`, clamped into range.
fn angle(cos: f32) -> f32 {
    cos.clamp(-1.0, 1.0).acos()
}

/// Moves `group`'s vectors out of `by_id` into one posting.
fn leaf_posting(group: &[u32], by_id: &mut HashMap<u32, Vec<f32>>, dim: usize) -> Posting {
    let centroid = mean_vector(group.iter().map(|id| by_id[id].as_slice()), dim);
    let entries = group
        .iter()
        .map(|id| PostingEntry {
            id: *id,
            vector: by_id.remove(id).expect("each id is in exactly one leaf"),
            deleted: false,
            version: 0,
        })
        .collect();
    Posting { centroid, entries }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refine_anisotropic_penalizes_parallel_residual() {
        let entry = |id, vector| PostingEntry {
            id,
            vector,
            deleted: false,
            version: 0,
        };
        let fixture = || {
            vec![
                Posting {
                    centroid: vec![0.6, 0.0],
                    entries: vec![entry(1, vec![1.0, 0.0])],
                },
                Posting {
                    centroid: vec![0.9, 0.5],
                    entries: vec![entry(2, vec![0.9, 0.5])],
                },
            ]
        };
        let mut cfg = ClusterIndexConfig::new(2);
        cfg.build_refine_rounds = 1;
        for eta in [None, Some(1.0), Some(4.0)] {
            let mut postings = fixture();
            cfg.build_refine_anisotropic_eta = eta;
            cfg.enable_elkan_pruning = true;
            refine_postings(&mut postings, &cfg);
            assert_eq!(postings.len(), if eta == Some(4.0) { 1 } else { 2 });
            assert_eq!(postings[0].entries[0].id, 1);
        }
    }
}
