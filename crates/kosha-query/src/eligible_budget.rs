//! Estimate the searchable population for the backend's filtered vector
//! queries. Only the initial probe count changes. The original posting ids,
//! ranking, filter checks and outward refill remain intact.
use super::{
    filtered_f32_knn_budget, knn_budget_max_cap, ColumnPlanSource, FilterClause, KnnPlanSource,
    KnnRankedPostings,
};
use rayon::prelude::*;

pub(super) fn required(clause: &FilterClause) -> bool {
    match clause {
        // Fields within a single term/terms object are OR alternatives.
        FilterClause::Term { term } => {
            term.len() == 1 && term.get("__hasVector").is_some_and(|v| v == "true")
        }
        FilterClause::Terms { terms } => {
            terms.len() == 1
                && terms
                    .get("__hasVector")
                    .is_some_and(|v| v.len() == 1 && v[0] == "true")
        }
        FilterClause::Bool { bool } => bool.must.iter().any(required),
        _ => false,
    }
}

const BASE: usize = 10_000;

#[derive(Default)]
struct Population {
    passing: u64,
    entries: u64,
    postings: usize,
    nearest_placeholder: Option<f32>,
    pruned: bool,
}

impl Population {
    fn budget(&self, k: usize, requested: usize, physical: usize) -> Option<Estimate> {
        let nearest = match self.nearest_placeholder {
            Some(score) => score,
            None if self.pruned => f32::INFINITY,
            None => return None,
        };
        if self.passing == 0 || self.entries == 0 || self.postings == 0 {
            return None;
        }
        let selectivity = self.passing as f64 / self.entries as f64;
        let mut budget = filtered_f32_knn_budget(requested, self.postings, Some(selectivity));
        // Preserve the original policy on small plans. On large ones a
        // fraction of eligible lists alone can starve the reranker pool.
        // Start at 10k and keep 100 lists per result beyond top 100.
        // Ignore <1% tombstone noise only on the extra floor. The ordinary
        // budget above always widens for the actual filter.
        if physical >= BASE || self.postings >= BASE {
            let floor = BASE.max(k.saturating_mul(100)).min(knn_budget_max_cap());
            let scope = (selectivity < 0.99).then_some(selectivity);
            budget = budget.max(filtered_f32_knn_budget(floor, self.postings, scope));
        }
        (budget < physical && budget < self.postings).then_some(Estimate { budget, nearest })
    }
}

struct Estimate {
    budget: usize,
    nearest: f32,
}

impl Estimate {
    /// If e1 centroids can consume any of the reduced budget (even a
    /// cutoff tie), fall back to the physical plan. A legitimate one-hot
    /// vector and an old placeholder can have identical metadata.
    fn accepts(&self, cutoff: f32) -> bool {
        cutoff.is_finite() && cutoff < self.nearest
    }
}

/// On queries outside the indexed distribution, many lists can look
/// similarly mediocre. Keep the full budget unless at least one selected
/// centroid has cosine similarity >= 0.55 to this query. This is a
/// conservative heuristic, not a bound on recall. Check one winner per
/// segment, always without its radius bonus.
fn confident(sources: &[ColumnPlanSource<'_>], ranked: &KnnRankedPostings) -> bool {
    const MAX_DISTANCE: f32 = 0.45;
    // A mixed posting can still contain legacy placeholders after the pure
    // lists have been removed. A query close to e1 may have an apparently
    // strong match to that posting even when the real neighbors are weak.
    if let Some(source) = sources.first() {
        let q = source.query.raw();
        let cosine_e1 =
            q.first().copied().unwrap_or_default() / q.iter().map(|x| x * x).sum::<f32>().sqrt();
        if !cosine_e1.is_finite() || cosine_e1 >= 1.0 - MAX_DISTANCE {
            return false;
        }
    }
    sources
        .iter()
        .zip(&ranked.rankings)
        .any(|(source, ranking)| {
            let Some(&first) = ranking.as_ref().and_then(|r| r.budgeted().first()) else {
                return false;
            };
            source
                .query
                .scores_for(source.reader, source.field, &[first], 0.0)
                .is_some_and(|scores| scores.first().is_some_and(|&d| d <= MAX_DISTANCE))
        })
}

/// Use all the probed columns, including already-clean ones. Their indexed
/// rows form the denominator. Extra user filters and tombstones still
/// reduce the numerator, preserving selectivity widening for narrow scopes.
fn population(
    sources: &[ColumnPlanSource<'_>],
    infer_placeholders: bool,
    passing: impl Fn(usize) -> Option<usize> + Sync,
) -> Option<Population> {
    // The first invocation inspects resident centroids in parallel.
    // Thereafter this is a cached count and one representative per column.
    let columns: Vec<_> = sources
        .par_iter()
        .enumerate()
        .map(|(i, source)| {
            let reader = source.reader;
            let mut entries = reader.vector_field_count(source.field)? as usize;
            let mut postings = source.postings;
            let mut nearest_placeholder = None;
            if let Some(p) = infer_placeholders
                .then(|| reader.knn_placeholder_estimate(source.field, source.query.raw().len()))
                .flatten()
            {
                entries = entries.checked_sub(p.entries)?;
                postings = postings.checked_sub(p.postings)?;
                let score = *source.scores_for(&[p.nearest])?.first()?;
                if !score.is_finite() {
                    return None;
                }
                nearest_placeholder = Some(score);
            }
            let passing = passing(i)?;
            if passing > entries || entries > reader.doc_count() as usize {
                return None;
            }
            Some(Population {
                passing: passing as u64,
                entries: entries as u64,
                postings,
                nearest_placeholder,
                pruned: !reader.footer().pruned_i8_placeholders.is_empty(),
            })
        })
        .collect::<Option<_>>()?;
    let mut total = Population::default();
    for col in columns {
        total.passing += col.passing;
        total.entries += col.entries;
        total.postings += col.postings;
        total.pruned |= col.pruned;
        if let Some(score) = col.nearest_placeholder {
            total.nearest_placeholder =
                Some(total.nearest_placeholder.map_or(score, |s| s.min(score)));
        }
    }
    Some(total)
}

// Physical pruning removes the inflated floor, including on weak matches.
// Compaction can change list boundaries, so historical list counts cannot be
// recovered from the excluded-row bitmap. For these columns fall back to
// the configured ceiling, still honoring a larger explicit request.
fn fallback(pruned: bool, postings: usize, physical: usize) -> usize {
    if pruned {
        physical.max(postings.min(knn_budget_max_cap()))
    } else {
        physical
    }
}

pub(super) fn rank(
    sources: &[ColumnPlanSource<'_>],
    infer_placeholders: bool,
    passing: impl Fn(usize) -> Option<usize> + Sync,
    k: usize,
    requested: usize,
    physical: usize,
    rank_at: impl Fn(usize) -> KnnRankedPostings,
) -> (KnnRankedPostings, usize) {
    let pruned = sources
        .iter()
        .any(|s| !s.reader.footer().pruned_i8_placeholders.is_empty());
    if !pruned && !infer_placeholders {
        return (rank_at(physical), physical);
    }
    let postings = sources.iter().map(|s| s.postings).sum();
    let fallback = fallback(pruned, postings, physical);
    // A rewrite removes the original physical floor. For large rewritten
    // indexes apply the same safeguards even when inference is disabled.
    let estimate = if infer_placeholders || postings >= BASE {
        population(sources, infer_placeholders, passing)
            .and_then(|p| p.budget(k, requested, fallback))
    } else {
        (physical < fallback).then_some(Estimate {
            budget: physical,
            nearest: f32::INFINITY,
        })
    };
    if let Some(estimate) = estimate {
        let ranked = rank_at(estimate.budget);
        if estimate.accepts(ranked.cutoff)
            && ranked.rankings.iter().all(Option::is_some)
            && confident(sources, &ranked)
        {
            return (ranked, estimate.budget);
        }
    }
    (rank_at(fallback), fallback)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    #[test]
    fn positive_marker_must_be_mandatory() {
        let qualifies = |v: Value| required(&serde_json::from_value(v).unwrap());
        let yes = json!({"term":{"__hasVector":"true"}});
        assert!(qualifies(yes.clone()));
        assert!(qualifies(json!({"terms":{"__hasVector":["true"]}})));
        assert!(qualifies(
            json!({"bool":{"must":[{"bool":{"filter":[yes]}}]}})
        ));
        assert!(!qualifies(json!({"term":{"__hasVector":"false"}})));
        assert!(!qualifies(
            json!({"terms":{"__hasVector":["true","false"]}})
        ));
        assert!(!qualifies(json!({"term":{"unrelated":"true"}})));
        assert!(!qualifies(
            json!({"term":{"__hasVector":"true","other":"yes"}})
        ));
        assert!(!qualifies(
            json!({"terms":{"__hasVector":["true"],"other":["yes"]}})
        ));
        assert!(!qualifies(json!({"bool":{"must_not":[yes]}})));
        assert!(!qualifies(
            json!({"bool":{"should":[yes,{"term":{"other":"yes"}}]}})
        ));
    }

    #[test]
    fn large_i8_plan_widens_for_weak_matches_deep_results_and_filters() {
        use kosha_core::{Bm25Params, DocumentId, Field, SegmentId, VectorQuantization};
        use kosha_segment::{
            SegmentReader, SegmentWriter, VectorQuantizationConfig, VectorStoreMode,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("seg");
        let mut writer = SegmentWriter::new(SegmentId("seg".into()), path.clone())
            .with_vector_store_mode(VectorStoreMode::Sidecar)
            .with_vector_quantization(VectorQuantizationConfig::all(VectorQuantization::I8));
        for id in 0..8192 {
            let v = if id % 2 == 0 {
                vec![1.0, 0.0, 0.0, 0.0]
            } else {
                vec![0.0, 1.0, (id % 97) as f32 / 200.0, 0.0]
            };
            writer.add_document(DocumentId(id.to_string()), vec![Field::vector("vector", v)]);
        }
        writer.finalize(Bm25Params::default()).unwrap();
        let reader = SegmentReader::open(path).unwrap();
        let postings = reader.knn_centroid_count("vector", 4).unwrap();
        let p = reader.knn_placeholder_estimate("vector", 4).unwrap();
        // Reuse a real column as independent plan inputs to exercise the
        // global cutoff without writing millions of rows to disk in CI.
        let copies = 25_000_usize.div_ceil(postings - p.postings);
        let full = 8192 - p.entries;
        let plan = |query: &[f32], k, passing, enabled| {
            let prepared = kosha_segment::CentroidQuery::new(query);
            let source = ColumnPlanSource {
                reader: &reader,
                query: &prepared,
                field: "vector",
                alpha: 0.0,
                postings,
            };
            let sources = vec![source; copies];
            let (_, budget) = rank(
                &sources,
                enabled,
                |_| Some(passing),
                k,
                k * 10,
                20_000,
                |n| crate::knn_rank_postings(&sources, n, None, false),
            );
            budget
        };
        let strong = &[0.0, 1.0, 0.0, 0.0];
        assert_eq!(plan(strong, 60, full, true), 10_000);
        assert_eq!(plan(strong, 160, full, true), 16_000);
        assert_eq!(plan(strong, 60, full / 2, true), 20_000);
        assert_eq!(plan(strong, 60, full, false), 20_000);
        assert_eq!(plan(&[0.0, 0.1, 0.0, 1.0], 60, full, true), 20_000);
        assert_eq!(plan(&[1.0, 0.0, 0.0, 0.0], 60, full, true), 20_000);
    }

    #[test]
    fn eligible_budget_counts_both_lists_and_entries_and_keeps_scope_widening() {
        let mut pop = Population {
            passing: 2_182_987,
            entries: 2_184_502,
            postings: 24_830,
            nearest_placeholder: Some(1.0),
            pruned: false,
        };
        let estimate = pop.budget(60, 600, 20_000).unwrap();
        assert_eq!(estimate.budget, 10_000);
        assert!(estimate.accepts(0.999));
        assert!(!estimate.accepts(1.0));
        assert!(!estimate.accepts(1.1));
        assert!(!estimate.accepts(f32::NAN));
        assert_eq!(pop.budget(160, 1600, 20_000).unwrap().budget, 16_000);
        assert!(pop.budget(200, 2000, 20_000).is_none());
        assert!(pop.budget(usize::MAX, 600, 20_000).is_none());
        assert!(pop.budget(60, 600, 9_000).is_none());
        assert!(pop.budget(60, 600, 10_000).is_none());
        assert!(pop.budget(60, 20_001, 20_001).is_none());
        pop.passing = 1_143_393;
        assert_eq!(pop.budget(60, 600, 20_000).unwrap().budget, 19_106);
        assert!(pop.budget(160, 1600, 20_000).is_none());
        pop.passing = 100;
        assert!(pop.budget(60, 600, 20_000).is_none());
    }

    #[test]
    fn eligible_budget_keeps_a_weak_match_fallback_after_physical_pruning() {
        let pop = Population {
            passing: 2_182_987,
            entries: 2_184_502,
            postings: 24_830,
            nearest_placeholder: None,
            pruned: true,
        };
        let depth = fallback(true, pop.postings, 1_243);
        assert_eq!(depth, 20_000);
        assert_eq!(pop.budget(60, 600, depth).unwrap().budget, 10_000);
        assert_eq!(fallback(false, pop.postings, 1_243), 1_243);
        assert_eq!(fallback(true, 200, 100), 200);
        assert_eq!(fallback(true, 100_000, 40_000), 40_000);
    }

    #[test]
    fn eligible_budget_leaves_clean_empty_and_explicit_full_depth_alone() {
        let mut pop = Population {
            passing: 100,
            entries: 100,
            postings: 10,
            nearest_placeholder: None,
            pruned: false,
        };
        assert!(pop.budget(1, 1, 20).is_none());
        pop.nearest_placeholder = Some(1.0);
        assert_eq!(pop.budget(1, 1, 20).unwrap().budget, 1);
        assert!(pop.budget(1, 10, 20).is_none());
        assert!(pop.budget(1, 5, 5).is_none());
        pop.passing = 0;
        assert!(pop.budget(1, 1, 20).is_none());
    }
}
