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

#[derive(Default)]
struct Population {
    passing: u64,
    entries: u64,
    postings: usize,
    nearest_placeholder: Option<f32>,
    pruned: bool,
}

impl Population {
    fn budget(&self, requested: usize, physical: usize) -> Option<Estimate> {
        let nearest = match self.nearest_placeholder {
            Some(score) => score,
            None if self.pruned => f32::INFINITY,
            None => return None,
        };
        if self.passing == 0 || self.entries == 0 || self.postings == 0 {
            return None;
        }
        let selectivity = self.passing as f64 / self.entries as f64;
        let budget = filtered_f32_knn_budget(requested, self.postings, Some(selectivity));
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
        let q = source.query;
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
                .reader
                .knn_centroid_scores_for(source.field, source.query, &[first], 0.0)
                .is_some_and(|scores| scores.first().is_some_and(|&d| d <= MAX_DISTANCE))
        })
}

/// Use all the probed columns, including already-clean ones. Their indexed
/// rows form the denominator. Extra user filters and tombstones still
/// reduce the numerator, preserving selectivity widening for narrow scopes.
fn population(
    sources: &[ColumnPlanSource<'_>],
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
            if let Some(p) = reader.knn_placeholder_estimate(source.field, source.query.len()) {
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
    let fallback = fallback(pruned, sources.iter().map(|s| s.postings).sum(), physical);
    // A physical rewrite already reduced the planner's ordinary budget.
    // Guard it even if inference on legacy lists has been turned off.
    let estimate = if infer_placeholders {
        population(sources, passing).and_then(|p| p.budget(requested, fallback))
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
    fn eligible_budget_counts_both_lists_and_entries_and_keeps_scope_widening() {
        let mut pop = Population {
            passing: 2_182_987,
            entries: 2_184_502,
            postings: 24_830,
            nearest_placeholder: Some(1.0),
            pruned: false,
        };
        let estimate = pop.budget(600, 20_000).unwrap();
        assert_eq!(estimate.budget, 1_243);
        assert!(estimate.accepts(0.999));
        assert!(!estimate.accepts(1.0));
        assert!(!estimate.accepts(1.1));
        assert!(!estimate.accepts(f32::NAN));
        pop.passing = 1_143_393;
        assert_eq!(pop.budget(2000, 20_000).unwrap().budget, 3822);
        pop.passing = 100;
        assert_eq!(pop.budget(600, 20_000).unwrap().budget, 9936);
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
        assert_eq!(pop.budget(600, depth).unwrap().budget, 1_243);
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
        assert!(pop.budget(1, 20).is_none());
        pop.nearest_placeholder = Some(1.0);
        assert!(pop.budget(10, 20).is_none());
        assert!(pop.budget(5, 5).is_none());
        pop.passing = 0;
        assert!(pop.budget(1, 20).is_none());
    }
}
