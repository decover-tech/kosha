//! Paired recall of filtered i8 ANN against an independent exhaustive scorer.
//!
//! Larger local profile (synthetic in-process timings, no object store):
//! RAYON_NUM_THREADS=4 cargo test --locked --release -p kosha-query \
//!   --test eligible_budget_recall -- --ignored --nocapture
//!
//! Each block of eight rows contains one real vector, six legacy e1 placeholders,
//! and one missing vector. The corpus therefore has roughly the White River
//! placeholder ratio. Distances, dimensions and list counts are synthetic.

use std::{collections::HashSet, time::Instant};

use kosha_core::{
    Bm25Params, DocumentId, Field, Manifest, ManifestEntry, NamespaceId, SearchQuery, SegmentId,
    VectorQuantization,
};
use kosha_query::Searcher;
use kosha_segment::{SegmentReader, SegmentWriter, VectorQuantizationConfig, VectorStoreMode};
use serde_json::json;

const DIM: usize = 64;
const K: usize = 10;

fn point(seed: usize, jitter: f32) -> Vec<f32> {
    fn sample(state: &mut u64) -> f32 {
        *state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (*state >> 40) as f32 / (1u32 << 23) as f32 - 1.0
    }
    let mut state = (seed as u64).wrapping_mul(0x9e3779b97f4a7c15);
    let mut topic = (64.0 * (1.0 + sample(&mut state))) as u64;
    (0..DIM)
        .map(|_| sample(&mut topic) + jitter * sample(&mut state))
        .collect()
}

struct Fixture {
    ns: NamespaceId,
    manifest: Manifest,
    // Only live, explicitly embedded rows. Compute truth without reading
    // either index, its postings, the engine's filters or its quantized scores.
    live: Vec<(usize, Vec<f32>)>,
    searchers: [Searcher; 2],
    pruned: bool,
    _dir: tempfile::TempDir,
}

fn scoped(id: usize) -> bool {
    (id / 8).is_multiple_of(4)
}

impl Fixture {
    fn build(segments: usize, rows: usize, pruned: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let ns = NamespaceId("recall".into());
        let mut manifest = Manifest {
            version: 1,
            ..Default::default()
        };
        let mut live = Vec::new();
        let mut e1 = vec![0.0; DIM];
        e1[0] = 1.0;
        for s in 0..segments {
            let segment_id = SegmentId(format!("s{s}"));
            let mut writer = SegmentWriter::new(
                segment_id.clone(),
                dir.path().join(&ns.0).join(&segment_id.0),
            )
            .with_vector_store_mode(VectorStoreMode::Sidecar)
            .with_vector_quantization(VectorQuantizationConfig::all(VectorQuantization::I8));
            for seq in 0..rows {
                let id = s * rows + seq;
                let real = id.is_multiple_of(8);
                let mut fields = vec![
                    Field::boolean("__hasVector", real),
                    Field::keyword("scope", if scoped(id) { "in" } else { "out" }),
                ];
                if real {
                    let vector = point(id / 8, 0.45);
                    if (id / 8).is_multiple_of(97) {
                        manifest
                            .tombstones
                            .entry(segment_id.clone())
                            .or_default()
                            .insert(seq as u32);
                    } else {
                        live.push((id, vector.clone()));
                    }
                    fields.push(Field::vector("vector", vector));
                } else if id % 8 != 7 {
                    fields.push(Field::vector("vector", e1.clone()));
                }
                writer.add_document(DocumentId(id.to_string()), fields);
            }
            writer.finalize(Bm25Params::default()).unwrap();
            if pruned {
                let path = dir.path().join(&ns.0).join(&segment_id.0);
                let plan = SegmentReader::plan_prune_placeholder_vectors(&path, "vector", false)
                    .unwrap()
                    .expect("the synthetic corpus must contain pure e1 lists");
                let bytes = std::fs::read(path.join(&plan.idx_file)).unwrap();
                let result =
                    SegmentReader::apply_prune_placeholder_vectors(&path, &plan, |s, e| {
                        Ok(bytes[s as usize..e as usize].to_vec())
                    })
                    .unwrap();
                assert!(result.kept_vectors < result.old_vectors);
                assert!(result.kept_vectors as usize >= rows / 8);
            }
            manifest.segments.push(ManifestEntry {
                segment_id,
                doc_count: rows as u32,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
            });
        }
        let searchers = [false, true].map(|eligible| {
            Searcher::new(dir.path().to_owned())
                .with_knn_exact_policy(0, 0.0)
                .with_knn_exact_cost_model(false)
                .with_knn_adaptive_exact_max_bytes(0)
                .with_knn_filtered_global_rescore(true)
                .with_knn_eligible_budget(eligible)
        });
        Self {
            ns,
            manifest,
            live,
            searchers,
            pruned,
            _dir: dir,
        }
    }

    fn measure(&self, case: &str, candidates: usize, count: usize) -> [Vec<Trial>; 2] {
        let narrow = case == "scoped";
        let allowed: HashSet<usize> = self
            .live
            .iter()
            .map(|(id, _)| *id)
            .filter(|id| !narrow || scoped(*id))
            .collect();
        let mut trials = [Vec::new(), Vec::new()];
        for j in 0..count {
            let mut vector = point(7_000_000 + j, 0.45);
            // A shifted query has no shared topic with the corpus. The e1
            // stress case ranks the ineligible placeholder lists first.
            if case == "shifted" {
                vector = point(8_000_000 + j, 100.0);
            } else if case == "near_e1" {
                vector[0] = 25.0;
            }
            let mut truth: Vec<_> = self
                .live
                .iter()
                .filter(|(id, _)| allowed.contains(id))
                .map(|(id, v)| (*id, kosha_vector_spfresh::cosine_similarity(&vector, v)))
                .collect();
            truth.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            let target = &truth[..K];
            let has_vector = json!({"term":{"__hasVector":"true"}});
            let filter = if narrow {
                json!({"bool":{"must":[has_vector, {"term":{"scope":"in"}}]}})
            } else {
                has_vector
            };
            let mut query: SearchQuery = serde_json::from_value(json!({
                "query_text":"", "max_results":K,
                "knn":{"field":"vector", "vector":vector, "k":K,
                       "num_candidates": candidates, "filter": filter}
            }))
            .unwrap();
            query.source_excludes = Some(vec!["vector".to_owned()]);
            // Both arms see the same index. Alternate order and warm both
            // before the timed pair, including the decoded posting cache.
            let mut fallback_ids = None;
            for round in 0..3 {
                for arm in [j % 2, 1 - j % 2] {
                    let start = Instant::now();
                    let (response, stats) = self.searchers[arm]
                        .search_with_stats(
                            &self.ns,
                            &self.manifest,
                            &query,
                            Some(&self.manifest.tombstones),
                        )
                        .unwrap();
                    let micros = start.elapsed().as_micros();
                    assert_eq!(response.knn_mode.as_deref(), Some("ann"));
                    assert_eq!(response.knn_degraded_segments, Some(0));
                    assert_eq!(stats.knn_filtered_candidates, Some(allowed.len() as u64));
                    let ids: HashSet<_> = response
                        .results
                        .iter()
                        .map(|h| h.doc_id.0.parse::<usize>().unwrap())
                        .collect();
                    assert!(
                        ids.is_subset(&allowed),
                        "{case}/{j} leaked an ineligible hit"
                    );
                    assert_eq!(ids.len(), K);
                    if round == 2 {
                        if !self.pruned && matches!(case, "near_e1" | "shifted") {
                            // On weak matches or when placeholders win, the
                            // reduced cutoff must fall back to the full plan.
                            let ranked: Vec<_> =
                                response.results.iter().map(|h| h.doc_id.clone()).collect();
                            if let Some(prior) = fallback_ids.replace(ranked.clone()) {
                                assert_eq!(prior, ranked, "fallback changed ranking for query {j}");
                            }
                        }
                        let hits = target.iter().filter(|(id, _)| ids.contains(id)).count();
                        let probes = stats.knn_postings_probed;
                        println!(
                            "pruned={} case={case} query={j} candidates={candidates} eligible={} hits={hits}/{K} probes={probes} us={micros}",
                            self.pruned, arm == 1
                        );
                        trials[arm].push(Trial {
                            hits,
                            probes,
                            micros,
                        });
                    }
                }
            }
        }
        for (arm, runs) in trials.iter().enumerate() {
            let mut times: Vec<_> = runs.iter().map(|r| r.micros).collect();
            times.sort_unstable();
            let worst = runs.iter().map(|r| r.hits).min().unwrap();
            let probes = runs.iter().map(|r| r.probes).sum::<usize>() as f64 / count as f64;
            println!("summary pruned={} case={case} candidates={candidates} eligible={} n={count} mean_recall={:.4} worst_hits={worst}/{K} mean_probes={probes:.1} p50_us={} p95_us={}",
                self.pruned, arm==1, recall(runs), times[(count-1)/2], times[(count*95).div_ceil(100)-1]);
        }
        trials
    }
}

struct Trial {
    hits: usize,
    probes: usize,
    micros: u128,
}

fn recall(runs: &[Trial]) -> f64 {
    runs.iter().map(|r| r.hits).sum::<usize>() as f64 / (runs.len() * K) as f64
}

#[test]
fn eligible_budget_reduces_work_on_filtered_i8() {
    let fixture = Fixture::build(4, 8192, false);
    let [old, new] = fixture.measure("broad", K, 6);
    assert!(new.iter().map(|r| r.probes).sum::<usize>() < old.iter().map(|r| r.probes).sum());
    assert!(recall(&new) >= 0.90);
    fixture.measure("scoped", K, 2);
    fixture.measure("shifted", K, 2);
    fixture.measure("near_e1", K, 2);
}

#[test]
#[ignore = "larger local recall and work profile"]
fn profile_eligible_budget() {
    let mut reference = std::collections::HashMap::new();
    for pruned in [false, true] {
        let fixture = Fixture::build(12, 32_768, pruned);
        // Sweep a scaled floor and the backend's 10*k request. Report losses
        // even when an aggregate mean would hide a failed individual query.
        for candidates in [K, 10 * K] {
            for case in ["broad", "scoped", "shifted", "near_e1"] {
                let [physical, eligible] = fixture.measure(case, candidates, 24);
                if !pruned {
                    reference.insert((case, candidates), recall(&physical));
                }
                // At the adapter's 10*k depth reject a drop in aggregate
                // recall on this deterministic corpus. Keep k as a stress
                // report so small-budget tradeoffs remain visible.
                if candidates == 10 * K {
                    let baseline = reference[&(case, candidates)];
                    assert!(recall(&eligible) >= baseline, "{case}: recall regressed");
                    if pruned {
                        // Physical cleanup must be safe even if estimation
                        // of remaining placeholders is disabled.
                        assert!(recall(&physical) >= baseline, "{case}: cleanup regressed");
                        assert!(recall(&physical) >= 0.99, "{case}: weak cleanup recall");
                    }
                }
            }
        }
    }
}
