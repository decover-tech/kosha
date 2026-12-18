//! Bounded scatter/gather for planned exact sidecar reads.
use super::{AdmissionPermit, KnnBatchFetch, KnnPlan, SearchPhaseStats};
use kosha_core::{KnnQuery, KoshaError};
use rayon::prelude::*;
use std::time::Instant;

const MAX_READS: usize = 256;
const MAX_BYTES: u64 = 32 << 20;

pub(super) fn score(
    plan: &mut KnnPlan,
    knn: &KnnQuery,
    fetch: KnnBatchFetch<'_>,
    permit: &AdmissionPermit,
    batch: Option<&super::MsearchRecords>,
    stats: &mut SearchPhaseStats,
) -> Result<(), KoshaError> {
    let selections = std::mem::take(&mut plan.exact_reads);
    let (mut segment, mut offset) = (0, 0);
    while segment < selections.len() {
        permit.check_deadline("exact kNN window")?;
        let mut jobs = Vec::new();
        let mut reads = Vec::new();
        let (mut bytes, mut count) = (0, 0);
        while segment < selections.len() && jobs.len() < MAX_READS {
            let (id, selection) = &selections[segment];
            let start = offset;
            let missing = selection.missing();
            while let Some(&(lo, hi)) = missing.get(offset) {
                if count == MAX_READS || bytes + (hi - lo) > MAX_BYTES {
                    break;
                }
                bytes += hi - lo;
                count += 1;
                offset += 1;
            }
            if start < offset {
                reads.push(selection.read(start..offset));
            } else if !missing.is_empty() {
                // A single run is capped below MAX_BYTES by DocVectors.
                if jobs.is_empty() {
                    return Err(KoshaError::Overloaded(
                        "oversized exact vector range".into(),
                    ));
                }
                break;
            }
            jobs.push((id, selection, start..offset));
            if offset < missing.len() {
                break;
            }
            segment += 1;
            offset = 0;
        }
        let started = Instant::now();
        let _holds = if reads.is_empty() {
            None
        } else {
            stats.knn_exact_windows += 1;
            stats.knn_exact_ranges += count;
            Some(fetch(&reads))
        };
        stats.knn_exact_fetch_ms += started.elapsed().as_secs_f64() * 1e3;
        permit.check_deadline("scoring hydrated exact kNN windows")?;
        let local = Instant::now();
        // Keep holds alive through the last worker. An unreadable planned
        // range fails the request rather than returning a partial top-k.
        let results = jobs
            .into_par_iter()
            .map(|(id, selection, indices)| {
                permit.check_deadline("scoring an exact kNN segment")?;
                Ok((
                    id,
                    selection
                        .score_in_batch(indices, &knn.vector, knn.k, batch.map(|b| &b.norms))
                        .map_err(|e| e.to_string()),
                ))
            })
            .collect::<Result<Vec<_>, KoshaError>>()?;
        for (id, result) in results {
            // A failed window poisons the segment, including previously
            // scored windows. score_segment reports the usual lost segment.
            match (plan.exact_results.get_mut(id), result) {
                (Some(Ok(previous)), Ok(next)) => previous.merge_sidecar(next, knn.k),
                (Some(Err(_)), _) => (),
                (_, outcome) => {
                    plan.exact_results.insert(id.clone(), outcome);
                }
            }
        }
        stats.knn_exact_local_ms += local.elapsed().as_secs_f64() * 1e3;
    }
    Ok(())
}
