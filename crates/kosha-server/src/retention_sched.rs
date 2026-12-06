//! Background whole-segment retention scheduler (ILM equivalent, #708).
//!
//! Periodically scans namespaces carrying `NamespaceSchema::retention` and
//! drops every segment whose `max(field) < now - max_age` from the manifest in
//! a single atomic CAS publish — zero tombstones, zero hydration, and zero
//! compaction I/O. Existing local and S3 segment GC reclaim the retired files.

use std::sync::Arc;
use std::time::Duration;

use kosha_core::NamespaceId;

use crate::{unix_millis, AppState};

/// Default sweep interval (60 seconds). Set `KOSHA_RETENTION_INTERVAL_MS=0`
/// to disable automatic background retention sweeps.
pub(crate) const DEFAULT_RETENTION_INTERVAL_MS: u64 = 60_000;

pub(crate) fn retention_interval_ms() -> u64 {
    std::env::var("KOSHA_RETENTION_INTERVAL_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(DEFAULT_RETENTION_INTERVAL_MS)
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct RetentionTickSummary {
    pub namespaces_checked: usize,
    pub segments_expired: usize,
    pub bytes_expired: u64,
    pub oldest_retained_ms: Option<i64>,
}

fn dir_bytes(path: &std::path::Path) -> u64 {
    std::fs::read_dir(path)
        .map(|entries| {
            entries
                .flatten()
                .filter_map(|e| e.metadata().ok())
                .filter(|m| m.is_file())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0)
}

/// Run one retention sweep across every namespace with an active
/// `RetentionPolicy`. On `Role::Indexer`, follows the control store first so
/// newly written segments are visible; on single-node writers, sweeps locally
/// owned namespaces directly.
pub(crate) fn run_retention_tick(state: &Arc<AppState>, now_ms: i64) -> RetentionTickSummary {
    let is_indexer = state.role == crate::role::Role::Indexer;
    if is_indexer {
        state.indexer_follow_all();
    }
    let mut summary = RetentionTickSummary::default();
    let namespaces: Vec<NamespaceId> = state.indexer.namespaces();

    for ns in namespaces {
        let Some(manifest) = state.indexer.manifest_shared(&ns) else {
            continue;
        };
        if manifest
            .schema
            .as_ref()
            .and_then(|s| s.retention.as_ref())
            .is_none()
        {
            continue;
        }
        // Sharded root manifests hold no segments; individual shard namespaces
        // inherit the root's schema and expire their own segments.
        if manifest.shards.is_some_and(|n| n > 1) {
            continue;
        }
        summary.namespaces_checked += 1;

        // Pre-compute approximate local segment sizes before dropping so
        // `kosha_retention_bytes_expired_total` can report reclaimed bytes.
        let sizes_before: std::collections::HashMap<String, u64> = manifest
            .segments
            .iter()
            .map(|e| {
                let dir = manifest.segment_dir(&state.data_dir, &ns, &e.segment_id);
                (e.segment_id.0.clone(), dir_bytes(&dir))
            })
            .collect();

        let outcome = match state.indexer.expire_segments_by_retention(&ns, now_ms) {
            Ok(outcome) => outcome,
            Err(e) => {
                eprintln!("WARN: retention expiry failed for {}: {e}", ns.0);
                continue;
            }
        };

        if let Some(oldest) = outcome.oldest_retained_ms {
            summary.oldest_retained_ms = Some(
                summary
                    .oldest_retained_ms
                    .map_or(oldest, |cur| cur.min(oldest)),
            );
        }

        if outcome.segments_dropped == 0 {
            continue;
        }

        let publish_res = if is_indexer {
            state.publish_namespace_unfenced(&ns)
        } else {
            state.publish_namespace(&ns)
        };
        if let Err(e) = publish_res {
            eprintln!("WARN: retention publish failed for {}: {e}", ns.0);
            continue;
        }

        let dropped_bytes: u64 = outcome
            .dropped_ids
            .iter()
            .filter_map(|id| sizes_before.get(&id.0).copied())
            .sum();
        summary.segments_expired += outcome.segments_dropped;
        summary.bytes_expired = summary.bytes_expired.saturating_add(dropped_bytes);
        state
            .metrics
            .record_retention_expiry(outcome.segments_dropped as u64, dropped_bytes);
    }

    if let Some(oldest) = summary.oldest_retained_ms {
        state
            .metrics
            .set_retention_oldest_timestamp_seconds(oldest.div_euclid(1000));
    }
    summary
}

impl AppState {
    pub(crate) fn spawn_retention_scheduler(self: &Arc<Self>) {
        // Run on pods responsible for lifecycle maintenance (standalone/ingest
        // writer or dedicated indexer); pure query pods never mutate manifests.
        if !(self.role.accepts_writes() || self.role == crate::role::Role::Indexer) {
            return;
        }
        let interval_ms = retention_interval_ms();
        if interval_ms == 0 {
            return;
        }
        let state = Arc::clone(self);
        std::thread::Builder::new()
            .name("kosha-retention".into())
            .spawn(move || loop {
                std::thread::sleep(Duration::from_millis(interval_ms));
                let _ = run_retention_tick(&state, unix_millis() as i64);
            })
            .expect("failed to spawn retention scheduler thread");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_core::{Document, DocumentId, Field, NamespaceSchema, RetentionPolicy, SearchQuery};

    /// #708 end-to-end: 35 daily segments with `max_age: "30d"` drops the 5
    /// expired segments in 1 CAS publish (0 tombstones, 0 compaction rewrites),
    /// records them in `Manifest::retired` for GC, filters straddling docs at
    /// query time, and increments Prometheus retention metrics.
    #[test]
    fn whole_segment_retention_drops_expired_segments_and_filters_straddling_queries() {
        let state = Arc::new(crate::tests::test_state());
        let ns = NamespaceId("default/logs-ilm".into());
        state
            .indexer
            .set_schema(
                &ns,
                NamespaceSchema {
                    retention: Some(RetentionPolicy {
                        field: Some("@timestamp".into()),
                        max_age: 30 * 86_400, // 30d
                    }),
                    ..Default::default()
                },
            )
            .unwrap();
        state.publish_namespace(&ns).unwrap();

        let base_ms = kosha_core::datetime::parse_epoch_millis("2026-11-01T00:00:00.000Z").unwrap();
        let day_ms = 86_400_000i64;
        for d in 0..35i64 {
            // Segment d holds two events: one at 06:00 and one at 18:00.
            let t1 =
                kosha_core::datetime::format_epoch_millis(base_ms + d * day_ms + 6 * 3_600_000);
            let t2 =
                kosha_core::datetime::format_epoch_millis(base_ms + d * day_ms + 18 * 3_600_000);
            state
                .indexer
                .index_documents(
                    ns.clone(),
                    vec![
                        Document {
                            id: DocumentId(format!("d{d}-am")),
                            fields: vec![
                                Field::date_val("@timestamp", t1),
                                Field::keyword("level", "info"),
                            ],
                        },
                        Document {
                            id: DocumentId(format!("d{d}-pm")),
                            fields: vec![
                                Field::date_val("@timestamp", t2),
                                Field::keyword("level", "info"),
                            ],
                        },
                    ],
                )
                .unwrap();
            state.indexer.flush_namespace(&ns).unwrap();
        }
        state.publish_namespace(&ns).unwrap();
        let version_before = state.indexer.manifest(&ns).unwrap().version;
        assert_eq!(state.indexer.manifest(&ns).unwrap().segments.len(), 35);

        // Set "now" to day 35 + 12:00 UTC => cutoff is day 5 + 12:00 UTC.
        // Days 0..5 (max <= day 4 18:00) are fully expired (5 segments).
        // Day 5 straddles cutoff (06:00 expired, 18:00 still live).
        let now_ms = base_ms + 35 * day_ms + 12 * 3_600_000;
        let summary = run_retention_tick(&state, now_ms);
        assert_eq!(summary.segments_expired, 5);
        assert!(summary.bytes_expired > 0);

        let manifest = state.indexer.manifest(&ns).unwrap().clone();
        // Exactly ONE manifest version bump, ZERO tombstones, 30 surviving segments.
        assert_eq!(manifest.version, version_before + 1);
        assert_eq!(manifest.segments.len(), 30);
        assert!(manifest.tombstones.is_empty());
        // Committed manifest in control store recorded all 5 dropped segments in `retired`.
        let committed = state
            .controller
            .lock()
            .unwrap()
            .manifest(&ns)
            .unwrap()
            .clone();
        assert_eq!(committed.segments.len(), 30);
        assert_eq!(committed.retired.len(), 5);

        // Query-time cutoff hides d5-am (06:00 < 12:00 cutoff) while keeping d5-pm (18:00 >= 12:00).
        let mut q: SearchQuery = serde_json::from_value(serde_json::json!({
            "query_text": "",
            "max_results": 100,
            "exact_total_hits": true,
            "filter": {"match_all": {}}
        }))
        .unwrap();
        assert!(kosha_core::apply_retention_cutoff(
            &mut q, &manifest, now_ms
        ));
        let res = state.searcher.search(&ns, &manifest, &q, None).unwrap();
        // 29 full days * 2 docs + 1 live doc (d5-pm) from straddling day 5 = 59 docs.
        assert_eq!(res.total_hits, 59);
        assert!(!res.results.iter().any(|r| r.doc_id.0 == "d5-am"));
        assert!(res.results.iter().any(|r| r.doc_id.0 == "d5-pm"));
    }
}
