//! Multi-pod ingest membership heartbeat and rendezvous shard placement
//! (sharding v2 P2-2).
//!
//! When `KOSHA_INGEST_PLACEMENT=rendezvous`, each ingest pod heartbeats into
//! `kosha.ingest_members` every `KOSHA_INGEST_HEARTBEAT_MS` (default 5000 ms)
//! with its advertised base URL (`KOSHA_INGEST_ADVERTISE_ADDR`) and computes
//! deterministic rendezvous (HRW) ownership over live members for **shard
//! namespaces only** (`.../_shard-XXXX`). Ordinary unsharded namespaces keep
//! lazy acquisition as before.
//!
//! Planned handoff: when a shard's rendezvous owner shifts to another live
//! member (or on SIGTERM), the outgoing holder flushes and publishes the shard
//! before releasing its writer lease so the successor starts clean.

use std::time::Duration;

use kosha_core::{IngestMember, NamespaceId};

use crate::AppState;

/// Default heartbeat interval for `KOSHA_INGEST_HEARTBEAT_MS`.
pub(crate) const DEFAULT_HEARTBEAT_MS: u64 = 5_000;

/// Ingest placement mode (`KOSHA_INGEST_PLACEMENT`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PlacementMode {
    /// Disabled (default): lazy single-pod lease acquisition.
    Off,
    /// Rendezvous (HRW) hashing over live rows in `kosha.ingest_members` for
    /// shard namespaces only.
    Rendezvous,
}

impl PlacementMode {
    pub(crate) fn from_raw(raw: Option<&str>) -> Result<Self, String> {
        match raw.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
            None | Some("" | "off" | "disabled" | "false" | "0") => Ok(Self::Off),
            Some("rendezvous") => Ok(Self::Rendezvous),
            Some(other) => Err(format!(
                "invalid KOSHA_INGEST_PLACEMENT={other:?}; expected 'off' or 'rendezvous'"
            )),
        }
    }
}

/// Resolved placement settings for this ingest pod.
#[derive(Debug, Clone)]
pub(crate) struct PlacementConfig {
    pub(crate) mode: PlacementMode,
    pub(crate) member: Option<IngestMember>,
    pub(crate) heartbeat: Duration,
    pub(crate) member_ttl: Duration,
}

impl PlacementConfig {
    pub(crate) fn from_env(scheme: &str) -> Result<Self, String> {
        let mode =
            PlacementMode::from_raw(std::env::var("KOSHA_INGEST_PLACEMENT").ok().as_deref())?;
        let heartbeat_ms = std::env::var("KOSHA_INGEST_HEARTBEAT_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|ms| *ms > 0)
            .unwrap_or(DEFAULT_HEARTBEAT_MS)
            .max(250);
        let heartbeat = Duration::from_millis(heartbeat_ms);
        let member_ttl = heartbeat.saturating_mul(3);

        let advertise = std::env::var("KOSHA_INGEST_ADVERTISE_ADDR")
            .ok()
            .map(|v| v.trim().trim_end_matches('/').to_string())
            .filter(|v| !v.is_empty())
            .or_else(|| {
                std::env::var("POD_IP")
                    .ok()
                    .filter(|ip| !ip.is_empty())
                    .map(|ip| {
                        let port =
                            std::env::var("KOSHA_HTTP_PORT").unwrap_or_else(|_| "8080".into());
                        format!("{scheme}://{ip}:{port}")
                    })
            });

        let member_id = std::env::var("HOSTNAME")
            .ok()
            .filter(|h| !h.is_empty())
            .or_else(|| {
                std::env::var("KOSHA_WAL_WRITER_ID")
                    .ok()
                    .filter(|w| !w.is_empty())
            })
            .unwrap_or_else(|| format!("kosha-ingest-{}", std::process::id()));
        let wal_writer_id = std::env::var("KOSHA_WAL_WRITER_ID")
            .ok()
            .filter(|w| !w.is_empty());

        let member = advertise.map(|address| IngestMember {
            member_id,
            address,
            wal_writer_id,
        });
        Ok(Self {
            mode,
            member,
            heartbeat,
            member_ttl,
        })
    }

    pub(crate) fn advertise_address(&self) -> Option<String> {
        self.member.as_ref().map(|m| m.address.clone())
    }

    pub(crate) fn is_rendezvous(&self) -> bool {
        self.mode == PlacementMode::Rendezvous && self.member.is_some()
    }
}

/// True when `ns` is a shard namespace (`.../_shard-XXXX`) managed by
/// rendezvous placement; unsharded namespaces keep lazy acquisition.
pub(crate) fn is_managed_shard(ns: &NamespaceId) -> bool {
    kosha_core::sharding::shard_index_of(ns).is_some()
}

/// Deterministic 64-bit HRW score for `(shard_namespace, member_id)`.
fn rendezvous_weight(shard_namespace: &str, member_id: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in shard_namespace.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^= 0xff;
    h = h.wrapping_mul(0x0000_0100_0000_01b3);
    for &b in member_id.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    // SplitMix64 finalizer for uniform avalanche across member ids with
    // shared prefixes (e.g. `kosha-ingest-0`, `kosha-ingest-1`, ...).
    let mut z = h.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Rendezvous (Highest Random Weight) owner of `shard_namespace` among
/// `live_members`. Ties break deterministically by `member_id`.
pub(crate) fn rendezvous_owner<'a>(
    shard_namespace: &str,
    live_members: &'a [IngestMember],
) -> Option<&'a IngestMember> {
    live_members.iter().max_by(|a, b| {
        rendezvous_weight(shard_namespace, &a.member_id)
            .cmp(&rendezvous_weight(shard_namespace, &b.member_id))
            .then_with(|| a.member_id.cmp(&b.member_id))
    })
}

/// One placement reconciliation pass:
/// 1. Heartbeat this pod into `kosha.ingest_members`.
/// 2. Read live members.
/// 3. For every known shard namespace:
///    - If this pod wins rendezvous, acquire/extend its lease.
///    - If this pod holds a lease on a shard another live member now wins,
///      perform a planned handoff (flush, publish, release).
pub(crate) fn reconcile_once(state: &AppState) {
    if !state.placement.is_rendezvous() || !state.writer_leases.enabled() {
        return;
    }
    let Some(self_member) = state.placement.member.as_ref() else {
        return;
    };
    if let Err(e) = state.writer_leases.heartbeat_member(
        self_member,
        state.placement.member_ttl,
        &state.controller,
    ) {
        eprintln!("WARN: ingest placement heartbeat failed: {e}");
        return;
    }
    let live_members = match state.writer_leases.list_live_members(&state.controller) {
        Ok(members) => members,
        Err(e) => {
            eprintln!("WARN: ingest placement list_live_members failed: {e}");
            return;
        }
    };
    if live_members.is_empty() {
        return;
    }

    // Reconcile shard namespaces we currently hold: planned handoff for any
    // shard that now belongs to a peer.
    let held_shards: Vec<NamespaceId> = state
        .writer_leases
        .held_namespaces()
        .into_iter()
        .filter(is_managed_shard)
        .collect();
    for shard in held_shards {
        if let Some(owner) = rendezvous_owner(&shard.0, &live_members) {
            if owner.member_id != self_member.member_id {
                planned_handoff_shard(state, &shard);
            }
        }
    }

    // Proactively acquire leases for known shard namespaces that rendezvous
    // assigns to this pod.
    let all_namespaces = state.controller.lock().unwrap().list_namespaces();
    for ns in all_namespaces {
        if !is_managed_shard(&ns) {
            continue;
        }
        if let Some(owner) = rendezvous_owner(&ns.0, &live_members) {
            if owner.member_id == self_member.member_id {
                let _ = state.writer_leases.token(&ns, &state.controller);
            }
        }
    }
}

/// Planned handoff of a single shard: flush & publish any buffered writes,
/// then release the lease so the next owner starts clean.
pub(crate) fn planned_handoff_shard(state: &AppState, shard: &NamespaceId) {
    if state.indexer.manifest_version(shard).is_some() || state.indexer.pending_doc_count(shard) > 0
    {
        if let Err(e) = crate::flush_and_publish_namespace(state, shard) {
            eprintln!(
                "WARN: planned handoff flush/publish failed for {}: {e}",
                shard.0
            );
        }
    }
    state.writer_leases.release(shard, &state.controller);
}

/// Graceful SIGTERM handoff: flush & publish every held shard, release all
/// leases, and deregister this pod from `kosha.ingest_members`. A shard
/// whose flush [`crate::shutdown_flush_refusal`] refuses (one that would end
/// past `deadline`, the shutdown budget, or that still needs recovery
/// hydration) has its lease released without the flush: its buffered
/// writes stay in the WAL for the next owner.
pub(crate) fn shutdown_handoff(state: &AppState, deadline: std::time::Instant) {
    if !state.placement.is_rendezvous() {
        return;
    }
    let held_shards: Vec<NamespaceId> = state
        .writer_leases
        .held_namespaces()
        .into_iter()
        .filter(is_managed_shard)
        .collect();
    for shard in held_shards {
        if crate::shutdown_flush_refusal(state, &shard, deadline).is_none() {
            planned_handoff_shard(state, &shard);
        } else {
            state.writer_leases.release(&shard, &state.controller);
        }
    }
    if let Some(self_member) = state.placement.member.as_ref() {
        let _ = state
            .writer_leases
            .remove_member(&self_member.member_id, &state.controller);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn members(n: usize) -> Vec<IngestMember> {
        (0..n)
            .map(|i| IngestMember {
                member_id: format!("kosha-ingest-{i}"),
                address: format!("http://10.0.0.{}:8080", 10 + i),
                wal_writer_id: Some(format!("kosha-ingest-{i}")),
            })
            .collect()
    }

    #[test]
    fn rendezvous_moves_only_departed_members_keys() {
        let before = members(4);
        let departed = before[2].member_id.clone();
        let after: Vec<IngestMember> = before
            .iter()
            .filter(|m| m.member_id != departed)
            .cloned()
            .collect();

        let mut departed_count = 0usize;
        for i in 0..1_000 {
            let key = format!("acme/corpus-{}/_shard-{:04}", i / 8, i % 8);
            let owner_before = rendezvous_owner(&key, &before).unwrap();
            let owner_after = rendezvous_owner(&key, &after).unwrap();
            if owner_before.member_id == departed {
                departed_count += 1;
                assert_ne!(owner_after.member_id, departed);
            } else {
                assert_eq!(
                    owner_before.member_id, owner_after.member_id,
                    "key {key} moved from live member {} to {}",
                    owner_before.member_id, owner_after.member_id
                );
            }
        }
        assert!(
            departed_count > 150,
            "expected ~250 departed keys, got {departed_count}"
        );
    }

    #[test]
    fn rendezvous_balance_within_15pct() {
        let k = 4usize;
        let ms = members(k);
        let total = 2_000usize;
        let ideal = total as f64 / k as f64;
        let mut counts = std::collections::HashMap::<String, usize>::new();
        for i in 0..total {
            let key = format!("acme/ns-{}/_shard-{:04}", i / 16, i % 16);
            let owner = rendezvous_owner(&key, &ms).unwrap();
            *counts.entry(owner.member_id.clone()).or_default() += 1;
        }
        assert_eq!(counts.len(), k);
        for (id, count) in &counts {
            let deviation = (*count as f64 - ideal).abs() / ideal;
            assert!(
                deviation <= 0.15,
                "member {id} got {count} keys (ideal {ideal}, deviation {:.1}%): {counts:?}",
                deviation * 100.0
            );
        }
    }

    #[test]
    fn placement_only_manages_shard_namespaces() {
        assert!(is_managed_shard(&NamespaceId(
            "acme/big/_shard-0000".into()
        )));
        assert!(is_managed_shard(&NamespaceId(
            "acme/big/_shard-0007".into()
        )));
        assert!(!is_managed_shard(&NamespaceId("acme/big".into())));
        assert!(!is_managed_shard(&NamespaceId("acme/small".into())));
    }
}
