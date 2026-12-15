//! Namespace pinning (#808): rendezvous (HRW) top-N replica placement,
//! over-commit capacity checking, per-replica readiness & QPS utilization
//! tracking, pinned-pool membership heartbeats, and cache release on unpin.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kosha_core::{NamespaceId, PinnedMember, PinnedReplicaState};

use crate::AppState;

/// Default heartbeat / reconciliation interval for `KOSHA_PINNED_HEARTBEAT_MS`.
pub(crate) const DEFAULT_HEARTBEAT_MS: u64 = 5_000;

/// Sliding window for per-namespace utilization (queries/sec per replica).
const QPS_WINDOW: Duration = Duration::from_secs(10);

/// Cache TTL on shared query pods for live pinned-member lookups.
const MEMBERS_CACHE_TTL: Duration = Duration::from_secs(1);

/// Configuration for a pinned-pool pod (`KOSHA_QUERY_POOL=pinned`).
#[derive(Debug, Clone)]
pub(crate) struct PinnedPoolConfig {
    pub member_id: String,
    pub advertise_addr: Option<String>,
    /// Explicit capacity override (`KOSHA_PINNED_POD_CAPACITY_BYTES`), or `0`
    /// to fall back to `cache.max_bytes()`.
    pub capacity_override_bytes: u64,
    pub heartbeat: Duration,
    pub member_ttl: Duration,
}

impl PinnedPoolConfig {
    pub(crate) fn from_env(_enabled: bool, scheme: &str) -> Self {
        let heartbeat_ms = std::env::var("KOSHA_PINNED_HEARTBEAT_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|ms| *ms > 0)
            .unwrap_or(DEFAULT_HEARTBEAT_MS)
            .max(250);
        let heartbeat = Duration::from_millis(heartbeat_ms);
        let member_ttl = heartbeat.saturating_mul(3);

        let advertise_addr = std::env::var("KOSHA_PINNED_ADVERTISE_ADDR")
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

        let member_id = std::env::var("POD_NAME")
            .ok()
            .filter(|h| !h.is_empty())
            .or_else(|| std::env::var("HOSTNAME").ok().filter(|h| !h.is_empty()))
            .unwrap_or_else(|| format!("kosha-query-pinned-{}", std::process::id()));

        let capacity_override_bytes = crate::warm::parse_budget(
            std::env::var("KOSHA_PINNED_POD_CAPACITY_BYTES")
                .ok()
                .as_deref(),
        )
        .unwrap_or(0);

        Self {
            member_id,
            advertise_addr,
            capacity_override_bytes,
            heartbeat,
            member_ttl,
        }
    }

    pub(crate) fn effective_capacity_bytes(&self, cache_max_bytes: u64) -> u64 {
        if self.capacity_override_bytes > 0 {
            self.capacity_override_bytes
        } else {
            cache_max_bytes
        }
    }
}

/// Deterministic 64-bit HRW score for `(namespace, member_id)`.
/// Uses FNV-1a + SplitMix64 avalanche so pod names with shared prefixes
/// (`kosha-query-pinned-0`, `-1`, ...) distribute uniformly.
pub(crate) fn rendezvous_weight(namespace: &str, member_id: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in namespace.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^= 0xff;
    h = h.wrapping_mul(0x0000_0100_0000_01b3);
    for &b in member_id.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let mut z = h.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Assign `namespace` to up to `replicas` live pinned pods using Rendezvous
/// (Highest Random Weight) hashing. Ties break deterministically by `member_id`.
pub(crate) fn rendezvous_assign<'a>(
    namespace: &str,
    replicas: u32,
    live_members: &'a [PinnedMember],
) -> Vec<&'a PinnedMember> {
    if replicas == 0 || live_members.is_empty() {
        return Vec::new();
    }
    let mut scored: Vec<(u64, &'a PinnedMember)> = live_members
        .iter()
        .map(|m| (rendezvous_weight(namespace, &m.member_id), m))
        .collect();
    scored.sort_by(|(wa, ma), (wb, mb)| wb.cmp(wa).then_with(|| mb.member_id.cmp(&ma.member_id)));
    scored
        .into_iter()
        .take(replicas as usize)
        .map(|(_, m)| m)
        .collect()
}

/// Whether `member_id` is assigned to hold `namespace` (with `replicas`).
/// When `live_members` is empty (static/single-pod pinned deployment without
/// Postgres member registration), every pinned pod holds every pinned namespace.
pub(crate) fn is_assigned_to(
    namespace: &str,
    replicas: u32,
    member_id: &str,
    live_members: &[PinnedMember],
) -> bool {
    if replicas == 0 {
        return false;
    }
    if live_members.is_empty() {
        return true;
    }
    rendezvous_assign(namespace, replicas, live_members)
        .iter()
        .any(|m| m.member_id == member_id)
}

/// Capacity violation returned when pinning a namespace would over-commit a
/// pinned pod's local disk cache (answered with `409 Conflict`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OvercommitError {
    pub member_id: String,
    pub required_bytes: u64,
    pub capacity_bytes: u64,
}

impl std::fmt::Display for OvercommitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "pinning would over-commit pinned pod '{}' ({} bytes required > {} bytes capacity)",
            self.member_id, self.required_bytes, self.capacity_bytes
        )
    }
}

/// Simulate rendezvous placement of all pinned namespaces after setting
/// `target_ns` to `proposed_replicas` (size `target_bytes`). Returns `Err` if
/// any pod assigned to `target_ns` would exceed its `capacity_bytes`.
pub(crate) fn check_overcommit(
    target_ns: &str,
    proposed_replicas: u32,
    target_bytes: u64,
    other_pinned: &[(String, u32, u64)],
    live_members: &[PinnedMember],
    fallback_capacity_bytes: u64,
) -> Result<(), OvercommitError> {
    if proposed_replicas == 0 {
        return Ok(());
    }
    if !live_members.is_empty() {
        let mut usage_by_pod: HashMap<&str, u64> = HashMap::new();
        for (ns, replicas, bytes) in other_pinned {
            if ns == target_ns || *replicas == 0 {
                continue;
            }
            for member in rendezvous_assign(ns, *replicas, live_members) {
                let entry = usage_by_pod.entry(member.member_id.as_str()).or_insert(0);
                *entry = entry.saturating_add(*bytes);
            }
        }
        let target_assigned = rendezvous_assign(target_ns, proposed_replicas, live_members);
        for member in target_assigned {
            let total = usage_by_pod
                .get(member.member_id.as_str())
                .copied()
                .unwrap_or(0)
                .saturating_add(target_bytes);
            if member.capacity_bytes > 0 && total > member.capacity_bytes {
                return Err(OvercommitError {
                    member_id: member.member_id.clone(),
                    required_bytes: total,
                    capacity_bytes: member.capacity_bytes,
                });
            }
        }
        return Ok(());
    }

    if fallback_capacity_bytes > 0 {
        let total: u64 = other_pinned
            .iter()
            .filter(|(ns, r, _)| ns != target_ns && *r > 0)
            .map(|(_, _, b)| *b)
            .fold(target_bytes, u64::saturating_add);
        if total > fallback_capacity_bytes {
            return Err(OvercommitError {
                member_id: "pinned-pool".to_string(),
                required_bytes: total,
                capacity_bytes: fallback_capacity_bytes,
            });
        }
    }
    Ok(())
}

/// Sliding-window queries/sec tracker per pinned namespace on this pod.
#[derive(Default)]
pub(crate) struct QpsTracker {
    windows: Mutex<HashMap<String, VecDeque<Instant>>>,
}

impl QpsTracker {
    pub(crate) fn record(&self, namespace: &str) {
        let now = Instant::now();
        let mut map = self.windows.lock().unwrap_or_else(|e| e.into_inner());
        let q = map.entry(namespace.to_string()).or_default();
        prune_old(q, now);
        q.push_back(now);
    }

    pub(crate) fn qps(&self, namespace: &str) -> f64 {
        let now = Instant::now();
        let mut map = self.windows.lock().unwrap_or_else(|e| e.into_inner());
        let Some(q) = map.get_mut(namespace) else {
            return 0.0;
        };
        prune_old(q, now);
        q.len() as f64 / QPS_WINDOW.as_secs_f64()
    }

    pub(crate) fn remove(&self, namespace: &str) {
        self.windows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(namespace);
    }
}

fn prune_old(q: &mut VecDeque<Instant>, now: Instant) {
    while let Some(&front) = q.front() {
        if now.duration_since(front) > QPS_WINDOW {
            q.pop_front();
        } else {
            break;
        }
    }
}

/// Per-pod pinning runtime state attached to `AppState`.
pub(crate) struct PinningRuntime {
    pub config: PinnedPoolConfig,
    /// Root namespaces currently held pinned in `self.cache` on this pod ->
    /// exact cache pin keys held (root + shard namespaces).
    local_pinned_keys: Mutex<HashMap<String, Vec<String>>>,
    /// Root namespace -> manifest version fully warmed on this pod.
    local_ready: Mutex<HashMap<String, u64>>,
    /// Observed QPS on this pinned pod per root namespace.
    pub qps: QpsTracker,
    /// Short-lived cache of live pinned members on shared pods.
    members_cache: Mutex<Option<(Instant, Vec<PinnedMember>)>>,
    /// Round-robin cursor across assigned replicas on shared pods.
    rr: AtomicUsize,
}

impl PinningRuntime {
    pub(crate) fn new(config: PinnedPoolConfig) -> Self {
        Self {
            config,
            local_pinned_keys: Mutex::new(HashMap::new()),
            local_ready: Mutex::new(HashMap::new()),
            qps: QpsTracker::default(),
            members_cache: Mutex::new(None),
            rr: AtomicUsize::new(0),
        }
    }

    pub(crate) fn next_rr(&self) -> usize {
        self.rr.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn locally_pinned_namespaces(&self) -> Vec<String> {
        self.local_pinned_keys
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect()
    }

    pub(crate) fn local_ready_version(&self, root_ns: &str) -> Option<u64> {
        self.local_ready
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(root_ns)
            .copied()
    }

    pub(crate) fn mark_local_ready(&self, root_ns: &str, version: u64) {
        self.local_ready
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(root_ns.to_string(), version);
    }

    pub(crate) fn clear_local_ready(&self, root_ns: &str) {
        self.local_ready
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(root_ns);
    }

    pub(crate) fn invalidate_members_cache(&self) {
        *self.members_cache.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Cached lookup of live pinned members (for shared-pod search routing).
    pub(crate) fn live_members_cached(&self, state: &AppState) -> Vec<PinnedMember> {
        {
            let guard = self.members_cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((at, members)) = guard.as_ref() {
                if at.elapsed() < MEMBERS_CACHE_TTL {
                    return members.clone();
                }
            }
        }
        let fetched = state
            .controller
            .lock()
            .unwrap()
            .list_live_pinned_members()
            .unwrap_or_default();
        *self.members_cache.lock().unwrap_or_else(|e| e.into_inner()) =
            Some((Instant::now(), fetched.clone()));
        fetched
    }
}

pub(crate) fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Ensure `root_ns` (and any shard namespaces) are pinned in `state.cache` so
/// disk LRU eviction never evicts their files. Idempotent.
pub(crate) fn hold_cache_pins(state: &AppState, root_ns: &NamespaceId) {
    let mut wanted = vec![root_ns.0.clone()];
    if let Some(shards) = state.indexer.shard_count(root_ns) {
        for shard in kosha_core::sharding::shard_namespaces(root_ns, shards) {
            wanted.push(shard.0);
        }
    }
    let mut map = state
        .pinning
        .local_pinned_keys
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let held = map.entry(root_ns.0.clone()).or_default();
    for key in wanted {
        if !held.contains(&key) {
            state.cache.pin(&key);
            held.push(key);
        }
    }
}

/// Release cache pins, evict local disk files, clear in-memory caches, and
/// delete this pod's readiness row for an unpinned (or reassigned) namespace.
pub(crate) fn release_pinned_namespace(state: &AppState, root_ns: &NamespaceId) {
    let held = state
        .pinning
        .local_pinned_keys
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&root_ns.0)
        .unwrap_or_default();
    for key in &held {
        state.cache.unpin(key);
    }
    // Evict every cached file under root_ns (also matches shards under
    // `<root_ns>/_shard-XXXX/...`) now that pins are released.
    let _ = state.cache.evict_prefix(&root_ns.0);
    for key in &held {
        if key != &root_ns.0 {
            let _ = state.cache.evict_prefix(key);
        }
        state.warming.ledger.retain_segments(key, &HashSet::new());
        state.warming.failures.retain_segments(key, &HashSet::new());
        state.warming.observed.lock().unwrap().remove(key);
        state.forget_namespace_caches(&NamespaceId(key.clone()));
    }
    state
        .warming
        .ledger
        .retain_segments(&root_ns.0, &HashSet::new());
    state.warming.observed.lock().unwrap().remove(&root_ns.0);
    state.forget_namespace_caches(root_ns);
    state.pinning.clear_local_ready(&root_ns.0);
    state.pinning.qps.remove(&root_ns.0);
    let _ = state
        .controller
        .lock()
        .unwrap()
        .remove_pinned_replica_state(&root_ns.0, &state.pinning.config.member_id);
}

/// Publish this pinned pod's heartbeat into `kosha.pinned_members`.
pub(crate) fn heartbeat_self(state: &AppState) -> Vec<PinnedMember> {
    if !state.pinned_pool {
        return Vec::new();
    }
    if let Some(ref address) = state.pinning.config.advertise_addr {
        let capacity_bytes = state
            .pinning
            .config
            .effective_capacity_bytes(state.cache.max_bytes().unwrap_or(0));
        let used_bytes = state.cache.total_size();
        let member = PinnedMember {
            member_id: state.pinning.config.member_id.clone(),
            address: address.clone(),
            capacity_bytes,
            used_bytes,
        };
        if let Err(e) = state
            .controller
            .lock()
            .unwrap()
            .heartbeat_pinned_member(&member, state.pinning.config.member_ttl)
        {
            eprintln!("WARN: pinned pool heartbeat failed: {e}");
        }
    }
    state
        .controller
        .lock()
        .unwrap()
        .list_live_pinned_members()
        .unwrap_or_default()
}

/// Reconcile this pinned pod against the control plane:
/// 1. Heartbeat membership into `kosha.pinned_members` and read live members.
/// 2. Discover every namespace from the control plane (so newly pinned
///    namespaces warm automatically with zero queries).
/// 3. For namespaces assigned to this pod via rendezvous: pin in cache, warm
///    100% locally BEFORE manifest swap, and report `ready = true` + QPS.
/// 4. For namespaces no longer pinned or reassigned to another pod: unpin and
///    release local cache + readiness row.
pub(crate) fn reconcile_pinned_pod(state: &AppState) {
    reconcile_pinned_pod_with_storage(state, state);
}

pub(crate) fn reconcile_pinned_pod_with_storage(
    state: &AppState,
    storage: &dyn crate::warm_run::WarmStorage,
) {
    if !state.pinned_pool {
        return;
    }
    let live_members = heartbeat_self(state);
    let member_id = state.pinning.config.member_id.clone();

    let all_namespaces = state.controller.lock().unwrap().list_namespaces();
    let mut should_hold_roots: HashSet<String> = HashSet::new();

    for ns in all_namespaces {
        // Shards follow their root namespace's pinning and placement.
        if kosha_core::sharding::shard_index_of(&ns).is_some() {
            continue;
        }
        let manifest = match state.controller.lock().unwrap().try_manifest_cloned(&ns) {
            Ok(Some(m)) => m,
            _ => continue,
        };
        let Some(pinning) = manifest.schema.as_ref().and_then(|s| s.pinning) else {
            continue;
        };
        if !is_assigned_to(&ns.0, pinning.replicas, &member_id, &live_members) {
            continue;
        }
        should_hold_roots.insert(ns.0.clone());

        let version = manifest.version;
        let already_ready = state.pinning.local_ready_version(&ns.0) == Some(version);
        if !already_ready {
            // Report warming state until every segment file is local on disk.
            let _ = state
                .controller
                .lock()
                .unwrap()
                .upsert_pinned_replica_state(&PinnedReplicaState {
                    namespace: ns.0.clone(),
                    member_id: member_id.clone(),
                    ready: false,
                    manifest_version: state.pinning.local_ready_version(&ns.0).unwrap_or(0),
                    qps: state.pinning.qps.qps(&ns.0),
                    updated_at_ms: unix_now_ms(),
                });
            // Warm all files BEFORE swapping the active manifest (no cold window).
            if state.warm_and_install_pinned_namespace(storage, &ns, manifest) {
                hold_cache_pins(state, &ns);
                state.pinning.mark_local_ready(&ns.0, version);
                let _ = state
                    .controller
                    .lock()
                    .unwrap()
                    .upsert_pinned_replica_state(&PinnedReplicaState {
                        namespace: ns.0.clone(),
                        member_id: member_id.clone(),
                        ready: true,
                        manifest_version: version,
                        qps: state.pinning.qps.qps(&ns.0),
                        updated_at_ms: unix_now_ms(),
                    });
            }
        } else {
            // Keep cache pins held and refresh observed QPS in control store.
            hold_cache_pins(state, &ns);
            let _ = state
                .controller
                .lock()
                .unwrap()
                .upsert_pinned_replica_state(&PinnedReplicaState {
                    namespace: ns.0.clone(),
                    member_id: member_id.clone(),
                    ready: true,
                    manifest_version: version,
                    qps: state.pinning.qps.qps(&ns.0),
                    updated_at_ms: unix_now_ms(),
                });
        }
    }

    // Release any namespace that was unpinned, deleted, or reassigned away.
    for prev in state.pinning.locally_pinned_namespaces() {
        if !should_hold_roots.contains(&prev) {
            println!("pinning: releasing unpinned/reassigned namespace '{prev}' on '{member_id}'");
            release_pinned_namespace(state, &NamespaceId(prev));
        }
    }
}

/// Remove this pinned pod from `kosha.pinned_members` on graceful shutdown.
pub(crate) fn shutdown_pinned_pod(state: &AppState) {
    if !state.pinned_pool {
        return;
    }
    let _ = state
        .controller
        .lock()
        .unwrap()
        .remove_pinned_member(&state.pinning.config.member_id);
}

/// Compute the JSON representation of `pinning` for `/metadata` and `/stats`,
/// including pool configuration, overall readiness `status`, `ready_replicas`,
/// `utilization` (queries/sec per replica), and per-replica states.
pub(crate) fn pinning_status_json(
    ns: &NamespaceId,
    manifest_version: u64,
    pinning: Option<kosha_core::Pinning>,
    state: &AppState,
) -> serde_json::Value {
    let Some(p) = pinning else {
        return serde_json::Value::Null;
    };
    let live_members = state
        .controller
        .lock()
        .unwrap()
        .list_live_pinned_members()
        .unwrap_or_default();
    let replica_states = state
        .controller
        .lock()
        .unwrap()
        .list_pinned_replica_states(&ns.0)
        .unwrap_or_default();

    let pool_configured =
        state.pinned_pool || state.pinned_pool_url.is_some() || !live_members.is_empty();
    let pool = if pool_configured {
        "pinned"
    } else {
        "unconfigured"
    };

    if !live_members.is_empty() {
        let assigned = rendezvous_assign(&ns.0, p.replicas, &live_members);
        let state_by_member: HashMap<&str, &PinnedReplicaState> = replica_states
            .iter()
            .map(|r| (r.member_id.as_str(), r))
            .collect();
        let mut ready_count = 0u32;
        let mut total_qps = 0.0f64;
        let mut replicas_json = Vec::with_capacity(assigned.len());
        for member in &assigned {
            let st = state_by_member.get(member.member_id.as_str()).copied();
            let ready = st.is_some_and(|s| s.ready && s.manifest_version >= manifest_version);
            if ready {
                ready_count += 1;
            }
            let qps = st.map_or(0.0, |s| s.qps);
            total_qps += qps;
            replicas_json.push(serde_json::json!({
                "member_id": member.member_id,
                "ready": ready,
                "manifest_version": st.map_or(0, |s| s.manifest_version),
                "qps": qps,
            }));
        }
        let status = if ready_count >= p.replicas {
            "ready"
        } else if ready_count > 0 {
            "degraded"
        } else {
            "warming"
        };
        let utilization = if p.replicas > 0 {
            total_qps / f64::from(p.replicas)
        } else {
            0.0
        };
        serde_json::json!({
            "replicas": p.replicas,
            "pool": pool,
            "status": status,
            "ready_replicas": ready_count,
            "utilization": utilization,
            "replica_states": replicas_json,
        })
    } else if state.pinned_pool {
        let ready_ver = state.pinning.local_ready_version(&ns.0);
        let ready = ready_ver.is_some_and(|v| v >= manifest_version);
        let qps = state.pinning.qps.qps(&ns.0);
        let ready_replicas = u32::from(ready);
        let status = if ready { "ready" } else { "warming" };
        let utilization = if p.replicas > 0 {
            qps / f64::from(p.replicas)
        } else {
            0.0
        };
        serde_json::json!({
            "replicas": p.replicas,
            "pool": pool,
            "status": status,
            "ready_replicas": ready_replicas,
            "utilization": utilization,
            "replica_states": [{
                "member_id": state.pinning.config.member_id,
                "ready": ready,
                "manifest_version": ready_ver.unwrap_or(0),
                "qps": qps,
            }],
        })
    } else {
        serde_json::json!({
            "replicas": p.replicas,
            "pool": pool,
            "status": if pool_configured { "warming" } else { "unconfigured" },
            "ready_replicas": 0,
            "utilization": 0.0,
            "replica_states": [],
        })
    }
}

/// Ordered candidate URLs for routing a search of pinned namespace `ns` from a
/// shared query pod: ready assigned replicas first (rotated round-robin so load
/// spreads across `N` replicas), then any remaining assigned live replicas, or
/// the static `KOSHA_PINNED_POOL_URL` when no live members are registered.
pub(crate) fn route_targets(ns: &NamespaceId, replicas: u32, state: &AppState) -> Vec<String> {
    let live_members = state.pinning.live_members_cached(state);
    if live_members.is_empty() {
        return state.pinned_pool_url.iter().cloned().collect();
    }
    let assigned = rendezvous_assign(&ns.0, replicas, &live_members);
    if assigned.is_empty() {
        return Vec::new();
    }
    let states = state
        .controller
        .lock()
        .unwrap()
        .list_pinned_replica_states(&ns.0)
        .unwrap_or_default();
    let ready_ids: HashSet<&str> = states
        .iter()
        .filter(|s| s.ready)
        .map(|s| s.member_id.as_str())
        .collect();

    let mut ready_addrs: Vec<String> = assigned
        .iter()
        .filter(|m| ready_ids.contains(m.member_id.as_str()))
        .map(|m| m.address.clone())
        .collect();
    let other_addrs: Vec<String> = assigned
        .iter()
        .filter(|m| !ready_ids.contains(m.member_id.as_str()))
        .map(|m| m.address.clone())
        .collect();

    if !ready_addrs.is_empty() {
        let start = state.pinning.next_rr() % ready_addrs.len();
        ready_addrs.rotate_left(start);
        ready_addrs.extend(other_addrs);
        ready_addrs
    } else {
        // No replica has reported ready yet: still try assigned replicas (or
        // let caller fall back if unreachable), rotating round-robin.
        let mut all = other_addrs;
        if !all.is_empty() {
            let start = state.pinning.next_rr() % all.len();
            all.rotate_left(start);
        }
        all
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_members(n: usize, cap: u64) -> Vec<PinnedMember> {
        (0..n)
            .map(|i| PinnedMember {
                member_id: format!("kosha-query-pinned-{i}"),
                address: format!("http://10.0.1.{}:8080", 10 + i),
                capacity_bytes: cap,
                used_bytes: 0,
            })
            .collect()
    }

    /// Property test (#808): adding or removing 1 pod among P pods moves at
    /// most ~1/P of replica assignments, and never shuffles unaffected pods.
    #[test]
    fn rendezvous_top_n_disruption_bounded_by_one_over_p() {
        for &p in &[4usize, 6, 8, 12] {
            for &replicas in &[1u32, 2, 3] {
                let before = mk_members(p, 0);
                let after_add = mk_members(p + 1, 0);
                let new_id = after_add.last().unwrap().member_id.clone();

                let removed_idx = p / 2;
                let removed_id = before[removed_idx].member_id.clone();
                let after_remove: Vec<PinnedMember> = before
                    .iter()
                    .filter(|m| m.member_id != removed_id)
                    .cloned()
                    .collect();

                let total_namespaces = 1_000usize;
                let total_slots = total_namespaces * replicas as usize;
                let mut moved_on_add = 0usize;
                let mut moved_on_remove = 0usize;

                for i in 0..total_namespaces {
                    let ns = format!("tenant-{}/ns-{i}", i % 17);
                    let set_before: HashSet<&str> = rendezvous_assign(&ns, replicas, &before)
                        .into_iter()
                        .map(|m| m.member_id.as_str())
                        .collect();
                    let set_add: HashSet<&str> = rendezvous_assign(&ns, replicas, &after_add)
                        .into_iter()
                        .map(|m| m.member_id.as_str())
                        .collect();
                    let set_remove: HashSet<&str> = rendezvous_assign(&ns, replicas, &after_remove)
                        .into_iter()
                        .map(|m| m.member_id.as_str())
                        .collect();

                    assert_eq!(set_before.len(), replicas as usize);
                    assert_eq!(set_add.len(), replicas as usize);
                    assert_eq!(set_remove.len(), replicas as usize);

                    // Adding a pod may only add `new_id` (and evict at most 1 old pod).
                    let gained_on_add: Vec<&&str> = set_add.difference(&set_before).collect();
                    for &&id in &gained_on_add {
                        assert_eq!(
                            id, new_id,
                            "adding a pod must never move a replica to another existing pod"
                        );
                    }
                    moved_on_add += gained_on_add.len();

                    // Removing `removed_id` may only lose `removed_id` (never a surviving pod).
                    let lost_on_remove: Vec<&&str> = set_before.difference(&set_remove).collect();
                    for &&id in &lost_on_remove {
                        assert_eq!(
                            id, removed_id,
                            "removing a pod must never evict a replica from a surviving pod"
                        );
                    }
                    moved_on_remove += lost_on_remove.len();
                }

                // Expected fraction moved: 1/(P+1) on add, 1/P on remove;
                // allow modest sampling variance around the theoretical 1/P bound.
                let add_ratio = moved_on_add as f64 / total_slots as f64;
                let expected_add = 1.0 / (p + 1) as f64;
                assert!(
                    (add_ratio - expected_add).abs() < 0.04,
                    "P={p} R={replicas}: add moved {:.3} vs expected {:.3}",
                    add_ratio,
                    expected_add
                );

                let remove_ratio = moved_on_remove as f64 / total_slots as f64;
                let expected_remove = 1.0 / p as f64;
                assert!(
                    (remove_ratio - expected_remove).abs() < 0.04,
                    "P={p} R={replicas}: remove moved {:.3} vs expected {:.3}",
                    remove_ratio,
                    expected_remove
                );
            }
        }
    }

    #[test]
    fn overcommit_check_rejects_exceeding_pod_disk_capacity() {
        let cap = 100 * 1024 * 1024; // 100 MiB per pod
        let members = mk_members(2, cap);
        // Existing namespace of 60 MiB pinned to 2 replicas uses 60 MiB on both pods.
        let existing = vec![("t1/existing".to_string(), 2, 60 * 1024 * 1024)];

        // Adding 30 MiB fits (60 + 30 <= 100).
        assert!(check_overcommit("t1/fits", 2, 30 * 1024 * 1024, &existing, &members, 0).is_ok());

        // Adding 50 MiB overflows (60 + 50 > 100) -> OvercommitError.
        let err = check_overcommit("t1/too-big", 2, 50 * 1024 * 1024, &existing, &members, 0)
            .unwrap_err();
        assert_eq!(err.required_bytes, 110 * 1024 * 1024);
        assert_eq!(err.capacity_bytes, cap);

        // Re-pinning the same namespace doesn't double-count its own bytes.
        assert!(
            check_overcommit("t1/existing", 2, 60 * 1024 * 1024, &existing, &members, 0).is_ok()
        );
    }
}
