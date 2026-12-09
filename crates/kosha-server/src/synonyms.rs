//! Tenant-scoped user-defined synonym sets (#947):
//!
//! - `PUT    /v1/synonyms/{name}` `{"rules": ["a, b", "c => d"]}` — upsert a
//!   Solr-format synonym set (validated, normalized, SHA-256 revisioned).
//! - `GET    /v1/synonyms?limit=&after=&prefix=` — paginated listing of set
//!   metadata (default 100, max 1000).
//! - `GET    /v1/synonyms/{name}` — fetch one set's rules and metadata.
//! - `DELETE /v1/synonyms/{name}` — delete a set (`409 Conflict` if any
//!   namespace schema in the tenant still references it).
//!
//! Query pods cache only the synonym sets referenced by active namespace
//! schemas in a bounded lazy cache ([`SynonymCache`]), refreshed at the
//! manifest-follow interval (or immediately on `max_staleness_seconds: 0` /
//! local writes) so tenants with up to 10,000 sets never force eager full
//! synchronization.

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kosha_core::{
    NamespaceId, NamespaceSchema, ResolvedSynonyms, SynonymSet, DEFAULT_SYNONYM_LIST_LIMIT,
    MAX_SYNONYM_LIST_LIMIT,
};

use super::*;

/// Maximum number of `(tenant, name)` synonym sets cached in RAM on one node.
const MAX_CACHED_SYNONYM_SETS: usize = 4_096;

struct CachedSynonymEntry {
    set: Arc<SynonymSet>,
    fetched_at: Instant,
    last_used: u64,
}

struct SynonymCacheInner {
    entries: HashMap<(String, String), CachedSynonymEntry>,
    tick: u64,
}

/// Bounded lazy per-set cache shared across queries on a node.
pub(crate) struct SynonymCache {
    ttl: Duration,
    inner: Mutex<SynonymCacheInner>,
}

impl SynonymCache {
    pub(crate) fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            inner: Mutex::new(SynonymCacheInner {
                entries: HashMap::new(),
                tick: 0,
            }),
        }
    }

    /// Resolve the requested `names` for `tenant`, serving fresh entries from
    /// memory and batch-loading only missing or stale entries via `loader`.
    pub(crate) fn get_or_load<F>(
        &self,
        tenant: &str,
        names: &[String],
        force_fresh: bool,
        loader: F,
    ) -> Result<ResolvedSynonyms, KoshaError>
    where
        F: FnOnce(&[String]) -> Result<std::collections::BTreeMap<String, SynonymSet>, KoshaError>,
    {
        if names.is_empty() {
            return Ok(ResolvedSynonyms::new());
        }
        let now = Instant::now();
        let mut out = ResolvedSynonyms::new();
        let mut to_fetch: Vec<String> = Vec::new();
        if !force_fresh {
            let mut guard = self.inner.lock().unwrap();
            for name in names {
                let key = (tenant.to_string(), name.clone());
                let fresh = guard
                    .entries
                    .get(&key)
                    .is_some_and(|e| now.saturating_duration_since(e.fetched_at) <= self.ttl);
                if fresh {
                    guard.tick = guard.tick.saturating_add(1);
                    let tick = guard.tick;
                    if let Some(entry) = guard.entries.get_mut(&key) {
                        entry.last_used = tick;
                        out.insert(name.clone(), Arc::clone(&entry.set));
                    }
                } else {
                    to_fetch.push(name.clone());
                }
            }
        } else {
            to_fetch.extend(names.iter().cloned());
        }

        if to_fetch.is_empty() {
            return Ok(out);
        }

        let fetched = loader(&to_fetch)?;
        let fetched_at = Instant::now();
        let mut guard = self.inner.lock().unwrap();
        // Drop any stale cached copy for a name that no longer exists.
        for name in &to_fetch {
            if !fetched.contains_key(name) {
                guard.entries.remove(&(tenant.to_string(), name.clone()));
            }
        }
        for (name, set) in fetched {
            let arc = Arc::new(set);
            out.insert(name.clone(), Arc::clone(&arc));
            guard.tick = guard.tick.saturating_add(1);
            let tick = guard.tick;
            guard.entries.insert(
                (tenant.to_string(), name),
                CachedSynonymEntry {
                    set: arc,
                    fetched_at,
                    last_used: tick,
                },
            );
        }
        Self::evict_if_needed(&mut guard);
        Ok(out)
    }

    pub(crate) fn put(&self, tenant: &str, set: SynonymSet) {
        let mut guard = self.inner.lock().unwrap();
        guard.tick = guard.tick.saturating_add(1);
        let tick = guard.tick;
        let name = set.name.clone();
        guard.entries.insert(
            (tenant.to_string(), name),
            CachedSynonymEntry {
                set: Arc::new(set),
                fetched_at: Instant::now(),
                last_used: tick,
            },
        );
        Self::evict_if_needed(&mut guard);
    }

    pub(crate) fn invalidate(&self, tenant: &str, name: &str) {
        self.inner
            .lock()
            .unwrap()
            .entries
            .remove(&(tenant.to_string(), name.to_string()));
    }

    pub(crate) fn invalidate_tenant(&self, tenant: &str) {
        self.inner
            .lock()
            .unwrap()
            .entries
            .retain(|(t, _), _| t != tenant);
    }

    fn evict_if_needed(inner: &mut SynonymCacheInner) {
        while inner.entries.len() > MAX_CACHED_SYNONYM_SETS {
            let Some(victim) = inner
                .entries
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            inner.entries.remove(&victim);
        }
    }
}

/// Standalone local disk directory for synonym sets (used only when running
/// without Postgres, mirroring `_manifests` / local persistence).
fn local_tenant_dir(data_dir: &Path, tenant: &str) -> PathBuf {
    data_dir.join("_synonyms").join(tenant)
}

fn local_set_path(data_dir: &Path, tenant: &str, name: &str) -> PathBuf {
    local_tenant_dir(data_dir, tenant).join(format!("{name}.json"))
}

fn persist_local_set(data_dir: &Path, tenant: &str, set: &SynonymSet) {
    let dir = local_tenant_dir(data_dir, tenant);
    if std::fs::create_dir_all(&dir).is_err() {
        return;
    }
    let path = local_set_path(data_dir, tenant, &set.name);
    let tmp = dir.join(format!(".{}.tmp", set.name));
    if let Ok(bytes) = serde_json::to_vec(set) {
        if std::fs::write(&tmp, bytes).is_ok() {
            let _ = std::fs::rename(&tmp, &path);
        }
    }
}

fn remove_local_set(data_dir: &Path, tenant: &str, name: &str) {
    let _ = std::fs::remove_file(local_set_path(data_dir, tenant, name));
}

pub(crate) fn remove_local_tenant(data_dir: &Path, tenant: &str) {
    let _ = std::fs::remove_dir_all(local_tenant_dir(data_dir, tenant));
}

/// Restore standalone local synonym sets from `{data_dir}/_synonyms/` into an
/// in-memory `ControlStore` at boot.
pub(crate) fn restore_local_synonyms(data_dir: &Path, controller: &mut dyn ControlStore) {
    let root = data_dir.join("_synonyms");
    let Ok(tenants) = std::fs::read_dir(&root) else {
        return;
    };
    for tenant_entry in tenants.flatten() {
        let tenant_path = tenant_entry.path();
        if !tenant_path.is_dir() {
            continue;
        }
        let Some(tenant) = tenant_entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let Ok(files) = std::fs::read_dir(&tenant_path) else {
            continue;
        };
        for file_entry in files.flatten() {
            let path = file_entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let Ok(bytes) = std::fs::read(&path) else {
                continue;
            };
            let Ok(set) = serde_json::from_slice::<SynonymSet>(&bytes) else {
                continue;
            };
            let _ = controller.put_synonym_set(&tenant, &set.name, set.rules);
        }
    }
}

/// Resolve every synonym set referenced by `schema` for `ns`'s tenant.
/// Performs zero DB calls when `schema` references no synonym sets.
pub(crate) fn resolve_for_schema(
    state: &AppState,
    ns: &NamespaceId,
    schema: Option<&NamespaceSchema>,
    force_fresh: bool,
) -> Result<ResolvedSynonyms, KoshaError> {
    let Some(schema) = schema else {
        return Ok(ResolvedSynonyms::new());
    };
    let names: Vec<String> = schema.referenced_synonym_sets().into_iter().collect();
    if names.is_empty() {
        return Ok(ResolvedSynonyms::new());
    }
    let tenant = kosha_core::tenancy::tenant_of_namespace(&ns.0);
    state
        .synonym_cache
        .get_or_load(tenant, &names, force_fresh, |missing| {
            state
                .controller
                .lock()
                .unwrap()
                .get_synonym_sets(tenant, missing)
        })
}

/// Verify that every `"synonym:<name>"` referenced by `schema` exists in
/// `tenant`'s synonym sets before saving the schema.
pub(crate) fn validate_schema_synonym_sets(
    state: &AppState,
    tenant: &str,
    schema: &NamespaceSchema,
) -> Result<(), String> {
    let referenced: Vec<String> = schema.referenced_synonym_sets().into_iter().collect();
    if referenced.is_empty() {
        return Ok(());
    }
    let found = state
        .controller
        .lock()
        .unwrap()
        .get_synonym_sets(tenant, &referenced)
        .map_err(|e| format!("could not verify synonym sets: {e}"))?;
    for name in &referenced {
        if !found.contains_key(name) {
            return Err(format!(
                "unknown synonym set '{name}'; create it with PUT /v1/synonyms/{name} first"
            ));
        }
    }
    Ok(())
}

/// Upsert a synonym set programmatically (shared by `PUT /v1/synonyms/{name}`
/// and OpenSearch inline `synonym` / `synonym_graph` filter translation).
pub(crate) fn upsert_synonym_set(
    state: &AppState,
    tenant: &str,
    name: &str,
    rules: Vec<String>,
) -> Result<SynonymSet, KoshaError> {
    let set = state
        .controller
        .lock()
        .unwrap()
        .put_synonym_set(tenant, name, rules)?;
    if state.control_plane_kind == "in-memory" {
        persist_local_set(&state.data_dir, tenant, &set);
    }
    state.synonym_cache.put(tenant, set.clone());
    Ok(set)
}

/// Unqualified namespace names in `tenant` whose current schema references
/// `set_name`.
fn referencing_namespaces(
    state: &AppState,
    tenant: &str,
    set_name: &str,
) -> Result<Vec<String>, KoshaError> {
    let namespaces = state.tenant_namespaces(tenant)?;
    let mut refs = BTreeSet::new();
    for ns in namespaces {
        if kosha_core::sharding::shard_index_of(&ns).is_some() {
            continue;
        }
        let short = ns.0.split_once('/').map_or(ns.0.as_str(), |(_, rest)| rest);
        let manifest = state.indexer.manifest_shared(&ns).or_else(|| {
            state
                .controller
                .lock()
                .unwrap()
                .manifest_cloned(&ns)
                .map(Arc::new)
        });
        if let Some(schema) = manifest.as_ref().and_then(|m| m.schema.as_ref()) {
            if schema.referenced_synonym_sets().contains(set_name) {
                refs.insert(short.to_string());
            }
        }
    }
    Ok(refs.into_iter().collect())
}

/// Public routes served by this module (referenced by `authz.rs` static checks).
#[cfg(test)]
pub(crate) const ROUTES: &[(&str, &str)] = &[
    ("GET", "/v1/synonyms"),
    ("PUT", "/v1/synonyms/dishes"),
    ("GET", "/v1/synonyms/dishes"),
    ("DELETE", "/v1/synonyms/dishes"),
];

pub(crate) fn route(
    request_line: &str,
    body: &[u8],
    tenant: &str,
    state: &AppState,
) -> Option<String> {
    let (method, path) = parse_method_and_path(request_line)?;
    let (bare, query) = path.split_once('?').unwrap_or((path, ""));
    if bare == "/v1/synonyms" {
        return match method {
            "GET" => Some(handle_list(query, tenant, state)),
            _ => None,
        };
    }
    let raw_name = bare.strip_prefix("/v1/synonyms/")?;
    if raw_name.is_empty() || raw_name.contains('/') {
        return None;
    }
    let name = path_decode(raw_name);
    match method {
        "PUT" => Some(handle_put(&name, body, tenant, state)),
        "GET" => Some(handle_get(&name, tenant, state)),
        "DELETE" => Some(handle_delete(&name, tenant, state)),
        _ => None,
    }
}

fn handle_put(name: &str, body: &[u8], tenant: &str, state: &AppState) -> String {
    if let Err(err) = kosha_core::synonyms::validate_synonym_set_name(name) {
        return api_error(ErrorCode::InvalidArgument, &err);
    }
    let value: serde_json::Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => return api_error(ErrorCode::InvalidArgument, &format!("invalid JSON: {e}")),
    };
    let Some(obj) = value.as_object() else {
        return api_error(
            ErrorCode::InvalidArgument,
            "request body must be a JSON object with a 'rules' array",
        );
    };
    let Some(raw_rules) = obj.get("rules").and_then(|v| v.as_array()) else {
        return api_error(
            ErrorCode::InvalidArgument,
            "missing or invalid 'rules': expected an array of Solr synonym rule strings",
        );
    };
    let mut rules = Vec::with_capacity(raw_rules.len());
    for (idx, item) in raw_rules.iter().enumerate() {
        let Some(s) = item.as_str() else {
            return api_error(
                ErrorCode::InvalidArgument,
                &format!("rules[{idx}] must be a string"),
            );
        };
        rules.push(s.to_string());
    }
    match upsert_synonym_set(state, tenant, name, rules) {
        Ok(set) => json_ok(&serde_json::json!({
            "name": set.name,
            "rule_count": set.rule_count,
            "revision": set.revision,
            "updated_at_ms": set.updated_at_ms,
        })),
        Err(KoshaError::InvalidQuery(msg)) => api_error(ErrorCode::InvalidArgument, &msg),
        Err(e) => server_error("put synonym set failed", &e),
    }
}

fn handle_list(query: &str, tenant: &str, state: &AppState) -> String {
    let mut limit = DEFAULT_SYNONYM_LIST_LIMIT;
    let mut after: Option<String> = None;
    let mut prefix: Option<String> = None;

    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        match k {
            "limit" => match v.parse::<usize>() {
                Ok(n) if (1..=MAX_SYNONYM_LIST_LIMIT).contains(&n) => limit = n,
                _ => {
                    return api_error(
                        ErrorCode::InvalidArgument,
                        &format!("invalid limit: expected 1..={MAX_SYNONYM_LIST_LIMIT}"),
                    );
                }
            },
            "after" => {
                let decoded = url_decode(v);
                if !decoded.is_empty() {
                    after = Some(decoded);
                }
            }
            "prefix" => {
                let decoded = url_decode(v);
                if !decoded.is_empty() {
                    prefix = Some(decoded);
                }
            }
            _ => {}
        }
    }

    match state.controller.lock().unwrap().list_synonym_sets(
        tenant,
        prefix.as_deref(),
        after.as_deref(),
        limit,
    ) {
        Ok((items, has_more)) => {
            let next_after = has_more
                .then(|| items.last().map(|s| s.name.clone()))
                .flatten();
            let mut resp = serde_json::json!({
                "synonyms": items,
                "has_more": has_more,
            });
            if let Some(cursor) = next_after {
                resp["next_after"] = serde_json::json!(cursor);
            }
            json_ok(&resp)
        }
        Err(e) => server_error("list synonym sets failed", &e),
    }
}

fn handle_get(name: &str, tenant: &str, state: &AppState) -> String {
    if let Err(err) = kosha_core::synonyms::validate_synonym_set_name(name) {
        return api_error(ErrorCode::InvalidArgument, &err);
    }
    match state
        .controller
        .lock()
        .unwrap()
        .get_synonym_set(tenant, name)
    {
        Ok(Some(set)) => json_ok(&serde_json::json!({
            "name": set.name,
            "rules": set.rules,
            "rule_count": set.rule_count,
            "revision": set.revision,
            "updated_at_ms": set.updated_at_ms,
        })),
        Ok(None) => api_error(
            ErrorCode::NotFound,
            &format!("synonym set '{name}' not found"),
        ),
        Err(e) => server_error("get synonym set failed", &e),
    }
}

fn handle_delete(name: &str, tenant: &str, state: &AppState) -> String {
    if let Err(err) = kosha_core::synonyms::validate_synonym_set_name(name) {
        return api_error(ErrorCode::InvalidArgument, &err);
    }
    match referencing_namespaces(state, tenant, name) {
        Ok(refs) if !refs.is_empty() => {
            return api_error(
                ErrorCode::Conflict,
                &format!(
                    "synonym set '{name}' is referenced by namespace(s): {}; remove it from their schema before deleting",
                    refs.join(", ")
                ),
            );
        }
        Ok(_) => {}
        Err(e) => return server_error("check synonym set references failed", &e),
    }
    match state
        .controller
        .lock()
        .unwrap()
        .delete_synonym_set(tenant, name)
    {
        Ok(true) => {
            if state.control_plane_kind == "in-memory" {
                remove_local_set(&state.data_dir, tenant, name);
            }
            state.synonym_cache.invalidate(tenant, name);
            json_ok(&serde_json::json!({
                "deleted": true,
                "name": name,
            }))
        }
        Ok(false) => api_error(
            ErrorCode::NotFound,
            &format!("synonym set '{name}' not found"),
        ),
        Err(e) => server_error("delete synonym set failed", &e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status_and_json(raw: &str) -> (u16, serde_json::Value) {
        let status = raw
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        let body = raw.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
        let json = serde_json::from_str(body).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    fn call(
        state: &AppState,
        tenant: &str,
        request_line: &str,
        body: &serde_json::Value,
    ) -> (u16, serde_json::Value) {
        let bytes = if body.is_null() {
            Vec::new()
        } else {
            serde_json::to_vec(body).unwrap()
        };
        let raw = http_routes::route(request_line, &HashMap::new(), &bytes, tenant, state);
        status_and_json(&raw)
    }

    struct TestDir(PathBuf);
    impl TestDir {
        fn new(label: &str) -> Self {
            static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "kosha-server-syn-{label}-{}-{n}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
        fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn synonym_sets_crud_pagination_isolation_and_restart_persistence() {
        let dir = TestDir::new("crud");
        let state = AppState::new(dir.path().to_path_buf());

        // Create three sets for tenant acme, one for tenant globex.
        let (st, body) = call(
            &state,
            "acme",
            "PUT /v1/synonyms/dishes HTTP/1.1",
            &serde_json::json!({
                "rules": [
                    "# comment ignored",
                    "kottu roti, koththu",
                    "string hoppers, idiyappam",
                    ""
                ]
            }),
        );
        assert_eq!(st, 200, "{body}");
        assert_eq!(body["name"], "dishes");
        assert_eq!(body["rule_count"], 2);
        assert!(body["revision"].as_str().unwrap().starts_with("sha256:"));

        let (st, _) = call(
            &state,
            "acme",
            "PUT /v1/synonyms/drinks HTTP/1.1",
            &serde_json::json!({"rules": ["chai, tea"]}),
        );
        assert_eq!(st, 200);
        let (st, _) = call(
            &state,
            "acme",
            "PUT /v1/synonyms/spices HTTP/1.1",
            &serde_json::json!({"rules": ["chili, chilli"]}),
        );
        assert_eq!(st, 200);
        let (st, _) = call(
            &state,
            "globex",
            "PUT /v1/synonyms/dishes HTTP/1.1",
            &serde_json::json!({"rules": ["pasta, noodles"]}),
        );
        assert_eq!(st, 200);

        // Tenant isolation: globex gets its own rules and cannot see acme's drinks.
        let (st, got) = call(
            &state,
            "globex",
            "GET /v1/synonyms/dishes HTTP/1.1",
            &serde_json::Value::Null,
        );
        assert_eq!(st, 200);
        assert_eq!(got["rules"], serde_json::json!(["pasta, noodles"]));
        let (st, missing) = call(
            &state,
            "globex",
            "GET /v1/synonyms/drinks HTTP/1.1",
            &serde_json::Value::Null,
        );
        assert_eq!(st, 404);
        assert_ne!(missing["error"], "not found");

        // Pagination + prefix filter for acme.
        let (st, page1) = call(
            &state,
            "acme",
            "GET /v1/synonyms?prefix=d&limit=1 HTTP/1.1",
            &serde_json::Value::Null,
        );
        assert_eq!(st, 200, "{page1}");
        assert_eq!(page1["synonyms"].as_array().unwrap().len(), 1);
        assert_eq!(page1["synonyms"][0]["name"], "dishes");
        assert_eq!(page1["has_more"], true);
        assert_eq!(page1["next_after"], "dishes");

        let (st, page2) = call(
            &state,
            "acme",
            "GET /v1/synonyms?prefix=d&limit=1&after=dishes HTTP/1.1",
            &serde_json::Value::Null,
        );
        assert_eq!(st, 200, "{page2}");
        assert_eq!(page2["synonyms"].as_array().unwrap().len(), 1);
        assert_eq!(page2["synonyms"][0]["name"], "drinks");
        assert_eq!(page2["has_more"], false);

        // Restart persistence (standalone in-memory mode reads `_synonyms/{tenant}/*.json`).
        drop(state);
        let restarted = AppState::new(dir.path().to_path_buf());
        let (st, restored) = call(
            &restarted,
            "acme",
            "GET /v1/synonyms/dishes HTTP/1.1",
            &serde_json::Value::Null,
        );
        assert_eq!(st, 200, "{restored}");
        assert_eq!(restored["rule_count"], 2);
    }

    #[test]
    fn synonym_sets_validate_schema_block_referenced_delete_and_invalidate_result_cache() {
        let dir = TestDir::new("schema");
        let state = AppState::new(dir.path().to_path_buf());

        // Creating a namespace referencing an unknown synonym set fails with 400.
        let (st, err) = call(
            &state,
            "acme",
            "POST /v1/namespaces HTTP/1.1",
            &serde_json::json!({
                "namespace": "menu",
                "schema": {
                    "fields": {
                        "name": {
                            "type": "text",
                            "search_analyzer": ["standard", "synonym:missing_set"]
                        }
                    }
                }
            }),
        );
        assert_eq!(st, 400, "{err}");

        // Create the synonym set, then create the namespace referencing it.
        let (st, _) = call(
            &state,
            "acme",
            "PUT /v1/synonyms/dishes HTTP/1.1",
            &serde_json::json!({"rules": ["kottu roti, koththu"]}),
        );
        assert_eq!(st, 200);

        let (st, created) = call(
            &state,
            "acme",
            "POST /v1/namespaces HTTP/1.1",
            &serde_json::json!({
                "namespace": "menu",
                "schema": {
                    "fields": {
                        "name": {
                            "type": "text",
                            "analyzer": ["standard"],
                            "search_analyzer": ["standard", "synonym:dishes"]
                        }
                    }
                }
            }),
        );
        assert_eq!(st, 200, "{created}");

        // Delete is refused with 409 Conflict while `menu` references `dishes`.
        let (st, conflict) = call(
            &state,
            "acme",
            "DELETE /v1/synonyms/dishes HTTP/1.1",
            &serde_json::Value::Null,
        );
        assert_eq!(st, 409, "{conflict}");
        assert!(conflict["error"].as_str().unwrap_or("").contains("menu"));

        // Index + flush a document containing "hot koththu".
        let (st, _) = call(
            &state,
            "acme",
            "POST /v1/namespaces/menu/documents HTTP/1.1",
            &serde_json::json!({
                "documents": [{
                    "id": "m1",
                    "fields": [{"name": "name", "field_type": "Text", "value": "hot koththu"}]
                }]
            }),
        );
        assert_eq!(st, 200);
        let (st, _) = call(
            &state,
            "acme",
            "POST /v1/namespaces/menu/flush HTTP/1.1",
            &serde_json::json!({}),
        );
        assert_eq!(st, 200);

        // Search for "kottu roti" returns m1 (and warms ResultCache).
        let search_body = serde_json::json!({
            "query_text": "kottu roti",
            "fields": ["name"],
            "max_results": 10
        });
        let (st, res1) = call(
            &state,
            "acme",
            "POST /v1/namespaces/menu/search HTTP/1.1",
            &search_body,
        );
        assert_eq!(st, 200, "{res1}");
        assert_eq!(res1["total_hits"], 1);
        assert_eq!(res1["results"][0]["doc_id"], "m1");

        // Update synonym set so `kottu roti` no longer maps to `koththu`.
        let (st, _) = call(
            &state,
            "acme",
            "PUT /v1/synonyms/dishes HTTP/1.1",
            &serde_json::json!({"rules": ["string hoppers, idiyappam"]}),
        );
        assert_eq!(st, 200);

        // Repeat identical search: revision fingerprint changes, so ResultCache
        // must NOT return the stale hit!
        let (st, res2) = call(
            &state,
            "acme",
            "POST /v1/namespaces/menu/search HTTP/1.1",
            &search_body,
        );
        assert_eq!(st, 200, "{res2}");
        assert_eq!(res2["total_hits"], 0);

        // Detach synonym set from schema (online, no reindex) -> DELETE succeeds.
        let (st, upd) = call(
            &state,
            "acme",
            "POST /v1/namespaces/menu/schema HTTP/1.1",
            &serde_json::json!({
                "fields": {
                    "name": { "type": "text", "analyzer": ["standard"] }
                }
            }),
        );
        assert_eq!(st, 200, "{upd}");

        let (st, del) = call(
            &state,
            "acme",
            "DELETE /v1/synonyms/dishes HTTP/1.1",
            &serde_json::Value::Null,
        );
        assert_eq!(st, 200, "{del}");
        assert_eq!(del["deleted"], true);
    }

    #[test]
    fn opensearch_inline_synonym_graph_and_search_analyzer_round_trip() {
        let dir = TestDir::new("opensearch");
        let state = AppState::new(dir.path().to_path_buf());

        let (st, created) = call(
            &state,
            "acme",
            "PUT /opensearch/catalog HTTP/1.1",
            &serde_json::json!({
                "settings": {
                    "analysis": {
                        "filter": {
                            "food_syn": {
                                "type": "synonym_graph",
                                "synonyms": ["kottu roti, koththu", "spicy, fiery"]
                            }
                        },
                        "analyzer": {
                            "food_search": {
                                "type": "custom",
                                "tokenizer": "standard",
                                "filter": ["lowercase", "food_syn"]
                            }
                        }
                    }
                },
                "mappings": {
                    "properties": {
                        "name": {
                            "type": "text",
                            "analyzer": "standard",
                            "search_analyzer": "food_search"
                        }
                    }
                }
            }),
        );
        assert_eq!(st, 200, "{created}");

        // Inline synonym set was auto-created under `_es_catalog_food_syn`.
        let (st, syn) = call(
            &state,
            "acme",
            "GET /v1/synonyms/_es_catalog_food_syn HTTP/1.1",
            &serde_json::Value::Null,
        );
        assert_eq!(st, 200, "{syn}");
        assert_eq!(syn["rule_count"], 2);

        // Index via OpenSearch `_doc` + `_refresh` and search via `_search`.
        let (st, _) = call(
            &state,
            "acme",
            "PUT /opensearch/catalog/_doc/d1 HTTP/1.1",
            &serde_json::json!({"name": "fiery koththu"}),
        );
        assert!(st == 200 || st == 201, "status={st}");
        let (st, _) = call(
            &state,
            "acme",
            "POST /opensearch/catalog/_refresh HTTP/1.1",
            &serde_json::Value::Null,
        );
        assert_eq!(st, 200);

        let (st, hits) = call(
            &state,
            "acme",
            "POST /opensearch/catalog/_search HTTP/1.1",
            &serde_json::json!({
                "query": { "match": { "name": { "query": "spicy kottu roti", "operator": "and" } } }
            }),
        );
        assert_eq!(st, 200, "{hits}");
        assert_eq!(hits["hits"]["total"]["value"], 1);
        assert_eq!(hits["hits"]["hits"][0]["_id"], "d1");
    }
}
