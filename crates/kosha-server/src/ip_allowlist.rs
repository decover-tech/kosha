//! Per-organization, per-tenant, and per-API-key client IP allowlists (#812).
//!
//! `GET`/`POST /v1/admin/orgs/{org}/ip-allowlist`,
//! `/v1/admin/tenants/{tenant}/ip-allowlist`, and
//! `/v1/admin/api-keys/{key_id}/ip-allowlist` hold `{"cidrs": [..]}` in the
//! control store (`kosha.ip_allowlists`). A request from an address outside
//! its organization's list, its tenant's list, or its API key's list gets 403
//! `ip_not_allowed`. An empty list allows every address; narrower lists
//! intersect (all non-empty lists must allow the address). Lists are cached
//! per pod for `KOSHA_IP_ALLOWLIST_CACHE_SECS` (default 10), so a change
//! reaches every pod within that bound without a restart.
//!
//! The client address is the TCP peer. When the peer is one of
//! `KOSHA_TRUSTED_PROXIES`, it is the right-most `X-Forwarded-For` hop that
//! is not itself a trusted proxy; from any other peer the header is ignored.
//! A malformed/spoofed `X-Forwarded-For` header from a trusted peer fails
//! closed (`None`) rather than resolving to a proxy address.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use super::*;
use crate::api_error::{api_error, ErrorCode};
use crate::http::PEER_IP_HEADER;
use kosha_control::orgs::{Actor, NewAuditEvent, OrgStore};

/// One canonical `addr/prefix` network (host bits zeroed).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Cidr {
    net: IpAddr,
    prefix: u8,
}

impl Cidr {
    /// Parse `10.0.0.0/16`, `fd00::/8`, or a bare address (a single host).
    pub(crate) fn parse(raw: &str) -> Result<Self, String> {
        let raw = raw.trim();
        let (addr, prefix) = match raw.split_once('/') {
            Some((a, p)) => (a, Some(p)),
            None => (raw, None),
        };
        let net: IpAddr = addr
            .parse()
            .map_err(|_| format!("invalid CIDR address in {raw:?}"))?;
        let max = if net.is_ipv4() { 32 } else { 128 };
        let prefix = match prefix {
            Some(p) => {
                if p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(format!("invalid CIDR prefix in {raw:?}"));
                }
                p.parse::<u8>()
                    .ok()
                    .filter(|p| *p <= max)
                    .ok_or_else(|| format!("invalid CIDR prefix in {raw:?}"))?
            }
            None => max,
        };
        // `::ffff:10.0.0.0/104` is the IPv4 network `10.0.0.0/8`: `contains`
        // compares IPv4-mapped clients as IPv4.
        if let IpAddr::V6(v6) = net {
            if let (Some(v4), true) = (v6.to_ipv4_mapped(), prefix >= 96) {
                let v4_prefix = prefix - 96;
                let mask = u32::MAX.checked_shl(32 - u32::from(v4_prefix)).unwrap_or(0);
                return Ok(Self {
                    net: IpAddr::V4(Ipv4Addr::from(u32::from(v4) & mask)),
                    prefix: v4_prefix,
                });
            }
        }
        let canonical_net = match net {
            IpAddr::V4(v4) => {
                let mask = u32::MAX.checked_shl(32 - u32::from(prefix)).unwrap_or(0);
                IpAddr::V4(Ipv4Addr::from(u32::from(v4) & mask))
            }
            IpAddr::V6(v6) => {
                let mask = u128::MAX.checked_shl(128 - u32::from(prefix)).unwrap_or(0);
                IpAddr::V6(Ipv6Addr::from(u128::from(v6) & mask))
            }
        };
        Ok(Self {
            net: canonical_net,
            prefix,
        })
    }

    pub(crate) fn contains(&self, ip: IpAddr) -> bool {
        let ip = match ip {
            IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
            v4 => v4,
        };
        match (self.net, ip) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                let mask = u32::MAX
                    .checked_shl(32 - u32::from(self.prefix))
                    .unwrap_or(0);
                u32::from(net) & mask == u32::from(ip) & mask
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                let mask = u128::MAX
                    .checked_shl(128 - u32::from(self.prefix))
                    .unwrap_or(0);
                u128::from(net) & mask == u128::from(ip) & mask
            }
            _ => false,
        }
    }
}

pub(crate) const ORG: &str = "org";
pub(crate) const TENANT: &str = "tenant";
pub(crate) const KEY: &str = "key";
const MAX_CIDRS: usize = 256;
/// How long a cached list may stand in for an unreachable control store.
const MAX_STALE: Duration = Duration::from_secs(300);
/// Upper bound on cached `(scope, id)` allowlists per pod.
const MAX_CACHE_ENTRIES: usize = 16_384;

/// Parse a comma-separated CIDR list for `KOSHA_TRUSTED_PROXIES`.
pub(crate) fn parse_trusted_proxies(raw: &str) -> Result<Vec<Cidr>, String> {
    raw.split(',')
        .filter(|c| !c.trim().is_empty())
        .map(Cidr::parse)
        .collect()
}

/// Validate `KOSHA_TRUSTED_PROXIES` at server boot so a typo fails startup
/// rather than silently disabling proxy resolution.
pub(crate) fn validate_trusted_proxies_env() {
    let _ = trusted_proxies();
}

fn trusted_proxies() -> &'static [Cidr] {
    static TRUSTED: OnceLock<Vec<Cidr>> = OnceLock::new();
    TRUSTED.get_or_init(|| {
        let raw = std::env::var("KOSHA_TRUSTED_PROXIES").unwrap_or_default();
        parse_trusted_proxies(&raw).unwrap_or_else(|e| {
            eprintln!("FATAL: KOSHA_TRUSTED_PROXIES: {e}");
            std::process::exit(2);
        })
    })
}

/// The client address under this pod's `KOSHA_TRUSTED_PROXIES`, which a
/// forward to ingest passes on as its only `X-Forwarded-For` hop.
pub(crate) fn forwarded_client(headers: &HashMap<String, String>) -> Option<IpAddr> {
    client_ip(headers, trusted_proxies())
}

fn header_ci<'a>(headers: &'a HashMap<String, String>, name: &str) -> Option<&'a str> {
    headers.get(name).map(String::as_str).or_else(|| {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    })
}

/// Whether the direct TCP peer of this request is inside `KOSHA_TRUSTED_PROXIES`.
pub(crate) fn peer_is_trusted(headers: &HashMap<String, String>) -> bool {
    let raw = header_ci(headers, crate::http::PROXY_PEER_IP_HEADER)
        .or_else(|| header_ci(headers, PEER_IP_HEADER));
    let Some(peer) = raw.and_then(|v| v.trim().parse::<IpAddr>().ok()) else {
        return false;
    };
    trusted_proxies().iter().any(|c| c.contains(peer))
}

pub(crate) fn client_ip(headers: &HashMap<String, String>, trusted: &[Cidr]) -> Option<IpAddr> {
    let peer: IpAddr = header_ci(headers, PEER_IP_HEADER)?.trim().parse().ok()?;
    let is_trusted = |ip: IpAddr| trusted.iter().any(|c| c.contains(ip));
    if !is_trusted(peer) {
        return Some(peer);
    }
    let Some(xff) = header_ci(headers, "x-forwarded-for") else {
        return Some(peer);
    };
    if xff.trim().is_empty() {
        return Some(peer);
    }
    let mut last_valid = None;
    for hop in xff.rsplit(',') {
        let trimmed = hop.trim();
        let Ok(ip) = trimmed.parse::<IpAddr>() else {
            // A malformed or spoofed hop on a trusted proxy path must fail
            // closed rather than resolving to an internal proxy IP.
            return None;
        };
        if !is_trusted(ip) {
            return Some(ip);
        }
        last_valid = Some(ip);
    }
    last_valid
}

struct Cached<T> {
    at: Instant,
    value: T,
}

type AllowlistEntries = HashMap<(String, String), Cached<Arc<Vec<Cidr>>>>;

struct AllowlistCache {
    ttl: Duration,
    max_stale: Duration,
    entries: Mutex<AllowlistEntries>,
    tenant_orgs: Mutex<HashMap<String, Cached<Option<String>>>>,
}

impl AllowlistCache {
    fn new(ttl: Duration, max_stale: Duration) -> Self {
        Self {
            ttl,
            max_stale,
            entries: Mutex::new(HashMap::new()),
            tenant_orgs: Mutex::new(HashMap::new()),
        }
    }

    /// Look up `(scope, id)` through the cache without holding the mutex
    /// across control-store I/O. Fails closed if a stored CIDR is corrupt.
    fn lookup(
        &self,
        store: &dyn OrgStore,
        scope: &str,
        id: &str,
    ) -> Result<Arc<Vec<Cidr>>, String> {
        let key = (scope.to_string(), id.to_string());
        {
            let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(hit) = entries.get(&key) {
                if hit.at.elapsed() < self.ttl {
                    return Ok(hit.value.clone());
                }
            }
        }
        match read(store, scope, id) {
            Ok(raw) => {
                let parsed: Vec<Cidr> = raw
                    .iter()
                    .map(|c| Cidr::parse(c))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| format!("corrupt stored IP allowlist for {scope}:{id}: {e}"))?;
                let cidrs = Arc::new(parsed);
                let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
                if entries.len() >= MAX_CACHE_ENTRIES && !entries.contains_key(&key) {
                    entries.retain(|_, v| v.at.elapsed() < self.max_stale);
                    if entries.len() >= MAX_CACHE_ENTRIES {
                        entries.clear();
                    }
                }
                entries.insert(
                    key,
                    Cached {
                        at: Instant::now(),
                        value: cidrs.clone(),
                    },
                );
                Ok(cidrs)
            }
            Err(e) => {
                let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
                entries
                    .get(&key)
                    .filter(|hit| hit.at.elapsed() < self.max_stale)
                    .map(|hit| hit.value.clone())
                    .ok_or(e)
            }
        }
    }

    fn tenant_org(&self, store: &dyn OrgStore, tenant: &str) -> Result<Option<String>, String> {
        {
            let map = self.tenant_orgs.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(hit) = map.get(tenant) {
                if hit.at.elapsed() < self.ttl {
                    return Ok(hit.value.clone());
                }
            }
        }
        let mut org_id = None;
        let result = store
            .transact(&mut |tx| {
                org_id = tx.tenant(tenant)?.map(|link| link.org_id);
                Ok(())
            })
            .map_err(|e| e.to_string());
        match result {
            Ok(()) => {
                let mut map = self.tenant_orgs.lock().unwrap_or_else(|e| e.into_inner());
                if map.len() >= MAX_CACHE_ENTRIES && !map.contains_key(tenant) {
                    map.retain(|_, v| v.at.elapsed() < self.max_stale);
                    if map.len() >= MAX_CACHE_ENTRIES {
                        map.clear();
                    }
                }
                map.insert(
                    tenant.to_string(),
                    Cached {
                        at: Instant::now(),
                        value: org_id.clone(),
                    },
                );
                Ok(org_id)
            }
            Err(e) => {
                let map = self.tenant_orgs.lock().unwrap_or_else(|e| e.into_inner());
                map.get(tenant)
                    .filter(|hit| hit.at.elapsed() < self.max_stale)
                    .map(|hit| hit.value.clone())
                    .ok_or(e)
            }
        }
    }

    fn forget(&self, scope: &str, id: &str) {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(scope.to_string(), id.to_string()));
    }
}

fn cache() -> &'static AllowlistCache {
    static CACHE: OnceLock<AllowlistCache> = OnceLock::new();
    CACHE.get_or_init(|| AllowlistCache::new(ttl(), MAX_STALE))
}

fn ttl() -> Duration {
    static TTL: OnceLock<Duration> = OnceLock::new();
    *TTL.get_or_init(|| {
        Duration::from_secs(
            std::env::var("KOSHA_IP_ALLOWLIST_CACHE_SECS")
                .ok()
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(10),
        )
    })
}

fn read(store: &dyn OrgStore, scope: &str, id: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    store
        .transact(&mut |tx| {
            out = tx.ip_allowlist(scope, id)?;
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    Ok(out)
}

/// Evict a cached allowlist on this pod after a write.
pub(crate) fn forget(scope: &str, id: &str) {
    cache().forget(scope, id);
}

/// Whether `ip` passes `cidrs` (an empty list passes everything).
pub(crate) fn allows(cidrs: &[Cidr], ip: Option<IpAddr>) -> bool {
    cidrs.is_empty() || ip.is_some_and(|ip| cidrs.iter().any(|c| c.contains(ip)))
}

fn store_unavailable(context: &str, err: &str) -> String {
    eprintln!("WARN: ip_allowlist {context}: {err}");
    crate::control_store_unavailable("control store unavailable while checking IP allowlist")
}

/// Enforce the organization's, tenant's, and key's lists for a tenant-key
/// request: `Err` is the ready-made 403 (or 503 when the store is down and
/// nothing is cached).
pub(crate) fn check(
    orgs: &crate::org_admin::OrgBackend,
    tenant: &str,
    key_id: Option<&str>,
    headers: &HashMap<String, String>,
) -> Result<(), String> {
    let Ok(store) = orgs.store() else {
        // No control store: lists cannot have been set.
        return Ok(());
    };
    check_store_with(
        store.as_ref(),
        cache(),
        trusted_proxies(),
        tenant,
        key_id,
        headers,
    )
}

/// Enforce an organization's IP allowlist on org-scoped admin (`X-Kosha-Actor`)
/// and console requests.
pub(crate) fn check_org(
    orgs: &crate::org_admin::OrgBackend,
    org_id: &str,
    headers: &HashMap<String, String>,
) -> Result<(), String> {
    let Ok(store) = orgs.store() else {
        return Ok(());
    };
    check_org_store_with(store.as_ref(), cache(), trusted_proxies(), org_id, headers)
}

fn check_org_store_with(
    store: &dyn OrgStore,
    cache: &AllowlistCache,
    trusted: &[Cidr],
    org_id: &str,
    headers: &HashMap<String, String>,
) -> Result<(), String> {
    let org_list = cache
        .lookup(store, ORG, org_id)
        .map_err(|e| store_unavailable("org lookup", &e))?;
    if org_list.is_empty() {
        return Ok(());
    }
    let ip = client_ip(headers, trusted);
    if allows(&org_list, ip) {
        Ok(())
    } else {
        Err(api_error(
            ErrorCode::IpNotAllowed,
            "the client address is not on this organization's IP allowlist",
        ))
    }
}

fn check_store_with(
    store: &dyn OrgStore,
    cache: &AllowlistCache,
    trusted: &[Cidr],
    tenant: &str,
    key_id: Option<&str>,
    headers: &HashMap<String, String>,
) -> Result<(), String> {
    let org_id = cache
        .tenant_org(store, tenant)
        .map_err(|e| store_unavailable("tenant org lookup", &e))?;
    let org_list = match org_id.as_deref() {
        Some(org) => cache
            .lookup(store, ORG, org)
            .map_err(|e| store_unavailable("org lookup", &e))?,
        None => Arc::new(Vec::new()),
    };
    let tenant_list = cache
        .lookup(store, TENANT, tenant)
        .map_err(|e| store_unavailable("tenant lookup", &e))?;
    let key_list = match key_id {
        Some(id) => cache
            .lookup(store, KEY, id)
            .map_err(|e| store_unavailable("key lookup", &e))?,
        None => Arc::new(Vec::new()),
    };
    if org_list.is_empty() && tenant_list.is_empty() && key_list.is_empty() {
        return Ok(());
    }
    let ip = client_ip(headers, trusted);
    if allows(&org_list, ip) && allows(&tenant_list, ip) && allows(&key_list, ip) {
        Ok(())
    } else {
        Err(api_error(
            ErrorCode::IpNotAllowed,
            "the client address is not on this organization's or API key's IP allowlist",
        ))
    }
}

/// Whether `path` is one of this module's operator admin routes (it is matched
/// before `api_key_admin`, which answers everything under `/v1/admin/api-keys`).
pub(crate) fn is_route(path: &str) -> bool {
    let bare = path.split('?').next().unwrap_or(path);
    ["/v1/admin/tenants/", "/v1/admin/api-keys/"]
        .iter()
        .any(|prefix| {
            bare.strip_prefix(prefix)
                .and_then(|rest| rest.strip_suffix("/ip-allowlist"))
                .is_some_and(|id| !id.is_empty() && !id.contains('/'))
        })
}

fn is_valid_key_id(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Dispatch the operator allowlist admin routes; `None` for any other request.
pub(crate) fn route_admin(
    request_line: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    operator: &Actor,
    state: &AppState,
) -> Option<String> {
    let (method, path) = parse_method_and_path(request_line)?;
    let bare = path.split('?').next().unwrap_or(path);
    let (scope, rest) = if let Some(rest) = bare.strip_prefix("/v1/admin/tenants/") {
        (TENANT, rest)
    } else {
        (KEY, bare.strip_prefix("/v1/admin/api-keys/")?)
    };
    let raw_id = rest.strip_suffix("/ip-allowlist")?;
    if raw_id.is_empty() || raw_id.contains('/') {
        return None;
    }
    let id = path_decode(raw_id);
    if id.is_empty() || id.contains('/') {
        return Some(api_error(
            ErrorCode::InvalidArgument,
            "invalid allowlist target id",
        ));
    }
    if scope == KEY && !is_valid_key_id(&id) {
        return Some(api_error(
            ErrorCode::InvalidArgument,
            "invalid 'key_id' (expected the 64-character hex id from the key listing)",
        ));
    }
    let store = match state.orgs.store() {
        Ok(store) => store,
        Err(e) => return Some(store_unavailable("route_admin", &e)),
    };
    match method {
        "GET" => Some(match read(store.as_ref(), scope, &id) {
            Ok(cidrs) => json_ok(&serde_json::json!({ "cidrs": cidrs })),
            Err(e) => store_unavailable("GET", &e),
        }),
        "POST" => Some(handle_put(
            store.as_ref(),
            scope,
            &id,
            operator,
            headers,
            body,
        )),
        _ => None,
    }
}

/// The validated, canonical, deduplicated form of a `POST` body's `cidrs` and
/// `force` flag.
pub(crate) fn parse_put(body: &[u8]) -> Result<(Vec<Cidr>, bool), String> {
    let v: serde_json::Value =
        serde_json::from_slice(body).map_err(|e| format!("invalid JSON body: {e}"))?;
    let cidrs = v
        .get("cidrs")
        .and_then(|c| c.as_array())
        .ok_or("body must be {\"cidrs\": [\"<addr>/<prefix>\", ...]}")?;
    if cidrs.len() > MAX_CIDRS {
        return Err(format!("at most {MAX_CIDRS} CIDRs"));
    }
    let mut parsed = Vec::with_capacity(cidrs.len());
    for c in cidrs {
        let cidr = c
            .as_str()
            .ok_or_else(|| "cidrs must be strings".to_string())
            .and_then(Cidr::parse)?;
        if !parsed.contains(&cidr) {
            parsed.push(cidr);
        }
    }
    let force = match v.get("force") {
        None | Some(serde_json::Value::Null) => false,
        Some(serde_json::Value::Bool(b)) => *b,
        Some(_) => return Err("'force' must be a boolean".to_string()),
    };
    Ok((parsed, force))
}

/// Reject a list that excludes the caller's own address unless `force` is set.
pub(crate) fn check_self_lockout(
    cidrs: &[Cidr],
    force: bool,
    headers: &HashMap<String, String>,
) -> Result<(), String> {
    if !force && !allows(cidrs, client_ip(headers, trusted_proxies())) {
        return Err(
            "this allowlist excludes the address of the request setting it; \
                    pass \"force\": true to set it anyway"
                .to_string(),
        );
    }
    Ok(())
}

fn handle_put(
    store: &dyn OrgStore,
    scope: &str,
    id: &str,
    operator: &Actor,
    headers: &HashMap<String, String>,
    body: &[u8],
) -> String {
    let (cidrs, force) = match parse_put(body) {
        Ok(parsed) => parsed,
        Err(e) => return api_error(ErrorCode::InvalidArgument, &e),
    };
    if let Err(e) = check_self_lockout(&cidrs, force, headers) {
        return api_error(ErrorCode::InvalidArgument, &e);
    }
    let canonical: Vec<String> = cidrs.iter().map(Cidr::to_string).collect();
    let stored = store.transact(&mut |tx| {
        tx.put_ip_allowlist(scope, id, &canonical)?;
        let (org_id, action, target_type, target_id, mut detail) = match scope {
            TENANT => {
                let org_id = tx.tenant(id)?.map(|link| link.org_id);
                (
                    org_id,
                    "tenant.ip_allowlist.updated",
                    "tenant",
                    id.to_string(),
                    serde_json::json!({
                        "scope": TENANT,
                        "cidrs": canonical,
                        "force": force,
                    }),
                )
            }
            KEY => {
                let tenant = tx.api_key_tenant(id)?;
                let org_id = match tenant.as_deref() {
                    Some(t) => tx.tenant(t)?.map(|link| link.org_id),
                    None => None,
                };
                // Never write the full 64-character key hash to the audit log.
                let prefix: String = id.chars().take(12).collect();
                (
                    org_id,
                    "api_key.ip_allowlist.updated",
                    "api_key",
                    prefix.clone(),
                    serde_json::json!({
                        "scope": KEY,
                        "key_id_prefix": prefix,
                        "cidrs": canonical,
                        "force": force,
                    }),
                )
            }
            _ => (
                None,
                "ip_allowlist.updated",
                "ip_allowlist",
                id.to_string(),
                serde_json::json!({
                    "scope": scope,
                    "cidrs": canonical,
                    "force": force,
                }),
            ),
        };
        if let Some(via) = operator.vouched_by() {
            if let Some(map) = detail.as_object_mut() {
                map.insert("via".to_string(), serde_json::Value::String(via));
            }
        }
        tx.insert_audit(&NewAuditEvent {
            org_id,
            actor: operator.label(),
            action,
            target_type,
            target_id,
            detail,
        })
    });
    forget(scope, id);
    match stored {
        Ok(()) => json_ok(&serde_json::json!({ "cidrs": canonical })),
        Err(e) => store_unavailable("POST", &e.to_string()),
    }
}

impl std::fmt::Display for Cidr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.net, self.prefix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_control::orgs::{self, MemoryOrgStore, OrgError, OrgTx, Role};
    use std::sync::atomic::{AtomicBool, Ordering};

    fn headers(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn cidrs(raw: &[&str]) -> Vec<Cidr> {
        raw.iter().map(|c| Cidr::parse(c).unwrap()).collect()
    }

    fn ip(raw: &str) -> IpAddr {
        raw.parse().unwrap()
    }

    fn fresh_cache() -> AllowlistCache {
        AllowlistCache::new(Duration::from_secs(10), MAX_STALE)
    }

    fn check_store(
        store: &dyn OrgStore,
        tenant: &str,
        key_id: Option<&str>,
        h: &HashMap<String, String>,
    ) -> Result<(), String> {
        check_store_with(store, &fresh_cache(), &[], tenant, key_id, h)
    }

    #[test]
    fn cidr_parsing() {
        for ok in [
            "10.0.0.0/8",
            "0.0.0.0/0",
            "1.2.3.4/32",
            "fd00::/8",
            "::/0",
            "::1/128",
            "1.2.3.4",
            "2001:db8::1",
            "::ffff:0:0/96",
        ] {
            assert!(Cidr::parse(ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            "10.0.0.0/33",
            "fd00::/129",
            "10.0.0/8",
            "nope",
            "1.2.3.4/x",
            "10.0.0.0/+8",
            "10.0.0.0/-1",
            "10.0.0.0/8/8",
            "10.0.0.0/",
        ] {
            assert!(Cidr::parse(bad).is_err(), "{bad}");
        }
        assert_eq!(Cidr::parse("1.2.3.4").unwrap().to_string(), "1.2.3.4/32");
        assert_eq!(
            Cidr::parse("2001:db8::1").unwrap().to_string(),
            "2001:db8::1/128"
        );
        // Host bits are canonicalized to the network address.
        assert_eq!(
            Cidr::parse("10.1.2.3/16").unwrap().to_string(),
            "10.1.0.0/16"
        );
        assert_eq!(
            Cidr::parse("::ffff:0:0/96").unwrap().to_string(),
            "0.0.0.0/0"
        );
    }

    #[test]
    fn cidr_matching() {
        let net = Cidr::parse("10.1.0.0/16").unwrap();
        assert!(net.contains(ip("10.1.255.1")));
        assert!(!net.contains(ip("10.2.0.1")));
        assert!(net.contains(ip("::ffff:10.1.2.3")), "IPv4-mapped IPv6");
        assert!(
            !net.contains(ip("::ffff:10.2.0.1")),
            "IPv4-mapped IPv6 outside range"
        );
        assert!(Cidr::parse("0.0.0.0/0").unwrap().contains(ip("8.8.8.8")));
        let host4 = Cidr::parse("198.51.100.7/32").unwrap();
        assert!(host4.contains(ip("198.51.100.7")));
        assert!(!host4.contains(ip("198.51.100.8")));
        let host6 = Cidr::parse("2001:db8::1/128").unwrap();
        assert!(host6.contains(ip("2001:db8::1")));
        assert!(!host6.contains(ip("2001:db8::2")));
        let any6 = Cidr::parse("::/0").unwrap();
        assert!(any6.contains(ip("2001:db8::1")));
        assert!(!any6.contains(ip("8.8.8.8")));
        assert!(!any6.contains(ip("::ffff:8.8.8.8")));
        let v6 = Cidr::parse("2001:db8::/32").unwrap();
        assert!(v6.contains(ip("2001:db8::1")));
        let mapped = Cidr::parse("::ffff:10.1.0.0/112").unwrap();
        assert_eq!(mapped.to_string(), "10.1.0.0/16");
        assert!(mapped.contains(ip("10.1.2.3")) && mapped.contains(ip("::ffff:10.1.2.3")));
        assert!(!v6.contains(ip("2001:db9::1")));
        assert!(!v6.contains(ip("10.1.0.1")));
    }

    #[test]
    fn forwarded_for_only_from_trusted_proxies() {
        let trusted = cidrs(&["10.0.0.0/8", "fd00::/8"]);
        // An untrusted peer's header is ignored (it could be spoofed).
        let h = headers(&[
            (PEER_IP_HEADER, "203.0.113.9"),
            ("x-forwarded-for", "10.9.9.9"),
        ]);
        assert_eq!(client_ip(&h, &trusted), Some(ip("203.0.113.9")));
        // From a trusted proxy: the right-most hop that is not a proxy.
        let h = headers(&[
            (PEER_IP_HEADER, "10.0.0.2"),
            ("x-forwarded-for", "1.1.1.1, 198.51.100.7, 10.0.0.5"),
        ]);
        assert_eq!(client_ip(&h, &trusted), Some(ip("198.51.100.7")));
        // IPv6 trusted proxy + IPv6 client.
        let h = headers(&[
            (PEER_IP_HEADER, "fd00::2"),
            ("x-forwarded-for", "2001:db8::42, fd00::5"),
        ]);
        assert_eq!(client_ip(&h, &trusted), Some(ip("2001:db8::42")));
        // No header: the peer.
        let h = headers(&[(PEER_IP_HEADER, "10.0.0.2")]);
        assert_eq!(client_ip(&h, &trusted), Some(ip("10.0.0.2")));
        // A spoofed/garbage hop fails closed rather than returning a proxy IP.
        let h = headers(&[
            (PEER_IP_HEADER, "10.0.0.2"),
            ("x-forwarded-for", "evil, 10.0.0.5"),
        ]);
        assert_eq!(client_ip(&h, &trusted), None);
        let h = headers(&[(PEER_IP_HEADER, "10.0.0.2"), ("x-forwarded-for", "evil")]);
        assert_eq!(client_ip(&h, &trusted), None);
        let h = headers(&[
            (PEER_IP_HEADER, "10.0.0.2"),
            ("x-forwarded-for", "198.51.100.7, , 10.0.0.5"),
        ]);
        assert_eq!(client_ip(&h, &trusted), None);
        // All-trusted chain resolves to the left-most valid hop.
        let h = headers(&[
            (PEER_IP_HEADER, "10.0.0.2"),
            ("x-forwarded-for", "10.0.0.5"),
        ]);
        assert_eq!(client_ip(&h, &trusted), Some(ip("10.0.0.5")));
        assert_eq!(client_ip(&headers(&[]), &trusted), None);
    }

    #[test]
    fn empty_lists_allow_everyone() {
        let store = MemoryOrgStore::new();
        let h = headers(&[(PEER_IP_HEADER, "203.0.113.9")]);
        assert!(check_store(&store, "t-empty", Some("k-empty"), &h).is_ok());
        assert!(check_store(&store, "t-empty", None, &headers(&[])).is_ok());
    }

    fn put(store: &MemoryOrgStore, scope: &str, id: &str, from: &str, body: &str) -> String {
        handle_put(
            store,
            scope,
            id,
            &Actor::Operator,
            &headers(&[(PEER_IP_HEADER, from)]),
            body.as_bytes(),
        )
    }

    #[test]
    fn org_tenant_and_key_lists_narrow_each_other() {
        let store = MemoryOrgStore::new();
        let user = orgs::create_user(&store, &Actor::Operator, "ada@example.com", "Ada").unwrap();
        let org =
            orgs::create_org(&store, &Actor::Operator, "acme", "Acme", Some(&user.id)).unwrap();
        let tenant =
            orgs::link_tenant(&store, &Actor::Operator, &org.id, Some("t-both"), None).unwrap();

        orgs::set_org_ip_allowlist(
            &store,
            &Actor::Operator,
            &org.id,
            &["10.0.0.0/8".to_string()],
            true,
        )
        .unwrap();
        let r = put(
            &store,
            TENANT,
            &tenant.tenant_id,
            "10.1.0.1",
            r#"{"cidrs":["10.1.0.0/16"]}"#,
        );
        assert!(r.starts_with("HTTP/1.1 200"), "{r}");
        let r = put(
            &store,
            KEY,
            "k-both",
            "10.1.2.1",
            r#"{"cidrs":["10.1.2.0/24"]}"#,
        );
        assert!(r.starts_with("HTTP/1.1 200"), "{r}");

        let from = |addr| headers(&[(PEER_IP_HEADER, addr)]);
        assert!(check_store(&store, "t-both", Some("k-both"), &from("10.1.2.3")).is_ok());
        // Inside org and tenant lists, outside narrower key list.
        let denied = check_store(&store, "t-both", Some("k-both"), &from("10.1.9.9")).unwrap_err();
        assert!(denied.starts_with("HTTP/1.1 403"), "{denied}");
        assert!(denied.contains("ip_not_allowed"), "{denied}");
        // Another key of the tenant has no list of its own: allowed inside tenant list.
        assert!(check_store(&store, "t-both", Some("k-other"), &from("10.1.9.9")).is_ok());
        // Inside org list, outside tenant list.
        assert!(check_store(&store, "t-both", Some("k-other"), &from("10.2.0.1")).is_err());
        // Outside org list altogether.
        assert!(check_store(&store, "t-both", None, &from("192.0.2.1")).is_err());
        // No client address at all: denied when any list is set.
        assert!(check_store(&store, "t-both", None, &headers(&[])).is_err());
        // Key-only list (no org/tenant list): enforces key list alone.
        let r = put(
            &store,
            KEY,
            "k-only",
            "198.51.100.1",
            r#"{"cidrs":["198.51.100.0/24"]}"#,
        );
        assert!(r.starts_with("HTTP/1.1 200"), "{r}");
        assert!(check_store(&store, "t-open", Some("k-only"), &from("198.51.100.5")).is_ok());
        assert!(check_store(&store, "t-open", Some("k-only"), &from("203.0.113.5")).is_err());
    }

    #[test]
    fn cache_ttl_picks_up_remote_changes_without_restart_and_uses_stale_on_error() {
        struct ToggleFailStore {
            inner: MemoryOrgStore,
            fail: AtomicBool,
        }
        impl OrgStore for ToggleFailStore {
            fn transact(
                &self,
                f: &mut dyn FnMut(&mut dyn OrgTx) -> Result<(), OrgError>,
            ) -> Result<(), OrgError> {
                if self.fail.load(Ordering::SeqCst) {
                    return Err(OrgError::Unavailable("db unreachable".into()));
                }
                self.inner.transact(f)
            }
        }

        let store = ToggleFailStore {
            inner: MemoryOrgStore::new(),
            fail: AtomicBool::new(false),
        };
        let short_cache = AllowlistCache::new(Duration::from_millis(25), Duration::from_secs(60));
        let from = headers(&[(PEER_IP_HEADER, "192.0.2.1")]);

        // Initial miss caches empty list.
        assert!(check_store_with(&store, &short_cache, &[], "t-ttl", None, &from).is_ok());
        // Another pod writes an allowlist directly to the store (without calling forget()).
        store
            .inner
            .transact(&mut |tx| tx.put_ip_allowlist(TENANT, "t-ttl", &["10.0.0.0/8".to_string()]))
            .unwrap();
        // Still within TTL: cached allow remains active.
        assert!(check_store_with(&store, &short_cache, &[], "t-ttl", None, &from).is_ok());
        // After TTL expires, the pod refreshes from the store without restart.
        std::thread::sleep(Duration::from_millis(35));
        let denied = check_store_with(&store, &short_cache, &[], "t-ttl", None, &from).unwrap_err();
        assert!(denied.starts_with("HTTP/1.1 403"), "{denied}");
        assert!(denied.contains("ip_not_allowed"), "{denied}");

        // While the store is temporarily down after TTL, the stale entry still enforces.
        std::thread::sleep(Duration::from_millis(35));
        store.fail.store(true, Ordering::SeqCst);
        let denied = check_store_with(&store, &short_cache, &[], "t-ttl", None, &from).unwrap_err();
        assert!(denied.starts_with("HTTP/1.1 403"), "{denied}");
        let allowed = headers(&[(PEER_IP_HEADER, "10.1.2.3")]);
        assert!(check_store_with(&store, &short_cache, &[], "t-ttl", None, &allowed).is_ok());
        // Uncached tenant with store down returns 503 without leaking raw error text.
        let unavail =
            check_store_with(&store, &short_cache, &[], "t-never-seen", None, &from).unwrap_err();
        assert!(unavail.starts_with("HTTP/1.1 503"), "{unavail}");
        assert!(!unavail.contains("db unreachable"), "{unavail}");
    }

    #[test]
    fn corrupt_stored_cidr_fails_closed() {
        let store = MemoryOrgStore::new();
        store
            .transact(&mut |tx| {
                tx.put_ip_allowlist(TENANT, "t-corrupt", &["not-a-cidr".to_string()])
            })
            .unwrap();
        let err = check_store(
            &store,
            "t-corrupt",
            None,
            &headers(&[(PEER_IP_HEADER, "10.0.0.1")]),
        )
        .unwrap_err();
        assert!(err.starts_with("HTTP/1.1 503"), "{err}");
    }

    #[test]
    fn put_validation_and_lockout_guard() {
        let store = MemoryOrgStore::new();
        let too_many = serde_json::json!({
            "cidrs": (0..=MAX_CIDRS).map(|i| format!("10.0.{}.{}/32", i / 256, i % 256)).collect::<Vec<_>>()
        })
        .to_string();
        for bad in [
            r#"{}"#,
            r#"{"cidrs":"10.0.0.0/8"}"#,
            r#"{"cidrs":["10.0.0.0/40"]}"#,
            r#"{"cidrs":[1]}"#,
            r#"{"cidrs":["10.0.0.0/8"],"force":"true"}"#,
            "nope",
            &too_many,
        ] {
            let r = put(&store, TENANT, "t-put", "10.0.0.1", bad);
            assert!(r.starts_with("HTTP/1.1 400"), "{bad}: {r}");
        }
        let lockout = put(
            &store,
            TENANT,
            "t-put",
            "192.0.2.1",
            r#"{"cidrs":["10.0.0.0/8"]}"#,
        );
        assert!(lockout.starts_with("HTTP/1.1 400"), "{lockout}");
        assert!(lockout.contains("force"), "{lockout}");
        let forced = put(
            &store,
            TENANT,
            "t-put",
            "192.0.2.1",
            r#"{"cidrs":["10.0.0.1","10.0.0.1/32"],"force":true}"#,
        );
        assert!(forced.contains(r#""cidrs":["10.0.0.1/32"]"#), "{forced}");
        assert_eq!(
            read(&store, TENANT, "t-put").unwrap(),
            vec!["10.0.0.1/32".to_string()]
        );
        // Clearing with an empty list works without force.
        let cleared = put(&store, TENANT, "t-put", "192.0.2.1", r#"{"cidrs":[]}"#);
        assert!(cleared.starts_with("HTTP/1.1 200"), "{cleared}");
        assert!(read(&store, TENANT, "t-put").unwrap().is_empty());
    }

    #[test]
    fn http_authz_enforces_ip_allowlist_across_route_classes_and_audits_changes() {
        let mut state = AppState::new(crate::tests::test_dir());
        let admin_key = "admin-ip-test";
        state.admin_auth_key = Some(admin_key.to_string());
        state.orgs = crate::org_admin::OrgBackend::in_memory();

        let store = state.orgs.store().unwrap();
        let owner =
            orgs::create_user(&*store, &Actor::Operator, "owner@example.com", "Owner").unwrap();
        let member =
            orgs::create_user(&*store, &Actor::Operator, "member@example.com", "Member").unwrap();
        let org =
            orgs::create_org(&*store, &Actor::Operator, "acme", "Acme", Some(&owner.id)).unwrap();
        orgs::add_member(&*store, &Actor::Operator, &org.id, &member.id, Role::Member).unwrap();
        let tenant =
            orgs::link_tenant(&*store, &Actor::Operator, &org.id, Some("acme-prod"), None).unwrap();

        // Install two DB-style tenant keys: one full-access, one read-only.
        let full_secret = "sk-acme-full";
        let full_hash = kosha_control::hash_api_key(full_secret);
        let ro_secret = "sk-acme-ro";
        let ro_hash = kosha_control::hash_api_key(ro_secret);
        store
            .transact(&mut |tx| {
                tx.insert_api_key(&kosha_control::orgs::ApiKey {
                    api_key: full_secret.to_string(),
                    tenant_id: tenant.tenant_id.clone(),
                    description: "full".into(),
                })?;
                tx.insert_api_key(&kosha_control::orgs::ApiKey {
                    api_key: ro_secret.to_string(),
                    tenant_id: tenant.tenant_id.clone(),
                    description: "ro".into(),
                })
            })
            .unwrap();
        let ks = crate::auth::KeyStore::with_keys(HashMap::new());
        ks.upsert_db_key(kosha_control::ApiKeyRecord {
            key_hash: full_hash.clone(),
            tenant_id: tenant.tenant_id.clone(),
            description: "full".into(),
            scopes: kosha_control::Scopes::ALL,
            namespaces: None,
            mandatory_filter: None,
            excluded_fields: None,
            expires_at: None,
            last_used_at: None,
            created_at: 1,
        });
        ks.upsert_db_key(kosha_control::ApiKeyRecord {
            key_hash: ro_hash.clone(),
            tenant_id: tenant.tenant_id.clone(),
            description: "ro".into(),
            scopes: kosha_control::Scopes::of(&[kosha_control::Scope::Read]),
            namespaces: Some(vec!["docs".into()]),
            mandatory_filter: None,
            excluded_fields: None,
            expires_at: None,
            last_used_at: None,
            created_at: 1,
        });
        state.auth_override = Some(crate::auth::Auth::Keys(ks));

        let send = |method: &str,
                    target: &str,
                    peer: &str,
                    auth_key: Option<&str>,
                    extra: &[(&str, &str)],
                    body: &[u8]|
         -> (u16, String) {
            let mut h = HashMap::new();
            h.insert(PEER_IP_HEADER.to_string(), peer.to_string());
            if let Some(k) = auth_key {
                h.insert("authorization".to_string(), format!("Bearer {k}"));
            }
            for (k, v) in extra {
                h.insert((*k).to_string(), (*v).to_string());
            }
            let mut resp = dispatch_request(
                &state,
                http::Request {
                    method: method.to_string(),
                    target: target.to_string(),
                    headers: h,
                    body: body.to_vec(),
                },
            );
            let status = resp.status();
            let text = String::from_utf8_lossy(&resp.body_bytes()).to_string();
            (status, text)
        };

        // Empty list: any IP can create a namespace, index, and search.
        let (st, txt) = send(
            "POST",
            "/v1/namespaces",
            "203.0.113.9",
            Some(full_secret),
            &[],
            br#"{"namespace":"docs"}"#,
        );
        assert_eq!(st, 200, "{txt}");

        // Org member cannot set the org allowlist (403); owner can.
        let org_path = format!("/v1/admin/orgs/{}/ip-allowlist", org.id);
        let (st, txt) = send(
            "POST",
            &org_path,
            "198.51.100.10",
            Some(admin_key),
            &[("x-kosha-actor", &member.id)],
            br#"{"cidrs":["198.51.100.0/24"]}"#,
        );
        assert_eq!(st, 403, "{txt}");

        // Self-lockout rejected without force.
        let (st, txt) = send(
            "POST",
            &org_path,
            "203.0.113.9",
            Some(admin_key),
            &[("x-kosha-actor", &owner.id)],
            br#"{"cidrs":["198.51.100.0/24"]}"#,
        );
        assert_eq!(st, 400, "{txt}");
        assert!(txt.contains("force"), "{txt}");

        // Owner sets org allowlist covering 198.51.100.0/24 (from inside it).
        let (st, txt) = send(
            "POST",
            &org_path,
            "198.51.100.10",
            Some(admin_key),
            &[("x-kosha-actor", &owner.id)],
            br#"{"cidrs":["198.51.100.0/24"]}"#,
        );
        assert_eq!(st, 200, "{txt}");

        // Disallowed IP gets 403 ip_not_allowed on EVERY route class:
        // 1. Read route
        let (st, txt) = send(
            "POST",
            "/v1/namespaces/docs/search",
            "203.0.113.9",
            Some(full_secret),
            &[],
            br#"{"query_text":"hello"}"#,
        );
        assert_eq!(st, 403);
        assert!(txt.contains("ip_not_allowed"), "{txt}");
        // 2. Write route
        let (st, txt) = send(
            "POST",
            "/v1/namespaces/docs/documents",
            "203.0.113.9",
            Some(full_secret),
            &[],
            br#"{"documents":[{"id":"1","fields":{"title":{"Text":"hi"}}}]}"#,
        );
        assert_eq!(st, 403);
        assert!(txt.contains("ip_not_allowed"), "{txt}");
        // 3. Tenant-admin route
        let (st, txt) = send(
            "POST",
            "/v1/namespaces",
            "203.0.113.9",
            Some(full_secret),
            &[],
            br#"{"namespace":"other"}"#,
        );
        assert_eq!(st, 403);
        assert!(txt.contains("ip_not_allowed"), "{txt}");
        // 4. Restricted-scope key on a write route MUST still get ip_not_allowed
        // (enforced before authz::authorize so scopes aren't leaked).
        let (st, txt) = send(
            "POST",
            "/v1/namespaces/other/documents",
            "203.0.113.9",
            Some(ro_secret),
            &[],
            br#"{"documents":[]}"#,
        );
        assert_eq!(st, 403);
        assert!(txt.contains("ip_not_allowed"), "{txt}");
        // 5. Org-admin route (with X-Kosha-Actor) from disallowed IP
        let (st, txt) = send(
            "GET",
            &format!("/v1/admin/orgs/{}/members", org.id),
            "203.0.113.9",
            Some(admin_key),
            &[("x-kosha-actor", &owner.id)],
            b"",
        );
        assert_eq!(st, 403);
        assert!(txt.contains("ip_not_allowed"), "{txt}");

        // Health and metrics are unaffected from the disallowed IP.
        for path in [
            "/healthz",
            "/v1/healthz",
            "/readyz",
            "/v1/readyz",
            "/metrics",
        ] {
            let (st, txt) = send("GET", path, "203.0.113.9", None, &[], b"");
            assert_eq!(st, 200, "{path}: {txt}");
        }

        // Allowed IP succeeds on read/write/org-admin.
        let (st, txt) = send(
            "POST",
            "/v1/namespaces/docs/search",
            "198.51.100.10",
            Some(full_secret),
            &[],
            br#"{"query_text":"hello"}"#,
        );
        assert_eq!(st, 200, "{txt}");

        // Narrow the read-only key to a single IP via operator route (rejects bad key_id).
        let (st, txt) = send(
            "POST",
            "/v1/admin/api-keys/not-a-hash/ip-allowlist",
            "198.51.100.10",
            Some(admin_key),
            &[],
            br#"{"cidrs":["198.51.100.42/32"],"force":true}"#,
        );
        assert_eq!(st, 400, "{txt}");

        let key_path = format!("/v1/admin/api-keys/{ro_hash}/ip-allowlist");
        let (st, txt) = send(
            "POST",
            &key_path,
            "198.51.100.10",
            Some(admin_key),
            &[],
            br#"{"cidrs":["198.51.100.42/32"],"force":true}"#,
        );
        assert_eq!(st, 200, "{txt}");
        // Full key still works from 198.51.100.10, narrowed key is denied from .10 and allowed from .42.
        let (st, txt) = send(
            "POST",
            "/v1/namespaces/docs/search",
            "198.51.100.10",
            Some(ro_secret),
            &[],
            br#"{"query_text":"hello"}"#,
        );
        assert_eq!(st, 403);
        assert!(txt.contains("ip_not_allowed"), "{txt}");
        let (st, txt) = send(
            "POST",
            "/v1/namespaces/docs/search",
            "198.51.100.42",
            Some(ro_secret),
            &[],
            br#"{"query_text":"hello"}"#,
        );
        assert_eq!(st, 200, "{txt}");

        // Tenant allowlist update by operator is also audited under the org.
        let (st, txt) = send(
            "POST",
            &format!("/v1/admin/tenants/{}/ip-allowlist", tenant.tenant_id),
            "198.51.100.10",
            Some(admin_key),
            &[],
            br#"{"cidrs":["198.51.100.0/25"]}"#,
        );
        assert_eq!(st, 200, "{txt}");

        // Verify audit log via GET /v1/admin/orgs/{org}/audit-log.
        let (st, audit_text) = send(
            "GET",
            &format!("/v1/admin/orgs/{}/audit-log", org.id),
            "198.51.100.10",
            Some(admin_key),
            &[("x-kosha-actor", &owner.id)],
            b"",
        );
        assert_eq!(st, 200, "{audit_text}");
        let audit_json: serde_json::Value = serde_json::from_str(&audit_text).unwrap();
        let events = audit_json["events"].as_array().unwrap();
        let actions: Vec<&str> = events.iter().filter_map(|e| e["action"].as_str()).collect();
        assert!(
            actions.contains(&"org.ip_allowlist.updated"),
            "missing org audit row: {actions:?}"
        );
        assert!(
            actions.contains(&"api_key.ip_allowlist.updated"),
            "missing api_key audit row: {actions:?}"
        );
        assert!(
            actions.contains(&"tenant.ip_allowlist.updated"),
            "missing tenant audit row: {actions:?}"
        );
        // Never misclassified as tenant deletion and never leaks the full 64-char key hash.
        assert!(!actions.contains(&"admin.tenant_deletion"), "{actions:?}");
        assert!(
            !audit_text.contains(&ro_hash),
            "audit log leaked full key hash: {audit_text}"
        );
        assert!(
            audit_text.contains(&ro_hash[..12]),
            "audit log should include 12-char key prefix: {audit_text}"
        );
    }
}
