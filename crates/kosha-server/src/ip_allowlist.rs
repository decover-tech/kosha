//! Per-tenant and per-API-key client IP allowlists (#812).
//!
//! `GET`/`POST /v1/admin/tenants/{tenant}/ip-allowlist` and
//! `/v1/admin/api-keys/{key_id}/ip-allowlist` hold `{"cidrs": [..]}` in the
//! control store (`kosha.ip_allowlists`). A tenant-key request from an
//! address outside its tenant's list, or outside its key's list, gets 403
//! `ip_not_allowed`. An empty list allows every address; a key list narrows
//! the tenant list (both must match). Lists are cached per pod for
//! `KOSHA_IP_ALLOWLIST_CACHE_SECS` (default 10), so a change reaches every
//! pod within that bound without a restart.
//!
//! The client address is the TCP peer. When the peer is one of
//! `KOSHA_TRUSTED_PROXIES`, it is the right-most `X-Forwarded-For` hop that
//! is not itself a trusted proxy; from any other peer the header is ignored.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use super::*;
use crate::api_error::{api_error, ErrorCode};
use crate::http::PEER_IP_HEADER;
use kosha_control::orgs::OrgStore;

/// One `addr/prefix` network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
            Some(p) => p
                .parse::<u8>()
                .ok()
                .filter(|p| *p <= max)
                .ok_or_else(|| format!("invalid CIDR prefix in {raw:?}"))?,
            None => max,
        };
        // `::ffff:10.0.0.0/104` is the IPv4 network `10.0.0.0/8`: `contains`
        // compares IPv4-mapped clients as IPv4.
        if let IpAddr::V6(v6) = net {
            if let (Some(v4), true) = (v6.to_ipv4_mapped(), prefix >= 96) {
                return Ok(Self {
                    net: IpAddr::V4(v4),
                    prefix: prefix - 96,
                });
            }
        }
        Ok(Self { net, prefix })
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

pub(crate) const TENANT: &str = "tenant";
pub(crate) const KEY: &str = "key";
const MAX_CIDRS: usize = 256;
/// How long a cached list may stand in for an unreachable control store.
const MAX_STALE: Duration = Duration::from_secs(300);

/// `KOSHA_TRUSTED_PROXIES`, parsed once; a bad entry is logged and skipped.
fn trusted_proxies() -> &'static [Cidr] {
    static TRUSTED: OnceLock<Vec<Cidr>> = OnceLock::new();
    TRUSTED.get_or_init(|| {
        let raw = std::env::var("KOSHA_TRUSTED_PROXIES").unwrap_or_default();
        raw.split(',')
            .filter(|c| !c.trim().is_empty())
            .filter_map(|c| {
                Cidr::parse(c)
                    .map_err(|e| eprintln!("[kosha] KOSHA_TRUSTED_PROXIES: {e}; ignored"))
                    .ok()
            })
            .collect()
    })
}

/// The request's client address (see the module docs).
/// The client address under this pod's `KOSHA_TRUSTED_PROXIES`, which a
/// forward to ingest passes on as its only `X-Forwarded-For` hop.
pub(crate) fn forwarded_client(headers: &HashMap<String, String>) -> Option<IpAddr> {
    client_ip(headers, trusted_proxies())
}

/// Whether the direct TCP peer of this request is inside `KOSHA_TRUSTED_PROXIES`.
pub(crate) fn peer_is_trusted(headers: &HashMap<String, String>) -> bool {
    let raw = headers
        .get(crate::http::PROXY_PEER_IP_HEADER)
        .or_else(|| headers.get(PEER_IP_HEADER));
    let Some(peer) = raw.and_then(|v| v.trim().parse::<IpAddr>().ok()) else {
        return false;
    };
    trusted_proxies().iter().any(|c| c.contains(peer))
}

pub(crate) fn client_ip(headers: &HashMap<String, String>, trusted: &[Cidr]) -> Option<IpAddr> {
    let peer: IpAddr = headers.get(PEER_IP_HEADER)?.trim().parse().ok()?;
    let is_trusted = |ip: IpAddr| trusted.iter().any(|c| c.contains(ip));
    if !is_trusted(peer) {
        return Some(peer);
    }
    let Some(xff) = headers.get("x-forwarded-for") else {
        return Some(peer);
    };
    let mut client = peer;
    for hop in xff.rsplit(',') {
        let Ok(ip) = hop.trim().parse::<IpAddr>() else {
            // A hop that is not an address was not written by a proxy we
            // trust: stop at the last trusted one.
            break;
        };
        client = ip;
        if !is_trusted(ip) {
            break;
        }
    }
    Some(client)
}

struct Cached {
    at: Instant,
    cidrs: Arc<Vec<Cidr>>,
}

#[derive(Default)]
struct Cache {
    entries: Mutex<HashMap<(String, String), Cached>>,
}

fn cache() -> &'static Cache {
    static CACHE: OnceLock<Cache> = OnceLock::new();
    CACHE.get_or_init(Cache::default)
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

/// The list for `(scope, id)`, through the cache. On a store error a stale
/// entry is used; with none, the error.
fn lookup(store: &dyn OrgStore, scope: &str, id: &str) -> Result<Arc<Vec<Cidr>>, String> {
    let key = (scope.to_string(), id.to_string());
    let mut entries = cache().entries.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(hit) = entries.get(&key) {
        if hit.at.elapsed() < ttl() {
            return Ok(hit.cidrs.clone());
        }
    }
    match read(store, scope, id) {
        Ok(raw) => {
            let cidrs: Arc<Vec<Cidr>> =
                Arc::new(raw.iter().filter_map(|c| Cidr::parse(c).ok()).collect());
            entries.insert(
                key,
                Cached {
                    at: Instant::now(),
                    cidrs: cidrs.clone(),
                },
            );
            Ok(cidrs)
        }
        Err(e) => entries
            .get(&key)
            .filter(|hit| hit.at.elapsed() < MAX_STALE)
            .map(|hit| hit.cidrs.clone())
            .ok_or(e),
    }
}

fn forget(scope: &str, id: &str) {
    cache()
        .entries
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&(scope.to_string(), id.to_string()));
}

/// Whether `ip` passes `cidrs` (an empty list passes everything).
fn allows(cidrs: &[Cidr], ip: Option<IpAddr>) -> bool {
    cidrs.is_empty() || ip.is_some_and(|ip| cidrs.iter().any(|c| c.contains(ip)))
}

/// Enforce the tenant's and the key's lists for a tenant-key request:
/// `Err` is the ready-made 403 (or 503 when the store is down and nothing
/// is cached).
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
    check_store(store.as_ref(), tenant, key_id, headers)
}

fn check_store(
    store: &dyn OrgStore,
    tenant: &str,
    key_id: Option<&str>,
    headers: &HashMap<String, String>,
) -> Result<(), String> {
    let unavailable = |e: String| api_error(ErrorCode::Unavailable, &format!("control store: {e}"));
    let tenant_list = lookup(store, TENANT, tenant).map_err(unavailable)?;
    let key_list = match key_id {
        Some(id) => lookup(store, KEY, id).map_err(unavailable)?,
        None => Arc::new(Vec::new()),
    };
    if tenant_list.is_empty() && key_list.is_empty() {
        return Ok(());
    }
    let ip = client_ip(headers, trusted_proxies());
    if allows(&tenant_list, ip) && allows(&key_list, ip) {
        Ok(())
    } else {
        Err(api_error(
            ErrorCode::IpNotAllowed,
            "the client address is not on this organization's or API key's IP allowlist",
        ))
    }
}

/// Whether `path` is one of this module's admin routes (it is matched before
/// `api_key_admin`, which answers everything under `/v1/admin/api-keys`).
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

/// Dispatch the allowlist admin routes; `None` for any other request.
pub(crate) fn route_admin(
    request_line: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    state: &AppState,
) -> Option<String> {
    let (method, path) = parse_method_and_path(request_line)?;
    let bare = path.split('?').next().unwrap_or(path);
    let (scope, rest) = if let Some(rest) = bare.strip_prefix("/v1/admin/tenants/") {
        (TENANT, rest)
    } else {
        (KEY, bare.strip_prefix("/v1/admin/api-keys/")?)
    };
    let id = rest.strip_suffix("/ip-allowlist")?;
    let id = path_decode(id);
    if id.is_empty() || id.contains('/') {
        return None;
    }
    let store = match state.orgs.store() {
        Ok(store) => store,
        Err(e) => {
            return Some(api_error(
                ErrorCode::Unavailable,
                &format!("control store: {e}"),
            ))
        }
    };
    match method {
        "GET" => Some(match read(store.as_ref(), scope, &id) {
            Ok(cidrs) => json_ok(&serde_json::json!({ "cidrs": cidrs })),
            Err(e) => api_error(ErrorCode::Unavailable, &format!("control store: {e}")),
        }),
        "POST" => Some(handle_put(store.as_ref(), scope, &id, headers, body)),
        _ => None,
    }
}

/// The validated, canonical form of a `POST` body's `cidrs`.
fn parse_put(body: &[u8]) -> Result<(Vec<Cidr>, bool), String> {
    let v: serde_json::Value =
        serde_json::from_slice(body).map_err(|e| format!("invalid JSON body: {e}"))?;
    let cidrs = v
        .get("cidrs")
        .and_then(|c| c.as_array())
        .ok_or("body must be {\"cidrs\": [\"<addr>/<prefix>\", ...]}")?;
    if cidrs.len() > MAX_CIDRS {
        return Err(format!("at most {MAX_CIDRS} CIDRs"));
    }
    let parsed = cidrs
        .iter()
        .map(|c| {
            c.as_str()
                .ok_or("cidrs must be strings".to_string())
                .and_then(Cidr::parse)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let force = v.get("force").and_then(|f| f.as_bool()).unwrap_or(false);
    Ok((parsed, force))
}

fn handle_put(
    store: &dyn OrgStore,
    scope: &str,
    id: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
) -> String {
    let (cidrs, force) = match parse_put(body) {
        Ok(parsed) => parsed,
        Err(e) => return api_error(ErrorCode::InvalidArgument, &e),
    };
    if !force && !allows(&cidrs, client_ip(headers, trusted_proxies())) {
        return api_error(
            ErrorCode::InvalidArgument,
            "this allowlist excludes the address of the request setting it; \
             pass \"force\": true to set it anyway",
        );
    }
    let canonical: Vec<String> = cidrs.iter().map(Cidr::to_string).collect();
    let stored = store.transact(&mut |tx| tx.put_ip_allowlist(scope, id, &canonical));
    forget(scope, id);
    match stored {
        Ok(()) => json_ok(&serde_json::json!({ "cidrs": canonical })),
        Err(e) => api_error(ErrorCode::Unavailable, &format!("control store: {e}")),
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
    use kosha_control::orgs::MemoryOrgStore;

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
        ] {
            assert!(Cidr::parse(bad).is_err(), "{bad}");
        }
        assert_eq!(Cidr::parse("1.2.3.4").unwrap().to_string(), "1.2.3.4/32");
    }

    #[test]
    fn cidr_matching() {
        let net = Cidr::parse("10.1.0.0/16").unwrap();
        assert!(net.contains(ip("10.1.255.1")));
        assert!(!net.contains(ip("10.2.0.1")));
        assert!(net.contains(ip("::ffff:10.1.2.3")), "IPv4-mapped IPv6");
        assert!(Cidr::parse("0.0.0.0/0").unwrap().contains(ip("8.8.8.8")));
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
        let trusted = cidrs(&["10.0.0.0/8"]);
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
        // No header: the peer.
        let h = headers(&[(PEER_IP_HEADER, "10.0.0.2")]);
        assert_eq!(client_ip(&h, &trusted), Some(ip("10.0.0.2")));
        // A garbage hop stops the walk at the last trusted address.
        let h = headers(&[
            (PEER_IP_HEADER, "10.0.0.2"),
            ("x-forwarded-for", "evil, 10.0.0.5"),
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
            &headers(&[(PEER_IP_HEADER, from)]),
            body.as_bytes(),
        )
    }

    #[test]
    fn tenant_and_key_lists_both_apply() {
        let store = MemoryOrgStore::new();
        let r = put(
            &store,
            TENANT,
            "t-both",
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
        // Inside the tenant list, outside the narrower key list.
        let denied = check_store(&store, "t-both", Some("k-both"), &from("10.1.9.9")).unwrap_err();
        assert!(denied.starts_with("HTTP/1.1 403"), "{denied}");
        assert!(denied.contains("ip_not_allowed"), "{denied}");
        // Another key of the tenant has no list of its own.
        assert!(check_store(&store, "t-both", Some("k-other"), &from("10.1.9.9")).is_ok());
        assert!(check_store(&store, "t-both", None, &from("192.0.2.1")).is_err());
        // No client address at all: denied when a list is set.
        assert!(check_store(&store, "t-both", None, &headers(&[])).is_err());
    }

    #[test]
    fn a_change_takes_effect_without_a_restart() {
        let store = MemoryOrgStore::new();
        let from = headers(&[(PEER_IP_HEADER, "192.0.2.1")]);
        assert!(check_store(&store, "t-change", None, &from).is_ok());
        put(
            &store,
            TENANT,
            "t-change",
            "10.0.0.1",
            r#"{"cidrs":["10.0.0.0/8"]}"#,
        );
        assert!(check_store(&store, "t-change", None, &from).is_err());
        put(&store, TENANT, "t-change", "10.0.0.1", r#"{"cidrs":[]}"#);
        assert!(check_store(&store, "t-change", None, &from).is_ok());
    }

    #[test]
    fn put_validation_and_lockout_guard() {
        let store = MemoryOrgStore::new();
        for bad in [
            r#"{}"#,
            r#"{"cidrs":"10.0.0.0/8"}"#,
            r#"{"cidrs":["10.0.0.0/40"]}"#,
            r#"{"cidrs":[1]}"#,
            "nope",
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
            r#"{"cidrs":["10.0.0.1"],"force":true}"#,
        );
        assert!(forced.contains(r#""cidrs":["10.0.0.1/32"]"#), "{forced}");
        assert_eq!(
            read(&store, TENANT, "t-put").unwrap(),
            vec!["10.0.0.1/32".to_string()]
        );
    }
}
