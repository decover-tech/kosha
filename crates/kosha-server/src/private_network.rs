//! Private networking (#807): AWS PrivateLink / GCP Private Service Connect
//! enforcement and per-organization private-only network policies.
//!
//! Two complementary enforcement layers are supported:
//! 1. **Per-organization control-plane policy** (`kosha.org_network_policies`,
//!    managed via `GET`/`POST /v1/admin/orgs/{org}/network-policy`):
//!    `{"private_only": bool, "allowed_vpce_ids": ["vpce-..."]}`. Cached per
//!    pod for `KOSHA_NETWORK_POLICY_CACHE_SECS` (default 10 s) so policy
//!    changes take effect without a restart. Requests from public ingress or
//!    non-allowlisted VPC endpoint IDs are rejected with `403
//!    private_network_required`.
//! 2. **Static pod-level CIDR / tenant allowlist** (env vars
//!    `KOSHA_PRIVATE_NETWORK_CIDRS`, `KOSHA_PRIVATE_ONLY_TENANTS`,
//!    `KOSHA_PRIVATE_CLIENT_IP_HEADER`): marks requests from the private NLB
//!    or PSC NAT subnets as private and rejects listed tenants from other
//!    addresses with `403 private_network_required`.

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use kosha_control::orgs::{OrgNetworkPolicy, OrgStore};

use crate::api_error::{api_error, ErrorCode};
use crate::http::{
    FORWARDED_PRIVATE_INGRESS_HEADER, FORWARDED_VPCE_ID_HEADER, PEER_IP_HEADER,
    PRIVATE_INGRESS_HEADER, PROXY_PEER_IP_HEADER, VPCE_ID_HEADER,
};

/// How long a cached org network policy may stand in when the control store
/// is transiently unreachable.
const MAX_STALE: Duration = Duration::from_secs(300);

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

/// Parse a comma-separated CIDR list; blanks are ignored.
pub(crate) fn parse_cidrs(raw: &str) -> Result<Vec<Cidr>, String> {
    raw.split(',')
        .filter(|c| !c.trim().is_empty())
        .map(Cidr::parse)
        .collect()
}

/// Private-network attributes extracted from a request's server-stamped
/// headers (and optionally trusted internal forwarded headers on ingest/pinned
/// pods).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RequestPrivateContext {
    pub via_proxy_v2: bool,
    pub vpce_id: Option<String>,
}

impl RequestPrivateContext {
    pub(crate) fn from_headers(headers: &HashMap<String, String>, trust_forwarded: bool) -> Self {
        let mut via_proxy_v2 = headers
            .get(PRIVATE_INGRESS_HEADER)
            .is_some_and(|v| v == "1");
        let mut vpce_id = headers
            .get(VPCE_ID_HEADER)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());

        if trust_forwarded && !via_proxy_v2 {
            if headers
                .get(FORWARDED_PRIVATE_INGRESS_HEADER)
                .is_some_and(|v| v == "1")
            {
                via_proxy_v2 = true;
            }
            if vpce_id.is_none() {
                vpce_id = headers
                    .get(FORWARDED_VPCE_ID_HEADER)
                    .map(|v| v.trim().to_string())
                    .filter(|v| !v.is_empty());
            }
        }

        Self {
            via_proxy_v2,
            vpce_id,
        }
    }
}

/// The pod's static private-network policy from environment variables.
#[derive(Debug, Default)]
pub(crate) struct PrivateNetworkPolicy {
    cidrs: Vec<Cidr>,
    client_ip_header: Option<String>,
    private_only: HashSet<String>,
}

impl PrivateNetworkPolicy {
    pub(crate) fn new(
        cidrs: Vec<Cidr>,
        client_ip_header: Option<&str>,
        private_only: HashSet<String>,
    ) -> Self {
        Self {
            cidrs,
            client_ip_header: client_ip_header
                .map(|h| h.trim().to_ascii_lowercase())
                .filter(|h| !h.is_empty()),
            private_only,
        }
    }

    /// Read from the environment. An unparsable CIDR list is fatal: a typo
    /// must not silently lock every private-only tenant out (or let them in).
    pub(crate) fn from_env() -> Result<Self, String> {
        let cidrs = parse_cidrs(&std::env::var("KOSHA_PRIVATE_NETWORK_CIDRS").unwrap_or_default())
            .map_err(|e| format!("KOSHA_PRIVATE_NETWORK_CIDRS: {e}"))?;
        let private_only = crate::auth::parse_tenant_list(
            std::env::var("KOSHA_PRIVATE_ONLY_TENANTS").ok().as_deref(),
        );
        if !private_only.is_empty() && cidrs.is_empty() {
            return Err(
                "KOSHA_PRIVATE_ONLY_TENANTS is set but KOSHA_PRIVATE_NETWORK_CIDRS is empty"
                    .to_string(),
            );
        }
        Ok(Self::new(
            cidrs,
            std::env::var("KOSHA_PRIVATE_CLIENT_IP_HEADER")
                .ok()
                .as_deref(),
            private_only,
        ))
    }

    /// The request's client address, if it has a parsable one.
    pub(crate) fn client_ip(&self, headers: &HashMap<String, String>) -> Option<IpAddr> {
        let raw = match &self.client_ip_header {
            Some(name) => headers.get(name)?.split(',').next()?,
            None => headers
                .get(PROXY_PEER_IP_HEADER)
                .or_else(|| headers.get(PEER_IP_HEADER))?,
        };
        raw.trim().parse().ok()
    }

    /// Whether the request came in through a configured private CIDR subnet.
    pub(crate) fn is_private(&self, headers: &HashMap<String, String>) -> bool {
        self.client_ip(headers)
            .is_some_and(|ip| self.cidrs.iter().any(|c| c.contains(ip)))
    }

    pub(crate) fn is_private_only(&self, tenant: &str) -> bool {
        self.private_only.contains(tenant)
    }

    /// `Err(403 private_network_required)` when a static private-only tenant
    /// calls from a public address.
    #[cfg(test)]
    pub(crate) fn check(
        &self,
        tenant: &str,
        headers: &HashMap<String, String>,
    ) -> Result<(), String> {
        let ctx = RequestPrivateContext::from_headers(headers, false);
        if !self.is_private_only(tenant) || ctx.via_proxy_v2 || self.is_private(headers) {
            return Ok(());
        }
        Err(private_network_required_error(
            "this organization only accepts requests through its private endpoint \
             (AWS PrivateLink / GCP Private Service Connect)",
        ))
    }
}

fn private_network_required_error(message: &str) -> String {
    api_error(ErrorCode::PrivateNetworkRequired, message)
}

/// Evaluate one organization's DB-backed [`OrgNetworkPolicy`] against the
/// request's PrivateLink / CIDR attributes.
pub(crate) fn evaluate_org_policy(
    policy: &OrgNetworkPolicy,
    env_policy: &PrivateNetworkPolicy,
    headers: &HashMap<String, String>,
    trust_forwarded: bool,
) -> Result<(), String> {
    let ctx = RequestPrivateContext::from_headers(headers, trust_forwarded);
    if !policy.private_only {
        // When not private-only, public ingress is allowed; however, if the
        // caller arrived via PrivateLink with a VPCE ID and an explicit
        // allowlist is configured, still verify the VPCE ID matches.
        if !policy.allowed_vpce_ids.is_empty() {
            if let Some(ref vpce_id) = ctx.vpce_id {
                if !policy
                    .allowed_vpce_ids
                    .iter()
                    .any(|allowed| allowed == vpce_id)
                {
                    return Err(private_network_required_error(
                        "this VPC endpoint is not on the organization's private network allowlist",
                    ));
                }
            }
        }
        return Ok(());
    }

    // `private_only == true`:
    if !policy.allowed_vpce_ids.is_empty() {
        match ctx.vpce_id.as_deref() {
            Some(vpce_id)
                if policy
                    .allowed_vpce_ids
                    .iter()
                    .any(|allowed| allowed == vpce_id) =>
            {
                Ok(())
            }
            Some(_) => Err(private_network_required_error(
                "this VPC endpoint is not on the organization's private network allowlist",
            )),
            None => Err(private_network_required_error(
                "this organization requires requests through an allowlisted AWS PrivateLink VPC endpoint",
            )),
        }
    } else if ctx.via_proxy_v2 || env_policy.is_private(headers) {
        Ok(())
    } else {
        Err(private_network_required_error(
            "this organization only accepts requests through its private endpoint \
             (AWS PrivateLink / GCP Private Service Connect)",
        ))
    }
}

// ─── Org policy TTL cache ───────────────────────────────────────────────────

#[derive(Clone)]
struct CachedOrgPolicy {
    at: Instant,
    org_id: Option<String>,
    policy: OrgNetworkPolicy,
}

/// Per-pod cache of tenant -> `(org_id, OrgNetworkPolicy)` bounded by a TTL
/// (`KOSHA_NETWORK_POLICY_CACHE_SECS`, default 10 s) so policy updates take
/// effect across pods without a restart.
pub(crate) struct PolicyCache {
    ttl: Duration,
    entries: Mutex<HashMap<String, CachedOrgPolicy>>,
}

impl PolicyCache {
    pub(crate) fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn lookup(
        &self,
        store: &dyn OrgStore,
        tenant: &str,
    ) -> Result<OrgNetworkPolicy, String> {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if !self.ttl.is_zero() {
            if let Some(hit) = entries.get(tenant) {
                if hit.at.elapsed() < self.ttl {
                    return Ok(hit.policy.clone());
                }
            }
        }
        let mut fetched: Option<(String, OrgNetworkPolicy)> = None;
        let read_res = store
            .transact(&mut |tx| {
                fetched = tx.tenant_network_policy(tenant)?;
                Ok(())
            })
            .map_err(|e| e.to_string());
        match read_res {
            Ok(()) => {
                let (org_id, policy) = match fetched {
                    Some((org_id, policy)) => (Some(org_id), policy),
                    None => (None, OrgNetworkPolicy::default()),
                };
                entries.insert(
                    tenant.to_string(),
                    CachedOrgPolicy {
                        at: Instant::now(),
                        org_id,
                        policy: policy.clone(),
                    },
                );
                Ok(policy)
            }
            Err(e) => entries
                .get(tenant)
                .filter(|hit| hit.at.elapsed() < MAX_STALE)
                .map(|hit| hit.policy.clone())
                .ok_or(e),
        }
    }

    /// Evict every cached tenant belonging to `org_id` so local updates apply
    /// immediately without waiting for TTL expiry.
    pub(crate) fn forget_org(&self, org_id: &str) {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        entries.retain(|_, v| v.org_id.as_deref() != Some(org_id));
    }
}

fn cache_ttl() -> Duration {
    static TTL: OnceLock<Duration> = OnceLock::new();
    *TTL.get_or_init(|| {
        Duration::from_secs(
            std::env::var("KOSHA_NETWORK_POLICY_CACHE_SECS")
                .ok()
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(10),
        )
    })
}

fn policy_cache() -> &'static PolicyCache {
    static CACHE: OnceLock<PolicyCache> = OnceLock::new();
    CACHE.get_or_init(|| PolicyCache::new(cache_ttl()))
}

/// Immediately invalidate cached policies for `org_id` on this pod.
pub(crate) fn forget_org(org_id: &str) {
    policy_cache().forget_org(org_id);
}

/// Check both the static pod policy (`KOSHA_PRIVATE_ONLY_TENANTS`) and the
/// control-plane organization network policy (`kosha.org_network_policies`)
/// for a tenant-key request.
pub(crate) fn check_request(
    orgs: &crate::org_admin::OrgBackend,
    tenant: &str,
    headers: &HashMap<String, String>,
    trust_forwarded: bool,
) -> Result<(), String> {
    let env_policy = global();
    if env_policy.is_private_only(tenant) {
        let ctx = RequestPrivateContext::from_headers(headers, trust_forwarded);
        if !ctx.via_proxy_v2 && !env_policy.is_private(headers) {
            return Err(private_network_required_error(
                "this organization only accepts requests through its private endpoint \
                 (AWS PrivateLink / GCP Private Service Connect)",
            ));
        }
    }
    let Ok(store) = orgs.store() else {
        return Ok(());
    };
    let policy = policy_cache()
        .lookup(store.as_ref(), tenant)
        .map_err(|e| api_error(ErrorCode::Unavailable, &format!("control store: {e}")))?;
    evaluate_org_policy(&policy, env_policy, headers, trust_forwarded)
}

/// The pod-wide policy, read once. `main` calls this at startup so a bad
/// configuration fails the boot rather than the first request.
pub(crate) fn global() -> &'static PrivateNetworkPolicy {
    static POLICY: OnceLock<PrivateNetworkPolicy> = OnceLock::new();
    POLICY.get_or_init(|| {
        PrivateNetworkPolicy::from_env().unwrap_or_else(|e| {
            eprintln!("FATAL: {e}");
            std::process::exit(2);
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_control::orgs::{self, Actor, MemoryOrgStore};

    fn headers(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn policy(header: Option<&str>) -> PrivateNetworkPolicy {
        PrivateNetworkPolicy::new(
            parse_cidrs("10.20.0.0/16, fd00:ab::/32").unwrap(),
            header,
            ["acme".to_string()].into_iter().collect(),
        )
    }

    #[test]
    fn cidr_parsing_and_matching() {
        let c = Cidr::parse("10.20.0.0/16").unwrap();
        assert!(c.contains("10.20.255.1".parse().unwrap()));
        assert!(!c.contains("10.21.0.1".parse().unwrap()));
        assert!(
            c.contains("::ffff:10.20.1.1".parse().unwrap()),
            "v4-mapped v6 peer"
        );
        let host = Cidr::parse("192.168.1.7").unwrap();
        assert!(host.contains("192.168.1.7".parse().unwrap()));
        assert!(!host.contains("192.168.1.8".parse().unwrap()));
        assert!(Cidr::parse("0.0.0.0/0")
            .unwrap()
            .contains("8.8.8.8".parse().unwrap()));
        let v6 = Cidr::parse("fd00:ab::/32").unwrap();
        assert!(v6.contains("fd00:ab:1::9".parse().unwrap()));
        assert!(!v6.contains("10.20.0.1".parse().unwrap()));
        for bad in ["10.0.0.0/33", "fd00::/129", "nope/8", "10.0.0.0/x", ""] {
            assert!(Cidr::parse(bad).is_err(), "{bad:?} must be rejected");
        }
        assert!(parse_cidrs(" , ").unwrap().is_empty());
        assert!(parse_cidrs("10.0.0.0/8,bad").is_err());
    }

    #[test]
    fn private_only_tenant_needs_a_private_address() {
        let p = policy(None);
        assert!(p
            .check("acme", &headers(&[(PEER_IP_HEADER, "10.20.3.4")]))
            .is_ok());
        assert!(p
            .check("acme", &headers(&[(PEER_IP_HEADER, "fd00:ab::1")]))
            .is_ok());
        let denied = p
            .check("acme", &headers(&[(PEER_IP_HEADER, "203.0.113.9")]))
            .unwrap_err();
        assert!(denied.starts_with("HTTP/1.1 403"), "{denied}");
        assert!(denied.contains("private_network_required"), "{denied}");
        assert!(denied.contains("private endpoint"), "{denied}");
        assert!(
            p.check("acme", &headers(&[])).is_err(),
            "no address: not private"
        );
        // Other tenants are unaffected wherever they call from.
        assert!(p
            .check("other", &headers(&[(PEER_IP_HEADER, "203.0.113.9")]))
            .is_ok());
    }

    #[test]
    fn trusted_client_ip_header_replaces_the_peer() {
        let p = policy(Some("X-Forwarded-For"));
        // The proxy's own (private) peer address no longer counts.
        let via_proxy = headers(&[
            (PEER_IP_HEADER, "10.20.0.1"),
            ("x-forwarded-for", "203.0.113.9, 10.20.0.1"),
        ]);
        assert!(p.check("acme", &via_proxy).is_err());
        let private = headers(&[
            (PEER_IP_HEADER, "10.99.0.1"),
            ("x-forwarded-for", "10.20.7.7"),
        ]);
        assert!(p.check("acme", &private).is_ok());
        assert!(p
            .check("acme", &headers(&[("x-forwarded-for", "garbage")]))
            .is_err());
    }

    #[test]
    fn empty_policy_allows_everyone() {
        let p = PrivateNetworkPolicy::default();
        assert!(p
            .check("acme", &headers(&[(PEER_IP_HEADER, "203.0.113.9")]))
            .is_ok());
    }

    #[test]
    fn org_policy_enforces_vpce_allowlist_and_private_only() {
        let env_p = PrivateNetworkPolicy::default();
        let org_p = OrgNetworkPolicy {
            private_only: true,
            allowed_vpce_ids: vec!["vpce-0123456789abcdef0".into()],
        };
        // Public ingress -> 403 private_network_required
        let err = evaluate_org_policy(
            &org_p,
            &env_p,
            &headers(&[(PEER_IP_HEADER, "203.0.113.9")]),
            false,
        )
        .unwrap_err();
        assert!(err.starts_with("HTTP/1.1 403"), "{err}");
        assert!(err.contains("private_network_required"), "{err}");

        // Non-allowlisted VPCE ID -> 403 private_network_required
        let err = evaluate_org_policy(
            &org_p,
            &env_p,
            &headers(&[
                (PRIVATE_INGRESS_HEADER, "1"),
                (VPCE_ID_HEADER, "vpce-99999999999999999"),
            ]),
            false,
        )
        .unwrap_err();
        assert!(err.starts_with("HTTP/1.1 403"), "{err}");
        assert!(err.contains("private_network_required"), "{err}");

        // Allowlisted VPCE ID -> served
        assert!(evaluate_org_policy(
            &org_p,
            &env_p,
            &headers(&[
                (PRIVATE_INGRESS_HEADER, "1"),
                (VPCE_ID_HEADER, "vpce-0123456789abcdef0"),
            ]),
            false,
        )
        .is_ok());

        // Forwarded VPCE header is ignored when `trust_forwarded == false`
        // (public-facing query pod) and honored only when `trust_forwarded == true`
        // (internal ingest/pinned hop).
        let forwarded = headers(&[
            (FORWARDED_PRIVATE_INGRESS_HEADER, "1"),
            (FORWARDED_VPCE_ID_HEADER, "vpce-0123456789abcdef0"),
        ]);
        assert!(evaluate_org_policy(&org_p, &env_p, &forwarded, false).is_err());
        assert!(evaluate_org_policy(&org_p, &env_p, &forwarded, true).is_ok());
    }

    #[test]
    fn org_policy_cache_refreshes_after_ttl_without_restart() {
        let store = MemoryOrgStore::new();
        let owner =
            orgs::create_user(&store, &Actor::Operator, "owner@acme.example", "Owner").unwrap();
        let org =
            orgs::create_org(&store, &Actor::Operator, "acme", "Acme", Some(&owner.id)).unwrap();
        let tenant =
            orgs::link_tenant(&store, &Actor::Operator, &org.id, Some("t-acme"), None).unwrap();

        let cache = PolicyCache::new(Duration::from_millis(40));
        let initial = cache.lookup(&store, &tenant.tenant_id).unwrap();
        assert!(!initial.private_only);

        // Update policy in store (simulating another pod updating Postgres).
        orgs::set_network_policy(
            &store,
            &Actor::Operator,
            &org.id,
            &OrgNetworkPolicy {
                private_only: true,
                allowed_vpce_ids: vec!["vpce-abc123".into()],
            },
        )
        .unwrap();

        // Still cached within TTL.
        assert!(
            !cache
                .lookup(&store, &tenant.tenant_id)
                .unwrap()
                .private_only
        );

        // After TTL expires, new policy takes effect without restart.
        std::thread::sleep(Duration::from_millis(60));
        let updated = cache.lookup(&store, &tenant.tenant_id).unwrap();
        assert!(updated.private_only);
        assert_eq!(updated.allowed_vpce_ids, vec!["vpce-abc123".to_string()]);

        // Local invalidation applies immediately without waiting for TTL.
        orgs::set_network_policy(
            &store,
            &Actor::Operator,
            &org.id,
            &OrgNetworkPolicy {
                private_only: false,
                allowed_vpce_ids: vec![],
            },
        )
        .unwrap();
        cache.forget_org(&org.id);
        assert!(
            !cache
                .lookup(&store, &tenant.tenant_id)
                .unwrap()
                .private_only
        );
    }
}
