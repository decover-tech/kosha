//! Private networking (#807): tenants that may only reach Kosha through
//! AWS PrivateLink or GCP Private Service Connect.
//!
//! The private endpoint lands on a dedicated internal load balancer
//! (`k8s/components/private-link`), so a request is private when its client
//! address is inside one of `KOSHA_PRIVATE_NETWORK_CIDRS` (the PrivateLink
//! NLB subnets or the PSC NAT subnet). A tenant on
//! `KOSHA_PRIVATE_ONLY_TENANTS` gets 403 from any other address.
//!
//! The client address is the TCP peer, or the first entry of
//! `KOSHA_PRIVATE_CLIENT_IP_HEADER` when an in-VPC proxy sets that header
//! (and strips any client-supplied copy).

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::OnceLock;

use crate::api_error::{api_error, ErrorCode};
use crate::http::PEER_IP_HEADER;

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

/// The pod's private-network policy.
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
            None => headers.get(PEER_IP_HEADER)?,
        };
        raw.trim().parse().ok()
    }

    /// Whether the request came in through a private endpoint.
    pub(crate) fn is_private(&self, headers: &HashMap<String, String>) -> bool {
        self.client_ip(headers)
            .is_some_and(|ip| self.cidrs.iter().any(|c| c.contains(ip)))
    }

    pub(crate) fn is_private_only(&self, tenant: &str) -> bool {
        self.private_only.contains(tenant)
    }

    /// `Err(403 response)` when a private-only tenant calls from a public
    /// address.
    pub(crate) fn check(
        &self,
        tenant: &str,
        headers: &HashMap<String, String>,
    ) -> Result<(), String> {
        if !self.is_private_only(tenant) || self.is_private(headers) {
            return Ok(());
        }
        Err(api_error(
            ErrorCode::PermissionDenied,
            "this organization only accepts requests through its private endpoint \
             (AWS PrivateLink / GCP Private Service Connect)",
        ))
    }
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
}
