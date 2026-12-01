//! DNS TXT lookup for organization domain ownership verification (#546).
//!
//! Pure-Rust RFC 1035 DNS client (UDP with TCP fallback on truncation) using
//! the host's configured nameservers from `/etc/resolv.conf` (or
//! `KOSHA_DNS_SERVERS` when set). No `unsafe`, no external crates.

// TODO(#546): remove once console.rs domain verification routes are wired up.
#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{IpAddr, SocketAddr, TcpStream, UdpSocket};
use std::time::Duration;

const DNS_TIMEOUT: Duration = Duration::from_secs(5);
const TYPE_TXT: u16 = 16;
const CLASS_IN: u16 = 1;

/// Resolves TXT records for a DNS name.
pub(crate) trait DnsTxtResolver: Send + Sync {
    fn txt_records(&self, name: &str) -> Result<Vec<String>, String>;
}

/// Production DNS TXT resolver querying the system nameservers.
pub(crate) struct SystemDnsResolver {
    servers: Vec<SocketAddr>,
}

impl SystemDnsResolver {
    pub(crate) fn new() -> Self {
        Self {
            servers: load_nameservers(),
        }
    }
}

impl DnsTxtResolver for SystemDnsResolver {
    fn txt_records(&self, name: &str) -> Result<Vec<String>, String> {
        let mut last_err = String::from("no DNS nameservers configured");
        for server in &self.servers {
            match query_txt(*server, name) {
                Ok(records) => return Ok(records),
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }
}

/// Verify that `expected_token` appears in a TXT record on either
/// `_kosha-verify.<domain>` or `<domain>`.
pub(crate) fn verify_domain_txt(
    resolver: &dyn DnsTxtResolver,
    domain: &str,
    expected_token: &str,
) -> Result<bool, String> {
    let sub = format!("_kosha-verify.{domain}");
    let mut last_err: Option<String> = None;
    for host in [sub.as_str(), domain] {
        match resolver.txt_records(host) {
            Ok(records) => {
                if records.iter().any(|r| r.trim() == expected_token) {
                    return Ok(true);
                }
            }
            Err(e) => last_err = Some(e),
        }
    }
    if let Some(err) = last_err {
        // If both queries errored (e.g. NXDOMAIN on _kosha-verify and error on apex),
        // treat NXDOMAIN as simply "record not found" rather than an internal failure.
        if err.contains("NXDOMAIN") {
            return Ok(false);
        }
        return Err(err);
    }
    Ok(false)
}

fn load_nameservers() -> Vec<SocketAddr> {
    if let Ok(env_val) = std::env::var("KOSHA_DNS_SERVERS") {
        let parsed: Vec<SocketAddr> = env_val
            .split(',')
            .filter_map(|s| parse_nameserver(s.trim()))
            .collect();
        if !parsed.is_empty() {
            return parsed;
        }
    }
    if let Ok(contents) = std::fs::read_to_string("/etc/resolv.conf") {
        let parsed: Vec<SocketAddr> = contents
            .lines()
            .filter_map(|line| {
                let line = line.split('#').next().unwrap_or("").trim();
                let mut parts = line.split_whitespace();
                (parts.next() == Some("nameserver"))
                    .then(|| parts.next())
                    .flatten()
                    .and_then(parse_nameserver)
            })
            .collect();
        if !parsed.is_empty() {
            return parsed;
        }
    }
    vec![
        SocketAddr::from(([1, 1, 1, 1], 53)),
        SocketAddr::from(([8, 8, 8, 8], 53)),
    ]
}

fn parse_nameserver(raw: &str) -> Option<SocketAddr> {
    if let Ok(sa) = raw.parse::<SocketAddr>() {
        return Some(sa);
    }
    raw.parse::<IpAddr>().ok().map(|ip| SocketAddr::new(ip, 53))
}

fn build_query(txid: u16, name: &str) -> Result<Vec<u8>, String> {
    let mut buf = Vec::with_capacity(64);
    buf.extend_from_slice(&txid.to_be_bytes());
    // Standard query, recursion desired (RD = 1)
    buf.extend_from_slice(&0x0100u16.to_be_bytes());
    // QDCOUNT=1, ANCOUNT=0, NSCOUNT=0, ARCOUNT=0
    buf.extend_from_slice(&1u16.to_be_bytes());
    buf.extend_from_slice(&0u16.to_be_bytes());
    buf.extend_from_slice(&0u16.to_be_bytes());
    buf.extend_from_slice(&0u16.to_be_bytes());

    for label in name.trim_end_matches('.').split('.') {
        if label.is_empty() || label.len() > 63 {
            return Err(format!("invalid DNS label '{label}'"));
        }
        buf.push(label.len() as u8);
        buf.extend_from_slice(label.as_bytes());
    }
    buf.push(0); // root label
    buf.extend_from_slice(&TYPE_TXT.to_be_bytes());
    buf.extend_from_slice(&CLASS_IN.to_be_bytes());
    Ok(buf)
}

fn query_txt(server: SocketAddr, name: &str) -> Result<Vec<String>, String> {
    let rand = crate::console_crypto::random_bytes(2);
    let txid = u16::from_be_bytes([rand[0], rand[1]]);
    let packet = build_query(txid, name)?;

    let bind_addr = if server.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    };
    let sock = UdpSocket::bind(bind_addr).map_err(|e| format!("DNS UDP bind: {e}"))?;
    sock.set_read_timeout(Some(DNS_TIMEOUT))
        .map_err(|e| format!("DNS timeout: {e}"))?;
    sock.set_write_timeout(Some(DNS_TIMEOUT))
        .map_err(|e| format!("DNS timeout: {e}"))?;
    sock.send_to(&packet, server)
        .map_err(|e| format!("DNS UDP send to {server}: {e}"))?;

    let mut resp = vec![0u8; 4096];
    let n = sock
        .recv(&mut resp)
        .map_err(|e| format!("DNS UDP recv from {server}: {e}"))?;
    resp.truncate(n);

    if resp.len() >= 12 && (resp[2] & 0x02) != 0 {
        // Truncated (TC bit set): retry over TCP.
        resp = query_tcp(server, &packet)?;
    }
    parse_txt_response(txid, &resp)
}

fn query_tcp(server: SocketAddr, packet: &[u8]) -> Result<Vec<u8>, String> {
    let mut stream = TcpStream::connect_timeout(&server, DNS_TIMEOUT)
        .map_err(|e| format!("DNS TCP connect {server}: {e}"))?;
    stream
        .set_read_timeout(Some(DNS_TIMEOUT))
        .map_err(|e| format!("DNS TCP timeout: {e}"))?;
    stream
        .set_write_timeout(Some(DNS_TIMEOUT))
        .map_err(|e| format!("DNS TCP timeout: {e}"))?;
    let len = u16::try_from(packet.len()).map_err(|_| "DNS packet too large".to_string())?;
    stream
        .write_all(&len.to_be_bytes())
        .and_then(|()| stream.write_all(packet))
        .map_err(|e| format!("DNS TCP write: {e}"))?;
    let mut len_buf = [0u8; 2];
    stream
        .read_exact(&mut len_buf)
        .map_err(|e| format!("DNS TCP read length: {e}"))?;
    let resp_len = u16::from_be_bytes(len_buf) as usize;
    if resp_len > 65_535 {
        return Err("DNS TCP response too large".into());
    }
    let mut resp = vec![0u8; resp_len];
    stream
        .read_exact(&mut resp)
        .map_err(|e| format!("DNS TCP read body: {e}"))?;
    Ok(resp)
}

fn skip_dns_name(msg: &[u8], mut offset: usize) -> Result<usize, String> {
    let mut jumps = 0;
    loop {
        if offset >= msg.len() {
            return Err("truncated DNS name".into());
        }
        let len = msg[offset];
        if len == 0 {
            return Ok(offset + 1);
        }
        if (len & 0xC0) == 0xC0 {
            if offset + 1 >= msg.len() {
                return Err("truncated DNS name pointer".into());
            }
            return Ok(offset + 2);
        }
        if (len & 0xC0) != 0 {
            return Err("invalid DNS label type".into());
        }
        offset += 1 + len as usize;
        jumps += 1;
        if jumps > 128 {
            return Err("DNS name too long".into());
        }
    }
}

fn parse_txt_response(expected_txid: u16, msg: &[u8]) -> Result<Vec<String>, String> {
    if msg.len() < 12 {
        return Err("truncated DNS header".into());
    }
    let txid = u16::from_be_bytes([msg[0], msg[1]]);
    if txid != expected_txid {
        return Err("DNS transaction id mismatch".into());
    }
    let rcode = msg[3] & 0x0F;
    if rcode == 3 {
        return Err("DNS NXDOMAIN".into());
    }
    if rcode != 0 {
        return Err(format!("DNS error rcode={rcode}"));
    }
    let qdcount = u16::from_be_bytes([msg[4], msg[5]]);
    let ancount = u16::from_be_bytes([msg[6], msg[7]]);
    let mut offset = 12;

    for _ in 0..qdcount {
        offset = skip_dns_name(msg, offset)?;
        if offset + 4 > msg.len() {
            return Err("truncated DNS question".into());
        }
        offset += 4;
    }

    let mut records = Vec::new();
    for _ in 0..ancount {
        offset = skip_dns_name(msg, offset)?;
        if offset + 10 > msg.len() {
            return Err("truncated DNS answer header".into());
        }
        let rtype = u16::from_be_bytes([msg[offset], msg[offset + 1]]);
        let rclass = u16::from_be_bytes([msg[offset + 2], msg[offset + 3]]);
        let rdlength = u16::from_be_bytes([msg[offset + 8], msg[offset + 9]]) as usize;
        offset += 10;
        if offset + rdlength > msg.len() {
            return Err("truncated DNS answer rdata".into());
        }
        let rdata = &msg[offset..offset + rdlength];
        offset += rdlength;
        if rtype == TYPE_TXT && rclass == CLASS_IN {
            let mut pos = 0;
            let mut txt = String::new();
            while pos < rdata.len() {
                let slen = rdata[pos] as usize;
                pos += 1;
                if pos + slen > rdata.len() {
                    return Err("truncated DNS TXT string".into());
                }
                txt.push_str(&String::from_utf8_lossy(&rdata[pos..pos + slen]));
                pos += slen;
            }
            records.push(txt);
        }
    }
    Ok(records)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;

    /// In-memory DNS TXT resolver for tests.
    #[derive(Default)]
    pub(crate) struct FakeDnsResolver {
        records: Mutex<HashMap<String, Vec<String>>>,
    }

    impl FakeDnsResolver {
        pub(crate) fn set(&self, host: &str, values: Vec<String>) {
            self.records
                .lock()
                .unwrap()
                .insert(host.to_ascii_lowercase(), values);
        }
    }

    impl DnsTxtResolver for FakeDnsResolver {
        fn txt_records(&self, name: &str) -> Result<Vec<String>, String> {
            let map = self.records.lock().unwrap();
            match map.get(&name.to_ascii_lowercase()) {
                Some(v) => Ok(v.clone()),
                None => Err("DNS NXDOMAIN".into()),
            }
        }
    }

    #[test]
    fn parses_dns_txt_packet_with_multiple_chunks() {
        let query = build_query(0x1234, "_kosha-verify.acme.example").unwrap();
        let mut resp = query.clone();
        // Set QR=1, ANCOUNT=1
        resp[2] = 0x81;
        resp[3] = 0x80;
        resp[6] = 0x00;
        resp[7] = 0x01;
        // Answer: pointer to name at offset 12 (0xC00C), TYPE=TXT, CLASS=IN, TTL=60
        resp.extend_from_slice(&[0xC0, 0x0C]);
        resp.extend_from_slice(&TYPE_TXT.to_be_bytes());
        resp.extend_from_slice(&CLASS_IN.to_be_bytes());
        resp.extend_from_slice(&60u32.to_be_bytes());
        let part1 = b"kosha-domain-";
        let part2 = b"verify=abc123";
        let rdlen = (1 + part1.len() + 1 + part2.len()) as u16;
        resp.extend_from_slice(&rdlen.to_be_bytes());
        resp.push(part1.len() as u8);
        resp.extend_from_slice(part1);
        resp.push(part2.len() as u8);
        resp.extend_from_slice(part2);

        let parsed = parse_txt_response(0x1234, &resp).unwrap();
        assert_eq!(parsed, vec!["kosha-domain-verify=abc123"]);
    }

    #[test]
    fn verifies_txt_on_subdomain_or_apex() {
        let dns = FakeDnsResolver::default();
        assert!(!verify_domain_txt(&dns, "acme.example", "kosha-domain-verify=tok1").unwrap());
        dns.set(
            "_kosha-verify.acme.example",
            vec!["kosha-domain-verify=wrong".into()],
        );
        assert!(!verify_domain_txt(&dns, "acme.example", "kosha-domain-verify=tok1").unwrap());
        dns.set(
            "acme.example",
            vec!["v=spf1 ~all".into(), "kosha-domain-verify=tok1".into()],
        );
        assert!(verify_domain_txt(&dns, "acme.example", "kosha-domain-verify=tok1").unwrap());
    }
}
