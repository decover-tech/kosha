//! HAProxy PROXY protocol v2 parser (#807) with AWS PrivateLink VPC Endpoint
//! ID TLV extraction (`0xEA` / subtype `0x01`).
//!
//! Specification: <https://www.haproxy.org/download/2.9/doc/proxy-protocol.txt>
//! AWS NLB PrivateLink TLV extension:
//! - TLV type `0xEA` (`PP2_TYPE_AWS`)
//! - Value byte 0 = `0x01` (`PP2_SUBTYPE_AWS_VPCE_ID`)
//! - Value bytes 1.. = ASCII/UTF-8 VPC endpoint id (e.g. `vpce-0123456789abcdef0`).

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use tokio::io::{AsyncRead, AsyncReadExt};

/// 12-byte PROXY protocol v2 binary signature.
pub(crate) const V2_SIGNATURE: [u8; 12] = [
    0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A,
];

/// Fixed header length before the variable-length address + TLV payload.
pub(crate) const V2_HEADER_LEN: usize = 16;

/// Upper bound on the variable payload length (address block + TLVs) so a
/// malicious peer cannot force large allocations before TLS/HTTP.
pub(crate) const MAX_PAYLOAD_LEN: usize = 4096;

/// AWS-specific TLV type (`PP2_TYPE_AWS`).
pub(crate) const PP2_TYPE_AWS: u8 = 0xEA;
/// AWS TLV subtype carrying the consumer VPC endpoint ID (`PP2_SUBTYPE_AWS_VPCE_ID`).
pub(crate) const PP2_SUBTYPE_AWS_VPCE_ID: u8 = 0x01;

/// Mode for `KOSHA_PROXY_PROTOCOL` on the HTTP listener.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ProxyProtocolMode {
    /// Do not read PROXY protocol headers (default).
    #[default]
    Off,
    /// Require a valid PROXY protocol v2 header on every accepted TCP
    /// connection (`v2` or `required`). Connections without a valid v2 header,
    /// or with truncated/malformed headers, are dropped immediately.
    Required,
}

impl ProxyProtocolMode {
    pub(crate) fn parse(raw: Option<&str>) -> Result<Self, String> {
        match raw.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
            None | Some("" | "off" | "disabled" | "false" | "0") => Ok(Self::Off),
            Some("v2" | "required" | "on" | "true" | "1") => Ok(Self::Required),
            Some(other) => Err(format!(
                "invalid KOSHA_PROXY_PROTOCOL={other:?}; expected 'off', 'v2', or 'required'"
            )),
        }
    }
}

/// Command nibble of a PROXY protocol v2 header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProxyCommand {
    /// `0x0`: connection established without proxying (e.g. NLB health check).
    Local,
    /// `0x1`: proxied client connection.
    Proxy,
}

/// Parsed PROXY protocol v2 header metadata for one TCP connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProxyV2Header {
    pub command: ProxyCommand,
    pub src_ip: Option<IpAddr>,
    pub dst_ip: Option<IpAddr>,
    pub src_port: Option<u16>,
    pub dst_port: Option<u16>,
    /// AWS VPC endpoint ID from TLV `0xEA` / subtype `0x01`, if present.
    pub vpce_id: Option<String>,
}

/// Failure parsing a PROXY protocol v2 header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ProxyProtocolError {
    Io(String),
    InvalidSignature,
    UnsupportedVersion(u8),
    InvalidCommand(u8),
    InvalidAddressFamily(u8),
    InvalidTransport(u8),
    PayloadTooLarge(usize),
    Truncated,
    InvalidTlv(String),
}

impl std::fmt::Display for ProxyProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(msg) => write!(f, "I/O error reading PROXY v2 header: {msg}"),
            Self::InvalidSignature => write!(f, "missing or invalid PROXY protocol v2 signature"),
            Self::UnsupportedVersion(v) => write!(f, "unsupported PROXY protocol version {v}"),
            Self::InvalidCommand(c) => write!(f, "invalid PROXY protocol v2 command {c:#x}"),
            Self::InvalidAddressFamily(a) => {
                write!(f, "invalid PROXY protocol v2 address family {a:#x}")
            }
            Self::InvalidTransport(t) => write!(f, "invalid PROXY protocol v2 transport {t:#x}"),
            Self::PayloadTooLarge(n) => {
                write!(
                    f,
                    "PROXY protocol v2 payload length {n} exceeds {MAX_PAYLOAD_LEN}"
                )
            }
            Self::Truncated => write!(f, "truncated PROXY protocol v2 header"),
            Self::InvalidTlv(msg) => write!(f, "invalid PROXY protocol v2 TLV: {msg}"),
        }
    }
}

impl From<io::Error> for ProxyProtocolError {
    fn from(e: io::Error) -> Self {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            Self::Truncated
        } else {
            Self::Io(e.to_string())
        }
    }
}

/// Parse a complete PROXY protocol v2 header from `bytes`, returning the parsed
/// header and the total number of bytes consumed.
#[cfg(test)]
pub(crate) fn parse_v2(bytes: &[u8]) -> Result<(ProxyV2Header, usize), ProxyProtocolError> {
    if bytes.len() < V2_HEADER_LEN {
        return Err(ProxyProtocolError::Truncated);
    }
    if bytes[..12] != V2_SIGNATURE {
        return Err(ProxyProtocolError::InvalidSignature);
    }
    let ver_cmd = bytes[12];
    let version = ver_cmd >> 4;
    if version != 0x2 {
        return Err(ProxyProtocolError::UnsupportedVersion(version));
    }
    let command = match ver_cmd & 0x0F {
        0x0 => ProxyCommand::Local,
        0x1 => ProxyCommand::Proxy,
        other => return Err(ProxyProtocolError::InvalidCommand(other)),
    };
    let fam_proto = bytes[13];
    let family = fam_proto >> 4;
    let transport = fam_proto & 0x0F;
    if family > 0x3 {
        return Err(ProxyProtocolError::InvalidAddressFamily(family));
    }
    if transport > 0x2 {
        return Err(ProxyProtocolError::InvalidTransport(transport));
    }
    let payload_len = u16::from_be_bytes([bytes[14], bytes[15]]) as usize;
    if payload_len > MAX_PAYLOAD_LEN {
        return Err(ProxyProtocolError::PayloadTooLarge(payload_len));
    }
    let total_len = V2_HEADER_LEN + payload_len;
    if bytes.len() < total_len {
        return Err(ProxyProtocolError::Truncated);
    }
    let payload = &bytes[V2_HEADER_LEN..total_len];
    let header = parse_v2_payload(command, family, payload)?;
    Ok((header, total_len))
}

fn parse_v2_payload(
    command: ProxyCommand,
    family: u8,
    payload: &[u8],
) -> Result<ProxyV2Header, ProxyProtocolError> {
    let (src_ip, dst_ip, src_port, dst_port, addr_len) = match (command, family) {
        // LOCAL healthcheck or UNSPEC: no address block; TLVs may still follow.
        (ProxyCommand::Local, 0x0) | (ProxyCommand::Proxy, 0x0) => (None, None, None, None, 0),
        // AF_INET: 4 + 4 + 2 + 2 = 12 bytes
        (_, 0x1) => {
            if payload.len() < 12 {
                return Err(ProxyProtocolError::Truncated);
            }
            let src = IpAddr::V4(Ipv4Addr::new(
                payload[0], payload[1], payload[2], payload[3],
            ));
            let dst = IpAddr::V4(Ipv4Addr::new(
                payload[4], payload[5], payload[6], payload[7],
            ));
            let sp = u16::from_be_bytes([payload[8], payload[9]]);
            let dp = u16::from_be_bytes([payload[10], payload[11]]);
            if command == ProxyCommand::Local {
                (None, None, None, None, 12)
            } else {
                (Some(src), Some(dst), Some(sp), Some(dp), 12)
            }
        }
        // AF_INET6: 16 + 16 + 2 + 2 = 36 bytes
        (_, 0x2) => {
            if payload.len() < 36 {
                return Err(ProxyProtocolError::Truncated);
            }
            let mut src_octets = [0u8; 16];
            let mut dst_octets = [0u8; 16];
            src_octets.copy_from_slice(&payload[0..16]);
            dst_octets.copy_from_slice(&payload[16..32]);
            let sp = u16::from_be_bytes([payload[32], payload[33]]);
            let dp = u16::from_be_bytes([payload[34], payload[35]]);
            if command == ProxyCommand::Local {
                (None, None, None, None, 36)
            } else {
                (
                    Some(IpAddr::V6(Ipv6Addr::from(src_octets))),
                    Some(IpAddr::V6(Ipv6Addr::from(dst_octets))),
                    Some(sp),
                    Some(dp),
                    36,
                )
            }
        }
        // AF_UNIX: 108 + 108 = 216 bytes
        (_, 0x3) => {
            if payload.len() < 216 {
                return Err(ProxyProtocolError::Truncated);
            }
            (None, None, None, None, 216)
        }
        (_, other) => return Err(ProxyProtocolError::InvalidAddressFamily(other)),
    };

    // Parse TLVs occupying the remainder of `payload`.
    let mut rest = &payload[addr_len..];
    let mut vpce_id: Option<String> = None;
    while !rest.is_empty() {
        if rest.len() < 3 {
            return Err(ProxyProtocolError::Truncated);
        }
        let tlv_type = rest[0];
        let tlv_len = u16::from_be_bytes([rest[1], rest[2]]) as usize;
        rest = &rest[3..];
        if rest.len() < tlv_len {
            return Err(ProxyProtocolError::Truncated);
        }
        let value = &rest[..tlv_len];
        rest = &rest[tlv_len..];

        if tlv_type == PP2_TYPE_AWS {
            if value.is_empty() {
                return Err(ProxyProtocolError::InvalidTlv(
                    "empty AWS TLV (0xEA)".into(),
                ));
            }
            if value[0] == PP2_SUBTYPE_AWS_VPCE_ID {
                let raw = std::str::from_utf8(&value[1..]).map_err(|_| {
                    ProxyProtocolError::InvalidTlv("non-UTF-8 AWS VPCE ID TLV".into())
                })?;
                let trimmed = raw.trim_end_matches('\0').trim();
                if trimmed.is_empty() {
                    return Err(ProxyProtocolError::InvalidTlv(
                        "empty AWS VPCE ID TLV".into(),
                    ));
                }
                vpce_id = Some(trimmed.to_string());
            }
        }
    }

    Ok(ProxyV2Header {
        command,
        src_ip,
        dst_ip,
        src_port,
        dst_port,
        vpce_id,
    })
}

/// Read exactly one PROXY protocol v2 header from an async byte stream, leaving
/// the stream positioned at the first byte of the underlying protocol (TLS or HTTP).
pub(crate) async fn read_v2_header<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<ProxyV2Header, ProxyProtocolError> {
    let mut fixed = [0u8; V2_HEADER_LEN];
    reader.read_exact(&mut fixed).await?;
    if fixed[..12] != V2_SIGNATURE {
        return Err(ProxyProtocolError::InvalidSignature);
    }
    let ver_cmd = fixed[12];
    let version = ver_cmd >> 4;
    if version != 0x2 {
        return Err(ProxyProtocolError::UnsupportedVersion(version));
    }
    let command = match ver_cmd & 0x0F {
        0x0 => ProxyCommand::Local,
        0x1 => ProxyCommand::Proxy,
        other => return Err(ProxyProtocolError::InvalidCommand(other)),
    };
    let fam_proto = fixed[13];
    let family = fam_proto >> 4;
    let transport = fam_proto & 0x0F;
    if family > 0x3 {
        return Err(ProxyProtocolError::InvalidAddressFamily(family));
    }
    if transport > 0x2 {
        return Err(ProxyProtocolError::InvalidTransport(transport));
    }
    let payload_len = u16::from_be_bytes([fixed[14], fixed[15]]) as usize;
    if payload_len > MAX_PAYLOAD_LEN {
        return Err(ProxyProtocolError::PayloadTooLarge(payload_len));
    }
    let mut payload = vec![0u8; payload_len];
    if payload_len > 0 {
        reader.read_exact(&mut payload).await?;
    }
    parse_v2_payload(command, family, &payload)
}

/// Encode a PROXY protocol v2 header (used in unit and integration tests).
#[cfg(test)]
pub(crate) fn encode_v2_ipv4(
    src: Ipv4Addr,
    dst: Ipv4Addr,
    src_port: u16,
    dst_port: u16,
    tlvs: &[(u8, &[u8])],
) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&src.octets());
    payload.extend_from_slice(&dst.octets());
    payload.extend_from_slice(&src_port.to_be_bytes());
    payload.extend_from_slice(&dst_port.to_be_bytes());
    for (t, v) in tlvs {
        payload.push(*t);
        payload.extend_from_slice(&(v.len() as u16).to_be_bytes());
        payload.extend_from_slice(v);
    }
    let mut out = Vec::with_capacity(V2_HEADER_LEN + payload.len());
    out.extend_from_slice(&V2_SIGNATURE);
    out.push(0x21); // version 2, PROXY
    out.push(0x11); // AF_INET, STREAM
    out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    out.extend_from_slice(&payload);
    out
}

/// Build an AWS PrivateLink VPCE ID TLV payload (`0xEA` / subtype `0x01`).
#[cfg(test)]
pub(crate) fn aws_vpce_tlv_value(vpce_id: &str) -> Vec<u8> {
    let mut v = Vec::with_capacity(1 + vpce_id.len());
    v.push(PP2_SUBTYPE_AWS_VPCE_ID);
    v.extend_from_slice(vpce_id.as_bytes());
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_valid_v2_ipv4_with_aws_vpce_tlv() {
        let vpce_val = aws_vpce_tlv_value("vpce-0123456789abcdef0");
        let extra = b"ignored-noop";
        let raw = encode_v2_ipv4(
            Ipv4Addr::new(10, 1, 2, 3),
            Ipv4Addr::new(10, 0, 0, 5),
            54321,
            443,
            &[(0x04, extra), (PP2_TYPE_AWS, &vpce_val)],
        );
        let (hdr, consumed) = parse_v2(&raw).expect("valid v2 header");
        assert_eq!(consumed, raw.len());
        assert_eq!(hdr.command, ProxyCommand::Proxy);
        assert_eq!(hdr.src_ip, Some(IpAddr::V4(Ipv4Addr::new(10, 1, 2, 3))));
        assert_eq!(hdr.dst_ip, Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5))));
        assert_eq!(hdr.src_port, Some(54321));
        assert_eq!(hdr.dst_port, Some(443));
        assert_eq!(hdr.vpce_id.as_deref(), Some("vpce-0123456789abcdef0"));
    }

    #[test]
    fn parse_valid_v2_ipv6_with_vpce_tlv() {
        let vpce_val = aws_vpce_tlv_value("vpce-ipv6test");
        let src: Ipv6Addr = "2001:db8::1".parse().unwrap();
        let dst: Ipv6Addr = "2001:db8::2".parse().unwrap();
        let mut payload = Vec::new();
        payload.extend_from_slice(&src.octets());
        payload.extend_from_slice(&dst.octets());
        payload.extend_from_slice(&1234u16.to_be_bytes());
        payload.extend_from_slice(&8443u16.to_be_bytes());
        payload.push(PP2_TYPE_AWS);
        payload.extend_from_slice(&(vpce_val.len() as u16).to_be_bytes());
        payload.extend_from_slice(&vpce_val);

        let mut raw = Vec::new();
        raw.extend_from_slice(&V2_SIGNATURE);
        raw.push(0x21);
        raw.push(0x21); // AF_INET6, STREAM
        raw.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        raw.extend_from_slice(&payload);

        let (hdr, consumed) = parse_v2(&raw).expect("valid ipv6 v2 header");
        assert_eq!(consumed, raw.len());
        assert_eq!(hdr.src_ip, Some(IpAddr::V6(src)));
        assert_eq!(hdr.dst_ip, Some(IpAddr::V6(dst)));
        assert_eq!(hdr.vpce_id.as_deref(), Some("vpce-ipv6test"));
    }

    #[test]
    fn parse_local_healthcheck_header() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&V2_SIGNATURE);
        raw.push(0x20); // version 2, LOCAL
        raw.push(0x00); // UNSPEC
        raw.extend_from_slice(&0u16.to_be_bytes());
        let (hdr, consumed) = parse_v2(&raw).expect("valid LOCAL header");
        assert_eq!(consumed, V2_HEADER_LEN);
        assert_eq!(hdr.command, ProxyCommand::Local);
        assert_eq!(hdr.src_ip, None);
        assert_eq!(hdr.vpce_id, None);
    }

    #[test]
    fn rejects_garbage_truncated_and_bad_tlv_headers() {
        // Plain HTTP instead of PROXY v2
        assert_eq!(
            parse_v2(b"GET /v1/healthz HTTP/1.1\r\n\r\n"),
            Err(ProxyProtocolError::InvalidSignature)
        );
        // Too short
        assert_eq!(
            parse_v2(&V2_SIGNATURE[..8]),
            Err(ProxyProtocolError::Truncated)
        );

        // Truncated payload
        let vpce_val = aws_vpce_tlv_value("vpce-12345");
        let full = encode_v2_ipv4(
            Ipv4Addr::new(10, 0, 0, 1),
            Ipv4Addr::new(10, 0, 0, 2),
            1000,
            443,
            &[(PP2_TYPE_AWS, &vpce_val)],
        );
        assert_eq!(
            parse_v2(&full[..full.len() - 2]),
            Err(ProxyProtocolError::Truncated)
        );

        // Wrong version (v1 in v2 slot)
        let mut bad_ver = full.clone();
        bad_ver[12] = 0x11;
        assert_eq!(
            parse_v2(&bad_ver),
            Err(ProxyProtocolError::UnsupportedVersion(1))
        );

        // Bad command nibble
        let mut bad_cmd = full.clone();
        bad_cmd[12] = 0x22;
        assert_eq!(
            parse_v2(&bad_cmd),
            Err(ProxyProtocolError::InvalidCommand(2))
        );

        // Oversized payload
        let mut huge = Vec::from(V2_SIGNATURE);
        huge.extend_from_slice(&[0x21, 0x11, 0xFF, 0xFF]);
        assert_eq!(
            parse_v2(&huge),
            Err(ProxyProtocolError::PayloadTooLarge(65535))
        );

        // Non-UTF-8 VPCE ID
        let bad_vpce = encode_v2_ipv4(
            Ipv4Addr::new(10, 0, 0, 1),
            Ipv4Addr::new(10, 0, 0, 2),
            1000,
            443,
            &[(PP2_TYPE_AWS, &[PP2_SUBTYPE_AWS_VPCE_ID, 0xFF, 0xFE])],
        );
        assert!(matches!(
            parse_v2(&bad_vpce),
            Err(ProxyProtocolError::InvalidTlv(_))
        ));
    }

    #[test]
    fn async_read_leaves_trailing_http_bytes_intact() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let vpce_val = aws_vpce_tlv_value("vpce-0abcdef1234567890");
            let mut stream = encode_v2_ipv4(
                Ipv4Addr::new(172, 16, 0, 9),
                Ipv4Addr::new(10, 0, 1, 2),
                44444,
                8443,
                &[(PP2_TYPE_AWS, &vpce_val)],
            );
            let http_tail = b"GET /v1/healthz HTTP/1.1\r\nHost: localhost\r\n\r\n";
            stream.extend_from_slice(http_tail);

            let mut cursor = io::Cursor::new(stream);
            let hdr = read_v2_header(&mut cursor).await.expect("parse header");
            assert_eq!(hdr.vpce_id.as_deref(), Some("vpce-0abcdef1234567890"));
            assert_eq!(hdr.src_ip, Some(IpAddr::V4(Ipv4Addr::new(172, 16, 0, 9))));

            let mut remainder = Vec::new();
            cursor.read_to_end(&mut remainder).await.unwrap();
            assert_eq!(remainder, http_tail);
        });
    }

    #[test]
    fn mode_parsing() {
        assert_eq!(
            ProxyProtocolMode::parse(None).unwrap(),
            ProxyProtocolMode::Off
        );
        assert_eq!(
            ProxyProtocolMode::parse(Some("off")).unwrap(),
            ProxyProtocolMode::Off
        );
        assert_eq!(
            ProxyProtocolMode::parse(Some("v2")).unwrap(),
            ProxyProtocolMode::Required
        );
        assert_eq!(
            ProxyProtocolMode::parse(Some("required")).unwrap(),
            ProxyProtocolMode::Required
        );
        assert!(ProxyProtocolMode::parse(Some("v1")).is_err());
    }
}
