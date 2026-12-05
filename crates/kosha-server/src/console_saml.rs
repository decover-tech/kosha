//! SAML 2.0 Service Provider (SP) for per-organization SSO (#546).
//!
//! Pure-Rust XML DOM, Exclusive XML Canonicalization (`xml-exc-c14n#`),
//! XML-DSig verification, optional XML-Enc (`<saml:EncryptedAssertion>`)
//! decryption, IdP metadata import, SP metadata generation, and HTTP-Redirect
//! AuthnRequest + HTTP-POST ACS verification — built on `xmlparser` and
//! `aws-lc-rs` with `#![forbid(unsafe_code)]`.
// TODO(#546): remove once console.rs SAML SSO routes are wired up.
#![allow(dead_code)]
//!
//! Security invariants:
//! - Rejects DTDs / `<!ENTITY>` (prevents XXE & entity expansion).
//! - Rejects duplicate `ID` attributes across the entire XML document.
//! - Never trusts `<KeyInfo><X509Certificate>` from the untrusted XML; always
//!   verifies against the organization's configured IdP signing certificates.
//! - Rejects SHA-1 and HMAC signature/digest algorithms.
//! - Prevents XML Signature Wrapping (XSW): `<ds:Signature>` must be a direct
//!   child of either the root `<samlp:Response>` or the single direct-child
//!   `<saml:Assertion>`, with a single `<ds:Reference URI="#<id>">` matching
//!   that exact element, and claims are read only from that verified assertion.
//! - Enforces `StatusCode == Success`, `Issuer`, `Destination`, `InResponseTo`,
//!   `Recipient`, `AudienceRestriction`, `NotBefore`, and `NotOnOrAfter`
//!   (with 60s clock skew). Replay protection is enforced by the caller via
//!   `identity::check_and_record_saml_replay`.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io::Write;

use aws_lc_rs::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_128_GCM, AES_256_GCM};
use aws_lc_rs::cipher::{DecryptingKey, DecryptionContext, UnboundCipherKey, AES_128, AES_256};
use aws_lc_rs::digest;
use aws_lc_rs::rsa::{
    OaepPrivateDecryptingKey, PrivateDecryptingKey, OAEP_SHA1_MGF1SHA1, OAEP_SHA256_MGF1SHA256,
};
use aws_lc_rs::signature;
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use flate2::write::DeflateEncoder;
use flate2::Compression;

use crate::console_crypto::constant_time_eq;

const NS_SAMLP: &str = "urn:oasis:names:tc:SAML:2.0:protocol";
const NS_SAML: &str = "urn:oasis:names:tc:SAML:2.0:assertion";
const NS_MD: &str = "urn:oasis:names:tc:SAML:2.0:metadata";
const NS_DS: &str = "http://www.w3.org/2000/09/xmldsig#";
const NS_XENC: &str = "http://www.w3.org/2001/04/xmlenc#";
const NS_EC: &str = "http://www.w3.org/2001/10/xml-exc-c14n#";

const STATUS_SUCCESS: &str = "urn:oasis:names:tc:SAML:2.0:status:Success";
const BINDING_HTTP_POST: &str = "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST";
const BINDING_HTTP_REDIRECT: &str = "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect";
const CM_BEARER: &str = "urn:oasis:names:tc:SAML:2.0:cm:bearer";

const TRANSFORM_ENVELOPED: &str = "http://www.w3.org/2000/09/xmldsig#enveloped-signature";
const C14N_EXC: &str = "http://www.w3.org/2001/10/xml-exc-c14n#";
const C14N_EXC_COMMENTS: &str = "http://www.w3.org/2001/10/xml-exc-c14n#WithComments";

const DIGEST_SHA256: &str = "http://www.w3.org/2001/04/xmlenc#sha256";
const DIGEST_SHA384: &str = "http://www.w3.org/2001/04/xmldsig-more#sha384";
const DIGEST_SHA512: &str = "http://www.w3.org/2001/04/xmlenc#sha512";

const SIG_RSA_SHA256: &str = "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256";
const SIG_RSA_SHA384: &str = "http://www.w3.org/2001/04/xmldsig-more#rsa-sha384";
const SIG_RSA_SHA512: &str = "http://www.w3.org/2001/04/xmldsig-more#rsa-sha512";
const SIG_ECDSA_SHA256: &str = "http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha256";
const SIG_ECDSA_SHA384: &str = "http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha384";

const ENC_AES128_GCM: &str = "http://www.w3.org/2009/xmlenc11#aes128-gcm";
const ENC_AES256_GCM: &str = "http://www.w3.org/2009/xmlenc11#aes256-gcm";
const ENC_AES128_CBC: &str = "http://www.w3.org/2001/04/xmlenc#aes128-cbc";
const ENC_AES256_CBC: &str = "http://www.w3.org/2001/04/xmlenc#aes256-cbc";
const KEY_RSA_OAEP_MGF1P: &str = "http://www.w3.org/2001/04/xmlenc#rsa-oaep-mgf1p";
const KEY_RSA_OAEP: &str = "http://www.w3.org/2009/xmlenc11#rsa-oaep";

/// Maximum XML size accepted (512 KiB).
const MAX_XML_BYTES: usize = 512 * 1024;
/// Maximum XML nesting depth.
const MAX_XML_DEPTH: usize = 64;
/// Clock skew allowed on NotBefore / NotOnOrAfter.
pub(crate) const SKEW_SECS: i64 = 60;

/// Parsed IdP metadata fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IdpMetadata {
    pub entity_id: String,
    pub sso_url: String,
    pub certificates: Vec<String>,
}

/// Verified identity extracted from a SAML 2.0 assertion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VerifiedSamlAssertion {
    pub assertion_id: String,
    /// Assertion expiry in Unix milliseconds (used for replay table TTL).
    pub expires_at_ms: i64,
    pub subject: String,
    pub email: String,
    pub name: String,
}

/// Canonical SP EntityID for an organization.
pub(crate) fn sp_entity_id(public_url: &str, org_id: &str) -> String {
    format!("{public_url}/v1/console/sso/saml/{org_id}")
}

/// Canonical SP Assertion Consumer Service (ACS) URL.
pub(crate) fn acs_url(public_url: &str) -> String {
    format!("{public_url}/v1/console/sso/saml/acs")
}

/// Generate SP SAML 2.0 Metadata XML for an organization.
pub(crate) fn sp_metadata_xml(entity_id: &str, acs: &str, encryption_cert: Option<&str>) -> String {
    let key_desc = match encryption_cert {
        Some(cert) if !cert.trim().is_empty() => {
            let b64 = strip_pem_or_whitespace(cert);
            format!(
                "    <md:KeyDescriptor use=\"encryption\">\n\
                 \x20     <ds:KeyInfo xmlns:ds=\"{NS_DS}\">\n\
                 \x20       <ds:X509Data>\n\
                 \x20         <ds:X509Certificate>{b64}</ds:X509Certificate>\n\
                 \x20       </ds:X509Data>\n\
                 \x20     </ds:KeyInfo>\n\
                 \x20   </md:KeyDescriptor>\n"
            )
        }
        _ => String::new(),
    };
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <md:EntityDescriptor xmlns:md=\"{NS_MD}\" entityID=\"{entity_id}\">\n\
         \x20 <md:SPSSODescriptor AuthnRequestsSigned=\"false\" WantAssertionsSigned=\"true\" \
         protocolSupportEnumeration=\"{NS_SAMLP}\">\n\
         {key_desc}\
         \x20   <md:NameIDFormat>urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress</md:NameIDFormat>\n\
         \x20   <md:AssertionConsumerService Binding=\"{BINDING_HTTP_POST}\" \
         Location=\"{acs}\" index=\"1\"/>\n\
         \x20 </md:SPSSODescriptor>\n\
         </md:EntityDescriptor>\n",
        entity_id = escape_attr(entity_id),
        acs = escape_attr(acs),
    )
}

/// Build an HTTP-Redirect URL carrying a deflated, base64-encoded SAML 2.0
/// AuthnRequest and `RelayState`.
pub(crate) fn build_authn_request_redirect_url(
    sso_url: &str,
    entity_id: &str,
    acs: &str,
    request_id: &str,
    relay_state: &str,
    now_secs: i64,
) -> Result<String, String> {
    let issue_instant = format_iso8601_utc(now_secs);
    let xml = format!(
        "<samlp:AuthnRequest xmlns:samlp=\"{NS_SAMLP}\" xmlns:saml=\"{NS_SAML}\" \
         ID=\"{id}\" Version=\"2.0\" IssueInstant=\"{issue_instant}\" \
         Destination=\"{dest}\" AssertionConsumerServiceURL=\"{acs}\" \
         ProtocolBinding=\"{BINDING_HTTP_POST}\">\
         <saml:Issuer>{issuer}</saml:Issuer>\
         </samlp:AuthnRequest>",
        id = escape_attr(request_id),
        dest = escape_attr(sso_url),
        acs = escape_attr(acs),
        issuer = escape_text(entity_id),
    );
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(xml.as_bytes())
        .map_err(|e| format!("deflate AuthnRequest: {e}"))?;
    let deflated = encoder
        .finish()
        .map_err(|e| format!("finish deflate AuthnRequest: {e}"))?;
    let encoded_req = B64.encode(&deflated);
    let sep = if sso_url.contains('?') { '&' } else { '?' };
    Ok(format!(
        "{sso_url}{sep}SAMLRequest={}&RelayState={}",
        crate::console_oauth::encode(&encoded_req),
        crate::console_oauth::encode(relay_state),
    ))
}

/// Fetch and parse SAML 2.0 IdP metadata from a URL through `console_net`.
pub(crate) fn fetch_idp_metadata(url: &str, allow_insecure: bool) -> Result<IdpMetadata, String> {
    let target = crate::console_net::check_url(url, allow_insecure)?;
    let client = crate::console_net::client_for(&target)?;
    let resp = client
        .get(target.url)
        .header(
            "accept",
            "application/samlmetadata+xml, application/xml, text/xml",
        )
        .send()
        .map_err(|e| format!("GET metadata {url}: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("GET metadata {url}: HTTP {}", resp.status()));
    }
    let bytes = resp
        .bytes()
        .map_err(|e| format!("read metadata {url}: {e}"))?;
    if bytes.len() > MAX_XML_BYTES {
        return Err("IdP metadata XML exceeds maximum size".into());
    }
    let xml = std::str::from_utf8(&bytes).map_err(|_| "IdP metadata is not valid UTF-8")?;
    parse_idp_metadata(xml)
}

/// Parse SAML 2.0 IdP Metadata XML (`EntityDescriptor` / `IDPSSODescriptor`).
pub(crate) fn parse_idp_metadata(xml: &str) -> Result<IdpMetadata, String> {
    let root = parse_xml(xml)?;
    let ed = if root.local == "EntityDescriptor" && root.ns == NS_MD {
        &root
    } else if root.local == "EntitiesDescriptor" && root.ns == NS_MD {
        root.child(NS_MD, "EntityDescriptor")
            .ok_or("EntitiesDescriptor has no EntityDescriptor")?
    } else {
        return Err("metadata root must be md:EntityDescriptor".into());
    };
    let entity_id = ed
        .attr("", "entityID")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or("EntityDescriptor is missing entityID")?
        .to_string();
    let idp_desc = ed
        .child(NS_MD, "IDPSSODescriptor")
        .ok_or("EntityDescriptor has no IDPSSODescriptor")?;

    // Prefer HTTP-Redirect binding (which our AuthnRequest uses), falling back
    // to HTTP-POST if that is the only endpoint advertised.
    let mut redirect_url = None;
    let mut post_url = None;
    for svc in idp_desc.children(NS_MD, "SingleSignOnService") {
        let binding = svc.attr("", "Binding").unwrap_or("");
        let loc = svc.attr("", "Location").map(str::trim).unwrap_or("");
        if loc.is_empty() {
            continue;
        }
        if binding == BINDING_HTTP_REDIRECT && redirect_url.is_none() {
            redirect_url = Some(loc.to_string());
        } else if binding == BINDING_HTTP_POST && post_url.is_none() {
            post_url = Some(loc.to_string());
        }
    }
    let sso_url = redirect_url
        .or(post_url)
        .ok_or("IDPSSODescriptor has no HTTP-Redirect or HTTP-POST SingleSignOnService")?;

    let mut certificates = Vec::new();
    for kd in idp_desc.children(NS_MD, "KeyDescriptor") {
        let use_attr = kd.attr("", "use").unwrap_or("");
        if !use_attr.is_empty() && use_attr != "signing" {
            continue;
        }
        if let Some(ki) = kd.child(NS_DS, "KeyInfo") {
            for x509_data in ki.children(NS_DS, "X509Data") {
                for cert_el in x509_data.children(NS_DS, "X509Certificate") {
                    let b64 = strip_pem_or_whitespace(&cert_el.text());
                    if !b64.is_empty() {
                        // Validate every certificate up front.
                        parse_cert_public_key(&b64)?;
                        if !certificates.contains(&b64) {
                            certificates.push(b64);
                        }
                    }
                }
            }
        }
    }
    if certificates.is_empty() {
        return Err("IDPSSODescriptor has no signing X509Certificate".into());
    }
    Ok(IdpMetadata {
        entity_id,
        sso_url,
        certificates,
    })
}

/// Validate a certificate string (PEM or raw base64 DER) and normalize to
/// whitespace-free base64 DER.
pub(crate) fn validate_and_normalize_cert(raw: &str) -> Result<String, String> {
    let b64 = strip_pem_or_whitespace(raw);
    parse_cert_public_key(&b64)?;
    Ok(b64)
}

/// Verify a base64-encoded SAML 2.0 HTTP-POST `SAMLResponse`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn verify_saml_response(
    saml_response_b64: &str,
    expected_idp_entity_id: &str,
    expected_sp_entity_id: &str,
    expected_acs_url: &str,
    expected_in_response_to: &str,
    idp_certificates: &[String],
    sp_encryption_pkcs8_der: Option<&[u8]>,
    now_secs: i64,
) -> Result<VerifiedSamlAssertion, String> {
    if saml_response_b64.len() > MAX_XML_BYTES * 2 {
        return Err("SAMLResponse exceeds maximum size".into());
    }
    let clean_b64: String = saml_response_b64
        .chars()
        .filter(|c| !c.is_ascii_whitespace())
        .collect();
    let xml_bytes = B64
        .decode(&clean_b64)
        .map_err(|_| "SAMLResponse is not valid base64")?;
    if xml_bytes.len() > MAX_XML_BYTES {
        return Err("decoded SAMLResponse exceeds maximum size".into());
    }
    let xml = std::str::from_utf8(&xml_bytes).map_err(|_| "SAMLResponse is not valid UTF-8")?;
    let root = parse_xml(xml)?;

    if root.ns != NS_SAMLP || root.local != "Response" {
        return Err("SAMLResponse root element must be samlp:Response".into());
    }
    if let Some(dest) = root.attr("", "Destination") {
        if dest != expected_acs_url {
            return Err(format!(
                "SAMLResponse Destination '{dest}' does not match ACS URL"
            ));
        }
    }
    if let Some(irt) = root.attr("", "InResponseTo") {
        if !constant_time_eq(irt.as_bytes(), expected_in_response_to.as_bytes()) {
            return Err("SAMLResponse InResponseTo does not match AuthnRequest ID".into());
        }
    }
    if let Some(resp_issuer) = root.child(NS_SAML, "Issuer") {
        if resp_issuer.text().trim() != expected_idp_entity_id {
            return Err("SAMLResponse Issuer does not match configured IdP EntityID".into());
        }
    }

    // Status must be Success.
    let status = root
        .child(NS_SAMLP, "Status")
        .ok_or("SAMLResponse has no Status")?;
    let status_code = status
        .child(NS_SAMLP, "StatusCode")
        .and_then(|el| el.attr("", "Value"))
        .unwrap_or("");
    if status_code != STATUS_SUCCESS {
        return Err(format!(
            "SAMLResponse status is not Success ({status_code})"
        ));
    }

    // Parse all configured IdP signing public keys.
    let pub_keys: Vec<CertPublicKey> = idp_certificates
        .iter()
        .map(|c| parse_cert_public_key(c))
        .collect::<Result<Vec<_>, _>>()?;
    if pub_keys.is_empty() {
        return Err("no IdP signing certificates configured".into());
    }

    // Check if Response itself has a valid direct-child Signature.
    let response_signed = if root.child(NS_DS, "Signature").is_some() {
        verify_xml_signature(&root, &BTreeMap::new(), &pub_keys, true)?;
        true
    } else {
        false
    };

    // Extract the single direct-child Assertion (plain or EncryptedAssertion).
    let plain_assertions: Vec<&Element> = root.children(NS_SAML, "Assertion").collect();
    let encrypted_assertions: Vec<&Element> =
        root.children(NS_SAML, "EncryptedAssertion").collect();

    if plain_assertions.len() + encrypted_assertions.len() != 1 {
        return Err("SAMLResponse must contain exactly one Assertion".into());
    }

    let decrypted_owned: Option<Element>;
    let (assertion, assertion_ancestor_ns): (&Element, BTreeMap<String, String>) =
        if let Some(plain) = plain_assertions.first() {
            (plain, root.in_scope_ns.clone())
        } else {
            let key_der = sp_encryption_pkcs8_der.ok_or(
            "SAMLResponse contains an EncryptedAssertion, but no SP decryption key is configured",
        )?;
            let dec_xml = decrypt_encrypted_assertion(encrypted_assertions[0], key_der)?;
            decrypted_owned = Some(parse_xml(&dec_xml)?);
            let el = decrypted_owned.as_ref().unwrap();
            if el.ns != NS_SAML || el.local != "Assertion" {
                return Err("decrypted EncryptedAssertion is not a saml:Assertion".into());
            }
            (el, BTreeMap::new())
        };

    // Either the Assertion itself must be signed, or the enclosing Response was
    // signed (note: if the Assertion was encrypted, it must either be signed
    // inside or the Response enclosing the EncryptedAssertion was signed).
    let assertion_signed = if assertion.child(NS_DS, "Signature").is_some() {
        verify_xml_signature(assertion, &assertion_ancestor_ns, &pub_keys, false)?;
        true
    } else {
        false
    };
    if !response_signed && !assertion_signed {
        return Err("neither the SAML Response nor the Assertion is signed".into());
    }

    // Validate Assertion fields.
    let assertion_id = assertion
        .attr("", "ID")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or("SAML Assertion is missing ID")?
        .to_string();

    let assertion_issuer = assertion
        .child(NS_SAML, "Issuer")
        .map(|el| el.text().trim().to_string())
        .unwrap_or_default();
    if assertion_issuer != expected_idp_entity_id {
        return Err(format!(
            "SAML Assertion Issuer '{assertion_issuer}' does not match configured IdP EntityID"
        ));
    }

    // Subject & SubjectConfirmation (bearer).
    let subject_el = assertion
        .child(NS_SAML, "Subject")
        .ok_or("SAML Assertion has no Subject")?;
    let name_id_el = subject_el
        .child(NS_SAML, "NameID")
        .ok_or("SAML Assertion Subject has no NameID")?;
    if name_id_el.has_comment_child {
        return Err("SAML NameID must not contain XML comments".into());
    }
    let name_id = name_id_el.text().trim().to_string();
    if name_id.is_empty() {
        return Err("SAML Assertion NameID is empty".into());
    }

    let mut bearer_ok = false;
    let mut bearer_not_on_or_after: Option<i64> = None;
    for sc in subject_el.children(NS_SAML, "SubjectConfirmation") {
        if sc.attr("", "Method") != Some(CM_BEARER) {
            continue;
        }
        let Some(scd) = sc.child(NS_SAML, "SubjectConfirmationData") else {
            continue;
        };
        let recipient = scd.attr("", "Recipient").unwrap_or("");
        if recipient != expected_acs_url {
            return Err("SAML SubjectConfirmationData Recipient does not match ACS URL".into());
        }
        let irt = scd.attr("", "InResponseTo").unwrap_or("");
        if !constant_time_eq(irt.as_bytes(), expected_in_response_to.as_bytes()) {
            return Err(
                "SAML SubjectConfirmationData InResponseTo does not match AuthnRequest ID".into(),
            );
        }
        let nooa_str = scd
            .attr("", "NotOnOrAfter")
            .ok_or("SAML SubjectConfirmationData is missing NotOnOrAfter")?;
        let nooa = parse_iso8601_utc(nooa_str)?;
        if now_secs >= nooa + SKEW_SECS {
            return Err("SAML SubjectConfirmationData has expired".into());
        }
        bearer_not_on_or_after = Some(nooa);
        bearer_ok = true;
        break;
    }
    if !bearer_ok {
        return Err("SAML Assertion has no valid bearer SubjectConfirmation".into());
    }

    // Conditions: NotBefore, NotOnOrAfter, AudienceRestriction.
    let conditions = assertion
        .child(NS_SAML, "Conditions")
        .ok_or("SAML Assertion has no Conditions")?;
    if let Some(nb_str) = conditions.attr("", "NotBefore") {
        let nb = parse_iso8601_utc(nb_str)?;
        if now_secs + SKEW_SECS < nb {
            return Err("SAML Assertion is not valid yet (NotBefore)".into());
        }
    }
    let cond_nooa_str = conditions
        .attr("", "NotOnOrAfter")
        .ok_or("SAML Assertion Conditions is missing NotOnOrAfter")?;
    let cond_nooa = parse_iso8601_utc(cond_nooa_str)?;
    if now_secs >= cond_nooa + SKEW_SECS {
        return Err("SAML Assertion has expired (Conditions NotOnOrAfter)".into());
    }

    let mut audience_ok = false;
    for ar in conditions.children(NS_SAML, "AudienceRestriction") {
        for aud in ar.children(NS_SAML, "Audience") {
            if aud.text().trim() == expected_sp_entity_id {
                audience_ok = true;
            }
        }
    }
    if !audience_ok {
        return Err("SAML Assertion AudienceRestriction does not include this SP EntityID".into());
    }

    // Extract attributes (email, display name).
    let (attr_email, attr_name) = extract_attributes(assertion);
    let email = attr_email
        .or_else(|| name_id.contains('@').then(|| name_id.clone()))
        .ok_or("SAML Assertion did not provide an email address")?;

    let expires_at_secs = cond_nooa.max(bearer_not_on_or_after.unwrap_or(cond_nooa)) + SKEW_SECS;

    Ok(VerifiedSamlAssertion {
        assertion_id,
        expires_at_ms: expires_at_secs * 1000,
        subject: name_id,
        email,
        name: attr_name.unwrap_or_default(),
    })
}

fn extract_attributes(assertion: &Element) -> (Option<String>, Option<String>) {
    let mut email: Option<String> = None;
    let mut display_name: Option<String> = None;
    let mut first_name: Option<String> = None;
    let mut last_name: Option<String> = None;

    for stmt in assertion.children(NS_SAML, "AttributeStatement") {
        for attr in stmt.children(NS_SAML, "Attribute") {
            let name = attr.attr("", "Name").unwrap_or("").trim();
            let val = attr
                .child(NS_SAML, "AttributeValue")
                .map(|v| v.text().trim().to_string())
                .filter(|v| !v.is_empty());
            let Some(val) = val else { continue };
            match name {
                "email"
                | "mail"
                | "Email"
                | "emailAddress"
                | "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress"
                | "urn:oid:0.9.2342.19200300.100.1.3" => {
                    if email.is_none() {
                        email = Some(val);
                    }
                }
                "displayName"
                | "name"
                | "cn"
                | "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/name"
                | "http://schemas.microsoft.com/identity/claims/displayname"
                | "urn:oid:2.16.840.1.113730.3.1.241" => {
                    if display_name.is_none() {
                        display_name = Some(val);
                    }
                }
                "firstName"
                | "givenName"
                | "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/givenname"
                | "urn:oid:2.5.4.42" => {
                    if first_name.is_none() {
                        first_name = Some(val);
                    }
                }
                "lastName"
                | "sn"
                | "surname"
                | "http://schemas.xmlsoap.org/ws/2005/05/identity/claims/surname"
                | "urn:oid:2.5.4.4" => {
                    last_name.get_or_insert(val);
                }
                _ => {}
            }
        }
    }
    if display_name.is_none() {
        match (first_name, last_name) {
            (Some(f), Some(l)) => display_name = Some(format!("{f} {l}")),
            (Some(f), None) => display_name = Some(f),
            (None, Some(l)) => display_name = Some(l),
            (None, None) => {}
        }
    }
    (email, display_name)
}

// ── XML DOM & Exclusive Canonicalization (exc-c14n) ─────────────────────────

#[derive(Debug, Clone)]
struct XmlAttr {
    prefix: String,
    ns: String,
    local: String,
    value: String,
}

#[derive(Debug, Clone)]
enum Node {
    Element(Element),
    Text(String),
}

#[derive(Debug, Clone)]
struct Element {
    prefix: String,
    ns: String,
    local: String,
    /// Namespace declarations explicitly written on this element (`""` = default).
    declared_ns: BTreeMap<String, String>,
    /// All in-scope namespaces at this element (ancestors + declared_ns).
    in_scope_ns: BTreeMap<String, String>,
    attrs: Vec<XmlAttr>,
    children: Vec<Node>,
    has_comment_child: bool,
}

impl Element {
    fn qname(&self) -> String {
        if self.prefix.is_empty() {
            self.local.clone()
        } else {
            format!("{}:{}", self.prefix, self.local)
        }
    }

    fn attr(&self, ns: &str, local: &str) -> Option<&str> {
        self.attrs
            .iter()
            .find(|a| a.ns == ns && a.local == local)
            .map(|a| a.value.as_str())
    }

    fn children<'a>(&'a self, ns: &'a str, local: &'a str) -> impl Iterator<Item = &'a Element> {
        self.children.iter().filter_map(move |n| match n {
            Node::Element(el) if el.ns == ns && el.local == local => Some(el),
            _ => None,
        })
    }

    fn child(&self, ns: &str, local: &str) -> Option<&Element> {
        self.children.iter().find_map(|n| match n {
            Node::Element(el) if el.ns == ns && el.local == local => Some(el),
            _ => None,
        })
    }

    fn text(&self) -> String {
        let mut out = String::new();
        for c in &self.children {
            if let Node::Text(t) = c {
                out.push_str(t);
            }
        }
        out
    }
}

fn parse_xml(xml: &str) -> Result<Element, String> {
    if xml.len() > MAX_XML_BYTES {
        return Err("XML document exceeds maximum size".into());
    }
    // Normalize CRLF and lone CR to LF (XML 1.0 §2.11).
    let normalized = xml.replace("\r\n", "\n").replace('\r', "\n");
    let mut stack: Vec<Element> = Vec::new();
    let mut seen_ids: HashSet<String> = HashSet::new();
    let mut root: Option<Element> = None;

    // Pending element being constructed while its attributes are parsed.
    struct Pending {
        prefix: String,
        local: String,
        raw_attrs: Vec<(String, String, String)>,
        declared_ns: BTreeMap<String, String>,
    }
    let mut pending: Option<Pending> = None;

    for token in xmlparser::Tokenizer::from(normalized.as_str()) {
        let token = token.map_err(|e| format!("malformed XML: {e}"))?;
        match token {
            xmlparser::Token::DtdStart { .. }
            | xmlparser::Token::EmptyDtd { .. }
            | xmlparser::Token::EntityDeclaration { .. }
            | xmlparser::Token::DtdEnd { .. } => {
                return Err("XML DTD/ENTITY declarations are forbidden".into());
            }
            xmlparser::Token::Declaration { .. }
            | xmlparser::Token::ProcessingInstruction { .. } => {}
            xmlparser::Token::Comment { .. } => {
                if let Some(top) = stack.last_mut() {
                    top.has_comment_child = true;
                }
            }
            xmlparser::Token::ElementStart { prefix, local, .. } => {
                if stack.len() >= MAX_XML_DEPTH {
                    return Err("XML nesting depth exceeded".into());
                }
                pending = Some(Pending {
                    prefix: prefix.as_str().to_string(),
                    local: local.as_str().to_string(),
                    raw_attrs: Vec::new(),
                    declared_ns: BTreeMap::new(),
                });
            }
            xmlparser::Token::Attribute {
                prefix,
                local,
                value,
                ..
            } => {
                let p = pending
                    .as_mut()
                    .ok_or("XML attribute outside element start")?;
                let val = unescape_xml(value.as_str())?;
                if prefix.as_str().is_empty() && local.as_str() == "xmlns" {
                    p.declared_ns.insert(String::new(), val);
                } else if prefix.as_str() == "xmlns" {
                    p.declared_ns.insert(local.as_str().to_string(), val);
                } else {
                    p.raw_attrs.push((
                        prefix.as_str().to_string(),
                        local.as_str().to_string(),
                        val,
                    ));
                }
            }
            xmlparser::Token::ElementEnd { end, .. } => match end {
                xmlparser::ElementEnd::Open | xmlparser::ElementEnd::Empty => {
                    let p = pending.take().ok_or("unexpected XML element end")?;
                    let mut in_scope_ns = stack
                        .last()
                        .map(|parent| parent.in_scope_ns.clone())
                        .unwrap_or_default();
                    for (k, v) in &p.declared_ns {
                        if v.is_empty() && k.is_empty() {
                            in_scope_ns.remove("");
                        } else {
                            in_scope_ns.insert(k.clone(), v.clone());
                        }
                    }
                    let el_ns = if p.prefix.is_empty() {
                        in_scope_ns.get("").cloned().unwrap_or_default()
                    } else {
                        in_scope_ns
                            .get(&p.prefix)
                            .cloned()
                            .ok_or_else(|| format!("unbound XML prefix '{}'", p.prefix))?
                    };
                    let mut attrs = Vec::with_capacity(p.raw_attrs.len());
                    for (ap, al, av) in p.raw_attrs {
                        let ans = if ap.is_empty() {
                            String::new()
                        } else if ap == "xml" {
                            "http://www.w3.org/XML/1998/namespace".to_string()
                        } else {
                            in_scope_ns
                                .get(&ap)
                                .cloned()
                                .ok_or_else(|| format!("unbound attribute prefix '{ap}'"))?
                        };
                        if al == "ID" && ans.is_empty() && !seen_ids.insert(av.clone()) {
                            return Err(format!("duplicate XML ID attribute '{av}'"));
                        }
                        attrs.push(XmlAttr {
                            prefix: ap,
                            ns: ans,
                            local: al,
                            value: av,
                        });
                    }
                    let el = Element {
                        prefix: p.prefix,
                        ns: el_ns,
                        local: p.local,
                        declared_ns: p.declared_ns,
                        in_scope_ns,
                        attrs,
                        children: Vec::new(),
                        has_comment_child: false,
                    };
                    if matches!(end, xmlparser::ElementEnd::Empty) {
                        if let Some(parent) = stack.last_mut() {
                            parent.children.push(Node::Element(el));
                        } else {
                            if root.is_some() {
                                return Err("multiple XML root elements".into());
                            }
                            root = Some(el);
                        }
                    } else {
                        stack.push(el);
                    }
                }
                xmlparser::ElementEnd::Close(prefix, local) => {
                    let el = stack.pop().ok_or("unmatched XML closing tag")?;
                    if el.prefix != prefix.as_str() || el.local != local.as_str() {
                        return Err("mismatched XML closing tag".into());
                    }
                    if let Some(parent) = stack.last_mut() {
                        parent.children.push(Node::Element(el));
                    } else {
                        if root.is_some() {
                            return Err("multiple XML root elements".into());
                        }
                        root = Some(el);
                    }
                }
            },
            xmlparser::Token::Text { text } => {
                if let Some(parent) = stack.last_mut() {
                    let s = unescape_xml(text.as_str())?;
                    parent.children.push(Node::Text(s));
                }
            }
            xmlparser::Token::Cdata { text, .. } => {
                if let Some(parent) = stack.last_mut() {
                    parent.children.push(Node::Text(text.as_str().to_string()));
                }
            }
        }
    }

    if !stack.is_empty() {
        return Err("unclosed XML element".into());
    }
    root.ok_or_else(|| "empty XML document".into())
}

fn unescape_xml(s: &str) -> Result<String, String> {
    if !s.contains('&') {
        return Ok(s.to_string());
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        rest = &rest[amp + 1..];
        let semi = rest.find(';').ok_or("unterminated XML entity")?;
        let ent = &rest[..semi];
        rest = &rest[semi + 1..];
        match ent {
            "amp" => out.push('&'),
            "lt" => out.push('<'),
            "gt" => out.push('>'),
            "quot" => out.push('"'),
            "apos" => out.push('\''),
            _ if ent.starts_with("#x") || ent.starts_with("#X") => {
                let code = u32::from_str_radix(&ent[2..], 16)
                    .map_err(|_| format!("invalid hex character reference '&{ent};'"))?;
                let ch = char::from_u32(code)
                    .ok_or_else(|| format!("invalid Unicode scalar in '&{ent};'"))?;
                out.push(ch);
            }
            _ if ent.starts_with('#') => {
                let code = ent[1..]
                    .parse::<u32>()
                    .map_err(|_| format!("invalid decimal character reference '&{ent};'"))?;
                let ch = char::from_u32(code)
                    .ok_or_else(|| format!("invalid Unicode scalar in '&{ent};'"))?;
                out.push(ch);
            }
            _ => return Err(format!("unknown XML entity '&{ent};'")),
        }
    }
    out.push_str(rest);
    Ok(out)
}

fn escape_text(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\r' => out.push_str("&#xD;"),
            _ => out.push(ch),
        }
    }
    out
}

fn escape_attr(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '"' => out.push_str("&quot;"),
            '\t' => out.push_str("&#x9;"),
            '\n' => out.push_str("&#xA;"),
            '\r' => out.push_str("&#xD;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Exclusive XML Canonicalization (W3C `http://www.w3.org/2001/10/xml-exc-c14n#`).
fn exc_c14n(
    el: &Element,
    ancestor_ns: &BTreeMap<String, String>,
    skip_direct_signature: bool,
    inclusive_prefixes: &[String],
) -> String {
    let mut out = String::new();
    let mut rendered_ns: BTreeMap<String, String> = BTreeMap::new();
    exc_c14n_elem(
        el,
        ancestor_ns,
        &mut rendered_ns,
        skip_direct_signature,
        inclusive_prefixes,
        &mut out,
    );
    out
}

fn exc_c14n_elem(
    el: &Element,
    ancestor_ns: &BTreeMap<String, String>,
    rendered_ns: &mut BTreeMap<String, String>,
    skip_direct_signature: bool,
    inclusive_prefixes: &[String],
    out: &mut String,
) {
    // Combine ancestor_ns + el.in_scope_ns for prefix lookup.
    let mut scope = ancestor_ns.clone();
    for (k, v) in &el.in_scope_ns {
        scope.insert(k.clone(), v.clone());
    }

    // Visibly utilized prefixes: element's own prefix, attribute prefixes, and
    // any prefix in InclusiveNamespaces PrefixList that is in scope.
    let mut utilized: BTreeSet<String> = BTreeSet::new();
    utilized.insert(el.prefix.clone());
    for attr in &el.attrs {
        if !attr.prefix.is_empty() && attr.prefix != "xml" {
            utilized.insert(attr.prefix.clone());
        }
    }
    for p in inclusive_prefixes {
        let key = if p == "#default" { "" } else { p.as_str() };
        if scope.contains_key(key) {
            utilized.insert(key.to_string());
        }
    }

    // Determine namespace declarations to render on this element (sorted by
    // prefix, with "" first).
    let mut ns_to_render: Vec<(String, String)> = Vec::new();
    let prev_rendered = rendered_ns.clone();
    for prefix in utilized {
        let uri = scope.get(&prefix).cloned().unwrap_or_default();
        if prefix.is_empty() {
            // Default namespace: render if non-empty and differs from rendered,
            // or if empty and an ancestor rendered a non-empty default ns.
            let prev = rendered_ns.get("").map(String::as_str).unwrap_or("");
            if uri != prev {
                ns_to_render.push((String::new(), uri.clone()));
                if uri.is_empty() {
                    rendered_ns.remove("");
                } else {
                    rendered_ns.insert(String::new(), uri);
                }
            }
        } else if !uri.is_empty() && rendered_ns.get(&prefix).map(String::as_str) != Some(&uri) {
            ns_to_render.push((prefix.clone(), uri.clone()));
            rendered_ns.insert(prefix, uri);
        }
    }
    ns_to_render.sort_by(|a, b| a.0.cmp(&b.0));

    let qname = el.qname();
    out.push('<');
    out.push_str(&qname);

    for (prefix, uri) in &ns_to_render {
        if prefix.is_empty() {
            out.push_str(" xmlns=\"");
        } else {
            out.push_str(" xmlns:");
            out.push_str(prefix);
            out.push_str("=\"");
        }
        out.push_str(&escape_attr(uri));
        out.push('"');
    }

    // Attributes sorted by (namespace URI, local name).
    let mut sorted_attrs: Vec<&XmlAttr> = el.attrs.iter().collect();
    sorted_attrs.sort_by(|a, b| (&a.ns, &a.local).cmp(&(&b.ns, &b.local)));
    for attr in sorted_attrs {
        out.push(' ');
        if !attr.prefix.is_empty() {
            out.push_str(&attr.prefix);
            out.push(':');
        }
        out.push_str(&attr.local);
        out.push_str("=\"");
        out.push_str(&escape_attr(&attr.value));
        out.push('"');
    }
    out.push('>');

    for child in &el.children {
        match child {
            Node::Text(t) => out.push_str(&escape_text(t)),
            Node::Element(c) => {
                if skip_direct_signature && c.ns == NS_DS && c.local == "Signature" {
                    continue;
                }
                exc_c14n_elem(c, &scope, rendered_ns, false, inclusive_prefixes, out);
            }
        }
    }

    out.push_str("</");
    out.push_str(&qname);
    out.push('>');

    *rendered_ns = prev_rendered;
}

// ── XML-DSig verification ───────────────────────────────────────────────────

fn verify_xml_signature(
    target: &Element,
    target_ancestor_ns: &BTreeMap<String, String>,
    idp_keys: &[CertPublicKey],
    is_root: bool,
) -> Result<(), String> {
    let sigs: Vec<&Element> = target.children(NS_DS, "Signature").collect();
    if sigs.len() != 1 {
        return Err("expected exactly one direct-child ds:Signature".into());
    }
    let sig = sigs[0];
    let signed_info = sig
        .child(NS_DS, "SignedInfo")
        .ok_or("ds:Signature has no ds:SignedInfo")?;

    // Check CanonicalizationMethod.
    let c14n_el = signed_info
        .child(NS_DS, "CanonicalizationMethod")
        .ok_or("ds:SignedInfo has no ds:CanonicalizationMethod")?;
    let c14n_alg = c14n_el.attr("", "Algorithm").unwrap_or("");
    if c14n_alg != C14N_EXC && c14n_alg != C14N_EXC_COMMENTS {
        return Err(format!("unsupported CanonicalizationMethod '{c14n_alg}'"));
    }
    let si_inclusive = inclusive_prefixes_of(c14n_el);

    // Check SignatureMethod (reject SHA-1 / HMAC / unknown).
    let sig_method = signed_info
        .child(NS_DS, "SignatureMethod")
        .and_then(|el| el.attr("", "Algorithm"))
        .unwrap_or("");
    let sig_alg = match sig_method {
        SIG_RSA_SHA256 | SIG_RSA_SHA384 | SIG_RSA_SHA512 | SIG_ECDSA_SHA256 | SIG_ECDSA_SHA384 => {
            sig_method
        }
        other => return Err(format!("unsupported or weak SignatureMethod '{other}'")),
    };

    // Require exactly one Reference pointing to this target element.
    let refs: Vec<&Element> = signed_info.children(NS_DS, "Reference").collect();
    if refs.len() != 1 {
        return Err("ds:SignedInfo must contain exactly one ds:Reference".into());
    }
    let reference = refs[0];
    let uri = reference.attr("", "URI").unwrap_or("");
    let target_id = target.attr("", "ID").unwrap_or("");
    let uri_matches = if uri.is_empty() {
        is_root
    } else if let Some(ref_id) = uri.strip_prefix('#') {
        !target_id.is_empty() && ref_id == target_id
    } else {
        false
    };
    if !uri_matches {
        return Err(format!(
            "ds:Reference URI '{uri}' does not match signed element ID '#{target_id}'"
        ));
    }

    // Validate Transforms: only enveloped-signature and exc-c14n are permitted.
    let mut ref_inclusive = Vec::new();
    let mut saw_enveloped = false;
    if let Some(transforms) = reference.child(NS_DS, "Transforms") {
        for tr in transforms.children(NS_DS, "Transform") {
            match tr.attr("", "Algorithm").unwrap_or("") {
                TRANSFORM_ENVELOPED => saw_enveloped = true,
                C14N_EXC | C14N_EXC_COMMENTS => {
                    ref_inclusive = inclusive_prefixes_of(tr);
                }
                other => return Err(format!("unsupported ds:Transform '{other}'")),
            }
        }
    }
    if !saw_enveloped {
        return Err("ds:Reference is missing enveloped-signature transform".into());
    }

    // Compute digest of canonicalized target (omitting the enveloped Signature).
    let digest_alg = reference
        .child(NS_DS, "DigestMethod")
        .and_then(|el| el.attr("", "Algorithm"))
        .unwrap_or("");
    let expected_digest_b64 = reference
        .child(NS_DS, "DigestValue")
        .map(|el| strip_pem_or_whitespace(&el.text()))
        .ok_or("ds:Reference has no ds:DigestValue")?;
    let expected_digest = B64
        .decode(&expected_digest_b64)
        .map_err(|_| "malformed ds:DigestValue base64")?;

    let canonical_target = exc_c14n(target, target_ancestor_ns, true, &ref_inclusive);
    let computed_digest = match digest_alg {
        DIGEST_SHA256 => digest::digest(&digest::SHA256, canonical_target.as_bytes()),
        DIGEST_SHA384 => digest::digest(&digest::SHA384, canonical_target.as_bytes()),
        DIGEST_SHA512 => digest::digest(&digest::SHA512, canonical_target.as_bytes()),
        other => return Err(format!("unsupported or weak DigestMethod '{other}'")),
    };
    if !constant_time_eq(computed_digest.as_ref(), &expected_digest) {
        return Err("XML signature digest mismatch".into());
    }

    // Canonicalize SignedInfo and verify SignatureValue against any configured IdP cert.
    let sig_val_b64 = sig
        .child(NS_DS, "SignatureValue")
        .map(|el| strip_pem_or_whitespace(&el.text()))
        .ok_or("ds:Signature has no ds:SignatureValue")?;
    let sig_bytes = B64
        .decode(&sig_val_b64)
        .map_err(|_| "malformed ds:SignatureValue base64")?;

    let mut si_ancestor = target_ancestor_ns.clone();
    for (k, v) in &sig.in_scope_ns {
        si_ancestor.insert(k.clone(), v.clone());
    }
    let canonical_si = exc_c14n(signed_info, &si_ancestor, false, &si_inclusive);

    for key in idp_keys {
        if verify_sig_bytes(sig_alg, key, canonical_si.as_bytes(), &sig_bytes) {
            return Ok(());
        }
    }
    Err("XML signature verification failed against configured IdP certificates".into())
}

fn inclusive_prefixes_of(el: &Element) -> Vec<String> {
    el.child(NS_EC, "InclusiveNamespaces")
        .and_then(|inc| inc.attr("", "PrefixList"))
        .map(|list| list.split_whitespace().map(str::to_string).collect())
        .unwrap_or_default()
}

fn verify_sig_bytes(sig_alg: &str, key: &CertPublicKey, message: &[u8], sig_bytes: &[u8]) -> bool {
    match (sig_alg, key) {
        (SIG_RSA_SHA256, CertPublicKey::Rsa { n, e }) => signature::RsaPublicKeyComponents { n, e }
            .verify(&signature::RSA_PKCS1_2048_8192_SHA256, message, sig_bytes)
            .is_ok(),
        (SIG_RSA_SHA384, CertPublicKey::Rsa { n, e }) => signature::RsaPublicKeyComponents { n, e }
            .verify(&signature::RSA_PKCS1_2048_8192_SHA384, message, sig_bytes)
            .is_ok(),
        (SIG_RSA_SHA512, CertPublicKey::Rsa { n, e }) => signature::RsaPublicKeyComponents { n, e }
            .verify(&signature::RSA_PKCS1_2048_8192_SHA512, message, sig_bytes)
            .is_ok(),
        (SIG_ECDSA_SHA256, CertPublicKey::EcP256(point)) => {
            signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, point)
                .verify(message, sig_bytes)
                .is_ok()
        }
        (SIG_ECDSA_SHA384, CertPublicKey::EcP384(point)) => {
            signature::UnparsedPublicKey::new(&signature::ECDSA_P384_SHA384_FIXED, point)
                .verify(message, sig_bytes)
                .is_ok()
        }
        _ => false,
    }
}

// ── Optional XML-Enc (<saml:EncryptedAssertion>) decryption ─────────────────

fn decrypt_encrypted_assertion(enc_el: &Element, pkcs8_der: &[u8]) -> Result<String, String> {
    let enc_data = enc_el
        .child(NS_XENC, "EncryptedData")
        .ok_or("EncryptedAssertion has no xenc:EncryptedData")?;
    let data_alg = enc_data
        .child(NS_XENC, "EncryptionMethod")
        .and_then(|el| el.attr("", "Algorithm"))
        .unwrap_or("");

    // EncryptedKey can be inside EncryptedData/KeyInfo or as a sibling under EncryptedAssertion.
    let enc_key = enc_data
        .child(NS_DS, "KeyInfo")
        .and_then(|ki| ki.child(NS_XENC, "EncryptedKey"))
        .or_else(|| enc_el.child(NS_XENC, "EncryptedKey"))
        .ok_or("EncryptedAssertion has no xenc:EncryptedKey")?;

    let key_method_el = enc_key
        .child(NS_XENC, "EncryptionMethod")
        .ok_or("EncryptedKey has no xenc:EncryptionMethod")?;
    let key_alg = key_method_el.attr("", "Algorithm").unwrap_or("");
    let oaep_alg = match key_alg {
        KEY_RSA_OAEP_MGF1P => &OAEP_SHA1_MGF1SHA1,
        KEY_RSA_OAEP => {
            let digest_alg = key_method_el
                .child(NS_DS, "DigestMethod")
                .and_then(|d| d.attr("", "Algorithm"))
                .unwrap_or(DIGEST_SHA256);
            match digest_alg {
                DIGEST_SHA256 => &OAEP_SHA256_MGF1SHA256,
                "http://www.w3.org/2000/09/xmldsig#sha1" => &OAEP_SHA1_MGF1SHA1,
                other => return Err(format!("unsupported RSA-OAEP DigestMethod '{other}'")),
            }
        }
        other => return Err(format!("unsupported EncryptedKey algorithm '{other}'")),
    };

    let enc_key_b64 = enc_key
        .child(NS_XENC, "CipherData")
        .and_then(|cd| cd.child(NS_XENC, "CipherValue"))
        .map(|cv| strip_pem_or_whitespace(&cv.text()))
        .ok_or("EncryptedKey has no CipherValue")?;
    let enc_key_bytes = B64
        .decode(&enc_key_b64)
        .map_err(|_| "malformed EncryptedKey CipherValue")?;

    let priv_key = PrivateDecryptingKey::from_pkcs8(pkcs8_der)
        .map_err(|_| "invalid SP decryption private key (PKCS#8)")?;
    let oaep_key = OaepPrivateDecryptingKey::new(priv_key)
        .map_err(|_| "cannot initialize RSA-OAEP decrypting key")?;
    let mut sym_key_buf = vec![0u8; oaep_key.min_output_size()];
    let sym_key = oaep_key
        .decrypt(oaep_alg, &enc_key_bytes, &mut sym_key_buf, None)
        .map_err(|_| "RSA-OAEP decryption of EncryptedKey failed")?;

    let cipher_b64 = enc_data
        .child(NS_XENC, "CipherData")
        .and_then(|cd| cd.child(NS_XENC, "CipherValue"))
        .map(|cv| strip_pem_or_whitespace(&cv.text()))
        .ok_or("EncryptedData has no CipherValue")?;
    let cipher_bytes = B64
        .decode(&cipher_b64)
        .map_err(|_| "malformed EncryptedData CipherValue")?;

    let plaintext = match data_alg {
        ENC_AES128_GCM | ENC_AES256_GCM => {
            if cipher_bytes.len() < 12 + 16 {
                return Err("AES-GCM CipherValue too short".into());
            }
            let nonce_bytes: [u8; 12] = cipher_bytes[..12].try_into().unwrap();
            let alg = if data_alg == ENC_AES128_GCM {
                &AES_128_GCM
            } else {
                &AES_256_GCM
            };
            let key = LessSafeKey::new(
                UnboundKey::new(alg, sym_key).map_err(|_| "invalid AES-GCM key length")?,
            );
            let mut buf = cipher_bytes[12..].to_vec();
            let plain = key
                .open_in_place(
                    Nonce::assume_unique_for_key(nonce_bytes),
                    Aad::empty(),
                    &mut buf,
                )
                .map_err(|_| "AES-GCM decryption of EncryptedAssertion failed")?;
            plain.to_vec()
        }
        ENC_AES128_CBC | ENC_AES256_CBC => {
            if cipher_bytes.len() < 32 || cipher_bytes.len() % 16 != 0 {
                return Err("AES-CBC CipherValue has invalid length".into());
            }
            let iv: [u8; 16] = cipher_bytes[..16].try_into().unwrap();
            let alg = if data_alg == ENC_AES128_CBC {
                &AES_128
            } else {
                &AES_256
            };
            let unbound =
                UnboundCipherKey::new(alg, sym_key).map_err(|_| "invalid AES-CBC key length")?;
            let dec = DecryptingKey::cbc(unbound).map_err(|_| "AES-CBC init failed")?;
            let mut buf = cipher_bytes[16..].to_vec();
            let plain = dec
                .decrypt(&mut buf, DecryptionContext::Iv128(iv.into()))
                .map_err(|_| "AES-CBC decryption of EncryptedAssertion failed")?;
            // W3C XML-Enc §5.2.1 padding: last byte is pad length (1..=16).
            let pad = *plain.last().ok_or("empty AES-CBC plaintext")? as usize;
            if pad == 0 || pad > 16 || pad > plain.len() {
                return Err("invalid XML-Enc AES-CBC padding".into());
            }
            plain[..plain.len() - pad].to_vec()
        }
        other => return Err(format!("unsupported EncryptedData algorithm '{other}'")),
    };

    String::from_utf8(plaintext).map_err(|_| "decrypted assertion is not valid UTF-8".into())
}

// ── Minimal ASN.1 DER X.509 SPKI extractor ──────────────────────────────────

#[derive(Debug, Clone)]
enum CertPublicKey {
    Rsa { n: Vec<u8>, e: Vec<u8> },
    EcP256(Vec<u8>),
    EcP384(Vec<u8>),
}

// OIDs (value bytes only, without tag/len)
const OID_RSA_ENCRYPTION: &[u8] = &[0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x01, 0x01];
const OID_EC_PUBLIC_KEY: &[u8] = &[0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x02, 0x01];
const OID_SECP256R1: &[u8] = &[0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x03, 0x01, 0x07];
const OID_SECP384R1: &[u8] = &[0x2B, 0x81, 0x04, 0x00, 0x22];

fn strip_pem_or_whitespace(raw: &str) -> String {
    raw.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("-----"))
        .collect::<Vec<_>>()
        .join("")
        .chars()
        .filter(|c| !c.is_ascii_whitespace())
        .collect()
}

fn read_der<'a>(input: &'a [u8], pos: &mut usize) -> Result<(u8, &'a [u8]), String> {
    if *pos >= input.len() {
        return Err("truncated DER".into());
    }
    let tag = input[*pos];
    *pos += 1;
    if *pos >= input.len() {
        return Err("truncated DER length".into());
    }
    let first = input[*pos];
    *pos += 1;
    let len = if (first & 0x80) == 0 {
        first as usize
    } else {
        let count = (first & 0x7F) as usize;
        if count == 0 || count > 4 || *pos + count > input.len() {
            return Err("invalid DER length".into());
        }
        let mut l = 0usize;
        for _ in 0..count {
            l = (l << 8) | (input[*pos] as usize);
            *pos += 1;
        }
        l
    };
    if *pos + len > input.len() {
        return Err("DER element exceeds buffer".into());
    }
    let value = &input[*pos..*pos + len];
    *pos += len;
    Ok((tag, value))
}

fn parse_cert_public_key(cert_str: &str) -> Result<CertPublicKey, String> {
    let b64 = strip_pem_or_whitespace(cert_str);
    let der = B64
        .decode(&b64)
        .map_err(|_| "IdP certificate is not valid PEM or base64 DER")?;
    let mut pos = 0;
    let (tag, cert_seq) = read_der(&der, &mut pos)?;
    if tag != 0x30 {
        return Err("X.509 certificate must be a DER SEQUENCE".into());
    }
    let mut cpos = 0;
    let (tag, tbs) = read_der(cert_seq, &mut cpos)?;
    if tag != 0x30 {
        return Err("X.509 TBSCertificate must be a DER SEQUENCE".into());
    }
    let mut tpos = 0;
    // [0] version (optional)
    if tpos < tbs.len() && tbs[tpos] == 0xA0 {
        let _ = read_der(tbs, &mut tpos)?;
    }
    // serialNumber, signature, issuer, validity, subject
    for _ in 0..5 {
        let _ = read_der(tbs, &mut tpos)?;
    }
    // subjectPublicKeyInfo
    let (tag, spki) = read_der(tbs, &mut tpos)?;
    if tag != 0x30 {
        return Err("X.509 SubjectPublicKeyInfo must be a DER SEQUENCE".into());
    }
    let mut spos = 0;
    let (tag, alg_seq) = read_der(spki, &mut spos)?;
    if tag != 0x30 {
        return Err("SPKI AlgorithmIdentifier must be a SEQUENCE".into());
    }
    let (tag, bit_str) = read_der(spki, &mut spos)?;
    if tag != 0x03 || bit_str.is_empty() || bit_str[0] != 0 {
        return Err("SPKI subjectPublicKey must be an aligned BIT STRING".into());
    }
    let key_bytes = &bit_str[1..];

    let mut apos = 0;
    let (tag, alg_oid) = read_der(alg_seq, &mut apos)?;
    if tag != 0x06 {
        return Err("SPKI algorithm OID missing".into());
    }
    if alg_oid == OID_RSA_ENCRYPTION {
        let mut rpos = 0;
        let (tag, rsa_seq) = read_der(key_bytes, &mut rpos)?;
        if tag != 0x30 {
            return Err("RSA public key must be a SEQUENCE".into());
        }
        let mut kpos = 0;
        let (nt, n) = read_der(rsa_seq, &mut kpos)?;
        let (et, e) = read_der(rsa_seq, &mut kpos)?;
        if nt != 0x02 || et != 0x02 {
            return Err("RSA modulus/exponent must be INTEGERs".into());
        }
        let strip = |b: &[u8]| {
            b.iter()
                .copied()
                .skip_while(|x| *x == 0)
                .collect::<Vec<u8>>()
        };
        Ok(CertPublicKey::Rsa {
            n: strip(n),
            e: strip(e),
        })
    } else if alg_oid == OID_EC_PUBLIC_KEY {
        let (tag, curve_oid) = read_der(alg_seq, &mut apos)?;
        if tag != 0x06 {
            return Err("EC public key missing curve OID".into());
        }
        if curve_oid == OID_SECP256R1 {
            Ok(CertPublicKey::EcP256(key_bytes.to_vec()))
        } else if curve_oid == OID_SECP384R1 {
            Ok(CertPublicKey::EcP384(key_bytes.to_vec()))
        } else {
            Err("unsupported EC curve in IdP certificate (expected P-256 or P-384)".into())
        }
    } else {
        Err("unsupported IdP certificate key type (expected RSA or EC P-256/P-384)".into())
    }
}

// ── ISO-8601 UTC timestamps ─────────────────────────────────────────────────

/// Parse an ISO-8601 / RFC 3339 timestamp (`YYYY-MM-DDTHH:MM:SS[.fff](Z|±HH:MM)`).
pub(crate) fn parse_iso8601_utc(s: &str) -> Result<i64, String> {
    let s = s.trim();
    if s.len() < 20 {
        return Err(format!("invalid ISO-8601 timestamp '{s}'"));
    }
    let b = s.as_bytes();
    if b[4] != b'-'
        || b[7] != b'-'
        || (b[10] != b'T' && b[10] != b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return Err(format!("invalid ISO-8601 timestamp '{s}'"));
    }
    let num = |range: std::ops::Range<usize>| -> Result<i64, String> {
        s[range]
            .parse::<i64>()
            .map_err(|_| format!("invalid ISO-8601 timestamp '{s}'"))
    };
    let year = num(0..4)?;
    let month = num(5..7)?;
    let day = num(8..10)?;
    let hour = num(11..13)?;
    let min = num(14..16)?;
    let sec = num(17..19)?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
        || !(0..=60).contains(&sec)
    {
        return Err(format!("out-of-range ISO-8601 timestamp '{s}'"));
    }
    let mut rest = &s[19..];
    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits = after_dot.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return Err(format!("invalid fractional seconds in '{s}'"));
        }
        rest = &after_dot[digits..];
    }
    let tz_offset_secs = if rest == "Z" || rest == "z" {
        0
    } else if rest.len() == 6
        && (rest.starts_with('+') || rest.starts_with('-'))
        && rest.as_bytes()[3] == b':'
    {
        let sign = if rest.starts_with('+') { 1 } else { -1 };
        let th: i64 = rest[1..3]
            .parse()
            .map_err(|_| format!("invalid timezone in '{s}'"))?;
        let tm: i64 = rest[4..6]
            .parse()
            .map_err(|_| format!("invalid timezone in '{s}'"))?;
        sign * (th * 3600 + tm * 60)
    } else {
        return Err(format!("missing or invalid timezone in '{s}'"));
    };

    // Howard Hinnant's civil-from-days inverse (days since 1970-01-01).
    let days = days_from_civil(year, month, day);
    Ok(days * 86_400 + hour * 3600 + min * 60 + sec - tz_offset_secs)
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn format_iso8601_utc(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec:02}Z")
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use aws_lc_rs::encoding::AsDer;
    use aws_lc_rs::rsa::OaepPublicEncryptingKey;
    use aws_lc_rs::signature::{RsaKeyPair, RSA_PKCS1_SHA256};

    /// A self-signed RSA IdP keypair + X.509 certificate for SAML tests.
    pub(crate) struct TestSamlIdp {
        pub entity_id: String,
        pub sso_url: String,
        pair: RsaKeyPair,
        pub cert_b64: String,
        pub cert_pem: String,
    }

    impl TestSamlIdp {
        pub(crate) fn new(entity_id: &str, sso_url: &str) -> Self {
            let pair = RsaKeyPair::generate(aws_lc_rs::rsa::KeySize::Rsa2048).unwrap();
            let pkcs8 = pair.as_der().unwrap();
            let rcgen_key = rcgen::KeyPair::try_from(pkcs8.as_ref()).unwrap();
            let params = rcgen::CertificateParams::new(vec!["idp.example".into()]).unwrap();
            let cert = params.self_signed(&rcgen_key).unwrap();
            let cert_b64 = B64.encode(cert.der().as_ref());
            let cert_pem = cert.pem();
            Self {
                entity_id: entity_id.to_string(),
                sso_url: sso_url.to_string(),
                pair,
                cert_b64,
                cert_pem,
            }
        }

        pub(crate) fn metadata_xml(&self) -> String {
            format!(
                "<md:EntityDescriptor xmlns:md=\"{NS_MD}\" entityID=\"{}\">\
                 <md:IDPSSODescriptor protocolSupportEnumeration=\"{NS_SAMLP}\">\
                 <md:KeyDescriptor use=\"signing\">\
                 <ds:KeyInfo xmlns:ds=\"{NS_DS}\"><ds:X509Data>\
                 <ds:X509Certificate>{}</ds:X509Certificate>\
                 </ds:X509Data></ds:KeyInfo></md:KeyDescriptor>\
                 <md:SingleSignOnService Binding=\"{BINDING_HTTP_REDIRECT}\" Location=\"{}\"/>\
                 </md:IDPSSODescriptor></md:EntityDescriptor>",
                self.entity_id, self.cert_b64, self.sso_url
            )
        }

        /// Build a signed `<saml:Assertion>` XML string (enveloped RSA-SHA256).
        #[allow(clippy::too_many_arguments)]
        pub(crate) fn signed_assertion_xml(
            &self,
            assertion_id: &str,
            sp_entity_id: &str,
            acs: &str,
            in_response_to: &str,
            subject: &str,
            email: &str,
            name: &str,
            not_before_secs: i64,
            not_on_or_after_secs: i64,
        ) -> String {
            let nb = format_iso8601_utc(not_before_secs);
            let nooa = format_iso8601_utc(not_on_or_after_secs);
            let unsigned = format!(
                "<saml:Assertion xmlns:saml=\"{NS_SAML}\" ID=\"{assertion_id}\" Version=\"2.0\" IssueInstant=\"{nb}\">\
                 <saml:Issuer>{}</saml:Issuer>\
                 <saml:Subject>\
                 <saml:NameID Format=\"urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress\">{subject}</saml:NameID>\
                 <saml:SubjectConfirmation Method=\"{CM_BEARER}\">\
                 <saml:SubjectConfirmationData InResponseTo=\"{in_response_to}\" NotOnOrAfter=\"{nooa}\" Recipient=\"{acs}\"/>\
                 </saml:SubjectConfirmation>\
                 </saml:Subject>\
                 <saml:Conditions NotBefore=\"{nb}\" NotOnOrAfter=\"{nooa}\">\
                 <saml:AudienceRestriction><saml:Audience>{sp_entity_id}</saml:Audience></saml:AudienceRestriction>\
                 </saml:Conditions>\
                 <saml:AttributeStatement>\
                 <saml:Attribute Name=\"email\"><saml:AttributeValue>{email}</saml:AttributeValue></saml:Attribute>\
                 <saml:Attribute Name=\"displayName\"><saml:AttributeValue>{name}</saml:AttributeValue></saml:Attribute>\
                 </saml:AttributeStatement>\
                 </saml:Assertion>",
                self.entity_id
            );
            self.sign_enveloped(&unsigned, assertion_id, "</saml:Issuer>")
        }

        /// Build a base64-encoded `<samlp:Response>` containing a signed assertion.
        #[allow(clippy::too_many_arguments)]
        pub(crate) fn signed_response_b64(
            &self,
            assertion_id: &str,
            sp_entity_id: &str,
            acs: &str,
            in_response_to: &str,
            subject: &str,
            email: &str,
            name: &str,
            now_secs: i64,
        ) -> String {
            let assertion = self.signed_assertion_xml(
                assertion_id,
                sp_entity_id,
                acs,
                in_response_to,
                subject,
                email,
                name,
                now_secs - 10,
                now_secs + 300,
            );
            let issue = format_iso8601_utc(now_secs);
            let resp = format!(
                "<samlp:Response xmlns:samlp=\"{NS_SAMLP}\" xmlns:saml=\"{NS_SAML}\" \
                 ID=\"_resp_{assertion_id}\" Version=\"2.0\" IssueInstant=\"{issue}\" \
                 Destination=\"{acs}\" InResponseTo=\"{in_response_to}\">\
                 <saml:Issuer>{}</saml:Issuer>\
                 <samlp:Status><samlp:StatusCode Value=\"{STATUS_SUCCESS}\"/></samlp:Status>\
                 {assertion}\
                 </samlp:Response>",
                self.entity_id
            );
            B64.encode(resp.as_bytes())
        }

        fn sign_enveloped(&self, unsigned_xml: &str, id: &str, insert_after: &str) -> String {
            let parsed = parse_xml(unsigned_xml).unwrap();
            let c14n = exc_c14n(&parsed, &BTreeMap::new(), false, &[]);
            let dig = B64.encode(digest::digest(&digest::SHA256, c14n.as_bytes()).as_ref());
            let signed_info = format!(
                "<ds:SignedInfo xmlns:ds=\"{NS_DS}\">\
                 <ds:CanonicalizationMethod Algorithm=\"{C14N_EXC}\"/>\
                 <ds:SignatureMethod Algorithm=\"{SIG_RSA_SHA256}\"/>\
                 <ds:Reference URI=\"#{id}\">\
                 <ds:Transforms>\
                 <ds:Transform Algorithm=\"{TRANSFORM_ENVELOPED}\"/>\
                 <ds:Transform Algorithm=\"{C14N_EXC}\"/>\
                 </ds:Transforms>\
                 <ds:DigestMethod Algorithm=\"{DIGEST_SHA256}\"/>\
                 <ds:DigestValue>{dig}</ds:DigestValue>\
                 </ds:Reference>\
                 </ds:SignedInfo>"
            );
            let si_parsed = parse_xml(&signed_info).unwrap();
            let si_c14n = exc_c14n(&si_parsed, &BTreeMap::new(), false, &[]);
            let rng = aws_lc_rs::rand::SystemRandom::new();
            let mut sig = vec![0u8; self.pair.public_modulus_len()];
            self.pair
                .sign(&RSA_PKCS1_SHA256, &rng, si_c14n.as_bytes(), &mut sig)
                .unwrap();
            let sig_b64 = B64.encode(&sig);
            let sig_xml = format!(
                "<ds:Signature xmlns:ds=\"{NS_DS}\">{signed_info}\
                 <ds:SignatureValue>{sig_b64}</ds:SignatureValue>\
                 </ds:Signature>"
            );
            unsigned_xml.replacen(insert_after, &format!("{insert_after}{sig_xml}"), 1)
        }
    }

    #[test]
    fn metadata_round_trip_and_sp_metadata() {
        let idp = TestSamlIdp::new(
            "https://idp.acme.example/saml",
            "https://idp.acme.example/sso",
        );
        let parsed = parse_idp_metadata(&idp.metadata_xml()).unwrap();
        assert_eq!(parsed.entity_id, idp.entity_id);
        assert_eq!(parsed.sso_url, idp.sso_url);
        assert_eq!(parsed.certificates, vec![idp.cert_b64.clone()]);

        let sp = sp_metadata_xml(
            "https://console.example/v1/console/sso/saml/org_1",
            "https://console.example/v1/console/sso/saml/acs",
            Some(&idp.cert_pem),
        );
        assert!(sp.contains("WantAssertionsSigned=\"true\""));
        assert!(sp.contains("KeyDescriptor use=\"encryption\""));
        assert!(parse_xml(&sp).is_ok());
    }

    #[test]
    fn verifies_signed_assertion_and_rejects_tampering_and_xsw() {
        let idp = TestSamlIdp::new("https://idp.acme.example", "https://idp.acme.example/sso");
        let sp = "https://console.example/v1/console/sso/saml/org_1";
        let acs = "https://console.example/v1/console/sso/saml/acs";
        let now = 1_800_000_000;
        let b64 = idp.signed_response_b64(
            "a1",
            sp,
            acs,
            "req-1",
            "user-1",
            "ada@acme.example",
            "Ada Lovelace",
            now,
        );
        let certs = vec![idp.cert_b64.clone()];
        let v = verify_saml_response(&b64, &idp.entity_id, sp, acs, "req-1", &certs, None, now)
            .unwrap();
        assert_eq!(v.assertion_id, "a1");
        assert_eq!(v.subject, "user-1");
        assert_eq!(v.email, "ada@acme.example");
        assert_eq!(v.name, "Ada Lovelace");

        // Wrong InResponseTo, Audience, Recipient, Expired -> all rejected.
        assert!(
            verify_saml_response(&b64, &idp.entity_id, sp, acs, "req-2", &certs, None, now)
                .is_err()
        );
        assert!(verify_saml_response(
            &b64,
            &idp.entity_id,
            "https://other-sp",
            acs,
            "req-1",
            &certs,
            None,
            now
        )
        .is_err());
        assert!(verify_saml_response(
            &b64,
            &idp.entity_id,
            sp,
            "https://evil.example/acs",
            "req-1",
            &certs,
            None,
            now
        )
        .is_err());
        assert!(verify_saml_response(
            &b64,
            &idp.entity_id,
            sp,
            acs,
            "req-1",
            &certs,
            None,
            now + 600
        )
        .is_err());

        // Tampered email breaks digest verification.
        let xml = String::from_utf8(B64.decode(&b64).unwrap()).unwrap();
        let tampered = xml.replace("ada@acme.example", "eve@acme.example");
        assert!(verify_saml_response(
            &B64.encode(tampered.as_bytes()),
            &idp.entity_id,
            sp,
            acs,
            "req-1",
            &certs,
            None,
            now
        )
        .is_err());

        // XSW: wrapping an unsigned second assertion alongside the signed one is rejected.
        let xsw = xml.replace(
            "</samlp:Response>",
            "<saml:Assertion ID=\"evil\"><saml:Issuer>x</saml:Issuer></saml:Assertion></samlp:Response>",
        );
        assert!(verify_saml_response(
            &B64.encode(xsw.as_bytes()),
            &idp.entity_id,
            sp,
            acs,
            "req-1",
            &certs,
            None,
            now
        )
        .is_err());

        // Wrong IdP certificate is rejected.
        let other_idp = TestSamlIdp::new("https://evil.example", "https://evil.example/sso");
        assert!(verify_saml_response(
            &b64,
            &idp.entity_id,
            sp,
            acs,
            "req-1",
            &[other_idp.cert_b64],
            None,
            now
        )
        .is_err());

        // XXE / DTD is rejected.
        let xxe = "<!DOCTYPE foo [<!ENTITY xxe SYSTEM \"file:///etc/passwd\">]><samlp:Response/>";
        assert!(parse_xml(xxe).is_err());
    }

    #[test]
    fn decrypts_encrypted_assertion_aes256_gcm_and_verifies_signature() {
        let idp = TestSamlIdp::new("https://idp.acme.example", "https://idp.acme.example/sso");
        let sp = "https://console.example/v1/console/sso/saml/org_1";
        let acs = "https://console.example/v1/console/sso/saml/acs";
        let now = 1_800_000_000;

        // Generate SP RSA decryption keypair.
        let sp_pair = RsaKeyPair::generate(aws_lc_rs::rsa::KeySize::Rsa2048).unwrap();
        let sp_pkcs8 = sp_pair.as_der().unwrap();
        let sp_priv = PrivateDecryptingKey::from_pkcs8(sp_pkcs8.as_ref()).unwrap();
        let sp_pub = sp_priv.public_key();
        let oaep_pub = OaepPublicEncryptingKey::new(sp_pub).unwrap();

        let signed_assertion = idp.signed_assertion_xml(
            "enc1",
            sp,
            acs,
            "req-enc",
            "user-enc",
            "enc@acme.example",
            "Enc User",
            now - 10,
            now + 300,
        );

        // Encrypt assertion with AES-256-GCM + RSA-OAEP-SHA256.
        let sym_key = crate::console_crypto::random_bytes(32);
        let iv: [u8; 12] = crate::console_crypto::random_bytes(12).try_into().unwrap();
        let aead = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &sym_key).unwrap());
        let mut ct = signed_assertion.as_bytes().to_vec();
        aead.seal_in_place_append_tag(Nonce::assume_unique_for_key(iv), Aad::empty(), &mut ct)
            .unwrap();
        let mut iv_and_ct = iv.to_vec();
        iv_and_ct.extend_from_slice(&ct);

        let mut enc_key_buf = vec![0u8; oaep_pub.ciphertext_size()];
        let enc_key = oaep_pub
            .encrypt(&OAEP_SHA256_MGF1SHA256, &sym_key, &mut enc_key_buf, None)
            .unwrap();

        let issue = format_iso8601_utc(now);
        let resp = format!(
            "<samlp:Response xmlns:samlp=\"{NS_SAMLP}\" xmlns:saml=\"{NS_SAML}\" \
             ID=\"_r_enc\" Version=\"2.0\" IssueInstant=\"{issue}\" \
             Destination=\"{acs}\" InResponseTo=\"req-enc\">\
             <saml:Issuer>{}</saml:Issuer>\
             <samlp:Status><samlp:StatusCode Value=\"{STATUS_SUCCESS}\"/></samlp:Status>\
             <saml:EncryptedAssertion>\
             <xenc:EncryptedData xmlns:xenc=\"{NS_XENC}\">\
             <xenc:EncryptionMethod Algorithm=\"{ENC_AES256_GCM}\"/>\
             <ds:KeyInfo xmlns:ds=\"{NS_DS}\">\
             <xenc:EncryptedKey>\
             <xenc:EncryptionMethod Algorithm=\"{KEY_RSA_OAEP}\">\
             <ds:DigestMethod Algorithm=\"{DIGEST_SHA256}\"/>\
             </xenc:EncryptionMethod>\
             <xenc:CipherData><xenc:CipherValue>{}</xenc:CipherValue></xenc:CipherData>\
             </xenc:EncryptedKey>\
             </ds:KeyInfo>\
             <xenc:CipherData><xenc:CipherValue>{}</xenc:CipherValue></xenc:CipherData>\
             </xenc:EncryptedData>\
             </saml:EncryptedAssertion>\
             </samlp:Response>",
            idp.entity_id,
            B64.encode(enc_key),
            B64.encode(&iv_and_ct),
        );

        let v = verify_saml_response(
            &B64.encode(resp.as_bytes()),
            &idp.entity_id,
            sp,
            acs,
            "req-enc",
            &[idp.cert_b64],
            Some(sp_pkcs8.as_ref()),
            now,
        )
        .unwrap();
        assert_eq!(v.assertion_id, "enc1");
        assert_eq!(v.email, "enc@acme.example");
    }
}
