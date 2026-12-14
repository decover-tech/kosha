//! Data-plane JWT authentication carrying per-user tenant, scopes, namespace
//! allow-lists, and document/field-level security policies (#991).
//!
//! Configured via:
//! - `KOSHA_JWT_HS256_SECRET`: HMAC-SHA256 shared secret (min 16 bytes)
//! - `KOSHA_JWT_PUBLIC_KEY`: JWK JSON object (`RSA` for `RS256` or `EC` P-256 for `ES256`)
//! - `KOSHA_JWT_ISSUER`: required `iss` claim when set
//! - `KOSHA_JWT_AUDIENCE`: required `aud` claim (string or array element) when set
//!
//! All signature verification uses `aws-lc-rs`. `alg: "none"` or mismatched
//! algorithms are always refused. `exp` is mandatory and checked against
//! `now`. `scopes` defaults to `["read"]` (least privilege) when omitted.

use std::sync::Arc;

use aws_lc_rs::{hmac, signature};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use kosha_control::api_keys::is_operator_tenant_id;
use kosha_control::{Scope, Scopes};
use serde_json::Value;

use crate::auth::{Principal, Rejected};

pub(crate) const JWT_HS256_SECRET_ENV: &str = "KOSHA_JWT_HS256_SECRET";
pub(crate) const JWT_PUBLIC_KEY_ENV: &str = "KOSHA_JWT_PUBLIC_KEY";
pub(crate) const JWT_ISSUER_ENV: &str = "KOSHA_JWT_ISSUER";
pub(crate) const JWT_AUDIENCE_ENV: &str = "KOSHA_JWT_AUDIENCE";

#[derive(Clone)]
pub(crate) struct JwtVerifier {
    hs256_secret: Option<Vec<u8>>,
    public_jwk: Option<Value>,
    issuer: Option<String>,
    audience: Option<String>,
}

impl std::fmt::Debug for JwtVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JwtVerifier")
            .field("hs256", &self.hs256_secret.is_some())
            .field("public_jwk", &self.public_jwk.is_some())
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .finish()
    }
}

fn b64url_decode(s: &str) -> Option<Vec<u8>> {
    URL_SAFE_NO_PAD.decode(s.trim_end_matches('=')).ok()
}

impl JwtVerifier {
    /// Load JWT settings from the environment. Returns `Ok(None)` when neither
    /// `KOSHA_JWT_HS256_SECRET` nor `KOSHA_JWT_PUBLIC_KEY` is set; fails closed
    /// on malformed configuration.
    pub(crate) fn from_env() -> Result<Option<Self>, String> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    pub(crate) fn from_lookup(
        get: impl Fn(&str) -> Option<String>,
    ) -> Result<Option<Self>, String> {
        let non_empty = |name: &str| {
            get(name)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let hs256_secret = match non_empty(JWT_HS256_SECRET_ENV) {
            Some(s) => {
                if s.len() < 16 {
                    return Err(format!(
                        "{JWT_HS256_SECRET_ENV} must be at least 16 bytes long"
                    ));
                }
                Some(s.into_bytes())
            }
            None => None,
        };
        let public_jwk = match non_empty(JWT_PUBLIC_KEY_ENV) {
            Some(raw) => {
                let jwk: Value = serde_json::from_str(&raw).map_err(|e| {
                    format!("{JWT_PUBLIC_KEY_ENV} must be a valid JWK JSON object: {e}")
                })?;
                validate_jwk(&jwk)?;
                Some(jwk)
            }
            None => None,
        };
        let issuer = non_empty(JWT_ISSUER_ENV);
        let audience = non_empty(JWT_AUDIENCE_ENV);
        if hs256_secret.is_none() && public_jwk.is_none() {
            if issuer.is_some() || audience.is_some() {
                return Err(format!(
                    "{JWT_ISSUER_ENV}/{JWT_AUDIENCE_ENV} require {JWT_HS256_SECRET_ENV} or {JWT_PUBLIC_KEY_ENV}"
                ));
            }
            return Ok(None);
        }
        Ok(Some(Self {
            hs256_secret,
            public_jwk,
            issuer,
            audience,
        }))
    }

    /// Verify a 3-segment compact JWS (`header.payload.signature`) at unix time `now`.
    pub(crate) fn verify_at(&self, token: &str, now: i64) -> Result<Principal, Rejected> {
        let mut parts = token.split('.');
        let (Some(h), Some(p), Some(s), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(Rejected::Unknown);
        };
        let header: Value = b64url_decode(h)
            .and_then(|b| serde_json::from_slice(&b).ok())
            .ok_or(Rejected::Unknown)?;
        let alg = header.get("alg").and_then(Value::as_str).unwrap_or("");
        let sig = b64url_decode(s).ok_or(Rejected::Unknown)?;
        let signing_input = format!("{h}.{p}");

        match alg {
            "HS256" => {
                let secret = self.hs256_secret.as_deref().ok_or(Rejected::Unknown)?;
                let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
                hmac::verify(&key, signing_input.as_bytes(), &sig)
                    .map_err(|_| Rejected::Unknown)?;
            }
            "RS256" | "ES256" => {
                let jwk = self.public_jwk.as_ref().ok_or(Rejected::Unknown)?;
                verify_asymmetric(alg, jwk, signing_input.as_bytes(), &sig)
                    .map_err(|_| Rejected::Unknown)?;
            }
            _ => return Err(Rejected::Unknown),
        }

        let claims: Value = b64url_decode(p)
            .and_then(|b| serde_json::from_slice(&b).ok())
            .ok_or(Rejected::Unknown)?;

        // `exp` is mandatory for data-plane JWTs.
        let exp = claims
            .get("exp")
            .and_then(Value::as_i64)
            .ok_or(Rejected::Unknown)?;
        if now >= exp {
            return Err(Rejected::Expired);
        }
        if let Some(nbf) = claims.get("nbf").and_then(Value::as_i64) {
            if now < nbf {
                return Err(Rejected::Unknown);
            }
        }
        if let Some(ref want_iss) = self.issuer {
            let got = claims.get("iss").and_then(Value::as_str).unwrap_or("");
            if got != want_iss {
                return Err(Rejected::Unknown);
            }
        }
        if let Some(ref want_aud) = self.audience {
            let ok = match claims.get("aud") {
                Some(Value::String(a)) => a == want_aud,
                Some(Value::Array(list)) => {
                    list.iter().any(|v| v.as_str() == Some(want_aud.as_str()))
                }
                _ => false,
            };
            if !ok {
                return Err(Rejected::Unknown);
            }
        }

        let tenant = claims
            .get("tenant")
            .or_else(|| claims.get("tenant_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|t| !t.is_empty() && !is_operator_tenant_id(t))
            .ok_or(Rejected::Unknown)?;

        let scopes = match claims.get("scopes").or_else(|| claims.get("scope")) {
            None | Some(Value::Null) => Scopes::of(&[Scope::Read]),
            Some(Value::String(s)) => {
                let items: Vec<&str> = s
                    .split(|c: char| c.is_ascii_whitespace() || c == ',')
                    .filter(|p| !p.is_empty())
                    .collect();
                Scopes::parse(items).map_err(|_| Rejected::Unknown)?
            }
            Some(Value::Array(items)) => {
                let names: Vec<&str> = items
                    .iter()
                    .map(Value::as_str)
                    .collect::<Option<Vec<_>>>()
                    .ok_or(Rejected::Unknown)?;
                Scopes::parse(names).map_err(|_| Rejected::Unknown)?
            }
            Some(_) => return Err(Rejected::Unknown),
        };

        let namespaces = match claims.get("namespaces") {
            None | Some(Value::Null) => None,
            Some(Value::Array(items)) => {
                let mut names: Vec<String> = items
                    .iter()
                    .map(|v| v.as_str().map(str::to_string))
                    .collect::<Option<Vec<_>>>()
                    .ok_or(Rejected::Unknown)?;
                if names.iter().any(|n| !crate::valid_namespace_component(n)) {
                    return Err(Rejected::Unknown);
                }
                names.sort_unstable();
                names.dedup();
                Some(Arc::from(names))
            }
            Some(_) => return Err(Rejected::Unknown),
        };

        let (mandatory_filter, mandatory_filter_json) = match claims
            .get("mandatory_filter")
            .or_else(|| claims.get("dls_filter"))
        {
            None | Some(Value::Null) => (None, None),
            Some(val) => {
                let parsed: kosha_core::FilterClause =
                    serde_json::from_value(val.clone()).map_err(|_| Rejected::Unknown)?;
                (Some(Arc::new(parsed)), Some(Arc::new(val.clone())))
            }
        };

        let excluded_fields = match claims
            .get("excluded_fields")
            .or_else(|| claims.get("fls_exclude"))
        {
            None | Some(Value::Null) => None,
            Some(Value::Array(items)) => {
                let mut fields: Vec<String> = items
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string)
                    })
                    .collect::<Option<Vec<_>>>()
                    .ok_or(Rejected::Unknown)?;
                fields.sort_unstable();
                fields.dedup();
                if fields.is_empty() {
                    None
                } else {
                    Some(Arc::from(fields))
                }
            }
            Some(_) => return Err(Rejected::Unknown),
        };

        let sub_or_jti = claims
            .get("jti")
            .or_else(|| claims.get("sub"))
            .and_then(Value::as_str)
            .unwrap_or("token");

        Ok(Principal {
            tenant: tenant.to_string(),
            scopes,
            namespaces,
            expires_at: Some(exp),
            key_id: Some(format!("jwt:{sub_or_jti}")),
            mandatory_filter,
            mandatory_filter_json,
            excluded_fields,
        })
    }
}

fn validate_jwk(jwk: &Value) -> Result<(), String> {
    let kty = jwk
        .get("kty")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("{JWT_PUBLIC_KEY_ENV}: JWK missing 'kty'"))?;
    match kty {
        "RSA" => {
            if jwk
                .get("n")
                .and_then(Value::as_str)
                .and_then(b64url_decode)
                .is_none()
                || jwk
                    .get("e")
                    .and_then(Value::as_str)
                    .and_then(b64url_decode)
                    .is_none()
            {
                return Err(format!(
                    "{JWT_PUBLIC_KEY_ENV}: RSA JWK must include base64url 'n' and 'e'"
                ));
            }
            Ok(())
        }
        "EC" => {
            if jwk.get("crv").and_then(Value::as_str) != Some("P-256") {
                return Err(format!(
                    "{JWT_PUBLIC_KEY_ENV}: EC JWK must have crv='P-256'"
                ));
            }
            let x = jwk.get("x").and_then(Value::as_str).and_then(b64url_decode);
            let y = jwk.get("y").and_then(Value::as_str).and_then(b64url_decode);
            if x.as_ref().is_none_or(|b| b.len() != 32) || y.as_ref().is_none_or(|b| b.len() != 32)
            {
                return Err(format!(
                    "{JWT_PUBLIC_KEY_ENV}: P-256 JWK must include 32-byte base64url 'x' and 'y'"
                ));
            }
            Ok(())
        }
        other => Err(format!(
            "{JWT_PUBLIC_KEY_ENV}: unsupported JWK kty '{other}' (expected RSA or EC)"
        )),
    }
}

fn verify_asymmetric(alg: &str, jwk: &Value, message: &[u8], sig: &[u8]) -> Result<(), String> {
    let field = |name: &str| {
        jwk.get(name)
            .and_then(Value::as_str)
            .and_then(b64url_decode)
            .ok_or_else(|| format!("JWK missing '{name}'"))
    };
    let ok = match (alg, jwk.get("kty").and_then(Value::as_str)) {
        ("RS256", Some("RSA")) => {
            let strip = |mut b: Vec<u8>| {
                while b.first() == Some(&0) {
                    b.remove(0);
                }
                b
            };
            let (n, e) = (strip(field("n")?), strip(field("e")?));
            signature::RsaPublicKeyComponents { n: &n, e: &e }
                .verify(&signature::RSA_PKCS1_2048_8192_SHA256, message, sig)
                .is_ok()
        }
        ("ES256", Some("EC")) => {
            if jwk.get("crv").and_then(Value::as_str) != Some("P-256") {
                return Err("ES256 requires P-256".into());
            }
            let (x, y) = (field("x")?, field("y")?);
            if x.len() != 32 || y.len() != 32 {
                return Err("malformed P-256 JWK".into());
            }
            let mut point = vec![4u8];
            point.extend_from_slice(&x);
            point.extend_from_slice(&y);
            signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, &point)
                .verify(message, sig)
                .is_ok()
        }
        _ => return Err("JWK does not match JWT alg".into()),
    };
    if ok {
        Ok(())
    } else {
        Err("invalid JWT signature".into())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn sign_hs256(secret: &[u8], header: &Value, claims: &Value) -> String {
        let h = URL_SAFE_NO_PAD.encode(serde_json::to_vec(header).unwrap());
        let p = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap());
        let input = format!("{h}.{p}");
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
        let tag = hmac::sign(&key, input.as_bytes());
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(tag.as_ref()))
    }

    #[test]
    fn hs256_jwt_verifies_claims_and_extracts_dls_fls_principal() {
        let secret = "super-secret-jwt-signing-key-32bytes!";
        let verifier = JwtVerifier::from_lookup(|k| match k {
            JWT_HS256_SECRET_ENV => Some(secret.into()),
            JWT_ISSUER_ENV => Some("https://auth.example.com".into()),
            JWT_AUDIENCE_ENV => Some("kosha-api".into()),
            _ => None,
        })
        .unwrap()
        .expect("configured");

        let token = sign_hs256(
            secret.as_bytes(),
            &serde_json::json!({"alg": "HS256", "typ": "JWT"}),
            &serde_json::json!({
                "sub": "lawyer-42",
                "iss": "https://auth.example.com",
                "aud": ["kosha-api", "other"],
                "exp": 2_000,
                "tenant": "acme",
                "scopes": ["read"],
                "namespaces": ["matters"],
                "mandatory_filter": {"term": {"matter_id": "M-100"}},
                "excluded_fields": ["privileged_notes", "ssn"]
            }),
        );

        let principal = verifier.verify_at(&token, 1_500).unwrap();
        assert_eq!(principal.tenant, "acme");
        assert_eq!(principal.scopes, Scopes::of(&[Scope::Read]));
        assert_eq!(
            principal.namespaces.as_deref(),
            Some(&["matters".to_string()][..])
        );
        assert!(principal.mandatory_filter.is_some());
        assert_eq!(
            principal.excluded_fields.as_deref(),
            Some(&["privileged_notes".to_string(), "ssn".to_string()][..])
        );
        assert!(!principal.unrestricted());

        // Expired token is rejected as Expired.
        assert_eq!(verifier.verify_at(&token, 2_000), Err(Rejected::Expired));

        // Tampered signature is rejected.
        let tampered = format!("{token}x");
        assert_eq!(verifier.verify_at(&tampered, 1_500), Err(Rejected::Unknown));

        // alg=none is rejected.
        let none_tok = sign_hs256(
            secret.as_bytes(),
            &serde_json::json!({"alg": "none"}),
            &serde_json::json!({"tenant": "acme", "exp": 2_000, "iss": "https://auth.example.com", "aud": "kosha-api"}),
        );
        assert_eq!(verifier.verify_at(&none_tok, 1_500), Err(Rejected::Unknown));

        // Operator prefix tenant in JWT is rejected.
        let op_tok = sign_hs256(
            secret.as_bytes(),
            &serde_json::json!({"alg": "HS256"}),
            &serde_json::json!({"tenant": "_operator/alice", "exp": 2_000, "iss": "https://auth.example.com", "aud": "kosha-api"}),
        );
        assert_eq!(verifier.verify_at(&op_tok, 1_500), Err(Rejected::Unknown));
    }
}
