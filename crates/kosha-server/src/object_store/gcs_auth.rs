//! GCP Application Default Credentials (ADC) and GKE Workload Identity (#816).
//!
//! Zero external GCP crates — uses `aws-lc-rs` (RSA-SHA256 JWT & V4 URL
//! signing), `tokio-rustls` PKCS#8 PEM decoding, and `reqwest` already in
//! `kosha-server`.
//!
//! Resolution order (matching Google Cloud SDK ADC):
//! 1. `GOOGLE_APPLICATION_CREDENTIALS` JSON file (`service_account`,
//!    `authorized_user`, or `external_account` Workload Identity Federation).
//!    Fails closed if set and unreadable or malformed.
//! 2. Explicit `GCE_METADATA_HOST` (GCE / GKE Workload Identity metadata server,
//!    also used by tests).
//! 3. If a custom GCS endpoint (`KOSHA_GCS_ENDPOINT` / `STORAGE_EMULATOR_HOST`)
//!    is configured and neither (1) nor (2) is set: anonymous mode (for
//!    `fake-gcs-server` / local development).
//! 4. Well-known gcloud ADC file
//!    (`$CLOUDSDK_CONFIG/application_default_credentials.json` or
//!    `$HOME/.config/gcloud/application_default_credentials.json`).
//! 5. GCE / GKE Workload Identity Metadata Server (`169.254.169.254`,
//!    `Metadata-Flavor: Google`).

use std::fmt::{self, Debug, Formatter};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aws_lc_rs::digest::{digest, SHA256};
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{RsaKeyPair, RSA_PKCS1_SHA256};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use serde::Deserialize;
use tokio::sync::Mutex;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;

use super::{format_utc_yyyymmdd_iso, ObjectStoreError};

const DEFAULT_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
const GCS_FULL_CONTROL_SCOPE: &str = "https://www.googleapis.com/auth/devstorage.full_control";
const DEFAULT_METADATA_HOST: &str = "169.254.169.254";
const REFRESH_MARGIN: Duration = Duration::from_secs(60);
const METADATA_TIMEOUT: Duration = Duration::from_secs(5);
const TOKEN_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone)]
struct CachedToken {
    access_token: String,
    expires_at: Instant,
}

pub(crate) struct ServiceAccountCreds {
    client_email: String,
    private_key_id: Option<String>,
    token_uri: String,
    key_pair: Arc<RsaKeyPair>,
}

impl Debug for ServiceAccountCreds {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServiceAccountCreds")
            .field("client_email", &self.client_email)
            .field("token_uri", &self.token_uri)
            .finish_non_exhaustive()
    }
}

pub(crate) struct AuthorizedUserCreds {
    client_id: String,
    client_secret: String,
    refresh_token: String,
    token_uri: String,
}

impl Debug for AuthorizedUserCreds {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthorizedUserCreds")
            .field("token_uri", &self.token_uri)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ExternalAccountCreds {
    audience: String,
    subject_token_type: String,
    token_url: String,
    service_account_impersonation_url: Option<String>,
    source: ExternalTokenSource,
}

#[derive(Debug, Clone)]
enum ExternalTokenSource {
    File {
        path: PathBuf,
        json_field: Option<String>,
    },
    Url {
        url: String,
        headers: Vec<(String, String)>,
        json_field: Option<String>,
    },
}

#[derive(Debug)]
pub(crate) enum CredentialSource {
    ServiceAccount(ServiceAccountCreds),
    AuthorizedUser(AuthorizedUserCreds),
    ExternalAccount(ExternalAccountCreds),
    MetadataServer { base_url: String },
    Anonymous,
}

/// Cached GCP bearer-token provider for [`super::gcs::GcsObjectStore`].
pub(crate) struct GcsAuth {
    source: CredentialSource,
    http: reqwest::Client,
    cache: Mutex<Option<CachedToken>>,
}

impl Debug for GcsAuth {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("GcsAuth")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl GcsAuth {
    /// Resolve credentials from the process environment (ADC + GKE Workload Identity).
    pub(crate) fn from_env(custom_endpoint: bool, http: reqwest::Client) -> Result<Self, String> {
        Self::from_lookup(custom_endpoint, http, |name| std::env::var(name).ok())
    }

    pub(crate) fn from_lookup(
        custom_endpoint: bool,
        http: reqwest::Client,
        get_env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, String> {
        let non_empty = |name: &str| {
            get_env(name)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };

        // 1. Explicit GOOGLE_APPLICATION_CREDENTIALS (fail closed).
        if let Some(path) = non_empty("GOOGLE_APPLICATION_CREDENTIALS") {
            let source = parse_credentials_file(Path::new(&path))?;
            return Ok(Self::new(source, http));
        }

        // 2. Explicit GCE_METADATA_HOST (GKE Workload Identity / tests).
        if let Some(host) = non_empty("GCE_METADATA_HOST") {
            let base_url = normalize_metadata_base(&host);
            return Ok(Self::new(
                CredentialSource::MetadataServer { base_url },
                http,
            ));
        }

        // 3. Custom endpoint (e.g. fake-gcs-server) without explicit creds -> anonymous.
        if custom_endpoint {
            return Ok(Self::new(CredentialSource::Anonymous, http));
        }

        // 4. Well-known gcloud ADC path.
        if let Some(path) = well_known_adc_path(&get_env) {
            if path.is_file() {
                let source = parse_credentials_file(&path)?;
                return Ok(Self::new(source, http));
            }
        }

        // 5. Default GCE / GKE Workload Identity Metadata Server.
        Ok(Self::new(
            CredentialSource::MetadataServer {
                base_url: normalize_metadata_base(DEFAULT_METADATA_HOST),
            },
            http,
        ))
    }

    pub(crate) fn new(source: CredentialSource, http: reqwest::Client) -> Self {
        Self {
            source,
            http,
            cache: Mutex::new(None),
        }
    }

    pub(crate) fn describe(&self) -> &'static str {
        match &self.source {
            CredentialSource::ServiceAccount(_) => "service_account",
            CredentialSource::AuthorizedUser(_) => "authorized_user",
            CredentialSource::ExternalAccount(_) => "external_account",
            CredentialSource::MetadataServer { .. } => "metadata_server (ADC / Workload Identity)",
            CredentialSource::Anonymous => "anonymous (custom endpoint)",
        }
    }

    /// Return a valid OAuth2 Bearer access token, or `None` in anonymous mode.
    /// Single-flight refreshes under the async mutex so concurrent requests
    /// never stampede the metadata server or OAuth token endpoint.
    pub(crate) async fn bearer_token(&self) -> Result<Option<String>, ObjectStoreError> {
        if matches!(self.source, CredentialSource::Anonymous) {
            return Ok(None);
        }
        let mut guard = self.cache.lock().await;
        if let Some(ref cached) = *guard {
            if Instant::now() + REFRESH_MARGIN < cached.expires_at {
                return Ok(Some(cached.access_token.clone()));
            }
        }
        let fresh = self.fetch_fresh_token().await?;
        let token = fresh.access_token.clone();
        *guard = Some(fresh);
        Ok(Some(token))
    }

    /// Drop any cached bearer token (called after HTTP 401 so a retry refreshes).
    pub(crate) async fn invalidate(&self) {
        let mut guard = self.cache.lock().await;
        *guard = None;
    }

    async fn fetch_fresh_token(&self) -> Result<CachedToken, ObjectStoreError> {
        match &self.source {
            CredentialSource::ServiceAccount(sa) => self.fetch_service_account_token(sa).await,
            CredentialSource::AuthorizedUser(au) => self.fetch_authorized_user_token(au).await,
            CredentialSource::ExternalAccount(ea) => self.fetch_external_account_token(ea).await,
            CredentialSource::MetadataServer { base_url } => {
                self.fetch_metadata_token(base_url).await
            }
            CredentialSource::Anonymous => unreachable!("handled before lock"),
        }
    }

    async fn fetch_service_account_token(
        &self,
        sa: &ServiceAccountCreds,
    ) -> Result<CachedToken, ObjectStoreError> {
        let now = unix_now_secs();
        let jwt = build_service_account_jwt(sa, now)?;
        let form_body = encode_form(&[
            ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
            ("assertion", jwt.as_str()),
        ]);
        let resp = self
            .http
            .post(&sa.token_uri)
            .timeout(TOKEN_TIMEOUT)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(form_body)
            .send()
            .await
            .map_err(|e| ObjectStoreError::Transient {
                message: format!("GCS OAuth token request failed: {e}"),
                maybe_applied: false,
            })?;
        parse_oauth_token_response(resp).await
    }

    async fn fetch_authorized_user_token(
        &self,
        au: &AuthorizedUserCreds,
    ) -> Result<CachedToken, ObjectStoreError> {
        let form_body = encode_form(&[
            ("grant_type", "refresh_token"),
            ("client_id", au.client_id.as_str()),
            ("client_secret", au.client_secret.as_str()),
            ("refresh_token", au.refresh_token.as_str()),
        ]);
        let resp = self
            .http
            .post(&au.token_uri)
            .timeout(TOKEN_TIMEOUT)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(form_body)
            .send()
            .await
            .map_err(|e| ObjectStoreError::Transient {
                message: format!("GCS OAuth refresh request failed: {e}"),
                maybe_applied: false,
            })?;
        parse_oauth_token_response(resp).await
    }

    async fn fetch_external_account_token(
        &self,
        ea: &ExternalAccountCreds,
    ) -> Result<CachedToken, ObjectStoreError> {
        let subject_token = match &ea.source {
            ExternalTokenSource::File { path, json_field } => {
                let raw = tokio::fs::read_to_string(path).await.map_err(|e| {
                    ObjectStoreError::Permanent(format!(
                        "GCS external_account credential file {}: {e}",
                        path.display()
                    ))
                })?;
                extract_subject_token(&raw, json_field.as_deref())?
            }
            ExternalTokenSource::Url {
                url,
                headers,
                json_field,
            } => {
                let mut req = self.http.get(url).timeout(METADATA_TIMEOUT);
                for (k, v) in headers {
                    req = req.header(k, v);
                }
                let resp = req.send().await.map_err(|e| ObjectStoreError::Transient {
                    message: format!("GCS external_account subject token URL failed: {e}"),
                    maybe_applied: false,
                })?;
                let status = resp.status().as_u16();
                let body = resp.text().await.unwrap_or_default();
                if !(200..300).contains(&status) {
                    return Err(classify_auth_http_error(
                        "external_account subject token",
                        status,
                    ));
                }
                extract_subject_token(&body, json_field.as_deref())?
            }
        };

        let form_body = encode_form(&[
            (
                "grant_type",
                "urn:ietf:params:oauth:grant-type:token-exchange",
            ),
            ("audience", ea.audience.as_str()),
            ("scope", GCS_FULL_CONTROL_SCOPE),
            (
                "requested_token_type",
                "urn:ietf:params:oauth:token-type:access_token",
            ),
            ("subject_token", subject_token.as_str()),
            ("subject_token_type", ea.subject_token_type.as_str()),
        ]);
        let resp = self
            .http
            .post(&ea.token_url)
            .timeout(TOKEN_TIMEOUT)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(form_body)
            .send()
            .await
            .map_err(|e| ObjectStoreError::Transient {
                message: format!("GCS STS token exchange failed: {e}"),
                maybe_applied: false,
            })?;
        let sts_token = parse_oauth_token_response(resp).await?;

        let Some(ref imp_url) = ea.service_account_impersonation_url else {
            return Ok(sts_token);
        };

        let imp_resp = self
            .http
            .post(imp_url)
            .timeout(TOKEN_TIMEOUT)
            .bearer_auth(&sts_token.access_token)
            .json(&serde_json::json!({ "scope": [GCS_FULL_CONTROL_SCOPE] }))
            .send()
            .await
            .map_err(|e| ObjectStoreError::Transient {
                message: format!("GCS service account impersonation failed: {e}"),
                maybe_applied: false,
            })?;
        let status = imp_resp.status().as_u16();
        let text = imp_resp.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            return Err(classify_auth_http_error("SA impersonation", status));
        }
        #[derive(Deserialize)]
        struct ImpResp {
            #[serde(rename = "accessToken")]
            access_token: String,
        }
        let parsed: ImpResp = serde_json::from_str(&text).map_err(|e| {
            ObjectStoreError::Permanent(format!("GCS SA impersonation parse error: {e}"))
        })?;
        Ok(CachedToken {
            access_token: parsed.access_token,
            expires_at: Instant::now() + Duration::from_secs(3000),
        })
    }

    async fn fetch_metadata_token(&self, base_url: &str) -> Result<CachedToken, ObjectStoreError> {
        let url = format!(
            "{}/computeMetadata/v1/instance/service-accounts/default/token",
            base_url.trim_end_matches('/')
        );
        let resp = self
            .http
            .get(&url)
            .timeout(METADATA_TIMEOUT)
            .header("Metadata-Flavor", "Google")
            .send()
            .await
            .map_err(|e| ObjectStoreError::Transient {
                message: format!("GCS metadata server token fetch failed: {e}"),
                maybe_applied: false,
            })?;
        parse_oauth_token_response(resp).await
    }

    /// Generate a GCS V4 Signed GET URL (requires `service_account` credentials
    /// with a local RSA private key).
    pub(crate) fn sign_v4_get_url(
        &self,
        endpoint: &str,
        bucket: &str,
        key: &str,
        expires_in: Duration,
    ) -> Result<String, ObjectStoreError> {
        let CredentialSource::ServiceAccount(ref sa) = self.source else {
            return Err(ObjectStoreError::Permanent(format!(
                "GCS V4 signed URLs require service_account credentials (current auth: {})",
                self.describe()
            )));
        };
        let expires_secs = expires_in.as_secs().clamp(1, 7 * 24 * 3600);
        let now = unix_now_secs();
        sign_v4_get_url_at(sa, endpoint, bucket, key, expires_secs, now)
    }
}

/// Pure function implementing the Google Cloud Storage V4 Signed URL specification
/// (`GOOG4-RSA-SHA256`), parameterized by `now_unix_secs` for deterministic testing.
pub(crate) fn sign_v4_get_url_at(
    sa: &ServiceAccountCreds,
    endpoint: &str,
    bucket: &str,
    key: &str,
    expires_secs: u64,
    now_unix_secs: u64,
) -> Result<String, ObjectStoreError> {
    let base = endpoint.trim_end_matches('/');
    let (scheme, host) = base
        .split_once("://")
        .ok_or_else(|| ObjectStoreError::Permanent(format!("invalid GCS endpoint {endpoint}")))?;
    let host = host.split('/').next().unwrap_or(host);
    let (datestamp, iso_date) = format_utc_yyyymmdd_iso(now_unix_secs);
    let credential_scope = format!("{datestamp}/auto/storage/goog4_request");
    let credential = format!("{}/{credential_scope}", sa.client_email);

    // Encode each path segment separately, keeping `/` separators unencoded.
    let encoded_key = key
        .split('/')
        .map(percent_encode_rfc3986)
        .collect::<Vec<_>>()
        .join("/");
    let canonical_uri = format!("/{}/{encoded_key}", percent_encode_rfc3986(bucket));

    // Canonical query params must be sorted alphabetically by parameter name.
    let mut query_params = [
        ("X-Goog-Algorithm", "GOOG4-RSA-SHA256".to_string()),
        ("X-Goog-Credential", credential),
        ("X-Goog-Date", iso_date.clone()),
        ("X-Goog-Expires", expires_secs.to_string()),
        ("X-Goog-SignedHeaders", "host".to_string()),
    ];
    query_params.sort_by_key(|(k, _)| *k);
    let canonical_query = query_params
        .iter()
        .map(|(k, v)| {
            format!(
                "{}={}",
                percent_encode_rfc3986(k),
                percent_encode_rfc3986(v)
            )
        })
        .collect::<Vec<_>>()
        .join("&");

    let canonical_headers = format!("host:{host}\n");
    let canonical_request = format!(
        "GET\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\nhost\nUNSIGNED-PAYLOAD"
    );
    let req_hash_hex = hex_lower(digest(&SHA256, canonical_request.as_bytes()).as_ref());
    let string_to_sign =
        format!("GOOG4-RSA-SHA256\n{iso_date}\n{credential_scope}\n{req_hash_hex}");

    let sig = rsa_pkcs1_sha256_sign(&sa.key_pair, string_to_sign.as_bytes())?;
    let sig_hex = hex_lower(&sig);

    Ok(format!(
        "{scheme}://{host}{canonical_uri}?{canonical_query}&X-Goog-Signature={sig_hex}"
    ))
}

fn build_service_account_jwt(
    sa: &ServiceAccountCreds,
    now_unix_secs: u64,
) -> Result<String, ObjectStoreError> {
    let mut header = serde_json::json!({
        "alg": "RS256",
        "typ": "JWT",
    });
    if let Some(ref kid) = sa.private_key_id {
        header["kid"] = serde_json::Value::String(kid.clone());
    }
    let claims = serde_json::json!({
        "iss": sa.client_email,
        "scope": GCS_FULL_CONTROL_SCOPE,
        "aud": sa.token_uri,
        "iat": now_unix_secs,
        "exp": now_unix_secs + 3600,
    });
    let header_b64 = URL_SAFE_NO_PAD.encode(header.to_string().as_bytes());
    let claims_b64 = URL_SAFE_NO_PAD.encode(claims.to_string().as_bytes());
    let signing_input = format!("{header_b64}.{claims_b64}");
    let sig = rsa_pkcs1_sha256_sign(&sa.key_pair, signing_input.as_bytes())?;
    let sig_b64 = URL_SAFE_NO_PAD.encode(&sig);
    Ok(format!("{signing_input}.{sig_b64}"))
}

fn rsa_pkcs1_sha256_sign(key: &RsaKeyPair, msg: &[u8]) -> Result<Vec<u8>, ObjectStoreError> {
    let rng = SystemRandom::new();
    let mut sig = vec![0u8; key.public_modulus_len()];
    key.sign(&RSA_PKCS1_SHA256, &rng, msg, &mut sig)
        .map_err(|_| ObjectStoreError::Permanent("GCS RSA-SHA256 signing failed".into()))?;
    Ok(sig)
}

async fn parse_oauth_token_response(
    resp: reqwest::Response,
) -> Result<CachedToken, ObjectStoreError> {
    let status = resp.status().as_u16();
    let body = resp.text().await.unwrap_or_default();
    if !(200..300).contains(&status) {
        return Err(classify_auth_http_error("OAuth token endpoint", status));
    }
    #[derive(Deserialize)]
    struct TokenBody {
        access_token: String,
        #[serde(default = "default_expires_in")]
        expires_in: u64,
    }
    fn default_expires_in() -> u64 {
        3600
    }
    let parsed: TokenBody = serde_json::from_str(&body).map_err(|e| {
        ObjectStoreError::Permanent(format!("GCS OAuth token response parse error: {e}"))
    })?;
    Ok(CachedToken {
        access_token: parsed.access_token,
        expires_at: Instant::now() + Duration::from_secs(parsed.expires_in.max(1)),
    })
}

fn classify_auth_http_error(what: &str, status: u16) -> ObjectStoreError {
    if status == 429 || status == 408 || (500..600).contains(&status) {
        ObjectStoreError::Transient {
            message: format!("GCS {what} HTTP {status}"),
            maybe_applied: false,
        }
    } else {
        ObjectStoreError::Permanent(format!("GCS {what} HTTP {status}"))
    }
}

fn extract_subject_token(raw: &str, json_field: Option<&str>) -> Result<String, ObjectStoreError> {
    let token = match json_field {
        None => raw.trim().to_string(),
        Some(field) => {
            let v: serde_json::Value = serde_json::from_str(raw).map_err(|e| {
                ObjectStoreError::Permanent(format!("GCS external_account token JSON error: {e}"))
            })?;
            v.get(field)
                .and_then(|x| x.as_str())
                .map(|s| s.trim().to_string())
                .ok_or_else(|| {
                    ObjectStoreError::Permanent(format!(
                        "GCS external_account token missing JSON field {field:?}"
                    ))
                })?
        }
    };
    if token.is_empty() {
        return Err(ObjectStoreError::Permanent(
            "GCS external_account subject token is empty".into(),
        ));
    }
    Ok(token)
}

fn normalize_metadata_base(host: &str) -> String {
    let trimmed = host.trim().trim_end_matches('/');
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}

fn well_known_adc_path(get_env: &impl Fn(&str) -> Option<String>) -> Option<PathBuf> {
    if let Some(dir) = get_env("CLOUDSDK_CONFIG").filter(|s| !s.trim().is_empty()) {
        return Some(PathBuf::from(dir).join("application_default_credentials.json"));
    }
    get_env("HOME")
        .filter(|s| !s.trim().is_empty())
        .map(|home| {
            PathBuf::from(home)
                .join(".config")
                .join("gcloud")
                .join("application_default_credentials.json")
        })
}

pub(crate) fn parse_credentials_file(path: &Path) -> Result<CredentialSource, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read GCS credentials {}: {e}", path.display()))?;
    parse_credentials_json(&raw)
        .map_err(|e| format!("invalid GCS credentials {}: {e}", path.display()))
}

pub(crate) fn parse_credentials_json(raw: &str) -> Result<CredentialSource, String> {
    let val: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("JSON parse error: {e}"))?;
    let kind = val
        .get("type")
        .and_then(|v| v.as_str())
        .ok_or("missing `type` field")?;

    match kind {
        "service_account" => {
            #[derive(Deserialize)]
            struct RawSa {
                client_email: String,
                private_key: String,
                #[serde(default)]
                private_key_id: Option<String>,
                #[serde(default)]
                token_uri: Option<String>,
            }
            let parsed: RawSa =
                serde_json::from_value(val).map_err(|e| format!("service_account: {e}"))?;
            let key_pair = parse_rsa_pem(&parsed.private_key)?;
            Ok(CredentialSource::ServiceAccount(ServiceAccountCreds {
                client_email: parsed.client_email,
                private_key_id: parsed.private_key_id,
                token_uri: parsed
                    .token_uri
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| DEFAULT_TOKEN_URI.to_string()),
                key_pair: Arc::new(key_pair),
            }))
        }
        "authorized_user" => {
            #[derive(Deserialize)]
            struct RawAu {
                client_id: String,
                client_secret: String,
                refresh_token: String,
                #[serde(default)]
                token_uri: Option<String>,
            }
            let parsed: RawAu =
                serde_json::from_value(val).map_err(|e| format!("authorized_user: {e}"))?;
            Ok(CredentialSource::AuthorizedUser(AuthorizedUserCreds {
                client_id: parsed.client_id,
                client_secret: parsed.client_secret,
                refresh_token: parsed.refresh_token,
                token_uri: parsed
                    .token_uri
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| DEFAULT_TOKEN_URI.to_string()),
            }))
        }
        "external_account" => {
            #[derive(Deserialize)]
            struct RawFormat {
                #[serde(default)]
                subject_token_field_name: Option<String>,
            }
            #[derive(Deserialize)]
            struct RawSource {
                #[serde(default)]
                file: Option<String>,
                #[serde(default)]
                url: Option<String>,
                #[serde(default)]
                headers: Option<std::collections::BTreeMap<String, String>>,
                #[serde(default)]
                format: Option<RawFormat>,
            }
            #[derive(Deserialize)]
            struct RawEa {
                audience: String,
                subject_token_type: String,
                token_url: String,
                #[serde(default)]
                service_account_impersonation_url: Option<String>,
                credential_source: RawSource,
            }
            let parsed: RawEa =
                serde_json::from_value(val).map_err(|e| format!("external_account: {e}"))?;
            let json_field = parsed
                .credential_source
                .format
                .and_then(|f| f.subject_token_field_name);
            let source = match (parsed.credential_source.file, parsed.credential_source.url) {
                (Some(file), _) => ExternalTokenSource::File {
                    path: PathBuf::from(file),
                    json_field,
                },
                (None, Some(url)) => ExternalTokenSource::Url {
                    url,
                    headers: parsed
                        .credential_source
                        .headers
                        .unwrap_or_default()
                        .into_iter()
                        .collect(),
                    json_field,
                },
                (None, None) => {
                    return Err("external_account: credential_source requires `file` or `url`".into())
                }
            };
            Ok(CredentialSource::ExternalAccount(ExternalAccountCreds {
                audience: parsed.audience,
                subject_token_type: parsed.subject_token_type,
                token_url: parsed.token_url,
                service_account_impersonation_url: parsed.service_account_impersonation_url,
                source,
            }))
        }
        other => Err(format!(
            "unsupported credential type {other:?}; expected service_account, authorized_user, or external_account"
        )),
    }
}

fn parse_rsa_pem(pem: &str) -> Result<RsaKeyPair, String> {
    let der = PrivateKeyDer::from_pem_slice(pem.as_bytes())
        .map_err(|e| format!("invalid RSA private key PEM: {e}"))?;
    match der {
        PrivateKeyDer::Pkcs8(pkcs8) => RsaKeyPair::from_pkcs8(pkcs8.secret_pkcs8_der())
            .map_err(|_| "invalid PKCS#8 RSA private key".into()),
        PrivateKeyDer::Pkcs1(pkcs1) => RsaKeyPair::from_der(pkcs1.secret_pkcs1_der())
            .map_err(|_| "invalid PKCS#1 RSA private key".into()),
        _ => Err("unsupported private key format; expected PKCS#8 or PKCS#1 RSA".into()),
    }
}

/// RFC 3986 percent-encoding: leaves unreserved characters (`A-Z`, `a-z`,
/// `0-9`, `-`, `_`, `.`, `~`) unencoded and encodes everything else as `%XX`.
pub(crate) fn percent_encode_rfc3986(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn encode_form(pairs: &[(&str, &str)]) -> String {
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish()
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
