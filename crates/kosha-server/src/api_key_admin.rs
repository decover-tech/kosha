//! The API-key registry's admin routes (#346). All need an admin
//! credential (the shared `KOSHA_ADMIN_API_KEY` or an operator credential;
//! `route` checks it for `/v1/admin/*`) and a Postgres control plane:
//!
//! - `POST /v1/admin/api-keys` creates a key:
//!   `{"tenant_id": "acme", "description": "...", "scopes": ["read"],
//!   "namespaces": ["docs"], "expires_in_secs": 86400}`. Only `tenant_id`
//!   is required; without `scopes` the key gets all three, without
//!   `namespaces` every namespace of the tenant, without `expires_in_secs`
//!   (or an absolute `expires_at` in unix seconds) it never expires. The
//!   response is the only time the key is shown.
//! - `GET /v1/admin/api-keys[?tenant_id=acme]` lists keys that are not
//!   revoked, without any secret.
//! - `POST /v1/admin/api-keys/revoke` `{"key_id": "..."}`.
//! - `POST /v1/admin/api-keys/rotate`
//!   `{"key_id": "...", "overlap_secs": 86400}` issues a replacement with
//!   the same tenant, scopes and namespaces; the old key keeps working for
//!   `overlap_secs` (default one day), so clients can switch over without
//!   downtime. `expires_in_secs` / `expires_at` set the new key's expiry.
//! - `POST /v1/admin/api-keys/scrub-plaintext` removes, now, the plaintext
//!   that rows created before #346 still hold (servers also do it by
//!   themselves once it is safe: `PgStore::auto_scrub_plaintext`). Audited
//!   as `api_key.plaintext_scrubbed`.
//!
//! A key's `key_id` is the SHA-256 hash the registry stores for it. Where
//! a `key_id` is expected, `{"api_key": "<the key>"}` works too.
//!
//! Create, rotate and revoke are audited (#345): the registry writes the
//! `kosha.audit_log` row in the transaction that makes the change, naming
//! the admin credential that made the request (`operator` for the shared
//! key, `operator:<name>` for an operator credential).
//!
//! A tenant's own keys can also be managed by the tenant, with a key that
//! holds the `admin` scope: `tenant_key_admin.rs` (`/v1/api-keys`).

use crate::{
    api_error, api_error_status, valid_namespace_component, valid_new_key_tenant_id, ErrorCode,
};
use kosha_control::orgs::Actor;
use kosha_control::{hash_api_key, ApiKeyRecord, NewApiKey, Scopes};

/// How long a rotated key keeps working when the caller does not say.
const DEFAULT_ROTATION_OVERLAP_SECS: u64 = 24 * 60 * 60;
/// Upper bound for an overlap window and for `expires_in_secs`: ten years.
const MAX_LIFETIME_SECS: u64 = 10 * 365 * 24 * 60 * 60;

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(not(feature = "postgres"), allow(dead_code))]
enum Action {
    Create(NewApiKey),
    List {
        tenant_id: Option<String>,
    },
    Revoke {
        key_hash: String,
    },
    Rotate {
        key_hash: String,
        overlap_secs: u64,
        expires_at: Option<i64>,
    },
    ScrubPlaintext,
}

/// Answer an `/v1/admin/api-keys` request made with `operator`'s admin
/// credential; `None` for any other route.
pub(crate) fn handle(method: &str, path: &str, body: &[u8], operator: &Actor) -> Option<String> {
    let (bare, query) = path.split_once('?').unwrap_or((path, ""));
    let sub = bare.strip_prefix("/v1/admin/api-keys")?;
    if !sub.is_empty() && !sub.starts_with('/') {
        return None;
    }
    let action = match parse(method, sub, query, body, crate::auth::unix_now()) {
        Ok(action) => action,
        Err((status, message)) => return Some(api_error_status(status, &message)),
    };
    // `route` refuses a request that names a user before it gets here.
    if operator.user_id().is_some() {
        return Some(api_error_status(403, "this route is operator-only"));
    }
    Some(execute(action, &operator.label()))
}

pub(crate) type Rejection = (u16, String);

pub(crate) fn bad_request(message: impl Into<String>) -> Rejection {
    (400, message.into())
}

fn parse(method: &str, sub: &str, query: &str, body: &[u8], now: i64) -> Result<Action, Rejection> {
    let json = || -> Result<serde_json::Value, Rejection> {
        serde_json::from_slice(body).map_err(|_| bad_request("invalid JSON"))
    };
    match (method, sub) {
        ("POST", "") => parse_create(&json()?, now).map(Action::Create),
        ("GET", "") => Ok(Action::List {
            tenant_id: query
                .split('&')
                .find_map(|pair| pair.strip_prefix("tenant_id="))
                .map(crate::url_decode)
                .filter(|t| !t.is_empty()),
        }),
        ("POST", "/revoke") => Ok(Action::Revoke {
            key_hash: parse_key_ref(&json()?)?,
        }),
        ("POST", "/rotate") => {
            let req = json()?;
            Ok(Action::Rotate {
                key_hash: parse_key_ref(&req)?,
                overlap_secs: parse_overlap(&req)?,
                expires_at: parse_expiry(&req, now)?,
            })
        }
        ("POST", "/scrub-plaintext") => Ok(Action::ScrubPlaintext),
        _ => Err((404, "not found".into())),
    }
}

fn parse_create(req: &serde_json::Value, now: i64) -> Result<NewApiKey, Rejection> {
    let tenant_id = req
        .get("tenant_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| bad_request("missing 'tenant_id'"))?;
    if !valid_new_key_tenant_id(tenant_id) {
        return Err(bad_request(
            "invalid 'tenant_id' (must be 1 to 80 bytes, without '/', '\\' or control \
             characters, and not start with '_' or '.')",
        ));
    }
    let description = req
        .get("description")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let (scopes, namespaces) = parse_grant(req)?;
    let (mandatory_filter, excluded_fields) = parse_dls_fls(req)?;
    Ok(NewApiKey {
        tenant_id: tenant_id.to_string(),
        description: description.to_string(),
        scopes: scopes.unwrap_or(Scopes::ALL),
        namespaces,
        expires_at: parse_expiry(req, now)?,
        mandatory_filter,
        excluded_fields,
    })
}

/// Parse optional `mandatory_filter` (validated `FilterClause`) and
/// `excluded_fields` (array of non-empty field names) from a key creation body (#991).
pub(crate) fn parse_dls_fls(
    req: &serde_json::Value,
) -> Result<(Option<serde_json::Value>, Option<Vec<String>>), Rejection> {
    let mandatory_filter = match req.get("mandatory_filter") {
        None | Some(serde_json::Value::Null) => None,
        Some(val) => {
            serde_json::from_value::<kosha_core::FilterClause>(val.clone())
                .map_err(|e| bad_request(format!("invalid 'mandatory_filter': {e}")))?;
            Some(val.clone())
        }
    };
    let excluded_fields = match req.get("excluded_fields") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::Array(items)) => {
            let mut fields: Vec<String> = items
                .iter()
                .map(|v| {
                    v.as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                })
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| {
                    bad_request("'excluded_fields' must be an array of non-empty strings")
                })?;
            fields.sort_unstable();
            fields.dedup();
            if fields.is_empty() {
                None
            } else {
                Some(fields)
            }
        }
        Some(_) => {
            return Err(bad_request(
                "'excluded_fields' must be an array of non-empty strings",
            ))
        }
    };
    Ok((mandatory_filter, excluded_fields))
}

/// A create request's `scopes` and `namespaces`, validated; `None` for
/// each one left out (or `null`).
pub(crate) fn parse_grant(
    req: &serde_json::Value,
) -> Result<(Option<Scopes>, Option<Vec<String>>), Rejection> {
    let strings = |field: &str| -> Result<Option<Vec<&str>>, Rejection> {
        match req.get(field) {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::Array(items)) => items
                .iter()
                .map(|item| item.as_str())
                .collect::<Option<Vec<&str>>>()
                .map(Some)
                .ok_or_else(|| bad_request(format!("'{field}' must be an array of strings"))),
            Some(_) => Err(bad_request(format!(
                "'{field}' must be an array of strings"
            ))),
        }
    };
    let scopes = match strings("scopes")? {
        None => None,
        Some(names) => {
            Some(Scopes::parse(names).map_err(|e| bad_request(format!("invalid 'scopes': {e}")))?)
        }
    };
    let namespaces = match strings("namespaces")? {
        None => None,
        Some(names) => {
            if names.is_empty() {
                return Err(bad_request(
                    "'namespaces' must name at least one namespace (omit it for all)",
                ));
            }
            if let Some(bad) = names.iter().find(|n| !valid_namespace_component(n)) {
                return Err(bad_request(format!(
                    "invalid namespace '{bad}' in 'namespaces' (use unqualified namespace names)"
                )));
            }
            let mut names: Vec<String> = names.into_iter().map(str::to_string).collect();
            names.sort_unstable();
            names.dedup();
            Some(names)
        }
    };
    Ok((scopes, namespaces))
}

/// `overlap_secs`: how long a rotated key keeps working. One day when the
/// request does not say.
pub(crate) fn parse_overlap(req: &serde_json::Value) -> Result<u64, Rejection> {
    match req.get("overlap_secs") {
        None | Some(serde_json::Value::Null) => Ok(DEFAULT_ROTATION_OVERLAP_SECS),
        Some(v) => v
            .as_u64()
            .filter(|secs| *secs <= MAX_LIFETIME_SECS)
            .ok_or_else(|| bad_request("'overlap_secs' must be a non-negative number of seconds")),
    }
}

/// `expires_in_secs` (relative) or `expires_at` (unix seconds); neither
/// means the key never expires.
pub(crate) fn parse_expiry(req: &serde_json::Value, now: i64) -> Result<Option<i64>, Rejection> {
    let present = |field: &str| req.get(field).filter(|v| !v.is_null());
    match (present("expires_in_secs"), present("expires_at")) {
        (None, None) => Ok(None),
        (Some(_), Some(_)) => Err(bad_request(
            "give 'expires_in_secs' or 'expires_at', not both",
        )),
        (Some(v), None) => v
            .as_u64()
            .filter(|secs| (1..=MAX_LIFETIME_SECS).contains(secs))
            .map(|secs| Some(now + secs as i64))
            .ok_or_else(|| bad_request("'expires_in_secs' must be a positive number of seconds")),
        (None, Some(v)) => v
            .as_i64()
            .filter(|at| *at > now && *at <= now + MAX_LIFETIME_SECS as i64)
            .map(Some)
            .ok_or_else(|| bad_request("'expires_at' must be a future time in unix seconds")),
    }
}

/// The hash of the key a request refers to: `key_id`, or the key itself.
pub(crate) fn parse_key_ref(req: &serde_json::Value) -> Result<String, Rejection> {
    if let Some(id) = req.get("key_id").and_then(|v| v.as_str()) {
        let is_hash = id.len() == 64
            && id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        return if is_hash {
            Ok(id.to_string())
        } else {
            Err(bad_request(
                "invalid 'key_id' (expected the 64-character id from the key listing)",
            ))
        };
    }
    match req.get("api_key").and_then(|v| v.as_str()) {
        Some(key) if !key.trim().is_empty() => Ok(hash_api_key(key.trim())),
        _ => Err(bad_request("missing 'key_id' (or 'api_key')")),
    }
}

#[cfg_attr(not(feature = "postgres"), allow(dead_code))]
pub(crate) fn record_json(record: &ApiKeyRecord, now: i64) -> serde_json::Value {
    serde_json::json!({
        "key_id": record.key_hash,
        "tenant_id": record.tenant_id,
        "description": record.description,
        "scopes": record.scopes.names(),
        "namespaces": record.namespaces,
        "expires_at": record.expires_at,
        "expired": record.expires_at.is_some_and(|at| now >= at),
        "last_used_at": record.last_used_at,
        "created_at": record.created_at,
        "mandatory_filter": record.mandatory_filter,
        "excluded_fields": record.excluded_fields,
    })
}

#[cfg(not(feature = "postgres"))]
fn execute(_action: Action, _actor: &str) -> String {
    api_error(
        ErrorCode::NotImplemented,
        "admin API requires postgres feature (compile with --features postgres)",
    )
}

#[cfg(feature = "postgres")]
fn execute(action: Action, actor: &str) -> String {
    use crate::{auth, json_ok};
    let auth::Auth::Keys(store) = auth::global() else {
        return api_error(
            ErrorCode::NotImplemented,
            "API keys are disabled (KOSHA_AUTH=disabled)",
        );
    };
    if std::env::var("DATABASE_URL").is_err() {
        return api_error(
            ErrorCode::NotImplemented,
            "Postgres not configured (DATABASE_URL not set)",
        );
    }
    let Some(pg) = store.pg() else {
        return api_error(ErrorCode::Internal, "failed to connect to postgres");
    };
    let now = auth::unix_now();
    // Held until the change is in this pod's snapshot, so a key refresh
    // that read the table before the change cannot undo it here.
    let _registry = store.registry_guard();
    let issued_json = |issued: &kosha_control::IssuedApiKey| {
        let mut value = record_json(&issued.record, now);
        value["api_key"] = serde_json::json!(issued.api_key);
        value
    };
    match action {
        Action::Create(new) => match pg.create_api_key_as(&new, actor) {
            Ok(issued) => {
                // Usable on this pod right away; other pods pick it up on
                // their next key refresh.
                store.upsert_db_key(issued.record.clone());
                json_ok(&issued_json(&issued))
            }
            Err(e) => crate::server_error("failed to create key", &e),
        },
        Action::List { tenant_id } => match pg.list_api_keys(tenant_id.as_deref()) {
            Ok(keys) => {
                let keys: Vec<_> = keys.iter().map(|k| record_json(k, now)).collect();
                json_ok(&serde_json::json!({ "api_keys": keys }))
            }
            Err(e) => crate::server_error("failed to list keys", &e),
        },
        Action::Revoke { key_hash } => match pg.revoke_api_key_as(&key_hash, None, actor) {
            Ok(true) => {
                store.remove_db_key(&key_hash);
                json_ok(&serde_json::json!({ "revoked": true, "key_id": key_hash }))
            }
            Ok(false) => api_error(ErrorCode::NotFound, "no active API key with that id"),
            Err(e) => crate::server_error("failed to revoke key", &e),
        },
        Action::Rotate {
            key_hash,
            overlap_secs,
            expires_at,
        } => match pg.rotate_api_key_as(&key_hash, None, overlap_secs, expires_at, actor) {
            Ok(Some(rotated)) => {
                store.upsert_db_key(rotated.new.record.clone());
                // The old key keeps its attributes and gains the deadline.
                store.upsert_db_key(ApiKeyRecord {
                    key_hash: key_hash.clone(),
                    expires_at: Some(rotated.old_expires_at),
                    ..rotated.new.record.clone()
                });
                let mut value = issued_json(&rotated.new);
                value["replaces"] = serde_json::json!({
                    "key_id": key_hash,
                    "expires_at": rotated.old_expires_at,
                });
                json_ok(&value)
            }
            Ok(None) => api_error(ErrorCode::NotFound, "no active API key with that id"),
            Err(e) => crate::server_error("failed to rotate key", &e),
        },
        Action::ScrubPlaintext => match pg.scrub_plaintext_api_keys() {
            Ok(scrubbed) => {
                // Best effort: the scrub is done and idempotent either way.
                use kosha_control::orgs::{NewAuditEvent, OrgStore};
                let event = NewAuditEvent {
                    org_id: None,
                    actor: actor.to_string(),
                    action: "api_key.plaintext_scrubbed",
                    target_type: "registry",
                    target_id: "kosha.api_keys".to_string(),
                    detail: serde_json::json!({ "rows": scrubbed }),
                };
                if let Err(e) = pg.transact(&mut |tx| tx.insert_audit(&event)) {
                    eprintln!("api keys: failed to audit the plaintext scrub: {e}");
                }
                json_ok(&serde_json::json!({ "scrubbed": scrubbed }))
            }
            Err(e) => api_error_status(500, &format!("failed to scrub plaintext keys: {e}")),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_control::Scope;

    const NOW: i64 = 1_800_000_000;

    fn post(sub: &str, body: &str) -> Result<Action, Rejection> {
        parse("POST", sub, "", body.as_bytes(), NOW)
    }

    fn error(result: Result<Action, Rejection>) -> String {
        let (status, message) = result.unwrap_err();
        assert_eq!(status, 400, "{message}");
        message
    }

    #[test]
    fn create_defaults_to_a_full_access_key_that_never_expires() {
        assert_eq!(
            post("", r#"{"tenant_id":"acme"}"#),
            Ok(Action::Create(NewApiKey {
                tenant_id: "acme".into(),
                description: String::new(),
                scopes: Scopes::ALL,
                namespaces: None,
                mandatory_filter: None,
                excluded_fields: None,
                expires_at: None,
            }))
        );
        // Explicit nulls mean the same as leaving the fields out.
        assert_eq!(
            post(
                "",
                r#"{"tenant_id":"acme","scopes":null,"namespaces":null,"expires_at":null}"#
            ),
            post("", r#"{"tenant_id":"acme"}"#)
        );
    }

    #[test]
    fn create_reads_scopes_namespaces_and_expiry() {
        let body = r#"{"tenant_id":"acme","description":"ci","scopes":["read","write"],
                       "namespaces":["wiki","docs","wiki"],"expires_in_secs":3600}"#;
        assert_eq!(
            post("", body),
            Ok(Action::Create(NewApiKey {
                tenant_id: "acme".into(),
                description: "ci".into(),
                scopes: Scopes::of(&[Scope::Read, Scope::Write]),
                namespaces: Some(vec!["docs".into(), "wiki".into()]),
                mandatory_filter: None,
                excluded_fields: None,
                expires_at: Some(NOW + 3600),
            }))
        );
        let Ok(Action::Create(absolute)) = post(
            "",
            &format!(r#"{{"tenant_id":"acme","expires_at":{}}}"#, NOW + 60),
        ) else {
            panic!("expected create");
        };
        assert_eq!(absolute.expires_at, Some(NOW + 60));
    }

    #[test]
    fn create_rejects_bad_input() {
        for (body, needle) in [
            ("not json", "invalid JSON"),
            ("{}", "tenant_id"),
            (r#"{"tenant_id":"_legacy"}"#, "tenant_id"),
            (r#"{"tenant_id":"a","scopes":["root"]}"#, "root"),
            (r#"{"tenant_id":"a","scopes":[]}"#, "at least one scope"),
            (r#"{"tenant_id":"a","scopes":"read"}"#, "array of strings"),
            (r#"{"tenant_id":"a","scopes":[1]}"#, "array of strings"),
            (r#"{"tenant_id":"a","namespaces":[]}"#, "at least one"),
            (r#"{"tenant_id":"a","namespaces":["a/b"]}"#, "a/b"),
            (
                r#"{"tenant_id":"a","namespaces":[""]}"#,
                "invalid namespace",
            ),
            (
                r#"{"tenant_id":"a","namespaces":["_shard-0001"]}"#,
                "_shard-0001",
            ),
            (r#"{"tenant_id":"a","expires_in_secs":0}"#, "positive"),
            (r#"{"tenant_id":"a","expires_in_secs":-5}"#, "positive"),
            (r#"{"tenant_id":"a","expires_in_secs":"1h"}"#, "positive"),
            (r#"{"tenant_id":"a","expires_at":5}"#, "future"),
            (
                r#"{"tenant_id":"a","expires_at":1900000000,"expires_in_secs":5}"#,
                "not both",
            ),
        ] {
            let message = error(post("", body));
            assert!(message.contains(needle), "{body}: {message}");
        }
    }

    #[test]
    fn keys_are_referenced_by_id_or_by_the_key_itself() {
        let id = hash_api_key("sk-abc");
        assert_eq!(
            post("/revoke", &format!(r#"{{"key_id":"{id}"}}"#)),
            Ok(Action::Revoke {
                key_hash: id.clone()
            })
        );
        assert_eq!(
            post("/revoke", r#"{"api_key":" sk-abc "}"#),
            Ok(Action::Revoke {
                key_hash: id.clone()
            })
        );
        for body in [
            "{}",
            r#"{"key_id":"abc"}"#,
            r#"{"key_id":"sk-abc"}"#,
            r#"{"api_key":"  "}"#,
        ] {
            assert!(error(post("/revoke", body)).contains("key_id"), "{body}");
        }
        // An uppercase or over-long id is not a stored hash.
        let upper = id.to_uppercase();
        assert!(post("/revoke", &format!(r#"{{"key_id":"{upper}"}}"#)).is_err());
    }

    #[test]
    fn rotate_defaults_to_a_one_day_overlap() {
        let id = hash_api_key("sk-abc");
        assert_eq!(
            post("/rotate", &format!(r#"{{"key_id":"{id}"}}"#)),
            Ok(Action::Rotate {
                key_hash: id.clone(),
                overlap_secs: 86_400,
                expires_at: None,
            })
        );
        assert_eq!(
            post(
                "/rotate",
                &format!(r#"{{"key_id":"{id}","overlap_secs":0,"expires_in_secs":600}}"#)
            ),
            Ok(Action::Rotate {
                key_hash: id.clone(),
                overlap_secs: 0,
                expires_at: Some(NOW + 600),
            })
        );
        for overlap in ["-1", "\"1d\"", "99999999999"] {
            let body = format!(r#"{{"key_id":"{id}","overlap_secs":{overlap}}}"#);
            assert!(error(post("/rotate", &body)).contains("overlap_secs"));
        }
    }

    #[test]
    fn list_scrub_and_unknown_routes() {
        assert_eq!(
            parse("GET", "", "", b"", NOW),
            Ok(Action::List { tenant_id: None })
        );
        assert_eq!(
            parse("GET", "", "x=1&tenant_id=acme%20corp", b"", NOW),
            Ok(Action::List {
                tenant_id: Some("acme corp".into())
            })
        );
        assert_eq!(post("/scrub-plaintext", ""), Ok(Action::ScrubPlaintext));
        assert_eq!(post("/nope", "{}").unwrap_err().0, 404);
        assert_eq!(parse("DELETE", "", "", b"", NOW).unwrap_err().0, 404);
        // Not an api-keys route at all.
        let operator = Actor::Operator;
        assert_eq!(
            handle("POST", "/v1/admin/api-keysx", b"{}", &operator),
            None
        );
        assert_eq!(handle("POST", "/v1/admin/gc", b"{}", &operator), None);
        // A user never gets here, but is refused if it does.
        let user = Actor::User("usr_1".into());
        let refused = handle("GET", "/v1/admin/api-keys", b"", &user).unwrap();
        assert!(refused.starts_with("HTTP/1.1 403"), "{refused}");
    }

    #[test]
    fn listed_keys_show_no_secret_and_flag_expiry() {
        let record = ApiKeyRecord {
            key_hash: hash_api_key("sk-abc"),
            tenant_id: "acme".into(),
            description: "ci".into(),
            scopes: Scopes::of(&[Scope::Read]),
            namespaces: Some(vec!["docs".into()]),
            mandatory_filter: None,
            excluded_fields: None,
            expires_at: Some(NOW - 1),
            last_used_at: Some(NOW - 50),
            created_at: NOW - 100,
        };
        let json = record_json(&record, NOW);
        assert_eq!(json["key_id"], hash_api_key("sk-abc"));
        assert_eq!(json["scopes"], serde_json::json!(["read"]));
        assert_eq!(json["namespaces"], serde_json::json!(["docs"]));
        assert_eq!(json["expired"], true);
        assert_eq!(json["last_used_at"], NOW - 50);
        assert!(json.get("api_key").is_none());
        assert!(!json.to_string().contains("sk-abc"));
    }
}
