//! Process-level auth behavior (#235): fail-closed startup and the
//! explicit `KOSHA_AUTH=disabled` opt-out, against the real binary.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn server(envs: &[(&str, &str)]) -> (Command, u16) {
    let port = free_port();
    let dir =
        std::env::temp_dir().join(format!("kosha-auth-startup-{}-{port}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_kosha-server"));
    cmd.env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("KOSHA_HTTP_PORT", port.to_string())
        .env("KOSHA_DATA_DIR", dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    (cmd, port)
}

fn http(port: u16, raw: &str) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    s.write_all(raw.as_bytes()).ok()?;
    // The server keeps connections alive (#259): read one response, framed
    // by its content-length, instead of reading to EOF.
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if s.read(&mut byte).ok()? == 0 {
            return None;
        }
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let len: usize = head
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse().ok())?
        })
        .unwrap_or(0);
    let mut body = vec![0u8; len];
    s.read_exact(&mut body).ok()?;
    Some(head + &String::from_utf8_lossy(&body))
}

fn wait_healthy(child: &mut Child, port: u16) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if let Some(r) = http(port, "GET /healthz HTTP/1.1\r\n\r\n") {
            if r.starts_with("HTTP/1.1 200") {
                return;
            }
        }
        if let Ok(Some(status)) = child.try_wait() {
            panic!("server exited early: {status}");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("server never became healthy");
}

fn assert_refuses_to_start(envs: &[(&str, &str)]) {
    let (mut cmd, _) = server(envs);
    let out = cmd.output().expect("spawn kosha-server");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    assert!(
        stderr.contains("FATAL: no API keys configured"),
        "stderr: {stderr}"
    );
}

#[test]
fn refuses_to_start_without_keys() {
    assert_refuses_to_start(&[]);
}

#[test]
fn refuses_to_start_when_database_has_no_keys_and_no_opt_out() {
    // Unreachable Postgres stands in for "DATABASE_URL set, no keys found":
    // either way the key set is empty and auth must not silently open.
    assert_refuses_to_start(&[("DATABASE_URL", "postgres://kosha:x@127.0.0.1:1/kosha")]);
}

/// #346: `KOSHA_API_KEYS` entries can carry scopes, namespaces and an
/// expiry; a plain entry keeps full access. A read-only env key cannot
/// write, and a namespace-restricted one lists only its namespaces.
#[test]
fn env_keys_take_scopes_namespaces_and_expiry() {
    let (mut cmd, port) = server(&[(
        "KOSHA_API_KEYS",
        "sk-full=acme,sk-ro=acme;scopes=read,sk-docs=acme;namespaces=docs,\
         sk-old=acme;expires_at=1000",
    )]);
    let mut child = cmd.spawn().unwrap();
    wait_healthy(&mut child, port);
    let request = |key: &str, line: &str, body: &str| {
        http(
            port,
            &format!(
                "{line} HTTP/1.1\r\nauthorization: Bearer {key}\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            ),
        )
        .unwrap()
    };
    let create = |ns: &str| {
        let r = request(
            "sk-full",
            "POST /v1/namespaces",
            &format!(r#"{{"namespace":"{ns}"}}"#),
        );
        assert!(r.starts_with("HTTP/1.1 200"), "{r}");
    };
    create("docs");
    create("logs");
    let ro_write = request("sk-ro", "POST /v1/namespaces/docs/flush", "{}");
    let ro_read = request("sk-ro", "GET /v1/namespaces/docs/stats", "");
    let docs_list = request("sk-docs", "GET /v1/namespaces", "");
    let docs_other = request("sk-docs", "GET /v1/namespaces/logs/stats", "");
    let expired = request("sk-old", "GET /v1/namespaces", "");
    let full_list = request("sk-full", "GET /v1/namespaces", "");
    child.kill().ok();
    child.wait().ok();
    assert!(ro_write.starts_with("HTTP/1.1 403"), "{ro_write}");
    assert!(ro_write.contains("'write' scope"), "{ro_write}");
    assert!(ro_read.starts_with("HTTP/1.1 200"), "{ro_read}");
    assert!(docs_list.starts_with("HTTP/1.1 200"), "{docs_list}");
    assert!(
        docs_list.contains("\"docs\"") && !docs_list.contains("\"logs\""),
        "{docs_list}"
    );
    assert!(docs_other.starts_with("HTTP/1.1 403"), "{docs_other}");
    assert!(expired.starts_with("HTTP/1.1 401"), "{expired}");
    assert!(expired.contains("expired"), "{expired}");
    assert!(full_list.contains("\"logs\""), "{full_list}");
}

/// #346: a malformed env key attribute stops the server, naming the entry
/// but never printing its key.
#[test]
fn a_malformed_env_key_attribute_refuses_to_start_without_echoing_the_key() {
    let (mut cmd, _) = server(&[("KOSHA_API_KEYS", "sk-a=acme,sk-secret-b=beta;scope=read")]);
    let out = cmd.output().expect("spawn kosha-server");
    let stderr = String::from_utf8_lossy(&out.stderr);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    assert!(
        stderr.contains("KOSHA_API_KEYS entry 2 (tenant 'beta'): unknown attribute 'scope'"),
        "stderr: {stderr}"
    );
    assert!(!stderr.contains("sk-secret-b") && !stdout.contains("sk-secret-b"));
}

#[test]
fn explicit_opt_out_starts_with_auth_disabled() {
    let (mut cmd, port) = server(&[("KOSHA_AUTH", "disabled"), ("KOSHA_LEGACY_ROUTES", "on")]);
    let mut child = cmd.spawn().unwrap();
    wait_healthy(&mut child, port);
    let body = r#"{"namespace":"x"}"#;
    let r = http(
        port,
        &format!(
            "POST /flush HTTP/1.1\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        ),
    )
    .unwrap();
    child.kill().ok();
    child.wait().ok();
    assert!(r.starts_with("HTTP/1.1 200"), "{r}");
}

#[test]
fn admin_key_alone_is_enough_to_start() {
    let (mut cmd, port) = server(&[("KOSHA_ADMIN_API_KEY", "sk-admin")]);
    let mut child = cmd.spawn().unwrap();
    wait_healthy(&mut child, port);
    let unkeyed = http(port, "GET /v1/stats HTTP/1.1\r\n\r\n").unwrap();
    child.kill().ok();
    child.wait().ok();
    assert!(unkeyed.starts_with("HTTP/1.1 401"), "{unkeyed}");
}

#[test]
fn keyed_server_rejects_unkeyed_and_oversized_requests() {
    let (mut cmd, port) = server(&[
        ("KOSHA_API_KEYS", "sk-tenant=acme"),
        ("KOSHA_ADMIN_API_KEY", "sk-admin"),
        ("KOSHA_MAX_BODY_BYTES", "16"),
    ]);
    let mut child = cmd.spawn().unwrap();
    wait_healthy(&mut child, port);

    let unkeyed = http(port, "GET /v1/stats HTTP/1.1\r\n\r\n").unwrap();
    let bad_key = http(port, "GET /v1/stats HTTP/1.1\r\nx-api-key: nope\r\n\r\n").unwrap();
    let tenant_admin = http(
        port,
        "POST /v1/admin/compact-namespace HTTP/1.1\r\nauthorization: Bearer sk-tenant\r\ncontent-length: 2\r\n\r\n{}",
    )
    .unwrap();
    let admin_stats = http(
        port,
        "GET /v1/stats HTTP/1.1\r\nauthorization: Bearer sk-admin\r\n\r\n",
    )
    .unwrap();
    let oversized = http(
        port,
        "POST /index HTTP/1.1\r\nauthorization: Bearer sk-tenant\r\ncontent-length: 17\r\n\r\n",
    )
    .unwrap();
    child.kill().ok();
    child.wait().ok();

    assert!(unkeyed.starts_with("HTTP/1.1 401"), "{unkeyed}");
    assert!(bad_key.starts_with("HTTP/1.1 401"), "{bad_key}");
    assert!(tenant_admin.starts_with("HTTP/1.1 403"), "{tenant_admin}");
    assert!(admin_stats.starts_with("HTTP/1.1 200"), "{admin_stats}");
    assert!(oversized.starts_with("HTTP/1.1 413"), "{oversized}");
}

#[test]
fn legacy_routes_require_an_explicit_opt_in() {
    for (flag, expected) in [(None, 410), (Some("off"), 410), (Some("on"), 200)] {
        let mut env = vec![("KOSHA_API_KEYS", "sk-tenant=acme")];
        if let Some(flag) = flag {
            env.push(("KOSHA_LEGACY_ROUTES", flag));
        }
        let (mut cmd, port) = server(&env);
        let mut child = cmd.spawn().unwrap();
        wait_healthy(&mut child, port);
        let body = r#"{"namespace":"x"}"#;
        let legacy = http(
            port,
            &format!(
                "POST /flush HTTP/1.1\r\nx-api-key: sk-tenant\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            ),
        )
        .unwrap();
        let v1 = http(
            port,
            "POST /v1/namespaces/x/flush HTTP/1.1\r\nx-api-key: sk-tenant\r\ncontent-length: 2\r\n\r\n{}",
        )
        .unwrap();
        child.kill().ok();
        child.wait().ok();
        assert!(
            legacy.starts_with(&format!("HTTP/1.1 {expected}")),
            "{legacy}"
        );
        assert!(!v1.starts_with("HTTP/1.1 410"), "{v1}");
    }
}

#[test]
fn disabled_query_pod_does_not_forward_legacy_writes() {
    let (mut cmd, port) = server(&[
        ("KOSHA_API_KEYS", "sk-tenant=acme"),
        ("KOSHA_ROLE", "query"),
        ("KOSHA_INGEST_HOST", "127.0.0.1:1"),
    ]);
    let mut child = cmd.spawn().unwrap();
    wait_healthy(&mut child, port);
    let legacy = http(
        port,
        "POST /flush HTTP/1.1\r\nx-api-key: sk-tenant\r\ncontent-length: 2\r\n\r\n{}",
    )
    .unwrap();
    child.kill().ok();
    child.wait().ok();
    assert!(legacy.starts_with("HTTP/1.1 410"), "{legacy}");
    assert!(legacy.contains("legacy_route_disabled"), "{legacy}");
}

/// #346: a typo in the switch for the bootstrap admin key must not leave
/// the operator guessing which way it went.
#[test]
fn invalid_bootstrap_key_switch_refuses_to_start() {
    let (mut cmd, _) = server(&[
        ("KOSHA_API_KEYS", "sk-tenant=acme"),
        ("KOSHA_ADMIN_API_KEY", "sk-admin"),
        ("KOSHA_ADMIN_BOOTSTRAP_KEY", "disable"),
    ]);
    let out = cmd.output().expect("spawn kosha-server");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    assert!(
        stderr.contains("FATAL: invalid KOSHA_ADMIN_BOOTSTRAP_KEY"),
        "stderr: {stderr}"
    );
    // The value is not echoed: the likeliest mistake is pasting the shared
    // admin key into it, and a crash-looping pod would log it every time.
    assert!(!stderr.contains("'disable'"), "stderr: {stderr}");
}

/// #346: `KOSHA_ADMIN_BOOTSTRAP_KEY=disabled` turns the shared admin key
/// into a key the server does not know, and `enabled` (the default) leaves
/// it working.
#[test]
fn bootstrap_admin_key_can_be_switched_off() {
    let admin_stats = "GET /v1/stats HTTP/1.1\r\nauthorization: Bearer sk-admin\r\n\r\n";
    let admin_route =
        "GET /v1/admin/compaction-status HTTP/1.1\r\nauthorization: Bearer sk-admin\r\n\r\n";
    let tenant = "GET /v1/namespaces HTTP/1.1\r\nauthorization: Bearer sk-tenant\r\n\r\n";
    for (switch, admin_status) in [("disabled", "401"), ("enabled", "200")] {
        let (mut cmd, port) = server(&[
            ("KOSHA_API_KEYS", "sk-tenant=acme"),
            ("KOSHA_ADMIN_API_KEY", "sk-admin"),
            ("KOSHA_ADMIN_BOOTSTRAP_KEY", switch),
        ]);
        let mut child = cmd.spawn().unwrap();
        wait_healthy(&mut child, port);
        let stats = http(port, admin_stats).unwrap();
        let admin = http(port, admin_route).unwrap();
        let tenant = http(port, tenant).unwrap();
        child.kill().ok();
        child.wait().ok();
        let expected = format!("HTTP/1.1 {admin_status}");
        assert!(stats.starts_with(&expected), "{switch}: {stats}");
        assert!(admin.starts_with(&expected), "{switch}: {admin}");
        // Tenant keys are untouched either way.
        assert!(tenant.starts_with("HTTP/1.1 200"), "{switch}: {tenant}");
    }
}

/// A switched-off bootstrap key is not a configured credential: on its own
/// it must not let the server start with nothing able to authenticate.
#[test]
fn switched_off_bootstrap_key_alone_is_not_enough_to_start() {
    assert_refuses_to_start(&[
        ("KOSHA_ADMIN_API_KEY", "sk-admin"),
        ("KOSHA_ADMIN_BOOTSTRAP_KEY", "disabled"),
    ]);
}

/// Scoped, expiring, rotating keys from the Postgres registry (#346),
/// against the real binary. Opt-in, with a dedicated disposable database
/// that no manifest-writing suite (`postgres_cas`) shares: the server
/// restores every namespace it finds there at startup.
/// KOSHA_TEST_DATABASE_URL=... cargo test -p kosha-server --features postgres --test auth_startup -- --ignored
#[cfg(feature = "postgres")]
mod scoped_keys {
    use super::*;
    use serde_json::{json, Value};

    const ADMIN: &str = "sk-admin-test";

    /// One request; the status and the JSON body (`Null` if it is not JSON).
    fn call(port: u16, method: &str, path: &str, key: &str, body: Option<Value>) -> (u16, Value) {
        let body = body.map(|b| b.to_string()).unwrap_or_default();
        let raw = format!(
            "{method} {path} HTTP/1.1\r\nauthorization: Bearer {key}\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        let response = http(port, &raw).expect("response");
        let status = response
            .split_whitespace()
            .nth(1)
            .and_then(|code| code.parse().ok())
            .expect("status line");
        let json = response
            .split_once("\r\n\r\n")
            .and_then(|(_, body)| serde_json::from_str(body).ok())
            .unwrap_or(Value::Null);
        (status, json)
    }

    fn status(port: u16, method: &str, path: &str, key: &str, body: Option<Value>) -> u16 {
        call(port, method, path, key, body).0
    }

    fn create_key(port: u16, request: Value) -> (String, String) {
        let (code, created) = call(port, "POST", "/v1/admin/api-keys", ADMIN, Some(request));
        assert_eq!(code, 200, "{created}");
        (
            created["api_key"].as_str().expect("api_key").to_string(),
            created["key_id"].as_str().expect("key_id").to_string(),
        )
    }

    /// Poll until `probe` is true, for up to ten seconds.
    fn eventually(what: &str, mut probe: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !probe() {
            assert!(Instant::now() < deadline, "timed out waiting for: {what}");
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    struct Server(Child, u16);

    impl Drop for Server {
        fn drop(&mut self) {
            self.0.kill().ok();
            self.0.wait().ok();
        }
    }

    fn start(database_url: &str) -> Server {
        let (mut cmd, port) = server(&[
            ("DATABASE_URL", database_url),
            ("KOSHA_ADMIN_API_KEY", ADMIN),
            ("KOSHA_API_KEY_REFRESH_SECS", "1"),
        ]);
        // Nothing reads the pipes; don't let a chatty server block on them.
        cmd.stdout(Stdio::null()).stderr(Stdio::null());
        let mut child = cmd.spawn().unwrap();
        wait_healthy(&mut child, port);
        Server(child, port)
    }

    #[test]
    #[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
    fn scopes_namespaces_rotation_expiry_and_revocation_are_enforced() {
        let database_url =
            std::env::var("KOSHA_TEST_DATABASE_URL").expect("set a dedicated test database URL");
        let server = start(&database_url);
        let port = server.1;
        let tenant = format!("t{}x{port}", std::process::id());
        let docs = "/v1/namespaces/docs";
        let stats = format!("{docs}/stats");
        let flush = format!("{docs}/flush");
        let namespace = |name: &str| Some(json!({ "namespace": name }));

        // The tenant belongs to an organization, so what the admin key
        // routes do below can be read back from that organization's audit
        // log at the end.
        use kosha_control::orgs::{self, Actor};
        let org = {
            let store = kosha_control::PgStore::new(&database_url).unwrap();
            let owner = orgs::create_user(
                &store,
                &Actor::Operator,
                &format!("{tenant}@example.test"),
                "",
            )
            .unwrap();
            let org = orgs::create_org(
                &store,
                &Actor::Operator,
                &format!("org-{tenant}"),
                "Audit",
                Some(&owner.id),
            )
            .unwrap();
            orgs::link_tenant(&store, &Actor::Operator, &org.id, Some(&tenant), None).unwrap();
            org
        };

        // A key created the pre-#346 way (tenant only) can do everything.
        let (full, full_id) = create_key(port, json!({ "tenant_id": tenant }));
        assert_eq!(
            status(port, "POST", "/v1/namespaces", &full, namespace("docs")),
            200
        );
        assert_eq!(
            status(port, "POST", "/v1/namespaces", &full, namespace("other")),
            200
        );
        assert_eq!(status(port, "POST", &flush, &full, Some(json!({}))), 200);
        assert_eq!(status(port, "GET", &stats, &full, None), 200);

        // A read-only key reads, and cannot write or administer.
        let (ro, ro_id) = create_key(port, json!({"tenant_id": tenant, "scopes": ["read"]}));
        assert_eq!(status(port, "GET", &stats, &ro, None), 200);
        assert_eq!(status(port, "GET", "/v1/namespaces", &ro, None), 200);
        let search = status(
            port,
            "POST",
            &format!("{docs}/search"),
            &ro,
            Some(json!({"query_text": "x"})),
        );
        assert!(search != 401 && search != 403, "search answered {search}");
        for (method, path, body) in [
            (
                "POST",
                format!("{docs}/documents"),
                json!({"documents": []}),
            ),
            ("POST", flush.clone(), json!({})),
            ("POST", format!("{docs}/delete"), json!({})),
            (
                "POST",
                "/index".to_string(),
                json!({"namespace": "docs", "documents": []}),
            ),
            (
                "POST",
                "/v1/namespaces".to_string(),
                json!({"namespace": "mine"}),
            ),
            ("DELETE", docs.to_string(), json!({})),
        ] {
            let (code, answer) = call(port, method, &path, &ro, Some(body));
            assert_eq!(code, 403, "{method} {path}: {answer}");
            assert!(
                answer["error"].as_str().unwrap_or("").contains("scope"),
                "{method} {path}: {answer}"
            );
        }
        // Nothing the read-only key tried took effect.
        assert_eq!(status(port, "GET", &stats, &full, None), 200);
        let (code, listed) = call(port, "GET", "/v1/namespaces", &full, None);
        assert_eq!(code, 200, "{listed}");
        let mut names: Vec<&str> = listed["namespaces"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|n| n["name"].as_str())
            .collect();
        names.sort_unstable();
        assert_eq!(names, ["docs", "other"]);

        // A namespace-restricted key reaches only its namespaces.
        let (docs_only, _) = create_key(
            port,
            json!({"tenant_id": tenant, "scopes": ["read", "write"], "namespaces": ["docs"]}),
        );
        let other_flush = "/v1/namespaces/other/flush";
        assert_eq!(status(port, "GET", &stats, &docs_only, None), 200);
        assert_eq!(
            status(port, "POST", &flush, &docs_only, Some(json!({}))),
            200
        );
        assert_eq!(
            status(port, "GET", "/v1/namespaces/other/stats", &docs_only, None),
            403
        );
        assert_eq!(
            status(port, "POST", other_flush, &docs_only, Some(json!({}))),
            403
        );
        assert_eq!(
            status(port, "POST", "/flush", &docs_only, namespace("other")),
            403
        );
        let (code, listed) = call(port, "GET", "/v1/namespaces", &docs_only, None);
        assert_eq!(code, 200, "{listed}");
        let namespaces = listed["namespaces"].as_array().expect("namespaces array");
        assert_eq!(namespaces.len(), 1, "{listed}");
        assert_eq!(namespaces[0]["name"], "docs", "{listed}");

        // A tenant's own usage and billing are `read` routes (#426). Both
        // features are off on this pod, so a key that may read is answered
        // 404 by the route itself; a key without `read`, or one limited to
        // some namespaces, is refused before it.
        let (write_only, _) = create_key(port, json!({"tenant_id": tenant, "scopes": ["write"]}));
        for path in ["/v1/usage", "/v1/billing"] {
            assert_eq!(status(port, "GET", path, &full, None), 404, "{path}");
            assert_eq!(status(port, "GET", path, &ro, None), 404, "{path}");
            assert_eq!(status(port, "GET", path, &write_only, None), 403, "{path}");
            assert_eq!(status(port, "GET", path, &docs_only, None), 403, "{path}");
        }

        // No tenant key reaches the key registry, whatever its scopes.
        assert_eq!(status(port, "GET", "/v1/admin/api-keys", &full, None), 403);

        // Rotation: old and new keys both work during the overlap; then the
        // old one expires on its own, with no restart.
        let (code, rotated) = call(
            port,
            "POST",
            "/v1/admin/api-keys/rotate",
            ADMIN,
            Some(json!({"key_id": ro_id, "overlap_secs": 3})),
        );
        assert_eq!(code, 200, "{rotated}");
        let ro_new = rotated["api_key"].as_str().unwrap().to_string();
        let ro_new_id = rotated["key_id"].as_str().unwrap().to_string();
        assert_eq!(rotated["scopes"], json!(["read"]));
        assert_eq!(rotated["replaces"]["key_id"], json!(ro_id));
        assert_eq!(status(port, "GET", &stats, &ro, None), 200);
        assert_eq!(status(port, "GET", &stats, &ro_new, None), 200);
        // The replacement is as read-only as the key it replaces.
        assert_eq!(status(port, "POST", &flush, &ro_new, Some(json!({}))), 403);
        eventually("the rotated-out key to expire", || {
            let (code, answer) = call(port, "GET", &stats, &ro, None);
            code == 401 && answer["error"] == json!("API key expired")
        });
        assert_eq!(status(port, "GET", &stats, &ro_new, None), 200);

        // Revoked through the API: refused by this pod at once.
        let revoke = "/v1/admin/api-keys/revoke";
        let (code, answer) = call(
            port,
            "POST",
            revoke,
            ADMIN,
            Some(json!({"key_id": ro_new_id})),
        );
        assert_eq!(code, 200, "{answer}");
        assert_eq!(status(port, "GET", &stats, &ro_new, None), 401);
        assert_eq!(
            status(
                port,
                "POST",
                revoke,
                ADMIN,
                Some(json!({"key_id": ro_new_id}))
            ),
            404
        );

        // Revoked elsewhere (another pod, or SQL): refused within the
        // refresh interval.
        let registry = kosha_control::PgStore::new(&database_url).unwrap();
        assert!(registry.revoke_api_key(&full_id).unwrap());
        eventually("a revocation made elsewhere to arrive", || {
            status(port, "GET", &stats, &full, None) == 401
        });

        // The listing shows the surviving keys, their use, and no secret.
        let (code, listed) = call(
            port,
            "GET",
            &format!("/v1/admin/api-keys?tenant_id={tenant}"),
            ADMIN,
            None,
        );
        assert_eq!(code, 200, "{listed}");
        let text = listed.to_string();
        for secret in [&full, &ro, &ro_new, &docs_only] {
            assert!(!text.contains(secret.as_str()), "listing leaks a key");
        }

        // Each key the admin routes created, rotated or revoked is in the
        // audit log (#345), newest first, without a key or a whole key id.
        let audit: Vec<(String, String)> =
            orgs::list_audit(&registry, &Actor::Operator, &org.id, None, None)
                .unwrap()
                .into_iter()
                .filter(|entry| entry.action.starts_with("api_key."))
                .map(|entry| {
                    assert_eq!(entry.actor, "operator");
                    assert_eq!(entry.target_id, tenant);
                    (entry.action, entry.detail.to_string())
                })
                .collect();
        let actions: Vec<&str> = audit.iter().map(|(action, _)| action.as_str()).collect();
        assert_eq!(
            actions,
            [
                "api_key.revoked", // `full`, through the registry
                "api_key.revoked", // the rotated read-only key
                "api_key.rotated",
                "api_key.created", // write-only
                "api_key.created", // docs-only
                "api_key.created", // read-only
                "api_key.created", // full
            ]
        );
        let docs_only_row: Value = serde_json::from_str(&audit[4].1).unwrap();
        assert_eq!(docs_only_row["scopes"], json!(["read", "write"]));
        assert_eq!(docs_only_row["namespaces"], json!(["docs"]));
        for (_, detail) in &audit {
            for secret in [&full, &ro, &ro_new, &docs_only, &full_id, &ro_new_id] {
                assert!(!detail.contains(secret.as_str()), "audit leaks: {detail}");
            }
        }
        let keys = listed["api_keys"].as_array().unwrap();
        let by_id = |id: &str| keys.iter().find(|k| k["key_id"] == json!(id));
        assert!(by_id(&full_id).is_none(), "revoked keys are not listed");
        assert!(by_id(&ro_new_id).is_none(), "revoked keys are not listed");
        let old_ro = by_id(&ro_id).expect("expired keys stay listed");
        assert_eq!(old_ro["expired"], json!(true));
        assert!(old_ro["last_used_at"].as_i64().is_some(), "{old_ro}");
        let restricted = keys
            .iter()
            .find(|k| k["namespaces"] == json!(["docs"]))
            .expect("restricted key listed");
        assert_eq!(restricted["scopes"], json!(["read", "write"]));

        // Scrubbing leaves working keys working.
        let scrub = "/v1/admin/api-keys/scrub-plaintext";
        let (code, scrubbed) = call(port, "POST", scrub, ADMIN, None);
        assert_eq!(code, 200, "{scrubbed}");
        assert!(scrubbed["scrubbed"].as_u64().is_some(), "{scrubbed}");
        assert_eq!(status(port, "GET", &stats, &docs_only, None), 200);

        // A restarted server loads the same keys from their hashes.
        drop(server);
        let server = start(&database_url);
        let port = server.1;
        let reloaded = status(port, "GET", &stats, &docs_only, None);
        assert!(reloaded != 401 && reloaded != 403, "answered {reloaded}");
        assert_eq!(
            status(port, "POST", other_flush, &docs_only, Some(json!({}))),
            403
        );
        assert_eq!(status(port, "GET", &stats, &ro, None), 401);
        assert_eq!(status(port, "GET", &stats, &full, None), 401);
    }

    fn start_without_bootstrap_key(database_url: &str) -> Server {
        let (mut cmd, port) = server(&[
            ("DATABASE_URL", database_url),
            ("KOSHA_ADMIN_API_KEY", ADMIN),
            ("KOSHA_ADMIN_BOOTSTRAP_KEY", "disabled"),
            ("KOSHA_API_KEY_REFRESH_SECS", "1"),
        ]);
        cmd.stdout(Stdio::null()).stderr(Stdio::null());
        let mut child = cmd.spawn().unwrap();
        wait_healthy(&mut child, port);
        Server(child, port)
    }

    /// Per-operator admin credentials (#346), against the real binary:
    /// issued through the bootstrap key, accepted on every admin route,
    /// audited under the operator's name, never usable as (or managed like)
    /// a tenant key, rotated, expired and revoked like one, and enough on
    /// their own once the bootstrap key is switched off.
    #[test]
    #[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
    fn operator_credentials_replace_the_shared_admin_key() {
        let database_url =
            std::env::var("KOSHA_TEST_DATABASE_URL").expect("set a dedicated test database URL");
        let server = start(&database_url);
        let port = server.1;
        let run = format!("{}x{port}", std::process::id());
        let operators = "/v1/admin/operators";
        let create = |key: &str, request: Value| call(port, "POST", operators, key, Some(request));

        // The bootstrap key issues the first operator credential.
        let alice = format!("alice-{run}");
        let (code, created) = create(ADMIN, json!({"name": alice, "description": "on call"}));
        assert_eq!(code, 200, "{created}");
        assert_eq!(created["name"], json!(alice));
        let alice_key = created["api_key"].as_str().unwrap().to_string();
        let alice_id = created["key_id"].as_str().unwrap().to_string();
        // One usable credential per name: a second is a rotation.
        let (code, answer) = create(ADMIN, json!({"name": alice}));
        assert_eq!(code, 409, "{answer}");

        // It opens the admin routes the shared key opens, at once.
        assert_eq!(status(port, "GET", operators, &alice_key, None), 200);
        assert_eq!(status(port, "GET", "/v1/stats", &alice_key, None), 200);
        let (code, count) = call(
            port,
            "GET",
            "/v1/admin/api-keys/plaintext-count",
            &alice_key,
            None,
        );
        assert_eq!(code, 200, "{count}");
        let plaintext = count["plaintext_rows"].as_u64().expect("plaintext_rows");
        assert_eq!(count["scrub_due"], json!(plaintext > 0));

        // What its holder does is audited under its name.
        let (code, user) = call(
            port,
            "POST",
            "/v1/admin/users",
            &alice_key,
            Some(json!({"email": format!("ada-{run}@example.com")})),
        );
        assert_eq!(code, 200, "{user}");
        let (code, org) = call(
            port,
            "POST",
            "/v1/admin/orgs",
            &alice_key,
            Some(json!({"slug": format!("org-{run}"), "name": "Org", "owner_user_id": user["id"]})),
        );
        assert_eq!(code, 200, "{org}");
        let org_base = format!("/v1/admin/orgs/{}", org["id"].as_str().unwrap());
        // ... and the shared key's holder stays the anonymous `operator`.
        let project = json!({"slug": "one", "name": "One"});
        let projects = format!("{org_base}/projects");
        assert_eq!(status(port, "POST", &projects, ADMIN, Some(project)), 200);
        let (code, log) = call(
            port,
            "GET",
            &format!("{org_base}/audit-log"),
            &alice_key,
            None,
        );
        assert_eq!(code, 200, "{log}");
        let actors: Vec<(&str, &str)> = log["events"]
            .as_array()
            .unwrap()
            .iter()
            .rev()
            .map(|e| (e["actor"].as_str().unwrap(), e["action"].as_str().unwrap()))
            .collect();
        let by_alice = format!("operator:{alice}");
        assert_eq!(
            actors,
            [
                (by_alice.as_str(), "org.created"),
                ("operator", "project.created")
            ]
        );

        // Tenant keys and operator credentials are separate worlds: a key
        // alice issues for a tenant opens no admin route, alice's
        // credential is not in the tenant-key registry's listing, and that
        // registry's routes cannot revoke or rotate it.
        let tenant = format!("t{run}");
        let (code, tenant_key) = call(
            port,
            "POST",
            "/v1/admin/api-keys",
            &alice_key,
            Some(json!({"tenant_id": tenant})),
        );
        assert_eq!(code, 200, "{tenant_key}");
        let tenant_key = tenant_key["api_key"].as_str().unwrap().to_string();
        assert_eq!(
            status(port, "GET", "/v1/namespaces", &tenant_key, None),
            200
        );
        assert_eq!(status(port, "GET", operators, &tenant_key, None), 403);
        let (code, listed) = call(port, "GET", "/v1/admin/api-keys", ADMIN, None);
        assert_eq!(code, 200, "{listed}");
        assert!(!listed.to_string().contains(&alice_id), "{listed}");
        assert!(!listed.to_string().contains("_operator/"), "{listed}");
        for route in ["/v1/admin/api-keys/revoke", "/v1/admin/api-keys/rotate"] {
            let by_id = Some(json!({"key_id": alice_id}));
            assert_eq!(status(port, "POST", route, ADMIN, by_id), 404, "{route}");
        }
        // And the operator routes do not touch a tenant key.
        for route in ["/v1/admin/operators/revoke", "/v1/admin/operators/rotate"] {
            let by_key = Some(json!({"api_key": tenant_key}));
            assert_eq!(status(port, "POST", route, ADMIN, by_key), 404, "{route}");
        }
        assert_eq!(
            status(port, "GET", "/v1/namespaces", &tenant_key, None),
            200
        );
        assert_eq!(status(port, "GET", operators, &alice_key, None), 200);

        // The listing names the operator and shows no secret.
        let (code, listed) = call(port, "GET", operators, &alice_key, None);
        assert_eq!(code, 200, "{listed}");
        assert!(!listed.to_string().contains(&alice_key), "{listed}");
        let shown = listed["operators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|o| o["key_id"] == json!(alice_id))
            .expect("alice listed");
        assert_eq!(shown["name"], json!(alice));
        assert_eq!(shown["description"], json!("on call"));

        // Rotation: both credentials work during the overlap, then the old
        // one expires on its own. alice rotates her own.
        let (code, rotated) = call(
            port,
            "POST",
            "/v1/admin/operators/rotate",
            &alice_key,
            Some(json!({"key_id": alice_id, "overlap_secs": 3})),
        );
        assert_eq!(code, 200, "{rotated}");
        assert_eq!(rotated["name"], json!(alice));
        assert_eq!(rotated["replaces"]["key_id"], json!(alice_id));
        let alice_new = rotated["api_key"].as_str().unwrap().to_string();
        assert_eq!(status(port, "GET", operators, &alice_key, None), 200);
        assert_eq!(status(port, "GET", operators, &alice_new, None), 200);
        eventually("the rotated-out credential to expire", || {
            let (code, answer) = call(port, "GET", operators, &alice_key, None);
            code == 401 && answer["error"] == json!("API key expired")
        });
        assert_eq!(status(port, "GET", operators, &alice_new, None), 200);

        // Expiry needs no refresh and no restart.
        let bob = format!("bob-{run}");
        let (code, created) = create(&alice_new, json!({"name": bob, "expires_in_secs": 2}));
        assert_eq!(code, 200, "{created}");
        let bob_key = created["api_key"].as_str().unwrap().to_string();
        assert_eq!(status(port, "GET", operators, &bob_key, None), 200);
        eventually("bob's credential to expire", || {
            status(port, "GET", operators, &bob_key, None) == 401
        });
        // An expired credential no longer holds the name.
        let (code, created) = create(&alice_new, json!({"name": bob}));
        assert_eq!(code, 200, "{created}");
        let bob_key = created["api_key"].as_str().unwrap().to_string();

        // Revoked through the API (by name: every credential of that
        // operator): refused by this pod at once.
        let (code, answer) = call(
            port,
            "POST",
            "/v1/admin/operators/revoke",
            &alice_new,
            Some(json!({"name": bob})),
        );
        assert_eq!(code, 200, "{answer}");
        // Both of bob's: the usable one and the expired one.
        assert_eq!(answer["revoked"].as_array().unwrap().len(), 2, "{answer}");
        assert_eq!(status(port, "GET", operators, &bob_key, None), 401);

        // Revoked elsewhere (another pod): refused within the refresh
        // interval.
        let carol = format!("carol-{run}");
        let (code, created) = create(&alice_new, json!({"name": carol}));
        assert_eq!(code, 200, "{created}");
        let carol_key = created["api_key"].as_str().unwrap().to_string();
        assert_eq!(status(port, "GET", operators, &carol_key, None), 200);
        let registry = kosha_control::PgStore::new(&database_url).unwrap();
        let revoked = registry
            .revoke_operator_credentials(
                kosha_control::OperatorCredentials::Operator(&carol),
                "operator",
                kosha_control::LockoutGuard::Off,
            )
            .unwrap();
        assert_eq!(revoked.len(), 1);
        eventually("a revocation made elsewhere to arrive", || {
            status(port, "GET", operators, &carol_key, None) == 401
        });

        // With the bootstrap key switched off, the shared key is just an
        // unknown key and alice's credential (loaded from its hash) still
        // administers. Switching it back on is the break-glass path.
        drop(server);
        let server = start_without_bootstrap_key(&database_url);
        let port = server.1;
        assert_eq!(status(port, "GET", operators, ADMIN, None), 401);
        assert_eq!(status(port, "GET", "/v1/stats", ADMIN, None), 401);
        assert_eq!(status(port, "GET", operators, &alice_new, None), 200);
        assert_eq!(status(port, "GET", operators, &carol_key, None), 401);
        let dave = format!("dave-{run}");
        let (code, created) = call(
            port,
            "POST",
            operators,
            &alice_new,
            Some(json!({"name": dave})),
        );
        assert_eq!(code, 200, "{created}");
        // Clean up after this run: alice revokes dave's and then her own.
        // With the bootstrap key off, revoking what may be the last usable
        // credential in this (shared) database needs `force` (#346
        // lock-out guard).
        for name in [&dave, &alice] {
            let by_name = Some(json!({"name": name, "force": true}));
            let revoke = "/v1/admin/operators/revoke";
            assert_eq!(status(port, "POST", revoke, &alice_new, by_name), 200);
        }
        assert_eq!(status(port, "GET", operators, &alice_new, None), 401);
        drop(server);
        let server = start(&database_url);
        assert_eq!(status(server.1, "GET", operators, ADMIN, None), 200);
    }

    /// Tenant self-service (#346), against the real binary: a key with the
    /// `admin` scope manages its tenant's keys within its own grant, and
    /// nothing beyond it; the admin credential and keys without `admin`
    /// are refused; changes are audited under the calling key.
    #[test]
    #[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
    fn a_tenant_manages_its_own_keys_within_its_grant() {
        let database_url =
            std::env::var("KOSHA_TEST_DATABASE_URL").expect("set a dedicated test database URL");
        let server = start(&database_url);
        let port = server.1;
        let tenant = format!("self{}x{port}", std::process::id());
        let other = format!("{tenant}-other");
        let expires = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            + 3600;
        let keys = "/v1/api-keys";
        use kosha_control::orgs::{self, Actor};
        let registry = kosha_control::PgStore::new(&database_url).unwrap();
        let org = {
            let owner = orgs::create_user(
                &registry,
                &Actor::Operator,
                &format!("{tenant}@example.test"),
                "",
            )
            .unwrap();
            let org = orgs::create_org(
                &registry,
                &Actor::Operator,
                &format!("org-{tenant}"),
                "Self-service",
                Some(&owner.id),
            )
            .unwrap();
            orgs::link_tenant(&registry, &Actor::Operator, &org.id, Some(&tenant), None).unwrap();
            org
        };

        let (full, _) = create_key(port, json!({ "tenant_id": tenant }));
        for ns in ["docs", "logs"] {
            let body = Some(json!({ "namespace": ns }));
            assert_eq!(status(port, "POST", "/v1/namespaces", &full, body), 200);
        }
        // The granting key: read + admin, docs only, expiring in an hour.
        let (granter, granter_id) = create_key(
            port,
            json!({"tenant_id": tenant, "scopes": ["read", "admin"],
                   "namespaces": ["docs"], "expires_at": expires}),
        );
        let (_, theirs_id) = create_key(port, json!({ "tenant_id": other }));

        // Defaults are its own grant; the new key works at once.
        let (code, created) = call(port, "POST", keys, &granter, Some(json!({})));
        assert_eq!(code, 200, "{created}");
        assert_eq!(created["scopes"], json!(["read", "admin"]));
        assert_eq!(created["namespaces"], json!(["docs"]));
        assert_eq!(created["expires_at"], json!(expires));
        assert_eq!(created["tenant_id"], json!(tenant));
        let child = created["api_key"].as_str().unwrap().to_string();
        let child_id = created["key_id"].as_str().unwrap().to_string();
        assert_eq!(
            status(port, "GET", "/v1/namespaces/docs/stats", &child, None),
            200
        );
        // A restricted key lists only its namespaces.
        let (code, listed) = call(port, "GET", "/v1/namespaces", &child, None);
        assert_eq!(code, 200, "{listed}");
        assert_eq!(
            listed["namespaces"].as_array().unwrap().len(),
            1,
            "{listed}"
        );
        assert_eq!(listed["namespaces"][0]["name"], json!("docs"));

        // Never more than it holds.
        for body in [
            json!({"scopes": ["write"]}),
            json!({"namespaces": ["logs"]}),
            json!({"expires_at": expires + 60}),
        ] {
            assert_eq!(
                status(port, "POST", keys, &granter, Some(body.clone())),
                403,
                "{body}"
            );
        }
        assert_eq!(
            status(
                port,
                "POST",
                keys,
                &granter,
                Some(json!({"tenant_id": other}))
            ),
            400
        );

        // It sees what it could have issued (itself and the child), not the
        // full-access key, and nothing of another tenant.
        let (code, listed) = call(port, "GET", keys, &granter, None);
        assert_eq!(code, 200, "{listed}");
        let mut ids: Vec<&str> = listed["api_keys"]
            .as_array()
            .unwrap()
            .iter()
            .map(|k| k["key_id"].as_str().unwrap())
            .collect();
        ids.sort_unstable();
        let mut expected = vec![granter_id.as_str(), child_id.as_str()];
        expected.sort_unstable();
        assert_eq!(ids, expected, "{listed}");
        assert!(!listed.to_string().contains(&granter));
        let theirs = Some(json!({ "key_id": theirs_id }));
        assert_eq!(
            status(port, "POST", "/v1/api-keys/revoke", &granter, theirs),
            404
        );

        // Rotate the child, then revoke the replacement.
        let (code, rotated) = call(
            port,
            "POST",
            "/v1/api-keys/rotate",
            &granter,
            Some(json!({"key_id": child_id, "overlap_secs": 0})),
        );
        assert_eq!(code, 200, "{rotated}");
        assert_eq!(rotated["expires_at"], json!(expires));
        let replacement_id = rotated["key_id"].as_str().unwrap().to_string();
        assert_eq!(
            status(port, "GET", "/v1/namespaces/docs/stats", &child, None),
            401
        );
        let revoke = Some(json!({ "key_id": replacement_id }));
        assert_eq!(
            status(port, "POST", "/v1/api-keys/revoke", &granter, revoke),
            200
        );

        // Without the admin scope, or with the admin credential: refused.
        let (ro, _) = create_key(port, json!({"tenant_id": tenant, "scopes": ["read"]}));
        assert_eq!(status(port, "GET", keys, &ro, None), 403);
        assert_eq!(status(port, "GET", keys, ADMIN, None), 403);

        // Audited under the calling key (read back through the
        // organization the tenant is linked to; newest first).
        let actor = format!("api_key:{}", &granter_id[..12]);
        let mut rows: Vec<(String, String)> =
            orgs::list_audit(&registry, &Actor::Operator, &org.id, None, None)
                .unwrap()
                .into_iter()
                .filter(|entry| entry.actor.starts_with("api_key:"))
                .map(|entry| (entry.actor, entry.action))
                .collect();
        rows.reverse();
        assert_eq!(
            rows,
            vec![
                (actor.clone(), "api_key.created".to_string()),
                (actor.clone(), "api_key.rotated".to_string()),
                (actor, "api_key.revoked".to_string()),
            ]
        );
    }
}

/// #991: `KOSHA_ENV=production` refuses insecure startup configurations fail-closed
/// before opening listeners or loading keys, and boots cleanly once satisfied.
#[test]
fn production_env_enforces_hardening_profile() {
    let assert_prod_refused = |envs: &[(&str, &str)], needle: &str| {
        let (mut cmd, _) = server(envs);
        let out = cmd.output().expect("spawn kosha-server");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
        assert!(
            stderr.contains(needle),
            "expected {needle:?} in stderr: {stderr}"
        );
    };

    assert_prod_refused(
        &[("KOSHA_ENV", "production"), ("KOSHA_AUTH", "disabled")],
        "KOSHA_AUTH=disabled",
    );
    assert_prod_refused(
        &[("KOSHA_ENV", "production"), ("KOSHA_API_KEY", "sk-1")],
        "KOSHA_INTERNAL_TLS=required",
    );
    assert_prod_refused(
        &[
            ("KOSHA_ENV", "production"),
            ("KOSHA_API_KEY", "sk-1"),
            ("KOSHA_INTERNAL_TLS", "required"),
            ("KOSHA_LEGACY_ROUTES", "on"),
        ],
        "KOSHA_LEGACY_ROUTES",
    );
    assert_prod_refused(
        &[
            ("KOSHA_ENV", "production"),
            ("KOSHA_API_KEY", "sk-1"),
            ("KOSHA_INTERNAL_TLS", "required"),
            ("KOSHA_ADMIN_API_KEY", "sk-admin"),
        ],
        "KOSHA_ADMIN_BOOTSTRAP_KEY=disabled",
    );
    assert_prod_refused(
        &[
            ("KOSHA_ENV", "production"),
            ("KOSHA_API_KEY", "sk-1"),
            ("KOSHA_INTERNAL_TLS", "required"),
            ("KOSHA_DELETION_PURGE_INTERVAL_MS", "0"),
        ],
        "KOSHA_DELETION_PURGE_INTERVAL_MS",
    );
    assert_prod_refused(
        &[
            ("KOSHA_ENV", "production"),
            ("KOSHA_API_KEY", "sk-1"),
            ("KOSHA_INTERNAL_TLS", "required"),
            ("KOSHA_S3_BUCKET", "my-bucket"),
        ],
        "KOSHA_S3_SSE",
    );

    // Satisfying every production hardening invariant passes the profile check
    // and advances into internal TLS certificate validation.
    let (mut cmd, _) = server(&[
        ("KOSHA_ENV", "production"),
        ("KOSHA_API_KEY", "sk-1"),
        ("KOSHA_INTERNAL_TLS", "required"),
    ]);
    let out = cmd.output().expect("spawn kosha-server");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !stderr.contains("KOSHA_ENV=production startup hardening check failed"),
        "unexpected production hardening refusal: {stderr}"
    );
    assert!(
        stderr.contains("KOSHA_INTERNAL_TLS_CA_PATH") || stderr.contains("KOSHA_TLS_CERT_PATH"),
        "expected startup to reach internal TLS validation: {stderr}"
    );
}

/// #991: Data-plane DLS/FLS enforcement across search, result cache, read,
/// exists, delete, exports, replace, and HS256 JWT credentials.
#[test]
fn dls_fls_and_jwt_enforce_row_and_field_isolation_end_to_end() {
    use aws_lc_rs::hmac;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;

    let filter_b64 = URL_SAFE_NO_PAD.encode(r#"{"term":{"classification":"public"}}"#);
    let keys_env = format!(
        "sk-full=acme,sk-public=acme;scopes=read+write;filter_b64={filter_b64};excluded_fields=ssn+secret_notes"
    );
    let jwt_secret = "test-jwt-secret-key-991";
    let (mut cmd, port) = server(&[
        ("KOSHA_API_KEYS", &keys_env),
        ("KOSHA_JWT_HS256_SECRET", jwt_secret),
        ("KOSHA_JWT_ISSUER", "https://idp.example.com"),
        ("KOSHA_JWT_AUDIENCE", "kosha-api"),
    ]);
    let mut child = cmd.spawn().unwrap();
    wait_healthy(&mut child, port);

    let req = |token: &str, line: &str, body: &str| -> (u16, serde_json::Value) {
        let resp = http(
            port,
            &format!(
                "{line} HTTP/1.1\r\nauthorization: Bearer {token}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            ),
        )
        .unwrap();
        let status: u16 = resp
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        let json_body = resp.split_once("\r\n\r\n").unwrap().1;
        let val = serde_json::from_str(json_body).unwrap_or(serde_json::Value::Null);
        (status, val)
    };

    // Index one public and one privileged doc with full key and flush.
    let docs = serde_json::json!({
        "documents": [
            {
                "id": "doc-pub",
                "fields": [
                    {"name": "classification", "field_type": "Keyword", "value": "public"},
                    {"name": "title", "field_type": "Text", "value": "contract review summary"},
                    {"name": "ssn", "field_type": "Keyword", "value": "111-11-1111"},
                    {"name": "secret_notes", "field_type": "Text", "value": "public-note"}
                ]
            },
            {
                "id": "doc-priv",
                "fields": [
                    {"name": "classification", "field_type": "Keyword", "value": "privileged"},
                    {"name": "title", "field_type": "Text", "value": "contract review summary"},
                    {"name": "ssn", "field_type": "Keyword", "value": "999-99-9999"},
                    {"name": "secret_notes", "field_type": "Text", "value": "attorney-work-product"}
                ]
            }
        ]
    });
    let (code, body) = req(
        "sk-full",
        "POST /v1/namespaces/cases/documents",
        &docs.to_string(),
    );
    assert_eq!(code, 200, "{body}");
    let (code, _) = req("sk-full", "POST /v1/namespaces/cases/flush", "{}");
    assert_eq!(code, 200);

    // Warm the result cache with the unrestricted key first.
    let search_body = r#"{"query_text":"contract","max_results":10}"#;
    let (code, full_res) = req("sk-full", "POST /v1/namespaces/cases/search", search_body);
    assert_eq!(code, 200, "{full_res}");
    assert_eq!(full_res["results"].as_array().unwrap().len(), 2);

    // Same query with DLS/FLS key must NOT hit unrestricted cache, hides doc-priv, strips ssn & secret_notes.
    let (code, pub_res) = req("sk-public", "POST /v1/namespaces/cases/search", search_body);
    assert_eq!(code, 200, "{pub_res}");
    let pub_hits = pub_res["results"].as_array().unwrap();
    assert_eq!(pub_hits.len(), 1, "{pub_res}");
    assert_eq!(pub_hits[0]["doc_id"], "doc-pub");
    let field_names: Vec<&str> = pub_hits[0]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|f| f["name"].as_str())
        .collect();
    assert!(field_names.contains(&"title"), "{field_names:?}");
    assert!(!field_names.contains(&"ssn"), "{field_names:?}");
    assert!(!field_names.contains(&"secret_notes"), "{field_names:?}");

    // Explicitly requesting an excluded field in source_includes still strips it.
    let (code, inc_res) = req(
        "sk-public",
        "POST /v1/namespaces/cases/search",
        r#"{"query_text":"contract","max_results":10,"source_includes":["title","ssn"]}"#,
    );
    assert_eq!(code, 200, "{inc_res}");
    assert!(!inc_res.to_string().contains("111-11-1111"), "{inc_res}");

    // Aggregations and filters on excluded fields return 403.
    let (code, agg_res) = req(
        "sk-public",
        "POST /v1/namespaces/cases/search",
        r#"{"query_text":"","max_results":0,"aggs":{"s":{"terms":{"field":"ssn"}}}}"#,
    );
    assert_eq!(code, 403, "{agg_res}");
    let (code, filt_res) = req(
        "sk-public",
        "POST /v1/namespaces/cases/search",
        r#"{"query_text":"","max_results":10,"filter":{"term":{"ssn":"111-11-1111"}}}"#,
    );
    assert_eq!(code, 403, "{filt_res}");

    // /read blocks excluded fields (403) and hidden docs (404).
    let (code, _) = req(
        "sk-public",
        "POST /v1/namespaces/cases/read",
        r#"{"id":"doc-pub","field":"ssn"}"#,
    );
    assert_eq!(code, 403);
    let (code, _) = req(
        "sk-public",
        "POST /v1/namespaces/cases/read",
        r#"{"id":"doc-priv","field":"title"}"#,
    );
    assert_eq!(code, 404);
    let (code, read_ok) = req(
        "sk-public",
        "POST /v1/namespaces/cases/read",
        r#"{"id":"doc-pub","field":"title"}"#,
    );
    assert_eq!(code, 200, "{read_ok}");

    // /exists never leaks existence of hidden docs.
    let (code, exists_res) = req(
        "sk-public",
        "POST /v1/namespaces/cases/exists",
        r#"{"ids":["doc-pub","doc-priv"]}"#,
    );
    assert_eq!(code, 200, "{exists_res}");
    assert_eq!(exists_res["existing"], serde_json::json!(["doc-pub"]));
    assert_eq!(exists_res["missing"], serde_json::json!(["doc-priv"]));

    // Raw exports and replace are denied for DLS/FLS keys (403).
    let (code, _) = req("sk-public", "POST /v1/namespaces/cases/exports", "{}");
    assert_eq!(code, 403);
    let (code, _) = req(
        "sk-public",
        "POST /v1/namespaces/cases/replace",
        r#"{"documents":[{"id":"doc-priv","fields":[{"name":"title","field_type":"Text","value":"tampered"}]}]}"#,
    );
    assert_eq!(code, 403);

    // Delete by id is scoped by mandatory_filter: cannot delete doc-priv.
    let (code, del_res) = req(
        "sk-public",
        "POST /v1/namespaces/cases/delete",
        r#"{"ids":["doc-priv"]}"#,
    );
    assert_eq!(code, 200, "{del_res}");
    assert_eq!(del_res["deleted"], 0, "{del_res}");
    let (code, still_there) = req(
        "sk-full",
        "POST /v1/namespaces/cases/exists",
        r#"{"ids":["doc-priv"]}"#,
    );
    assert_eq!(code, 200);
    assert_eq!(still_there["existing"], serde_json::json!(["doc-priv"]));

    // HS256 JWT carrying DLS/FLS claims works end-to-end; alg=none is 401.
    let sign_hs256 = |header: &str, payload: &str| -> String {
        let h = URL_SAFE_NO_PAD.encode(header);
        let p = URL_SAFE_NO_PAD.encode(payload);
        let input = format!("{h}.{p}");
        let key = hmac::Key::new(hmac::HMAC_SHA256, jwt_secret.as_bytes());
        let sig = hmac::sign(&key, input.as_bytes());
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
    };
    let future_exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3600;
    let claims = serde_json::json!({
        "tenant": "acme",
        "scopes": ["read"],
        "iss": "https://idp.example.com",
        "aud": "kosha-api",
        "exp": future_exp,
        "mandatory_filter": {"term": {"classification": "public"}},
        "excluded_fields": ["ssn"]
    });
    let jwt = sign_hs256(r#"{"alg":"HS256","typ":"JWT"}"#, &claims.to_string());
    let (code, jwt_res) = req(&jwt, "POST /v1/namespaces/cases/search", search_body);
    assert_eq!(code, 200, "{jwt_res}");
    assert_eq!(jwt_res["results"].as_array().unwrap().len(), 1);
    assert_eq!(jwt_res["results"][0]["doc_id"], "doc-pub");
    assert!(!jwt_res.to_string().contains("111-11-1111"));

    let alg_none = format!(
        "{}.{}.",
        URL_SAFE_NO_PAD.encode(r#"{"alg":"none"}"#),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let (code, _) = req(&alg_none, "POST /v1/namespaces/cases/search", search_body);
    assert_eq!(code, 401);

    child.kill().ok();
    child.wait().ok();
}
