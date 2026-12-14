//! End-to-end integration and acceptance tests for Phase Y remaining gaps:
//! - #807: AWS PrivateLink PROXY protocol v2 + AWS VPCE ID TLV, dual-listener
//!   public vs private enforcement, spoofing defense, audited org
//!   `network_policy` API, and live policy updates without restart.
//! - #808: Namespace pinning (`PATCH`/`POST`/`GET /metadata`), per-plan max
//!   replicas, restart persistence, `409 Conflict` over-commit check, disk LRU
//!   and warm-budget exemption, 2 shared + 2 pinned pod multi-pod routing /
//!   failover / unpin cache release / noisy-neighbor isolation / compaction
//!   pre-warm, GB-hour usage metering, `/v1/admin/usage/reconcile`, and Stripe
//!   invoice export.

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kosha_control::billing::{
    self, billable, BillingProvider, Catalog, Invoice, InvoiceStatus, UsageTotals,
};
use kosha_control::orgs::{self, Actor};
use kosha_control::usage::{meter, summarize, MemoryUsageStore, UsageEvent, UsageStore, HOUR_MS};
use kosha_core::{ControlStore, NamespaceId, PinnedMember};

use crate::billing::StripeProvider;
use crate::http::{self, Config as HttpConfig};
use crate::pinning;
use crate::proxy_protocol::{aws_vpce_tlv_value, encode_v2_ipv4, PP2_TYPE_AWS, V2_SIGNATURE};
use crate::tenant_limits::{LimitsConfig, LimitsProvider, TenantLimiter, TenantLimits};
use crate::tests::{shared_store, test_dir, SharedManifestStore};
use crate::usage_reconcile;
use crate::warm::{self, Candidate, FileClass, Source};
use crate::warm_run::{BatchOutcome, WarmStorage};
use crate::{
    auth, handle_compact_namespace, handle_get_metadata_with_ns, handle_namespace_stats,
    handle_put_metadata_with_ns, org_admin, route, AppState, PINNED_FALLBACKS,
};

struct StaticLimits(LimitsConfig);
impl LimitsProvider for StaticLimits {
    fn limits(&self, tenant: &str) -> Option<TenantLimits> {
        self.0.resolve(tenant)
    }
}

fn app_with_shared_control(shared: &SharedManifestStore) -> AppState {
    let mut state = AppState::new(test_dir());
    state.controller = Mutex::new(Box::new(shared.clone()));
    state
}

fn send_raw(addr: SocketAddr, bytes: &[u8]) -> String {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    stream.write_all(bytes).unwrap();
    let mut resp = Vec::new();
    let _ = stream.read_to_end(&mut resp);
    String::from_utf8_lossy(&resp).into_owned()
}

fn send_raw_eof(addr: SocketAddr, bytes: &[u8]) -> String {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    stream.write_all(bytes).unwrap();
    let _ = stream.shutdown(std::net::Shutdown::Write);
    let mut resp = Vec::new();
    let _ = stream.read_to_end(&mut resp);
    String::from_utf8_lossy(&resp).into_owned()
}

fn http_status(raw: &str) -> u16 {
    raw.get(9..12).and_then(|s| s.parse().ok()).unwrap_or(0)
}

fn http_json(raw: &str) -> serde_json::Value {
    let (_, body) = raw.split_once("\r\n\r\n").unwrap_or(("", raw));
    serde_json::from_str(body).unwrap_or(serde_json::Value::Null)
}

/// Spawn a real `http::run_with_private_listener` server on ephemeral ports
/// and return `(public_addr, private_addr, shutdown_tx, join_handle)`.
fn spawn_dual_http(
    state: Arc<AppState>,
) -> (
    SocketAddr,
    SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    std::thread::JoinHandle<()>,
) {
    let pub_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let priv_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let pub_addr = pub_listener.local_addr().unwrap();
    let priv_addr = priv_listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let mut cfg = HttpConfig::new(Duration::from_secs(5), 4 * 1024 * 1024);
    cfg.shutdown_grace = Duration::from_secs(1);
    let handler: http::Handler = Arc::new(move |req| crate::dispatch(&state, req));
    let handle = std::thread::spawn(move || {
        let _ = http::run_with_private_listener(
            pub_listener,
            Some(priv_listener),
            cfg,
            handler,
            async move {
                let _ = rx.await;
            },
        );
    });
    for _ in 0..50 {
        let r = send_raw(
            pub_addr,
            b"GET /v1/healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        );
        if http_status(&r) == 200 {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    (pub_addr, priv_addr, tx, handle)
}

/// Spawn a single-listener HTTP server for one query pod.
fn spawn_single_http(
    state: Arc<AppState>,
) -> (
    SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    std::thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let mut cfg = HttpConfig::new(Duration::from_secs(5), 4 * 1024 * 1024);
    cfg.shutdown_grace = Duration::from_secs(1);
    let handler: http::Handler = Arc::new(move |req| crate::dispatch(&state, req));
    let handle = std::thread::spawn(move || {
        let _ = http::run(listener, cfg, handler, async move {
            let _ = rx.await;
        });
    });
    for _ in 0..50 {
        let r = send_raw(
            addr,
            b"GET /v1/healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        );
        if http_status(&r) == 200 {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    (addr, tx, handle)
}

// ─── #807: PrivateLink PROXY protocol v2 & private-only org policy ──────────

#[test]
fn privatelink_proxy_v2_and_org_policy_end_to_end() {
    let mut state = AppState::new(test_dir());
    state.admin_auth_key = Some("admin-secret".into());
    state.orgs = org_admin::OrgBackend::in_memory();
    let org_store = state.orgs.store().unwrap();

    let owner = orgs::create_user(
        org_store.as_ref(),
        &Actor::Operator,
        "sec@legal.example",
        "Sec",
    )
    .unwrap();
    let org = orgs::create_org(
        org_store.as_ref(),
        &Actor::Operator,
        "legalcorp",
        "LegalCorp",
        Some(&owner.id),
    )
    .unwrap();
    let tenant = orgs::link_tenant(
        org_store.as_ref(),
        &Actor::Operator,
        &org.id,
        Some("t-legal"),
        None,
    )
    .unwrap();
    let api_key = orgs::create_api_key(
        org_store.as_ref(),
        &Actor::Operator,
        &org.id,
        &tenant.tenant_id,
        "privatelink-key",
    )
    .unwrap();

    let ks = auth::KeyStore::with_keys(HashMap::new());
    ks.upsert_db_key(kosha_control::ApiKeyRecord {
        key_hash: kosha_control::hash_api_key(&api_key.api_key),
        tenant_id: tenant.tenant_id.clone(),
        description: "privatelink-key".into(),
        scopes: kosha_control::Scopes::ALL,
        namespaces: None,
        mandatory_filter: None,
        excluded_fields: None,
        expires_at: None,
        last_used_at: None,
        created_at: auth::unix_now(),
    });
    state.auth_override = Some(auth::Auth::Keys(ks));

    let (pub_addr, priv_addr, stop_tx, handle) = spawn_dual_http(Arc::new(state));

    // 1. Configure org network policy via admin API.
    let policy_body = serde_json::json!({
        "network_policy": {
            "private_only": true,
            "allowed_vpce_ids": ["vpce-0123456789abcdef0"]
        }
    })
    .to_string();
    let set_req = format!(
        "POST /v1/admin/orgs/{}/network-policy HTTP/1.1\r\n\
         Host: localhost\r\n\
         Authorization: Bearer admin-secret\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n{}",
        org.id,
        policy_body.len(),
        policy_body
    );
    let set_resp = send_raw(pub_addr, set_req.as_bytes());
    assert_eq!(http_status(&set_resp), 200, "{set_resp}");
    assert_eq!(http_json(&set_resp)["network_policy"]["private_only"], true);

    // 2. Verify GET returns the policy and audit log recorded the update.
    let get_resp = send_raw(
        pub_addr,
        format!(
            "GET /v1/admin/orgs/{}/network-policy HTTP/1.1\r\n\
             Host: localhost\r\n\
             Authorization: Bearer admin-secret\r\n\
             Connection: close\r\n\r\n",
            org.id
        )
        .as_bytes(),
    );
    assert_eq!(http_status(&get_resp), 200, "{get_resp}");
    assert_eq!(
        http_json(&get_resp)["network_policy"]["allowed_vpce_ids"],
        serde_json::json!(["vpce-0123456789abcdef0"])
    );

    let audit_resp = send_raw(
        pub_addr,
        format!(
            "GET /v1/admin/orgs/{}/audit-log?limit=5 HTTP/1.1\r\n\
             Host: localhost\r\n\
             Authorization: Bearer admin-secret\r\n\
             Connection: close\r\n\r\n",
            org.id
        )
        .as_bytes(),
    );
    assert_eq!(http_status(&audit_resp), 200, "{audit_resp}");
    assert!(
        http_json(&audit_resp)["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["action"] == "org.network_policy_updated"),
        "expected audited org.network_policy_updated event: {audit_resp}"
    );

    // 3. Private listener drops plain HTTP (no PROXY v2 header) and truncated garbage.
    let no_proxy = send_raw(
        priv_addr,
        b"GET /v1/namespaces HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(
        no_proxy.is_empty(),
        "missing PROXY v2 header must drop connection; got: {no_proxy:?}"
    );

    let garbage = send_raw_eof(
        priv_addr,
        b"\x0D\x0A\x0D\x0A\x00\x0D\x0A\x51\x55\x49\x54\x0A\x21\x11\x00\x20short",
    );
    assert!(
        garbage.is_empty(),
        "truncated PROXY v2 header must drop connection; got: {garbage:?}"
    );

    // 4. Public listener rejects the private-only org with 403 `private_network_required`,
    //    even when the caller injects spoofed `X-Kosha-Vpce-Id` / `X-Kosha-Private-Ingress`.
    let tenant_req = format!(
        "GET /v1/namespaces HTTP/1.1\r\n\
         Host: localhost\r\n\
         Authorization: Bearer {}\r\n\
         X-Kosha-Vpce-Id: vpce-0123456789abcdef0\r\n\
         X-Kosha-Private-Ingress: 1\r\n\
         Connection: close\r\n\r\n",
        api_key.api_key
    );
    let pub_denied = send_raw(pub_addr, tenant_req.as_bytes());
    assert_eq!(http_status(&pub_denied), 403, "{pub_denied}");
    assert_eq!(http_json(&pub_denied)["code"], "private_network_required");

    // 5. Private listener with non-allowlisted VPCE ID -> 403 `private_network_required`.
    let bad_vpce_tlv = aws_vpce_tlv_value("vpce-99999999999999999");
    let mut bad_vpce_bytes = encode_v2_ipv4(
        Ipv4Addr::new(10, 42, 0, 10),
        Ipv4Addr::new(10, 0, 1, 5),
        50000,
        8443,
        &[(PP2_TYPE_AWS, &bad_vpce_tlv)],
    );
    bad_vpce_bytes.extend_from_slice(tenant_req.as_bytes());
    let wrong_vpce_resp = send_raw(priv_addr, &bad_vpce_bytes);
    assert_eq!(http_status(&wrong_vpce_resp), 403, "{wrong_vpce_resp}");
    assert_eq!(
        http_json(&wrong_vpce_resp)["code"],
        "private_network_required"
    );

    // 6. Private listener with allowlisted VPCE ID -> 200 OK.
    let good_vpce_tlv = aws_vpce_tlv_value("vpce-0123456789abcdef0");
    let mut good_vpce_bytes = encode_v2_ipv4(
        Ipv4Addr::new(10, 42, 0, 10),
        Ipv4Addr::new(10, 0, 1, 5),
        50001,
        8443,
        &[(PP2_TYPE_AWS, &good_vpce_tlv)],
    );
    good_vpce_bytes.extend_from_slice(tenant_req.as_bytes());
    let allowed_resp = send_raw(priv_addr, &good_vpce_bytes);
    assert_eq!(http_status(&allowed_resp), 200, "{allowed_resp}");

    // 7. PROXY v2 LOCAL healthcheck on private listener still answers 200 on /v1/healthz.
    let mut local_hc = Vec::from(V2_SIGNATURE);
    local_hc.extend_from_slice(&[0x20, 0x00, 0x00, 0x00]); // v2 LOCAL UNSPEC len=0
    local_hc.extend_from_slice(
        b"GET /v1/healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    let hc_resp = send_raw(priv_addr, &local_hc);
    assert_eq!(http_status(&hc_resp), 200, "{hc_resp}");

    // 8. Policy update takes effect without restart: allowlisting the second VPCE
    //    immediately lets it through.
    let update_body = serde_json::json!({
        "network_policy": {
            "private_only": true,
            "allowed_vpce_ids": ["vpce-0123456789abcdef0", "vpce-99999999999999999"]
        }
    })
    .to_string();
    let update_req = format!(
        "POST /v1/admin/orgs/{}/network-policy HTTP/1.1\r\n\
         Host: localhost\r\n\
         Authorization: Bearer admin-secret\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n{}",
        org.id,
        update_body.len(),
        update_body
    );
    assert_eq!(http_status(&send_raw(pub_addr, update_req.as_bytes())), 200);
    let now_allowed = send_raw(priv_addr, &bad_vpce_bytes);
    assert_eq!(http_status(&now_allowed), 200, "{now_allowed}");

    let _ = stop_tx.send(());
    let _ = handle.join();
}

// ─── #808: Metadata PATCH, per-plan limit, persistence, and 409 over-commit ─

#[test]
fn pinning_patch_plan_limit_persistence_and_overcommit_409() {
    let shared = shared_store();
    let mut state = app_with_shared_control(&shared);
    let cfg = LimitsConfig::parse(
        r#"{
            "default_plan": "launch",
            "plans": {
                "launch": { "max_pinned_replicas": 2 }
            }
        }"#,
        None,
    )
    .unwrap();
    state.tenant_limits = TenantLimiter::new(Arc::new(StaticLimits(cfg)));

    // Seed two namespaces with real flushed segments (non-zero stored bytes).
    for ns_name in ["ns_a", "ns_b"] {
        let create = route(
            "POST /v1/namespaces HTTP/1.1\r\n",
            &HashMap::new(),
            format!(r#"{{"namespace":"{ns_name}"}}"#).as_bytes(),
            "t1",
            &state,
        );
        assert_eq!(http_status(&create), 200, "{create}");
        let idx = route(
            &format!("POST /v1/namespaces/{ns_name}/documents HTTP/1.1\r\n"),
            &HashMap::new(),
            br#"{"documents":[{"id":"d1","fields":[{"name":"body","field_type":"Text","value":"legal discovery contract clause"}]}]}"#,
            "t1",
            &state,
        );
        assert_eq!(http_status(&idx), 200, "{idx}");
        let fl = route(
            &format!("POST /v1/namespaces/{ns_name}/flush HTTP/1.1\r\n"),
            &HashMap::new(),
            b"{}",
            "t1",
            &state,
        );
        assert_eq!(http_status(&fl), 200, "{fl}");
    }

    // Per-plan cap: launch allows max 2 replicas -> 3 is rejected with 403.
    let over_plan = route(
        "PATCH /v1/namespaces/ns_a/metadata HTTP/1.1\r\n",
        &HashMap::new(),
        br#"{"pinning":{"replicas":3}}"#,
        "t1",
        &state,
    );
    assert_eq!(http_status(&over_plan), 403, "{over_plan}");
    assert_eq!(http_json(&over_plan)["details"]["max_pinned_replicas"], 2);

    // Register 2 pinned pods with capacity tight enough to fit `ns_a` alone,
    // but NOT `ns_a + ns_b`.
    let ns_a_bytes =
        crate::usage::namespace_stored_bytes(&state, &NamespaceId("t1/ns_a".into())).unwrap();
    let ns_b_bytes =
        crate::usage::namespace_stored_bytes(&state, &NamespaceId("t1/ns_b".into())).unwrap();
    assert!(ns_a_bytes > 0 && ns_b_bytes > 0);
    let tight_cap = ns_a_bytes + (ns_b_bytes / 2).max(1);
    for i in 0..2 {
        state
            .controller
            .lock()
            .unwrap()
            .heartbeat_pinned_member(
                &PinnedMember {
                    member_id: format!("pinned-{i}"),
                    address: format!("http://127.0.0.1:{}", 19000 + i),
                    capacity_bytes: tight_cap,
                    used_bytes: 0,
                },
                Duration::from_secs(60),
            )
            .unwrap();
    }

    // Pinning `ns_a` via PATCH with replicas=2 succeeds.
    let pin_a = route(
        "PATCH /v1/namespaces/ns_a/metadata HTTP/1.1\r\n",
        &HashMap::new(),
        br#"{"pinning":{"replicas":2}}"#,
        "t1",
        &state,
    );
    assert_eq!(http_status(&pin_a), 200, "{pin_a}");
    assert_eq!(http_json(&pin_a)["pinning"]["replicas"], 2);
    assert_eq!(http_json(&pin_a)["pinning"]["pool"], "pinned");

    // Pinning `ns_b` with replicas=2 overflows `tight_cap` -> 409 Conflict!
    let pin_b = route(
        "PATCH /v1/namespaces/ns_b/metadata HTTP/1.1\r\n",
        &HashMap::new(),
        br#"{"pinning":{"replicas":2}}"#,
        "t1",
        &state,
    );
    assert_eq!(http_status(&pin_b), 409, "{pin_b}");
    assert_eq!(http_json(&pin_b)["code"], "conflict");
    assert!(
        http_json(&pin_b)["details"]["required_bytes"]
            .as_u64()
            .unwrap()
            > tight_cap,
        "{pin_b}"
    );
    // `ns_b` remains unpinned after 409.
    let get_b = handle_get_metadata_with_ns("ns_b", "t1", &state);
    assert!(http_json(&get_b)["pinning"].is_null(), "{get_b}");

    // Restart persistence: a brand-new `AppState` sharing the same control
    // store still reads `ns_a` pinned to 2 replicas.
    let restarted = app_with_shared_control(&shared);
    restarted
        .refresh_query_namespace(&NamespaceId("t1/ns_a".into()), false)
        .unwrap();
    let after_restart = handle_get_metadata_with_ns("ns_a", "t1", &restarted);
    assert_eq!(http_status(&after_restart), 200, "{after_restart}");
    assert_eq!(http_json(&after_restart)["pinning"]["replicas"], 2);

    // Unpin via PATCH with replicas: 0.
    let unpin_a = route(
        "PATCH /v1/namespaces/ns_a/metadata HTTP/1.1\r\n",
        &HashMap::new(),
        br#"{"pinning":{"replicas":0}}"#,
        "t1",
        &state,
    );
    assert_eq!(http_status(&unpin_a), 200, "{unpin_a}");
    assert!(http_json(&unpin_a)["pinning"].is_null(), "{unpin_a}");
}

// ─── #808: Exempt from LRU eviction and warm budget ─────────────────────────

#[test]
fn pinning_exempt_from_lru_eviction_and_warm_budget() {
    // 1. Disk LRU eviction skips pinned namespace while evicting unpinned files.
    let dir = test_dir();
    let cache = kosha_cache::Cache::with_max_bytes(dir.clone(), Some(512));
    let pinned_key = "t1/pinned_ns/seg1/doc_store.bin";
    let unpinned_key = "t1/other_ns/seg1/doc_store.bin";
    cache.pin("t1/pinned_ns");
    cache.put_bytes(pinned_key, &[b'p'; 400]).unwrap();
    cache.put_bytes(unpinned_key, &[b'u'; 400]).unwrap();
    let _ = cache.evict_over_budget(100);
    assert!(
        dir.join(pinned_key).is_file(),
        "pinned namespace file must survive LRU eviction"
    );
    assert!(
        !dir.join(unpinned_key).exists(),
        "unpinned namespace file must be evicted under budget pressure"
    );

    // Unpinning allows eviction.
    cache.unpin("t1/pinned_ns");
    let _ = cache.evict_prefix("t1/pinned_ns");
    assert!(
        !dir.join(pinned_key).exists(),
        "unpinned namespace file must be released on evict_prefix"
    );

    // 2. Warm budget exemption: `Source::Pinned` always lands in `plan.warm`,
    //    even when the byte budget is 1 byte, while `Source::Usage` is skipped.
    let mut sizes = HashMap::new();
    sizes.insert(("seg1".into(), FileClass::Scoring), 10_000);
    sizes.insert(("seg1".into(), FileClass::DocStore), 50_000);
    let candidates = vec![
        Candidate {
            namespace: "t1/pinned".into(),
            source: Source::Pinned,
            classes: [true, false, true, false],
            segments: vec!["seg1".into()],
            sizes: sizes.clone(),
            rates: None,
        },
        Candidate {
            namespace: "t1/usage".into(),
            source: Source::Usage,
            classes: [true, false, true, false],
            segments: vec!["seg1".into()],
            sizes,
            rates: None,
        },
    ];
    let plan = warm::plan(&candidates, Some(1));
    assert_eq!(
        plan.warm.len(),
        2,
        "both pinned classes warmed despite 1B budget"
    );
    assert!(plan.warm.iter().all(|i| i.namespace == "t1/pinned"));
    assert_eq!(plan.skipped.len(), 2, "usage items still subject to budget");
    assert!(plan.skipped.iter().all(|i| i.namespace == "t1/usage"));
}

// ─── #808: Multi-pod integration (2 shared + 2 pinned pods over real HTTP) ──

struct DirMirrorStorage {
    remote: PathBuf,
    local: PathBuf,
}

impl DirMirrorStorage {
    fn new(remote: &Path, local: &Path) -> Self {
        Self {
            remote: remote.to_path_buf(),
            local: local.to_path_buf(),
        }
    }

    fn copy_matching(
        &self,
        ns: &NamespaceId,
        segments: &[String],
        pred: impl Fn(&str) -> bool,
    ) -> BatchOutcome {
        let mut o = BatchOutcome::default();
        for seg in segments {
            let from = self.remote.join(&ns.0).join(seg);
            let to = self.local.join(&ns.0).join(seg);
            std::fs::create_dir_all(&to).unwrap();
            for entry in std::fs::read_dir(&from).unwrap().flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                let dest = to.join(&name);
                if !entry.path().is_file() || dest.exists() || !pred(&name) {
                    continue;
                }
                o.bytes += std::fs::copy(entry.path(), &dest).unwrap();
                o.files += 1;
            }
        }
        o
    }
}

impl WarmStorage for DirMirrorStorage {
    fn list_objects(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        segments: &[String],
    ) -> Result<Vec<(String, u64)>, String> {
        Ok(crate::warm_run::local_objects_for_segments(
            &self.remote,
            ns,
            manifest,
            segments,
        ))
    }

    fn fetch_footers(&self, ns: &NamespaceId, manifest: &kosha_core::Manifest) -> (u64, u64) {
        let segs: Vec<String> = manifest
            .segments
            .iter()
            .map(|e| e.segment_id.0.clone())
            .collect();
        let o = self.copy_matching(ns, &segs, |name| name == "footer.json");
        (o.files, o.bytes)
    }

    fn warm_batch(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        class: FileClass,
        segments: &[String],
    ) -> BatchOutcome {
        let mut total = BatchOutcome::default();
        for seg in segments {
            let o = self.copy_matching(ns, std::slice::from_ref(seg), |name| {
                let c = FileClass::of_file(name).unwrap_or(FileClass::Scoring);
                c == class && crate::warm_run::warm_fetches(manifest, seg, name)
            });
            total.files += o.files;
            total.bytes += o.bytes;
            total.missing += o.missing;
        }
        total
    }

    fn warm_pinned_extras(
        &self,
        ns: &NamespaceId,
        _manifest: &kosha_core::Manifest,
        segments: &[String],
    ) -> BatchOutcome {
        self.copy_matching(ns, segments, |name| {
            name == kosha_core::FILTERS_BIN_FILE
                || kosha_core::is_filter_column_file(name)
                || name == kosha_segment::DOC_VECTORS_FILE
                || name == "sort_keys.bin"
        })
    }

    fn load_warm_set(&self, _role: &str) -> Result<Option<warm::WarmSet>, String> {
        Ok(None)
    }

    fn store_warm_set(&self, _role: &str, _set: &warm::WarmSet) -> Result<(), String> {
        Ok(())
    }
}

#[test]
fn pinning_two_shared_two_pinned_pods_lifecycle_and_isolation() {
    let mut shared = shared_store();

    // 1. Ingest pod seeds `pinned_ns` and unpinned `noisy_ns`.
    let ingest = app_with_shared_control(&shared);
    for (ns_name, doc_text, tag) in [
        ("pinned_ns", "alpha patent discovery brief", "legal"),
        ("noisy_ns", "noisy shared traffic document", "noise"),
    ] {
        route(
            "POST /v1/namespaces HTTP/1.1\r\n",
            &HashMap::new(),
            format!(r#"{{"namespace":"{ns_name}"}}"#).as_bytes(),
            "t1",
            &ingest,
        );
        route(
            &format!("POST /v1/namespaces/{ns_name}/documents HTTP/1.1\r\n"),
            &HashMap::new(),
            serde_json::json!({
                "documents": [{
                    "id": "d1",
                    "fields": [
                        {"name": "body", "field_type": "Text", "value": doc_text},
                        {"name": "tag", "field_type": "Keyword", "value": tag}
                    ]
                }]
            })
            .to_string()
            .as_bytes(),
            "t1",
            &ingest,
        );
        route(
            &format!("POST /v1/namespaces/{ns_name}/flush HTTP/1.1\r\n"),
            &HashMap::new(),
            b"{}",
            "t1",
            &ingest,
        );
    }

    // Auth with one tenant key for `t1` across all pods.
    let make_auth = || {
        let mut keys = HashMap::new();
        keys.insert("sk-t1".to_string(), "t1".to_string());
        auth::Auth::Keys(auth::KeyStore::with_keys(keys))
    };

    // 2. Spin up 2 real HTTP pinned query pods (`pinned-0`, `pinned-1`).
    let mut pinned_pods = Vec::new();
    let mut pinned_mirrors = Vec::new();
    let mut pinned_servers = Vec::new();
    for i in 0..2 {
        let mut pod = app_with_shared_control(&shared);
        pod.pinned_pool = true;
        pod.dashboard = crate::dashboard::Dashboard::new(true);
        pod.ingest_host = Some("http://127.0.0.1:9".into());
        pod.pinning.config.member_id = format!("pinned-{i}");
        pod.pinning.config.member_ttl = Duration::from_secs(120);
        pod.auth_override = Some(make_auth());
        let pod = Arc::new(pod);
        let (addr, stop_tx, handle) = spawn_single_http(Arc::clone(&pod));
        shared
            .heartbeat_pinned_member(
                &PinnedMember {
                    member_id: format!("pinned-{i}"),
                    address: format!("http://{addr}"),
                    capacity_bytes: 512 * 1024 * 1024,
                    used_bytes: 0,
                },
                Duration::from_secs(120),
            )
            .unwrap();
        let mirror = DirMirrorStorage::new(&ingest.data_dir, &pod.data_dir);
        pinned_pods.push(pod);
        pinned_mirrors.push(mirror);
        pinned_servers.push((addr, Some(stop_tx), Some(handle)));
    }

    // 3. Create 2 shared query pods (`shared-0`, `shared-1`).
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let mut shared_pods = Vec::new();
    for _ in 0..2 {
        let mut pod = app_with_shared_control(&shared);
        pod.ingest_host = Some("http://127.0.0.1:9".into());
        pod.write_http_client = Some(client.clone());
        pod.auth_override = Some(make_auth());
        let mirror = DirMirrorStorage::new(&ingest.data_dir, &pod.data_dir);
        for ns_id in [
            NamespaceId("t1/pinned_ns".into()),
            NamespaceId("t1/noisy_ns".into()),
        ] {
            let m = shared.manifest_cloned(&ns_id).unwrap();
            assert!(pod.warm_and_install_pinned_namespace(&mirror, &ns_id, m));
        }
        shared_pods.push(pod);
    }

    // 4. Pin `pinned_ns` with replicas=1 via PATCH metadata.
    let pin_resp =
        handle_put_metadata_with_ns("pinned_ns", "t1", br#"{"pinning":{"replicas":1}}"#, &ingest);
    assert_eq!(http_status(&pin_resp), 200, "{pin_resp}");

    // 5. Reconcile BOTH pinned pods WITHOUT sending any query.
    let live = shared.list_live_pinned_members().unwrap();
    let assigned_id = pinning::rendezvous_assign("t1/pinned_ns", 1, &live)[0]
        .member_id
        .clone();
    let assigned_idx = if assigned_id == "pinned-0" { 0 } else { 1 };
    let other_idx = 1 - assigned_idx;

    for i in 0..2 {
        pinning::reconcile_pinned_pod_with_storage(&pinned_pods[i], &pinned_mirrors[i]);
    }

    // Verify ONLY the assigned pinned pod warmed `pinned_ns` (including filter files)
    // and reported `ready == true`.
    let assigned_ns_dir = pinned_pods[assigned_idx].data_dir.join("t1/pinned_ns");
    assert!(
        assigned_ns_dir.exists(),
        "assigned pinned pod must warm pinned_ns without any query"
    );
    assert!(
        !pinned_pods[other_idx]
            .data_dir
            .join("t1/pinned_ns")
            .exists(),
        "non-assigned pinned pod must not warm replicas=1 namespace"
    );

    let meta_ready = handle_get_metadata_with_ns("pinned_ns", "t1", &shared_pods[0]);
    let meta_json = http_json(&meta_ready);
    assert_eq!(meta_json["pinning"]["status"], "ready", "{meta_ready}");
    assert_eq!(meta_json["pinning"]["ready_replicas"], 1, "{meta_ready}");
    assert_eq!(
        meta_json["pinning"]["replica_states"][0]["member_id"],
        assigned_id
    );
    assert_eq!(meta_json["pinning"]["replica_states"][0]["ready"], true);

    let auth_headers = HashMap::from([("authorization".into(), "Bearer sk-t1".into())]);

    // 6. Query `pinned_ns` through BOTH shared pods -> routed ONLY to `assigned_pod`.
    //    Verify the very first query has zero cold S3 fetches (`s3_bytes == 0`,
    //    `s3_rounds == 0`, `fully_cached == true`).
    for (idx, sp) in shared_pods.iter().enumerate() {
        let req = http::Request {
            method: "POST".into(),
            target: "/v1/namespaces/pinned_ns/search".into(),
            headers: auth_headers.clone(),
            body: br#"{"query_text":"patent","filter":{"term":{"tag":"legal"}},"timings":true}"#
                .to_vec(),
        };
        let mut resp = crate::dispatch(sp, req);
        assert_eq!(resp.status(), 200);
        let body: serde_json::Value = serde_json::from_slice(&resp.body_bytes()).unwrap();
        assert_eq!(body["total_hits"], 1, "{body}");
        assert_eq!(
            body["timings"]["s3_bytes"], 0,
            "query {idx} on warmed pinned pod must have 0 cold fetch bytes: {body}"
        );
        assert_eq!(body["timings"]["s3_rounds"], 0, "{body}");
        assert_eq!(body["timings"]["fully_cached"], true, "{body}");
    }
    assert!(
        pinned_pods[assigned_idx].pinning.qps.qps("t1/pinned_ns") > 0.0,
        "assigned pinned pod must have served the pinned queries"
    );
    assert_eq!(
        pinned_pods[other_idx].pinning.qps.qps("t1/pinned_ns"),
        0.0,
        "non-assigned pinned pod must not receive pinned_ns traffic"
    );

    // Reconcile QPS into control store and verify `/stats` exposes `utilization > 0`
    // and per-replica `ready: true`.
    pinning::reconcile_pinned_pod_with_storage(
        &pinned_pods[assigned_idx],
        &pinned_mirrors[assigned_idx],
    );
    let stats_resp = handle_namespace_stats("pinned_ns", "t1", &shared_pods[0]);
    let stats_json = http_json(&stats_resp);
    assert_eq!(stats_json["pinning"]["replicas"], 1, "{stats_resp}");
    assert!(
        stats_json["pinning"]["utilization"].as_f64().unwrap() > 0.0,
        "stats must expose positive utilization: {stats_resp}"
    );
    assert_eq!(stats_json["pinning"]["replica_states"][0]["ready"], true);

    // 7. Noisy-neighbor isolation: 20 queries on unpinned `noisy_ns` via shared pods
    //    NEVER land on either pinned pod.
    for i in 0..20 {
        let sp = &shared_pods[i % 2];
        let req = http::Request {
            method: "POST".into(),
            target: "/v1/namespaces/noisy_ns/search".into(),
            headers: auth_headers.clone(),
            body: br#"{"query_text":"noisy"}"#.to_vec(),
        };
        let resp = crate::dispatch(sp, req);
        assert_eq!(resp.status(), 200);
    }
    for pod in &pinned_pods {
        assert_eq!(pod.pinning.qps.qps("t1/noisy_ns"), 0.0);
        assert!(!pod.data_dir.join("t1/noisy_ns").exists());
    }

    // 8. Flush + compaction on `pinned_ns`: reconcile pre-warms the new segment
    //    BEFORE manifest swap -> next query sees both docs immediately.
    route(
        "POST /v1/namespaces/pinned_ns/documents HTTP/1.1\r\n",
        &HashMap::new(),
        br#"{"documents":[{"id":"d2","fields":[{"name":"body","field_type":"Text","value":"patent amendment two"},{"name":"tag","field_type":"Keyword","value":"legal"}]}]}"#,
        "t1",
        &ingest,
    );
    route(
        "POST /v1/namespaces/pinned_ns/flush HTTP/1.1\r\n",
        &HashMap::new(),
        b"{}",
        "t1",
        &ingest,
    );
    let compact =
        handle_compact_namespace(br#"{"namespace":"pinned_ns","mode":"full"}"#, "t1", &ingest);
    assert_eq!(http_status(&compact), 200, "{compact}");
    pinning::reconcile_pinned_pod_with_storage(
        &pinned_pods[assigned_idx],
        &pinned_mirrors[assigned_idx],
    );
    let mut after_compact = crate::dispatch(
        &shared_pods[0],
        http::Request {
            method: "POST".into(),
            target: "/v1/namespaces/pinned_ns/search".into(),
            headers: auth_headers.clone(),
            body: br#"{"query_text":"patent","timings":true}"#.to_vec(),
        },
    );
    assert_eq!(after_compact.status(), 200);
    let ac_json: serde_json::Value = serde_json::from_slice(&after_compact.body_bytes()).unwrap();
    assert_eq!(ac_json["total_hits"], 2, "{ac_json}");
    assert_eq!(
        ac_json["timings"]["s3_bytes"], 0,
        "post-compaction query on pre-warmed pinned pod must have 0 cold fetches: {ac_json}"
    );
    assert_eq!(ac_json["timings"]["fully_cached"], true, "{ac_json}");

    // 9. Kill the assigned pinned pod -> shared pod falls back cleanly (200 OK,
    //    not 5xx) and bumps `kosha_pinned_fallback_total`.
    if let Some(tx) = pinned_servers[assigned_idx].1.take() {
        let _ = tx.send(());
    }
    if let Some(h) = pinned_servers[assigned_idx].2.take() {
        let _ = h.join();
    }
    let latest_m = shared
        .manifest_cloned(&NamespaceId("t1/pinned_ns".into()))
        .unwrap();
    let sp0_mirror = DirMirrorStorage::new(&ingest.data_dir, &shared_pods[0].data_dir);
    assert!(shared_pods[0].warm_and_install_pinned_namespace(
        &sp0_mirror,
        &NamespaceId("t1/pinned_ns".into()),
        latest_m
    ));

    let fallbacks_before = PINNED_FALLBACKS.load(std::sync::atomic::Ordering::Relaxed);
    let fb_resp = crate::dispatch(
        &shared_pods[0],
        http::Request {
            method: "POST".into(),
            target: "/v1/namespaces/pinned_ns/search".into(),
            headers: auth_headers.clone(),
            body: br#"{"query_text":"patent"}"#.to_vec(),
        },
    );
    assert_eq!(
        fb_resp.status(),
        200,
        "down pinned pod must degrade to 200, not 5xx"
    );
    assert!(
        PINNED_FALLBACKS.load(std::sync::atomic::Ordering::Relaxed) > fallbacks_before,
        "fallback metric must increment when pinned pod is down"
    );

    // 10. Unpin `pinned_ns` -> pinned pod releases its local disk cache and
    //     clears its replica state row.
    let unpin = handle_put_metadata_with_ns("pinned_ns", "t1", br#"{"pinning":null}"#, &ingest);
    assert_eq!(http_status(&unpin), 200, "{unpin}");
    pinning::reconcile_pinned_pod_with_storage(
        &pinned_pods[assigned_idx],
        &pinned_mirrors[assigned_idx],
    );
    assert!(
        pinned_pods[assigned_idx]
            .pinning
            .local_ready_version("t1/pinned_ns")
            .is_none(),
        "unpin must clear local ready version"
    );
    assert!(
        shared
            .list_pinned_replica_states("t1/pinned_ns")
            .unwrap()
            .is_empty(),
        "unpin must remove pinned_replica_state rows"
    );
    assert_eq!(
        walk_files(&assigned_ns_dir),
        0,
        "unpin must release local cache files on pinned pod"
    );

    if let Some(tx) = pinned_servers[other_idx].1.take() {
        let _ = tx.send(());
    }
    if let Some(h) = pinned_servers[other_idx].2.take() {
        let _ = h.join();
    }
}

fn walk_files(dir: &Path) -> usize {
    if !dir.exists() {
        return 0;
    }
    let mut n = 0;
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let p = entry.path();
        if p.is_dir() {
            n += walk_files(&p);
        } else if p.is_file() {
            n += 1;
        }
    }
    n
}

// ─── #808: GB-hour metering, /v1/admin/usage/reconcile, & Stripe export ─────

#[test]
fn pinning_gb_hour_billing_reconcile_and_stripe_export() {
    let usage_store = Arc::new(MemoryUsageStore::new());
    let state = AppState::new(test_dir());

    // Create, populate, flush, and pin a namespace to 3 replicas.
    route(
        "POST /v1/namespaces HTTP/1.1\r\n",
        &HashMap::new(),
        br#"{"namespace":"billed_ns"}"#,
        "t1",
        &state,
    );
    route(
        "POST /v1/namespaces/billed_ns/documents HTTP/1.1\r\n",
        &HashMap::new(),
        br#"{"documents":[{"id":"1","fields":[{"name":"body","field_type":"Text","value":"metered pinned gb-hour content"}]}]}"#,
        "t1",
        &state,
    );
    route(
        "POST /v1/namespaces/billed_ns/flush HTTP/1.1\r\n",
        &HashMap::new(),
        b"{}",
        "t1",
        &state,
    );
    let pin =
        handle_put_metadata_with_ns("billed_ns", "t1", br#"{"pinning":{"replicas":3}}"#, &state);
    assert_eq!(http_status(&pin), 200, "{pin}");

    let stored = crate::usage::namespace_stored_bytes(&state, &NamespaceId("t1/billed_ns".into()))
        .expect("stored bytes");
    assert!(stored > 0);
    let expected_pinned = stored * 3;

    // Emit 4 hourly usage snapshots (matching `run_snapshot_tick` format).
    let base_hour = 100u64;
    let events: Vec<UsageEvent> = (0..4)
        .map(|h| UsageEvent {
            id: format!("stored/t1/billed_ns/{}", base_hour + h),
            tenant: "t1".into(),
            namespace: "billed_ns".into(),
            at_ms: (base_hour + h) * HOUR_MS,
            meters: BTreeMap::from([
                (meter::STORED_BYTES.into(), stored),
                (meter::PINNED_BYTES.into(), expected_pinned),
            ]),
        })
        .collect();
    usage_store.record(&events).unwrap();

    // 1. Usage summary aggregates pinned GB-hours cleanly.
    let buckets = usage_store
        .hourly(Some("t1"), base_hour * HOUR_MS, (base_hour + 5) * HOUR_MS)
        .unwrap();
    let summary = summarize(&buckets, &[]);
    assert_eq!(summary.len(), 1);
    assert_eq!(summary[0].pinned_byte_hours, expected_pinned * 4);
    assert_eq!(summary[0].pinned_bytes_latest, Some(expected_pinned));
    assert!(
        summary[0].other.is_empty(),
        "pinned_bytes must be a first-class field, not `other`"
    );

    // 2. `/v1/admin/usage/reconcile` verifies both stored_bytes AND pinned_bytes.
    let opts = usage_reconcile::Options {
        now_ms: (base_hour + 3) * HOUR_MS + 1_000,
        tenant: Some("t1".into()),
        tolerance: 0.05,
        tolerance_bytes: 0,
        max_snapshot_age_ms: 24 * HOUR_MS,
    };
    let inv = usage_reconcile::LocalInventory(state.data_dir.clone());
    let report =
        usage_reconcile::reconcile(&state.controller, usage_store.as_ref(), &inv, &opts).unwrap();
    assert!(report.within_tolerance, "{report:?}");
    assert_eq!(report.totals.pinned_expected_bytes, expected_pinned);
    assert_eq!(report.totals.pinned_snapshot_bytes, expected_pinned);
    assert_eq!(report.namespaces[0].pinned_difference_bytes, Some(0));

    // Drift detection: a wrong pinned snapshot (e.g. 1 replica instead of 3)
    // causes reconciliation to flag `Mismatch`.
    let drifted_store = MemoryUsageStore::new();
    drifted_store
        .record(&[UsageEvent {
            id: format!("stored/t1/billed_ns/{}", base_hour + 3),
            tenant: "t1".into(),
            namespace: "billed_ns".into(),
            at_ms: (base_hour + 3) * HOUR_MS,
            meters: BTreeMap::from([
                (meter::STORED_BYTES.into(), stored),
                (meter::PINNED_BYTES.into(), stored), // wrong: missing 2x replicas
            ]),
        }])
        .unwrap();
    let drifted =
        usage_reconcile::reconcile(&state.controller, &drifted_store, &inv, &opts).unwrap();
    assert!(
        !drifted.within_tolerance,
        "reconcile must detect pinned_bytes mismatch: {drifted:?}"
    );
    assert_eq!(
        drifted.namespaces[0].status,
        usage_reconcile::Status::Mismatch
    );

    // 3. Billing rating + Stripe export for pinned GB-hours.
    let catalog = Catalog::parse(
        r#"{
            "default_plan": "pinned-test",
            "plans": {
                "pinned-test": {
                    "kind": "usage",
                    "meters": {
                        "pinned_byte_hours": { "unit": 1000000000, "unit_price_cents": 2 }
                    }
                }
            }
        }"#,
    )
    .unwrap();
    let plan = catalog.plan("pinned-test").unwrap();

    // 10 GB pinned across 2 replicas for 5 hours = 100 GB-hours -> $2.00 (200 cents).
    let gb: u64 = 1_000_000_000;
    let totals = UsageTotals {
        pinned_byte_hours: 10 * gb * 2 * 5,
        pinned_bytes_latest: 10 * gb * 2,
        ..Default::default()
    };
    let lines = billing::rate(plan, &totals, 720);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].meter, billable::PINNED_BYTE_HOURS);
    assert_eq!(lines[0].quantity, 100 * gb);
    assert_eq!(lines[0].amount_cents, 200);

    // Verify StripeProvider posts the `pinned_byte_hours` line item to Stripe.
    let captured: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let stripe_addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for _ in 0..4 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut raw = Vec::new();
            let mut chunk = [0u8; 4096];
            let mut expected_total: Option<usize> = None;
            loop {
                let n = stream.read(&mut chunk).unwrap_or(0);
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&chunk[..n]);
                if expected_total.is_none() {
                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&raw[..pos]);
                        let cl = head
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().ok())
                                    .flatten()
                            })
                            .unwrap_or(0);
                        expected_total = Some(pos + 4 + cl);
                    }
                }
                if let Some(total) = expected_total {
                    if raw.len() >= total {
                        break;
                    }
                }
            }
            let req = String::from_utf8_lossy(&raw).into_owned();
            let first = req.lines().next().unwrap_or("").to_string();
            let body = req
                .split_once("\r\n\r\n")
                .map_or("", |(_, b)| b)
                .to_string();
            cap_clone.lock().unwrap().push((first.clone(), body));
            let resp_body = if first.contains("/v1/customers/") {
                r#"{"id":"cus_t1","invoice_settings":{}}"#
            } else if first.contains("/finalize") {
                r#"{"id":"in_pinned_1","status":"open"}"#
            } else if first.contains("/v1/invoices") {
                r#"{"id":"in_pinned_1"}"#
            } else {
                r#"{"id":"ii_pinned_1"}"#
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp_body.len(),
                resp_body
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    let stripe = StripeProvider::new(&format!("http://{stripe_addr}"), "sk_test_fake", 30).unwrap();
    let invoice = Invoice {
        id: "t1/2026-12".into(),
        tenant: "t1".into(),
        period: "2026-12".into(),
        period_start_ms: 0,
        period_end_ms: 0,
        plan: "pinned-test".into(),
        lines,
        total_cents: 200,
        issued_at_ms: 0,
        due_at_ms: 0,
        status: InvoiceStatus::Open,
        paid_at_ms: None,
        provider_invoice_id: None,
    };
    let stripe_id = stripe.create_invoice("cus_t1", &invoice).unwrap();
    assert_eq!(stripe_id, "in_pinned_1");

    let calls = captured.lock().unwrap();
    assert!(
        calls.iter().any(|(line, body)| {
            line.contains("/v1/invoiceitems")
                && body.contains("pinned_byte_hours")
                && body.contains("amount=200")
        }),
        "Stripe export must send pinned_byte_hours invoice item: {calls:?}"
    );
}
