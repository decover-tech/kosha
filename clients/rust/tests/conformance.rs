//! Shared SDK conformance suite (`clients/conformance`), Rust runner:
//!
//!   cargo test --test conformance -- --nocapture
//!
//! Live cases are skipped unless `KOSHA_CONFORMANCE_URL` is set; the schema
//! self-check (`conformance_runner_implements_schema`) always runs.

use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kosha_client::{
    BulkOptions, CallOptions, DeleteByQueryRequest, Document, Field, Kosha, KoshaError, Method,
    NamespaceSchema, RetryPolicy, SearchRequest,
};
use regex::Regex;
use serde::Deserialize;
use serde_json::{json, Map, Value};

const CONF_LANG: &str = "rust";

const SUPPORTED_OPS: &[&str] = &[
    "create_namespace",
    "list_namespaces",
    "delete_namespace",
    "put_schema",
    "get_schema",
    "upsert",
    "merge",
    "exists",
    "search",
    "search_all",
    "bulk_index",
    "delete_by_query",
    "flush",
    "stats",
    "whoami",
    "list_embedding_models",
    "raw_request",
];

const SUPPORTED_MATCHERS: &[&str] = &[
    "ok",
    "ids",
    "ids_unordered",
    "ids_include",
    "total_hits",
    "count",
    "unique",
    "indexed",
    "batches",
    "failed_ids",
    "error",
    "attempts",
    "attempts_min",
    "min_elapsed_ms",
    "max_elapsed_ms",
];

fn conf_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("conformance")
}

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default.to_string())
}

#[derive(Deserialize)]
struct ConfClientCfg {
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    max_attempts: Option<usize>,
    #[serde(default)]
    total_budget_ms: Option<u64>,
    #[serde(default)]
    retry_non_idempotent: bool,
}

#[derive(Deserialize)]
struct ConfStep {
    op: String,
    #[serde(default)]
    args: Value,
    #[serde(default)]
    client: Option<ConfClientCfg>,
    #[serde(default)]
    expect: Map<String, Value>,
}

#[derive(Deserialize)]
struct ConfCase {
    id: String,
    #[serde(default)]
    tenant: String,
    #[serde(default)]
    setup: Vec<ConfStep>,
    #[serde(default)]
    faults: Vec<Value>,
    steps: Vec<ConfStep>,
}

#[derive(Default)]
struct ConfResult {
    ids: Vec<String>,
    total_hits: Option<i64>,
    count: Option<i64>,
    indexed: Option<i64>,
    batches: Option<i64>,
    failed_ids: Vec<String>,
}

impl ConfResult {
    fn with_ids(ids: Vec<String>) -> Self {
        let count = Some(ids.len() as i64);
        Self {
            ids,
            count,
            ..Default::default()
        }
    }
}

fn render_template(tmpl: &str, i: usize) -> String {
    let re = Regex::new(r"\{i(?:%(\d+))?(?::0(\d+))?\}").unwrap();
    re.replace_all(tmpl, |caps: &regex::Captures<'_>| {
        let mut n = i;
        if let Some(m) = caps.get(1) {
            let modulus: usize = m.as_str().parse().unwrap_or(1);
            n = i % modulus;
        }
        let mut s = n.to_string();
        if let Some(w) = caps.get(2) {
            let width: usize = w.as_str().parse().unwrap_or(0);
            while s.len() < width {
                s.insert(0, '0');
            }
        }
        s
    })
    .into_owned()
}

fn generate_docs(spec: &Map<String, Value>) -> Vec<Document> {
    let count = spec["count"].as_u64().unwrap_or(0) as usize;
    let id_t = spec["id"].as_str().unwrap_or("");
    let fields_map = spec.get("fields").and_then(|v| v.as_object());
    let mut names: Vec<&String> = fields_map.map(|m| m.keys().collect()).unwrap_or_default();
    names.sort();

    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let mut fields = Vec::with_capacity(names.len());
        if let Some(fm) = fields_map {
            for name in &names {
                let f = fm[*name].as_object().unwrap();
                fields.push(Field {
                    name: (*name).clone(),
                    field_type: f["type"].as_str().unwrap_or("").to_string(),
                    value: render_template(f["value"].as_str().unwrap_or(""), i),
                });
            }
        }
        out.push(Document {
            id: render_template(id_t, i),
            fields,
        });
    }
    out
}

fn substitute(v: &Value, ns: &str, big: &str) -> Value {
    match v {
        Value::String(s) => Value::String(s.replace("$NS", ns).replace("$BIG", big)),
        Value::Array(arr) => Value::Array(arr.iter().map(|e| substitute(e, ns, big)).collect()),
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, val) in map {
                out.insert(k.clone(), substitute(val, ns, big));
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

fn parse_documents(v: &Value) -> Vec<Document> {
    if let Some(gen) = v
        .as_object()
        .and_then(|o| o.get("generate"))
        .and_then(|g| g.as_object())
    {
        return generate_docs(gen);
    }
    serde_json::from_value(v.clone()).expect("valid documents array")
}

fn build_client(base_url: &str, api_key: &str, cfg: Option<&ConfClientCfg>) -> Kosha {
    let mut builder = Kosha::builder().base_url(base_url).api_key(api_key);
    if let Some(c) = cfg {
        if let Some(ms) = c.timeout_ms {
            builder = builder.timeout(Duration::from_millis(ms));
        }
        let mut policy = RetryPolicy::default();
        if let Some(max_a) = c.max_attempts {
            policy.max_attempts = max_a;
        }
        if let Some(budget_ms) = c.total_budget_ms {
            policy.total_budget = Duration::from_millis(budget_ms);
        }
        builder = builder.retry_policy(policy);
    }
    builder.build().expect("build conformance client")
}

async fn run_op(
    client: &Kosha,
    step: &ConfStep,
    ns: &str,
    big: &str,
    tag: &str,
) -> (ConfResult, Option<KoshaError>) {
    let sub = substitute(&step.args, ns, big);
    let mut args = sub.as_object().cloned().unwrap_or_default();
    let target = args
        .remove("namespace")
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(|| ns.to_string());

    let mut call_opts = CallOptions::new().header("X-Conformance-Case", tag);
    if step.client.as_ref().is_some_and(|c| c.retry_non_idempotent) {
        call_opts = call_opts.retry_non_idempotent(true);
    }

    match step.op.as_str() {
        "create_namespace" => {
            let schema: Option<NamespaceSchema> = args
                .get("schema")
                .map(|s| serde_json::from_value(s.clone()).expect("schema"));
            match client
                .create_namespace(&target, schema, Some(&call_opts))
                .await
            {
                Ok(_) => (ConfResult::default(), None),
                Err(e) => (ConfResult::default(), Some(e)),
            }
        }
        "list_namespaces" => match client.list_namespaces(Some(&call_opts)).await {
            Ok(r) => {
                let ids = r
                    .namespaces
                    .unwrap_or_default()
                    .into_iter()
                    .filter_map(|n| n.name)
                    .collect();
                (ConfResult::with_ids(ids), None)
            }
            Err(e) => (ConfResult::default(), Some(e)),
        },
        "whoami" => match client.whoami(Some(&call_opts)).await {
            Ok(r) => {
                let ids = r.key.and_then(|k| k.scopes).unwrap_or_default();
                (ConfResult::with_ids(ids), None)
            }
            Err(e) => (ConfResult::default(), Some(e)),
        },
        "list_embedding_models" => match client.list_embedding_models(Some(&call_opts)).await {
            Ok(r) => {
                let ids = r
                    .models
                    .unwrap_or_default()
                    .into_iter()
                    .filter_map(|m| m.model)
                    .collect();
                (ConfResult::with_ids(ids), None)
            }
            Err(e) => (ConfResult::default(), Some(e)),
        },
        "delete_namespace" => match client.delete_namespace(&target, Some(&call_opts)).await {
            Ok(_) => (ConfResult::default(), None),
            Err(e) => (ConfResult::default(), Some(e)),
        },
        "put_schema" => {
            let schema: NamespaceSchema =
                serde_json::from_value(args["schema"].clone()).expect("schema");
            match client
                .native_namespace(&target)
                .put_schema(&schema, Some(&call_opts))
                .await
            {
                Ok(_) => (ConfResult::default(), None),
                Err(e) => (ConfResult::default(), Some(e)),
            }
        }
        "get_schema" => match client
            .native_namespace(&target)
            .get_schema(Some(&call_opts))
            .await
        {
            Ok(r) => {
                let mut ids: Vec<String> = r
                    .schema
                    .and_then(|s| s.fields)
                    .map(|f| f.keys().cloned().collect())
                    .unwrap_or_default();
                ids.sort();
                (ConfResult::with_ids(ids), None)
            }
            Err(e) => (ConfResult::default(), Some(e)),
        },
        "upsert" => {
            let docs = parse_documents(&args["documents"]);
            match client
                .native_namespace(&target)
                .upsert(docs, Some(&call_opts))
                .await
            {
                Ok(r) => (
                    ConfResult {
                        indexed: r.indexed_count,
                        ..Default::default()
                    },
                    None,
                ),
                Err(e) => (ConfResult::default(), Some(e)),
            }
        }
        "merge" => {
            let docs = parse_documents(&args["documents"]);
            match client
                .native_namespace(&target)
                .merge(docs, Some(&call_opts))
                .await
            {
                Ok(r) => (
                    ConfResult {
                        indexed: r.indexed_count,
                        ..Default::default()
                    },
                    None,
                ),
                Err(e) => (ConfResult::default(), Some(e)),
            }
        }
        "exists" => {
            let ids: Vec<String> = serde_json::from_value(args["ids"].clone()).expect("ids");
            match client
                .native_namespace(&target)
                .exists(ids, Some(&call_opts))
                .await
            {
                Ok(r) => (ConfResult::with_ids(r.existing.unwrap_or_default()), None),
                Err(e) => (ConfResult::default(), Some(e)),
            }
        }
        "search" => {
            let req: SearchRequest =
                serde_json::from_value(args["body"].clone()).expect("search body");
            match client
                .native_namespace(&target)
                .search(&req, Some(&call_opts))
                .await
            {
                Ok(r) => {
                    let ids: Vec<String> = r
                        .results
                        .unwrap_or_default()
                        .into_iter()
                        .map(|h| h.doc_id.unwrap_or_default())
                        .collect();
                    let mut res = ConfResult::with_ids(ids);
                    res.total_hits = r.total_hits;
                    (res, None)
                }
                Err(e) => (ConfResult::default(), Some(e)),
            }
        }
        "search_all" => {
            let req: SearchRequest =
                serde_json::from_value(args["body"].clone()).expect("search_all body");
            let page_size = args.get("page_size").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
            match client
                .native_namespace(&target)
                .search_all(req, page_size, Some(call_opts))
                .collect_all()
                .await
            {
                Ok(hits) => {
                    let ids = hits
                        .into_iter()
                        .map(|h| h.doc_id.unwrap_or_default())
                        .collect();
                    (ConfResult::with_ids(ids), None)
                }
                Err(e) => (ConfResult::default(), Some(e)),
            }
        }
        "bulk_index" => {
            let docs = parse_documents(&args["documents"]);
            let opts = BulkOptions {
                max_docs_per_batch: args
                    .get("max_docs_per_batch")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0) as usize,
                max_bytes_per_batch: args
                    .get("max_bytes_per_batch")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0) as usize,
                concurrency: args
                    .get("concurrency")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0) as usize,
                continue_on_error: args.get("on_error").and_then(|v| v.as_str())
                    == Some("continue"),
            };
            match client
                .native_namespace(&target)
                .bulk_index(docs, opts, Some(call_opts))
                .await
            {
                Ok(r) => {
                    let failed_ids = r.failures.into_iter().flat_map(|f| f.ids).collect();
                    (
                        ConfResult {
                            indexed: Some(r.indexed),
                            batches: Some(r.batches as i64),
                            failed_ids,
                            ..Default::default()
                        },
                        None,
                    )
                }
                Err(KoshaError::Bulk(be)) => {
                    let failed_ids = be
                        .result
                        .failures
                        .iter()
                        .flat_map(|f| f.ids.clone())
                        .collect();
                    let res = ConfResult {
                        indexed: Some(be.result.indexed),
                        batches: Some(be.result.batches as i64),
                        failed_ids,
                        ..Default::default()
                    };
                    (res, Some(KoshaError::Bulk(be)))
                }
                Err(e) => (ConfResult::default(), Some(e)),
            }
        }
        "delete_by_query" => {
            let req: DeleteByQueryRequest =
                serde_json::from_value(args["body"].clone()).expect("delete body");
            match client
                .native_namespace(&target)
                .delete_by_query(&req, Some(&call_opts))
                .await
            {
                Ok(r) => (
                    ConfResult {
                        count: r.deleted,
                        ..Default::default()
                    },
                    None,
                ),
                Err(e) => (ConfResult::default(), Some(e)),
            }
        }
        "flush" => match client
            .native_namespace(&target)
            .flush(Some(&call_opts))
            .await
        {
            Ok(_) => (ConfResult::default(), None),
            Err(e) => (ConfResult::default(), Some(e)),
        },
        "stats" => match client
            .native_namespace(&target)
            .stats(Some(&call_opts))
            .await
        {
            Ok(r) => (
                ConfResult {
                    count: r.documents,
                    ..Default::default()
                },
                None,
            ),
            Err(e) => (ConfResult::default(), Some(e)),
        },
        "raw_request" => {
            let method_str = args["method"].as_str().unwrap_or("GET");
            let method: Method = method_str.parse().expect("valid HTTP method");
            let path = args["path"].as_str().unwrap_or("/");
            let body = args.get("body").filter(|v| !v.is_null());
            match client
                .request_empty(method, path, body, Some(&call_opts))
                .await
            {
                Ok(()) => (ConfResult::default(), None),
                Err(e) => (ConfResult::default(), Some(e)),
            }
        }
        other => panic!("unknown conformance op {other:?}"),
    }
}

async fn control_call(
    http: &reqwest::Client,
    control_url: &str,
    method: Method,
    path: &str,
    body: Option<&Value>,
) -> Value {
    let url = format!("{}{}", control_url.trim_end_matches('/'), path);
    let mut req = http.request(method.clone(), &url);
    if let Some(b) = body {
        req = req.json(b);
    }
    let resp = req.send().await.expect("faultproxy control request");
    assert_eq!(
        resp.status().as_u16(),
        200,
        "faultproxy {method} {path} returned {}",
        resp.status()
    );
    let text = resp.text().await.unwrap_or_default();
    if text.trim().is_empty() {
        Value::Null
    } else {
        serde_json::from_str(&text).unwrap_or(Value::Null)
    }
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

#[test]
fn conformance_runner_implements_schema() {
    let raw = std::fs::read_to_string(conf_root().join("case.schema.json"))
        .expect("read case.schema.json");
    let schema: Value = serde_json::from_str(&raw).expect("parse case.schema.json");

    let want_ops: Vec<String> = schema["$defs"]["op"]["enum"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    let got_ops: Vec<String> = SUPPORTED_OPS.iter().map(|s| (*s).to_string()).collect();
    assert_eq!(
        sorted(got_ops),
        sorted(want_ops),
        "conformance ops mismatch"
    );

    let want_matchers: Vec<String> = schema["$defs"]["expect"]["properties"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    let got_matchers: Vec<String> = SUPPORTED_MATCHERS
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    assert_eq!(
        sorted(got_matchers),
        sorted(want_matchers),
        "conformance matchers mismatch"
    );

    assert_eq!(render_template("d{i:04}", 7), "d0007");
    assert_eq!(render_template("t{i%7}", 23), "t2");
    assert_eq!(render_template("x{i%7:02}-{i}", 23), "x02-23");
}

#[tokio::test]
async fn conformance_suite() {
    let Ok(conf_url) = std::env::var("KOSHA_CONFORMANCE_URL") else {
        return;
    };
    if conf_url.is_empty() {
        return;
    }
    let conf_control = std::env::var("KOSHA_CONFORMANCE_CONTROL").unwrap_or_default();
    let default_run_id = format!(
        "{:x}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
            % 2_176_782_336
    );
    let run_id = env_or("KOSHA_CONFORMANCE_RUN_ID", &default_run_id);

    let mut keys = BTreeMap::new();
    keys.insert(
        "default",
        env_or("KOSHA_CONFORMANCE_API_KEY", "sk-kosha-dev"),
    );
    keys.insert(
        "small",
        env_or("KOSHA_CONFORMANCE_SMALL_KEY", "sk-conformance-small"),
    );
    keys.insert(
        "limited",
        env_or("KOSHA_CONFORMANCE_LIMITED_KEY", "sk-conformance-limited"),
    );
    keys.insert("invalid", "sk-conformance-invalid".to_string());

    let big = "x".repeat(5000);
    let slug_re = Regex::new(r"[^a-z0-9]+").unwrap();
    let http = reqwest::Client::new();

    let cases_dir = conf_root().join("cases");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&cases_dir)
        .expect("read cases dir")
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("json"))
        .collect();
    files.sort();
    assert!(!files.is_empty(), "no conformance case files found");

    let mut cases = Vec::new();
    for file in files {
        let raw = std::fs::read_to_string(&file).expect("read case file");
        let parsed: Vec<ConfCase> =
            serde_json::from_str(&raw).unwrap_or_else(|e| panic!("{file:?}: {e}"));
        cases.extend(parsed);
    }

    for case in cases {
        let needs_proxy = !case.faults.is_empty()
            || case.steps.iter().any(|s| {
                s.expect.contains_key("attempts") || s.expect.contains_key("attempts_min")
            });
        if needs_proxy && conf_control.is_empty() {
            continue;
        }

        let key = format!("{CONF_LANG}-{run_id}-{}", case.id);
        let ns = format!(
            "conf-{CONF_LANG}-{run_id}-{}",
            slug_re.replace_all(&case.id, "-")
        );
        let tenant = if case.tenant.is_empty() {
            "default"
        } else {
            case.tenant.as_str()
        };
        let api_key = &keys[tenant];

        if !case.faults.is_empty() {
            control_call(
                &http,
                &conf_control,
                Method::POST,
                "/faults",
                Some(&json!({ "case": key, "rules": case.faults })),
            )
            .await;
        }

        let setup_client = build_client(&conf_url, api_key, None);
        for s in &case.setup {
            let (_, err) = run_op(&setup_client, s, &ns, &big, &format!("{key}#setup")).await;
            if let Some(e) = err {
                panic!("case {} setup {} failed: {e}", case.id, s.op);
            }
        }

        let mut failure: Option<String> = None;

        'steps: for (idx, step) in case.steps.iter().enumerate() {
            let tag = format!("{key}#{idx}");
            let want_val = substitute(&Value::Object(step.expect.clone()), &ns, &big);
            let want = want_val.as_object().unwrap();

            let step_client = build_client(&conf_url, api_key, step.client.as_ref());
            let started = Instant::now();
            let (res, err) = run_op(&step_client, step, &ns, &big, &tag).await;
            let elapsed = started.elapsed();

            if !want.contains_key("error") {
                if let Some(ref e) = err {
                    failure = Some(format!(
                        "case {} step {idx} ({}) failed unexpectedly: {e}",
                        case.id, step.op
                    ));
                    break 'steps;
                }
            }

            let mut matcher_names: Vec<&String> = want.keys().collect();
            matcher_names.sort();

            for name in matcher_names {
                let expected = &want[name];
                let check: std::result::Result<(), String> = match name.as_str() {
                    "ok" => Ok(()),
                    "ids" => {
                        let want_ids: Vec<String> = if let Some(gen) = expected
                            .as_object()
                            .and_then(|o| o.get("generate"))
                            .and_then(|g| g.as_object())
                        {
                            generate_docs(gen).into_iter().map(|d| d.id).collect()
                        } else {
                            serde_json::from_value(expected.clone()).unwrap()
                        };
                        if res.ids == want_ids {
                            Ok(())
                        } else {
                            Err(format!("got {:?}, want {:?}", res.ids, want_ids))
                        }
                    }
                    "ids_unordered" => {
                        let want_ids: Vec<String> =
                            serde_json::from_value(expected.clone()).unwrap();
                        if sorted(res.ids.clone()) == sorted(want_ids.clone()) {
                            Ok(())
                        } else {
                            Err(format!(
                                "got {:?}, want {:?}",
                                sorted(res.ids.clone()),
                                sorted(want_ids)
                            ))
                        }
                    }
                    "ids_include" => {
                        let want_ids: Vec<String> =
                            serde_json::from_value(expected.clone()).unwrap();
                        let missing: Vec<&String> =
                            want_ids.iter().filter(|id| !res.ids.contains(id)).collect();
                        if missing.is_empty() {
                            Ok(())
                        } else {
                            Err(format!("missing {:?} in {:?}", missing, res.ids))
                        }
                    }
                    "total_hits" => check_i64(res.total_hits, expected),
                    "count" => check_i64(res.count, expected),
                    "indexed" => check_i64(res.indexed, expected),
                    "batches" => check_i64(res.batches, expected),
                    "unique" => {
                        let mut seen = HashSet::new();
                        match res.ids.iter().find(|id| !seen.insert((*id).as_str())) {
                            None => Ok(()),
                            Some(dup) => Err(format!("duplicate id {dup:?}")),
                        }
                    }
                    "failed_ids" => {
                        let want_ids: Vec<String> =
                            serde_json::from_value(expected.clone()).unwrap();
                        if sorted(res.failed_ids.clone()) == sorted(want_ids.clone()) {
                            Ok(())
                        } else {
                            Err(format!(
                                "got {:?}, want {:?}",
                                sorted(res.failed_ids.clone()),
                                sorted(want_ids)
                            ))
                        }
                    }
                    "error" => check_error(expected, err.as_ref()),
                    "attempts" | "attempts_min" => {
                        let log = control_call(
                            &http,
                            &conf_control,
                            Method::GET,
                            &format!("/log?case={key}"),
                            None,
                        )
                        .await;
                        let n = log["requests"]
                            .as_array()
                            .map(|arr| {
                                arr.iter()
                                    .filter(|r| {
                                        r["step"]
                                            .as_str()
                                            .is_some_and(|st| format!("{key}#{st}") == tag)
                                    })
                                    .count() as i64
                            })
                            .unwrap_or(0);
                        let want_n = expected.as_i64().unwrap();
                        if name == "attempts" {
                            if n == want_n {
                                Ok(())
                            } else {
                                Err(format!("attempts got {n}, want {want_n}"))
                            }
                        } else if n >= want_n {
                            Ok(())
                        } else {
                            Err(format!("attempts {n} < {want_n}"))
                        }
                    }
                    "min_elapsed_ms" => {
                        let want_ms = expected.as_i64().unwrap();
                        let got_ms = elapsed.as_millis() as i64;
                        if got_ms >= want_ms {
                            Ok(())
                        } else {
                            Err(format!("elapsed {got_ms}ms < {want_ms}ms"))
                        }
                    }
                    "max_elapsed_ms" => {
                        let want_ms = expected.as_i64().unwrap();
                        let got_ms = elapsed.as_millis() as i64;
                        if got_ms <= want_ms {
                            Ok(())
                        } else {
                            Err(format!("elapsed {got_ms}ms > {want_ms}ms"))
                        }
                    }
                    other => Err(format!("unknown matcher {other:?}")),
                };

                if let Err(msg) = check {
                    failure = Some(format!(
                        "case {} step {idx} ({}) matcher {name}: {msg}",
                        case.id, step.op
                    ));
                    break 'steps;
                }
            }
        }

        // Always clean up faults and test namespace.
        if !case.faults.is_empty() {
            let _ = http
                .delete(format!(
                    "{}/faults?case={key}",
                    conf_control.trim_end_matches('/')
                ))
                .send()
                .await;
        }
        let cleanup_client = Kosha::builder()
            .base_url(&conf_url)
            .api_key(api_key)
            .retry_policy(RetryPolicy {
                max_attempts: 1,
                ..Default::default()
            })
            .build()
            .unwrap();
        let cleanup_step = ConfStep {
            op: "delete_namespace".to_string(),
            args: Value::Null,
            client: None,
            expect: Map::new(),
        };
        let _ = run_op(
            &cleanup_client,
            &cleanup_step,
            &ns,
            &big,
            &format!("{key}#cleanup"),
        )
        .await;

        if let Some(msg) = failure {
            panic!("{msg}");
        }
    }
}

fn check_i64(got: Option<i64>, expected: &Value) -> std::result::Result<(), String> {
    let want = expected.as_i64().unwrap();
    match got {
        Some(v) if v == want => Ok(()),
        Some(v) => Err(format!("got {v}, want {want}")),
        None => Err(format!("got none, want {want}")),
    }
}

fn check_error(expected: &Value, err: Option<&KoshaError>) -> std::result::Result<(), String> {
    let Some(err) = err else {
        return Err("expected an error, the call succeeded".to_string());
    };
    let w = expected.as_object().unwrap();
    if let Some(kind) = w.get("kind").and_then(|v| v.as_str()) {
        if err.kind() != kind {
            return Err(format!("error kind {} ({err})", err.kind()));
        }
    }
    let he = err.as_http();
    if let Some(status) = w.get("status").and_then(|v| v.as_u64()) {
        let got = he.map(|h| h.status_code as u64).unwrap_or(0);
        if got != status {
            return Err(format!("status {got}, want {status} ({err})"));
        }
    }
    if let Some(code) = w.get("code").and_then(|v| v.as_str()) {
        let got = he.map(|h| h.code.as_str()).unwrap_or("");
        if got != code {
            return Err(format!("code {got:?}, want {code:?} ({err})"));
        }
    }
    if let Some(retryable) = w.get("retryable").and_then(|v| v.as_bool()) {
        let got = he.map(|h| h.retryable).unwrap_or(false);
        if got != retryable {
            return Err(format!("retryable {got}, want {retryable} ({err})"));
        }
    }
    if let Some(has_rid) = w.get("has_request_id").and_then(|v| v.as_bool()) {
        let got = he.is_some_and(|h| !h.request_id.is_empty());
        if got != has_rid {
            return Err(format!("has_request_id {got}, want {has_rid} ({err})"));
        }
    }
    if let Some(ra_ms) = w.get("retry_after_ms").and_then(|v| v.as_i64()) {
        let got = he
            .and_then(|h| h.retry_after)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        if got != ra_ms {
            return Err(format!("retry_after_ms {got}, want {ra_ms} ({err})"));
        }
    }
    Ok(())
}
