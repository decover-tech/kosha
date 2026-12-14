//! A write to a sharded namespace that one shard's backlog refuses is
//! refused as a whole, before any shard applies its part. Before, every
//! shard checked only its own backlog: the shards that were not behind
//! applied their part, and the client got a 429 that says "not applied"
//! (W1R8 staging: ~7/8 of each refused batch landed).

use super::*;
use kosha_core::sharding::{shard_for_document, shard_namespace};
use kosha_core::{Document, DocumentId, Field};
use std::sync::mpsc;

const SHARDS: u32 = 8;
const HOT: u32 = 3;
const BOUND: Duration = Duration::from_millis(300);

fn doc(id: &str, text: &str) -> Document {
    Document {
        id: DocumentId(id.into()),
        fields: vec![Field::text("text", text)],
    }
}

fn batch_ids(prefix: &str) -> Vec<String> {
    (0..80).map(|i| format!("{prefix}{i:09}")).collect()
}

/// Ids of `ids` live on each shard.
fn landed(state: &AppState, root: &NamespaceId, ids: &[String]) -> Vec<usize> {
    (0..SHARDS)
        .map(|s| {
            let mine: Vec<DocumentId> = ids
                .iter()
                .filter(|id| shard_for_document(id, SHARDS) == s)
                .map(|id| DocumentId(id.clone()))
                .collect();
            state
                .indexer
                .existing_ids(&shard_namespace(root, s), &mine)
                .unwrap()
                .len()
        })
        .collect()
}

fn on_hot(ids: &[String]) -> usize {
    ids.iter()
        .filter(|id| shard_for_document(id, SHARDS) == HOT)
        .count()
}

fn status_and_body(response: &str) -> (u16, serde_json::Value) {
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(body).unwrap())
}

fn assert_publication_backlog(response: &str) {
    let (status, body) = status_and_body(response);
    assert_eq!(status, 429, "{response}");
    assert_eq!(body["details"]["reason"], "publication_backlog", "{body}");
    assert_eq!(body["retryable"], true, "{body}");
}

/// An 8-shard namespace `dev/big` whose shard [`HOT`] is past the
/// publication lag bound: its publication is held (as a slow S3 upload pass
/// holds it) and it already refuses writes of its own.
struct Lagging {
    state: Arc<AppState>,
    root: NamespaceId,
    hot: NamespaceId,
    seeds: Vec<String>,
    release: mpsc::Sender<()>,
    publisher: std::thread::JoinHandle<Result<(), KoshaError>>,
}

impl Lagging {
    fn new(configure: impl FnOnce(&mut AppState)) -> Self {
        let mut state = crate::tests::test_state();
        state.publication_lag = publish_lag::PublicationLag::new(Some(BOUND));
        configure(&mut state);
        let state = Arc::new(state);
        state.spawn_flush_workers();
        let created = handle_create_namespace(br#"{"namespace":"big"}"#, "dev", &state);
        assert!(created.starts_with("HTTP/1.1 20"), "{created}");
        let sharded = handle_put_shards_with_ns("big", "dev", br#"{"shards":8}"#, &state);
        assert!(sharded.starts_with("HTTP/1.1 200"), "{sharded}");
        let root = NamespaceId(tenant_namespace("dev", "big"));

        // One published document per shard: the lag check needs a
        // published version.
        let mut seeds = Vec::new();
        let mut covered = std::collections::HashSet::new();
        for i in 0.. {
            let id = format!("seed{i}");
            if covered.insert(shard_for_document(&id, SHARDS)) {
                seeds.push(id);
            }
            if covered.len() == SHARDS as usize {
                break;
            }
        }
        let docs = seeds.iter().map(|id| doc(id, "seed")).collect();
        index_documents_direct(root.clone(), docs, None, false, false, &state).unwrap();
        for s in 0..SHARDS {
            let shard = shard_namespace(&root, s);
            state.indexer.flush_namespace(&shard).unwrap();
            state.publish_namespace(&shard).unwrap();
        }

        let hot = shard_namespace(&root, HOT);
        let hot_seed = seeds
            .iter()
            .find(|id| shard_for_document(id, SHARDS) == HOT)
            .unwrap()
            .clone();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let publisher = {
            let (state, hot) = (Arc::clone(&state), hot.clone());
            std::thread::spawn(move || {
                state.publish_namespace_with(&hot, |_| {
                    let _ = entered_tx.send(());
                    let _ = release_rx.recv();
                    Ok(())
                })
            })
        };
        entered_rx.recv().unwrap();
        let start = Instant::now();
        loop {
            assert!(
                start.elapsed() < BOUND * 10,
                "shard {HOT} never fell behind"
            );
            let text = format!("v{:?}", start.elapsed());
            if index_into(&state, &hot, vec![doc(&hot_seed, &text)]).is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        Self {
            state,
            root,
            hot,
            seeds,
            release,
            publisher,
        }
    }

    /// Let the held publication finish and wait until the shard caught up.
    fn catch_up(self) -> Arc<AppState> {
        self.release.send(()).unwrap();
        self.publisher.join().unwrap().unwrap();
        let start = Instant::now();
        while self.state.write_backlogged(&self.hot) {
            assert!(start.elapsed() < Duration::from_secs(10), "never caught up");
            std::thread::sleep(Duration::from_millis(10));
        }
        self.state
    }
}

/// The W1R8 repro: an 80-id batch over all 8 shards, one of them behind.
/// It is refused with the same 429 as before, and now none of it landed;
/// the identical retry after catch-up writes all 80.
#[test]
fn a_sharded_batch_touching_a_lagging_shard_is_refused_whole() {
    let lagging = Lagging::new(|_| {});
    let (state, root) = (Arc::clone(&lagging.state), lagging.root.clone());
    let ids = batch_ids("d");
    assert!(on_hot(&ids) > 0);
    let batch: Vec<Document> = ids.iter().map(|id| doc(id, "payload")).collect();
    let refused = index_documents_direct(root.clone(), batch.clone(), None, false, false, &state)
        .expect_err("the batch touches the lagging shard");
    assert_publication_backlog(&refused);
    assert_eq!(landed(&state, &root, &ids), vec![0; SHARDS as usize]);

    // `replace` goes through the same fan-out.
    let body = serde_json::json!({
        "namespace": root.0,
        "documents": [{"id": ids[0], "fields": [{"name": "text", "value": "x", "field_type": "Text"}]}],
    });
    let one_on_hot = ids
        .iter()
        .find(|id| shard_for_document(id, SHARDS) == HOT)
        .unwrap();
    let mut body = body;
    body["documents"][0]["id"] = one_on_hot.clone().into();
    let replaced = handle_replace(&serde_json::to_vec(&body).unwrap(), &state);
    assert_publication_backlog(&replaced);

    let state = lagging.catch_up();
    let written = index_documents_direct(root.clone(), batch, None, false, false, &state).unwrap();
    assert_eq!(written.indexed_count, ids.len());
    assert_eq!(landed(&state, &root, &ids).iter().sum::<usize>(), ids.len());
}

/// A batch that does not touch the lagging shard is not held up by it,
/// nor one that asked for no backpressure.
#[test]
fn a_sharded_batch_missing_the_lagging_shard_is_written() {
    let lagging = Lagging::new(|_| {});
    let (state, root) = (Arc::clone(&lagging.state), lagging.root.clone());
    let ids: Vec<String> = batch_ids("e")
        .into_iter()
        .filter(|id| shard_for_document(id, SHARDS) != HOT)
        .collect();
    let batch = ids.iter().map(|id| doc(id, "payload")).collect();
    let written = index_documents_direct(root.clone(), batch, None, false, false, &state).unwrap();
    assert_eq!(written.indexed_count, ids.len());

    // `disable_backpressure` skips the pre-check as it skips each shard's.
    let ids = batch_ids("s");
    let batch = ids.iter().map(|id| doc(id, "payload")).collect();
    let written = index_documents_direct(root.clone(), batch, None, true, false, &state).unwrap();
    assert_eq!(written.indexed_count, ids.len());
    drop(lagging.catch_up());
}

/// A `not_exists` conditional write (also `_bulk` `create`) fans out per
/// shard on its own path: refused whole too.
#[test]
fn a_sharded_conditional_write_touching_a_lagging_shard_is_refused_whole() {
    let lagging = Lagging::new(|_| {});
    let (state, root) = (Arc::clone(&lagging.state), lagging.root.clone());
    let ids = batch_ids("c");
    let batch = ids.iter().map(|id| doc(id, "payload")).collect();
    let condition = kosha_core::WriteCondition {
        field: None,
        op: None,
        reference: None,
        not_exists: true,
    };
    let refused =
        index_documents_direct(root.clone(), batch, Some(condition), false, false, &state)
            .expect_err("the batch touches the lagging shard");
    assert_publication_backlog(&refused);
    assert_eq!(landed(&state, &root, &ids), vec![0; SHARDS as usize]);
    drop(lagging.catch_up());
}

/// The native update (`doc_as_upsert` here) fans out per shard on its own
/// path: refused whole too.
#[test]
fn a_sharded_update_touching_a_lagging_shard_is_refused_whole() {
    let lagging = Lagging::new(|_| {});
    let (state, root) = (Arc::clone(&lagging.state), lagging.root.clone());
    let ids = batch_ids("u");
    let body = serde_json::json!({"ids": ids, "doc": {"text": "x"}, "doc_as_upsert": true});
    let refused =
        scripted_update::handle_update_with_ns("big", "dev", body.to_string().as_bytes(), &state);
    assert_publication_backlog(&refused);
    assert_eq!(landed(&state, &root, &ids), vec![0; SHARDS as usize]);
    drop(lagging.catch_up());
}

/// `_update_by_query` fans its matches out per shard: refused before any
/// shard updates a document.
#[test]
fn a_sharded_update_by_query_touching_a_lagging_shard_is_refused_whole() {
    let lagging = Lagging::new(|_| {});
    let (state, root) = (Arc::clone(&lagging.state), lagging.root.clone());
    let body: serde_json::Map<String, serde_json::Value> = serde_json::from_value(
        serde_json::json!({"query": {"match_all": {}}, "script": {"source": "ctx._source.tag = 'x'"}}),
    )
    .unwrap();
    let refused =
        opensearch_byquery::update_by_query("big", &body, &serde_json::Map::new(), "dev", &state)
            .expect_err("a shard is lagging");
    assert_eq!(refused.status, 429, "{refused:?}");
    for seed in &lagging.seeds {
        let shard = shard_namespace(&root, shard_for_document(seed, SHARDS));
        let fields = state
            .indexer
            .latest_fields_for(&shard, &[DocumentId(seed.clone())], None)
            .unwrap();
        let fields = &fields[&DocumentId(seed.clone())];
        assert!(
            fields.iter().all(|f| f.name != "tag"),
            "{seed} was updated: {fields:?}"
        );
    }
    drop(lagging.catch_up());
}

fn indexed_total(state: &AppState) -> f64 {
    let response = handle_metrics(state, &HashMap::new());
    let (_, body) = response.split_once("\r\n\r\n").unwrap();
    let samples = metrics::tests::parse_exposition(body).unwrap();
    metrics::tests::value(&samples, "kosha_index_documents_total", &[]).unwrap_or(0.0)
}

/// A shard the root cannot check locally (here: write forwarding on and
/// writer leases off, so its owner is only known by asking the control
/// store, as for a shard another pod may own) is left to its own
/// check, and the write can still fail on it after the other shards
/// applied. `_bulk` then answers each item from its own shard, as
/// OpenSearch does: the applied items 201, the refused ones 429. The
/// native route answers the write as a whole (unchanged) and counts the
/// documents that were applied.
#[test]
fn bulk_items_report_their_own_shard_when_a_write_partly_applies() {
    let store = Arc::new(kosha_control::usage::MemoryUsageStore::default());
    let lagging = Lagging::new(|state| {
        state.usage = Some(usage::UsageMeter::new(
            store.clone(),
            usage::UsageConfig::under(&state.data_dir),
        ));
        state.shard_forward = shard_forward::ShardForwarder::enabled_for_test();
        state.writer_leases = writer_lease::WriterLeases::new(
            false,
            Duration::from_secs(30),
            writer_lease::LeaseBackend::ControlStore,
        );
    });
    let (state, root) = (Arc::clone(&lagging.state), lagging.root.clone());
    assert!(!shard_forward::surely_local(&state, &lagging.hot));
    let written = || {
        state.usage.as_ref().unwrap().flush().unwrap();
        kosha_control::usage::usage_summary(&*store, Some("dev"), 0, u64::MAX)
            .unwrap()
            .iter()
            .fold((0, 0), |(b, d), u| {
                (b + u.bytes_written, d + u.documents_written)
            })
    };
    // Every batch id has the same length: one document's metered bytes.
    let doc_bytes = usage::documents_logical_bytes(&[doc("x000000000", "payload")]);
    let ids = batch_ids("b");
    let metered = written();
    let body: String = ids
        .iter()
        .map(|id| format!("{{\"index\":{{\"_id\":\"{id}\"}}}}\n{{\"text\":\"payload\"}}\n"))
        .collect();
    let (status, response) = bulk(
        "big",
        body.as_bytes(),
        &serde_json::Map::new(),
        "dev",
        &state,
    )
    .unwrap();
    assert_eq!(status, 200);
    assert_eq!(response["errors"], true);
    let items = response["items"].as_array().unwrap();
    assert_eq!(items.len(), ids.len());
    for (id, item) in ids.iter().zip(items) {
        let item = &item["index"];
        assert_eq!(item["_id"], id.as_str());
        if shard_for_document(id, SHARDS) == HOT {
            assert_eq!(item["status"], 429, "{item}");
            assert!(item["error"].is_object(), "{item}");
        } else {
            assert_eq!(item["status"], 201, "{item}");
            assert_eq!(item["result"], "created", "{item}");
        }
    }
    let mut want = vec![0; SHARDS as usize];
    for id in &ids {
        want[shard_for_document(id, SHARDS) as usize] += 1;
    }
    want[HOT as usize] = 0;
    assert_eq!(landed(&state, &root, &ids), want);
    // Only the applied documents are metered, bytes included.
    let applied = (ids.len() - on_hot(&ids)) as u64;
    let after = written();
    assert_eq!(
        (after.0 - metered.0, after.1 - metered.1),
        (applied * doc_bytes, applied)
    );

    // `create` runs (a `not_exists` conditional write) the same, and an
    // item whose document exists is the usual 409.
    let ids = batch_ids("k");
    let seed = lagging
        .seeds
        .iter()
        .find(|id| shard_for_document(id, SHARDS) != HOT)
        .unwrap();
    let body: String = ids
        .iter()
        .chain([seed])
        .map(|id| format!("{{\"create\":{{\"_id\":\"{id}\"}}}}\n{{\"text\":\"payload\"}}\n"))
        .collect();
    let (_, response) = bulk(
        "big",
        body.as_bytes(),
        &serde_json::Map::new(),
        "dev",
        &state,
    )
    .unwrap();
    assert_eq!(response["errors"], true);
    let items = response["items"].as_array().unwrap();
    for (id, item) in ids.iter().chain([seed]).zip(items) {
        let item = &item["create"];
        let want = match shard_for_document(id, SHARDS) {
            HOT => 429,
            _ if id == seed => 409,
            _ => 201,
        };
        assert_eq!(item["status"], want, "{id}: {item}");
    }
    assert_eq!(
        landed(&state, &root, &ids).iter().sum::<usize>(),
        ids.len() - on_hot(&ids)
    );

    // The native route: one answer for the write (the 429), and only the
    // applied documents counted.
    let ids = batch_ids("n");
    let before = indexed_total(&state);
    let metered = written();
    let batch: Vec<Document> = ids.iter().map(|id| doc(id, "payload")).collect();
    let applied_docs: Vec<&Document> = batch
        .iter()
        .filter(|d| shard_for_document(&d.id.0, SHARDS) != HOT)
        .collect();
    let applied_bytes = usage::documents_logical_bytes(applied_docs.iter().copied());
    let refused = index_documents_direct(root.clone(), batch, None, false, false, &state)
        .expect_err("the lagging shard refuses its part");
    let (status, _) = status_and_body(&refused);
    assert_eq!(status, 429, "{refused}");
    let applied = ids.len() - on_hot(&ids);
    assert_eq!(landed(&state, &root, &ids).iter().sum::<usize>(), applied);
    assert_eq!(indexed_total(&state) - before, applied as f64);
    let after = written();
    assert_eq!(
        (after.0 - metered.0, after.1 - metered.1),
        (applied_bytes, applied as u64)
    );
    drop(lagging.catch_up());
}

/// Asking whether a namespace is backlogged records nothing: the gap's age
/// still starts at the first real check, so the pre-check of every shard
/// does not make a shard refuse sooner than it would have.
#[test]
fn the_backlog_pre_check_does_not_start_the_lag_clock() {
    let mut state = crate::tests::test_state();
    state.publication_lag = publish_lag::PublicationLag::new(Some(BOUND));
    let ns = NamespaceId("solo".into());
    index_into(&state, &ns, vec![doc("a", "one")]).unwrap();
    state.indexer.flush_namespace(&ns).unwrap();
    state.publish_namespace(&ns).unwrap();
    index_into(&state, &ns, vec![doc("b", "two")]).unwrap();
    state.indexer.flush_namespace(&ns).unwrap();
    assert!(state.publication_behind(&ns));
    assert!(!state.write_backlogged(&ns));
    std::thread::sleep(BOUND + Duration::from_millis(50));
    assert!(!state.write_backlogged(&ns));
    assert_eq!(
        state.publication_lag.observe(&ns, true, Instant::now()),
        Some(Duration::ZERO),
        "a pre-check recorded the gap"
    );
}

/// The pre-check takes the shard's write path in main's order: a shard this
/// pod may not write is answered as such (not 429), before anything is
/// written, and no publication is queued for it.
#[test]
fn a_lagging_shard_this_pod_may_not_write_is_answered_as_such() {
    let lagging = Lagging::new(|_| {});
    let (state, root) = (Arc::clone(&lagging.state), lagging.root.clone());
    state.writer_leases.release(&lagging.hot, &state.controller);
    state
        .controller
        .lock()
        .unwrap()
        .acquire_writer_lease(&lagging.hot, "other-ingest-pod", Duration::from_secs(30))
        .unwrap()
        .expect("another holder takes the lagging shard's lease");
    assert!(shard_forward::surely_local(&state, &lagging.hot));
    let ids = batch_ids("f");
    let batch = ids.iter().map(|id| doc(id, "payload")).collect();
    let refused = index_documents_direct(root.clone(), batch, None, false, false, &state)
        .expect_err("this pod may not write the lagging shard");
    let (status, body) = status_and_body(&refused);
    assert_ne!(status, 429, "{refused}");
    assert_ne!(body["details"]["reason"], "publication_backlog", "{body}");
    assert_eq!(landed(&state, &root, &ids), vec![0; SHARDS as usize]);
}

/// `_bulk` on `index`, its response parsed.
fn bulk(
    index: &str,
    body: &[u8],
    params: &serde_json::Map<String, serde_json::Value>,
    tenant: &str,
    state: &AppState,
) -> Result<(u16, serde_json::Value), opensearch_routes::OsError> {
    let (status, response) = opensearch_docs::bulk_raw(index, body, params, tenant, state)?;
    Ok((status, serde_json::from_str(&response).unwrap()))
}
