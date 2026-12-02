//! Batched, bounded-concurrency bulk ingestion with duplicate-id ordering
//! (`clients/SDK.md`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tokio::sync::{watch, Mutex, Semaphore};
use tokio::task::JoinSet;

use crate::client::CallOptions;
use crate::errors::{BulkError, KoshaError, Result};
use crate::native::NativeNamespace;
use crate::types::Document;

/// `{"documents":[d1,d2,...]}`: 16 bytes of envelope minus 1 because each doc
/// counts its trailing comma.
const ENVELOPE_BYTES: usize = br#"{"documents":[]}"#.len() - 1;

const DEFAULT_MAX_DOCS_PER_BATCH: usize = 500;
const DEFAULT_MAX_BYTES_PER_BATCH: usize = 8 << 20;
const DEFAULT_CONCURRENCY: usize = 2;

/// Tunes [`NativeNamespace::bulk_index`] and [`crate::Namespace::bulk_upsert`].
#[derive(Debug, Clone)]
pub struct BulkOptions {
    /// Close a batch after this many documents (default: 500).
    pub max_docs_per_batch: usize,
    /// Close a batch before its serialized request body exceeds this many bytes (default: 8 MiB).
    /// A single larger document is sent alone.
    pub max_bytes_per_batch: usize,
    /// Maximum number of batches in flight concurrently (default: 2).
    pub concurrency: usize,
    /// When `true`, record failed batches in [`BulkResult::failures`] and keep going.
    /// When `false` (default), stop dispatching on the first failure and return [`KoshaError::Bulk`].
    pub continue_on_error: bool,
}

impl Default for BulkOptions {
    fn default() -> Self {
        Self {
            max_docs_per_batch: DEFAULT_MAX_DOCS_PER_BATCH,
            max_bytes_per_batch: DEFAULT_MAX_BYTES_PER_BATCH,
            concurrency: DEFAULT_CONCURRENCY,
            continue_on_error: false,
        }
    }
}

/// One failed batch inside a [`BulkResult`].
#[derive(Debug)]
pub struct BulkFailure {
    pub batch_index: usize,
    pub ids: Vec<String>,
    pub error: KoshaError,
}

/// Summary of a bulk upsert/index run.
#[derive(Debug, Default)]
pub struct BulkResult {
    pub indexed: i64,
    pub batches: usize,
    pub failures: Vec<BulkFailure>,
}

struct Inflight {
    id: u64,
    doc_ids: HashSet<String>,
    done_rx: watch::Receiver<bool>,
}

struct SharedState {
    result: BulkResult,
    stopped: bool,
    next_flight_id: u64,
    inflight: HashMap<u64, Inflight>,
}

struct PendingBatch {
    order: Vec<String>,
    docs: HashMap<String, Document>,
    sizes: HashMap<String, usize>,
    bytes: usize,
}

impl PendingBatch {
    fn new() -> Self {
        Self {
            order: Vec::new(),
            docs: HashMap::new(),
            sizes: HashMap::new(),
            bytes: 0,
        }
    }
}

impl NativeNamespace {
    /// Upserts a stream/iterator of wire documents in batches bounded by doc
    /// count, byte size, and concurrency, preserving duplicate-id ordering.
    /// Never flushes.
    pub async fn bulk_index<I>(
        &self,
        docs: I,
        opts: BulkOptions,
        call_opts: Option<CallOptions>,
    ) -> Result<BulkResult>
    where
        I: IntoIterator<Item = Document>,
    {
        let max_docs = if opts.max_docs_per_batch == 0 {
            DEFAULT_MAX_DOCS_PER_BATCH
        } else {
            opts.max_docs_per_batch
        };
        let max_bytes = if opts.max_bytes_per_batch == 0 {
            DEFAULT_MAX_BYTES_PER_BATCH
        } else {
            opts.max_bytes_per_batch
        };
        let concurrency = if opts.concurrency == 0 {
            DEFAULT_CONCURRENCY
        } else {
            opts.concurrency
        };
        let continue_on_error = opts.continue_on_error;

        let state = Arc::new(Mutex::new(SharedState {
            result: BulkResult::default(),
            stopped: false,
            next_flight_id: 0,
            inflight: HashMap::new(),
        }));
        let sem = Arc::new(Semaphore::new(concurrency));
        let mut tasks = JoinSet::new();
        let mut cur = PendingBatch::new();

        async fn dispatch(
            ns: &NativeNamespace,
            cur: &mut PendingBatch,
            state: &Arc<Mutex<SharedState>>,
            sem: &Arc<Semaphore>,
            tasks: &mut JoinSet<()>,
            continue_on_error: bool,
            call_opts: &Option<CallOptions>,
        ) {
            let batch = std::mem::replace(cur, PendingBatch::new());
            if batch.order.is_empty() {
                return;
            }
            let Ok(permit) = Arc::clone(sem).acquire_owned().await else {
                return;
            };
            let (batch_index, flight_id, done_tx) = {
                let mut st = state.lock().await;
                if st.stopped {
                    drop(permit);
                    return;
                }
                let idx = st.result.batches;
                st.result.batches += 1;
                let fid = st.next_flight_id;
                st.next_flight_id += 1;
                let (tx, rx) = watch::channel(false);
                let doc_ids: HashSet<String> = batch.order.iter().cloned().collect();
                st.inflight.insert(
                    fid,
                    Inflight {
                        id: fid,
                        doc_ids,
                        done_rx: rx,
                    },
                );
                (idx, fid, tx)
            };

            let mut list = Vec::with_capacity(batch.order.len());
            let mut docs_map = batch.docs;
            for id in &batch.order {
                if let Some(d) = docs_map.remove(id) {
                    list.push(d);
                }
            }
            let ids = batch.order;
            let ns_clone = ns.clone();
            let state_clone = Arc::clone(state);
            let call_opts_clone = call_opts.clone();

            tasks.spawn(async move {
                let count = list.len() as i64;
                let res = ns_clone.upsert(list, call_opts_clone.as_ref()).await;
                {
                    let mut st = state_clone.lock().await;
                    match res {
                        Ok(r) => {
                            st.result.indexed += r.indexed_count.unwrap_or(count);
                        }
                        Err(err) => {
                            st.result.failures.push(BulkFailure {
                                batch_index,
                                ids,
                                error: err,
                            });
                            if !continue_on_error {
                                st.stopped = true;
                            }
                        }
                    }
                    st.inflight.remove(&flight_id);
                }
                let _ = done_tx.send(true);
                drop(permit);
            });
        }

        for doc in docs {
            if state.lock().await.stopped {
                break;
            }
            let raw = serde_json::to_vec(&doc)
                .map_err(|e| KoshaError::config(format!("encoding document {:?}: {e}", doc.id)))?;
            let size = raw.len() + 1;

            if let Some(&old) = cur.sizes.get(&doc.id) {
                if ENVELOPE_BYTES + cur.bytes - old + size <= max_bytes {
                    cur.bytes = cur.bytes - old + size;
                    cur.sizes.insert(doc.id.clone(), size);
                    cur.docs.insert(doc.id.clone(), doc);
                    continue;
                }
                // Replacement no longer fits in the current batch: drop earlier
                // unsent occurrence (later one wins) and place it like a new id.
                cur.order.retain(|id| id != &doc.id);
                cur.docs.remove(&doc.id);
                cur.sizes.remove(&doc.id);
                cur.bytes -= old;
            }

            if !cur.order.is_empty()
                && (cur.order.len() >= max_docs || ENVELOPE_BYTES + cur.bytes + size > max_bytes)
            {
                dispatch(
                    self,
                    &mut cur,
                    &state,
                    &sem,
                    &mut tasks,
                    continue_on_error,
                    &call_opts,
                )
                .await;
            }

            // If this id is currently in flight in an earlier batch, flush current
            // pending batch and wait for the in-flight batch(es) to finish so the
            // later write always wins.
            let blockers: Vec<watch::Receiver<bool>> = {
                let st = state.lock().await;
                st.inflight
                    .values()
                    .filter(|f| f.doc_ids.contains(&doc.id))
                    .map(|f| {
                        let _ = f.id;
                        f.done_rx.clone()
                    })
                    .collect()
            };
            if !blockers.is_empty() {
                dispatch(
                    self,
                    &mut cur,
                    &state,
                    &sem,
                    &mut tasks,
                    continue_on_error,
                    &call_opts,
                )
                .await;
                for mut rx in blockers {
                    let _ = rx.wait_for(|&done| done).await;
                }
                if state.lock().await.stopped {
                    break;
                }
            }

            cur.order.push(doc.id.clone());
            cur.sizes.insert(doc.id.clone(), size);
            cur.docs.insert(doc.id.clone(), doc);
            cur.bytes += size;
        }

        if !state.lock().await.stopped {
            dispatch(
                self,
                &mut cur,
                &state,
                &sem,
                &mut tasks,
                continue_on_error,
                &call_opts,
            )
            .await;
        }

        while tasks.join_next().await.is_some() {}

        let mut st = state.lock().await;
        st.result.failures.sort_by_key(|f| f.batch_index);
        let result = std::mem::take(&mut st.result);
        if !result.failures.is_empty() && !continue_on_error {
            return Err(KoshaError::Bulk(Box::new(BulkError { result })));
        }
        Ok(result)
    }
}
