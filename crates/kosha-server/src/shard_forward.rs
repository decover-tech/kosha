//! Cross-pod shard write, conditional-write, `/exists`, delete, and flush
//! forwarding (sharding v2 P2-3).
//!
//! When `KOSHA_WRITE_FORWARDING=on`, a pod that receives a sharded request
//! routes each shard slice to the pod that currently owns that shard's writer
//! lease (`holder_address` in `kosha.writer_leases`, or rendezvous owner from
//! `kosha.ingest_members` before a lease exists).
//!
//! Forwarded requests hit `POST /internal/v1/shard-write` with
//! `x-kosha-shard-hop: 1` (single-hop guard). If the peer does not hold the
//! shard's lease, it answers `409 Conflict` with `{"code":"not_leaseholder",
//! "holder_address":...}` and the caller refreshes and retries up to 3 times;
//! `409 not_leaseholder` never reaches external clients.

use std::collections::HashMap;
use std::time::Duration;

use kosha_core::{
    Document, DocumentId, FilterClause, KoshaError, NamespaceId, VersionedDeleteItem,
    WriteCondition, WriteItemResult,
};

use crate::{
    api_error, apply_condition_in, check_document_write, check_embedded_dims,
    conditional_write_mutex, delete_ids_in, delete_in, delete_versioned_in, embed_documents,
    existing_ids_in, flush_and_publish_local, index_into_with, json_ok, placement,
    read_only_rejection, replace_into, usage, ApiError, AppState, ErrorCode, WriteFailure,
    WriteMode,
};

/// Single-hop guard header placed on forwarded shard requests.
pub(crate) const SHARD_HOP_HEADER: &str = "x-kosha-shard-hop";

/// Maximum attempts to follow leaseholder changes on `409 not_leaseholder`.
const MAX_FORWARD_ATTEMPTS: usize = 3;

/// Parse `KOSHA_WRITE_FORWARDING` (default `off`).
pub(crate) fn enabled_from(raw: Option<&str>) -> Result<bool, String> {
    match raw.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
        None | Some("" | "off" | "disabled" | "false" | "0") => Ok(false),
        Some("on" | "enabled" | "true" | "1") => Ok(true),
        Some(other) => Err(format!(
            "invalid KOSHA_WRITE_FORWARDING={other:?}; expected 'on' or 'off'"
        )),
    }
}

/// Configuration and HTTP client for cross-pod shard forwarding.
pub(crate) struct ShardForwarder {
    pub(crate) enabled: bool,
    pub(crate) http: Option<reqwest::blocking::Client>,
}

impl ShardForwarder {
    pub(crate) fn from_env() -> Result<Self, String> {
        let enabled = enabled_from(std::env::var("KOSHA_WRITE_FORWARDING").ok().as_deref())?;
        let http = enabled.then(|| {
            crate::internal_tls::global()
                .client_builder()
                .timeout(Duration::from_secs(
                    std::env::var("KOSHA_INGEST_PROXY_TIMEOUT_SECS")
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .filter(|n| *n > 0)
                        .unwrap_or(300),
                ))
                .build()
                .expect("failed to build shard-forwarding HTTP client")
        });
        Ok(Self { enabled, http })
    }

    #[cfg(test)]
    pub(crate) fn enabled_for_test() -> Self {
        Self {
            enabled: true,
            http: Some(
                reqwest::blocking::Client::builder()
                    .timeout(Duration::from_secs(10))
                    .build()
                    .expect("failed to build test shard-forwarding HTTP client"),
            ),
        }
    }
}

/// Internal pod-to-pod request payload for `POST /internal/v1/shard-write`.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(crate) enum InternalShardRequest {
    Write {
        root: NamespaceId,
        shard: NamespaceId,
        documents: Vec<Document>,
        replace: bool,
        skip_backpressure: bool,
        replay_safe: bool,
        #[serde(default)]
        condition: Option<WriteCondition>,
        #[serde(default)]
        if_exists: bool,
        #[serde(default)]
        remove_fields: Vec<Vec<String>>,
    },
    Exists {
        shard: NamespaceId,
        ids: Vec<String>,
    },
    Delete {
        root: NamespaceId,
        shard: NamespaceId,
        filter: FilterClause,
    },
    DeleteByIds {
        root: NamespaceId,
        shard: NamespaceId,
        ids: Vec<DocumentId>,
    },
    VersionedDelete {
        root: NamespaceId,
        shard: NamespaceId,
        condition: WriteCondition,
        items: Vec<VersionedDeleteItem>,
    },
    Flush {
        shard: NamespaceId,
        wait: bool,
    },
}

impl InternalShardRequest {
    fn shard(&self) -> &NamespaceId {
        match self {
            Self::Write { shard, .. }
            | Self::Exists { shard, .. }
            | Self::Delete { shard, .. }
            | Self::DeleteByIds { shard, .. }
            | Self::VersionedDelete { shard, .. }
            | Self::Flush { shard, .. } => shard,
        }
    }

    /// For a request that changes the shard, whether replaying it after it
    /// took effect is harmless ([`WriteMode::replay_safe`]); `None` for a
    /// read.
    fn replay_safe(&self) -> Option<bool> {
        match self {
            Self::Write { replay_safe, .. } => Some(*replay_safe),
            Self::Delete { .. }
            | Self::DeleteByIds { .. }
            | Self::VersionedDelete { .. }
            | Self::Flush { .. } => Some(true),
            Self::Exists { .. } => None,
        }
    }
}

/// The 503 for a forwarded request whose peer did not answer. Once the
/// request may have reached the peer (anything but a failed connect), a
/// write may have been applied there: `outcome: "unknown"`, retryable only
/// when replaying it is harmless, like a write forwarded to the ingest pod.
fn forward_failed(req: &InternalShardRequest, message: String, maybe_reached: bool) -> String {
    let error = ApiError::new(ErrorCode::Unavailable, message);
    match req.replay_safe() {
        Some(replay_safe) if maybe_reached => {
            let error = error.detail("outcome", "unknown");
            if replay_safe {
                error.into_raw()
            } else {
                error.not_retryable().into_raw()
            }
        }
        _ => error.into_raw(),
    }
}

/// Internal pod-to-pod response payload from `POST /internal/v1/shard-write`.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(crate) enum InternalShardResponse {
    Write {
        written: usize,
        #[serde(default)]
        results: Option<Vec<WriteItemResult>>,
    },
    Exists {
        existing: Vec<String>,
    },
    Delete {
        deleted: usize,
        bytes: u64,
    },
    VersionedDelete {
        deleted: usize,
        bytes: u64,
        results: Vec<WriteItemResult>,
    },
    Flush {
        published: bool,
    },
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct NotLeaseholderBody {
    code: String,
    #[serde(default)]
    holder_address: Option<String>,
    #[serde(default)]
    shard: Option<String>,
}

/// Outcome of attempting to forward a shard operation to a peer pod.
pub(crate) enum ForwardOutcome<T> {
    /// No remote owner (this pod owns or may claim the shard): execute locally.
    Local,
    /// Forwarded to a peer pod and answered with `Ok(response)` or a ready-to-send
    /// HTTP error response string.
    Forwarded(Result<T, String>),
}

fn same_address(a: &str, b: Option<&str>) -> bool {
    let Some(b) = b else {
        return false;
    };
    a.trim_end_matches('/') == b.trim_end_matches('/')
}

/// Whether this pod writes `shard` itself, known without a control-store
/// call: forwarding is off, `shard` is not a shard, or this pod holds its
/// live writer lease. `false` can still mean local
/// ([`resolve_peer_address`] decides); used only to skip a local check
/// that would read another pod's shard from this pod's state.
pub(crate) fn surely_local(state: &AppState, shard: &NamespaceId) -> bool {
    !state.shard_forward.enabled
        || !placement::is_managed_shard(shard)
        || (state.writer_leases.enabled() && state.writer_leases.holds_live(shard))
}

/// Resolve the remote pod base URL that owns `shard`, or `None` if this pod
/// should handle `shard` locally.
pub(crate) fn resolve_peer_address(state: &AppState, shard: &NamespaceId) -> Option<String> {
    if !state.shard_forward.enabled || !placement::is_managed_shard(shard) {
        return None;
    }
    if state.writer_leases.enabled() && state.writer_leases.holds_live(shard) {
        return None;
    }
    let self_addr = state.writer_leases.holder_address();
    if let Ok(Some(info)) = state.writer_leases.lease_info(shard, &state.controller) {
        if info.holder == state.writer_leases.holder() {
            return None;
        }
        if let Some(addr) = info.holder_address {
            let trimmed = addr.trim().trim_end_matches('/').to_string();
            if !trimmed.is_empty() && !same_address(&trimmed, self_addr) {
                return Some(trimmed);
            }
        }
    }
    if state.placement.is_rendezvous() {
        if let Ok(members) = state.writer_leases.list_live_members(&state.controller) {
            if let Some(owner) = placement::rendezvous_owner(&shard.0, &members) {
                let is_self = state
                    .placement
                    .member
                    .as_ref()
                    .is_some_and(|m| m.member_id == owner.member_id)
                    || same_address(&owner.address, self_addr);
                if !is_self {
                    let trimmed = owner.address.trim().trim_end_matches('/').to_string();
                    if !trimmed.is_empty() {
                        return Some(trimmed);
                    }
                }
            }
        }
    }
    None
}

/// Forward `req` to `shard`'s current leaseholder, retrying up to
/// [`MAX_FORWARD_ATTEMPTS`] times when a peer answers `409 not_leaseholder`.
fn forward_request(
    state: &AppState,
    req: &InternalShardRequest,
) -> ForwardOutcome<InternalShardResponse> {
    let shard = req.shard();
    let Some(mut peer) = resolve_peer_address(state, shard) else {
        return ForwardOutcome::Local;
    };
    let Some(client) = state.shard_forward.http.as_ref() else {
        return ForwardOutcome::Local;
    };
    let self_addr = state.writer_leases.holder_address();

    for attempt in 0..MAX_FORWARD_ATTEMPTS {
        let url = format!("{}/internal/v1/shard-write", peer.trim_end_matches('/'));
        let mut builder = client.post(&url).header(SHARD_HOP_HEADER, "1").json(req);
        if let Some(key) = state.internal_service_key.as_deref() {
            builder = builder.header("authorization", format!("Bearer {key}"));
        }
        let response = match builder.send() {
            Ok(resp) => resp,
            Err(e) => {
                return ForwardOutcome::Forwarded(Err(forward_failed(
                    req,
                    format!("shard peer ({peer}) unreachable: {e}"),
                    !e.is_connect(),
                )));
            }
        };
        let status = response.status();
        let body = match response.text() {
            Ok(b) => b,
            Err(e) => {
                // The peer answered: an error status it sent applied
                // nothing, a success did.
                return ForwardOutcome::Forwarded(Err(forward_failed(
                    req,
                    format!("reading shard peer ({peer}) answer: {e}"),
                    status.is_success(),
                )));
            }
        };
        if status.is_success() {
            return match serde_json::from_str::<InternalShardResponse>(&body) {
                Ok(parsed) => ForwardOutcome::Forwarded(Ok(parsed)),
                Err(e) => ForwardOutcome::Forwarded(Err(api_error(
                    ErrorCode::Internal,
                    &format!("malformed response from shard peer ({peer}): {e}"),
                ))),
            };
        }
        if status.as_u16() == 409 {
            if let Ok(conflict) = serde_json::from_str::<NotLeaseholderBody>(&body) {
                if conflict.code == "not_leaseholder" {
                    let hint = conflict
                        .holder_address
                        .map(|a| a.trim().trim_end_matches('/').to_string())
                        .filter(|a| !a.is_empty());
                    if let Some(ref addr) = hint {
                        if same_address(addr, self_addr) {
                            return ForwardOutcome::Local;
                        }
                    }
                    let next = hint.or_else(|| resolve_peer_address(state, shard));
                    match next {
                        None => return ForwardOutcome::Local,
                        Some(next_peer) if attempt + 1 < MAX_FORWARD_ATTEMPTS => {
                            peer = next_peer;
                            continue;
                        }
                        Some(_) => {
                            return ForwardOutcome::Forwarded(Err(api_error(
                                ErrorCode::Unavailable,
                                &format!(
                                    "shard '{}' leaseholder changed repeatedly; retry",
                                    shard.0
                                ),
                            )));
                        }
                    }
                }
            }
        }
        let reason = status.canonical_reason().unwrap_or("Error");
        let raw = format!(
            "HTTP/1.1 {} {reason}\r\ncontent-length: {}\r\ncontent-type: application/json\r\n\r\n{body}",
            status.as_u16(),
            body.len()
        );
        return ForwardOutcome::Forwarded(Err(raw));
    }
    ForwardOutcome::Forwarded(Err(api_error(
        ErrorCode::Unavailable,
        &format!("shard '{}' forwarding exhausted retries", shard.0),
    )))
}

/// Forward a plain upsert/replace slice for one shard if another pod owns it.
pub(crate) fn try_forward_write(
    state: &AppState,
    root: &NamespaceId,
    shard: &NamespaceId,
    documents: &[Document],
    replace: bool,
    mode: WriteMode,
) -> ForwardOutcome<usize> {
    if !state.shard_forward.enabled || !placement::is_managed_shard(shard) {
        return ForwardOutcome::Local;
    }
    if resolve_peer_address(state, shard).is_none() {
        return ForwardOutcome::Local;
    }
    let req = InternalShardRequest::Write {
        root: root.clone(),
        shard: shard.clone(),
        documents: documents.to_vec(),
        replace,
        skip_backpressure: mode.skip_backpressure,
        replay_safe: mode.replay_safe,
        condition: None,
        if_exists: false,
        remove_fields: Vec::new(),
    };
    match forward_request(state, &req) {
        ForwardOutcome::Local => ForwardOutcome::Local,
        ForwardOutcome::Forwarded(Ok(InternalShardResponse::Write { written, .. })) => {
            ForwardOutcome::Forwarded(Ok(written))
        }
        ForwardOutcome::Forwarded(Ok(_)) => ForwardOutcome::Forwarded(Err(api_error(
            ErrorCode::Internal,
            "unexpected internal shard-write response variant",
        ))),
        ForwardOutcome::Forwarded(Err(err)) => ForwardOutcome::Forwarded(Err(err)),
    }
}

/// Forward a conditional write slice for one shard if another pod owns it.
pub(crate) fn try_forward_conditional_write(
    state: &AppState,
    root: &NamespaceId,
    shard: &NamespaceId,
    documents: &[Document],
    replace: bool,
    mode: WriteMode,
    condition: &WriteCondition,
) -> ForwardOutcome<(usize, Vec<WriteItemResult>)> {
    if !state.shard_forward.enabled || !placement::is_managed_shard(shard) {
        return ForwardOutcome::Local;
    }
    if resolve_peer_address(state, shard).is_none() {
        return ForwardOutcome::Local;
    }
    let req = InternalShardRequest::Write {
        root: root.clone(),
        shard: shard.clone(),
        documents: documents.to_vec(),
        replace,
        skip_backpressure: mode.skip_backpressure,
        replay_safe: mode.replay_safe,
        condition: Some(condition.clone()),
        if_exists: false,
        remove_fields: Vec::new(),
    };
    match forward_request(state, &req) {
        ForwardOutcome::Local => ForwardOutcome::Local,
        ForwardOutcome::Forwarded(Ok(InternalShardResponse::Write { written, results })) => {
            ForwardOutcome::Forwarded(Ok((written, results.unwrap_or_default())))
        }
        ForwardOutcome::Forwarded(Ok(_)) => ForwardOutcome::Forwarded(Err(api_error(
            ErrorCode::Internal,
            "unexpected internal shard-write response variant",
        ))),
        ForwardOutcome::Forwarded(Err(err)) => ForwardOutcome::Forwarded(Err(err)),
    }
}

/// Forward a `/replace` slice carrying `if_exists` and/or per-doc `remove_fields` (#983).
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_forward_replace_with_options(
    state: &AppState,
    root: &NamespaceId,
    shard: &NamespaceId,
    documents: &[Document],
    remove_fields: &[Vec<String>],
    if_exists: bool,
    mode: WriteMode,
    condition: Option<&WriteCondition>,
) -> ForwardOutcome<(usize, Vec<WriteItemResult>)> {
    if !state.shard_forward.enabled || !placement::is_managed_shard(shard) {
        return ForwardOutcome::Local;
    }
    if resolve_peer_address(state, shard).is_none() {
        return ForwardOutcome::Local;
    }
    let req = InternalShardRequest::Write {
        root: root.clone(),
        shard: shard.clone(),
        documents: documents.to_vec(),
        replace: true,
        skip_backpressure: mode.skip_backpressure,
        replay_safe: mode.replay_safe,
        condition: condition.cloned(),
        if_exists,
        remove_fields: remove_fields.to_vec(),
    };
    match forward_request(state, &req) {
        ForwardOutcome::Local => ForwardOutcome::Local,
        ForwardOutcome::Forwarded(Ok(InternalShardResponse::Write { written, results })) => {
            ForwardOutcome::Forwarded(Ok((written, results.unwrap_or_default())))
        }
        ForwardOutcome::Forwarded(Ok(_)) => ForwardOutcome::Forwarded(Err(api_error(
            ErrorCode::Internal,
            "unexpected internal shard-write response variant",
        ))),
        ForwardOutcome::Forwarded(Err(err)) => ForwardOutcome::Forwarded(Err(err)),
    }
}

/// Forward a `/exists` check for one shard if another pod owns it.
pub(crate) fn try_forward_exists(
    state: &AppState,
    shard: &NamespaceId,
    ids: &[DocumentId],
) -> ForwardOutcome<std::collections::HashSet<DocumentId>> {
    if !state.shard_forward.enabled || !placement::is_managed_shard(shard) {
        return ForwardOutcome::Local;
    }
    if resolve_peer_address(state, shard).is_none() {
        return ForwardOutcome::Local;
    }
    let req = InternalShardRequest::Exists {
        shard: shard.clone(),
        ids: ids.iter().map(|id| id.0.clone()).collect(),
    };
    match forward_request(state, &req) {
        ForwardOutcome::Local => ForwardOutcome::Local,
        ForwardOutcome::Forwarded(Ok(InternalShardResponse::Exists { existing })) => {
            ForwardOutcome::Forwarded(Ok(existing.into_iter().map(DocumentId).collect()))
        }
        ForwardOutcome::Forwarded(Ok(_)) => ForwardOutcome::Forwarded(Err(api_error(
            ErrorCode::Internal,
            "unexpected internal shard-exists response variant",
        ))),
        ForwardOutcome::Forwarded(Err(err)) => ForwardOutcome::Forwarded(Err(err)),
    }
}

/// Forward a delete-by-filter for one shard if another pod owns it.
pub(crate) fn try_forward_delete(
    state: &AppState,
    root: &NamespaceId,
    shard: &NamespaceId,
    filter: &FilterClause,
) -> ForwardOutcome<(usize, u64)> {
    if !state.shard_forward.enabled || !placement::is_managed_shard(shard) {
        return ForwardOutcome::Local;
    }
    if resolve_peer_address(state, shard).is_none() {
        return ForwardOutcome::Local;
    }
    let req = InternalShardRequest::Delete {
        root: root.clone(),
        shard: shard.clone(),
        filter: filter.clone(),
    };
    match forward_request(state, &req) {
        ForwardOutcome::Local => ForwardOutcome::Local,
        ForwardOutcome::Forwarded(Ok(InternalShardResponse::Delete { deleted, bytes })) => {
            ForwardOutcome::Forwarded(Ok((deleted, bytes)))
        }
        ForwardOutcome::Forwarded(Ok(_)) => ForwardOutcome::Forwarded(Err(api_error(
            ErrorCode::Internal,
            "unexpected internal shard-delete response variant",
        ))),
        ForwardOutcome::Forwarded(Err(err)) => ForwardOutcome::Forwarded(Err(err)),
    }
}

/// Forward a delete-by-IDs slice for one shard if another pod owns it.
pub(crate) fn try_forward_delete_ids(
    state: &AppState,
    root: &NamespaceId,
    shard: &NamespaceId,
    ids: &[DocumentId],
) -> ForwardOutcome<(usize, u64)> {
    if !state.shard_forward.enabled || !placement::is_managed_shard(shard) {
        return ForwardOutcome::Local;
    }
    if resolve_peer_address(state, shard).is_none() {
        return ForwardOutcome::Local;
    }
    let req = InternalShardRequest::DeleteByIds {
        root: root.clone(),
        shard: shard.clone(),
        ids: ids.to_vec(),
    };
    match forward_request(state, &req) {
        ForwardOutcome::Local => ForwardOutcome::Local,
        ForwardOutcome::Forwarded(Ok(InternalShardResponse::Delete { deleted, bytes })) => {
            ForwardOutcome::Forwarded(Ok((deleted, bytes)))
        }
        ForwardOutcome::Forwarded(Ok(_)) => ForwardOutcome::Forwarded(Err(api_error(
            ErrorCode::Internal,
            "unexpected internal shard-delete response variant",
        ))),
        ForwardOutcome::Forwarded(Err(err)) => ForwardOutcome::Forwarded(Err(err)),
    }
}

/// Forward a version-checked delete slice for one shard if another pod owns it (#948).
pub(crate) fn try_forward_versioned_delete(
    state: &AppState,
    root: &NamespaceId,
    shard: &NamespaceId,
    condition: &WriteCondition,
    items: &[VersionedDeleteItem],
) -> ForwardOutcome<(usize, u64, Vec<WriteItemResult>)> {
    if !state.shard_forward.enabled || !placement::is_managed_shard(shard) {
        return ForwardOutcome::Local;
    }
    if resolve_peer_address(state, shard).is_none() {
        return ForwardOutcome::Local;
    }
    let req = InternalShardRequest::VersionedDelete {
        root: root.clone(),
        shard: shard.clone(),
        condition: condition.clone(),
        items: items.to_vec(),
    };
    match forward_request(state, &req) {
        ForwardOutcome::Local => ForwardOutcome::Local,
        ForwardOutcome::Forwarded(Ok(InternalShardResponse::VersionedDelete {
            deleted,
            bytes,
            results,
        })) => ForwardOutcome::Forwarded(Ok((deleted, bytes, results))),
        ForwardOutcome::Forwarded(Ok(_)) => ForwardOutcome::Forwarded(Err(api_error(
            ErrorCode::Internal,
            "unexpected internal shard-versioned-delete response variant",
        ))),
        ForwardOutcome::Forwarded(Err(err)) => ForwardOutcome::Forwarded(Err(err)),
    }
}

/// Forward a flush/publish for one shard if another pod owns it.
pub(crate) fn try_forward_flush(
    state: &AppState,
    shard: &NamespaceId,
    wait: bool,
) -> ForwardOutcome<bool> {
    if !state.shard_forward.enabled || !placement::is_managed_shard(shard) {
        return ForwardOutcome::Local;
    }
    if resolve_peer_address(state, shard).is_none() {
        return ForwardOutcome::Local;
    }
    let req = InternalShardRequest::Flush {
        shard: shard.clone(),
        wait,
    };
    match forward_request(state, &req) {
        ForwardOutcome::Local => ForwardOutcome::Local,
        ForwardOutcome::Forwarded(Ok(InternalShardResponse::Flush { published })) => {
            ForwardOutcome::Forwarded(Ok(published))
        }
        ForwardOutcome::Forwarded(Ok(_)) => ForwardOutcome::Forwarded(Err(api_error(
            ErrorCode::Internal,
            "unexpected internal shard-flush response variant",
        ))),
        ForwardOutcome::Forwarded(Err(err)) => ForwardOutcome::Forwarded(Err(err)),
    }
}

fn not_leaseholder_response(shard: &NamespaceId, holder_address: Option<String>) -> String {
    let body = serde_json::to_string(&NotLeaseholderBody {
        code: "not_leaseholder".into(),
        holder_address,
        shard: Some(shard.0.clone()),
    })
    .unwrap_or_else(|_| r#"{"code":"not_leaseholder"}"#.into());
    format!(
        "HTTP/1.1 409 Conflict\r\ncontent-length: {}\r\ncontent-type: application/json\r\n\r\n{body}",
        body.len()
    )
}

/// Seed a freshly created shard's schema from its root manifest in the control
/// store so cross-pod writes to a new shard inherit analyzers and vector dims.
pub(crate) fn seed_shard_schema_from_root(
    state: &AppState,
    root: &NamespaceId,
    shard: &NamespaceId,
) {
    if state.indexer.manifest_version(shard).is_some() {
        return;
    }
    let root_schema = state
        .indexer
        .manifest_shared(root)
        .and_then(|m| m.schema.clone())
        .or_else(|| {
            state
                .controller
                .lock()
                .unwrap()
                .manifest_cloned(root)
                .and_then(|m| m.schema)
        });
    if let Some(schema) = root_schema {
        let _ = state.indexer.set_schema(shard, schema);
    }
}

/// `POST /internal/v1/shard-write` handler. Never re-forwards; executes locally
/// if this pod owns (or acquires) the shard's lease, otherwise answers
/// `409 Conflict` with `code: "not_leaseholder"` and the current `holder_address`.
pub(crate) fn handle_internal_shard_write(
    _headers: &HashMap<String, String>,
    body: &[u8],
    state: &AppState,
) -> String {
    let req: InternalShardRequest = match serde_json::from_slice(body) {
        Ok(r) => r,
        Err(e) => return api_error(ErrorCode::InvalidArgument, &format!("invalid JSON: {e}")),
    };
    let shard = req.shard().clone();
    if !placement::is_managed_shard(&shard) {
        return api_error(
            ErrorCode::InvalidArgument,
            &format!("'{}' is not a shard namespace", shard.0),
        );
    }

    // Verify or acquire lease ownership on this pod.
    if state.writer_leases.enabled() {
        // If we do not yet hold the lease and rendezvous assigns this shard to
        // another live member, decline with 409 so the caller goes directly to
        // the designated owner instead of grabbing a lease on the wrong pod.
        if !state.writer_leases.holds_live(&shard) && state.placement.is_rendezvous() {
            if let Ok(members) = state.writer_leases.list_live_members(&state.controller) {
                if let Some(owner) = placement::rendezvous_owner(&shard.0, &members) {
                    let is_self = state
                        .placement
                        .member
                        .as_ref()
                        .is_some_and(|m| m.member_id == owner.member_id);
                    if !is_self {
                        let addr = state
                            .writer_leases
                            .lease_info(&shard, &state.controller)
                            .ok()
                            .flatten()
                            .and_then(|i| i.holder_address)
                            .or_else(|| Some(owner.address.clone()));
                        return not_leaseholder_response(&shard, addr);
                    }
                }
            }
        }
        match state.writer_leases.token(&shard, &state.controller) {
            Ok(_) => {}
            Err(KoshaError::Fenced { .. }) => {
                let addr = state
                    .writer_leases
                    .lease_info(&shard, &state.controller)
                    .ok()
                    .flatten()
                    .and_then(|i| i.holder_address);
                return not_leaseholder_response(&shard, addr);
            }
            Err(e) => return state.write_refusal(&e),
        }
    }

    match req {
        InternalShardRequest::Write {
            root,
            shard,
            mut documents,
            replace,
            skip_backpressure,
            replay_safe,
            condition,
            if_exists,
            remove_fields,
        } => {
            if let Some(response) = read_only_rejection(state, &root) {
                return response;
            }
            // Before the schema seed, which writes the shard's state: a
            // shard of a root being deleted here is not touched
            // (`delete_gate`). The write below re-enters under its token.
            let _gate = match state.enter_write(&shard) {
                Ok(gate) => gate,
                Err(response) => return response,
            };
            seed_shard_schema_from_root(state, &root, &shard);
            let mode = WriteMode {
                skip_backpressure,
                replay_safe,
                append_only: false,
                entered: Some(_gate.token()),
            };
            let has_replace_opts =
                replace && (if_exists || remove_fields.iter().any(|r| !r.is_empty()));
            if has_replace_opts {
                let mut removals = remove_fields;
                removals.resize(documents.len(), Vec::new());
                let paired: Vec<(Document, Vec<String>)> =
                    documents.into_iter().zip(removals).collect();
                match crate::apply_replace_in_target(
                    state,
                    &root,
                    &shard,
                    true,
                    paired,
                    if_exists,
                    condition.as_ref(),
                    mode,
                ) {
                    Ok((written, results)) => json_ok(&InternalShardResponse::Write {
                        written,
                        results: Some(results),
                    }),
                    Err(resp) => resp,
                }
            } else {
                let run_local_write = |docs: Vec<Document>| -> Result<usize, WriteFailure> {
                    if replace {
                        replace_into(state, &shard, docs, mode)
                    } else {
                        index_into_with(state, &shard, docs, mode)
                    }
                };
                if let Some(cond) = condition {
                    if let Err(e) = cond.validate() {
                        return api_error(ErrorCode::InvalidArgument, &e);
                    }
                    let _trace = state.indexer.trace_write(
                        &shard,
                        if replace {
                            kosha_write::write_stats::WriteKind::Patch
                        } else {
                            kosha_write::write_stats::WriteKind::ConditionalUpsert
                        },
                    );
                    let lock = conditional_write_mutex(&shard);
                    let ids: Vec<kosha_core::DocumentId> =
                        documents.iter().map(|d| d.id.clone()).collect();
                    let guard =
                        crate::lock_conditional_write(state, &shard, &lock, &ids, !cond.not_exists);
                    let results = match apply_condition_in(
                        state,
                        &shard,
                        true,
                        &cond,
                        replace,
                        &mut documents,
                        guard.held(),
                    ) {
                        Ok(r) => r,
                        Err(resp) => return resp,
                    };
                    let written = if documents.is_empty() {
                        0
                    } else {
                        if let Err(resp) = check_document_write(state, &root, &documents) {
                            return resp;
                        }
                        let logical_bytes = usage::documents_logical_bytes(&documents);
                        if let Err(resp) = embed_documents(state, &root, &mut documents) {
                            return resp;
                        }
                        if let Err(resp) = check_embedded_dims(state, &root, &documents) {
                            return resp;
                        }
                        let vector_dimensions = state
                            .usage
                            .as_ref()
                            .map_or(0, |_| usage::documents_vector_dimensions(&documents));
                        match run_local_write(documents) {
                            Ok(n) => {
                                state.metrics.record_indexed(n as u64);
                                if let Some(meter) = state.usage.as_ref() {
                                    meter.record_write(
                                        &root,
                                        logical_bytes,
                                        n as u64,
                                        vector_dimensions,
                                    );
                                }
                                n
                            }
                            Err(f) => return f.render(mode),
                        }
                    };
                    json_ok(&InternalShardResponse::Write {
                        written,
                        results: Some(results),
                    })
                } else {
                    match run_local_write(documents) {
                        Ok(written) => json_ok(&InternalShardResponse::Write {
                            written,
                            results: None,
                        }),
                        Err(f) => f.render(mode),
                    }
                }
            }
        }
        InternalShardRequest::Exists { shard, ids } => {
            let doc_ids: Vec<DocumentId> = ids.into_iter().map(DocumentId).collect();
            match existing_ids_in(state, &shard, &doc_ids) {
                Ok(set) => json_ok(&InternalShardResponse::Exists {
                    existing: set.into_iter().map(|id| id.0).collect(),
                }),
                Err(resp) => resp,
            }
        }
        InternalShardRequest::Delete {
            root,
            shard,
            filter,
        } => {
            if let Some(response) = read_only_rejection(state, &root) {
                return response;
            }
            match delete_in(state, &shard, &root, &filter, None) {
                Ok((deleted, bytes)) => json_ok(&InternalShardResponse::Delete { deleted, bytes }),
                Err(resp) => resp,
            }
        }
        InternalShardRequest::DeleteByIds { root, shard, ids } => {
            if let Some(response) = read_only_rejection(state, &root) {
                return response;
            }
            match delete_ids_in(state, &shard, &root, true, &ids, None) {
                Ok((deleted, bytes)) => json_ok(&InternalShardResponse::Delete { deleted, bytes }),
                Err(resp) => resp,
            }
        }
        InternalShardRequest::VersionedDelete {
            root,
            shard,
            condition,
            items,
        } => {
            if let Some(response) = read_only_rejection(state, &root) {
                return response;
            }
            let _gate = match state.enter_write(&shard) {
                Ok(gate) => gate,
                Err(response) => return response,
            };
            seed_shard_schema_from_root(state, &root, &shard);
            match delete_versioned_in(
                state,
                &shard,
                &root,
                true,
                &condition,
                &items,
                Some(_gate.token()),
            ) {
                Ok((deleted, bytes, results)) => json_ok(&InternalShardResponse::VersionedDelete {
                    deleted,
                    bytes,
                    results,
                }),
                Err(resp) => resp,
            }
        }
        InternalShardRequest::Flush { shard, wait } => {
            match flush_and_publish_local(state, &shard, wait) {
                Ok(published) => json_ok(&InternalShardResponse::Flush { published }),
                Err(resp) => resp,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use kosha_core::sharding::{shard_for_document, shard_namespace};

    use crate::tests::{test_dir, SharedManifestStore};
    use crate::{auth, http, http_routes, role, serve_until, writer_lease, StateOptions};

    /// A forwarded request whose peer took it and then never answered may
    /// have been applied there: a write says `outcome: "unknown"`, and is
    /// retryable only when replay-safe. One that never connected applied
    /// nothing and stays the plain retryable 503, as does a read.
    #[test]
    fn a_forward_the_peer_may_have_applied_says_outcome_unknown() {
        // Accepts, reads the request, closes without answering.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let taken = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut buf = [0u8; 4096];
                let _ = std::io::Read::read(&mut &stream, &mut buf);
            }
        });
        // Nothing listens: the connect fails.
        let refused = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            format!("http://{}", l.local_addr().unwrap())
        };
        let client = reqwest::blocking::Client::builder()
            .timeout(Duration::from_millis(500))
            .build()
            .unwrap();
        let send_error = |url: &str| client.post(url).body("{}").send().unwrap_err();
        let write = |replay_safe| InternalShardRequest::Write {
            root: NamespaceId("acme/ns".into()),
            shard: NamespaceId("acme/ns/_shard-0000".into()),
            documents: Vec::new(),
            replace: false,
            skip_backpressure: false,
            replay_safe,
            condition: None,
            if_exists: false,
            remove_fields: Vec::new(),
        };
        let exists = InternalShardRequest::Exists {
            shard: NamespaceId("acme/ns/_shard-0000".into()),
            ids: Vec::new(),
        };
        let body = |req: &InternalShardRequest, url: &str| -> serde_json::Value {
            let e = send_error(url);
            let raw = forward_failed(req, format!("shard peer unreachable: {e}"), !e.is_connect());
            assert!(raw.starts_with("HTTP/1.1 503"), "{raw}");
            serde_json::from_str(raw.split_once("\r\n\r\n").unwrap().1).unwrap()
        };

        let scripted = body(&write(false), &taken);
        assert_eq!(scripted["details"]["outcome"], "unknown", "{scripted}");
        assert_eq!(scripted["retryable"], false, "{scripted}");
        let plain = body(&write(true), &taken);
        assert_eq!(plain["details"]["outcome"], "unknown", "{plain}");
        assert_eq!(plain["retryable"], true, "{plain}");
        for (req, url) in [(&write(false), &refused), (&exists, &taken)] {
            let answer = body(req, url);
            assert!(answer.get("details").is_none(), "{answer}");
            assert_eq!(answer["retryable"], true, "{answer}");
        }
    }

    fn pod_state(
        shared: &Arc<Mutex<kosha_control::Controller>>,
        key: &str,
        role: role::Role,
        advertise: Option<String>,
    ) -> Arc<AppState> {
        let mut state = AppState::with_options(
            test_dir(),
            StateOptions {
                role: Some(role),
                writer_lease: Some(role != role::Role::Query),
                writer_lease_ttl: Some(Duration::from_secs(30)),
                ..Default::default()
            },
        );
        state.controller = Mutex::new(Box::new(SharedManifestStore::with_leases(Arc::clone(
            shared,
        ))));
        state.internal_service_key = Some(key.to_string());
        if role != role::Role::Query {
            state.writer_leases = writer_lease::WriterLeases::new(
                true,
                Duration::from_secs(30),
                writer_lease::LeaseBackend::ControlStore,
            )
            .with_holder_address(advertise);
            state.shard_forward = ShardForwarder::enabled_for_test();
        }
        Arc::new_cyclic(|weak| {
            state.wire_self_ref(weak);
            state
        })
    }

    fn doc_id_for_shard(target: u32, shards: u32, prefix: &str) -> String {
        for i in 0..10_000 {
            let candidate = format!("{prefix}-{i}");
            if shard_for_document(&candidate, shards) == target {
                return candidate;
            }
        }
        panic!("could not find doc id hashing to shard {target}");
    }

    fn call_v1(state: &AppState, line: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
        let bytes = if body.is_null() {
            Vec::new()
        } else {
            serde_json::to_vec(&body).unwrap()
        };
        let raw = http_routes::route(
            &format!("{line} HTTP/1.1\r\n"),
            &HashMap::new(),
            &bytes,
            "acme",
            state,
        );
        let status = raw
            .get(9..12)
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        let (_, body_str) = raw.split_once("\r\n\r\n").unwrap_or(("", ""));
        let json = serde_json::from_str(body_str).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    #[test]
    fn write_to_peer_owned_shard_is_forwarded() {
        let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
        let key = "test-internal-shard-key";

        // Start Pod B first so we know its advertised URL.
        let listener_b = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr_b = format!("http://{}", listener_b.local_addr().unwrap());
        let pod_b = pod_state(&shared, key, role::Role::Ingest, Some(addr_b.clone()));
        let pod_b_srv = Arc::clone(&pod_b);
        std::thread::spawn(move || {
            let config = http::Config::new(Duration::from_secs(30), auth::max_body_bytes());
            serve_until(listener_b, pod_b_srv, config, std::future::pending()).unwrap();
        });

        // Pod A receives client requests; owns shard 0, while Pod B owns shard 1.
        let pod_a = pod_state(
            &shared,
            key,
            role::Role::Ingest,
            Some("http://127.0.0.1:1".into()),
        );

        let root = NamespaceId("acme/fwd".into());
        let shard0 = shard_namespace(&root, 0);
        let shard1 = shard_namespace(&root, 1);

        // Configure 2 shards on root via Pod A.
        let (st, _) = call_v1(
            &pod_a,
            "POST /v1/namespaces/fwd/shards",
            serde_json::json!({"shards": 2}),
        );
        assert_eq!(st, 200);

        // Pod A claims shard 0; Pod B claims shard 1 (recording addr_b in lease row).
        assert!(pod_a
            .writer_leases
            .token(&shard0, &pod_a.controller)
            .unwrap()
            .is_some());
        assert!(pod_b
            .writer_leases
            .token(&shard1, &pod_b.controller)
            .unwrap()
            .is_some());

        let id0 = doc_id_for_shard(0, 2, "doc0");
        let id1 = doc_id_for_shard(1, 2, "doc1");

        // Write both docs to Pod A: id0 lands on Pod A, id1 is forwarded to Pod B.
        let (st, body) = call_v1(
            &pod_a,
            "POST /v1/namespaces/fwd/documents",
            serde_json::json!({
                "documents": [
                    {"id": id0, "fields": [{"name": "title", "field_type": "Text", "value": "alpha local"}]},
                    {"id": id1, "fields": [{"name": "title", "field_type": "Text", "value": "beta peer"}]},
                ]
            }),
        );
        assert_eq!(st, 200, "{body}");
        assert_eq!(body["indexed_count"], 2, "{body}");

        // id0 exists in Pod A's shard0; id1 exists in Pod B's shard1 (NOT Pod A).
        assert!(pod_a
            .indexer
            .existing_ids(&shard0, &[DocumentId(id0.clone())])
            .unwrap()
            .contains(&DocumentId(id0.clone())));
        assert!(pod_a
            .indexer
            .existing_ids(&shard1, &[DocumentId(id1.clone())])
            .unwrap()
            .is_empty());
        assert!(pod_b
            .indexer
            .existing_ids(&shard1, &[DocumentId(id1.clone())])
            .unwrap()
            .contains(&DocumentId(id1.clone())));

        // /exists on Pod A forwards shard 1 lookup to Pod B and sees both ids.
        let (st, body) = call_v1(
            &pod_a,
            "POST /v1/namespaces/fwd/exists",
            serde_json::json!({"ids": [id0, id1, "missing-id"]}),
        );
        assert_eq!(st, 200, "{body}");
        let existing: Vec<String> = serde_json::from_value(body["existing"].clone()).unwrap();
        assert!(existing.contains(&id0), "{body}");
        assert!(existing.contains(&id1), "{body}");
        assert_eq!(existing.len(), 2, "{body}");

        // Conditional write (`not_exists: true`) skips existing id1 on Pod B
        // and applies a fresh id on shard 1.
        let id1_new = doc_id_for_shard(1, 2, "doc1-new");
        let (st, body) = call_v1(
            &pod_a,
            "POST /v1/namespaces/fwd/documents",
            serde_json::json!({
                "condition": {"not_exists": true},
                "documents": [
                    {"id": id1, "fields": [{"name": "title", "field_type": "Text", "value": "should skip"}]},
                    {"id": id1_new, "fields": [{"name": "title", "field_type": "Text", "value": "should apply"}]},
                ]
            }),
        );
        assert_eq!(st, 200, "{body}");
        assert_eq!(body["indexed_count"], 1, "{body}");
        assert_eq!(body["results"][0]["status"], "skipped", "{body}");
        assert_eq!(body["results"][1]["status"], "applied", "{body}");

        // Flush on Pod A forwards flush of shard 1 to Pod B.
        let (st, _) = call_v1(
            &pod_a,
            "POST /v1/namespaces/fwd/flush",
            serde_json::json!({}),
        );
        assert_eq!(st, 200);
        assert_eq!(pod_b.indexer.pending_doc_count(&shard1), 0);
        assert!(pod_b.indexer.manifest_version(&shard1).is_some());

        // Delete by filter on Pod A forwards to Pod B and deletes id1_new.
        let (st, body) = call_v1(
            &pod_a,
            "POST /v1/namespaces/fwd/delete",
            serde_json::json!({"filter": {"contains_tokens": {"field": "title", "text": "apply"}}}),
        );
        assert_eq!(st, 200, "{body}");
        assert_eq!(body["deleted"], 1, "{body}");
        let _ = std::fs::remove_dir_all(&pod_a.data_dir);
        let _ = std::fs::remove_dir_all(&pod_b.data_dir);
    }

    #[test]
    fn stale_holder_409_then_retry() {
        let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
        let key = "test-retry-key";

        // Start real leaseholder Pod B2.
        let listener_b2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr_b2 = format!("http://{}", listener_b2.local_addr().unwrap());
        let pod_b2 = pod_state(&shared, key, role::Role::Ingest, Some(addr_b2.clone()));
        let pod_b2_srv = Arc::clone(&pod_b2);
        std::thread::spawn(move || {
            let config = http::Config::new(Duration::from_secs(30), auth::max_body_bytes());
            serve_until(listener_b2, pod_b2_srv, config, std::future::pending()).unwrap();
        });

        // Start a stale peer (Pod B1) that answers 409 not_leaseholder pointing
        // to Pod B2 while flipping the lease in the shared controller, proving
        // the caller transparently retries and never returns 409 to clients.
        let root = NamespaceId("acme/retryns".into());
        let shard1 = shard_namespace(&root, 1);

        let stale_hits = Arc::new(AtomicUsize::new(0));
        let stale_hits_srv = Arc::clone(&stale_hits);
        let stale_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr_b1 = format!("http://{}", stale_listener.local_addr().unwrap());
        let shared_srv = Arc::clone(&shared);
        let pod_b2_for_flip = Arc::clone(&pod_b2);
        let shard1_srv = shard1.clone();
        let addr_b2_srv = addr_b2.clone();
        std::thread::spawn(move || {
            use std::io::{Read, Write};
            if let Ok((mut stream, _)) = stale_listener.accept() {
                stale_hits_srv.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                // Release B1's lease and let B2 claim it right before answering 409.
                {
                    let mut ctrl = shared_srv.lock().unwrap();
                    ctrl.release_writer_lease(&shard1_srv, "stale-pod-b1", 1);
                }
                let _ = pod_b2_for_flip
                    .writer_leases
                    .token(&shard1_srv, &pod_b2_for_flip.controller);
                let resp = not_leaseholder_response(&shard1_srv, Some(addr_b2_srv));
                let _ = stream.write_all(resp.as_bytes());
            }
        });

        // Seed stale lease pointing to Pod B1.
        {
            let mut ctrl = shared.lock().unwrap();
            let tok = ctrl.acquire_writer_lease_with_address(
                &shard1,
                "stale-pod-b1",
                Some(&addr_b1),
                Duration::from_secs(30),
            );
            assert_eq!(tok, Some(1));
        }

        let pod_a = pod_state(
            &shared,
            key,
            role::Role::Ingest,
            Some("http://127.0.0.1:2".into()),
        );
        let (st, _) = call_v1(
            &pod_a,
            "POST /v1/namespaces/retryns/shards",
            serde_json::json!({"shards": 2}),
        );
        assert_eq!(st, 200);

        let id1 = doc_id_for_shard(1, 2, "retry-doc");
        let (st, body) = call_v1(
            &pod_a,
            "POST /v1/namespaces/retryns/documents",
            serde_json::json!({
                "documents": [
                    {"id": id1, "fields": [{"name": "title", "field_type": "Text", "value": "survived 409"}]}
                ]
            }),
        );
        assert_eq!(st, 200, "client must not see 409: {body}");
        assert_eq!(body["indexed_count"], 1, "{body}");
        assert_eq!(
            stale_hits.load(Ordering::SeqCst),
            1,
            "expected first hop to hit stale peer"
        );
        assert!(
            pod_b2
                .indexer
                .existing_ids(&shard1, &[DocumentId(id1)])
                .unwrap()
                .len()
                == 1
        );
        let _ = std::fs::remove_dir_all(&pod_a.data_dir);
        let _ = std::fs::remove_dir_all(&pod_b2.data_dir);
    }

    #[test]
    fn strong_read_fetches_tail_from_leaseholder() {
        let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
        let key = "test-tail-key";

        // Pod A is configured as the query pod's fallback `ingest_host` and
        // owns shard 0, while Pod B owns shard 1 (with its advertised URL
        // recorded in the lease row) and holds the unflushed zebra doc.
        let listener_a = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr_a = format!("http://{}", listener_a.local_addr().unwrap());
        let pod_a = pod_state(&shared, key, role::Role::Ingest, Some(addr_a.clone()));
        let pod_a_srv = Arc::clone(&pod_a);
        std::thread::spawn(move || {
            let config = http::Config::new(Duration::from_secs(30), auth::max_body_bytes());
            serve_until(listener_a, pod_a_srv, config, std::future::pending()).unwrap();
        });

        let listener_b = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr_b = format!("http://{}", listener_b.local_addr().unwrap());
        let pod_b = pod_state(&shared, key, role::Role::Ingest, Some(addr_b.clone()));
        let pod_b_srv = Arc::clone(&pod_b);
        std::thread::spawn(move || {
            let config = http::Config::new(Duration::from_secs(30), auth::max_body_bytes());
            serve_until(listener_b, pod_b_srv, config, std::future::pending()).unwrap();
        });

        let root = NamespaceId("acme/tailns".into());
        let shard0 = shard_namespace(&root, 0);
        let shard1 = shard_namespace(&root, 1);

        // Configure 2 shards on root via Pod A, then publish initial empty
        // manifests for shard 0 (on Pod A) and shard 1 (on Pod B) under their
        // respective writer leases.
        let (st, _) = call_v1(
            &pod_a,
            "POST /v1/namespaces/tailns/shards",
            serde_json::json!({"shards": 2}),
        );
        assert_eq!(st, 200);
        assert!(pod_a
            .writer_leases
            .token(&shard0, &pod_a.controller)
            .unwrap()
            .is_some());
        pod_a.ensure_namespace_registered(&shard0);
        pod_a.indexer.flush_namespace(&shard0).unwrap();
        pod_a.publish_namespace(&shard0).unwrap();

        assert!(pod_b
            .writer_leases
            .token(&shard1, &pod_b.controller)
            .unwrap()
            .is_some());
        pod_b.ensure_namespace_registered(&shard1);
        pod_b.indexer.flush_namespace(&shard1).unwrap();
        pod_b.publish_namespace(&shard1).unwrap();

        // Write an UNFLUSHED doc to shard 0 on Pod A and an UNFLUSHED doc to
        // shard 1 on Pod B (via Pod A forwarding to Pod B).
        let id0 = doc_id_for_shard(0, 2, "unflushed-tail0");
        let id1 = doc_id_for_shard(1, 2, "unflushed-tail1");
        let (st, body) = call_v1(
            &pod_a,
            "POST /v1/namespaces/tailns/documents",
            serde_json::json!({
                "documents": [
                    {"id": id0, "fields": [{"name": "title", "field_type": "Text", "value": "pod_a tail zebra"}]},
                    {"id": id1, "fields": [{"name": "title", "field_type": "Text", "value": "pod_b leaseholder tail zebra"}]}
                ]
            }),
        );
        assert_eq!(st, 200, "{body}");
        assert_eq!(pod_a.indexer.pending_doc_count(&shard0), 1);
        assert_eq!(pod_b.indexer.pending_doc_count(&shard1), 1);

        // Build a Query Pod pointing its fallback `ingest_host` only at Pod A.
        // Strong search must fetch shard 0's tail from Pod A AND shard 1's
        // tail from Pod B via `writer_lease_info.holder_address`.
        let mut query_raw = AppState::with_options(
            test_dir(),
            StateOptions {
                role: Some(role::Role::Query),
                writer_lease: Some(false),
                ..Default::default()
            },
        );
        query_raw.controller = Mutex::new(Box::new(SharedManifestStore::with_leases(Arc::clone(
            &shared,
        ))));
        query_raw.internal_service_key = Some(key.to_string());
        query_raw.ingest_host = Some(addr_a);
        let query = Arc::new_cyclic(|weak| {
            query_raw.wire_self_ref(weak);
            query_raw
        });

        let (st, body) = call_v1(
            &query,
            "POST /v1/namespaces/tailns/search",
            serde_json::json!({
                "query_text": "zebra",
                "consistency": "strong",
                "top_k": 5
            }),
        );
        assert_eq!(st, 200, "{body}");
        let hits = body["results"].as_array().expect("results array");
        let hit_ids: Vec<&str> = hits
            .iter()
            .filter_map(|h| h["doc_id"].as_str().or_else(|| h["id"].as_str()))
            .collect();
        assert_eq!(
            hit_ids.len(),
            2,
            "expected unflushed tail docs from BOTH Pod A and Pod B: {body}"
        );
        assert!(hit_ids.contains(&id0.as_str()), "{body}");
        assert!(hit_ids.contains(&id1.as_str()), "{body}");
        assert!(
            body["diagnostics"]["consistency_fallback"].is_null(),
            "strong read should not fall back: {body}"
        );
        let _ = std::fs::remove_dir_all(&pod_a.data_dir);
        let _ = std::fs::remove_dir_all(&pod_b.data_dir);
        let _ = std::fs::remove_dir_all(&query.data_dir);
    }

    /// Cross-pod (review #936 R3-N1): a sharded write whose shard on this
    /// pod applies and whose shard forwarded to a peer is refused there,
    /// because a delete of the namespace runs on the peer. The answer keeps
    /// the `namespace_deleting` reason but says the outcome is unknown, not
    /// that nothing was applied; a plain upsert stays retryable, a
    /// `not_exists` write does not.
    #[test]
    fn a_forwarded_shard_refused_by_a_delete_on_its_pod_says_outcome_unknown() {
        let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
        let key = "test-internal-shard-key";
        let listener_b = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr_b = format!("http://{}", listener_b.local_addr().unwrap());
        let pod_b = pod_state(&shared, key, role::Role::Ingest, Some(addr_b.clone()));
        let pod_b_srv = Arc::clone(&pod_b);
        std::thread::spawn(move || {
            let config = http::Config::new(Duration::from_secs(30), auth::max_body_bytes());
            serve_until(listener_b, pod_b_srv, config, std::future::pending()).unwrap();
        });
        let pod_a = pod_state(
            &shared,
            key,
            role::Role::Ingest,
            Some("http://127.0.0.1:1".into()),
        );
        let root = NamespaceId("acme/fwdel".into());
        let shard0 = shard_namespace(&root, 0);
        let shard1 = shard_namespace(&root, 1);
        let (st, body) = call_v1(
            &pod_a,
            "POST /v1/namespaces/fwdel/shards",
            serde_json::json!({"shards": 2}),
        );
        assert_eq!(st, 200, "{body}");
        assert!(pod_a
            .writer_leases
            .token(&shard0, &pod_a.controller)
            .unwrap()
            .is_some());
        assert!(pod_b
            .writer_leases
            .token(&shard1, &pod_b.controller)
            .unwrap()
            .is_some());
        // A delete of the namespace holds pod B's gate.
        let deleting = pod_b.delete_gate.begin_delete(&root);

        for (condition, replay_safe) in [(None, true), (Some(true), false)] {
            let id0 = doc_id_for_shard(0, 2, &format!("a{replay_safe}"));
            let id1 = doc_id_for_shard(1, 2, &format!("b{replay_safe}"));
            let mut request = serde_json::json!({
                "documents": [
                    {"id": id0, "fields": [{"name": "title", "field_type": "Text", "value": "a"}]},
                    {"id": id1, "fields": [{"name": "title", "field_type": "Text", "value": "b"}]},
                ]
            });
            if condition.is_some() {
                request["condition"] = serde_json::json!({"not_exists": true});
            }
            let (st, body) = call_v1(&pod_a, "POST /v1/namespaces/fwdel/documents", request);
            assert_eq!(st, 503, "{body}");
            assert_eq!(body["details"]["reason"], "namespace_deleting", "{body}");
            assert_eq!(body["details"]["outcome"], "unknown", "{body}");
            assert_eq!(body["retryable"], replay_safe, "{body}");
            let message = body["error"].as_str().unwrap_or_default();
            assert!(!message.contains("none of this write"), "{body}");
            // Why: shard 0's part was applied on pod A.
            assert!(pod_a
                .indexer
                .existing_ids(&shard0, &[DocumentId(id0.clone())])
                .unwrap()
                .contains(&DocumentId(id0.clone())));
        }
        drop(deleting);
        let _ = std::fs::remove_dir_all(&pod_a.data_dir);
        let _ = std::fs::remove_dir_all(&pod_b.data_dir);
    }
}
