//! Wire-level namespace handle (`NativeNamespace`): field arrays and raw `/v1` bodies.

use bytes::Bytes;
use reqwest::Method;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::client::{encode_path_segment, CallOptions, Kosha};
use crate::errors::{KoshaError, Result};
use crate::types::{
    DeleteByQueryRequest, DeleteByQueryResponse, Document, ExistsBody, ExistsResponse,
    FlushResponse, GetSchemaResponse, IndexDocumentsBody, IndexDocumentsResponse, NamespaceSchema,
    PutSchemaResponse, PutShardsBody, PutShardsResponse, ReplaceDocumentsBody,
    ReplaceDocumentsResponse, SearchRequest, SearchResponse, StatsResponse,
};

/// Wire-level handle on one namespace (field arrays). Obtain via
/// [`Kosha::native_namespace`] or [`crate::Namespace::native`].
#[derive(Debug, Clone)]
pub struct NativeNamespace {
    client: Kosha,
    name: String,
}

impl NativeNamespace {
    pub(crate) fn new(client: Kosha, name: String) -> Self {
        Self { client, name }
    }

    /// Returns the namespace name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns a reference to the underlying [`Kosha`] client.
    pub fn client(&self) -> &Kosha {
        &self.client
    }

    pub(crate) fn path(&self, action: &str) -> String {
        let base = format!("/v1/namespaces/{}", encode_path_segment(&self.name));
        if action.is_empty() {
            base
        } else {
            format!("{base}/{action}")
        }
    }

    pub(crate) async fn do_request<B, T>(
        &self,
        method: Method,
        action: &str,
        body: Option<&B>,
        opts: Option<&CallOptions>,
    ) -> Result<T>
    where
        B: Serialize + ?Sized,
        T: DeserializeOwned,
    {
        if self.name.is_empty() {
            return Err(KoshaError::config("namespace name is empty"));
        }
        self.client
            .request(method, &self.path(action), body, opts)
            .await
    }

    pub(crate) async fn do_bytes<B>(
        &self,
        method: Method,
        action: &str,
        body: Option<&B>,
        opts: Option<&CallOptions>,
    ) -> Result<Bytes>
    where
        B: Serialize + ?Sized,
    {
        if self.name.is_empty() {
            return Err(KoshaError::config("namespace name is empty"));
        }
        self.client
            .request_bytes(method, &self.path(action), body, opts)
            .await
    }

    /// Adds or updates field schemas (`POST /v1/namespaces/{ns}/schema`).
    pub async fn put_schema(
        &self,
        schema: &NamespaceSchema,
        opts: Option<&CallOptions>,
    ) -> Result<PutSchemaResponse> {
        self.do_request(Method::POST, "schema", Some(schema), opts)
            .await
    }

    /// Returns the namespace's schema (`GET /v1/namespaces/{ns}/schema`).
    pub async fn get_schema(&self, opts: Option<&CallOptions>) -> Result<GetSchemaResponse> {
        self.do_request::<(), _>(Method::GET, "schema", None, opts)
            .await
    }

    /// Configures the shard count (`1..=256`) before the first write (`POST /v1/namespaces/{ns}/shards`).
    pub async fn set_shards(
        &self,
        shards: i64,
        opts: Option<&CallOptions>,
    ) -> Result<PutShardsResponse> {
        if !(1..=256).contains(&shards) {
            return Err(KoshaError::config(format!(
                "shards must be between 1 and 256, got {shards}"
            )));
        }
        let body = PutShardsBody { shards };
        self.do_request(Method::POST, "shards", Some(&body), opts)
            .await
    }

    /// Inserts or replaces wire documents in full (`POST /v1/namespaces/{ns}/documents`).
    pub async fn upsert(
        &self,
        docs: Vec<Document>,
        opts: Option<&CallOptions>,
    ) -> Result<IndexDocumentsResponse> {
        let body = IndexDocumentsBody {
            documents: Some(docs),
            ..Default::default()
        };
        self.do_request(Method::POST, "documents", Some(&body), opts)
            .await
    }

    /// Merges partial wire documents onto stored copies (`POST /v1/namespaces/{ns}/replace`).
    pub async fn merge(
        &self,
        docs: Vec<Document>,
        opts: Option<&CallOptions>,
    ) -> Result<ReplaceDocumentsResponse> {
        let body = ReplaceDocumentsBody {
            condition: None,
            disable_backpressure: None,
            documents: docs,
        };
        self.do_request(Method::POST, "replace", Some(&body), opts)
            .await
    }

    /// Runs one native search (`POST /v1/namespaces/{ns}/search`).
    pub async fn search(
        &self,
        req: &SearchRequest,
        opts: Option<&CallOptions>,
    ) -> Result<SearchResponse> {
        self.do_request(Method::POST, "search", Some(req), opts)
            .await
    }

    /// Reports which of `ids` are stored (`POST /v1/namespaces/{ns}/exists`).
    pub async fn exists(
        &self,
        ids: Vec<String>,
        opts: Option<&CallOptions>,
    ) -> Result<ExistsResponse> {
        let body = ExistsBody { ids };
        self.do_request(Method::POST, "exists", Some(&body), opts)
            .await
    }

    /// Deletes documents matching `req.filter` (`POST /v1/namespaces/{ns}/delete`).
    pub async fn delete_by_query(
        &self,
        req: &DeleteByQueryRequest,
        opts: Option<&CallOptions>,
    ) -> Result<DeleteByQueryResponse> {
        self.do_request(Method::POST, "delete", Some(req), opts)
            .await
    }

    /// Persists buffered writes into a segment (`POST /v1/namespaces/{ns}/flush`).
    pub async fn flush(&self, opts: Option<&CallOptions>) -> Result<FlushResponse> {
        let empty = serde_json::json!({});
        self.do_request(Method::POST, "flush", Some(&empty), opts)
            .await
    }

    /// Returns document and segment counts (`GET /v1/namespaces/{ns}/stats`).
    pub async fn stats(&self, opts: Option<&CallOptions>) -> Result<StatsResponse> {
        self.do_request::<(), _>(Method::GET, "stats", None, opts)
            .await
    }
}
