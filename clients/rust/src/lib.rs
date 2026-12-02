//! Official async Rust SDK for Kosha (BM25, kNN, and hybrid search).
//!
//! Implements the shared Kosha SDK contract (`clients/SDK.md`):
//!
//! ```no_run
//! use kosha_client::{doc_from_value, Kosha, NamespaceOptions, SearchOptions, F};
//! use serde_json::json;
//!
//! # async fn example() -> kosha_client::Result<()> {
//! let client = Kosha::from_env()?; // reads KOSHA_HOST and KOSHA_API_KEY
//! let docs = client.namespace_with_options(
//!     "demo",
//!     NamespaceOptions::new().with_type("status", "keyword"),
//! );
//! docs.create(None, true, None).await?;
//! docs.upsert(
//!     &[doc_from_value(json!({
//!         "id": "1",
//!         "title": "breach of contract",
//!         "status": "open",
//!         "year": 2024
//!     }))?],
//!     None,
//! )
//! .await?;
//!
//! let res = docs
//!     .search(
//!         "breach",
//!         SearchOptions {
//!             filter: Some(F::eq("status", "open")),
//!             limit: Some(5),
//!             ..Default::default()
//!         },
//!         None,
//!     )
//!     .await?;
//! println!("hits: {}", res.hits.len());
//! # Ok(())
//! # }
//! ```

pub mod bulk;
pub mod client;
pub mod documents;
pub mod errors;
pub mod filters;
pub mod generated;
pub mod native;
pub mod paginate;
pub mod retry;
pub mod sdk;
pub mod types;

pub use bulk::{BulkFailure, BulkOptions, BulkResult};
pub use client::{CallOptions, Kosha, KoshaBuilder};
pub use documents::{
    decode_fields, decode_search, decode_value, doc_from_serialize, doc_from_value, document_id,
    encode_document, encode_value, normalize_types, Doc, SearchDiagnostics, SearchHit,
    SearchResult, MIN_VECTOR_DIM,
};
pub use errors::{BulkError, HttpError, KoshaError, Result, TransportError};
pub use filters::{Bounds, Filter, FilterValue, F};
pub use native::NativeNamespace;
pub use paginate::{NativeSearchPaginator, DEFAULT_PAGE_SIZE};
pub use reqwest::Method;
pub use retry::{is_idempotent, RetryPolicy};
pub use sdk::{
    natural_language_schema, search_body, Consistency, CountResult, HybridOptions, Namespace,
    NamespaceOptions, QueryOperator, SearchHitPaginator, SearchOptions, SearchOutcome, SearchQuery,
    SemanticOptions, MAX_SEARCH_MANY_CONCURRENCY,
};
pub use types::*;
