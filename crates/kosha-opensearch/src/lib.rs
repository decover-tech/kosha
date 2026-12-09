//! OpenSearch compatibility on the server (#722).
//!
//! A port of the Python client's translator (`clients/python/kosha_client`)
//! with the DSL conformance suite (`scripts/conformance/dsl`) as the
//! contract: an OpenSearch request body becomes Kosha's native `/v1` request,
//! and the native response is shaped back into OpenSearch's. A construct
//! Kosha cannot answer exactly is refused with [`Unsupported`] rather than
//! dropped, since dropping it would change which documents match.

mod dates;
mod geo;
pub mod lucene;
pub mod mapping;
pub mod query;
pub mod response;
mod scoring;
pub mod search;
mod util;

pub use util::Unsupported;
