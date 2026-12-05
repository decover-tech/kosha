//! Public wire-type surface: deliberate aliases onto the OpenAPI-generated
//! models in `crate::generated` (ADR-351 §a). A renamed schema in
//! `api/openapi/v1/kosha.openapi.json` breaks the build here instead of
//! silently changing the SDK's public API.

use crate::generated;

/// The crate version sent in the `User-Agent` header.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// One wire document to index: an id and typed string-valued fields.
pub type Document = generated::V1Document;
/// One wire field value; every value travels as a string.
pub type Field = generated::V1Field;

/// Maps field names to their schema plus namespace-level defaults.
pub type NamespaceSchema = generated::V1NamespaceSchema;
/// One field's type, analysis, embedding, and storage settings.
pub type FieldSchema = generated::V1FieldSchema;

pub type CreateNamespaceRequest = generated::V1CreateNamespaceRequest;
pub type CreateNamespaceResponse = generated::V1CreateNamespaceResponse;
pub type ListNamespacesResponse = generated::V1ListNamespacesResponse;
pub type ListedNamespace = generated::V1ListedNamespace;
pub type DeleteNamespaceResponse = generated::V1DeleteNamespaceResponse;

/// Reports the tenant, masked key, scopes, plan, and account state.
pub type WhoAmIResponse = generated::V1WhoAmIResponse;
pub type WhoAmIKey = generated::V1WhoAmIKey;
/// One embedding model a schema may name on this deployment.
pub type EmbeddingModel = generated::V1EmbeddingModel;
pub type ListEmbeddingModelsResponse = generated::V1ListEmbeddingModelsResponse;
pub type GetSchemaResponse = generated::V1GetNamespaceSchemaResponse;
pub type PutSchemaResponse = generated::V1PutNamespaceSchemaResponse;
pub type PutShardsBody = generated::KoshaServicePutShardsBody;
pub type PutShardsResponse = generated::V1PutShardsResponse;

pub type IndexDocumentsBody = generated::KoshaServiceIndexDocumentsBody;
pub type IndexDocumentsResponse = generated::V1IndexDocumentsResponse;
pub type ReplaceDocumentsBody = generated::KoshaServiceReplaceDocumentsBody;
pub type ReplaceDocumentsResponse = generated::V1ReplaceDocumentsResponse;
pub type ExistsBody = generated::KoshaServiceExistsBody;
pub type ExistsResponse = generated::V1ExistsResponse;
pub type DeleteByQueryRequest = generated::KoshaServiceDeleteByQueryBody;
pub type DeleteByQueryResponse = generated::V1DeleteByQueryResponse;
pub type FlushResponse = generated::V1FlushResponse;
pub type StatsResponse = generated::V1GetStatsResponse;

/// The body of a native search; `query_text` is required (`""` for none).
pub type SearchRequest = generated::KoshaServiceSearchBody;
pub type SearchResponse = generated::V1SearchResponse;
/// One wire search result hit.
pub type Hit = generated::V1ScoredDocument;

/// The body of every non-2xx server response (`docs/api/errors.md`).
pub type ErrorResponse = generated::V1ErrorResponse;

/// Wire field value type constants.
pub const FIELD_TYPE_TEXT: &str = generated::V1_FIELD_FIELD_TYPE_TEXT;
pub const FIELD_TYPE_KEYWORD: &str = generated::V1_FIELD_FIELD_TYPE_KEYWORD;
pub const FIELD_TYPE_INTEGER: &str = generated::V1_FIELD_FIELD_TYPE_INTEGER;
pub const FIELD_TYPE_FLOAT: &str = generated::V1_FIELD_FIELD_TYPE_FLOAT;
pub const FIELD_TYPE_DATE: &str = generated::V1_FIELD_FIELD_TYPE_DATE;
pub const FIELD_TYPE_BOOLEAN: &str = generated::V1_FIELD_FIELD_TYPE_BOOLEAN;
pub const FIELD_TYPE_VECTOR: &str = generated::V1_FIELD_FIELD_TYPE_VECTOR;
pub const FIELD_TYPE_GEO_POINT: &str = generated::V1_FIELD_FIELD_TYPE_GEO_POINT;

/// Search mode constants.
pub const MODE_LEXICAL: &str = generated::KOSHA_SERVICE_SEARCH_BODY_MODE_LEXICAL;
pub const MODE_SEMANTIC: &str = generated::KOSHA_SERVICE_SEARCH_BODY_MODE_SEMANTIC;
pub const MODE_HYBRID: &str = generated::KOSHA_SERVICE_SEARCH_BODY_MODE_HYBRID;

/// Default operator constants.
pub const DEFAULT_OPERATOR_AND: &str = generated::V1_NAMESPACE_SCHEMA_DEFAULT_OPERATOR_AND;
pub const DEFAULT_OPERATOR_OR: &str = generated::V1_NAMESPACE_SCHEMA_DEFAULT_OPERATOR_OR;

/// Strongly-typed field type for declared ordinary-document type overrides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FieldType {
    Text,
    Keyword,
    Integer,
    Float,
    Date,
    Boolean,
    Vector,
    GeoPoint,
}

impl FieldType {
    /// Returns the wire PascalCase name (`"Text"`, `"Keyword"`, ...).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => FIELD_TYPE_TEXT,
            Self::Keyword => FIELD_TYPE_KEYWORD,
            Self::Integer => FIELD_TYPE_INTEGER,
            Self::Float => FIELD_TYPE_FLOAT,
            Self::Date => FIELD_TYPE_DATE,
            Self::Boolean => FIELD_TYPE_BOOLEAN,
            Self::Vector => FIELD_TYPE_VECTOR,
            Self::GeoPoint => FIELD_TYPE_GEO_POINT,
        }
    }

    /// Parses either lowercase/hyphenated (`"geo_point"`, `"geo-point"`) or wire PascalCase (`"GeoPoint"`).
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().replace('-', "_").as_str() {
            "text" => Some(Self::Text),
            "keyword" => Some(Self::Keyword),
            "integer" => Some(Self::Integer),
            "float" => Some(Self::Float),
            "date" => Some(Self::Date),
            "boolean" => Some(Self::Boolean),
            "vector" => Some(Self::Vector),
            "geo_point" | "geopoint" => Some(Self::GeoPoint),
            _ => None,
        }
    }
}

impl std::fmt::Display for FieldType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
