//! Ordinary-document namespace facade (`clients/SDK.md`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use reqwest::Method;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::bulk::{BulkOptions, BulkResult};
use crate::client::{encode_path_segment, CallOptions};
use crate::documents::{
    decode_search, decode_wire_hit, encode_document, normalize_types, Doc, SearchDiagnostics,
    SearchHit, SearchResult, WireHit,
};
use crate::errors::{KoshaError, Result};
use crate::filters::Filter;
use crate::native::NativeNamespace;
use crate::paginate::{NativeSearchPaginator, DEFAULT_PAGE_SIZE};
use crate::types::{
    ExistsResponse, FieldType, FlushResponse, NamespaceSchema, PutSchemaResponse,
    PutShardsResponse, SearchRequest, StatsResponse, DEFAULT_OPERATOR_OR,
};

/// Maximum concurrency permitted for [`Namespace::search_many`].
pub const MAX_SEARCH_MANY_CONCURRENCY: usize = 32;

/// Read freshness: [`Consistency::Strong`] (default) or [`Consistency::Eventual`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Consistency {
    Strong,
    Eventual,
}

impl Consistency {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Strong => "strong",
            Self::Eventual => "eventual",
        }
    }
}

/// How the words of a lexical search combine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryOperator {
    And,
    Or,
}

impl QueryOperator {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::And => "and",
            Self::Or => "or",
        }
    }
}

/// Returns a namespace schema preset for agent memory and natural-language
/// questions: standard tokenizing, English stopwords, stemming, and match-any
/// (`"or"`) default operator.
pub fn natural_language_schema() -> NamespaceSchema {
    NamespaceSchema {
        default_analyzer: Some(vec![
            "standard".to_string(),
            "stop".to_string(),
            "stem".to_string(),
        ]),
        default_operator: Some(DEFAULT_OPERATOR_OR.to_string()),
        ..Default::default()
    }
}

/// Configuration for a [`Namespace`] handle.
#[derive(Debug, Clone, Default)]
pub struct NamespaceOptions {
    pub types: HashMap<String, String>,
    pub consistency: Option<Consistency>,
}

impl NamespaceOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_type(mut self, field: impl Into<String>, kind: impl Into<String>) -> Self {
        self.types.insert(field.into(), kind.into());
        self
    }

    pub fn with_types<I, K, V>(mut self, types: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        for (k, v) in types {
            self.types.insert(k.into(), v.into());
        }
        self
    }

    pub fn with_consistency(mut self, consistency: Consistency) -> Self {
        self.consistency = Some(consistency);
        self
    }
}

/// Immutable, `Clone` + `Send + Sync` handle on one namespace that reads and
/// writes ordinary documents (`clients/SDK.md`). Creating one sends nothing.
#[derive(Debug, Clone)]
pub struct Namespace {
    native: NativeNamespace,
    cfg: NamespaceOptions,
    types: Arc<HashMap<String, FieldType>>,
    init_err: Option<String>,
}

impl Namespace {
    pub(crate) fn new(native: NativeNamespace, cfg: NamespaceOptions) -> Self {
        let mut init_err = None;
        let types = match normalize_types(&cfg.types) {
            Ok(t) => t,
            Err(KoshaError::Config(msg)) => {
                init_err = Some(msg);
                HashMap::new()
            }
            Err(e) => {
                init_err = Some(e.to_string());
                HashMap::new()
            }
        };
        if init_err.is_none() && native.name().is_empty() {
            init_err = Some("namespace name is empty".to_string());
        }
        Self {
            native,
            cfg,
            types: Arc::new(types),
            init_err,
        }
    }

    /// Returns the namespace name.
    pub fn name(&self) -> &str {
        self.native.name()
    }

    /// Returns the wire-level handle for raw field arrays and native requests.
    pub fn native(&self) -> &NativeNamespace {
        &self.native
    }

    /// Returns a new handle merging `opts` onto this handle's options.
    pub fn with_options(&self, opts: NamespaceOptions) -> Self {
        let mut merged = self.cfg.clone();
        for (k, v) in opts.types {
            merged.types.insert(k, v);
        }
        if opts.consistency.is_some() {
            merged.consistency = opts.consistency;
        }
        Self::new(self.native.clone(), merged)
    }

    fn check_init(&self) -> Result<()> {
        if let Some(ref msg) = self.init_err {
            return Err(KoshaError::config(msg.clone()));
        }
        Ok(())
    }

    async fn run_search(
        &self,
        mut body: Map<String, Value>,
        opts: Option<&CallOptions>,
    ) -> Result<SearchResult> {
        self.check_init()?;
        if let Some(c) = self.cfg.consistency {
            body.entry("consistency".to_string())
                .or_insert_with(|| Value::String(c.as_str().to_string()));
        }
        let raw = self
            .native
            .do_bytes(Method::POST, "search", Some(&Value::Object(body)), opts)
            .await?;
        decode_search(&raw)
    }

    /// Creates the namespace. When `exist_ok` is `true`, an existing namespace
    /// returns `Ok(false)` instead of an error.
    pub async fn create(
        &self,
        schema: Option<NamespaceSchema>,
        exist_ok: bool,
        opts: Option<&CallOptions>,
    ) -> Result<bool> {
        self.check_init()?;
        match self
            .native
            .client()
            .create_namespace(self.name(), schema, opts)
            .await
        {
            Ok(_) => Ok(true),
            Err(err) if exist_ok && err.is_conflict() => Ok(false),
            Err(err) => Err(err),
        }
    }

    /// Declares field types and embedding configuration; repeatable.
    pub async fn put_schema(
        &self,
        schema: &NamespaceSchema,
        opts: Option<&CallOptions>,
    ) -> Result<PutSchemaResponse> {
        self.check_init()?;
        self.native.put_schema(schema, opts).await
    }

    /// Configures the shard count (`1..=256`) before the first write.
    pub async fn set_shards(
        &self,
        shards: i64,
        opts: Option<&CallOptions>,
    ) -> Result<PutShardsResponse> {
        self.check_init()?;
        self.native.set_shards(shards, opts).await
    }

    /// Writes whole documents: each replaces any stored document with its id.
    pub async fn upsert(&self, docs: &[Doc], opts: Option<&CallOptions>) -> Result<i64> {
        self.write("documents", docs, false, opts).await
    }

    /// Merges the given fields into stored documents; omitted fields are kept.
    pub async fn update(&self, docs: &[Doc], opts: Option<&CallOptions>) -> Result<i64> {
        self.write("replace", docs, true, opts).await
    }

    async fn write(
        &self,
        action: &str,
        docs: &[Doc],
        partial: bool,
        opts: Option<&CallOptions>,
    ) -> Result<i64> {
        self.check_init()?;
        let mut wire = Vec::with_capacity(docs.len());
        for doc in docs {
            wire.push(encode_document(doc, &self.types, partial)?);
        }
        #[derive(Deserialize)]
        struct WriteResp {
            #[serde(default)]
            indexed_count: Option<i64>,
        }
        let count = wire.len() as i64;
        let body = json!({ "documents": wire });
        let r: WriteResp = self
            .native
            .do_request(Method::POST, action, Some(&body), opts)
            .await?;
        Ok(r.indexed_count.unwrap_or(count))
    }

    /// Upserts any number of ordinary documents in capped batches.
    pub async fn bulk_upsert<I>(
        &self,
        docs: I,
        opts: BulkOptions,
        call_opts: Option<CallOptions>,
    ) -> Result<BulkResult>
    where
        I: IntoIterator<Item = Doc>,
    {
        self.check_init()?;
        let mut wire = Vec::new();
        for d in docs {
            wire.push(encode_document(&d, &self.types, false)?);
        }
        self.native.bulk_index(wire, opts, call_opts).await
    }

    /// Deletes documents by id.
    pub async fn delete(&self, ids: &[&str], opts: Option<&CallOptions>) -> Result<i64> {
        validate_id_list(ids)?;
        self.delete_where(json!({ "terms": { "id": ids } }), opts)
            .await
    }

    /// Deletes every document matching `filter`.
    pub async fn delete_where(&self, filter: Filter, opts: Option<&CallOptions>) -> Result<i64> {
        self.check_init()?;
        if !filter.as_object().is_some_and(|m| !m.is_empty()) {
            return Err(KoshaError::config("delete_where needs a non-empty filter"));
        }
        #[derive(Deserialize)]
        struct DelResp {
            #[serde(default)]
            deleted: i64,
        }
        let body = json!({ "filter": filter });
        let r: DelResp = self
            .native
            .do_request(Method::POST, "delete", Some(&body), opts)
            .await?;
        Ok(r.deleted)
    }

    /// Persists buffered writes now. Never needed before a strong read.
    pub async fn flush(&self, opts: Option<&CallOptions>) -> Result<FlushResponse> {
        self.check_init()?;
        self.native.flush(opts).await
    }

    /// Reports the namespace's document count and storage stats.
    pub async fn stats(&self, opts: Option<&CallOptions>) -> Result<StatsResponse> {
        self.check_init()?;
        self.native.stats(opts).await
    }

    /// Fetches a single stored document by id, or `Ok(None)` if not found.
    pub async fn get(&self, id: &str, opts: Option<&CallOptions>) -> Result<Option<Doc>> {
        if id.is_empty() {
            return Err(KoshaError::config("id is empty"));
        }
        let mut body = Map::new();
        body.insert("query_text".to_string(), Value::String(String::new()));
        body.insert("filter".to_string(), json!({ "match_all": {} }));
        body.insert("max_results".to_string(), json!(1));
        body.insert("sort".to_string(), json!([{ "_id": { "order": "desc" } }]));
        body.insert("search_after".to_string(), json!([format!("{id}\0")]));
        let res = self.run_search(body, opts).await?;
        for hit in res.hits {
            if hit.id == id {
                return Ok(Some(hit.document));
            }
        }
        Ok(None)
    }

    /// Reports which of `ids` are stored.
    pub async fn exists(&self, ids: &[&str], opts: Option<&CallOptions>) -> Result<ExistsResponse> {
        self.check_init()?;
        validate_id_list(ids)?;
        let owned: Vec<String> = ids.iter().map(|s| (*s).to_string()).collect();
        self.native.exists(owned, opts).await
    }

    /// Runs a lexical (BM25) search; no embeddings needed.
    pub async fn search(
        &self,
        text: &str,
        options: SearchOptions,
        opts: Option<&CallOptions>,
    ) -> Result<SearchResult> {
        let body = search_body(text, &options)?;
        self.run_search(body, opts).await
    }

    /// Runs a kNN semantic search on `field`.
    pub async fn semantic_search(
        &self,
        field: &str,
        options: SemanticOptions,
        opts: Option<&CallOptions>,
    ) -> Result<SearchResult> {
        let k = if options.k == 0 { 10 } else { options.k };
        let mut body = search_body(
            "",
            &SearchOptions {
                limit: Some(k),
                select: options.select,
                rerank: options.rerank,
                consistency: options.consistency,
                ..Default::default()
            },
        )?;
        body.remove("filter");
        let knn = knn_clause(
            field,
            options.text.as_deref(),
            options.vector.as_deref(),
            k,
            options.num_candidates,
            options.filter,
        )?;
        body.insert("knn".to_string(), knn);
        body.insert("mode".to_string(), Value::String("semantic".to_string()));
        self.run_search(body, opts).await
    }

    /// Fuses lexical and kNN results with RRF.
    pub async fn hybrid_search(
        &self,
        text: &str,
        field: &str,
        options: HybridOptions,
        opts: Option<&CallOptions>,
    ) -> Result<SearchResult> {
        if text.is_empty() {
            return Err(KoshaError::config("hybrid search needs the lexical text"));
        }
        let mut body = search_body(
            text,
            &SearchOptions {
                limit: options.limit,
                filter: options.filter.clone(),
                select: options.select,
                rerank: options.rerank,
                consistency: options.consistency,
                ..Default::default()
            },
        )?;
        let semantic_text = if options.vector.is_none() {
            Some(
                options
                    .semantic_text
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .unwrap_or(text),
            )
        } else {
            None
        };
        let k = if options.k == 0 { 50 } else { options.k };
        let knn = knn_clause(
            field,
            semantic_text,
            options.vector.as_deref(),
            k,
            None,
            options.filter,
        )?;
        body.insert("knn".to_string(), knn);
        body.insert("mode".to_string(), Value::String("hybrid".to_string()));
        if let Some(rc) = options.rank_constant {
            if rc > 0 {
                body.insert(
                    "rank".to_string(),
                    json!({ "rrf": { "rank_constant": rc } }),
                );
            }
        }
        self.run_search(body, opts).await
    }

    /// Counts documents matching `filter` (`None`: all).
    pub async fn count(
        &self,
        filter: Option<Filter>,
        exact: bool,
        opts: Option<&CallOptions>,
    ) -> Result<CountResult> {
        let mut body = search_body(
            "",
            &SearchOptions {
                filter,
                limit: Some(0),
                ..Default::default()
            },
        )?;
        body.insert("exact_total_hits".to_string(), Value::Bool(exact));
        let r = self.run_search(body, opts).await?;
        Ok(CountResult {
            count: r.total,
            exact: r.total_exact,
            diagnostics: r.diagnostics,
        })
    }

    /// Runs named aggregations over documents matching `filter` (`None`: all).
    pub async fn aggregate(
        &self,
        aggs: BTreeMap<String, Filter>,
        filter: Option<Filter>,
        opts: Option<&CallOptions>,
    ) -> Result<SearchResult> {
        if aggs.is_empty() {
            return Err(KoshaError::config("aggregate needs named aggregations"));
        }
        let mut body = search_body(
            "",
            &SearchOptions {
                filter,
                limit: Some(0),
                ..Default::default()
            },
        )?;
        body.insert("aggs".to_string(), json!(aggs));
        self.run_search(body, opts).await
    }

    /// Iterates every matching hit by stable cursor (`search_after`).
    /// Rejects `offset`, `rerank`, and `highlight`.
    pub fn iterate(
        &self,
        text: &str,
        mut options: SearchOptions,
        page_size: usize,
        call_opts: Option<CallOptions>,
    ) -> SearchHitPaginator {
        if let Err(err) = self.check_init() {
            return SearchHitPaginator::from_error(err);
        }
        if options.offset.unwrap_or(0) != 0
            || options.rerank.is_some()
            || !options.highlight.is_empty()
        {
            return SearchHitPaginator::from_error(KoshaError::config(
                "iterate pages with a cursor; offset, rerank and highlight are not supported (use search)",
            ));
        }
        let ps = if page_size == 0 {
            DEFAULT_PAGE_SIZE
        } else {
            page_size
        };
        options.limit = Some(ps);
        if options.consistency.is_none() {
            options.consistency = self.cfg.consistency;
        }
        let body = match search_body(text, &options) {
            Ok(b) => b,
            Err(err) => return SearchHitPaginator::from_error(err),
        };
        let req: SearchRequest = match serde_json::from_value(Value::Object(body)) {
            Ok(r) => r,
            Err(e) => {
                return SearchHitPaginator::from_error(KoshaError::config(format!(
                    "building iterate request: {e}"
                )))
            }
        };
        SearchHitPaginator {
            inner: Some(self.native.search_all(req, ps, call_opts)),
            init_err: None,
        }
    }

    /// Runs independent searches concurrently with bounded client-side fan-out
    /// (at most [`MAX_SEARCH_MANY_CONCURRENCY`]). Outcomes return in input order;
    /// one failed query returns its error in place without failing the others.
    pub async fn search_many(
        &self,
        queries: Vec<SearchQuery>,
        concurrency: usize,
        call_opts: Option<CallOptions>,
    ) -> Result<Vec<SearchOutcome>> {
        self.check_init()?;
        let conc = if concurrency == 0 { 4 } else { concurrency };
        if conc > MAX_SEARCH_MANY_CONCURRENCY {
            return Err(KoshaError::config(format!(
                "concurrency is at most {MAX_SEARCH_MANY_CONCURRENCY}"
            )));
        }
        let mut bodies = Vec::with_capacity(queries.len());
        for q in queries {
            bodies.push(search_body(&q.text, &q.options)?);
        }

        let sem = Arc::new(Semaphore::new(conc));
        let mut tasks = JoinSet::new();
        let total = bodies.len();

        for (index, body) in bodies.into_iter().enumerate() {
            let permit = Arc::clone(&sem)
                .acquire_owned()
                .await
                .map_err(|_| KoshaError::config("search_many semaphore closed"))?;
            let ns = self.clone();
            let opts = call_opts.clone();
            tasks.spawn(async move {
                let res = ns.run_search(body, opts.as_ref()).await;
                drop(permit);
                (index, res)
            });
        }

        let mut slots: Vec<Option<SearchOutcome>> = (0..total).map(|_| None).collect();
        while let Some(joined) = tasks.join_next().await {
            if let Ok((index, outcome)) = joined {
                slots[index] = Some(SearchOutcome { index, outcome });
            }
        }

        Ok(slots
            .into_iter()
            .enumerate()
            .map(|(index, opt)| {
                opt.unwrap_or_else(|| SearchOutcome {
                    index,
                    outcome: Err(KoshaError::config("search_many task cancelled")),
                })
            })
            .collect())
    }

    /// Creates a copy-on-write branch and returns its handle.
    pub async fn create_branch(&self, name: &str, opts: Option<&CallOptions>) -> Result<Namespace> {
        self.check_init()?;
        if name.is_empty() {
            return Err(KoshaError::config("branch name is empty"));
        }
        let body = json!({ "name": name });
        let _ = self
            .native
            .do_bytes(Method::POST, "branch", Some(&body), opts)
            .await?;
        Ok(Namespace::new(
            self.native.client().native_namespace(name),
            self.cfg.clone(),
        ))
    }

    /// Lists the namespace's branches.
    pub async fn list_branches(&self, opts: Option<&CallOptions>) -> Result<Vec<Value>> {
        self.check_init()?;
        #[derive(Deserialize)]
        struct BranchesResp {
            #[serde(default)]
            branches: Vec<Value>,
        }
        let r: BranchesResp = self
            .native
            .do_request::<(), _>(Method::GET, "branches", None, opts)
            .await?;
        Ok(r.branches)
    }

    /// Deletes this namespace, which must be a branch.
    pub async fn delete_branch(&self, opts: Option<&CallOptions>) -> Result<()> {
        self.check_init()?;
        let path = format!("/v1/namespaces/{}/branch", encode_path_segment(self.name()));
        self.native
            .client()
            .request_empty::<()>(Method::DELETE, &path, None, opts)
            .await
    }
}

/// Async paginator yielding normalized [`SearchHit`] values from [`Namespace::iterate`].
pub struct SearchHitPaginator {
    inner: Option<NativeSearchPaginator>,
    init_err: Option<KoshaError>,
}

impl SearchHitPaginator {
    fn from_error(err: KoshaError) -> Self {
        Self {
            inner: None,
            init_err: Some(err),
        }
    }

    /// Returns the next normalized [`SearchHit`], or `None` when done.
    pub async fn next_hit(&mut self) -> Option<Result<SearchHit>> {
        if let Some(err) = self.init_err.take() {
            return Some(Err(err));
        }
        let inner = self.inner.as_mut()?;
        let wire_hit = match inner.next_hit().await? {
            Ok(h) => h,
            Err(e) => return Some(Err(e)),
        };
        let raw = match serde_json::to_vec(&wire_hit) {
            Ok(r) => r,
            Err(e) => {
                return Some(Err(KoshaError::config(format!(
                    "decoding paginated hit: {e}"
                ))))
            }
        };
        match serde_json::from_slice::<WireHit>(&raw) {
            Ok(w) => Some(Ok(decode_wire_hit(w))),
            Err(e) => Some(Err(KoshaError::config(format!(
                "decoding paginated hit: {e}"
            )))),
        }
    }

    /// Collects all remaining hits into a `Vec`.
    pub async fn collect_all(mut self) -> Result<Vec<SearchHit>> {
        let mut out = Vec::new();
        while let Some(item) = self.next_hit().await {
            out.push(item?);
        }
        Ok(out)
    }
}

/// Shapes a lexical search (`Namespace::search`). Default is 10 hits by relevance.
#[derive(Debug, Clone, Default)]
pub struct SearchOptions {
    pub filter: Option<Filter>,
    /// Restricts the query to these Text fields, optionally boosted (`"title^2"`).
    pub fields: Option<Vec<String>>,
    /// Returns only these stored fields.
    pub select: Option<Vec<String>>,
    /// Number of hits (`None`: 10; `Some(0)`: no hits).
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    /// Sort keys: `"field"` (asc) or `"-field"` (desc).
    pub sort: Vec<String>,
    pub highlight: Vec<String>,
    /// `[pre, post]` tags around highlighted terms. Requires `highlight`.
    pub highlight_tags: Option<(String, String)>,
    pub operator: Option<QueryOperator>,
    pub rerank: Option<Map<String, Value>>,
    pub consistency: Option<Consistency>,
    pub exact_total: bool,
    pub timings: bool,
}

/// Shapes a kNN query (`Namespace::semantic_search`). Provide exactly one of `text` or `vector`.
#[derive(Debug, Clone, Default)]
pub struct SemanticOptions {
    pub text: Option<String>,
    pub vector: Option<Vec<f64>>,
    pub k: usize,
    pub num_candidates: Option<usize>,
    pub filter: Option<Filter>,
    pub select: Option<Vec<String>>,
    pub rerank: Option<Map<String, Value>>,
    pub consistency: Option<Consistency>,
}

/// Shapes a hybrid search (`Namespace::hybrid_search`).
#[derive(Debug, Clone, Default)]
pub struct HybridOptions {
    pub vector: Option<Vec<f64>>,
    pub semantic_text: Option<String>,
    pub k: usize,
    pub limit: Option<usize>,
    pub filter: Option<Filter>,
    pub select: Option<Vec<String>>,
    pub rerank: Option<Map<String, Value>>,
    pub rank_constant: Option<usize>,
    pub consistency: Option<Consistency>,
}

/// Match count returned by [`Namespace::count`].
#[derive(Debug, Clone, PartialEq)]
pub struct CountResult {
    pub count: i64,
    /// `false` when `count` is a lower bound.
    pub exact: bool,
    pub diagnostics: SearchDiagnostics,
}

/// One query passed to [`Namespace::search_many`].
#[derive(Debug, Clone, Default)]
pub struct SearchQuery {
    pub text: String,
    pub options: SearchOptions,
}

/// One outcome of [`Namespace::search_many`], returned in input order.
#[derive(Debug)]
pub struct SearchOutcome {
    pub index: usize,
    pub outcome: Result<SearchResult>,
}

fn validate_id_list(ids: &[&str]) -> Result<()> {
    if ids.is_empty() {
        return Err(KoshaError::config("pass at least one id"));
    }
    for id in ids {
        if id.is_empty() {
            return Err(KoshaError::config("ids must be non-empty"));
        }
    }
    Ok(())
}

/// Builds the native `/v1` search request JSON object for `text` and `o`.
pub fn search_body(text: &str, o: &SearchOptions) -> Result<Map<String, Value>> {
    let limit = o.limit.unwrap_or(10);
    let mut b = Map::new();
    b.insert("query_text".to_string(), Value::String(text.to_string()));
    b.insert("max_results".to_string(), json!(limit));

    if let Some(ref filter) = o.filter {
        b.insert("filter".to_string(), filter.clone());
    } else if text.is_empty() {
        b.insert("filter".to_string(), json!({ "match_all": {} }));
    }

    if let Some(ref fields) = o.fields {
        b.insert("fields".to_string(), json!(fields));
    }
    if let Some(ref select) = o.select {
        b.insert("source_includes".to_string(), json!(select));
    }
    if let Some(offset) = o.offset {
        if offset > 0 {
            b.insert("from".to_string(), json!(offset));
        }
    }
    if !o.sort.is_empty() {
        let mut sorts = Vec::with_capacity(o.sort.len());
        for s in &o.sort {
            if s.is_empty() || s == "-" {
                return Err(KoshaError::config("empty sort field"));
            }
            let (field, order) = if let Some(rest) = s.strip_prefix('-') {
                (rest, "desc")
            } else {
                (s.as_str(), "asc")
            };
            sorts.push(json!({ field: { "order": order } }));
        }
        b.insert("sort".to_string(), Value::Array(sorts));
    }
    if !o.highlight.is_empty() {
        let mut hf = Map::new();
        for h in &o.highlight {
            hf.insert(h.clone(), json!({}));
        }
        let mut hl = Map::new();
        hl.insert("fields".to_string(), Value::Object(hf));
        if let Some((ref pre, ref post)) = o.highlight_tags {
            hl.insert("pre_tags".to_string(), json!([pre]));
            hl.insert("post_tags".to_string(), json!([post]));
        }
        b.insert("highlight".to_string(), Value::Object(hl));
    } else if o.highlight_tags.is_some() {
        return Err(KoshaError::config(
            "highlight_tags needs highlight (the fields to highlight)",
        ));
    }
    if let Some(op) = o.operator {
        b.insert(
            "operator".to_string(),
            Value::String(op.as_str().to_string()),
        );
    }
    if let Some(ref rerank) = o.rerank {
        for k in rerank.keys() {
            if !matches!(
                k.as_str(),
                "provider" | "model" | "field" | "query" | "top_n" | "timeout_ms"
            ) {
                return Err(KoshaError::config(format!(
                    "rerank: unsupported option {k:?}"
                )));
            }
        }
        b.insert("rerank".to_string(), Value::Object(rerank.clone()));
    }
    if let Some(c) = o.consistency {
        b.insert(
            "consistency".to_string(),
            Value::String(c.as_str().to_string()),
        );
    }
    if o.exact_total {
        b.insert("exact_total_hits".to_string(), Value::Bool(true));
    }
    if o.timings {
        b.insert("timings".to_string(), Value::Bool(true));
    }
    Ok(b)
}

fn knn_clause(
    field: &str,
    text: Option<&str>,
    vector: Option<&[f64]>,
    k: usize,
    num_candidates: Option<usize>,
    filter: Option<Filter>,
) -> Result<Value> {
    if field.is_empty() {
        return Err(KoshaError::config(
            "semantic search needs the vector field name",
        ));
    }
    let has_text = text.is_some_and(|s| !s.is_empty());
    let has_vec = vector.is_some();
    if has_text == has_vec {
        return Err(KoshaError::config(
            "semantic search needs exactly one of text (embedded by the namespace's configured model) and vector",
        ));
    }
    if k < 1 {
        return Err(KoshaError::config("k must be >= 1"));
    }
    let mut c = Map::new();
    c.insert("field".to_string(), Value::String(field.to_string()));
    c.insert("k".to_string(), json!(k));
    if let Some(t) = text.filter(|s| !s.is_empty()) {
        c.insert("query_text".to_string(), Value::String(t.to_string()));
    } else if let Some(v) = vector {
        c.insert("vector".to_string(), json!(v));
    }
    if let Some(nc) = num_candidates {
        if nc > 0 {
            c.insert("num_candidates".to_string(), json!(nc));
        }
    }
    if let Some(f) = filter {
        c.insert("filter".to_string(), f);
    }
    Ok(Value::Object(c))
}
