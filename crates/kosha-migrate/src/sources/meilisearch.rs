//! Meilisearch source connector (`--from meilisearch`, #967).
//!
//! Exports index settings (`searchableAttributes`, `filterableAttributes`,
//! `sortableAttributes`, `synonyms`) via `GET /indexes/{uid}/settings`, maps
//! synonyms into a Kosha #947 synonym set referenced by
//! `default_search_analyzer`, and streams documents via paginated
//! `GET /indexes/{uid}/documents?limit=...&offset=...` with direct-offset resume.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use kosha_core::synonyms::validate_and_normalize_rules;
use kosha_core::{Document, DocumentId, FieldType};
use serde_json::Value;

use crate::connector::{
    FieldMappingInfo, InspectReport, MigrateError, Partition, PartitionReadSummary, RecordError,
    SourceConnector,
};
use crate::schema::{
    field_schema_for, infer_json_value_type, json_value_to_fields, FieldMappingConfig,
};
use crate::sources::http_util::{
    json_id_to_string, parse_dense_vector_field, sanitize_synonym_set_name, SourceHttpClient,
};

const DEFAULT_PAGE_SIZE: usize = 250;

/// Configuration for [`MeilisearchConnector`].
#[derive(Debug, Clone)]
pub struct MeilisearchConfig {
    pub url: String,
    pub index_uid: String,
    pub api_key: Option<String>,
    pub page_size: usize,
    /// Optional target Kosha synonym set name (defaults to `<index_uid>-synonyms`).
    pub synonym_set_name: Option<String>,
    pub timeout: Duration,
    pub mapping: FieldMappingConfig,
}

impl MeilisearchConfig {
    pub fn new(
        url: impl Into<String>,
        index_uid: impl Into<String>,
        mapping: FieldMappingConfig,
    ) -> Self {
        Self {
            url: url.into(),
            index_uid: index_uid.into(),
            api_key: None,
            page_size: DEFAULT_PAGE_SIZE,
            synonym_set_name: None,
            timeout: Duration::from_secs(120),
            mapping,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct MeiliMeta {
    primary_key: Option<String>,
    num_docs: Option<u64>,
    searchable_all: bool,
    searchable: BTreeSet<String>,
    filterable: BTreeSet<String>,
    sortable: BTreeSet<String>,
    synonyms: BTreeMap<String, Vec<String>>,
    field_names: BTreeSet<String>,
}

pub struct MeilisearchConnector {
    cfg: MeilisearchConfig,
    http: SourceHttpClient,
}

impl MeilisearchConnector {
    pub fn new(cfg: MeilisearchConfig) -> Result<Self, MigrateError> {
        if cfg.url.trim().is_empty() {
            return Err(MigrateError::Config(
                "Meilisearch URL must not be empty".into(),
            ));
        }
        if cfg.index_uid.trim().is_empty() {
            return Err(MigrateError::Config(
                "Meilisearch index UID is required (pass --source-collection)".into(),
            ));
        }
        let mut headers = vec![("content-type".to_string(), "application/json".to_string())];
        if let Some(key) = &cfg.api_key {
            headers.push(("Authorization".to_string(), format!("Bearer {key}")));
        }
        let http = SourceHttpClient::new(&cfg.url, headers, cfg.timeout)?;
        Ok(Self { cfg, http })
    }

    fn index_path(&self) -> String {
        format!("/indexes/{}", urlencoding::encode(&self.cfg.index_uid))
    }

    fn fetch_meta(&self) -> Result<MeiliMeta, MigrateError> {
        let mut meta = MeiliMeta {
            searchable_all: true,
            ..Default::default()
        };

        if let Ok(info) = self.http.get_json(&self.index_path()) {
            meta.primary_key = info
                .get("primaryKey")
                .and_then(Value::as_str)
                .map(str::to_string);
        }

        let settings = self
            .http
            .get_json(&format!("{}/settings", self.index_path()))?;
        if let Some(arr) = settings
            .get("searchableAttributes")
            .and_then(Value::as_array)
        {
            let vals: Vec<String> = arr
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect();
            meta.searchable_all = vals.iter().any(|s| s == "*");
            for v in vals {
                if v != "*" {
                    meta.searchable.insert(v);
                }
            }
        }
        if let Some(arr) = settings
            .get("filterableAttributes")
            .and_then(Value::as_array)
        {
            for v in arr.iter().filter_map(Value::as_str) {
                meta.filterable.insert(v.to_string());
            }
        }
        if let Some(arr) = settings.get("sortableAttributes").and_then(Value::as_array) {
            for v in arr.iter().filter_map(Value::as_str) {
                meta.sortable.insert(v.to_string());
            }
        }
        if let Some(syn_map) = settings.get("synonyms").and_then(Value::as_object) {
            for (k, v) in syn_map {
                let targets: Vec<String> = v
                    .as_array()
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default();
                if !targets.is_empty() {
                    meta.synonyms.insert(k.clone(), targets);
                }
            }
        }

        if let Ok(stats) = self.http.get_json(&format!("{}/stats", self.index_path())) {
            meta.num_docs = stats.get("numberOfDocuments").and_then(Value::as_u64);
            if let Some(dist) = stats.get("fieldDistribution").and_then(Value::as_object) {
                for k in dist.keys() {
                    meta.field_names.insert(k.clone());
                }
            }
        }

        Ok(meta)
    }

    fn fetch_documents_page(&self, offset: u64, limit: usize) -> Result<Vec<Value>, MigrateError> {
        let path = format!(
            "{}/documents?limit={}&offset={}",
            self.index_path(),
            limit.max(1),
            offset
        );
        let resp = self.http.get_json(&path)?;
        if let Some(arr) = resp.get("results").and_then(Value::as_array) {
            Ok(arr.clone())
        } else if let Some(arr) = resp.as_array() {
            Ok(arr.clone())
        } else {
            Ok(Vec::new())
        }
    }

    fn effective_id_col<'a>(&'a self, meta: &'a MeiliMeta) -> &'a str {
        if let Some(pk) = &meta.primary_key {
            if self.cfg.mapping.id_column.as_deref() == Some("id")
                || self.cfg.mapping.id_column.is_none()
            {
                return pk.as_str();
            }
        }
        self.cfg.mapping.id_col()
    }

    fn resolve_field_type(
        &self,
        src_name: &str,
        target_name: &str,
        val: &Value,
        meta: &MeiliMeta,
    ) -> FieldType {
        if let Some(explicit) = self.cfg.mapping.explicit_type(src_name, target_name) {
            return explicit;
        }
        if src_name == "_geo" {
            return FieldType::GeoPoint;
        }
        let inferred = infer_json_value_type(val, self.cfg.mapping.min_vector_dim)
            .map(|(ft, _)| ft)
            .unwrap_or(FieldType::Text);

        // String fields marked filterable/sortable (and not explicitly searchable)
        // map to Keyword for exact filtering and sorting in Kosha.
        if inferred == FieldType::Text {
            let is_searchable = meta.searchable_all || meta.searchable.contains(src_name);
            let is_filter_or_sort =
                meta.filterable.contains(src_name) || meta.sortable.contains(src_name);
            if is_filter_or_sort && !is_searchable {
                return FieldType::Keyword;
            }
        }
        inferred
    }

    fn doc_to_kosha(
        &self,
        raw: &Value,
        meta: &MeiliMeta,
        offset: u64,
    ) -> Result<Document, RecordError> {
        let obj = raw.as_object().ok_or_else(|| {
            RecordError::new(None, "Meilisearch document is not a JSON object", None)
        })?;

        let id_col = self.effective_id_col(meta);
        let id = obj
            .get(id_col)
            .and_then(json_id_to_string)
            .unwrap_or_else(|| format!("{}-{offset}", self.cfg.index_uid));

        let mut fields = Vec::new();
        for (src_name, val) in obj {
            if src_name == id_col || val.is_null() {
                continue;
            }
            if src_name == "_vectors" {
                if let Some(vecs) = val.as_object() {
                    for (embedder, v) in vecs {
                        let vec_name = if embedder == "default" {
                            "vector"
                        } else {
                            embedder.as_str()
                        };
                        if !self.cfg.mapping.should_include(vec_name) {
                            continue;
                        }
                        if let Some(arr) = v.as_array() {
                            let target = self.cfg.mapping.target_name(vec_name);
                            let f = parse_dense_vector_field(target, arr).map_err(|reason| {
                                RecordError::new(Some(id.clone()), reason, None)
                            })?;
                            fields.push(f);
                        }
                    }
                }
                continue;
            }
            if !self.cfg.mapping.should_include(src_name) {
                continue;
            }
            let target = self.cfg.mapping.target_name(src_name);
            let ft = self.resolve_field_type(src_name, target, val, meta);
            let converted = json_value_to_fields(target, val, ft)
                .map_err(|reason| RecordError::new(Some(id.clone()), reason, None))?;
            fields.extend(converted);
        }

        Ok(Document {
            id: DocumentId(id),
            fields,
        })
    }
}

impl SourceConnector for MeilisearchConnector {
    fn kind(&self) -> &'static str {
        "meilisearch"
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        let meta = self.fetch_meta()?;
        let mut schema = self.cfg.mapping.explicit_schema.clone().unwrap_or_default();
        let mut fields_info = Vec::new();
        let mut warnings = Vec::new();
        let mut synonym_sets = BTreeMap::new();

        // Sample up to 20 documents to infer field types & vector dims.
        let sample = self.fetch_documents_page(0, 20).unwrap_or_default();
        let id_col = self.effective_id_col(&meta);
        let mut inferred: BTreeMap<String, (FieldType, Option<usize>)> = BTreeMap::new();

        for doc in &sample {
            let Some(obj) = doc.as_object() else {
                continue;
            };
            for (k, v) in obj {
                if k == id_col || v.is_null() {
                    continue;
                }
                if k == "_vectors" {
                    if let Some(vecs) = v.as_object() {
                        for (embedder, vec_val) in vecs {
                            let vec_name = if embedder == "default" {
                                "vector".to_string()
                            } else {
                                embedder.clone()
                            };
                            if let Some(arr) = vec_val.as_array() {
                                inferred
                                    .entry(vec_name)
                                    .or_insert((FieldType::Vector, Some(arr.len())));
                            }
                        }
                    }
                    continue;
                }
                if inferred.contains_key(k) {
                    continue;
                }
                let target = self.cfg.mapping.target_name(k);
                let ft = self.resolve_field_type(k, target, v, &meta);
                let dim = if ft == FieldType::Vector {
                    v.as_array().map(Vec::len)
                } else {
                    None
                };
                inferred.insert(k.clone(), (ft, dim));
            }
        }

        // Also include any field from `fieldDistribution` not seen in sample.
        for name in &meta.field_names {
            if name == id_col || name == "_vectors" || inferred.contains_key(name) {
                continue;
            }
            let ft = if name == "_geo" {
                FieldType::GeoPoint
            } else if (meta.filterable.contains(name) || meta.sortable.contains(name))
                && !meta.searchable_all
                && !meta.searchable.contains(name)
            {
                FieldType::Keyword
            } else {
                FieldType::Text
            };
            inferred.insert(name.clone(), (ft, None));
        }

        for (src_name, (ft, dim)) in inferred {
            if !self.cfg.mapping.should_include(&src_name) {
                continue;
            }
            let target = self.cfg.mapping.target_name(&src_name).to_string();
            let kosha_type = self
                .cfg
                .mapping
                .explicit_type(&src_name, &target)
                .unwrap_or(ft);
            if let Some(d) = dim {
                if kosha_type == FieldType::Vector && d > 0 {
                    schema.vector_dims.insert(target.clone(), d as u32);
                }
            }
            schema
                .fields
                .entry(target.clone())
                .or_insert_with(|| field_schema_for(kosha_type));
            fields_info.push(FieldMappingInfo {
                source_name: src_name,
                target_name: target,
                source_type: "meilisearch".to_string(),
                kosha_type,
                vector_dim: dim,
                note: None,
            });
        }

        // Convert Meilisearch synonyms to a Kosha #947 Solr synonym set.
        if !meta.synonyms.is_empty() {
            let raw_rules = meili_synonyms_to_solr(&meta.synonyms);
            if !raw_rules.is_empty() {
                let set_name = self
                    .cfg
                    .synonym_set_name
                    .as_deref()
                    .map(sanitize_synonym_set_name)
                    .unwrap_or_else(|| {
                        sanitize_synonym_set_name(&format!("{}-synonyms", self.cfg.index_uid))
                    });
                match validate_and_normalize_rules(&raw_rules) {
                    Ok((normalized, _)) => {
                        synonym_sets.insert(set_name.clone(), normalized);
                        if schema.default_search_analyzer.is_empty() {
                            schema.default_search_analyzer =
                                vec!["standard".to_string(), format!("synonym:{set_name}")];
                        }
                    }
                    Err(e) => {
                        warnings.push(format!(
                            "skipped Meilisearch synonyms due to Kosha rule validation error: {e}"
                        ));
                    }
                }
            }
        }

        let partitions = vec![Partition {
            id: format!("meilisearch:{}", self.cfg.index_uid),
            uri: format!("{}{}", self.http.base_url(), self.index_path()),
            sub_index: None,
            estimated_rows: meta.num_docs,
            estimated_bytes: None,
        }];

        Ok(InspectReport {
            source_kind: self.kind().to_string(),
            source_uri: format!("{}{}", self.http.base_url(), self.index_path()),
            partitions,
            estimated_rows: meta.num_docs,
            estimated_bytes: None,
            fields: fields_info,
            schema,
            synonym_sets,
            warnings,
        })
    }

    fn partitions(&self) -> Result<Vec<Partition>, MigrateError> {
        let meta = self.fetch_meta()?;
        Ok(vec![Partition {
            id: format!("meilisearch:{}", self.cfg.index_uid),
            uri: format!("{}{}", self.http.base_url(), self.index_path()),
            sub_index: None,
            estimated_rows: meta.num_docs,
            estimated_bytes: None,
        }])
    }

    fn read_partition(
        &self,
        _partition: &Partition,
        resume_after_offset: u64,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        let meta = self.fetch_meta()?;
        let page_size = self.cfg.page_size.max(1);
        let mut offset = resume_after_offset;
        let mut summary = PartitionReadSummary::default();

        loop {
            let docs = self.fetch_documents_page(offset, page_size)?;
            if docs.is_empty() {
                break;
            }
            let page_len = docs.len();
            for doc in &docs {
                offset += 1;
                let rec = self.doc_to_kosha(doc, &meta, offset);
                match &rec {
                    Ok(_) => summary.rows_read += 1,
                    Err(_) => summary.rows_failed += 1,
                }
                summary.last_offset = offset;
                if !on_record(offset, rec)? {
                    return Ok(summary);
                }
            }
            if page_len < page_size {
                break;
            }
        }

        Ok(summary)
    }
}

/// Convert Meilisearch `synonyms` map (`term -> [expansions]`) into Solr-format
/// rules compatible with Kosha #947. Symmetric pairs `(a -> [b], b -> [a])`
/// become equivalent rules (`a, b`); one-way entries become `a => a, b, c`.
fn meili_synonyms_to_solr(synonyms: &BTreeMap<String, Vec<String>>) -> Vec<String> {
    let mut rules = Vec::new();
    let mut emitted_pairs: BTreeSet<(String, String)> = BTreeSet::new();

    for (term, targets) in synonyms {
        let t = term.trim();
        if t.is_empty() || targets.is_empty() {
            continue;
        }
        // Detect simple mutual pair `a: [b]` and `b: [a]`.
        if targets.len() == 1 {
            let other = targets[0].trim();
            if !other.is_empty()
                && other != t
                && synonyms
                    .get(other)
                    .is_some_and(|back| back.len() == 1 && back[0].trim() == t)
            {
                let pair = if t < other {
                    (t.to_string(), other.to_string())
                } else {
                    (other.to_string(), t.to_string())
                };
                if emitted_pairs.insert(pair.clone()) {
                    rules.push(format!("{}, {}", pair.0, pair.1));
                }
                continue;
            }
        }

        let mut rhs: Vec<String> = vec![t.to_string()];
        for target in targets {
            let cleaned = target.trim();
            if !cleaned.is_empty() && !rhs.iter().any(|existing| existing == cleaned) {
                rhs.push(cleaned.to_string());
            }
        }
        if rhs.len() >= 2 {
            rules.push(format!("{t} => {}", rhs.join(", ")));
        }
    }

    rules
}
